from __future__ import annotations

import json
import hashlib
import logging
import re
import sqlite3
from io import BytesIO
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
import zipfile
from xml.etree import ElementTree as ET

import requests
from pypdf import PdfReader
from pypdf.errors import EmptyFileError, PdfReadError

from ovos_monitor.core.config import AppConfig
from ovos_monitor.core.text_match import KeywordMatcher
from ovos_monitor.db import (
    DocumentFactRecord,
    DocumentFragmentRecord,
    DocumentTextForUpsert,
    ProjectCardForUpsert,
    replace_document_facts,
    replace_document_fragments,
    replace_source_chunks,
    upsert_document_text,
    upsert_project_card,
)
from ovos_monitor.pipeline.m7_reconciliation import (
    M7ReconciliationUnavailable,
    reconcile_project_card_with_llm,
)
from ovos_monitor.pipeline.document_classifier import (
    AnnouncementClassificationSummary,
    DocumentClassificationInput,
    DocumentClassificationResult,
    classify_document,
    summarize_announcement_classification,
)
from ovos_monitor.pipeline.document_identity import detect_document_identity_mismatch
from ovos_monitor.pipeline.document_structure import (
    extract_document_sections,
    fact_gate_for_section,
    should_select_section,
)
from ovos_monitor.pipeline.fragment_classifier import (
    FragmentAnnotation,
    classify_project_fragment,
)
from ovos_monitor.pipeline.ocr_normalization import normalize_domain_ocr_splits
from ovos_monitor.pipeline.source_chunks import build_source_chunk_records
from ovos_monitor.pipeline.storage_paths import (
    parse_announcement_id_from_path,
    resolve_announcement_dir,
    sanitize_filename_stem,
)

LOGGER = logging.getLogger(__name__)

SUPPORTED_FILE_EXTS = {".pdf", ".txt", ".md", ".docx"}
MAX_FULL_PDF_TEXT_EXTRACTION_PAGES = 120
MAX_RELEVANT_PDF_SCAN_PAGES = 80
M7_PROGRESS_LOG_EVERY = 10

LAYOUT_NOISE_MARKERS = [
    "линия совмещения листов",
    "лист ",
    "м 1:",
    "инв.№",
    "подпись и дата",
    "взам. инв.",
    "стадия",
    "разраб.",
    "проверил",
    "н.контр.",
    "гип",
    "каб. короб",
    "каб. лот",
    "ж/б",
    "ст.57",
    "гл.0.",
    "пк",
    "уп",
    "ось",
]

STRUCTURED_DATA_MARKERS = [
    "длина",
    "глубина",
    "осадка",
    "площадь",
    "вместимость",
    "емкость",
    "тыс. т/год",
    "млн. т/год",
    "т/год",
    "режим работы",
    "численность работников",
    "штатная численность",
]

SUMMARY_HEADER_MARKERS = [
    "изм.",
    "кол. уч.",
    "лист",
    "№ док.",
    "подп.",
    "дата",
    "инв.№",
    "взам. инв.",
]

ANCILLARY_SYSTEM_MARKERS = [
    "система телевизионного наблюдения",
    "видеонаблюдение",
    "стн",
    "охранная сигнализация",
    "скуд",
    "система связи",
    "локальная вычислительная сеть",
    "лвс",
    "securos",
    "пожарная сигнализация",
    "оповещение",
]

REFERENCE_SECTION_MARKERS = [
    "изученность",
    "исходные данные",
    "исходн",
    "перечень исходных",
    "перечень использ",
    "использованной документац",
    "используемой документац",
    "нормативн",
    "справочн",
    "климатическ",
    "инженерно-геолог",
    "инженерно-геодез",
    "инженерно-гидрометеоролог",
]

PROJECT_SUMMARY_ACTION_MARKERS = [
    "предназначен",
    "планируется",
    "предусматривается",
    "в рамках реализации проекта",
    "реконструкц",
    "строительств",
    "в состав входит",
    "в состав комплекса входит",
    "включает",
    "проектируем",
]

EQUIPMENT_JUSTIFICATION_MARKERS = [
    "обоснование количества",
    "обоснование типов оборудования",
    "количества и типов оборудования",
    "подбор оборудования",
    "расчет количества оборудования",
    "выбор оборудования",
    "обоснование проектных решений",
]

OPERATIONAL_EQUIPMENT_MARKERS = [
    "конвейер",
    "судопогруз",
    "погрузочн",
    "разгрузочн",
    "вагонопрокид",
    "бункер",
    "норий",
    "силос",
    "технологическ лини",
    "транспортирующ",
    "производительност",
]

CORE_PROJECT_MARKERS = [
    "заказчик",
    "место реализации",
    "месторасположение",
    "терминал",
    "порт",
    "причал",
    "груз",
    "грузооборот",
    "мощност",
    "склад",
    "железнодорож",
    "этап",
    "срок",
    "планируется",
    "предусматривается",
    "реконструкц",
    "строительств",
]

LOCATION_CONTEXT_MARKERS = [
    "адрес",
    "район",
    "область",
    "край",
    "республика",
    "порт",
    "бухт",
    "акватори",
    "территори",
    "земельн",
    "участ",
    "кадастр",
    "г.",
]

LOCATION_BLACKLIST_MARKERS = [
    "ведомость",
    "кпп",
    "въезд",
    "проезд",
    "длина",
    "глубина",
    "примечание",
    "наименованиепричала",
    "наименование причала",
]

BERTH_SUMMARY_MARKERS = [
    "причал",
    "причалов",
    "грузовой причал",
    "швартов",
    "глубин",
    "осадк",
    "длина",
    "специализац",
    "судопогруз",
]

BERTH_OPERATIONAL_MARKERS = [
    "грузовой причал",
    "швартов",
    "специализац",
    "судопогруз",
    "длина причала",
    "глубина у причала",
    "глубина причала",
    "осадка",
]

CALCULATION_MARKERS = [
    "расчет",
    "нагруз",
    "сваи",
    "фундамент",
    "волнов",
    "вариант",
    "усили",
    "кн",
]

POSITIVE_HEADING_GROUPS = [
    "общие сведения",
    "сведения о заказчике",
    "сведения о хозяйственной деятельности",
    "сведения о намечаемой деятельности",
    "наименование планируемой деятельности",
    "цель реализации",
    "место реализации",
    "месторасположение",
    "наименование объекта",
    "характеристика участка",
    "характеристика площадки",
    "описание планируемой деятельности",
    "описание хозяйственной деятельности",
    "краткая схема технологического процесса",
    "описание технологического процесса",
    "описание технических решений",
    "основные проектные решения",
    "состав объекта",
    "состав комплекса",
    "состав проектируемого объекта",
    "состав инфраструктуры",
    "основные объекты",
    "причал",
    "склад",
    "железнодорож",
    "ж.д.",
    "оборудован",
    "суд",
    "конвейер",
    "станци",
    "грузооборот",
    "мощност",
    "номенклатура грузов",
    "технические характеристики",
    "земельн",
    "кадастров",
    "аренда",
    "субаренда",
]

POSITIVE_CONTENT_SIGNALS = [
    "заказчик",
    "юридический адрес",
    "фактический адрес",
    "инн",
    "огрн",
    "контакт",
    "руководител",
    "терминал",
    "перевал",
    "погруз",
    "выгруз",
    "хранен",
    "грузооборот",
    "мощност",
    "номенклатура грузов",
    "причал",
    "склад",
    "ангар",
    "силос",
    "железнодорож",
    "путь",
    "станция разгрузки",
    "грузовой фронт",
    "конвейер",
    "судопогруз",
    "вагонопрокид",
    "бункер",
    "акватория",
    "канал",
    "длина",
    "глубин",
    "осадк",
    "вместим",
    "производительн",
    "площад",
    "кадастров",
    "земельн",
    "аренда",
    "субаренда",
    "местополож",
    "расположен",
    "в настоящее время",
    "осуществляет деятельность",
    "планируется",
    "предусмотрено",
    "проектом предусмотрено",
    "режим работы",
    "численность работников",
]

NEGATIVE_HEADING_GROUPS = [
    "анализ состояния окружающей среды",
    "физико-географическая характеристика",
    "природно-климатическая характеристика",
    "геология",
    "гидрология",
    "почвы",
    "растительн",
    "животн",
    "оценка воздействия на атмосферный воздух",
    "оценка воздействия на водные объекты",
    "оценка воздействия на почвы",
    "отходы",
    "аварийн",
    "мониторинг",
    "природоохранн",
    "затрат",
    "общественн",
    "нетехническое резюме",
    "список использованных источников",
]


@dataclass
class DocumentPipelineStats:
    discovered_from_disk: int = 0
    files_total: int = 0
    files_processed: int = 0
    files_kept: int = 0
    files_excluded_lt3pages: int = 0
    files_excluded_semantic: int = 0
    files_missing: int = 0
    llm_scoring_calls: int = 0
    llm_scoring_errors: int = 0
    llm_disabled: bool = False
    m7_reconciliation_calls: int = 0
    m7_reconciliation_applied: int = 0
    m7_reconciliation_errors: int = 0
    relevant_saved: int = 0


@dataclass
class AnalysisResult:
    pages: int | None
    score: float
    exclude_flag: int
    exclude_reason: str | None
    relevant_text: str | None
    cheap_text: str | None


@dataclass
class ExtractedDocumentText:
    page_count: int | None
    raw_text: str | None
    clean_text: str | None
    parse_status: str
    parse_error: str | None
    has_text: int
    is_scanned: int
    ocr_status: str | None


@dataclass
class CandidateFragment:
    fragment_text: str
    char_start: int | None
    char_end: int | None
    selection_reason: str
    parse_quality: str | None = "high"
    section_heading: str | None = None
    section_type: str | None = None
    section_confidence: str | None = None
    annotation: FragmentAnnotation | None = None


@dataclass
class PersistedFragment:
    fragment_id: int
    fragment: CandidateFragment


class LlmScoringUnavailable(Exception):
    pass


def run_document_pipeline(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    *,
    announcement_ids: list[int] | None = None,
    cache_only: bool = False,
    max_files: int | None = None,
    reprocess: bool = False,
) -> DocumentPipelineStats:
    stats = DocumentPipelineStats()
    announcement_ids = normalize_announcement_ids(announcement_ids)
    sync_roots: list[str] = [cfg.paths.root_download_dir]
    if cfg.paths.extracted_dir and cfg.paths.extracted_dir not in sync_roots:
        sync_roots.append(cfg.paths.extracted_dir)

    for sync_root in sync_roots:
        stats.discovered_from_disk += sync_files_from_disk(
            conn,
            sync_root,
            announcement_ids=announcement_ids,
            ignore_internal_m7_artifacts=(sync_root == cfg.paths.extracted_dir),
        )

    mark_internal_m7_artifact_rows(conn, cfg.paths.extracted_dir)
    if reprocess:
        if not announcement_ids:
            raise ValueError("M7 reprocess requires focused announcement_ids")
        reset_m7_state_for_announcements(conn, announcement_ids)
        conn.commit()

    announcement_filter_sql, announcement_filter_params = build_announcement_filter_sql(
        "f.announcement_id",
        announcement_ids,
    )
    rows = conn.execute(
        f"""
        SELECT
            f.id,
            f.announcement_id,
            f.file_name,
            f.file_path,
            f.file_ext,
            f.pages,
            a.title AS announcement_title,
            a.customer AS announcement_customer,
            a.post_url AS ovos_notice_url,
            a.published_at AS ovos_notice_published_at,
            md.materials_url AS materials_url,
            md.materials_assets_json,
            md.activity_name,
            md.activity_goal,
            (
                SELECT MAX(d.attempt_at)
                FROM downloads d
                WHERE d.announcement_id = f.announcement_id
            ) AS materials_downloaded_at
        FROM files f
        JOIN announcements a ON a.id = f.announcement_id
        LEFT JOIN monitoring_details md ON md.announcement_id = f.announcement_id
        WHERE (
            f.score IS NULL
            OR (
                f.exclude_flag = 0
                AND f.extracted_path IS NULL
                AND NOT EXISTS (
                    SELECT 1
                    FROM document_texts dt
                    WHERE dt.file_id = f.id
                )
            )
        )
        {announcement_filter_sql}
        ORDER BY f.id ASC
        """,
        announcement_filter_params,
    ).fetchall()
    if max_files is not None and max_files >= 0:
        rows = rows[:max_files]
    stats.files_total = len(rows)
    if announcement_ids:
        LOGGER.info(
            "M7 focused run: announcement_ids=%s queue_files=%s cache_only=%s max_files=%s reprocess=%s",
            ",".join(str(value) for value in announcement_ids),
            stats.files_total,
            cache_only,
            max_files,
            reprocess,
        )

    def commit_and_log_progress(index: int, announcement_id: int, file_id: int, file_name: str) -> None:
        conn.commit()
        if (
            index == 1
            or index == stats.files_total
            or index % M7_PROGRESS_LOG_EVERY == 0
        ):
            LOGGER.info(
                "M7 progress: %s/%s processed=%s kept=%s excluded=%s current_announcement_id=%s current_file_id=%s file=%s",
                index,
                stats.files_total,
                stats.files_processed,
                stats.files_kept,
                stats.files_excluded_lt3pages + stats.files_excluded_semantic,
                announcement_id,
                file_id,
                file_name,
            )

    for index, row in enumerate(rows, start=1):
        file_id = int(row["id"])
        announcement_id = int(row["announcement_id"])
        file_path = Path(row["file_path"])
        file_name = row["file_name"] or file_path.name
        file_ext = f".{(row['file_ext'] or '').lower().lstrip('.')}" if row["file_ext"] else file_path.suffix.lower()
        existing_pages = int(row["pages"]) if row["pages"] is not None else None
        ovos_notice_url = row["ovos_notice_url"]
        ovos_notice_published_at = row["ovos_notice_published_at"]
        materials_url = row["materials_url"]
        announcement_title = row["announcement_title"]
        announcement_customer = row["announcement_customer"]
        materials_assets_json = row["materials_assets_json"]
        activity_name = row["activity_name"]
        activity_goal = row["activity_goal"]
        materials_downloaded_at = row["materials_downloaded_at"]

        LOGGER.info(
            "M7 file start: %s/%s announcement_id=%s file_id=%s ext=%s path=%s",
            index,
            stats.files_total,
            announcement_id,
            file_id,
            file_ext or "unknown",
            file_path,
        )

        if not file_path.exists():
            stats.files_missing += 1
            update_file_row(
                conn,
                file_id=file_id,
                pages=None,
                score=-1.0,
                exclude_flag=1,
                exclude_reason="file_missing",
                extracted_path=None,
                file_path=str(file_path),
                file_name=file_name,
            )
            persist_document_text_row(
                conn=conn,
                cfg=cfg,
                announcement_id=announcement_id,
                file_id=file_id,
                file_name=file_name,
                file_path=str(file_path),
                source_archive_path=None,
                path_inside_archive=None,
                ovos_notice_url=ovos_notice_url,
                materials_url=materials_url,
                ovos_notice_published_at=ovos_notice_published_at,
                materials_downloaded_at=materials_downloaded_at,
                extracted=ExtractedDocumentText(
                    page_count=None,
                    raw_text=None,
                    clean_text=None,
                    parse_status="file_missing",
                    parse_error="file_missing",
                    has_text=0,
                    is_scanned=0,
                    ocr_status=None,
                ),
                is_relevant=0,
                relevance_score=-1.0,
                document_classification=None,
                special_materials_detected=None,
                manual_review_flag=1,
                manual_review_reason="file_missing",
            )
            stats.files_processed += 1
            stats.files_excluded_semantic += 1
            commit_and_log_progress(index, announcement_id, file_id, file_name)
            continue

        if file_ext not in SUPPORTED_FILE_EXTS:
            update_file_row(
                conn,
                file_id=file_id,
                pages=None,
                score=0.0,
                exclude_flag=1,
                exclude_reason=f"unsupported_extension:{file_ext or 'unknown'}",
                extracted_path=None,
                file_path=str(file_path),
                file_name=file_name,
            )
            persist_document_text_row(
                conn=conn,
                cfg=cfg,
                announcement_id=announcement_id,
                file_id=file_id,
                file_name=file_name,
                file_path=str(file_path),
                source_archive_path=find_source_archive_path(file_path),
                path_inside_archive=find_path_inside_archive(file_path),
                ovos_notice_url=ovos_notice_url,
                materials_url=materials_url,
                ovos_notice_published_at=ovos_notice_published_at,
                materials_downloaded_at=materials_downloaded_at,
                extracted=ExtractedDocumentText(
                    page_count=None,
                    raw_text=None,
                    clean_text=None,
                    parse_status="unsupported_extension",
                    parse_error=f"unsupported_extension:{file_ext or 'unknown'}",
                    has_text=0,
                    is_scanned=0,
                    ocr_status=None,
                ),
                is_relevant=0,
                relevance_score=0.0,
                document_classification=None,
                special_materials_detected=None,
                manual_review_flag=0,
                manual_review_reason=None,
            )
            stats.files_processed += 1
            stats.files_excluded_semantic += 1
            commit_and_log_progress(index, announcement_id, file_id, file_name)
            continue

        preparse_classification = classify_preparse_technical_filename(file_name)
        if preparse_classification is not None:
            update_file_row(
                conn,
                file_id=file_id,
                pages=0,
                score=0.0,
                exclude_flag=1,
                exclude_reason=f"preparse_exclude:{preparse_classification.document_type}",
                extracted_path=None,
                file_path=str(file_path),
                file_name=file_name,
            )
            persist_document_text_row(
                conn=conn,
                cfg=cfg,
                announcement_id=announcement_id,
                file_id=file_id,
                file_name=file_name,
                file_path=str(file_path),
                source_archive_path=find_source_archive_path(file_path),
                path_inside_archive=find_path_inside_archive(file_path),
                ovos_notice_url=ovos_notice_url,
                materials_url=materials_url,
                ovos_notice_published_at=ovos_notice_published_at,
                materials_downloaded_at=materials_downloaded_at,
                extracted=ExtractedDocumentText(
                    page_count=0,
                    raw_text=None,
                    clean_text=None,
                    parse_status="skipped_by_filename_classification",
                    parse_error=f"preparse_exclude:{preparse_classification.document_type}",
                    has_text=0,
                    is_scanned=0,
                    ocr_status=None,
                ),
                is_relevant=0,
                relevance_score=0.0,
                document_classification=preparse_classification,
                special_materials_detected=None,
                manual_review_flag=0,
                manual_review_reason=None,
            )
            stats.files_processed += 1
            stats.files_excluded_semantic += 1
            commit_and_log_progress(index, announcement_id, file_id, file_name)
            continue

        try:
            cached_extracted = load_cached_document_text(
                extracted_dir=cfg.paths.extracted_dir,
                announcement_id=announcement_id,
                file_id=file_id,
                file_stem=Path(file_name).stem,
                page_count=existing_pages,
            )
            if cached_extracted is not None and should_reuse_cached_text(cached_extracted, file_ext):
                LOGGER.info(
                    "M7 cached text hit announcement_id=%s file_id=%s file=%s",
                    announcement_id,
                    file_id,
                    file_name,
                )
                extracted = cached_extracted
                result = analyze_cached_text(
                    file_name=file_name,
                    file_ext=file_ext,
                    extracted=extracted,
                    cfg=cfg,
                    stats=stats,
                )
            else:
                if announcement_ids:
                    LOGGER.info(
                        "M7 cached text miss announcement_id=%s file_id=%s file=%s reason=%s",
                        announcement_id,
                        file_id,
                        file_name,
                        explain_cached_text_miss(cached_extracted, file_ext),
                    )
                if cache_only:
                    LOGGER.info(
                        "M7 cache-only skip announcement_id=%s file_id=%s file=%s",
                        announcement_id,
                        file_id,
                        file_name,
                    )
                    stats.files_processed += 1
                    commit_and_log_progress(index, announcement_id, file_id, file_name)
                    continue
                result = analyze_file(file_path, file_name, file_ext, cfg, stats)
                extracted = extract_document_text_for_m7(file_path, file_ext, result)
            classification = classify_document(
                DocumentClassificationInput(
                    file_name=file_name,
                    announcement_title=announcement_title,
                    metadata_text=build_document_metadata_text(
                        announcement_title=announcement_title,
                        activity_name=activity_name,
                        activity_goal=activity_goal,
                        materials_assets_json=materials_assets_json,
                    ),
                    preview_text=result.cheap_text,
                    clean_text=extracted.clean_text,
                )
            )
            result = apply_document_classification_gate(result, classification, cfg)
            identity_check = detect_document_identity_mismatch(
                announcement_title=announcement_title,
                announcement_customer=announcement_customer,
                document_name=file_name,
                document_text=extracted.clean_text or result.cheap_text,
            )
            classification.signals["identity_check"] = identity_check.signals
            if identity_check.is_mismatch and result.exclude_reason not in {"pdf_unreadable", "pdf_lt_min_pages"}:
                LOGGER.warning(
                    "M7 document identity mismatch announcement_id=%s file_id=%s reason=%s signals=%s",
                    announcement_id,
                    file_id,
                    identity_check.reason,
                    identity_check.signals,
                )
                result = AnalysisResult(
                    pages=result.pages,
                    score=-2.0,
                    exclude_flag=1,
                    exclude_reason="document_bundle_identity_mismatch",
                    relevant_text=None,
                    cheap_text=result.cheap_text,
                )
        except Exception:
            LOGGER.exception("Document analysis failed file=%s", file_path)
            update_file_row(
                conn,
                file_id=file_id,
                pages=0,
                score=-1.0,
                exclude_flag=1,
                exclude_reason="analysis_error",
                extracted_path=None,
                file_path=str(file_path),
                file_name=file_name,
            )
            persist_document_text_row(
                conn=conn,
                cfg=cfg,
                announcement_id=announcement_id,
                file_id=file_id,
                file_name=file_name,
                file_path=str(file_path),
                source_archive_path=find_source_archive_path(file_path),
                path_inside_archive=find_path_inside_archive(file_path),
                ovos_notice_url=ovos_notice_url,
                materials_url=materials_url,
                ovos_notice_published_at=ovos_notice_published_at,
                materials_downloaded_at=materials_downloaded_at,
                extracted=ExtractedDocumentText(
                    page_count=0,
                    raw_text=None,
                    clean_text=None,
                    parse_status="analysis_error",
                    parse_error="analysis_error",
                    has_text=0,
                    is_scanned=0,
                    ocr_status=None,
                ),
                is_relevant=0,
                relevance_score=-1.0,
                document_classification=None,
                special_materials_detected=None,
                manual_review_flag=1,
                manual_review_reason="analysis_error",
            )
            stats.files_excluded_semantic += 1
            stats.files_processed += 1
            commit_and_log_progress(index, announcement_id, file_id, file_name)
            continue

        extracted_path = None
        if result.relevant_text and result.exclude_flag == 0:
            extracted_path = save_relevant_text(
                extracted_dir=cfg.paths.extracted_dir,
                announcement_id=announcement_id,
                file_stem=file_path.stem,
                text=result.relevant_text,
            )
            stats.relevant_saved += 1

        stored_file_path = str(file_path)
        stored_file_name = file_name
        if result.exclude_flag == 1 and cfg.document_rules.test_mode_exclude_rename:
            renamed = maybe_mark_excluded_file(file_path)
            stored_file_path = str(renamed)
            stored_file_name = renamed.name

        update_file_row(
            conn,
            file_id=file_id,
            pages=result.pages,
            score=result.score,
            exclude_flag=result.exclude_flag,
            exclude_reason=result.exclude_reason,
            extracted_path=extracted_path,
            file_path=stored_file_path,
            file_name=stored_file_name,
        )
        document_text_id = persist_document_text_row(
            conn=conn,
            cfg=cfg,
            announcement_id=announcement_id,
            file_id=file_id,
            file_name=stored_file_name,
            file_path=stored_file_path,
            source_archive_path=find_source_archive_path(file_path),
            path_inside_archive=find_path_inside_archive(file_path),
            ovos_notice_url=ovos_notice_url,
            materials_url=materials_url,
            ovos_notice_published_at=ovos_notice_published_at,
            materials_downloaded_at=materials_downloaded_at,
            extracted=extracted,
            is_relevant=0 if result.exclude_flag else 1,
            relevance_score=result.score,
            document_classification=classification,
            special_materials_detected=None,
            manual_review_flag=1 if is_manual_review_exclude_reason(result.exclude_reason) else 0,
            manual_review_reason=result.exclude_reason,
        )
        persist_source_chunks_for_text(
            conn=conn,
            document_text_id=document_text_id,
            announcement_id=announcement_id,
            file_id=file_id,
            file_name=stored_file_name,
            clean_text=extracted.clean_text,
            is_relevant=0 if result.exclude_flag else 1,
            document_classification=classification,
        )
        persisted_fragments = persist_document_fragments_for_text(
            conn=conn,
            document_text_id=document_text_id,
            announcement_id=announcement_id,
            file_id=file_id,
            clean_text=extracted.clean_text,
            is_relevant=0 if result.exclude_flag else 1,
            document_classification=classification,
        )
        persist_document_facts_for_text(
            conn=conn,
            document_text_id=document_text_id,
            announcement_id=announcement_id,
            persisted_fragments=persisted_fragments,
            document_classification=classification,
        )
        assemble_project_card_candidate(conn, announcement_id)
        sync_source_chunk_document_set_type(conn, announcement_id)
        if cfg.m7_llm_reconciliation.enabled:
            stats.m7_reconciliation_calls += 1
            try:
                reconciliation_result = reconcile_project_card_with_llm(
                    conn=conn,
                    cfg=cfg,
                    announcement_id=announcement_id,
                )
                if reconciliation_result.applied:
                    stats.m7_reconciliation_applied += 1
            except M7ReconciliationUnavailable:
                stats.m7_reconciliation_errors += 1
                LOGGER.warning(
                    "M7 reconciliation unavailable announcement_id=%s",
                    announcement_id,
                )
            except Exception:
                stats.m7_reconciliation_errors += 1
                LOGGER.exception(
                    "M7 reconciliation failed announcement_id=%s",
                    announcement_id,
                )
        stats.files_processed += 1
        if result.exclude_flag == 0:
            stats.files_kept += 1
        elif result.exclude_reason == "pdf_lt_min_pages":
            stats.files_excluded_lt3pages += 1
        else:
            stats.files_excluded_semantic += 1
        commit_and_log_progress(index, announcement_id, file_id, file_name)

    conn.commit()
    return stats


def normalize_announcement_ids(announcement_ids: list[int] | None) -> list[int] | None:
    if not announcement_ids:
        return None
    seen: set[int] = set()
    output: list[int] = []
    for value in announcement_ids:
        item = int(value)
        if item in seen:
            continue
        seen.add(item)
        output.append(item)
    return output or None


def reset_m7_state_for_announcements(conn: sqlite3.Connection, announcement_ids: list[int]) -> None:
    normalized = normalize_announcement_ids(announcement_ids)
    if not normalized:
        raise ValueError("M7 reset requires announcement_ids")

    placeholders = ",".join("?" for _ in normalized)
    params = tuple(normalized)
    conn.execute(f"DELETE FROM answer_evidence_pack_topics WHERE announcement_id IN ({placeholders})", params)
    conn.execute(f"DELETE FROM answer_evidence_packs WHERE announcement_id IN ({placeholders})", params)
    conn.execute(f"DELETE FROM review_issues WHERE announcement_id IN ({placeholders})", params)
    conn.execute(f"DELETE FROM validation_errors WHERE announcement_id IN ({placeholders})", params)
    conn.execute(f"DELETE FROM evidence_items WHERE announcement_id IN ({placeholders})", params)
    conn.execute(f"DELETE FROM source_chunks WHERE announcement_id IN ({placeholders})", params)
    conn.execute(f"DELETE FROM project_cards_v2 WHERE announcement_id IN ({placeholders})", params)
    conn.execute(f"DELETE FROM llm_extraction_cache WHERE announcement_id IN ({placeholders})", params)
    conn.execute(f"DELETE FROM document_facts WHERE announcement_id IN ({placeholders})", params)
    conn.execute(f"DELETE FROM document_fragments WHERE announcement_id IN ({placeholders})", params)
    conn.execute(f"DELETE FROM document_texts WHERE announcement_id IN ({placeholders})", params)
    conn.execute(f"DELETE FROM project_cards WHERE announcement_id IN ({placeholders})", params)
    conn.execute(
        f"""
        UPDATE files
        SET
            score = NULL,
            exclude_flag = 0,
            exclude_reason = NULL,
            extracted_path = NULL
        WHERE announcement_id IN ({placeholders})
          AND COALESCE(exclude_reason, '') != 'internal_m7_artifact'
        """,
        params,
    )
    LOGGER.info("Reset M7 state for announcement_ids=%s", ",".join(str(value) for value in normalized))


PREPARSE_TECHNICAL_FILENAME_TYPES = {
    "РїРѕСЃ": "pos",
    "pos": "pos",
    "РїР±": "pb",
    "pb": "pb",
    "РјРїР±": "pb",
    "РіРѕС‡СЃ": "gchs",
    "gochs": "gchs",
    "РіРѕ": "gchs",
    "С‚Р±СЌ": "tbe",
    "tbe": "tbe",
    "РёРіРё": "engineering_survey",
    "РёРіРјРё": "engineering_survey",
    "РёСЌРё": "engineering_survey",
    "РІРѕРї": "technical_auxiliary",
    "РёРґ": "technical_auxiliary",
    "РёРѕСЃ": "engineering_systems",
    "РєСЂ": "constructive_solutions",
    "пос": "pos",
    "пб": "pb",
    "мпб": "pb",
    "гочс": "gchs",
    "го": "gchs",
    "тбэ": "tbe",
    "иги": "engineering_survey",
    "игми": "engineering_survey",
    "иэи": "engineering_survey",
    "воп": "technical_auxiliary",
    "ид": "technical_auxiliary",
    "иос": "engineering_systems",
    "кр": "constructive_solutions",
}


def classify_preparse_technical_filename(file_name: str) -> DocumentClassificationResult | None:
    normalized = re.sub(r"[_/\\|.\-]+", " ", (file_name or "").lower())
    for token, document_type in PREPARSE_TECHNICAL_FILENAME_TYPES.items():
        if not re.search(rf"(?<![0-9a-zа-яё]){re.escape(token)}(?:\d+(?:\.\d+)*)?(?![0-9a-zа-яё])", normalized, flags=re.IGNORECASE):
            continue
        return DocumentClassificationResult(
            document_type=document_type,
            document_role_rank="exclude_from_primary_profile",
            project_scope_hint=None,
            profile_hint=None,
            classification_confidence="high",
            classification_reason=f"preparse_technical_filename_marker:{token}",
            signals={"preparse_filename_token": token},
        )
    return None


def build_announcement_filter_sql(column_name: str, announcement_ids: list[int] | None) -> tuple[str, tuple[int, ...]]:
    if not announcement_ids:
        return "", ()
    placeholders = ",".join("?" for _ in announcement_ids)
    return f"AND {column_name} IN ({placeholders})", tuple(announcement_ids)


def sync_files_from_disk(
    conn: sqlite3.Connection,
    root_download_dir: str,
    *,
    announcement_ids: list[int] | None = None,
    ignore_internal_m7_artifacts: bool = False,
) -> int:
    root = Path(root_download_dir)
    if not root.exists():
        return 0

    discovered = 0
    now = datetime.now(UTC).isoformat()
    allowed_announcements = set(announcement_ids or [])
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        if ignore_internal_m7_artifacts and is_internal_m7_artifact_path(path, extracted_root=root):
            continue
        announcement_id = parse_announcement_id(path)
        if announcement_id is None:
            continue
        if allowed_announcements and announcement_id not in allowed_announcements:
            continue
        file_hash = compute_sha256(path)
        if file_hash:
            existing_hash = conn.execute(
                "SELECT id FROM files WHERE announcement_id = ? AND file_hash = ? LIMIT 1",
                (announcement_id, file_hash),
            ).fetchone()
            if existing_hash is not None:
                continue
        existing = conn.execute(
            "SELECT id FROM files WHERE file_path = ? LIMIT 1",
            (str(path),),
        ).fetchone()
        if existing is not None:
            continue
        conn.execute(
            """
            INSERT INTO files (
                announcement_id, download_id, file_name, file_path, file_ext, file_hash, created_at
            ) VALUES (?, NULL, ?, ?, ?, ?, ?)
            """,
            (
                announcement_id,
                path.name,
                str(path),
                path.suffix.lower().lstrip("."),
                file_hash,
                now,
            ),
        )
        discovered += 1
    conn.commit()
    return discovered


def is_internal_m7_artifact_path(path: Path, *, extracted_root: str | Path) -> bool:
    try:
        relative = path.relative_to(Path(extracted_root))
    except ValueError:
        return False

    lower_parts = [part.lower() for part in relative.parts]
    lower_name = path.name.lower()
    if "m7_texts" in lower_parts:
        return True
    return (
        lower_name.endswith("_relevant.txt")
        or lower_name.endswith("_raw.txt")
        or lower_name.endswith("_clean.txt")
        or lower_name.startswith("selection_preview_")
        or lower_name.startswith("exclude_selection_preview_")
    )


def mark_internal_m7_artifact_rows(conn: sqlite3.Connection, extracted_root: str | Path) -> int:
    rows = conn.execute(
        """
        SELECT id, file_path, file_name
        FROM files
        WHERE score IS NULL
           OR exclude_reason = 'internal_m7_artifact'
           OR file_ext = 'txt'
        """
    ).fetchall()

    updated = 0
    for row in rows:
        file_path = Path(row["file_path"])
        if not is_internal_m7_artifact_path(file_path, extracted_root=extracted_root):
            continue
        conn.execute(
            """
            UPDATE files
            SET score = 0.0,
                exclude_flag = 1,
                exclude_reason = 'internal_m7_artifact',
                extracted_path = NULL
            WHERE id = ?
            """,
            (int(row["id"]),),
        )
        updated += 1
    if updated:
        conn.commit()
    return updated


def parse_announcement_id(path: Path) -> int | None:
    return parse_announcement_id_from_path(path)


def compute_sha256(path: Path) -> str | None:
    try:
        sha = hashlib.sha256()
        with path.open("rb") as file:
            for chunk in iter(lambda: file.read(1024 * 1024), b""):
                if not chunk:
                    break
                sha.update(chunk)
        return sha.hexdigest()
    except Exception:
        LOGGER.exception("Failed to compute file hash: %s", path)
        return None


def analyze_file(
    file_path: Path,
    file_name: str,
    file_ext: str,
    cfg: AppConfig,
    stats: DocumentPipelineStats,
) -> AnalysisResult:
    cheap_text = ""
    pages: int | None = None
    relevant_text: str | None = None

    if file_ext == ".pdf":
        pages, cheap_text, relevant_text = analyze_pdf(file_path, cfg)
        if pages == 0:
            return AnalysisResult(
                pages=0,
                score=0.0,
                exclude_flag=1,
                exclude_reason="pdf_unreadable",
                relevant_text=None,
                cheap_text=cheap_text,
            )
        if pages < cfg.document_rules.min_pages_pdf:
            return AnalysisResult(
                pages=pages,
                score=0.0,
                exclude_flag=1,
                exclude_reason="pdf_lt_min_pages",
                relevant_text=None,
                cheap_text=cheap_text,
            )
    else:
        cheap_text = read_text_preview(file_path)
        relevant_text = cheap_text[:7000] if cheap_text else None

    cheap_text = f"{file_name}\n\n{cheap_text}"

    keyword_score = compute_keyword_score(cheap_text, cfg)
    llm_score = 0.0
    if cfg.document_rules.llm_scoring_enabled and not stats.llm_disabled:
        stats.llm_scoring_calls += 1
        try:
            llm_score = score_with_ollama(cheap_text, cfg)
        except LlmScoringUnavailable:
            stats.llm_scoring_errors += 1
            stats.llm_disabled = True
            LOGGER.warning("LLM scoring disabled for this run: Ollama endpoint unavailable")
        except Exception:
            stats.llm_scoring_errors += 1
            LOGGER.exception("LLM scoring failed file=%s", file_path)

    total_score = keyword_score + llm_score * cfg.document_rules.llm_score_weight
    if total_score < cfg.document_rules.relevance_threshold:
        return AnalysisResult(
            pages=pages,
            score=round(total_score, 3),
            exclude_flag=1,
            exclude_reason="low_relevance_score",
            relevant_text=None,
            cheap_text=cheap_text,
        )
    return AnalysisResult(
        pages=pages,
        score=round(total_score, 3),
        exclude_flag=0,
        exclude_reason=None,
        relevant_text=relevant_text or cheap_text[:7000],
        cheap_text=cheap_text,
    )


def analyze_cached_text(
    *,
    file_name: str,
    file_ext: str,
    extracted: ExtractedDocumentText,
    cfg: AppConfig,
    stats: DocumentPipelineStats,
) -> AnalysisResult:
    cheap_text = build_cached_preview_text(extracted)
    if file_ext == ".pdf":
        if extracted.page_count == 0:
            return AnalysisResult(
                pages=0,
                score=0.0,
                exclude_flag=1,
                exclude_reason="pdf_unreadable",
                relevant_text=None,
                cheap_text=cheap_text,
            )
        if extracted.page_count is not None and extracted.page_count < cfg.document_rules.min_pages_pdf:
            return AnalysisResult(
                pages=extracted.page_count,
                score=0.0,
                exclude_flag=1,
                exclude_reason="pdf_lt_min_pages",
                relevant_text=None,
                cheap_text=cheap_text,
            )

    score_text = f"{file_name}\n\n{cheap_text}".strip()
    keyword_score = compute_keyword_score(score_text, cfg)
    llm_score = 0.0
    if cfg.document_rules.llm_scoring_enabled and not stats.llm_disabled:
        stats.llm_scoring_calls += 1
        try:
            llm_score = score_with_ollama(score_text, cfg)
        except LlmScoringUnavailable:
            stats.llm_scoring_errors += 1
            stats.llm_disabled = True
            LOGGER.warning("LLM scoring disabled for this run: Ollama endpoint unavailable")
        except Exception:
            stats.llm_scoring_errors += 1
            LOGGER.exception("LLM scoring failed for cached text file=%s", file_name)

    total_score = keyword_score + llm_score * cfg.document_rules.llm_score_weight
    if total_score < cfg.document_rules.relevance_threshold:
        return AnalysisResult(
            pages=extracted.page_count,
            score=round(total_score, 3),
            exclude_flag=1,
            exclude_reason="low_relevance_score",
            relevant_text=None,
            cheap_text=cheap_text,
        )
    return AnalysisResult(
        pages=extracted.page_count,
        score=round(total_score, 3),
        exclude_flag=0,
        exclude_reason=None,
        relevant_text=cheap_text[:7000] if cheap_text else None,
        cheap_text=cheap_text,
    )


def build_cached_preview_text(extracted: ExtractedDocumentText) -> str:
    source = extracted.raw_text or extracted.clean_text or ""
    if not source:
        return ""
    return source[:30000]


def should_reuse_cached_text(extracted: ExtractedDocumentText, file_ext: str) -> bool:
    if not (extracted.raw_text or extracted.clean_text):
        return False
    return True


def explain_cached_text_miss(extracted: ExtractedDocumentText | None, file_ext: str) -> str:
    if extracted is None:
        return "cache_files_missing"
    if not (extracted.raw_text or extracted.clean_text):
        return "cache_text_empty"
    return "cache_not_reusable"


def load_cached_document_text(
    *,
    extracted_dir: str,
    announcement_id: int,
    file_id: int,
    file_stem: str,
    page_count: int | None,
) -> ExtractedDocumentText | None:
    target_dir = resolve_announcement_dir(extracted_dir, announcement_id) / "m7_texts"
    safe_stem = sanitize_stem(file_stem)
    raw_path = target_dir / f"{safe_stem}_{file_id}_raw.txt"
    clean_path = target_dir / f"{safe_stem}_{file_id}_clean.txt"

    raw_text = try_read_cached_text(raw_path)
    clean_text = try_read_cached_text(clean_path)
    if raw_text is None and clean_text is None:
        return None

    source_text = raw_text if raw_text is not None else clean_text
    return ExtractedDocumentText(
        page_count=page_count,
        raw_text=raw_text,
        clean_text=clean_text if clean_text is not None else normalize_document_text(source_text or ""),
        parse_status="parsed_cached",
        parse_error=None,
        has_text=1 if source_text else 0,
        is_scanned=0 if source_text else 1,
        ocr_status="not_run",
    )


def try_read_cached_text(path: Path) -> str | None:
    if not path.exists():
        return None
    try:
        content = path.read_text(encoding="utf-8", errors="ignore").strip()
    except Exception:
        LOGGER.exception("Failed to read cached document text: %s", path)
        return None
    return content or None


def build_document_metadata_text(
    *,
    announcement_title: str | None,
    activity_name: str | None,
    activity_goal: str | None,
    materials_assets_json: str | None,
) -> str:
    parts = [
        announcement_title or "",
        activity_name or "",
        activity_goal or "",
    ]
    parts.extend(extract_material_asset_texts(materials_assets_json))
    return "\n".join(part for part in parts if part).strip()


def extract_material_asset_texts(payload: str | None) -> list[str]:
    if not payload:
        return []
    try:
        data = json.loads(payload)
    except Exception:
        return []
    output: list[str] = []
    if not isinstance(data, list):
        return output
    for item in data[:8]:
        if isinstance(item, str):
            value = item.strip()
            if value:
                output.append(value)
            continue
        if not isinstance(item, dict):
            continue
        for key in ("title", "url", "context", "material_type", "source_page_url"):
            value = str(item.get(key) or "").strip()
            if value:
                output.append(value)
    return output


def apply_document_classification_gate(
    result: AnalysisResult,
    classification: DocumentClassificationResult,
    cfg: AppConfig,
) -> AnalysisResult:
    if result.exclude_reason in {"pdf_unreadable", "pdf_lt_min_pages"}:
        return result

    adjustment = 0.0
    if classification.document_role_rank == "primary":
        adjustment = 1.5
    elif classification.document_role_rank == "secondary":
        adjustment = 0.35
    elif classification.document_role_rank == "exclude_from_primary_profile":
        adjustment = -2.0

    adjusted_score = round(result.score + adjustment, 3)

    if classification.document_role_rank == "exclude_from_primary_profile":
        return AnalysisResult(
            pages=result.pages,
            score=adjusted_score,
            exclude_flag=1,
            exclude_reason=f"exclude_from_primary_profile:{classification.document_type}",
            relevant_text=None,
            cheap_text=result.cheap_text,
        )

    if adjusted_score < cfg.document_rules.relevance_threshold:
        return AnalysisResult(
            pages=result.pages,
            score=adjusted_score,
            exclude_flag=1,
            exclude_reason="low_relevance_score",
            relevant_text=None,
            cheap_text=result.cheap_text,
        )

    return AnalysisResult(
        pages=result.pages,
        score=adjusted_score,
        exclude_flag=0,
        exclude_reason=None,
        relevant_text=result.relevant_text,
        cheap_text=result.cheap_text,
    )


def is_manual_review_exclude_reason(reason: str | None) -> bool:
    return reason in {
        "analysis_error",
        "pdf_unreadable",
        "document_bundle_identity_mismatch",
    }


def extract_document_text_for_m7(
    file_path: Path,
    file_ext: str,
    result: AnalysisResult,
) -> ExtractedDocumentText:
    if file_ext == ".pdf" and result.pages > MAX_FULL_PDF_TEXT_EXTRACTION_PAGES:
        text = (result.relevant_text or result.cheap_text or "").strip()
        return ExtractedDocumentText(
            page_count=result.pages,
            raw_text=text or None,
            clean_text=normalize_document_text(text) if text else None,
            parse_status="parsed_relevant_pages",
            parse_error=None,
            has_text=1 if text else 0,
            is_scanned=0 if text else 1,
            ocr_status="not_run",
        )
    return extract_document_text(file_path, file_ext)


def extract_document_text(file_path: Path, file_ext: str) -> ExtractedDocumentText:
    if file_ext == ".pdf":
        try:
            reader = PdfReader(str(file_path))
        except (EmptyFileError, PdfReadError, ValueError) as exc:
            return ExtractedDocumentText(
                page_count=0,
                raw_text=None,
                clean_text=None,
                parse_status="pdf_unreadable",
                parse_error=type(exc).__name__,
                has_text=0,
                is_scanned=0,
                ocr_status=None,
            )
        raw_text = "\n\n".join((page.extract_text() or "").strip() for page in reader.pages)
        raw_text = raw_text.strip()
        return ExtractedDocumentText(
            page_count=len(reader.pages),
            raw_text=raw_text or None,
            clean_text=normalize_document_text(raw_text) if raw_text else None,
            parse_status="parsed",
            parse_error=None,
            has_text=1 if raw_text else 0,
            is_scanned=1 if not raw_text else 0,
            ocr_status="not_run",
        )

    try:
        if file_ext == ".docx":
            raw_text = extract_docx_text_from_path(file_path)
        elif file_ext == ".doc":
            raw_text = extract_legacy_doc_text_from_path(file_path)
        else:
            raw_text = file_path.read_text(encoding="utf-8", errors="ignore")
    except Exception as exc:
        return ExtractedDocumentText(
            page_count=None,
            raw_text=None,
            clean_text=None,
            parse_status="parse_error",
            parse_error=type(exc).__name__,
            has_text=0,
            is_scanned=0,
            ocr_status=None,
        )

    raw_text = (raw_text or "").strip()
    return ExtractedDocumentText(
        page_count=None,
        raw_text=raw_text or None,
        clean_text=normalize_document_text(raw_text) if raw_text else None,
        parse_status="parsed",
        parse_error=None,
        has_text=1 if raw_text else 0,
        is_scanned=0,
        ocr_status=None,
    )


def analyze_pdf(file_path: Path, cfg: AppConfig) -> tuple[int, str, str]:
    try:
        reader = PdfReader(str(file_path))
    except (EmptyFileError, PdfReadError, ValueError):
        return 0, "", ""
    total_pages = len(reader.pages)
    cheap_pages = min(cfg.document_rules.cheap_first_pages, total_pages)
    scan_toc_pages = min(cfg.document_rules.cheap_scan_toc_pages, total_pages)

    first_text_chunks: list[str] = []
    toc_text_chunks: list[str] = []
    for idx in range(scan_toc_pages):
        text = (reader.pages[idx].extract_text() or "").strip()
        if not text:
            continue
        if idx < cheap_pages:
            first_text_chunks.append(text)
        if re.search(r"\b(содержание|оглавление)\b", text.lower()):
            toc_text_chunks.append(text)

    cheap_text = "\n\n".join(first_text_chunks + toc_text_chunks)[:30000]
    relevant_text = extract_relevant_pdf_text(reader, cfg, total_pages)
    return total_pages, cheap_text, relevant_text


def extract_relevant_pdf_text(reader: PdfReader, cfg: AppConfig, total_pages: int) -> str:
    include_keywords = normalized_keywords(cfg.document_rules.include_keywords)
    exclude_keywords = normalized_keywords(cfg.document_rules.exclude_keywords)
    include_matcher = KeywordMatcher(
        include_keywords,
        use_lemmas=cfg.document_rules.enable_lemmatization,
    )
    exclude_matcher = KeywordMatcher(
        exclude_keywords,
        use_lemmas=cfg.document_rules.enable_lemmatization,
    )
    output_chunks: list[str] = []
    selected_pages = 0
    scan_pages = min(total_pages, max(cfg.document_rules.cheap_first_pages, MAX_RELEVANT_PDF_SCAN_PAGES))
    for idx in range(scan_pages):
        text = (reader.pages[idx].extract_text() or "").strip()
        if not text:
            continue
        include_hits = len(include_matcher.match(text))
        exclude_hits = len(exclude_matcher.match(text))
        if include_hits == 0 and idx >= cfg.document_rules.cheap_first_pages:
            continue
        if exclude_hits > include_hits and include_hits == 0:
            continue
        output_chunks.append(f"[PAGE {idx + 1}]\n{text[:5000]}")
        selected_pages += 1
        if selected_pages >= cfg.document_rules.max_relevant_pages:
            break

    if not output_chunks:
        fallback = []
        for idx in range(min(cfg.document_rules.cheap_first_pages, total_pages)):
            text = (reader.pages[idx].extract_text() or "").strip()
            if text:
                fallback.append(f"[PAGE {idx + 1}]\n{text[:5000]}")
        return "\n\n".join(fallback)
    return "\n\n".join(output_chunks)


def read_text_preview(file_path: Path) -> str:
    try:
        return file_path.read_text(encoding="utf-8", errors="ignore")[:30000]
    except Exception:
        return ""


def compute_keyword_score(text: str, cfg: AppConfig) -> float:
    include_keywords = normalized_keywords(cfg.document_rules.include_keywords)
    exclude_keywords = normalized_keywords(cfg.document_rules.exclude_keywords)
    weights = {k.lower(): float(v) for k, v in cfg.document_rules.keyword_weights.items()}
    include_matcher = KeywordMatcher(
        include_keywords,
        use_lemmas=cfg.document_rules.enable_lemmatization,
    )
    exclude_matcher = KeywordMatcher(
        exclude_keywords,
        use_lemmas=cfg.document_rules.enable_lemmatization,
    )

    score = 0.0
    for kw in include_matcher.match(text):
        score += weights.get(kw.lower(), 1.0)
    for kw in exclude_matcher.match(text):
        score -= abs(weights.get(kw.lower(), 0.7))
    return score


def normalized_keywords(values: list[str]) -> list[str]:
    return [v.strip().lower() for v in values if v and v.strip()]


def score_with_ollama(text: str, cfg: AppConfig) -> float:
    if not text.strip():
        return 0.0
    prompt = (
        "Оцени релевантность документа для инфраструктуры терминалов и портовой логистики. "
        "Верни только JSON вида {\"score\": число от 0 до 3, \"reason\": \"кратко\"}.\n\n"
        f"Текст:\n{text[:7000]}"
    )
    raw = ollama_generate_text(
        base_url=cfg.ollama.url,
        model=cfg.ollama.chat_model,
        prompt=prompt,
        timeout=cfg.document_rules.llm_timeout_sec,
        expect_json=True,
    )
    parsed = json.loads(raw)
    score = float(parsed.get("score", 0.0))
    return max(0.0, min(score, 3.0))


def ollama_generate_text(
    base_url: str,
    model: str,
    prompt: str,
    timeout: int,
    expect_json: bool,
) -> str:
    generate_resp = requests.post(
        f"{base_url.rstrip('/')}/api/generate",
        json={
            "model": model,
            "prompt": prompt,
            "stream": False,
            **({"format": "json"} if expect_json else {}),
        },
        timeout=timeout,
    )
    if generate_resp.status_code < 400:
        data = generate_resp.json()
        return (data.get("response") or "").strip()

    chat_resp = requests.post(
        f"{base_url.rstrip('/')}/api/chat",
        json={
            "model": model,
            "messages": [{"role": "user", "content": prompt}],
            "stream": False,
            **({"format": "json"} if expect_json else {}),
        },
        timeout=timeout,
    )
    if chat_resp.status_code < 400:
        data = chat_resp.json()
        message = data.get("message") if isinstance(data, dict) else {}
        if isinstance(message, dict):
            return (message.get("content") or "").strip()
        return ""

    if generate_resp.status_code in (404, 405) and chat_resp.status_code in (404, 405):
        raise LlmScoringUnavailable(f"Ollama endpoints unavailable at {base_url}")
    chat_resp.raise_for_status()
    generate_resp.raise_for_status()
    return ""


def save_relevant_text(extracted_dir: str, announcement_id: int, file_stem: str, text: str) -> str:
    target_dir = resolve_announcement_dir(extracted_dir, announcement_id)
    target_dir.mkdir(parents=True, exist_ok=True)
    path = target_dir / f"{sanitize_stem(file_stem)}_relevant.txt"
    if path.exists():
        path = target_dir / f"{sanitize_stem(file_stem)}_{int(datetime.now(UTC).timestamp())}_relevant.txt"
    path.write_text(make_utf8_writable_text(text), encoding="utf-8")
    return str(path)


def make_utf8_writable_text(text: str) -> str:
    return text.encode("utf-8", errors="replace").decode("utf-8")


def save_document_text_variants(
    extracted_dir: str,
    announcement_id: int,
    file_id: int,
    file_stem: str,
    raw_text: str | None,
    clean_text: str | None,
) -> tuple[str | None, str | None]:
    target_dir = resolve_announcement_dir(extracted_dir, announcement_id) / "m7_texts"
    target_dir.mkdir(parents=True, exist_ok=True)
    safe_stem = sanitize_stem(file_stem)
    raw_path = target_dir / f"{safe_stem}_{file_id}_raw.txt"
    clean_path = target_dir / f"{safe_stem}_{file_id}_clean.txt"
    stored_raw: str | None = None
    stored_clean: str | None = None
    if raw_text is not None:
        raw_path.write_text(make_utf8_writable_text(raw_text), encoding="utf-8")
        stored_raw = str(raw_path)
    if clean_text is not None:
        clean_path.write_text(make_utf8_writable_text(clean_text), encoding="utf-8")
        stored_clean = str(clean_path)
    return stored_raw, stored_clean


def persist_document_text_row(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    announcement_id: int,
    file_id: int,
    file_name: str,
    file_path: str,
    source_archive_path: str | None,
    path_inside_archive: str | None,
    ovos_notice_url: str | None,
    materials_url: str | None,
    ovos_notice_published_at: str | None,
    materials_downloaded_at: str | None,
    extracted: ExtractedDocumentText,
    is_relevant: int,
    relevance_score: float | None,
    document_classification: DocumentClassificationResult | None,
    special_materials_detected: list[str] | None,
    manual_review_flag: int,
    manual_review_reason: str | None,
) -> int:
    created_at = datetime.now(UTC).isoformat()
    raw_text_path, clean_text_path = save_document_text_variants(
        extracted_dir=cfg.paths.extracted_dir,
        announcement_id=announcement_id,
        file_id=file_id,
        file_stem=Path(file_name).stem,
        raw_text=extracted.raw_text,
        clean_text=extracted.clean_text,
    )
    return upsert_document_text(
        conn,
        DocumentTextForUpsert(
            announcement_id=announcement_id,
            file_id=file_id,
            document_name=file_name,
            document_path=file_path,
            source_archive_path=source_archive_path,
            path_inside_archive=path_inside_archive,
            ovos_notice_url=ovos_notice_url,
            materials_url=materials_url,
            ovos_notice_published_at=ovos_notice_published_at,
            materials_downloaded_at=materials_downloaded_at,
            raw_text_path=raw_text_path,
            clean_text_path=clean_text_path,
            page_count=extracted.page_count,
            parse_status=extracted.parse_status,
            parse_error=extracted.parse_error,
            has_text=extracted.has_text,
            is_scanned=extracted.is_scanned,
            ocr_status=extracted.ocr_status,
            is_relevant=is_relevant,
            relevance_score=relevance_score,
            document_type=document_classification.document_type if document_classification else None,
            document_role_rank=document_classification.document_role_rank if document_classification else None,
            project_scope_hint=document_classification.project_scope_hint if document_classification else None,
            profile_hint=document_classification.profile_hint if document_classification else None,
            classification_confidence=document_classification.classification_confidence if document_classification else None,
            classification_reason=document_classification.classification_reason if document_classification else None,
            classification_signals_json=document_classification.signals if document_classification else None,
            special_materials_detected_json=special_materials_detected,
            manual_review_flag=manual_review_flag,
            manual_review_reason=manual_review_reason,
            created_at=created_at,
            updated_at=created_at,
        ),
    )


def persist_source_chunks_for_text(
    conn: sqlite3.Connection,
    document_text_id: int,
    announcement_id: int,
    file_id: int,
    file_name: str,
    clean_text: str | None,
    is_relevant: int,
    document_classification: DocumentClassificationResult | None = None,
) -> list[str]:
    if not is_relevant or not clean_text:
        return replace_source_chunks(conn, document_text_id, [])

    records = build_source_chunk_records(
        announcement_id=announcement_id,
        document_text_id=document_text_id,
        file_id=file_id,
        file_name=file_name,
        text=clean_text,
        document_type=document_classification.document_type if document_classification else None,
        document_role_rank=document_classification.document_role_rank if document_classification else None,
    )
    return replace_source_chunks(conn, document_text_id, records)


def sync_source_chunk_document_set_type(conn: sqlite3.Connection, announcement_id: int) -> None:
    row = conn.execute(
        "SELECT document_set_type FROM project_cards WHERE announcement_id = ?",
        (announcement_id,),
    ).fetchone()
    if row is None:
        return
    conn.execute(
        """
        UPDATE source_chunks
        SET document_set_type = ?
        WHERE announcement_id = ?
          AND document_set_type IS NULL
        """,
        (row["document_set_type"], announcement_id),
    )


def persist_document_fragments_for_text(
    conn: sqlite3.Connection,
    document_text_id: int,
    announcement_id: int,
    file_id: int,
    clean_text: str | None,
    is_relevant: int,
    document_classification: DocumentClassificationResult | None = None,
) -> list[PersistedFragment]:
    if not is_relevant or not clean_text:
        replace_document_fragments(conn, document_text_id, [])
        return []

    candidates = select_target_fragments(
        clean_text,
        document_type=document_classification.document_type if document_classification else None,
        document_role_rank=document_classification.document_role_rank if document_classification else None,
    )
    annotate_candidate_fragments(
        candidates,
        document_role_rank=document_classification.document_role_rank if document_classification else None,
    )
    records = [
        DocumentFragmentRecord(
            announcement_id=announcement_id,
            file_id=file_id,
            fragment_index=index,
            fragment_text=item.fragment_text,
            page_from=None,
            page_to=None,
            char_start=item.char_start,
            char_end=item.char_end,
            selection_reason=item.selection_reason,
            parse_quality=item.parse_quality,
            fragment_kind=item.annotation.fragment_kind if item.annotation else None,
            fragment_format=item.annotation.fragment_format if item.annotation else None,
            topic_primary=item.annotation.topic_primary if item.annotation else None,
            topic_secondary_json=item.annotation.topic_secondary if item.annotation else None,
            fragment_role=item.annotation.fragment_role if item.annotation else None,
            source_scope=item.annotation.source_scope if item.annotation else None,
            fact_candidate_types_json=item.annotation.fact_candidate_types if item.annotation else None,
            fact_extraction_mode=item.annotation.fact_extraction_mode if item.annotation else None,
            brief_extractive=item.annotation.brief_extractive if item.annotation else None,
            brief_status=item.annotation.brief_status if item.annotation else None,
            evidence_priority=item.annotation.evidence_priority if item.annotation else None,
            evidence_reason=item.annotation.evidence_reason if item.annotation else None,
            llm_action=item.annotation.llm_action if item.annotation else None,
            fragment_confidence=item.annotation.confidence if item.annotation else None,
            inline_blocks_json={
                "section_heading": item.section_heading,
                "section_type": item.section_type,
                "section_confidence": item.section_confidence,
                "fragment_annotation_signals": item.annotation.signals if item.annotation else None,
            }
            if item.section_type or item.section_heading or item.annotation
            else None,
            is_duplicate=0,
            duplicate_of_fragment_id=None,
            created_at=datetime.now(UTC).isoformat(),
        )
        for index, item in enumerate(candidates)
    ]
    fragment_ids = replace_document_fragments(conn, document_text_id, records)
    return [
        PersistedFragment(fragment_id=fragment_id, fragment=fragment)
        for fragment_id, fragment in zip(fragment_ids, candidates, strict=False)
    ]


def annotate_candidate_fragments(
    candidates: list[CandidateFragment],
    *,
    document_role_rank: str | None,
) -> None:
    for item in candidates:
        item.annotation = classify_project_fragment(
            fragment_text=item.fragment_text,
            selection_reason=item.selection_reason,
            parse_quality=item.parse_quality,
            section_heading=item.section_heading,
            section_type=item.section_type,
            document_role_rank=document_role_rank,
        )


def persist_document_facts_for_text(
    conn: sqlite3.Connection,
    document_text_id: int,
    announcement_id: int,
    persisted_fragments: list[PersistedFragment],
    document_classification: DocumentClassificationResult | None = None,
) -> list[int]:
    if not persisted_fragments:
        return replace_document_facts(conn, document_text_id, [])
    if document_classification and document_classification.document_role_rank == "exclude_from_primary_profile":
        return replace_document_facts(conn, document_text_id, [])

    document_role_rank = document_classification.document_role_rank if document_classification else None
    facts: list[DocumentFactRecord] = []
    for item in persisted_fragments:
        if item.fragment.annotation and item.fragment.annotation.fact_extraction_mode != "rule_extract":
            continue
        if item.fragment.annotation and item.fragment.annotation.fragment_role == "core_evidence":
            fact_allowed = True
        else:
            fact_allowed, _ = fact_gate_for_section(
                document_role_rank=document_role_rank,
                section_type=item.fragment.section_type,
            )
            if not fact_allowed:
                continue
        extracted = extract_facts_from_fragment(item, announcement_id)
        if item.fragment.annotation:
            extracted = filter_facts_by_fragment_annotation(extracted, item.fragment.annotation)
        facts.extend(extracted)
    return replace_document_facts(conn, document_text_id, facts)


def filter_facts_by_fragment_annotation(
    facts: list[DocumentFactRecord],
    annotation: FragmentAnnotation,
) -> list[DocumentFactRecord]:
    allowed = set(annotation.fact_candidate_types)
    expanded_allowed = set(allowed)
    if "annual_capacity" in allowed or "cargo_capacity" in allowed:
        expanded_allowed.update({"annual_capacity", "line_capacity"})
    if "object_location" in allowed:
        expanded_allowed.update({"object_location", "water_area", "land_plot", "region"})
    if "port" in allowed:
        expanded_allowed.add("port")
    if "customer" in allowed:
        expanded_allowed.add("customer")
    if "project_kind" in allowed:
        expanded_allowed.add("project_kind")
    if "cargo_type" in allowed:
        expanded_allowed.add("cargo_type")
    return [fact for fact in facts if fact.fact_type in expanded_allowed]


def sanitize_stem(value: str) -> str:
    stem = sanitize_filename_stem(value.strip())
    if len(stem) <= 48:
        return stem
    digest = hashlib.sha1(value.encode("utf-8", errors="ignore")).hexdigest()[:8]
    keep = max(8, 48 - len(digest) - 1)
    return f"{stem[:keep].rstrip('._-')}_{digest}"


def normalize_document_text(value: str) -> str:
    lines: list[str] = []
    for raw_line in (value or "").splitlines():
        line = re.sub(r"[ \t]+", " ", raw_line).strip()
        if is_sheet_stamp_line(line):
            continue
        if line:
            lines.append(line)
        elif lines and lines[-1] != "":
            lines.append("")
    while lines and lines[-1] == "":
        lines.pop()
    return normalize_extracted_text_for_rules(dedupe_repeated_lines("\n".join(lines)))


def normalize_extracted_text_for_rules(value: str) -> str:
    return normalize_domain_ocr_splits(value)


def is_sheet_stamp_line(line: str) -> bool:
    text_low = (line or "").strip().lower()
    if not text_low:
        return False
    hits = sum(1 for marker in SUMMARY_HEADER_MARKERS if marker in text_low)
    if hits >= 3:
        return True
    if text_low.startswith("инв.№") or text_low.startswith("взам. инв."):
        return True
    if re.fullmatch(r"(изм\.?|лист|дата|подп\.?|№\s*док\.?|\d+[\s./-]*){3,}", text_low):
        return True
    return False


def dedupe_repeated_lines(text: str) -> str:
    result: list[str] = []
    previous_line = None
    repeat_count = 0
    for line in text.splitlines():
        if line == previous_line:
            repeat_count += 1
            if repeat_count >= 2:
                continue
        else:
            previous_line = line
            repeat_count = 0
        result.append(line)
    return "\n".join(result)


def select_target_fragments(
    clean_text: str,
    *,
    document_type: str | None = None,
    document_role_rank: str | None = None,
) -> list[CandidateFragment]:
    section_candidates = select_target_fragments_by_section(
        clean_text,
        document_type=document_type,
        document_role_rank=document_role_rank,
    )
    if section_candidates is not None:
        return section_candidates
    return select_target_fragments_by_blocks(clean_text)


def select_target_fragments_by_section(
    clean_text: str,
    *,
    document_type: str | None,
    document_role_rank: str | None,
) -> list[CandidateFragment] | None:
    selected: list[CandidateFragment] = []
    sections = extract_document_sections(clean_text)
    if not sections:
        return None
    for section in sections:
        should_select, reason = should_select_section(
            section,
            document_type=document_type,
            document_role_rank=document_role_rank,
        )
        if not should_select:
            continue
        selected.extend(build_section_candidate_fragments(section, reason))
        if len(selected) >= 48:
            break
    return dedupe_candidate_fragments(selected[:48])


def build_section_candidate_fragments(section, reason: str) -> list[CandidateFragment]:
    blocks = split_text_blocks(section.text, base_offset=section.char_start)
    if not blocks:
        return []
    output: list[CandidateFragment] = []
    for index, block in enumerate(blocks):
        block_text = trim_section_text(str(block["text"]), max_chars=2500)
        if len(block_text) < min_section_block_length(section.section_type):
            continue
        block_kind, _ = classify_text_block(block_text, block_text.lower())
        if block_kind == "layout_noise":
            continue
        previous_text = str(blocks[index - 1]["text"]) if index > 0 else None
        score, block_reason, scored_kind = score_text_block(block_text, previous_text)
        block_kind = scored_kind or block_kind
        if not should_keep_section_block(section.section_type, block_text, score):
            continue
        output.append(
            CandidateFragment(
                fragment_text=block_text,
                char_start=int(block["char_start"]),
                char_end=int(block["char_end"]),
                selection_reason=f"{reason};section_first;section_block;{section.reason};{block_reason}",
                parse_quality=block_kind,
                section_heading=section.heading,
                section_type=section.section_type,
                section_confidence=section.confidence,
            )
        )
    if output:
        return output[:12]
    return build_fallback_section_candidate(section, reason)


def min_section_block_length(section_type: str | None) -> int:
    if section_type == "project_description":
        return 35
    if section_type in {"location", "cargo", "capacity", "operating_mode", "staff"}:
        return 60
    return 90


def should_keep_section_block(section_type: str | None, text: str, score: int) -> bool:
    text_low = text.lower()
    if score >= 2:
        return True
    section_markers = SECTION_BLOCK_SIGNALS.get(section_type or "", [])
    if section_markers and count_signal_hits(text_low, section_markers) >= 1:
        return True
    if section_type in {"location", "cargo", "capacity"} and score >= 1:
        return True
    return False


SECTION_BLOCK_SIGNALS = {
    "project_description": ["заказчик", "наименование объекта", "намечаемая деятельность", "цель реализации"],
    "location": ["расположен", "местоположение", "место реализации", "адрес", "акватории", "морского порта", "кадастров"],
    "capacity": ["грузооборот", "проектная мощность", "годовой объем", "т/год", "тонн в год", "тонн/год", "млн т", "тыс. т"],
    "cargo": ["номенклатура", "виды грузов", "перевалка", "перегрузка", "грузов"],
    "technology": ["технологический процесс", "схема перевалки", "прием груза", "отгрузка", "погрузка", "разгрузка"],
    "equipment": ["оборудование", "конвейер", "перегружатель", "кран", "погрузчик", "судопогрузочная"],
    "rail": ["железнодорож", "ж.д.", "подъездной путь", "вагон", "станция"],
    "berths": ["причал", "швартов", "кордон", "глубина", "шпунт", "сваи"],
    "warehouses": ["склад", "силос", "резервуар", "емкость", "накопитель"],
    "vessels": ["судно", "танкер", "балкер", "дедвейт", "осадка"],
    "land": ["земельный участок", "кадастров", "землепольз", "сервитут"],
}


def build_fallback_section_candidate(section, reason: str) -> list[CandidateFragment]:
    fragment_text = trim_section_text(section.text, max_chars=2500)
    if len(fragment_text) < min_section_block_length(section.section_type):
        return []
    block_kind, _ = classify_text_block(fragment_text, fragment_text.lower())
    if block_kind == "layout_noise":
        return []
    return [
        CandidateFragment(
            fragment_text=fragment_text,
            char_start=section.char_start,
            char_end=min(section.char_end, section.char_start + len(fragment_text)),
            selection_reason=f"{reason};section_fallback;{section.reason}",
            parse_quality=block_kind,
            section_heading=section.heading,
            section_type=section.section_type,
            section_confidence=section.confidence,
        )
    ]


def trim_section_text(text: str, max_chars: int = 6000) -> str:
    value = (text or "").strip()
    if len(value) <= max_chars:
        return value
    return value[:max_chars].rsplit("\n", 1)[0].strip() or value[:max_chars].strip()


def dedupe_candidate_fragments(fragments: list[CandidateFragment]) -> list[CandidateFragment]:
    seen: set[str] = set()
    output: list[CandidateFragment] = []
    for fragment in fragments:
        key = re.sub(r"\W+", "", fragment.fragment_text.lower())[:500]
        if key in seen:
            continue
        seen.add(key)
        output.append(fragment)
    return output


def select_target_fragments_by_blocks(clean_text: str) -> list[CandidateFragment]:
    blocks = split_text_blocks(clean_text)
    selected: list[CandidateFragment] = []
    for index, block in enumerate(blocks):
        score, reason, block_kind = score_text_block(
            text=block["text"],
            previous_text=blocks[index - 1]["text"] if index > 0 else None,
        )
        if score < 2:
            continue
        selected.append(
            CandidateFragment(
                fragment_text=block["text"],
                char_start=block["char_start"],
                char_end=block["char_end"],
                selection_reason=reason,
                parse_quality=block_kind,
            )
        )
    return merge_adjacent_fragments(selected, clean_text)


def split_text_blocks(text: str, *, base_offset: int = 0) -> list[dict[str, int | str]]:
    blocks: list[dict[str, int | str]] = []
    for match in re.finditer(r"\S[\s\S]*?(?=\n{2,}\S|\Z)", text):
        block_text = match.group(0).strip()
        if not block_text:
            continue
        blocks.append(
            {
                "text": block_text,
                "char_start": base_offset + match.start(),
                "char_end": base_offset + match.end(),
            }
        )
    return blocks


def score_text_block(text: str, previous_text: str | None) -> tuple[int, str, str]:
    text_low = text.lower()
    if is_table_of_contents_block(text):
        return -10, "table_of_contents", "layout_noise"
    heading = detect_heading(text, previous_text)
    score = 0
    reasons: list[str] = []

    if heading and contains_any(heading.lower(), POSITIVE_HEADING_GROUPS):
        score += 3
        reasons.append("positive_heading")
    if heading and contains_any(heading.lower(), NEGATIVE_HEADING_GROUPS):
        score -= 3
        reasons.append("negative_heading")

    signal_hits = count_signal_hits(text_low, POSITIVE_CONTENT_SIGNALS)
    if signal_hits >= 3:
        score += 2
        reasons.append("positive_content_dense")
    elif signal_hits >= 1:
        score += 1
        reasons.append("positive_content_sparse")

    quantitative_hits = count_quantitative_hits(text_low)
    if quantitative_hits >= 2:
        score += 1
        reasons.append("quantitative_context")

    if contains_any(text_low, NEGATIVE_HEADING_GROUPS) and signal_hits == 0:
        score -= 2
        reasons.append("negative_topic")

    block_kind, structure_reasons = classify_text_block(text, text_low)
    reasons.extend(structure_reasons)
    if block_kind == "layout_noise":
        score -= 4

    return score, ";".join(reasons) if reasons else "weak_signal", block_kind


def classify_text_block(text: str, text_low: str) -> tuple[str, list[str]]:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    words = re.findall(r"\b\w+\b", text_low, flags=re.UNICODE)
    alpha_words = [word for word in words if re.search(r"[A-Za-zА-Яа-яЁё]", word)]
    numeric_words = [word for word in words if any(ch.isdigit() for ch in word)]
    short_lines = [line for line in lines if len(line) <= 6]
    sentence_like_lines = [line for line in lines if len(line.split()) >= 5]

    marker_hits = count_signal_hits(text_low, LAYOUT_NOISE_MARKERS)
    structured_hits = count_signal_hits(text_low, STRUCTURED_DATA_MARKERS)
    repeated_short_token_hits = count_repeated_short_tokens(alpha_words)
    dense_numeric_sequences = len(re.findall(r"(?:\d+[.,-]?\d*\s*){8,}", text))

    line_count = max(1, len(lines))
    word_count = max(1, len(words))
    short_line_ratio = len(short_lines) / line_count
    numeric_ratio = len(numeric_words) / word_count
    sentence_ratio = len(sentence_like_lines) / line_count

    reasons: list[str] = []
    if marker_hits >= 2:
        reasons.append("layout_markers")
    if dense_numeric_sequences >= 1:
        reasons.append("dense_numeric_sequences")
    if repeated_short_token_hits >= 2:
        reasons.append("repeated_short_tokens")

    if (
        marker_hits >= 2
        or dense_numeric_sequences >= 2
        or (
            numeric_ratio >= 0.35
            and short_line_ratio >= 0.45
            and sentence_ratio <= 0.2
            and structured_hits == 0
        )
        or (
            repeated_short_token_hits >= 2
            and numeric_ratio >= 0.2
            and sentence_ratio <= 0.2
        )
    ):
        return "layout_noise", reasons or ["layout_noise"]

    if structured_hits >= 1 or (numeric_ratio >= 0.18 and sentence_ratio <= 0.5):
        return "structured", ["structured_data"]

    return "descriptive", ["descriptive_text"]


def count_repeated_short_tokens(alpha_words: list[str]) -> int:
    counts: dict[str, int] = {}
    for word in alpha_words:
        token = word.strip().lower()
        if len(token) > 4:
            continue
        counts[token] = counts.get(token, 0) + 1
    return sum(1 for count in counts.values() if count >= 6)


def is_table_of_contents_block(text: str) -> bool:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) < 4:
        return False
    toc_hits = 0
    for line in lines[:20]:
        normalized = re.sub(r"\s+", " ", line)
        if re.search(r"\.{5,}\s*\d+\s*$", normalized):
            toc_hits += 1
        elif re.match(r"^\d+(\.\d+)*\s+.+\s+\d+\s*$", normalized):
            toc_hits += 1
    heading_low = lines[0].lower()
    if "содержание" in heading_low or "оглавление" in heading_low:
        return True
    return toc_hits >= 3


def detect_heading(text: str, previous_text: str | None) -> str | None:
    first_line = text.splitlines()[0].strip()
    if is_heading_line(first_line):
        return first_line
    if previous_text:
        prev_last_line = previous_text.splitlines()[-1].strip()
        if is_heading_line(prev_last_line):
            return prev_last_line
    return None


def is_heading_line(line: str) -> bool:
    if not line or len(line) > 180:
        return False
    if line.endswith((".", ";", ":")) and len(line.split()) > 8:
        return False
    return (
        len(line.split()) <= 12
        or bool(re.match(r"^\d+(\.\d+)*\s+", line))
        or line.isupper()
    )


def contains_any(text: str, patterns: list[str]) -> bool:
    return any(pattern in text or pattern.lower() in text for pattern in patterns)


def count_signal_hits(text: str, patterns: list[str]) -> int:
    return sum(1 for pattern in patterns if pattern in text or pattern.lower() in text)


def count_quantitative_hits(text: str) -> int:
    patterns = [
        r"\b\d+[.,]?\d*\s*(м|м2|м3|га|т/год|тыс\.?\s*т/год|млн\.?\s*т/год)\b",
        r"\bинн\b",
        r"\bогрн\b",
        r"\bкадастров",
    ]
    return sum(1 for pattern in patterns if re.search(pattern, text))


def merge_adjacent_fragments(fragments: list[CandidateFragment], source_text: str) -> list[CandidateFragment]:
    if not fragments:
        return []
    merged: list[CandidateFragment] = [fragments[0]]
    for fragment in fragments[1:]:
        current = merged[-1]
        if current.char_end is None or fragment.char_start is None:
            merged.append(fragment)
            continue
        gap = source_text[current.char_end : fragment.char_start]
        if gap.count("\n") <= 3 and len(gap) <= 300:
            merged[-1] = CandidateFragment(
                fragment_text=(current.fragment_text + "\n\n" + fragment.fragment_text).strip(),
                char_start=current.char_start,
                char_end=fragment.char_end,
                selection_reason=current.selection_reason + ";merged_window",
                parse_quality=current.parse_quality,
            )
            continue
        merged.append(fragment)
    return merged


def extract_facts_from_fragment(item: PersistedFragment, announcement_id: int) -> list[DocumentFactRecord]:
    text = normalize_extracted_text_for_rules(item.fragment.fragment_text)
    text_low = text.lower()
    time_scope = detect_time_scope(text_low)
    created_at = datetime.now(UTC).isoformat()
    facts: list[DocumentFactRecord] = []

    organization_role_facts = extract_organization_role_facts(text)
    if not any(fact_type == "customer" for fact_type, _ in organization_role_facts):
        customer = extract_customer_name(text)
        if customer:
            organization_role_facts.append(("customer", customer))
    for fact_type, organization in organization_role_facts:
        facts.append(
            make_fact(
                fragment_id=item.fragment_id,
                announcement_id=announcement_id,
                fact_type=fact_type,
                raw_text=organization,
                normalized_value={"value": organization, "role": fact_type},
                display_value=organization,
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
            )
        )

    if not is_normative_reference_context(text_low) and item.fragment.section_type != "vessels":
        for port in extract_port_names(text):
            facts.append(
                make_fact(
                    fragment_id=item.fragment_id,
                    announcement_id=announcement_id,
                    fact_type="port",
                    raw_text=port,
                    normalized_value={"value": port},
                    display_value=port,
                    time_scope=time_scope,
                    confidence="medium",
                    created_at=created_at,
                )
            )

    object_location = extract_object_location(text)
    if object_location:
        facts.append(
            make_fact(
                fragment_id=item.fragment_id,
                announcement_id=announcement_id,
                fact_type="object_location",
                raw_text=object_location,
                normalized_value={"value": object_location},
                display_value=object_location,
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
            )
        )
    for location_fact_type, location_value in extract_location_role_facts(text):
        facts.append(
            make_fact(
                fragment_id=item.fragment_id,
                announcement_id=announcement_id,
                fact_type=location_fact_type,
                raw_text=location_value,
                normalized_value={"value": location_value, "role": location_fact_type},
                display_value=location_value,
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
            )
        )

    operating_mode = extract_operating_mode(text)
    if operating_mode:
        facts.append(
            make_fact(
                fragment_id=item.fragment_id,
                announcement_id=announcement_id,
                fact_type="operating_mode",
                raw_text=operating_mode,
                normalized_value={"value": operating_mode},
                display_value=operating_mode,
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
            )
        )

    staff_count = extract_staff_count(text)
    if staff_count is not None:
        facts.append(
            make_fact(
                fragment_id=item.fragment_id,
                announcement_id=announcement_id,
                fact_type="staff_count",
                raw_text=str(staff_count),
                normalized_value={"value": staff_count},
                display_value=str(staff_count),
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
            )
        )

    for cargo in extract_cargo_types(text_low, section_type=item.fragment.section_type):
        facts.append(
            make_fact(
                fragment_id=item.fragment_id,
                announcement_id=announcement_id,
                fact_type="cargo_type",
                raw_text=cargo,
                normalized_value={"value": cargo},
                display_value=cargo,
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
            )
        )

    for capacity in extract_annual_capacities(text):
        if capacity["role"] == "not_project_capacity":
            continue
        capacity_fact_type = "line_capacity" if capacity["role"] == "line_capacity" else "annual_capacity"
        facts.append(
            make_fact(
                fragment_id=item.fragment_id,
                announcement_id=announcement_id,
                fact_type=capacity_fact_type,
                raw_text=capacity["raw"],
                normalized_value={
                    "value": capacity["value"],
                    "unit": capacity["unit"],
                    "role": capacity["role"],
                    "cargo_hint": capacity.get("cargo_hint"),
                },
                display_value=str(capacity["value"]),
                fact_subtype=capacity["role"],
                unit=capacity["unit"],
                time_scope=time_scope,
                confidence=capacity["confidence"],
                created_at=created_at,
                is_project_total=1
                if capacity["role"] == "project_total" and capacity["unit"] != "тыс. т/час"
                else 0,
            )
        )

    facts.extend(
        extract_berth_facts(
            text,
            item.fragment_id,
            announcement_id,
            time_scope,
            created_at,
            item.fragment.parse_quality,
        )
    )
    facts.extend(extract_warehouse_facts(text, item.fragment_id, announcement_id, time_scope, created_at))
    facts.extend(extract_rail_facts(text, item.fragment_id, announcement_id, time_scope, created_at))

    summary_type = detect_summary_fact_type(text_low, item.fragment.parse_quality)
    if summary_type:
        facts.append(
            make_fact(
                fragment_id=item.fragment_id,
                announcement_id=announcement_id,
                fact_type=summary_type,
                raw_text=text,
                normalized_value={"summary": summarize_fragment(text)},
                display_value=summarize_fragment(text),
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
            )
        )

    return facts


def make_fact(
    fragment_id: int,
    announcement_id: int,
    fact_type: str,
    raw_text: str,
    normalized_value: dict | None,
    display_value: str | None,
    time_scope: str,
    confidence: str,
    created_at: str,
    *,
    fact_subtype: str | None = None,
    object_type: str | None = "project",
    object_key: str | None = "project_total",
    unit: str | None = None,
    is_project_total: int = 0,
) -> DocumentFactRecord:
    return DocumentFactRecord(
        fragment_id=fragment_id,
        announcement_id=announcement_id,
        fact_type=fact_type,
        fact_subtype=fact_subtype,
        object_type=object_type,
        object_key=object_key,
        raw_text=raw_text,
        normalized_value_json=normalized_value,
        display_value=display_value,
        unit=unit,
        time_scope=time_scope,
        confidence=confidence,
        is_project_total=is_project_total,
        page_from=None,
        page_to=None,
        created_at=created_at,
    )


def detect_time_scope(text_low: str) -> str:
    current_markers = ["в настоящее время", "существующ", "эксплуат", "осуществляет деятельность", "действующ"]
    planned_markers = ["планируется", "предусмотрено", "проектом предусмотрено", "будет", "намечается", "проектная"]
    has_current = any(marker in text_low for marker in current_markers)
    has_planned = any(marker in text_low for marker in planned_markers)
    if has_current and has_planned:
        return "mixed"
    if has_planned:
        return "planned_state"
    if has_current:
        return "current_state"
    return "unknown"


def extract_customer_name(text: str) -> str | None:
    labeled_patterns = [
        r"(?:заказчик|технический\s+заказчик|застройщик|инициатор\s+деятельности)\s*[:\-]\s*([^\n.;]+(?:\n[^\n.;]+){0,2})",
    ]
    for pattern in labeled_patterns:
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if not match:
            continue
        value = match.group(1).strip()
        return normalize_organization_name(value) or re.sub(r"\s+", " ", value).strip()[:500]
    for match in re.finditer(
        r"\b(?:ООО|АО|ПАО|ЗАО|ОАО|ИП|ФГУП|ГУП|МУП|ФГБУ)\s+[\"«]?[А-ЯA-ZЁ][^\"»\n,;]{2,}[\"»]?",
        text,
        flags=re.IGNORECASE,
    ):
        context = text[max(0, match.start() - 180) : match.start()].lower()
        if any(marker in context for marker in ("заказчик", "застройщик", "инициатор деятельности", "деятельность")):
            return match.group(0).strip()[:500]
    return None


def extract_organization_role_facts(text: str) -> list[tuple[str, str]]:
    facts: list[tuple[str, str]] = []

    def add(fact_type: str, value: str | None) -> None:
        normalized = normalize_organization_name(value or "")
        if not normalized:
            return
        key = (fact_type, normalized.lower())
        if key not in {(item_type, item_value.lower()) for item_type, item_value in facts}:
            facts.append((fact_type, normalized))

    role_patterns = [
        ("customer", r"(?:заказчик(?:\s+проектных\s+работ)?|технический\s+заказчик)\s*[:\-]\s*([^\n.;]+(?:\n[^\n.;]+){0,2})"),
        ("developer", r"(?:застройщик|инициатор\s+деятельности)\s*[:\-]\s*([^\n.;]+(?:\n[^\n.;]+){0,2})"),
        ("designer", r"(?:генеральный\s+проектировщик|проектировщик|разработчик\s+документации)\s*[:\-]\s*([^\n.;]+(?:\n[^\n.;]+){0,2})"),
        ("operator", r"(?:оператор|эксплуатирующая\s+организация)\s*[:\-]\s*([^\n.;]+)"),
        ("lessor", r"(?:арендодатель|балансодержатель)\s*[:\-]\s*([^\n.;]+)"),
    ]
    for fact_type, pattern in role_patterns:
        for match in re.finditer(pattern, text, flags=re.IGNORECASE):
            add(fact_type, match.group(1))

    for match in re.finditer(
        r"(?:том|документаци[яи]|материал[ыо])\s+разработан[а-яё\s]*((?:ООО|АО|ПАО|ЗАО|ОАО|ФГУП|ГУП|МУП|ФГБУ)\s+[\"«]?[А-ЯA-ZЁ][^\"»\n,;]{2,}[\"»]?)",
        text,
        flags=re.IGNORECASE,
    ):
        add("designer", match.group(1))

    for pattern in [
        r"деятельность\s+((?:ООО|АО|ПАО|ЗАО|ОАО|ФГУП|ГУП|МУП|ФГБУ)\s+[\"«]?[А-ЯA-ZЁ][^\"»\n,;]{2,}[\"»]?)",
        r"((?:ООО|АО|ПАО|ЗАО|ОАО|ФГУП|ГУП|МУП|ФГБУ)\s+[\"«]?[А-ЯA-ZЁ][^\"»\n,;]{2,}[\"»]?)\s+планирует\s+осуществлять",
    ]:
        for match in re.finditer(pattern, text, flags=re.IGNORECASE):
            add("operator", match.group(1))

    return facts[:10]


def normalize_organization_name(value: str) -> str | None:
    value = re.sub(r"[\r\n\t]+", " ", value)
    value = re.sub(r"\s+", " ", value).strip(" \t\r\n:;,.")
    value = re.split(
        r"\s+(?:почтовый|юридический|фактический)\s+адрес\b|\s+тел\.|\s+e-mail\b",
        value,
        maxsplit=1,
        flags=re.IGNORECASE,
    )[0].strip(" \t\r\n:;,.")
    branch_match = re.search(
        r"\b[А-ЯЁA-Z][А-ЯЁа-яёA-Za-z\- ]{0,80}?\s+бассейнов\w+\s+филиал\s+"
        r"(?:ФГУП|ГУП|МУП|ФГБУ)\s+[\"«]?[А-ЯA-ZЁ][^\"»;,.\n]{2,}[\"»]?",
        value,
        flags=re.IGNORECASE,
    )
    if branch_match:
        value = branch_match.group(0).strip(" \t\r\n:;,.")
    match = re.search(
        r"\b(?:ООО|АО|ПАО|ЗАО|ОАО|ИП|ФГУП|ГУП|МУП|ФГБУ|НПИ)\s+[\"«]?[А-ЯA-ZЁ][^\"»;,.\n]{2,}[\"»]?",
        value,
        flags=re.IGNORECASE,
    )
    if match and not branch_match:
        value = match.group(0).strip(" \t\r\n:;,.")
    value_low = value.lower()
    if not value or len(value) < 4 or len(value) > 180:
        return None
    if any(marker in value_low for marker in ("тел.", "e-mail", "адрес:", "кадастров", "портов")):
        return None
    return value


def extract_port_names(text: str) -> list[str]:
    text = normalize_extracted_text_for_rules(text)
    names: list[str] = []

    def add(value: str) -> None:
        normalized = normalize_port_name(value)
        if not normalized:
            return
        if any(normalized.lower() in existing.lower() for existing in names):
            return
        names[:] = [existing for existing in names if existing.lower() not in normalized.lower()]
        names.append(normalized)

    for match in re.finditer(r"\bморск\w*\s+\bпорт[а-яё]*\b|\bпорт[а-яё]*\b", text, flags=re.IGNORECASE):
        token = match.group(0).lower()
        if token.startswith("портал"):
            continue
        tail = text[match.end() : min(len(text), match.end() + 260)]
        tail = re.split(r"(?:\.\s+[А-ЯЁ]|\n\s*\d+|\n\s*[А-ЯЁ][а-яё]+\s*[:\-])", tail, maxsplit=1)[0]
        for quoted in re.finditer(r"[\"\u00ab]\s*([^\"\u00bb]{3,100}?)\s*[\"\u00bb]", tail):
            prefix = tail[max(0, quoted.start() - 30) : quoted.start()].lower()
            if re.search(r"\b(?:ооо|ао|пао|зао|оао|фгуп|гуп|муп|нпи)\b", prefix):
                continue
            add(quoted.group(1))

    patterns = [
        r"\bморск\w*\s+\bпорт\w*\b\s*[:\-]\s*([^.;]+)",
        r"\bпорт[а-яё]*\b\s*[:\-]\s*([^.;]+)",
        r"\bморск\w*\s+\bпорт[а-яё]*\b\s+([А-ЯA-ZЁ][^.;]+)",
        r"\bпорт[а-яё]*\b\s+([А-ЯA-ZЁ][^.;]+)",
    ]
    for pattern in patterns:
        for match in re.finditer(pattern, text, flags=re.IGNORECASE):
            candidate = match.group(1)
            if "\u00ab" in candidate or '"' in candidate:
                continue
            for part in re.split(r"\s*,\s*(?:[\u2013-]\s*)?(?=[А-ЯA-ZЁ])|\n\s*[\u2013-]\s*", candidate):
                part = re.sub(r"^\s*(?:акватория\s+)?(?:морск\w+\s+)?порт[а-яё]*\s+", "", part, flags=re.IGNORECASE)
                add(part)
    return names[:8]


def normalize_port_name(value: str) -> str | None:
    value = re.sub(r"[\r\n\t]+", " ", value)
    value = re.sub(r"\s+", " ", value).strip(" \t\r\n\"'\u00ab\u00bb:;,.)(")
    value = re.sub(r"\bАхрангельск\b", "Архангельск", value, flags=re.IGNORECASE)
    value = re.sub(r"\bСанкт\s*-\s*Петербург\b", "Санкт-Петербург", value)
    value = re.sub(r"\bСанкт-Петербур\s+г\b", "Санкт-Петербург", value)
    value = re.sub(r"\bУсть\s*-\s*Луга\b", "Усть-Луга", value)
    value = re.sub(
        r"\s+(?:в|на)\s+(?:период\s+)?\d{4}(?:\s*[-\u2013]\s*\d{4})?\s*(?:гг?\.?)?.*$",
        "",
        value,
        flags=re.IGNORECASE,
    )
    value = re.split(
        r"\s+(?:в\s+период|на\s+период|относится|является|разработан[а-яё]*|предусматривает|на\s+основании|согласно|по\s+документ)",
        value,
        maxsplit=1,
        flags=re.IGNORECASE,
    )[0]
    value = re.split(
        r"\s+(?:и\s+)?административно\s+входит|\s+и\s+входит\s+в\s+",
        value,
        maxsplit=1,
        flags=re.IGNORECASE,
    )[0]
    value = re.sub(r"\s+в\s+г\.?$", "", value, flags=re.IGNORECASE)
    value = re.sub(r"\s+в$", "", value, flags=re.IGNORECASE)
    value = re.sub(r"[\"«»].*$", "", value).strip(" \t\r\n\"'\u00ab\u00bb:;,.()")
    value = value.strip(" \t\r\n\"'\u00ab\u00bb:;,.()")
    known_ports = [
        "Большой порт Санкт-Петербург",
        "Пассажирский порт Санкт-Петербург",
        "Санкт-Петербург",
        "Ростов-на-Дону",
        "Новороссийск",
        "Петропавловск-Камчатский",
        "Усть-Луга",
        "Архангельск",
        "Мурманск",
        "Махачкала",
        "Приморск",
        "Высоцк",
        "Тамань",
        "Кавказ",
        "Темрюк",
        "Магадан",
        "Находка",
        "Владивосток",
        "Азов",
        "Ольга",
        "Советская Гавань",
        "Анадырь",
        "Певек",
        "Керчь",
        "Выборг",
        "Калининград",
        "Ванино",
        "Корсаков",
        "Холмск",
    ]
    adjectival_ports = {
        "анадыр": "Анадырь",
        "певек": "Певек",
        "советск": "Советская Гавань",
        "керч": "Керчь",
        "выборг": "Выборг",
        "калининград": "Калининград",
    }
    value_low_before_known = value.lower()
    for stem, port in adjectival_ports.items():
        if re.match(rf"^{stem}[а-яё-]*\s+(?:морск\w*\s+)?порт", value_low_before_known, flags=re.IGNORECASE):
            value = port
            break
    for port in known_ports:
        if re.match(rf"^{re.escape(port)}(?:\b|[\s,.;:])", value, flags=re.IGNORECASE):
            tail = value[len(port) :].lower()
            if any(marker in tail for marker in ("ледокольн", "ледового периода", "обязательн", "постановлен", "распоряжен")):
                return None
            value = port
            break
    text_low = value.lower()
    if not value or len(value) < 3 or len(value) > 120:
        return None
    if is_false_port_name_candidate(value, text_low):
        return None
    if text_low in {"морской", "морского", "морском", "порт", "порта", "портов", "причалов", "отходов"}:
        return None
    if text_low in {"логистик", "порт логистик"}:
        return None
    if "област" in text_low or "край" in text_low:
        return None
    if re.search(r"\b(?:ооо|ао|пао|зао|оао|фгуп|гуп|муп|нпи)\b", text_low):
        return None
    if any(
        marker in text_low
        for marker in (
            "кодекс",
            "отход",
            "инфраструктур",
            "размещен",
            "стоян",
            "береговой комплекс",
            "флот",
            "регион",
            "федерац",
            "акваторий",
            "правила",
            "электроустанов",
            "кран",
            "колонк",
            "электроснабжен",
            "норматив",
            "гост",
            "норм технологического проектирования",
            "ледокольн",
            "ледового периода",
            "средняя дата",
        )
    ):
        return None
    if not any(ch.isupper() for ch in value if ch.isalpha()):
        return None
    if text_low.startswith(("в ", "на ", "по ")):
        return None
    if "приказ" in text_low or "распоряжен" in text_low:
        return None
    if sum(ch.isdigit() for ch in value) > 2:
        return None
    return value


def is_false_port_name_candidate(value: str, text_low: str) -> bool:
    if value.strip() in {"КЕК", "РљР•Рљ"} or text_low in {"кек", "рљр•рљ"}:
        return True
    if re.fullmatch(r"[A-ZА-ЯЁ]{2,4}", value.strip()):
        return True
    if re.match(r"^(?:Участок|участок|РЈС‡Р°СЃС‚РѕРє)\s*(?:№|в„–)?\s*\d+", value, flags=re.IGNORECASE):
        return True
    if any(
        marker in text_low
        for marker in (
            "СѓР».",
            "СѓР»РёС†",
            "Рґ.",
            "Р°РґСЂРµСЃ",
            "Р°РґРјРёРЅРёСЃС‚СЂР°С†РёСЏ РјРѕСЂСЃРєРёС… РїРѕСЂС‚РѕРІ",
            "ул.",
            "улиц",
            "адрес",
            "администрация морских портов",
        )
    ):
        return True
    if re.search(r"\b(?:д|д\.|дом|Рґ|Рґ\.|РґРѕРј)\s*\d", text_low):
        return True
    return False


def extract_simple_labeled_value(text: str, patterns: list[str]) -> str | None:
    for pattern in patterns:
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if match:
            return match.group(1).strip()[:500]
    return None


def extract_object_location(text: str) -> str | None:
    text = normalize_extracted_text_for_rules(text)
    text = re.sub(r"\n(?!\s*[\uf0b7\u2022\-–])", " ", text)
    land_plot_addresses = extract_land_plot_address_summary(text)
    if land_plot_addresses:
        return land_plot_addresses
    patterns = [
        r"(место реализации(?:\s+(?:деятельности|хозяйственной деятельности|планируемой деятельности))?\s*[:\-]\s*[^\n]+)",
        r"(месторасположение\s*[:\-]\s*[^\n]+)",
        r"(расположение\s*[:\-]\s*[^\n]+)",
        r"(расположен(?:а|о|ы)?\s+(?:по адресу|в|на|в границах|на земельном участке)[^\n]+)",
    ]
    for pattern in patterns:
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if match:
            value = match.group(1).strip()[:500]
            value = re.sub(r"\bтеррито\s+риаль", "территориаль", value, flags=re.IGNORECASE)
            value = re.sub(r"\s+", " ", value).strip()
            value = clean_object_location_value(value)
            if is_valid_object_location_value(value):
                return value
    return None


def extract_land_plot_address_summary(text: str) -> str | None:
    if "адрес земельного участка" not in text.lower():
        return None
    addresses: list[str] = []
    seen: set[str] = set()
    for match in re.finditer(
        r"\bг\.\s*[А-ЯЁA-Z][^,;\n]{2,80},\s*ул\.\s*[^,;\n]{2,100},\s*\d+[А-Яа-яA-Za-z/-]*",
        text,
        flags=re.IGNORECASE,
    ):
        value = re.sub(r"\s+", " ", match.group(0)).strip(" \t\r\n:;,.")
        key = value.lower()
        if key in seen:
            continue
        seen.add(key)
        addresses.append(value)
    if not addresses:
        return None
    display = "; ".join(addresses[:6])
    return f"адреса земельных участков: {display}"


def clean_object_location_value(value: str) -> str:
    value = re.sub(r"\s+", " ", value).strip(" \t\r\n:;,.")
    value = re.split(
        r"\.\s+(?:Карта-?схема|Схема района|Схема расположения|Ситуационная схема|Схема участка|Район производства работ|Трасса попадает|Согласно паспорту)\b",
        value,
        maxsplit=1,
        flags=re.IGNORECASE,
    )[0]
    if re.match(r"^место\s+реализации", value, flags=re.IGNORECASE):
        value = re.split(
            r"\.\s+(?:в\s+административном\s+отношении|территория|расположение|рассматриваемый\s+объект)\b",
            value,
            maxsplit=1,
            flags=re.IGNORECASE,
        )[0]
    value = re.split(r"\s*,?\s+в\s+связи\s+с\s+чем\b", value, maxsplit=1, flags=re.IGNORECASE)[0]
    value = re.split(
        r"\.\s+Для\s+обеспечения\s+функционирования\b",
        value,
        maxsplit=1,
        flags=re.IGNORECASE,
    )[0]
    value = re.split(
        r"\s+и\s+находится\s+непосредственно\b",
        value,
        maxsplit=1,
        flags=re.IGNORECASE,
    )[0]
    value = re.split(
        r"\.\s+Согласно\s+паспорту\b",
        value,
        maxsplit=1,
        flags=re.IGNORECASE,
    )[0]
    port_area_match = re.search(
        r"(?:\u0432|\u043d\u0430)\s+\u0442\u0435\u0440\u0440\u0438\u0442\u043e\u0440\u0438\u0438\s+(?:\u043c\u043e\u0440\u0441\u043a\u043e\u0433\u043e\s+)?\u043f\u043e\u0440\u0442\u0430\s+(.+?)(?:\s+\u0438\s+\u0430\u0434\u043c\u0438\u043d\u0438\u0441\u0442\u0440\u0430\u0442\u0438\u0432\u043d\u043e|\s*,|\s*\(|$)",
        value,
        flags=re.IGNORECASE,
    )
    if port_area_match and (
        "\u0430\u0434\u043c\u0438\u043d\u0438\u0441\u0442\u0440\u0430\u0442\u0438\u0432\u043d\u043e" in value.lower()
        or len(value) > 180
    ):
        port_name = port_area_match.group(1).strip(" \t\r\n:;,.\"'«»")
        if port_name:
            return f"\u043d\u0430 \u0442\u0435\u0440\u0440\u0438\u0442\u043e\u0440\u0438\u0438 \u043f\u043e\u0440\u0442\u0430 {port_name}"
    value = re.sub(
        r"\s+\u0438\s+\u0430\u0434\u043c\u0438\u043d\u0438\u0441\u0442\u0440\u0430\u0442\u0438\u0432\u043d\u043e\s+\u0432\u0445\u043e\u0434\w+.*$",
        "",
        value,
        flags=re.IGNORECASE,
    )
    return value.strip(" \t\r\n:;,.")


def extract_location_role_facts(text: str) -> list[tuple[str, str]]:
    text = normalize_extracted_text_for_rules(text)
    facts: list[tuple[str, str]] = []

    def add(fact_type: str, value: str | None) -> None:
        normalized = normalize_location_value(value or "", fact_type)
        if not normalized:
            return
        key = (fact_type, normalized.lower())
        if key not in {(item_type, item_value.lower()) for item_type, item_value in facts}:
            facts.append((fact_type, normalized))

    for match in re.finditer(r"(кадастров(?:ый|ым)?\s+номер(?:ом)?\s*[:\-]?\s*\d{2}:\d{2}:[\d:]+)", text, flags=re.IGNORECASE):
        add("land_plot", match.group(1))
    for match in re.finditer(r"(земельн\w*\s+участ\w*[^.\n]{0,220})", text, flags=re.IGNORECASE):
        add("land_plot", match.group(1))
    for match in re.finditer(r"((?:операционн\w*\s+)?акватори\w*[^.\n]{0,220})", text, flags=re.IGNORECASE):
        add("water_area", match.group(1))
    for match in re.finditer("причал", text, flags=re.IGNORECASE):
        tail = text[match.start() : min(len(text), match.start() + 180)]
        tail = re.split(r"[.\n]", tail, maxsplit=1)[0]
        add("berth_area", tail)
    for pattern in [
        r"(местоположение\s+земельного\s+участка\s*[:\-]\s*[^\n]{4,220})",
        r"(место\s+реализации(?:\s+(?:деятельности|хозяйственной\s+деятельности|планируемой\s+деятельности))?\s*[:\-]\s*[^\n]{4,220})",
        r"(месторасположение\s*[:\-]\s*[^\n]{4,220})",
    ]:
        for match in re.finditer(pattern, text, flags=re.IGNORECASE):
            add("site_address", match.group(1))
    return facts[:12]


def normalize_location_value(value: str, fact_type: str) -> str | None:
    value = re.sub(r"[\r\n\t]+", " ", value)
    value = re.sub(r"\s+", " ", value).strip(" \t\r\n:;,.")
    value = re.sub(r"\bСанкт\s*-\s*Петербург\b", "Санкт-Петербург", value)
    value = re.sub(r"\bУсть\s*-\s*Луга\b", "Усть-Луга", value)
    if fact_type in {"water_area", "site_address"}:
        value = re.sub(r"\s*\([^)]*$", "", value).strip(" \t\r\n:;,.")
        value = re.sub(r"\s*\([^)]*\)", "", value).strip(" \t\r\n:;,.")
        value = value.strip(" \t\r\n:;,.\"'«»")
    if fact_type == "berth_area":
        value = re.split(r"\s+морск\w*\s+порт", value, maxsplit=1, flags=re.IGNORECASE)[0]
        value = re.split(r"\s+(?:расположен|размещен|находится|имеет)\w*", value, maxsplit=1, flags=re.IGNORECASE)[0]
    if fact_type == "water_area" and "морских портов" in value.lower() and ("«" in value or '"' in value):
        value = re.split(r"\s*[\"«]", value, maxsplit=1)[0]
    value = re.sub(
        r"\s+(?:в|на)\s+(?:период\s+)?\d{4}(?:\s*[-\u2013]\s*\d{4})?\s*(?:гг?\.?)?.*$",
        "",
        value,
        flags=re.IGNORECASE,
    )
    value = value.strip(" \t\r\n:;,.()")
    text_low = value.lower()
    if not value or len(value) < 8 or len(value) > 260:
        return None
    if count_signal_hits(text_low, LOCATION_BLACKLIST_MARKERS) >= 1:
        return None
    if fact_type == "land_plot" and not any(marker in text_low for marker in ("кадастров", "земельн", "участ")):
        return None
    if fact_type == "land_plot" and not re.search(r"\d{2}:\d{2}:[\d:]+", value):
        return None
    if fact_type == "water_area" and "акватори" not in text_low:
        return None
    if fact_type == "water_area":
        generic_water_area_markers = [
            "морских портов российской федерации",
            "морских портов северо-западного региона",
            "морских портов дальневосточного региона",
            "акваторий морских портов",
            "акватории морских портов",
            "регулируются",
            "регулируется",
        ]
        has_named_port = bool(re.search(r"порт[а-я\s]+[«\"]", value, flags=re.IGNORECASE))
        if any(marker in text_low for marker in generic_water_area_markers) and not has_named_port:
            return None
        water_area_noise_markers = [
            "кормить рыбу",
            "размещается в здании",
            "образование",
            "акватория порта не",
            "а именно",
            "объектом транспортной инфраструктуры",
            "объектов инфраструктуры",
            "на подходах к нему",
        ]
        if text_low.strip(" .;:,") in {"акватории", "акватория", "акваторию", "акваториях"}:
            return None
        if any(marker in text_low for marker in water_area_noise_markers):
            return None
    if fact_type == "berth_area" and "причал" not in text_low:
        return None
    if fact_type == "berth_area" and "№" not in value and not any(ch.isdigit() for ch in value):
        return None
    if fact_type == "site_address" and not any(
        marker in text_low for marker in ("адрес", "место", "местополож", "располож", "г.", "город", "порт", "акватори")
    ):
        return None
    if fact_type == "site_address" and any(
        marker in text_low for marker in ("юридический адрес", "почтовый адрес", "фактический адрес", "тел.", "e-mail")
    ):
        return None
    words = re.findall(r"\b\w+\b", text_low, flags=re.UNICODE)
    numeric_words = [word for word in words if any(ch.isdigit() for ch in word)]
    if words and len(numeric_words) / max(1, len(words)) >= 0.45:
        return None
    return value


def is_valid_object_location_value(value: str) -> bool:
    value = re.sub(r"\bтеррито\s+риаль", "территориаль", value, flags=re.IGNORECASE)
    text_low = value.lower()
    if value.rstrip().endswith(":"):
        return False
    if value.count("(") != value.count(")"):
        return False
    if len(value) > 260:
        return False
    if count_signal_hits(text_low, LOCATION_BLACKLIST_MARKERS) >= 1:
        return False
    if count_signal_hits(text_low, LOCATION_CONTEXT_MARKERS) == 0:
        return False
    object_location_noise = [
        "транспортной безопасности",
        "зона транспортной безопасности",
        "пикет",
        "пикетов",
        "отметке",
        "отметка",
        "защищено",
        "санкционирован",
        "несанкционирован",
        "зона с особыми условиями",
        "зоны с особыми условиями",
        "зоной с особыми условиями",
        "площадь земельного участка",
        "на расстоянии",
        "от участка строительства",
        "объекта культурного наследия",
        "публичного сервитута",
        "далее по тексту",
    ]
    if count_signal_hits(text_low, object_location_noise) >= 1:
        return False
    if text_low.strip(" .;:,") in {
        "расположен в границах земельного участка",
        "расположена в границах земельного участка",
        "расположено в границах земельного участка",
    }:
        return False
    words = re.findall(r"\b\w+\b", text_low, flags=re.UNICODE)
    numeric_words = [word for word in words if any(ch.isdigit() for ch in word)]
    if words and len(numeric_words) / max(1, len(words)) >= 0.35:
        return False
    if len(re.findall(r"(?:\d+[.,]?\d*\s*){6,}", value)) >= 1 and not any(
        marker in text_low for marker in ("адрес", "место реализации", "месторасположение", "г.")
    ):
        return False
    return True


def extract_operating_mode(text: str) -> str | None:
    patterns = [
        r"(режим работы\s*[:\-]\s*[^.\n]+)",
        r"(круглосуточн\w*)",
        r"(\b\d+\s*смен\w*)",
    ]
    for pattern in patterns:
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if match:
            return match.group(1).strip()[:500]
    return None


def extract_staff_count(text: str) -> int | None:
    patterns = [
        r"численность работников\s*[:\-]?\s*(\d+)",
        r"штатная численность\s*[:\-]?\s*(\d+)",
        r"численность персонала\s*[:\-]?\s*(\d+)",
    ]
    for pattern in patterns:
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if match:
            return int(match.group(1))
    return None


def extract_cargo_types(text_low: str, *, section_type: str | None = None) -> list[str]:
    if section_type and section_type not in {"cargo", "capacity", "technology", "project_description"}:
        return []
    text_low = normalize_cargo_text(normalize_extracted_text_for_rules(text_low))
    if section_type and has_cargo_noise_context(text_low):
        return []
    known = [
        "уголь",
        "нефть",
        "нефтепродукт",
        "удобрени",
        "аммиак",
        "зерн",
        "цемент",
        "контейнер",
        "сера",
        "краб",
        "рыбопродукт",
    ]
    hits: list[str] = []
    for token in known:
        label = normalize_cargo_label(token)
        if label not in hits and has_valid_cargo_occurrence(text_low, token):
            hits.append(label)
    for phrase, label in [
        ("насыпн", "насыпные грузы"),
        ("навалочн", "навалочные грузы"),
        ("наливн", "наливные грузы"),
        ("генеральн", "генеральные грузы"),
        ("металлопродукц", "металлопродукция"),
        ("железобетон", "железобетонные изделия"),
        ("инертн", "инертные материалы"),
    ]:
        if label not in hits and has_valid_cargo_occurrence(text_low, phrase):
            hits.append(label)
    if (
        "водные биоресурсы" not in hits
        and has_valid_cargo_pattern_occurrence(text_low, r"водн\w+\s+биологическ\w+\s+ресурс")
    ):
        hits.append("водные биоресурсы")
    if "водные биоресурсы" not in hits and has_valid_cargo_pattern_occurrence(text_low, r"\bвбр\b"):
        hits.append("водные биоресурсы")
    return hits


def normalize_cargo_label(value: str | None) -> str:
    labels = {
        "зерн": "зерновые грузы",
        "удобрени": "удобрения",
        "нефтепродукт": "нефтепродукты",
        "генеральн": "генеральные грузы",
        "насыпн": "насыпные грузы",
        "навалочн": "навалочные грузы",
        "наливн": "наливные грузы",
        "металлопродукц": "металлопродукция",
        "железобетон": "железобетонные изделия",
        "инертн": "инертные материалы",
        "рыбопродукт": "рыбопродукты",
    }
    clean = (value or "").strip().lower()
    return labels.get(clean, clean)


def normalize_cargo_text(text_low: str) -> str:
    return normalize_extracted_text_for_rules(text_low)


def has_valid_cargo_occurrence(text_low: str, token: str) -> bool:
    if token == "краб":
        token_pattern = rf"(?<![а-яёa-z]){re.escape(token)}[а-яёa-z]*(?![а-яёa-z])"
    elif token in {"уголь", "нефть", "сера"}:
        token_pattern = rf"(?<![а-яёa-z]){re.escape(token)}(?![а-яёa-z])"
    else:
        token_pattern = re.escape(token)
    for match in re.finditer(token_pattern, text_low, flags=re.IGNORECASE):
        window = text_low[max(0, match.start() - 180) : match.end() + 180]
        if is_cargo_token_noise(token, window):
            continue
        if token in {"генеральн", "насыпн", "навалочн", "наливн"}:
            if re.search(token_pattern + r"\w*(?:\s+\w+){0,3}\s+груз", window) and has_cargo_evidence_context(window):
                return True
            continue
        if token in {"металлопродукц", "железобетон", "инертн"}:
            if has_explicit_cargo_list_context(window) or has_cargo_evidence_context(window):
                return True
            continue
        if has_cargo_evidence_context(window):
            return True
    return False


def has_valid_cargo_pattern_occurrence(text_low: str, pattern: str) -> bool:
    for match in re.finditer(pattern, text_low, flags=re.IGNORECASE):
        window = text_low[max(0, match.start() - 180) : match.end() + 180]
        if has_cargo_evidence_context(window):
            return True
    return False


def has_explicit_cargo_list_context(text_low: str) -> bool:
    return any(
        marker in text_low
        for marker in (
            "основные виды грузов",
            "виды грузов",
            "номенклатур",
            "перевалк",
            "перегрузк",
            "грузооборот",
        )
    )


def has_cargo_evidence_context(text_low: str) -> bool:
    marker_context = [
        "вид груза",
        "номенклатур",
        "грузооборот",
        "грузов",
        "груз",
        "перевал",
        "перегруз",
        "отгруз",
        "погруз",
        "складирован",
        "хранение",
        "прием",
        "слив",
        "резервуар",
        "бункеров",
        "танкер",
        "барж",
        "суд",
        "морской транспорт",
        "мощност",
        "производительност",
        "пропускн",
        "в том числе",
        "в т.ч",
        "тыс. т",
        "млн. т",
        "тонн",
        "т/год",
        "т / год",
        "т/час",
        "т / час",
        "тонн/год",
        "тонн в год",
        "teu",
        "дфэ",
        "контейнеров",
        "контейнеры",
    ]
    if any(marker in text_low for marker in marker_context):
        return True
    return bool(
        re.search(r"\b\d+(?:[,.]\d+)?\s*(?:тыс\.?|млн\.?)?\s*(?:т(?:онн)?|тонн|teu|дфэ|контейнер(?:ов|ы)?)\b", text_low)
    )


def has_cargo_operation_context(text_low: str) -> bool:
    operation_markers = [
        "вид груза",
        "номенклатур",
        "грузооборот",
        "грузов",
        "груз",
        "перевал",
        "перегруз",
        "отгруз",
        "погруз",
        "складирован",
        "хранение",
        "прием",
        "слив",
        "резервуар",
        "бункеров",
        "танкер",
        "барж",
        "суд",
        "морской транспорт",
    ]
    return any(marker in text_low for marker in operation_markers)


def is_cargo_token_noise(token: str, window: str) -> bool:
    neighboring_operator_markers = ["оператор", "с запада", "с востока", "с севера", "с юга", "гранич"]
    if "оператор" in window and any(marker in window for marker in neighboring_operator_markers[1:]):
        return True
    environmental_table_markers = [
        "источник выделения загрязняющих веществ",
        "ист. выб",
        "номер режима",
        "газовозд",
        "азота диоксид",
        "азот (ii) оксид",
        "диоксид серы",
        "сероводород",
        "группа суммации",
        "расчет рассеивания",
        "расчёт рассеивания",
    ]
    if any(marker in window for marker in environmental_table_markers):
        return True
    if token == "контейнер":
        container_noise = [
            "блок-контейнер",
            "блок контейнер",
            "санитарный блок",
            "контейнер мсс",
            "контейнеров мсс",
            "модульн",
            "твердых отходов",
            "твердые отходы",
            "твёрдых отходов",
            "твёрдые отходы",
            "пищевые отходы",
            "мусор",
            "отход",
        ]
        if any(marker in window for marker in container_noise):
            return True
    if token == "нефтепродукт":
        oil_product_noise = [
            "ликвидации разлив",
            "разлива нефтепродукт",
            "боновые заграждения",
            "нефтесодержащих вод",
            "экологической безопасности",
            "сброс балластных вод",
            "не допускается",
        ]
        if any(marker in window for marker in oil_product_noise) and not any(
            marker in window for marker in ("номенклатур", "грузооборот", "перевал", "перегруз")
        ):
            return True
    if token == "нефть":
        oil_noise = [
            "загрязнения нефтью",
            "загрязнении нефтью",
            "ответственности за ущерб",
            "конвенц",
            "готовности на случай",
        ]
        if any(marker in window for marker in oil_noise):
            return True
    if token == "зерн":
        grain_noise = [
            "зерновой терминальный комплекс",
            "ооо \"зерновой",
            "ооо «зерновой",
            "ведомость земельных участков",
            "компьютерных программах",
        ]
        if any(marker in window for marker in grain_noise) and not has_cargo_operation_context(window):
            return True
    if token == "цемент":
        cement_noise = [
            "фибробетон",
            "лотк",
            "колодц",
            "канализацион",
            "трубопровод",
            "бетон",
            "раствор",
            "строительн",
        ]
        if any(marker in window for marker in cement_noise) and not has_cargo_operation_context(window):
            return True
    return False


def has_cargo_noise_context(text_low: str) -> bool:
    geology_markers = [
        "инженерно-геолог",
        "геологическ",
        "игэ",
        "скважин",
        "залега",
        "слой мощностью",
        "глина",
        "суглин",
        "песок мелкий",
        "показател",
        "текучест",
        "абсолютные отметки",
    ]
    if count_signal_hits(text_low, geology_markers) >= 2 and not has_cargo_operation_context(text_low):
        return True
    environmental_table_markers = [
        "источник выделения загрязняющих веществ",
        "наименование ист. выброса",
        "номер ист. выб",
        "номер режима",
        "параметры газовозд",
        "азота диоксид",
        "азот (ii) оксид",
        "диоксид серы",
        "сероводород",
        "характеристика объекта как источника загрязнения атмосферного воздуха",
        "работа двс тепловоза",
    ]
    if any(marker in text_low for marker in environmental_table_markers):
        return True
    noise_markers = [
        "СЃР°РЅРёС‚Р°СЂРЅРѕ-Р·Р°С‰РёС‚",
        "Р·РµРјРµР»СЊРЅС‹Р№ СѓС‡Р°СЃС‚РѕРє",
        "РєР°С‚РµРіРѕСЂРёСЏ Р·РµРјРµР»СЊ",
        "РІРѕРґРѕРѕС…СЂР°РЅ",
        "РѕР±СЉРµРєС‚ РєСѓР»СЊС‚СѓСЂРЅРѕРіРѕ РЅР°СЃР»РµРґРёСЏ",
    ]
    cargo_context_markers = [
        "РІРёРґ РіСЂСѓР·Р°",
        "РЅРѕРјРµРЅРєР»Р°С‚СѓСЂ",
        "РіСЂСѓР·РѕРѕР±РѕСЂРѕС‚",
        "РїРµСЂРµРІР°Р»Рє",
        "РѕС‚РіСЂСѓР·",
        "СЃРєР»Р°РґРёСЂРѕРІР°РЅ",
    ]
    return any(marker in text_low for marker in noise_markers) and not any(
        marker in text_low for marker in cargo_context_markers
    )


def extract_annual_capacity(text: str) -> dict[str, str | float] | None:
    capacities = extract_annual_capacities(text)
    return capacities[0] if capacities else None


def extract_annual_capacities(text: str) -> list[dict[str, str | float | None]]:
    text = normalize_extracted_text_for_rules(text)
    text_low = text.lower()
    pattern = re.compile(
        r"(?P<number>\d+(?:[\s\u00a0]\d{3})*(?:[,.]\d+)?)\s*"
        r"(?P<scale>млн\.?|миллион\w*|тыс\.?|тысяч\w*)?\s*"
        r"(?P<unit>тонн\w*|т(?![а-яёa-z])|teu|дфэ|контейнер\w*|штук\w*)"
        r"(?:\s*(?:/|в)\s*(?P<period>год|г\.?|час|ч\.?|сутки|сут\.?|месяц|мес\.?))?",
        flags=re.IGNORECASE,
    )
    output: list[dict[str, str | float | None]] = []
    seen: set[tuple[float, str, str]] = set()
    for match in pattern.finditer(text):
        raw = " ".join(match.group(0).split())
        local_window = text_low[max(0, match.start() - 120) : match.start()]
        after_window = text_low[match.end() : match.end() + 110]
        explicit_period = (match.group("period") or "").lower()
        if not explicit_period and (
            is_vessel_dimension_or_deadweight_capacity(local_window)
            or is_vessel_dimension_after_capacity(after_window)
        ):
            continue
        context_window = text_low[max(0, match.start() - 120) : match.end() + 120]
        match_window = text_low[max(0, match.start() - 90) : match.end() + 90]
        if is_non_project_capacity_context(context_window, match_window, explicit_period):
            continue
        value, unit = normalize_capacity_value(
            match.group("number"),
            match.group("scale"),
            match.group("unit"),
            match.group("period"),
            context_window,
        )
        if value is None or unit is None:
            continue
        window = text_low[max(0, match.start() - 220) : match.end() + 220]
        pre_match_window = text_low[max(0, match.start() - 160) : match.start()]
        role = classify_capacity_role(window, unit, match_window, pre_match_window)
        cargo_hint = detect_capacity_cargo_hint(window)
        key = (float(value), unit, role)
        if key in seen:
            continue
        seen.add(key)
        output.append(
            {
                "value": value,
                "unit": unit,
                "raw": raw,
                "role": role,
                "cargo_hint": cargo_hint,
                "confidence": capacity_confidence(role, window),
            }
        )
    return output


def is_non_project_capacity_context(context_low: str, match_window_low: str, explicit_period: str) -> bool:
    if has_monthly_capacity_period(context_low, explicit_period):
        return True
    if is_environmental_mass_context(context_low):
        return True
    if is_static_storage_capacity_context(match_window_low, explicit_period):
        return True
    if is_vessel_capacity_context(match_window_low, explicit_period):
        return True
    return False


def has_monthly_capacity_period(context_low: str, explicit_period: str) -> bool:
    if explicit_period in {"месяц", "мес.", "мес"}:
        return True
    monthly_markers = [
        "тонн/месяц",
        "т/месяц",
        "тонн / месяц",
        "т / месяц",
        "тонн в месяц",
        "т в месяц",
        "среднем за месяц",
        "среднемесяч",
        "ср.мес",
        "qср.мес",
        "𝑞ср.мес",
    ]
    return any(marker in context_low for marker in monthly_markers)


def is_environmental_mass_context(context_low: str) -> bool:
    environmental_markers = [
        "атмосфер",
        "выброс",
        "загрязня",
        "пдв",
        "ндв",
        "отход",
        "образовани",
        "сброс",
        "сточн",
        "норматив",
        "инвентаризац",
        "вредн",
    ]
    throughput_markers = [
        "грузооборот",
        "перевалк",
        "перегрузк",
        "производительность линии",
        "мощность терминала",
        "проектная мощность",
        "общий расчетный грузооборот",
    ]
    return any(marker in context_low for marker in environmental_markers) and not any(
        marker in context_low for marker in throughput_markers
    )


def is_static_storage_capacity_context(context_low: str, explicit_period: str) -> bool:
    if explicit_period in {"год", "г.", "г", "час", "ч.", "ч", "сутки", "сут."}:
        return False
    static_markers = [
        "вместимость",
        "единовременн",
        "хранени",
        "емкость",
        "ёмкость",
        "резервуар",
        "силос",
        "элеватор",
        "склад",
        "накопител",
    ]
    annual_markers = ["т/год", "тонн/год", "тонн в год", "годовой грузооборот", "годовая мощность"]
    return any(marker in context_low for marker in static_markers) and not any(
        marker in context_low for marker in annual_markers
    )


def is_vessel_capacity_context(context_low: str, explicit_period: str) -> bool:
    if explicit_period in {"год", "г.", "г", "час", "ч.", "ч", "сутки", "сут."}:
        return False
    vessel_markers = [
        "грузоподъемност",
        "дедвейт",
        "водоизмещ",
        "несамоходн",
        "самоходн",
        "барж",
        "танкер",
        "судн",
        "тип суд",
    ]
    throughput_markers = [
        "грузооборот",
        "т/год",
        "тонн/год",
        "тонн в год",
        "производительность линии",
        "перевалк",
        "перегрузк",
    ]
    return any(marker in context_low for marker in vessel_markers) and not any(
        marker in context_low for marker in throughput_markers
    )


def is_vessel_dimension_or_deadweight_capacity(local_window: str) -> bool:
    unicode_vessel_markers = [
        "\u0434\u0435\u0434\u0432\u0435\u0439\u0442",
        "\u0433\u0440\u0443\u0437\u043e\u043f\u043e\u0434\u044a\u0435\u043c\u043d\u043e\u0441\u0442",
        "\u0432\u043e\u0434\u043e\u0438\u0437\u043c\u0435\u0449",
        "\u043e\u0441\u0430\u0434\u043a",
        "\u0434\u043b\u0438\u043d\u0430",
        "\u0448\u0438\u0440\u0438\u043d\u0430",
        "\u0442\u0430\u043d\u043a\u0435\u0440",
        "\u0431\u0430\u0440\u0436\u0430",
        "\u0441\u0443\u0434\u043d",
    ]
    unicode_annual_markers = [
        "\u0433\u0440\u0443\u0437\u043e\u043e\u0431\u043e\u0440\u043e\u0442",
        "\u043c\u043e\u0449\u043d\u043e\u0441\u0442",
        "\u043f\u0440\u043e\u0438\u0437\u0432\u043e\u0434\u0438\u0442\u0435\u043b\u044c\u043d\u043e\u0441\u0442",
    ]
    if any(marker in local_window[-120:] for marker in unicode_annual_markers):
        return False
    if any(marker in local_window[-70:] for marker in unicode_vessel_markers):
        return True
    vessel_markers = [
        "дедвейт",
        "грузоподъемность",
        "г/п",
        "водоизмещ",
        "осадк",
        "длина",
        "ширина",
        "танкер",
        "баржа",
        "судн",
    ]
    throughput_markers = [
        "грузооборот",
        "мощност",
        "перевал",
        "перегруз",
        "производительност",
        "тонн в год",
        "т/год",
        "тонн/год",
    ]
    near_number_window = local_window[-70:]
    annual_context_markers = [
        "РіСЂСѓР·РѕРѕР±РѕСЂРѕС‚",
        "РјРѕС‰РЅРѕСЃС‚",
        "РїСЂРѕРёР·РІРѕРґРёС‚РµР»СЊРЅРѕСЃС‚",
    ]
    if any(marker in local_window[-120:] for marker in annual_context_markers):
        return False
    if any(marker in near_number_window for marker in vessel_markers) and not any(
        marker in near_number_window for marker in annual_context_markers
    ):
        return True
    return any(marker in local_window for marker in vessel_markers) and not any(
        marker in local_window for marker in throughput_markers
    )


def is_vessel_dimension_after_capacity(after_window: str) -> bool:
    unicode_vessel_after_markers = [
        "\u0434\u0435\u0434\u0432\u0435\u0439\u0442",
        "\u0442\u0430\u043d\u043a\u0435\u0440",
        "\u0431\u0430\u0440\u0436\u0430",
        "\u0441\u0443\u0434\u043d",
        "\u0433\u0440\u0443\u0437\u043e\u043f\u043e\u0434\u044a\u0435\u043c\u043d",
    ]
    unicode_annual_after_markers = [
        "\u0432 \u0433\u043e\u0434",
        "/\u0433\u043e\u0434",
        "\u0433\u0440\u0443\u0437\u043e\u043e\u0431\u043e\u0440\u043e\u0442",
        "\u043c\u043e\u0449\u043d\u043e\u0441\u0442",
        "\u043f\u0440\u043e\u0438\u0437\u0432\u043e\u0434\u0438\u0442\u0435\u043b\u044c\u043d\u043e\u0441\u0442",
    ]
    if any(marker in after_window for marker in unicode_vessel_after_markers) and not any(
        marker in after_window for marker in unicode_annual_after_markers
    ):
        return True
    vessel_after_markers = [
        "РґРµРґРІРµР№С‚",
        "С‚Р°РЅРєРµСЂ",
        "Р±Р°СЂР¶Р°",
        "СЃСѓРґРЅ",
        "РіСЂСѓР·РѕРїРѕРґСЉРµРјРЅ",
    ]
    annual_after_markers = [
        "РІ РіРѕРґ",
        "/РіРѕРґ",
        "РіСЂСѓР·РѕРѕР±РѕСЂРѕС‚",
        "РјРѕС‰РЅРѕСЃС‚",
        "РїСЂРѕРёР·РІРѕРґРёС‚РµР»СЊРЅРѕСЃС‚",
    ]
    return any(marker in after_window for marker in vessel_after_markers) and not any(
        marker in after_window for marker in annual_after_markers
    )


def normalize_capacity_value(
    raw_number: str,
    raw_scale: str | None,
    raw_unit: str,
    raw_period: str | None,
    context_low: str,
) -> tuple[float | None, str | None]:
    number = parse_float_value(raw_number)
    if number is None:
        return None, None
    if number == 0:
        return None, None
    scale = (raw_scale or "").lower()
    unit_low = raw_unit.lower()
    period = (raw_period or "").lower()
    if unit_low == "т" and not scale and not period and not has_capacity_text_context(context_low):
        return None, None
    multiplier = 1.0
    if scale.startswith("млн") or scale.startswith("миллион"):
        multiplier = 1_000_000.0
    elif scale.startswith("тыс") or scale.startswith("тысяч"):
        multiplier = 1_000.0

    is_hourly = period in {"час", "ч.", "ч"}
    is_annual = period in {"год", "г.", "г"}
    if has_monthly_capacity_period(context_low, period):
        return None, None
    is_daily = period in {"сутки", "сут.", "сут"} or (not is_annual and any(marker in context_low for marker in ["суточн", "в сутки", "т/сут", "тонн/сут"]))
    if unit_low.startswith("т"):
        normalized_unit = "тыс. т/час" if is_hourly else "тыс. т/сутки" if is_daily else "тыс. т/год"
        if multiplier == 1_000_000.0:
            return number * 1000.0, normalized_unit
        if multiplier == 1_000.0:
            return number, normalized_unit
        if normalized_unit == "тыс. т/год" and number < 1000.0:
            return None, None
        return number / 1000.0, normalized_unit
    if unit_low in {"teu", "дфэ"}:
        return number * multiplier, "TEU/year"
    if unit_low.startswith("контейнер"):
        if not has_container_capacity_context(context_low):
            return None, None
        return number * multiplier, "containers/year"
    if unit_low.startswith("штук"):
        if not has_unit_capacity_context(context_low):
            return None, None
        return number * multiplier, "units/year"
    return None, None


def has_container_capacity_context(context_low: str) -> bool:
    if any(marker in context_low for marker in ["teu", "дфэ", "контейнерооборот"]):
        return True
    if any(marker in context_low for marker in ["контейнерная площадка на", "площадка на", "рефрижераторных контейнеров"]):
        return False
    return any(
        marker in context_low
        for marker in [
            "контейнеров/год",
            "контейнеров в год",
            "контейнеров год",
            "годовой контейнер",
            "годовая мощност",
            "контейнерный терминал мощностью",
            "контейнерный терминал производительностью",
        ]
    )


def has_unit_capacity_context(context_low: str) -> bool:
    return any(
        marker in context_low
        for marker in [
            "мощност",
            "пропускн",
            "производительност",
            "грузооборот",
            "контейнерооборот",
            "teu",
            "дфэ",
            "контейнер",
        ]
    )


def has_capacity_text_context(context_low: str) -> bool:
    context_markers = [
        "грузооборот",
        "мощност",
        "производительност",
        "перевал",
        "перегруз",
        "отгруз",
        "в т.ч",
        "в том числе",
        "тонн в год",
        "т/год",
        "т / год",
        "т/час",
        "т / час",
    ]
    return any(marker in context_low for marker in context_markers)


def parse_float_value(value: str) -> float | None:
    cleaned = re.sub(r"[\s\u00a0]", "", value or "").replace(",", ".")
    try:
        return float(cleaned)
    except ValueError:
        return None


def classify_capacity_role(
    window_low: str,
    unit: str,
    match_window_low: str | None = None,
    pre_match_window_low: str | None = None,
) -> str:
    item_window = match_window_low or window_low
    if any(marker in window_low for marker in ["оператор", "с запада", "с востока", "с севера", "с юга", "гранич"]):
        if "общ" not in window_low and "проект" not in window_low:
            return "not_project_capacity"
    if any(marker in window_low for marker in ["фактическая мощность", "фактический грузооборот", "мощность предприятия"]):
        return "project_total"
    if any(marker in window_low for marker in ["существующ", "в настоящее время", "действующ"]):
        return "existing_capacity"
    if unit in {"тыс. т/час", "тыс. т/сутки"}:
        return "line_capacity"
    if unit in {"TEU/year", "containers/year", "units/year"}:
        return "cargo_specific"
    if pre_match_window_low and "из них" in pre_match_window_low and any(
        token in item_window
        for token in [
            "шлак",
            "гипс",
            "песок",
            "щеб",
            "зерн",
            "уголь",
            "нефтепродукт",
            "контейнер",
            "цемент",
            "сера",
            "удобрени",
            "металл",
            "лесн",
        ]
    ):
        return "cargo_specific"
    if unit == "тыс. т/год" and any(
        marker in window_low
        for marker in ["объем перевалки", "объема перевалки", "в объеме", "годовом объеме", "годовой объем"]
    ):
        return "project_total"
    if any(marker in window_low for marker in ["общий годовой грузооборот", "общий расчетный грузооборот", "общий грузооборот", "расчетный грузооборот", "общая мощность", "проектная мощность", "годовой грузооборот", "мощность терминала", "принятый в проекте"]):
        return "project_total"
    if any(marker in window_low for marker in ["производительность", "линии"]):
        if unit in {"тыс. т/час", "тыс. т/сутки"} or any(marker in window_low for marker in ["т/час", "тонн/час", "т/ч"]):
            return "line_capacity"
    if any(marker in window_low for marker in ["перспектив", "после реализации", "планируем", "проектируем"]):
        if any(marker in window_low for marker in ["общ", "грузооборот", "мощност"]):
            return "project_total"
        return "future_capacity"
    if any(marker in window_low for marker in ["в т.ч", "в том числе", "номенклатур", "вид груза"]):
        return "cargo_specific"
    if has_valid_cargo_occurrence(window_low, "контейнер") or any(
        token in window_low for token in ["уголь", "нефтепродукт", "зерн", "цемент", "сера", "аммиак", "удобрени"]
    ):
        return "cargo_specific"
    return "project_total" if "грузооборот" in window_low or "мощност" in window_low else "cargo_specific"


def detect_capacity_cargo_hint(window_low: str) -> str | None:
    cargo_markers = [
        ("водн", "водные биоресурсы"),
        ("краб", "краб"),
        ("рыбопродукт", "рыбопродукты"),
        ("контейнер", "контейнер"),
        ("нефтепродукт", "нефтепродукты"),
        ("нефть", "нефть"),
        ("зерн", "зерновые грузы"),
        ("уголь", "уголь"),
        ("цемент", "цемент"),
        ("шлак", "инертные материалы"),
        ("гипс", "инертные материалы"),
        ("песок", "инертные материалы"),
        ("щеб", "инертные материалы"),
        ("сера", "сера"),
        ("аммиак", "аммиак"),
        ("удобрени", "удобрения"),
    ]
    for marker, value in cargo_markers:
        if marker in window_low:
            return value
    return None


def capacity_confidence(role: str, window_low: str) -> str:
    if role == "project_total" and any(marker in window_low for marker in ["общ", "грузооборот", "проектная мощность"]):
        return "high"
    if role in {"cargo_specific", "line_capacity"}:
        return "medium"
    if role in {"existing_capacity", "future_capacity"}:
        return "low"
    return "medium"


def extract_berth_facts(
    text: str,
    fragment_id: int,
    announcement_id: int,
    time_scope: str,
    created_at: str,
    parse_quality: str | None,
) -> list[DocumentFactRecord]:
    text = normalize_extracted_text_for_rules(text)
    facts: list[DocumentFactRecord] = []
    berth_match = re.search(r"((?:грузовой\s+)?причал\w*\s*№?\s*(\d(?:\s*\d){0,2}))", text, flags=re.IGNORECASE)
    object_key = "project_total"
    if berth_match and parse_quality != "layout_noise" and has_berth_context(text, berth_match.start(), berth_match.end()):
        berth_number = re.sub(r"\s+", "", berth_match.group(2))
        object_key = f"berth_{berth_number}"
        facts.append(
            make_fact(
                fragment_id=fragment_id,
                announcement_id=announcement_id,
                fact_type="berth_number",
                raw_text=berth_match.group(1).strip(),
                normalized_value={"value": berth_number},
                display_value=berth_number,
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
                object_type="berth",
                object_key=object_key,
            )
        )

    specs = [
        ("berth_length", r"длин[аы]\s*(?:причала)?\s*[:\-]?\s*(\d+[.,]?\d*)\s*м", "m"),
        ("berth_depth", r"глубин[аы]\s*(?:у причала)?\s*[:\-]?\s*(\d+[.,]?\d*)\s*м", "m"),
        ("berth_draft", r"осадк[аи]\s*(?:судна)?\s*[:\-]?\s*(\d+[.,]?\d*)\s*м", "m"),
    ]
    for fact_type, pattern, unit in specs:
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if not match:
            continue
        value = float(match.group(1).replace(",", "."))
        facts.append(
            make_fact(
                fragment_id=fragment_id,
                announcement_id=announcement_id,
                fact_type=fact_type,
                raw_text=match.group(0),
                normalized_value={"value": value, "unit": unit},
                display_value=str(value),
                unit=unit,
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
                object_type="berth",
                object_key=object_key,
            )
        )
    return facts


def has_berth_context(text: str, start: int, end: int) -> bool:
    window = text[max(0, start - 120) : min(len(text), end + 180)].lower()
    context_markers = ["причал", "грузовой", "шварт", "длина", "глубин", "осадк", "специализац", "суд"]
    if count_signal_hits(window, CALCULATION_MARKERS) >= 2 and "грузовой причал" not in window:
        return False
    return sum(1 for marker in context_markers if marker in window) >= 2


def extract_warehouse_facts(
    text: str,
    fragment_id: int,
    announcement_id: int,
    time_scope: str,
    created_at: str,
) -> list[DocumentFactRecord]:
    text = normalize_extracted_text_for_rules(text)
    facts: list[DocumentFactRecord] = []
    if "склад" not in text.lower():
        return facts
    object_key = "warehouse_1"
    name_match = re.search(r"(склад\w*(?:\s+№?\s*\d+)?)", text, flags=re.IGNORECASE)
    if name_match:
        value = name_match.group(1).strip()
        if value.lower().startswith("складирование"):
            return facts
        facts.append(
            make_fact(
                fragment_id=fragment_id,
                announcement_id=announcement_id,
                fact_type="warehouse_name",
                raw_text=value,
                normalized_value={"value": value},
                display_value=value,
                time_scope=time_scope,
                confidence="low",
                created_at=created_at,
                object_type="warehouse",
                object_key=object_key,
            )
        )
    area_match = re.search(r"площад[ьяи]\s*(?:склада)?\s*[:\-]?\s*(\d+[.,]?\d*)\s*(м2|кв\.?\s*м)", text, flags=re.IGNORECASE)
    if area_match:
        value = float(area_match.group(1).replace(",", "."))
        unit = area_match.group(2)
        facts.append(
            make_fact(
                fragment_id=fragment_id,
                announcement_id=announcement_id,
                fact_type="warehouse_area",
                raw_text=area_match.group(0),
                normalized_value={"value": value, "unit": unit},
                display_value=str(value),
                unit=unit,
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
                object_type="warehouse",
                object_key=object_key,
            )
        )
    cap_match = re.search(r"(вместим(?:ость)?|емкость)\s*(?:склада)?\s*[:\-]?\s*(\d+[.,]?\d*)\s*(т|тонн|м3)", text, flags=re.IGNORECASE)
    if cap_match:
        value = float(cap_match.group(2).replace(",", "."))
        unit = cap_match.group(3)
        facts.append(
            make_fact(
                fragment_id=fragment_id,
                announcement_id=announcement_id,
                fact_type="warehouse_capacity",
                raw_text=cap_match.group(0),
                normalized_value={"value": value, "unit": unit},
                display_value=str(value),
                unit=unit,
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
                object_type="warehouse",
                object_key=object_key,
            )
        )
    return facts


def extract_rail_facts(
    text: str,
    fragment_id: int,
    announcement_id: int,
    time_scope: str,
    created_at: str,
) -> list[DocumentFactRecord]:
    text = normalize_extracted_text_for_rules(text)
    text_low = text.lower()
    if "железнодорож" not in text_low and "путь" not in text_low:
        return []
    facts: list[DocumentFactRecord] = []
    object_key = "track_1"
    name_match = re.search(r"(путь\s*№?\s*\d+)", text, flags=re.IGNORECASE)
    if name_match:
        value = name_match.group(1).strip()
        facts.append(
            make_fact(
                fragment_id=fragment_id,
                announcement_id=announcement_id,
                fact_type="rail_track_name",
                raw_text=value,
                normalized_value={"value": value},
                display_value=value,
                time_scope=time_scope,
                confidence="low",
                created_at=created_at,
                object_type="rail_track",
                object_key=object_key,
            )
        )
    purpose_match = re.search(r"(сортировочн\w+|выставочн\w+|погрузо[- ]разгрузочн\w+)\s+путь", text, flags=re.IGNORECASE)
    if purpose_match:
        value = purpose_match.group(1).strip()
        facts.append(
            make_fact(
                fragment_id=fragment_id,
                announcement_id=announcement_id,
                fact_type="rail_track_purpose",
                raw_text=purpose_match.group(0),
                normalized_value={"value": value},
                display_value=value,
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
                object_type="rail_track",
                object_key=object_key,
            )
        )
    length_match = re.search(r"(?:длина|протяженн\w+)\s*(?:пути)?\s*[:\-]?\s*(\d+[.,]?\d*)\s*м", text, flags=re.IGNORECASE)
    if length_match:
        value = float(length_match.group(1).replace(",", "."))
        facts.append(
            make_fact(
                fragment_id=fragment_id,
                announcement_id=announcement_id,
                fact_type="rail_length",
                raw_text=length_match.group(0),
                normalized_value={"value": value, "unit": "m"},
                display_value=str(value),
                unit="m",
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
                object_type="rail_track",
                object_key=object_key,
            )
        )
    front_match = re.search(r"фронт\s*(?:погрузки|выгрузки)\s*[:\-]?\s*(\d+[.,]?\d*)\s*м", text, flags=re.IGNORECASE)
    if front_match:
        value = float(front_match.group(1).replace(",", "."))
        facts.append(
            make_fact(
                fragment_id=fragment_id,
                announcement_id=announcement_id,
                fact_type="rail_loading_front_length",
                raw_text=front_match.group(0),
                normalized_value={"value": value, "unit": "m"},
                display_value=str(value),
                unit="m",
                time_scope=time_scope,
                confidence="medium",
                created_at=created_at,
                object_type="rail_track",
                object_key=object_key,
            )
        )
    return facts


def detect_summary_fact_type(text_low: str, parse_quality: str | None) -> str | None:
    if parse_quality == "layout_noise":
        return None
    if is_environmental_summary_noise(text_low):
        return None
    if is_ancillary_fragment(text_low) and not has_core_project_context(text_low):
        return None
    if is_reference_project_context(text_low):
        return None
    if is_equipment_justification_context(text_low):
        return None
    berth_hits = sum(1 for marker in BERTH_SUMMARY_MARKERS if marker in text_low)
    operational_berth_hits = count_signal_hits(text_low, BERTH_OPERATIONAL_MARKERS)
    if count_signal_hits(text_low, CALCULATION_MARKERS) >= 2 and operational_berth_hits == 0:
        return None
    if is_normative_reference_context(text_low):
        return None
    if is_service_operation_context(text_low):
        return "service_operation_summary"
    if is_dredging_context(text_low):
        return "dredging_summary"
    if is_port_area_context(text_low):
        return "port_area_summary"
    if is_service_area_context(text_low):
        return "service_area_summary"
    if "причал" in text_low and berth_hits >= 2:
        return "berths_summary"
    if "склад" in text_low:
        return "warehouses_summary"
    if "железнодорож" in text_low or "путь" in text_low:
        return "rail_summary"
    if "режим работы" in text_low or "численность" in text_low or "заказчик" in text_low:
        return "project_summary"
    if "срок" in text_low or "этап" in text_low:
        return "timeline_summary"
    if (
        count_signal_hits(text_low, OPERATIONAL_EQUIPMENT_MARKERS) >= 1
        and not is_equipment_justification_context(text_low)
        and not is_non_operational_equipment_context(text_low)
    ):
        return "equipment_summary"
    return "project_summary" if has_project_summary_evidence(text_low) else None


def summarize_fragment(text: str, limit: int = 240) -> str:
    cleaned_lines = clean_summary_source_text(text)
    if not cleaned_lines:
        compact = re.sub(r"\s+", " ", text).strip()
        if len(compact) <= limit:
            return compact
        return compact[: limit - 3].rstrip() + "..."

    preferred = [
        line
        for line in cleaned_lines
        if count_signal_hits(line.lower(), CORE_PROJECT_MARKERS + BERTH_SUMMARY_MARKERS) >= 1
    ]
    source_lines = preferred or cleaned_lines
    parts: list[str] = []
    for line in source_lines:
        compact_line = re.sub(r"\s+", " ", line).strip(" -–—")
        if len(compact_line) < 25:
            continue
        parts.append(compact_line)
        candidate = " ".join(parts)
        if len(candidate) >= min(limit, 220):
            break

    compact = " ".join(parts) if parts else re.sub(r"\s+", " ", " ".join(cleaned_lines)).strip()
    compact = compact.rstrip(" :;")
    if len(compact) <= limit:
        return compact
    return compact[: limit - 3].rstrip() + "..."


def is_ancillary_fragment(text_low: str) -> bool:
    return count_signal_hits(text_low, ANCILLARY_SYSTEM_MARKERS) >= 2


def has_core_project_context(text_low: str) -> bool:
    return count_signal_hits(text_low, CORE_PROJECT_MARKERS) >= 2


def has_project_summary_evidence(text_low: str) -> bool:
    return has_core_project_context(text_low) and count_signal_hits(text_low, PROJECT_SUMMARY_ACTION_MARKERS) >= 1


def is_environmental_summary_noise(text_low: str) -> bool:
    environmental_markers = [
        "ихтиолог",
        "гидробиолог",
        "фитопланктон",
        "зоопланктон",
        "бентос",
        "донных организм",
        "рыбохозяйствен",
        "природоохранн",
        "загрязняющих веществ",
        "источник выброс",
        "ист. выброс",
        "отход",
        "норматив образования",
        "пн0",
        "биомасс",
        "численность варьировала",
        "таксон",
        "нерест",
        "икр",
        "личинок",
        "контрольн",
        "точка наблюден",
        "точка отбора",
    ]
    ecology_table_markers = [
        "норматив образования отхода",
        "годовое количество образования отхода",
        "источник выделения загрязняющих веществ",
        "наименование загрязняющего вещества",
        "гидробиологических исследований",
        "ихтиопланктон",
        "акватория р.",
        "транспортирование отходов",
        "размещения отходов",
        "обращение с отход",
        "размещени е отходов",
    ]
    if any(marker in text_low for marker in ecology_table_markers):
        return True
    if count_signal_hits(text_low, environmental_markers) >= 2:
        return True
    if count_signal_hits(text_low, environmental_markers) >= 1 and count_signal_hits(text_low, PROJECT_SUMMARY_ACTION_MARKERS) == 0:
        return True
    return False


def is_normative_reference_context(text_low: str) -> bool:
    normative_markers = [
        "приказ",
        "распоряжение",
        "постановление",
        "федеральн",
        "кодекс",
        "об утверждении",
        "об установлении границ",
        "обязательных постановлений",
        "минтранс",
        "правительства",
        "закон",
    ]
    official_act_markers = [
        "приказ",
        "распоряжение",
        "постановление",
    ]
    official_subject_markers = [
        "об утверждении",
        "об установлении",
        "обязательных постановлений",
        "границ морского порта",
        "фактических глубинах",
        "допустимых осадках",
        "проходных осадках",
    ]
    if count_signal_hits(text_low, official_act_markers) >= 1 and count_signal_hits(text_low, official_subject_markers) >= 1:
        return True
    has_normative = count_signal_hits(text_low, normative_markers) >= 2
    has_operational = count_signal_hits(text_low, BERTH_OPERATIONAL_MARKERS) >= 1
    has_project_action = count_signal_hits(text_low, PROJECT_SUMMARY_ACTION_MARKERS) >= 1
    if has_normative and not has_operational and not has_project_action:
        return True
    if has_normative and count_signal_hits(text_low, ["причал", "порт"]) >= 2 and count_signal_hits(text_low, ["№", " n "]) == 0:
        return True
    return False


def is_service_area_context(text_low: str) -> bool:
    return (
        "у всех причал" in text_low
        or count_signal_hits(
            text_low,
            [
                "в границах морского порта",
                "морского порта",
                "за исключением причал",
                "не проходящих по осадке",
                "пассажирский порт",
                "усть-луга",
                "приморск",
                "высоцк",
                "выборг",
            ],
        )
        >= 4
    )


def is_service_operation_context(text_low: str) -> bool:
    return count_signal_hits(
        text_low,
        [
            "бункеров",
            "бункеровоч",
            "танкеров-бункеровщиков",
            "перегрузке нефтепродуктов",
            "прием нефтепродуктов",
            "снабжение судов топливом",
        ],
    ) >= 1 and count_signal_hits(text_low, ["деятельност", "осуществлять", "планирует", "цель"]) >= 1


def is_dredging_context(text_low: str) -> bool:
    return count_signal_hits(
        text_low,
        [
            "дноуглуб",
            "поддержание проектных глубин",
            "проектных глубин",
            "ремонтное черпание",
            "эксплуатационное дноуглубление",
        ],
    ) >= 1


def is_port_area_context(text_low: str) -> bool:
    if is_service_area_context(text_low):
        return False
    return count_signal_hits(
        text_low,
        [
            "акватории морского порта",
            "портовой инфраструктур",
            "границах морского порта",
            "канал",
            "подходн",
            "общепорт",
        ],
    ) >= 2


def is_non_operational_equipment_context(text_low: str) -> bool:
    if "бункеров" in text_low and count_signal_hits(text_low, OPERATIONAL_EQUIPMENT_MARKERS) <= 1:
        return True
    non_operational_markers = [
        "электроснабжен",
        "электроэнерг",
        "заземлен",
        "молниезащит",
        "приборов учета",
        "счетчик",
        "трансформатор",
        "кабельн",
        "релейной защ",
        "аварийн",
        "медицинской помощи",
        "штаб го",
        "энергетической эффектив",
        "розничных рынков",
        "бункеровк",
        "бункеровщик",
    ]
    if count_signal_hits(text_low, non_operational_markers) >= 1 and count_signal_hits(text_low, OPERATIONAL_EQUIPMENT_MARKERS) == 0:
        return True
    if count_signal_hits(text_low, non_operational_markers) >= 2:
        return True
    return False


def is_reference_project_context(text_low: str) -> bool:
    reference_hits = count_signal_hits(text_low, REFERENCE_SECTION_MARKERS)
    action_hits = count_signal_hits(text_low, PROJECT_SUMMARY_ACTION_MARKERS)
    if reference_hits >= 2 and action_hits == 0:
        return True
    if reference_hits >= 1 and action_hits == 0 and count_signal_hits(text_low, POSITIVE_CONTENT_SIGNALS) <= 3:
        return True
    return False


def is_equipment_justification_context(text_low: str) -> bool:
    if count_signal_hits(text_low, EQUIPMENT_JUSTIFICATION_MARKERS) == 0:
        return False
    return count_signal_hits(text_low, OPERATIONAL_EQUIPMENT_MARKERS) < 2


def clean_summary_source_text(text: str) -> list[str]:
    lines: list[str] = []
    for raw_line in text.splitlines():
        line = re.sub(r"\s+", " ", raw_line).strip()
        if not line:
            continue
        line_low = line.lower()
        if is_sheet_stamp_line(line):
            continue
        if is_reference_project_context(line_low):
            continue
        if count_signal_hits(line_low, LAYOUT_NOISE_MARKERS) >= 3 and count_signal_hits(line_low, CORE_PROJECT_MARKERS) == 0:
            continue
        if count_signal_hits(
            line_low,
            [
                "земельного кодекса",
                "вид разрешенного использования",
                "земли населенных пунктов",
                "кадастровый номер",
                "кадастровым номером",
            ],
        ) >= 1 and count_signal_hits(line_low, BERTH_OPERATIONAL_MARKERS) == 0:
            continue
        if len(re.findall(r"(?:\d+[.,-]?\d*\s*){6,}", line)) >= 1:
            continue
        lines.append(line)
    return lines


def assemble_project_card_candidate(conn: sqlite3.Connection, announcement_id: int) -> int:
    announcement = conn.execute(
        """
        SELECT
            a.title,
            a.customer,
            a.post_url,
            md.materials_url
        FROM announcements a
        LEFT JOIN monitoring_details md ON md.announcement_id = a.id
        WHERE a.id = ?
        """,
        (announcement_id,),
    ).fetchone()
    if announcement is None:
        raise ValueError(f"announcement_id={announcement_id} not found")

    facts = conn.execute(
        """
        SELECT
            df.id,
            df.fragment_id,
            df.fact_type,
            df.fact_subtype,
            df.object_type,
            df.object_key,
            df.raw_text,
            df.normalized_value_json,
            df.display_value,
            df.unit,
            df.time_scope,
            df.confidence,
            df.is_project_total,
            dt.document_type,
            dt.document_role_rank,
            frag.fragment_text,
            frag.topic_primary,
            frag.fragment_role,
            frag.evidence_priority
        FROM document_facts df
        JOIN document_texts dt ON dt.id = df.document_text_id
        JOIN document_fragments frag ON frag.id = df.fragment_id
        WHERE df.announcement_id = ?
        ORDER BY df.id ASC
        """,
        (announcement_id,),
    ).fetchall()
    fragments = conn.execute(
        "SELECT id, document_text_id FROM document_fragments WHERE announcement_id = ?",
        (announcement_id,),
    ).fetchall()
    documents = conn.execute(
        """
        SELECT
            id,
            special_materials_detected_json,
            manual_review_flag,
            manual_review_reason,
            document_type,
            document_role_rank,
            project_scope_hint,
            profile_hint
        FROM document_texts
        WHERE announcement_id = ?
        ORDER BY id ASC
        """,
        (announcement_id,),
    ).fetchall()

    fragment_ids = [int(row["id"]) for row in fragments]
    document_ids = [int(row["id"]) for row in documents]
    special_materials = aggregate_special_materials(documents)
    manual_review_reasons = aggregate_manual_review_reasons(documents)
    announcement_classification = summarize_announcement_classification(documents, announcement["title"] or "")
    profile_hint = detect_project_profile_hint(
        announcement["title"] or "",
        facts,
        announcement_classification.project_scope_type,
        announcement_classification.profile_type,
    )
    primary_profile_facts = filter_primary_profile_facts(facts, str(profile_hint["profile_type"]))
    card_profile_facts = primary_profile_facts or filter_fallback_profile_facts(
        facts,
        str(profile_hint["profile_type"]),
    )
    card_confidence = build_card_confidence(
        primary_profile_facts,
        card_profile_facts,
        str(profile_hint["profile_type"]),
    )
    secondary_evidence_facts = filter_secondary_evidence_facts(facts, str(profile_hint["profile_type"]))
    aligned_scope = align_card_scope_with_project_profile(
        announcement_classification.project_scope_type,
        announcement_classification.profile_type,
        str(profile_hint["profile_type"]),
    )
    notice_context = " ".join(
        part for part in [announcement["title"] or "", announcement["customer"] or ""] if part
    )
    object_location_field = build_single_value_field(
        facts,
        "object_location",
    ) or build_title_single_value_field(
        infer_object_location_from_title(announcement["title"] or "")
    )
    if profile_hint["profile_type"] == "service_company":
        service_port_facts = list(card_profile_facts)
        seen_service_port_fact_ids = {int(row["id"]) for row in service_port_facts if row["fact_type"] == "port"}
        for row in facts:
            if row["fact_type"] != "port" or int(row["id"]) in seen_service_port_fact_ids:
                continue
            service_port_facts.append(row)
        port_fact_field = build_multi_value_field(service_port_facts, "port")
    else:
        port_fact_field = build_single_value_field(card_profile_facts, "port")
    location_port_field = build_title_single_value_field(infer_port_from_location_field(object_location_field))
    title_port_field = build_title_single_value_field(infer_port_from_title(notice_context))
    if profile_hint["profile_type"] == "dredging_maintenance" and location_port_field:
        port_field = location_port_field
    else:
        port_field = port_fact_field or location_port_field or title_port_field

    customer_field = build_customer_card_field(
        card_profile_facts,
        announcement["title"] or "",
        announcement["customer"] or "",
    )

    card = ProjectCardForUpsert(
        announcement_id=announcement_id,
        project_title=announcement["title"] or "",
        project_title_source="ovos_notice",
        customer_json=customer_field,
        basin_json=build_single_value_field(card_profile_facts, "basin"),
        port_json=port_field,
        region_json=build_single_value_field(card_profile_facts, "region"),
        object_location_json=object_location_field,
        project_kind_json=build_single_value_field(card_profile_facts, "project_kind"),
        cargo_types_json=build_profile_cargo_types_field(
            list(card_profile_facts) + list(secondary_evidence_facts),
            notice_context,
            str(profile_hint["profile_type"]),
        )
        or build_secondary_cargo_types_field(secondary_evidence_facts),
        cargo_capacities_json=build_cargo_capacities_field(card_profile_facts),
        annual_capacity_total_json=build_total_capacity_field(card_profile_facts),
        timeline_json=build_summary_field(card_profile_facts, "timeline_summary"),
        operating_mode_json=build_summary_like_single_field(card_profile_facts, "operating_mode"),
        staff_count_json=build_summary_like_single_field(card_profile_facts, "staff_count"),
        berths_json=build_summary_field(card_profile_facts, "berths_summary"),
        warehouses_json=build_summary_field(card_profile_facts, "warehouses_summary"),
        rail_json=build_summary_field(card_profile_facts, "rail_summary"),
        vessels_json=build_summary_field(card_profile_facts, "vessels_summary"),
        equipment_json=build_summary_field(card_profile_facts, "equipment_summary"),
        special_materials_detected_json=build_special_materials_field(special_materials, document_ids),
        additional_findings_json=build_additional_findings_field(
            card_profile_facts,
            secondary_evidence_facts,
            str(profile_hint["profile_type"]),
            announcement["title"] or "",
        ),
        document_set_type=announcement_classification.document_set_type,
        project_scope_type=aligned_scope["project_scope_type"],
        profile_type=aligned_scope["profile_type"],
        project_profile_type=profile_hint["profile_type"],
        project_profile_confidence=profile_hint["confidence"],
        profile_requires_custom_schema=profile_hint["requires_custom_schema"],
        profile_detection_reason=profile_hint["reason"],
        card_confidence=card_confidence,
        needs_manual_review=1 if manual_review_reasons else 0,
        manual_review_reasons_json=manual_review_reasons or None,
        supporting_fragment_ids_json=fragment_ids,
        source_document_ids_json=document_ids,
        last_updated_at=datetime.now(UTC).isoformat(),
    )
    return upsert_project_card(conn, card)


def align_card_scope_with_project_profile(
    project_scope_type: str | None,
    profile_type: str | None,
    project_profile_type: str | None,
) -> dict[str, str | None]:
    if project_profile_type == "terminal_project":
        return {"project_scope_type": "terminal_core", "profile_type": "terminal"}
    if project_profile_type == "service_company":
        return {"project_scope_type": "service_project", "profile_type": "terminal"}
    if project_profile_type == "port_wide_project":
        return {"project_scope_type": "port_common_infra", "profile_type": "infra_support"}
    if project_profile_type == "dredging_maintenance":
        return {"project_scope_type": "dredging", "profile_type": "infra_support"}
    if project_profile_type == "plarn_project":
        return {"project_scope_type": "environmental_safety", "profile_type": "infra_support"}
    return {"project_scope_type": project_scope_type, "profile_type": profile_type}


def detect_project_profile_hint(
    announcement_title: str,
    facts,
    project_scope_type: str | None = None,
    profile_type: str | None = None,
) -> dict[str, str | int | None]:
    title_low = announcement_title.lower()
    evidence_parts: list[str] = [title_low, project_scope_type or "", profile_type or ""]
    for row in facts:
        for key in ("fact_type", "display_value", "raw_text"):
            value = row[key] if key in row.keys() else None
            if value:
                evidence_parts.append(str(value).lower())
    evidence_text = "\n".join(evidence_parts)

    if count_signal_hits(evidence_text, ["приплав", "рейд приплава", "рейдов приплава"]) >= 1:
        return {
            "profile_type": "unknown_other",
            "confidence": "medium",
            "requires_custom_schema": 1,
            "reason": "Non_typical",
        }

    if count_signal_hits(evidence_text, ["искусственн", "земельн", "участ"]) >= 2 and any(
        marker in evidence_text for marker in ("реки ", "река ", "водохранилищ", "кампус", "общежити")
    ) and count_signal_hits(
        evidence_text,
        ["морской порт", "морского порта", "акватории морского порта", "терминал", "логистический центр"],
    ) == 0:
        return {
            "profile_type": "unknown_other",
            "confidence": "medium",
            "requires_custom_schema": 1,
            "reason": "Non_typical",
        }

    if count_signal_hits(evidence_text, ["берегоукреп", "берегоукрепительных сооружений", "на реке "]) >= 2 and count_signal_hits(
        evidence_text,
        ["морской порт", "морского порта", "акватории морского порта", "причал", "терминал"],
    ) == 0:
        return {
            "profile_type": "unknown_other",
            "confidence": "medium",
            "requires_custom_schema": 1,
            "reason": "Non_typical",
        }

    title_or_scope_has_dredging_maintenance = project_scope_type == "dredging" or count_signal_hits(
        title_low,
        [
            "поддержание проектных глубин",
            "поддержанию проектных глубин",
            "поддержания проектных глубин",
            "ремонтное черпание",
            "эксплуатационное дноуглубление",
            "эксплуатационного дноуглубления",
        ],
    ) >= 1
    rosmorport_markers = [
        "росморпорт",
        "фгуп «росморпорт»",
        'фгуп "росморпорт"',
        "азово-черноморский бассейновый филиал",
        "балтийский бассейновый филиал",
        "дальневосточный бассейновый филиал",
        "морская администрация порта",
    ]
    terminal_project_markers = [
        "логистический центр",
        "морской логистический центр",
        "грузовой фронт",
        "перегрузка контейнеров",
        "проектный грузооборот",
        "общий грузооборот",
        "контейнерная площадка",
    ]
    if (
        any(marker in evidence_text for marker in rosmorport_markers)
        and not title_or_scope_has_dredging_maintenance
        and count_signal_hits(evidence_text, terminal_project_markers) == 0
    ):
        return {
            "profile_type": "rosmorport_project",
            "confidence": "medium",
            "requires_custom_schema": 1,
            "reason": "Rule-based Rosmorport hint from title/evidence",
        }

    plarn_markers = [
        "пларн",
        "ларн",
        "ликвидации разливов нефти",
        "ликвидации разливов нефтепродуктов",
        "разливов нефти",
        "разливов нефтепродуктов",
        "боновые заграждения",
        "нефтесбор",
        "силы и средства ларн",
        "сценарии разлива",
        "spill response",
    ]
    title_has_plarn = any(marker in title_low for marker in plarn_markers)
    if title_has_plarn:
        return {
            "profile_type": "plarn_project",
            "confidence": "medium",
            "requires_custom_schema": 1,
            "reason": "Rule-based PLARN/LARN hint from title/evidence",
        }

    title_has_dredging_maintenance = count_signal_hits(
        title_low,
        [
            "поддержание проектных глубин",
            "поддержанию проектных глубин",
            "поддержания проектных глубин",
            "ремонтное черпание",
            "эксплуатационное дноуглубление",
            "эксплуатационного дноуглубления",
        ],
    ) >= 1
    title_has_terminal_reconstruction = count_signal_hits(
        title_low,
        [
            "реконструкция причала",
            "строительство причала",
            "перевалочный терминал",
            "перегрузочный комплекс",
            "причал инертных грузов",
        ],
    ) >= 1
    if title_has_dredging_maintenance and not title_has_terminal_reconstruction:
        return {
            "profile_type": "dredging_maintenance",
            "confidence": "high",
            "requires_custom_schema": 1,
            "reason": "Rule-based dredging/maintenance hint from title",
        }

    terminal_title_markers = [
        "перегрузочный комплекс",
        "перевалочный терминал",
        "терминал",
        "причал",
        "рейдовый перегруз",
        "грузовой район",
        "логистический центр",
    ]
    if any(marker in title_low for marker in terminal_title_markers):
        return {
            "profile_type": "terminal_project",
            "confidence": "high",
            "requires_custom_schema": 0,
            "reason": "Rule-based terminal/cargo-handling project hint from title",
        }

    if any(marker in evidence_text for marker in plarn_markers):
        return {
            "profile_type": "plarn_project",
            "confidence": "medium",
            "requires_custom_schema": 1,
            "reason": "Rule-based PLARN/LARN hint from title/evidence",
        }

    if project_scope_type == "service_project" or count_signal_hits(
        evidence_text,
        [
            "бункеров",
            "бункеровоч",
            "снабжение судов топливом",
            "танкеров-бункеровщиков",
            "перегрузке нефтепродуктов",
            "во внутренних морских водах",
            "у всех причалов морского порта",
        ],
    ) >= 2:
        return {
            "profile_type": "service_company",
            "confidence": "medium",
            "requires_custom_schema": 1,
            "reason": "Rule-based service project hint from scope/evidence",
        }

    berth_reconstruction_markers = [
        "реконструкц",
        "причал",
        "причального фронта",
        "удлинение",
        "гидротехническ",
        "гтс",
    ]
    dredging_markers = [
        "дноуглуб",
        "поддержание проектных глубин",
        "ремонтное черпание",
        "эксплуатационное дноуглубление",
    ]
    maintenance_markers = [
        "поддержание проектных глубин",
        "поддержанию проектных глубин",
        "ремонтное черпание",
        "эксплуатационное дноуглубление",
        "в 2026-2036",
    ]
    has_berth_reconstruction = count_signal_hits(evidence_text, berth_reconstruction_markers) >= 2
    has_dredging_maintenance = count_signal_hits(evidence_text, maintenance_markers) >= 1
    if has_berth_reconstruction and not has_dredging_maintenance:
        return {
            "profile_type": "terminal_project",
            "confidence": "medium",
            "requires_custom_schema": 0,
            "reason": "Rule-based berth reconstruction hint; dredging is treated as project component",
        }

    if title_has_dredging_maintenance and (
        (project_scope_type == "dredging" and not has_berth_reconstruction)
        or count_signal_hits(
            evidence_text,
            dredging_markers,
        )
        >= 2
    ):
        return {
            "profile_type": "dredging_maintenance",
            "confidence": "medium",
            "requires_custom_schema": 1,
            "reason": "Rule-based dredging/maintenance hint from scope/evidence",
        }

    if project_scope_type == "port_common_infra" or count_signal_hits(
        evidence_text,
        [
            "портовой инфраструктур",
            "общепорт",
        ],
    ) >= 1:
        return {
            "profile_type": "port_wide_project",
            "confidence": "medium",
            "requires_custom_schema": 1,
            "reason": "Rule-based port-wide project hint from scope/evidence",
        }

    if project_scope_type == "environmental_safety":
        return {
            "profile_type": "environmental_only",
            "confidence": "low",
            "requires_custom_schema": 1,
            "reason": "Rule-based environmental-only hint from scope",
        }

    return {
        "profile_type": "terminal_project",
        "confidence": "medium",
        "requires_custom_schema": 0,
        "reason": None,
    }


PRIMARY_PROFILE_DOCUMENT_TYPES = {
    "pz",
    "tx",
    "business_justification",
    "generic_project_doc",
    "pzu2",
}

SECONDARY_EVIDENCE_DOCUMENT_TYPES = {
    "ovos",
    "moos",
    "pzu2_secondary",
    "unknown",
}

PROFILE_PRIMARY_FACT_TYPES = {
    "terminal_project": {
        "annual_capacity",
        "basin",
        "berth_area",
        "berth_depth",
        "berth_length",
        "berth_number",
        "berths_summary",
        "cargo_type",
        "customer",
        "developer",
        "designer",
        "equipment_summary",
        "land_plot",
        "lessor",
        "line_capacity",
        "object_location",
        "operating_mode",
        "operator",
        "port",
        "project_kind",
        "project_summary",
        "rail_summary",
        "region",
        "staff_count",
        "site_address",
        "timeline_summary",
        "vessels_summary",
        "warehouse_name",
        "warehouses_summary",
        "water_area",
    },
    "service_company": {
        "annual_capacity",
        "cargo_type",
        "customer",
        "developer",
        "object_location",
        "operating_mode",
        "operator",
        "port",
        "project_summary",
        "service_area_summary",
        "service_operation_summary",
        "staff_count",
        "water_area",
    },
    "dredging_maintenance": {
        "berth_depth",
        "berth_number",
        "berths_summary",
        "customer",
        "developer",
        "designer",
        "dredging_summary",
        "land_plot",
        "lessor",
        "object_location",
        "operator",
        "port",
        "project_summary",
        "timeline_summary",
        "water_area",
        "berth_area",
    },
    "port_wide_project": {
        "customer",
        "developer",
        "land_plot",
        "object_location",
        "operating_mode",
        "operator",
        "port",
        "port_area_summary",
        "project_summary",
        "service_area_summary",
        "timeline_summary",
        "site_address",
        "water_area",
    },
    "rosmorport_project": {
        "berths_summary",
        "customer",
        "developer",
        "dredging_summary",
        "land_plot",
        "object_location",
        "operator",
        "port",
        "port_area_summary",
        "project_summary",
        "timeline_summary",
        "site_address",
        "water_area",
    },
    "plarn_project": {"customer", "object_location", "port", "project_summary"},
    "environmental_only": {"customer", "object_location", "port", "project_summary"},
}


def filter_primary_profile_facts(facts, project_profile_type: str | None = None) -> list:
    allowed_fact_types = PROFILE_PRIMARY_FACT_TYPES.get(project_profile_type or "terminal_project")
    return [
        row
        for row in facts
        if str(row["document_role_rank"] or "") == "primary"
        and str(row["document_type"] or "") in PRIMARY_PROFILE_DOCUMENT_TYPES
        and (allowed_fact_types is None or str(row["fact_type"] or "") in allowed_fact_types)
        and is_card_fact_allowed_by_editorial_gate(row, project_profile_type)
    ]


def filter_fallback_profile_facts(facts, project_profile_type: str | None = None) -> list:
    allowed_fact_types = PROFILE_PRIMARY_FACT_TYPES.get(project_profile_type or "terminal_project")
    return [
        row
        for row in facts
        if str(row["document_role_rank"] or "") == "primary"
        and str(row["document_type"] or "") in SECONDARY_EVIDENCE_DOCUMENT_TYPES
        and (allowed_fact_types is None or str(row["fact_type"] or "") in allowed_fact_types)
        and is_card_fact_allowed_by_editorial_gate(row, project_profile_type, fallback=True)
    ]


def filter_secondary_evidence_facts(facts, project_profile_type: str | None = None) -> list:
    primary_fact_ids = {int(row["id"]) for row in filter_primary_profile_facts(facts, project_profile_type)}
    return [
        row
        for row in facts
        if int(row["id"]) not in primary_fact_ids
        and str(row["document_type"] or "") in SECONDARY_EVIDENCE_DOCUMENT_TYPES
        and is_card_fact_allowed_by_editorial_gate(row, project_profile_type, fallback=True)
    ]


def is_card_fact_allowed_by_editorial_gate(row, project_profile_type: str | None = None, fallback: bool = False) -> bool:
    fact_type = str(row["fact_type"] or "")
    fragment_text = str(row_value(row, "fragment_text", "") or "").lower()
    topic = str(row_value(row, "topic_primary", "") or "")
    profile = project_profile_type or "terminal_project"
    if not fragment_text:
        return True

    if is_card_fact_global_noise(fragment_text):
        return False

    if profile in {"plarn_project", "environmental_only"}:
        return fact_type in PROFILE_PRIMARY_FACT_TYPES.get(profile, set())

    if profile == "dredging_maintenance":
        if fact_type in {"cargo_type", "annual_capacity", "line_capacity", "equipment_summary", "warehouses_summary"}:
            return False

    if profile == "service_company":
        if fact_type in {"berths_summary", "warehouse_name", "warehouses_summary", "rail_summary", "equipment_summary"}:
            return False

    if fact_type in {"annual_capacity", "line_capacity"}:
        return is_capacity_fact_card_worthy(row, fragment_text)
    if fact_type == "cargo_type":
        value = str(row["display_value"] or "")
        return not is_card_cargo_value_noise(row, value) and is_cargo_fact_card_worthy(fragment_text, topic)
    if fact_type == "object_location":
        return is_location_fact_card_worthy(fragment_text)
    if fact_type == "port":
        return is_port_fact_card_worthy(fragment_text, fallback=fallback)
    if fact_type in {"equipment_summary", "rail_summary", "berths_summary", "warehouses_summary", "vessels_summary"}:
        return is_summary_fact_card_worthy(fact_type, fragment_text)
    return True


def is_card_fact_global_noise(text_low: str) -> bool:
    throughput_markers = [
        "грузооборот",
        "общий грузооборот",
        "проектная мощность",
        "объем перевалки",
        "перевалк",
        "перегрузк",
    ]
    noise_markers = [
        "план лрн",
        "пларн",
        "млрн",
        "ликвидации разлив",
        "максимального расчетного объема разлива",
        "разлива нефти",
        "загрязняющих веществ",
        "источник выброс",
        "сточные воды",
        "дождевые воды",
        "складирование отходов",
        "транспортирование отходов",
        "биологические ресурсы",
        "водные биологические ресурсы",
        "сброс сточных вод",
        "система телевизионного наблюдения",
        "транспортной безопасности",
        "постов охраны",
        "средства отбо",
        "штаб го",
        "аварийно-спасательных",
    ]
    if any(marker in text_low for marker in throughput_markers):
        noise_markers = [
            marker
            for marker in noise_markers
            if marker not in {"биологические ресурсы", "водные биологические ресурсы"}
        ]
    return count_signal_hits(text_low, noise_markers) >= 1


def is_capacity_fact_card_worthy(row, text_low: str) -> bool:
    unit = str(row["unit"] or "")
    if unit in {"тыс. т/час", "тыс. т/сутки"}:
        return str(row["fact_type"] or "") == "line_capacity"
    if int(row["is_project_total"] or 0) != 1 and str(row["fact_type"] or "") == "annual_capacity":
        return False
    if count_signal_hits(
        text_low,
        [
            "компрессор",
            "насос",
            "очистные сооружения",
            "сточные воды",
            "дождевые воды",
            "отходы производства",
            "годовой расход",
            "источник выброс",
            "проектных глубин",
            "дноуглуб",
            "чел/час",
            "режим эксплуатации",
        ],
    ) >= 1:
        return False
    return count_signal_hits(
        text_low,
        [
            "грузооборот",
            "проектная мощность",
            "планируемая мощность",
            "годовой объем",
            "годовой объём",
            "объем перевалки",
            "объём перевалки",
            "перевал",
            "перегруз",
            "терминал",
            "причал",
        ],
    ) >= 1


def is_cargo_fact_card_worthy(text_low: str, topic: str = "") -> bool:
    if topic == "capacity" and count_signal_hits(
        text_low,
        [
            "грузооборот",
            "номенклатур",
            "виды грузов",
            "виды производственной деятельности",
            "прием",
            "приём",
            "хранение",
            "перевал",
        ],
    ) == 0:
        return False
    if count_signal_hits(
        text_low,
        [
            "класс опасности",
            "опасные вещества",
            "ндт",
            "очистка стоков",
            "очистка поверхностного стока",
            "нефтепродуктов методами",
            "технология область применения",
            "конвенция",
            "пднв",
            "гидрогеологические условия",
            "грунтовых вод",
            "нулевой вариант",
            "замена сетной",
            "вольер",
            "боновые заграждения",
            "ликвидации разлива",
            "правила обеспечения экологической безопасности",
            "сброс балластных вод",
            "судовые отходы",
            "не допускается",
        ],
    ) >= 1:
        return False
    return count_signal_hits(
        text_low,
        [
            "номенклатура грузов",
            "перегружаемых грузов",
            "перевалка",
            "перегрузка",
            "отгрузка",
            "прием",
            "хранение",
            "грузооборот",
            "грузов",
        ],
    ) >= 1


def is_location_fact_card_worthy(text_low: str) -> bool:
    if count_signal_hits(
        text_low,
        [
            "ближайш",
            "нормируем",
            "публичной кадастровой карты",
            "санитарно-защитн",
            "водоохранн",
            "затрагиваемые муниципальные образования",
            "трансграничного воздействия",
            "наличие территорий и (или) акваторий",
            "зон с ограниченным режимом природопользования",
            "особо охраняемые природные территории",
            "районирование территории рф по давлению ветра",
            "давлению ветра",
            "изученность территории",
            "топографических и картографических материалов",
            "станций наблюдений",
            "отбора гидрохимических",
            "гидробиологических проб",
            "опасные гидрометеоролог",
            "визуальное обследование строительных конструкций",
            "дефектов и повреждений",
            "паводки",
            "наводнения",
            "шторма",
            "ледовые явления",
            "обязательные постановления",
            "лоцманская проводка",
            "координатами",
            "альтернативный вариант",
            "нулевой вариант",
        ],
    ) >= 1:
        return False
    return count_signal_hits(
        text_low,
        [
            "объект расположен",
            "проектируемый объект",
            "площадка расположена",
            "месторасположение",
            "место реализации",
            "адрес",
            "земельный участок",
            "в акватории морского порта",
            "в границах морского порта",
        ],
    ) >= 1


def is_port_fact_card_worthy(text_low: str, fallback: bool = False) -> bool:
    if fallback and count_signal_hits(text_low, ["границы морского порта", "обязательные постановления", "капитан морского порта"]) >= 1:
        return False
    return count_signal_hits(text_low, ["морского порта", "морской порт", "акватории морского порта", "границах морского порта"]) >= 1


def is_summary_fact_card_worthy(fact_type: str, text_low: str) -> bool:
    if fact_type == "equipment_summary":
        return count_signal_hits(text_low, OPERATIONAL_EQUIPMENT_MARKERS) >= 1 and not is_non_operational_equipment_context(text_low)
    if fact_type == "rail_summary":
        return count_signal_hits(text_low, ["железнодорож", "ж/д", "вагон", "подъездной путь", "фронт выгрузки"]) >= 1
    if fact_type == "berths_summary":
        return count_signal_hits(text_low, ["причал", "швартов", "отбойн", "шпунт", "сваи", "кордон", "отметка дна"]) >= 1
    if fact_type == "warehouses_summary":
        return count_signal_hits(text_low, ["склад", "силос", "хранение груза", "хранения зерна", "контейнерная площадка"]) >= 1
    if fact_type == "vessels_summary":
        return count_signal_hits(text_low, ["расчетное судно", "расчётное судно", "дедвейт", "осадка", "танкер", "судно-судно"]) >= 1
    return True


def build_card_confidence(primary_profile_facts, card_profile_facts, project_profile_type: str | None) -> str:
    if primary_profile_facts:
        return "medium"
    if has_reliable_fallback_card_facts(card_profile_facts, project_profile_type):
        return "medium"
    return "low"


def has_reliable_fallback_card_facts(facts, project_profile_type: str | None) -> bool:
    fact_types = {str(row["fact_type"] or "") for row in facts}
    profile = project_profile_type or "terminal_project"
    if profile == "terminal_project":
        return "customer" in fact_types and "port" in fact_types and (
            "cargo_type" in fact_types or "object_location" in fact_types or "project_summary" in fact_types
        )
    if profile == "service_company":
        return "customer" in fact_types and "port" in fact_types
    if profile in {"port_wide_project", "rosmorport_project", "dredging_maintenance"}:
        return "port" in fact_types and ("customer" in fact_types or "project_summary" in fact_types)
    return False


def build_single_value_field(facts, fact_type: str) -> dict | None:
    candidates = [row for row in facts if row["fact_type"] == fact_type and row["display_value"]]
    if not candidates:
        return None
    if fact_type == "object_location":
        row = sorted(rank_fact_candidates(candidates), key=object_location_sort_key)[0]
    elif fact_type == "customer":
        row = sorted(rank_fact_candidates(candidates), key=customer_sort_key)[0]
    elif fact_type == "port":
        row = sorted(rank_fact_candidates(candidates), key=port_sort_key)[0]
    else:
        row = rank_fact_candidates(candidates)[0]
    display_value = row["display_value"]
    if fact_type == "port":
        display_value = normalize_port_name(str(display_value)) or display_value
    elif fact_type == "object_location":
        display_value = clean_object_location_value(str(display_value)) or display_value
    return {
        "value": display_value,
        "display": display_value,
        "status": "confirmed",
        "confidence": row["confidence"],
        "source_fragment_ids": [int(row["fragment_id"])],
    }


def build_customer_card_field(facts, announcement_title: str, announcement_customer: str) -> dict | None:
    fact_field = build_single_value_field(facts, "customer")
    title_field = build_title_single_value_field(infer_customer_from_title(announcement_title))
    notice_customer = infer_customer_from_notice_metadata(announcement_customer)
    notice_field = build_title_single_value_field(notice_customer) if is_reliable_notice_customer(notice_customer) else None
    if fact_field and not is_weak_customer_fact_field(fact_field, facts):
        return fact_field
    return notice_field or title_field or fact_field


def is_reliable_notice_customer(value: str | None) -> bool:
    if not value:
        return False
    value_low = value.lower().strip()
    if re.search(r"\b(ооо|ао|пао|зао|оао|фгуп|гуп|муп|фгбу)\b", value_low):
        return True
    tokens = [token for token in re.split(r"\s+", value_low) if token]
    if len(tokens) >= 2:
        return True
    return len(value_low) >= 8


def is_weak_customer_fact_field(field: dict, facts) -> bool:
    source_ids = {int(value) for value in field.get("source_fragment_ids") or []}
    if not source_ids:
        return False
    weak_markers = (
        "проектировщик",
        "генеральный проектировщик",
        "генеральной проектной организацией",
        "проектной организацией",
        "разработчик документации",
        "материалы разработан",
        "документация разработан",
        "утвержденная",
        "утвержденное",
        "утвержденные",
        "утверждено",
        "РїСЂРѕРµРєС‚РёСЂРѕРІС‰РёРє",
        "РіРµРЅРµСЂР°Р»СЊРЅС‹Р№ РїСЂРѕРµРєС‚РёСЂРѕРІС‰РёРє",
        "РіРµРЅРµСЂР°Р»СЊРЅРѕР№ РїСЂРѕРµРєС‚РЅРѕР№ РѕСЂРіР°РЅРёР·Р°С†РёРµР№",
        "РїСЂРѕРµРєС‚РЅРѕР№ РѕСЂРіР°РЅРёР·Р°С†РёРµР№",
        "СЂР°Р·СЂР°Р±РѕС‚С‡РёРє РґРѕРєСѓРјРµРЅС‚Р°С†РёРё",
        "РјР°С‚РµСЂРёР°Р»С‹ СЂР°Р·СЂР°Р±РѕС‚Р°РЅ",
        "РґРѕРєСѓРјРµРЅС‚Р°С†РёСЏ СЂР°Р·СЂР°Р±РѕС‚Р°РЅ",
        "СѓС‚РІРµСЂР¶РґРµРЅРЅР°СЏ",
        "СѓС‚РІРµСЂР¶РґРµРЅРЅРѕРµ",
        "СѓС‚РІРµСЂР¶РґРµРЅРЅС‹Рµ",
        "СѓС‚РІРµСЂР¶РґРµРЅРѕ",
    )
    strong_markers = (
        "сведения о заказчике",
        "заказчик:",
        "наименование заказчика",
        "наименование юридического лица",
        "инициатор деятельности",
        "застройщик",
        "СЃРІРµРґРµРЅРёСЏ Рѕ Р·Р°РєР°Р·С‡РёРєРµ",
        "Р·Р°РєР°Р·С‡РёРє:",
        "РЅР°РёРјРµРЅРѕРІР°РЅРёРµ Р·Р°РєР°Р·С‡РёРєР°",
        "РЅР°РёРјРµРЅРѕРІР°РЅРёРµ СЋСЂРёРґРёС‡РµСЃРєРѕРіРѕ Р»РёС†Р°",
        "РёРЅРёС†РёР°С‚РѕСЂ РґРµСЏС‚РµР»СЊРЅРѕСЃС‚Рё",
        "Р·Р°СЃС‚СЂРѕР№С‰РёРє",
    )
    for row in facts:
        if row["fact_type"] != "customer" or int(row["fragment_id"]) not in source_ids:
            continue
        fragment_text = str(row_value(row, "fragment_text", "") or "").lower()
        if any(marker in fragment_text for marker in strong_markers):
            return False
        if any(marker in fragment_text for marker in weak_markers):
            return True
    return False


def object_location_sort_key(row) -> tuple[int, int, int]:
    raw_value = str(row["display_value"] or "")
    cleaned_value = clean_object_location_value(raw_value) or raw_value
    value = cleaned_value.lower()
    fragment_text = str(row_value(row, "fragment_text", "") or "").lower()
    address_markers = ("расположение:", "месторасположение", "место реализации", "адрес", "ул.", "улица", "г.")
    specific_site_markers = (
        "терминального комплекса",
        "территория морского порта",
        "пристань",
        "причал №",
        "кадастров",
        "земельных участках",
    )
    generic_markers = ("расположен на", "расположена на", "расположено на", "расположен в", "расположена в")
    too_generic_markers = (
        "территории действующего предприятия",
        "участок застроен",
        "в границах земельного участка",
    )
    marine_markers = (
        "морского порта",
        "морской порт",
        "акватории морского порта",
        "акватории",
        "кольского залива",
        "реки дон",
    )
    if "морской порт" in value and "включает в себя участки акватории" in value:
        priority = 4
    elif any(marker in value for marker in too_generic_markers) and any(marker in fragment_text for marker in specific_site_markers):
        priority = 3
    elif any(marker in fragment_text for marker in ("проектируем", "участок намечаемого к строительству объекта")):
        priority = -1
    elif any(marker in value for marker in marine_markers):
        priority = 0
    elif any(marker in value for marker in address_markers) or any(marker in value for marker in specific_site_markers):
        priority = 1
    elif any(marker in value for marker in generic_markers):
        priority = 2
    else:
        priority = 3
    return (priority, len(value), int(row["id"]))


def row_value(row, key: str, default=None):
    try:
        return row[key]
    except (KeyError, IndexError):
        return default


def customer_sort_key(row) -> tuple[int, int]:
    value = str(row["display_value"] or "").lower()
    fragment_text = str(row_value(row, "fragment_text", "") or "").lower()
    if any(marker in fragment_text for marker in ("сведения о заказчике", "наименование юридического лица", "заказчик")):
        priority = 0
    elif any(marker in fragment_text for marker in ("проектировщик", "разработчик документации", "материалы разработан")):
        priority = 3
    elif any(marker in value for marker in ("экологического проектирования", "проектирован")):
        priority = 4
    else:
        priority = 1
    return (priority, int(row["id"]))


def port_sort_key(row) -> tuple[int, int, int]:
    normalized = normalize_port_name(str(row["display_value"] or "")) or ""
    value_low = str(row["display_value"] or "").lower()
    fragment_text = str(row_value(row, "fragment_text", "") or "").lower()
    if not normalized:
        priority = 9
    elif is_port_fact_from_location_fragment(fragment_text, normalized):
        priority = -2
    elif re.search(r"\s+в(?:\s+г\.?)?$", value_low):
        priority = 2
    else:
        priority = 0
    return (priority, len(normalized), int(row["id"]))


def is_port_fact_from_location_fragment(fragment_text: str, normalized_port: str) -> bool:
    text = fragment_text.lower()
    port_low = normalized_port.lower()
    location_markers = (
        "объект расположен",
        "район проектирования расположен",
        "место реализации",
        "место размещения",
        "площадка расположена",
        "в акватории морского порта",
        "в границах морского порта",
        "морского порта",
    )
    if not any(marker in text for marker in location_markers):
        return False
    return (
        f"морского порта {port_low}" in text
        or f"морской порт {port_low}" in text
        or f"порту {port_low}" in text
        or f"порт {port_low}" in text
    )


def build_multi_value_field(facts, fact_type: str) -> dict | None:
    candidates = [row for row in facts if row["fact_type"] == fact_type and row["display_value"]]
    if not candidates:
        return None
    values: list[str] = []
    source_fragment_ids: list[int] = []
    selected_rows: list = []
    seen: set[str] = set()
    for row in candidates:
        value = str(row["display_value"]).strip()
        if not value:
            continue
        if fact_type == "cargo_type" and is_card_cargo_value_noise(row, value):
            continue
        key = value.lower()
        if key in seen:
            continue
        seen.add(key)
        values.append(value)
        source_fragment_ids.append(int(row["fragment_id"]))
        selected_rows.append(row)
    if fact_type == "cargo_type":
        values, source_fragment_ids = clean_cargo_type_values(values, source_fragment_ids, selected_rows)
    if not values:
        return None
    return {
        "values": values,
        "display": "; ".join(values),
        "status": "confirmed",
        "confidence": "medium",
        "source_fragment_ids": source_fragment_ids,
    }


def clean_cargo_type_values(values: list[str], source_fragment_ids: list[int], rows: list | None = None) -> tuple[list[str], list[int]]:
    fishery_values = {"краб", "водные биоресурсы", "рыбопродукты"}
    has_fishery_values = any(value.lower() in fishery_values for value in values)
    has_oil = any(value.lower() == "нефть" for value in values)
    cleaned_values: list[str] = []
    cleaned_fragment_ids: list[int] = []
    for index, (value, fragment_id) in enumerate(zip(values, source_fragment_ids, strict=False)):
        row = rows[index] if rows and index < len(rows) else None
        value_low = value.lower()
        if has_fishery_values and value_low == "контейнер" and not is_strong_container_cargo_context(row):
            continue
        if has_oil and value_low == "нефтепродукты" and not is_explicit_cargo_value_context(row, "нефтепродукт"):
            continue
        cleaned_values.append(value)
        cleaned_fragment_ids.append(fragment_id)
    return cleaned_values, cleaned_fragment_ids


def is_explicit_cargo_value_context(row, value_marker: str) -> bool:
    if row is None:
        return False
    text = normalize_extracted_text_for_rules(str(row_value(row, "fragment_text", "") or "")).lower()
    if value_marker not in text:
        return False
    explicit_markers = (
        "номенклатура грузов",
        "номенклатура перегружаемых грузов",
        "виды грузов",
        "перевалка",
        "перегрузка",
        "грузооборот",
        "грузов",
    )
    return any(marker in text for marker in explicit_markers)


def is_strong_container_cargo_context(row) -> bool:
    if row is None:
        return False
    text = normalize_extracted_text_for_rules(str(row_value(row, "fragment_text", "") or "")).lower()
    strong_markers = (
        "teu",
        "дфэ",
        "контейнерооборот",
        "контейнерный терминал",
        "контейнерного терминала",
        "контейнерная площадка",
        "контейнерной площадки",
        "перегрузка контейнер",
        "перевалка контейнер",
        "обработка контейнер",
        "грузооборот контейнер",
        "контейнеров в год",
    )
    if any(marker in text for marker in strong_markers):
        return True
    return bool(
        re.search(r"\b\d+(?:[,.]\d+)?\s*(?:тыс\.?\s*)?(?:teu|дфэ)\b", text, flags=re.IGNORECASE)
        or re.search(r"контейнер\w*(?:\s+\w+){0,8}\s+\d+(?:[,.]\d+)?\s*(?:тыс\.?\s*)?(?:teu|дфэ|штук|контейнер)", text, flags=re.IGNORECASE)
    )


def is_card_cargo_value_noise(row, value: str) -> bool:
    value_low = value.lower()
    fragment_text = str(row_value(row, "fragment_text", "") or "").lower()
    if is_cargo_word_inside_org_name(fragment_text, value_low):
        return True
    grain_values = ("зерновые грузы", "Р·РµСЂРЅРѕРІС‹Рµ РіСЂСѓР·С‹")
    if any(value_low == marker.lower() for marker in grain_values) and any(
        marker in fragment_text or marker.lower() in fragment_text
        for marker in ("зерновоз", "вагон-зерновоз", "Р·РµСЂРЅРѕРІРѕР·", "РІР°РіРѕРЅ-Р·РµСЂРЅРѕРІРѕР·")
    ):
        if count_signal_hits(
            fragment_text,
            [
                "номенклатура грузов",
                "перевалка зерн",
                "перегрузка зерн",
                "отгрузка зерн",
                "РЅРѕРјРµРЅРєР»Р°С‚СѓСЂР° РіСЂСѓР·РѕРІ",
                "РїРµСЂРµРІР°Р»РєР° Р·РµСЂРЅ",
                "РїРµСЂРµРіСЂСѓР·РєР° Р·РµСЂРЅ",
                "РѕС‚РіСЂСѓР·РєР° Р·РµСЂРЅ",
            ],
        ) == 0:
            return True
    if any(value_low == marker.lower() for marker in grain_values) and count_signal_hits(
        fragment_text,
        [
            "номенклатура грузов",
            "перевалка зерн",
            "перегрузка зерн",
            "отгрузка зерн",
            "перевалки зерн",
            "перегрузки зерн",
            "отгрузки зерн",
            "прием зерн",
            "приём зерн",
            "хранения зерн",
            "зерно поступает",
            "РЅРѕРјРµРЅРєР»Р°С‚СѓСЂР° РіСЂСѓР·РѕРІ",
            "РїРµСЂРµРІР°Р»РєР° Р·РµСЂРЅ",
            "РїРµСЂРµРіСЂСѓР·РєР° Р·РµСЂРЅ",
            "РѕС‚РіСЂСѓР·РєР° Р·РµСЂРЅ",
            "РїРµСЂРµРІР°Р»РєРё Р·РµСЂРЅ",
            "РїРµСЂРµРіСЂСѓР·РєРё Р·РµСЂРЅ",
            "РѕС‚РіСЂСѓР·РєРё Р·РµСЂРЅ",
            "РїСЂРёРµРј Р·РµСЂРЅ",
            "РїСЂРёС‘Рј Р·РµСЂРЅ",
            "С…СЂР°РЅРµРЅРёСЏ Р·РµСЂРЅ",
            "Р·РµСЂРЅРѕ РїРѕСЃС‚СѓРїР°РµС‚",
        ],
    ) == 0:
        return True
    if value_low == "цемент" and any(marker in fragment_text for marker in ("производство цемент", "выпуск цемент", "цементный завод")):
        if any(marker in fragment_text for marker in ("шлак", "гипс", "песок", "инертн")):
            return True
    if value_low == "контейнер" and any(marker in fragment_text for marker in ("отход", "мусор", "сточные вод")):
        return True
    if value_low == "сера" and any(marker in fragment_text for marker in ("диоксид серы", "оксид серы", "выброс")):
        return True
    if value_low == "нефтепродукты" and any(
        marker in fragment_text
        for marker in ("разлив", "пларн", "млрн", "ларн", "противопожар", "пожар")
    ) and not any(marker in fragment_text for marker in ("номенклатура грузов", "перевалка нефтепродуктов", "перегрузка нефтепродуктов")):
        return True
    if value_low == "нефтепродукты" and "номенклатура перегружаемых грузов" in fragment_text and "нефть" in fragment_text:
        return True
    if value_low == "железобетонные изделия":
        strong_cargo_context = any(
            marker in fragment_text
            for marker in (
                "номенклатура грузов",
                "номенклатура перегружаемых грузов",
                "виды грузов",
                "перегрузка железобетонных",
                "перевалка железобетонных",
                "грузооборот железобетонных",
            )
        )
        construction_context = any(
            marker in fragment_text
            for marker in (
                "якорь железобетонный",
                "гравитационных железобетонных",
                "железобетонных призматических якор",
                "железобетонный массой",
                "железобетонных массив",
                "якорно-швартов",
                "конструкция",
                "конструктивн",
                "свай",
                "фундамент",
                "строитель",
                "монтаж",
            )
        )
        if construction_context and not strong_cargo_context:
            return True
    return False


def is_cargo_word_inside_org_name(fragment_text: str, value_low: str) -> bool:
    cargo_markers_by_value = {
        "нефтепродукты": ("нефтепродукт",),
        "нефть": ("нефт",),
        "уголь": ("угол",),
        "РЅРµС„С‚РµРїСЂРѕРґСѓРєС‚С‹".lower(): ("РЅРµС„С‚РµРїСЂРѕРґСѓРєС‚".lower(),),
        "РЅРµС„С‚СЊ".lower(): ("РЅРµС„С‚".lower(),),
        "СѓРіРѕР»СЊ".lower(): ("СѓРіРѕР»".lower(),),
    }
    markers = cargo_markers_by_value.get(value_low)
    if not markers:
        return False
    org_prefix = r"(?:ооо|оао|ао|пао|зао|фгуп|муп|гуп|рѕрѕрѕ|рѕр°рѕ|р°рѕ|рїр°рѕ|р·р°рѕ|с„рірѓрї|рјсѓрї|рісѓрї)"
    for marker in markers:
        if marker not in fragment_text:
            continue
        if re.search(rf"{org_prefix}\s*[\"«В«]?\s*[^.;\n]{{0,80}}{re.escape(marker)}[^.;\n]{{0,80}}[\"»В»]?", fragment_text, flags=re.IGNORECASE):
            if not is_explicit_cargo_value_context_text(fragment_text, marker):
                return True
    return False


def is_explicit_cargo_value_context_text(text: str, value_marker: str) -> bool:
    if value_marker not in text:
        return False
    explicit_markers = (
        "РЅРѕРјРµРЅРєР»Р°С‚СѓСЂР° РіСЂСѓР·РѕРІ",
        "РЅРѕРјРµРЅРєР»Р°С‚СѓСЂР° РїРµСЂРµРіСЂСѓР¶Р°РµРјС‹С… РіСЂСѓР·РѕРІ",
        "РІРёРґС‹ РіСЂСѓР·РѕРІ",
        "РїРµСЂРµРІР°Р»РєР°",
        "РїРµСЂРµРіСЂСѓР·РєР°",
        "РѕС‚РіСЂСѓР·РєР°",
        "РіСЂСѓР·РѕРѕР±РѕСЂРѕС‚",
        "номенклатура грузов",
        "номенклатура перегружаемых грузов",
        "виды грузов",
        "перевалка",
        "перегрузка",
        "отгрузка",
        "грузооборот",
    )
    return any(marker in text for marker in explicit_markers)


def build_title_single_value_field(value: str | None) -> dict | None:
    if not value:
        return None
    return {
        "value": value,
        "display": value,
        "status": "inferred_from_title",
        "confidence": "low",
        "source_fragment_ids": [],
    }


def infer_port_from_location_field(location_field: dict | None) -> str | None:
    if not location_field:
        return None
    value = str(location_field.get("value") or location_field.get("display") or "")
    if not value:
        return None
    return infer_port_from_title(value)


def build_title_multi_value_field(values: list[str] | None) -> dict | None:
    if not values:
        return None
    unique_values: list[str] = []
    seen: set[str] = set()
    for value in values:
        clean = value.strip()
        key = clean.lower()
        if not clean or key in seen:
            continue
        seen.add(key)
        unique_values.append(clean)
    if not unique_values:
        return None
    return {
        "values": unique_values,
        "display": "; ".join(unique_values),
        "status": "inferred_from_title",
        "confidence": "low",
        "source_fragment_ids": [],
    }


def infer_cargo_types_from_title(title: str) -> list[str]:
    title_low = normalize_extracted_text_for_rules(title.lower())
    values = extract_cargo_types(title_low, section_type="project_description")
    title_markers = [
        (r"\bзернов\w+", "зерновые грузы"),
        (r"\bнасыпн\w+", "насыпные грузы"),
        (r"\bнавалочн\w+", "навалочные грузы"),
        (r"\bналивн\w+", "наливные грузы"),
        (r"\bнефтеналивн\w+", "нефтепродукты"),
        (r"\bгенеральн\w+", "генеральные грузы"),
        (r"\bнефтепродукт\w+", "нефтепродукты"),
        (r"\bконтейнер\w+", "контейнер"),
        (r"\bугл\w*", "уголь"),
        (r"\bцемент\w*", "цемент"),
        (r"\bсера\b", "сера"),
        (r"\bаммиак\w*", "аммиак"),
        (r"\bудобрени\w*", "удобрения"),
    ]
    for pattern, label in title_markers:
        if re.search(pattern, title_low, flags=re.IGNORECASE) and label not in values:
            values.append(label)
    return values


def infer_service_operation_from_title(title: str) -> str | None:
    title = re.sub(r"\s+", " ", title or "").strip()
    match = re.search(r"\b(по\s+бункеровк\w*\s*(?:\([^)]{1,80}\))?\s+суд\w*[^,.()]{0,120})", title, flags=re.IGNORECASE)
    if match:
        return match.group(1).strip(" \t\r\n:;,.")
    match = re.search(r"\b(по\s+перегрузк\w*\s+[^,.()]{3,120})", title, flags=re.IGNORECASE)
    if match:
        return match.group(1).strip(" \t\r\n:;,.")
    match = re.search(r"\b(бункеровк\w*\s+суд\w*[^,.()]{0,80})", title, flags=re.IGNORECASE)
    if match:
        return match.group(1).strip(" \t\r\n:;,.")
    match = re.search(r"\b(по\s+(?:при[её]му|снабжению|обслуживанию|перевозке|погрузк\w*)\s+[^,.()]{3,120})", title, flags=re.IGNORECASE)
    if match:
        return match.group(1).strip(" \t\r\n:;,.")
    return None


def infer_dredging_summary_from_title(title: str) -> str | None:
    title = re.sub(r"\s+", " ", title or "").strip()
    if not title:
        return None
    match = re.search(
        r"\b(по\s+поддержан\w*\s+проектных\s+глубин[^.]{0,180})",
        title,
        flags=re.IGNORECASE,
    )
    if match:
        return match.group(1).strip(" \t\r\n:;,.")
    match = re.search(
        r"\b((?:эксплуатационн\w+\s+дноуглублени\w+|ремонтн\w+\s+черпани\w+)[^.]{0,180})",
        title,
        flags=re.IGNORECASE,
    )
    if match:
        return match.group(1).strip(" \t\r\n:;,.")
    if re.search(r"дноуглуб|проектн\w+\s+глубин|черпани", title, flags=re.IGNORECASE):
        return title[:240].rstrip(" \t\r\n:;,.")
    return None


def infer_port_from_title(title: str) -> str | None:
    title_low = normalize_extracted_text_for_rules(title.lower())
    known_ports = [
        ("большой порт санкт-петербург", "Большой порт Санкт-Петербург"),
        ("санкт-петербург", "Санкт-Петербург"),
        ("новороссийск", "Новороссийск"),
        ("ростов-на-дону", "Ростов-на-Дону"),
        ("ростов на дону", "Ростов-на-Дону"),
        ("архангельск", "Архангельск"),
        ("выборг", "Выборг"),
        ("тамань", "Тамань"),
        ("кавказ", "Кавказ"),
        ("магадан", "Магадан"),
        ("мурманск", "Мурманск"),
        ("находка", "Находка"),
        ("усть-луга", "Усть-Луга"),
        ("усть луга", "Усть-Луга"),
        ("приморск", "Приморск"),
        ("высоцк", "Высоцк"),
        ("анадыр", "Анадырь"),
        ("певек", "Певек"),
        ("советская гавань", "Советская Гавань"),
    ]
    ports = extract_port_names(title)
    if ports:
        first_port = ports[0]
        first_low = first_port.lower()
        if "област" not in first_low and "край" not in first_low and first_low not in {"чукотснаб"}:
            return first_port

    for marker, port in known_ports:
        if marker in title_low:
            return port
    return None


def infer_customer_from_title(title: str) -> str | None:
    match = re.search(r"\b(ООО|АО|ПАО|ЗАО|ОАО)\s*[«\"]([^»\"]{2,80})[»\"]", title)
    if match:
        return f"{match.group(1)} «{match.group(2).strip()}»"
    return None


def infer_customer_from_notice_metadata(customer: str) -> str | None:
    customer = re.sub(r"\s+", " ", customer or "").strip(" \t\r\n:;,.")
    if not customer:
        return None
    if len(customer) < 3 or customer.lower() in {"нет", "не указан", "не указано"}:
        return None
    legal = infer_customer_from_title(customer)
    if legal:
        return legal
    parts = re.split(r"(\s+-\s+)", customer)
    return "".join(part if re.fullmatch(r"\s+-\s+", part) else part[:1].upper() + part[1:] for part in parts)


def infer_object_location_from_title(title: str) -> str | None:
    title = re.sub(r"\s+", " ", title or "").strip()
    if not title:
        return None
    patterns = [
        r"(в границах морского порта .{3,220})",
        r"(на территории морского порта .{3,180})",
        r"(на акватории морского порта .{3,180})",
        r"(расположенн\w*\s+по адресу:\s*.{10,300})",
        r"(местоположение:\s*.{10,260})",
    ]
    for pattern in patterns:
        match = re.search(pattern, title, flags=re.IGNORECASE)
        if match:
            value = match.group(1).strip(" \t\r\n:;,.")
            return trim_title_location_tail(value)
    return None


def trim_title_location_tail(value: str) -> str:
    value = re.sub(r"\s+", " ", value or "").strip(" \t\r\n:;,.")
    if len(value) <= 260:
        return value
    cut = value[:260]
    last_separator = max(cut.rfind(","), cut.rfind(";"))
    if last_separator >= 120:
        return cut[:last_separator].strip(" \t\r\n:;,.")
    return cut.rstrip(" \t\r\n:;,.")


def build_profile_cargo_types_field(facts, announcement_title: str, project_profile_type: str | None) -> dict | None:
    title_field = build_title_multi_value_field(infer_cargo_types_from_title(announcement_title))
    primary_field = build_multi_value_field(facts, "cargo_type")
    if project_profile_type == "service_company" and title_field:
        return title_field
    return primary_field or title_field


def build_secondary_cargo_types_field(facts) -> dict | None:
    explicit_rows = [
        row
        for row in facts
        if row["fact_type"] == "cargo_type"
        and any(
            marker in str(row_value(row, "fragment_text", "") or "").lower()
            for marker in ("номенклатура грузов", "номенклатура перегружаемых грузов", "перегружаемых грузов")
        )
    ]
    return build_multi_value_field(explicit_rows, "cargo_type")


def build_total_capacity_field(facts) -> dict | None:
    candidates = [
        row for row in facts
        if row["fact_type"] == "annual_capacity" and int(row["is_project_total"] or 0) == 1
        and (row["unit"] or "") != "тыс. т/час"
        and is_total_capacity_candidate_plausible(row)
    ]
    if not candidates:
        return None
    row = sorted(rank_fact_candidates(candidates), key=total_capacity_sort_key)[0]
    normalized = parse_json_maybe(row["normalized_value_json"]) or {}
    raw_display = format_total_capacity_display(normalized.get("value"), row["unit"] or normalized.get("unit"))
    return {
        "value": normalized.get("value"),
        "unit": row["unit"] or normalized.get("unit"),
        "raw": raw_display or row["display_value"],
        "status": "confirmed",
        "confidence": row["confidence"],
        "source_fragment_ids": [int(row["fragment_id"])],
    }


def format_total_capacity_display(value: object, unit: str | None) -> str:
    unit_clean = str(unit or "").strip()
    try:
        numeric_value = float(value)
    except (TypeError, ValueError):
        return ""
    if unit_clean == "тыс. т/год" and numeric_value >= 1000:
        mln_value = numeric_value / 1000.0
        if abs(mln_value - round(mln_value)) < 1e-9:
            return f"{int(round(mln_value))} млн т/год"
        return f"{mln_value:.1f}".rstrip("0").rstrip(".") + " млн т/год"
    if numeric_value.is_integer():
        number_text = str(int(numeric_value))
    else:
        number_text = f"{numeric_value:g}"
    return f"{number_text} {unit_clean}".strip()


def is_total_capacity_candidate_plausible(row) -> bool:
    normalized = parse_json_maybe(row["normalized_value_json"]) or {}
    unit = row["unit"] or normalized.get("unit")
    value = normalized.get("value")
    try:
        numeric_value = float(value)
    except (TypeError, ValueError):
        return True
    raw = str(row["display_value"] or row["raw_text"] or "").lower()
    fragment_text = str(row_value(row, "fragment_text", "") or "").lower()
    if unit == "тыс. т/год" and numeric_value > 100000:
        return False
    if unit == "тыс. т/год" and "млн" in raw and numeric_value > 100000:
        return False
    if "12 000 млн" in raw or "12 000 млн" in fragment_text:
        return False
    return True


def total_capacity_sort_key(row) -> tuple[int, float, int]:
    normalized = parse_json_maybe(row["normalized_value_json"]) or {}
    value = normalized.get("value")
    try:
        numeric_value = float(value)
    except (TypeError, ValueError):
        numeric_value = 0.0
    confidence_rank = {"high": 0, "medium": 1, "low": 2}
    return (confidence_rank.get(str(row["confidence"]), 9), -numeric_value, int(row["id"]))


def build_cargo_capacities_field(facts) -> dict | None:
    candidates = [
        row
        for row in facts
        if row["fact_type"] in {"annual_capacity", "line_capacity"}
        and (
            row["fact_subtype"] == "cargo_specific"
            or (row["fact_subtype"] == "line_capacity" and (row["unit"] or "") in {"тыс. т/час", "тыс. т/сутки"})
        )
    ]
    if candidates:
        values = []
        source_fragment_ids: list[int] = []
        seen: set[tuple[str, float | None, str, str]] = set()
        for row in rank_fact_candidates(candidates):
            normalized = parse_json_maybe(row["normalized_value_json"]) or {}
            key = (
                str(normalized.get("cargo_hint") or ""),
                normalized.get("value"),
                str(row["unit"] or normalized.get("unit") or ""),
                str(normalized.get("role") or row["fact_subtype"] or ""),
            )
            if key in seen:
                continue
            seen.add(key)
            item = {
                "cargo": normalized.get("cargo_hint") or "",
                "value": normalized.get("value"),
                "unit": row["unit"] or normalized.get("unit"),
                "role": normalized.get("role") or row["fact_subtype"],
                "raw": row["raw_text"],
                "confidence": row["confidence"],
                "source_fragment_id": int(row["fragment_id"]),
            }
            values.append(item)
            source_fragment_ids.append(int(row["fragment_id"]))
        display_parts = []
        for item in values:
            cargo_prefix = f"{item['cargo']}: " if item.get("cargo") else ""
            display_parts.append(f"{cargo_prefix}{item['value']} {item['unit']}".strip())
        return {
            "values": values,
            "display": "; ".join(display_parts),
            "status": "confirmed",
            "confidence": "medium",
            "source_fragment_ids": unique_ints(source_fragment_ids),
        }

    cargo_values = build_multi_value_field(facts, "cargo_type")
    if cargo_values is None:
        return None
    return {
        "values": [],
        "display": cargo_values["display"],
        "status": "uncertain",
        "confidence": "low",
        "source_fragment_ids": cargo_values["source_fragment_ids"],
    }


def build_additional_findings_field(
    primary_facts,
    secondary_evidence_facts,
    project_profile_type: str | None = None,
    announcement_title: str = "",
) -> dict | None:
    project_summary = build_summary_field(primary_facts, "project_summary")
    profile_card = build_profile_card_field(primary_facts, project_profile_type, announcement_title)
    profile_evidence = build_profile_specific_evidence_field(primary_facts, project_profile_type)
    secondary_evidence = build_secondary_evidence_field(secondary_evidence_facts)
    if project_summary is None and profile_card is None and profile_evidence is None and secondary_evidence is None:
        return None
    output: dict = {
        "values": [],
        "status": "confirmed" if project_summary else "secondary_only",
        "confidence": project_summary.get("confidence", "low") if project_summary else "low",
    }
    source_fragment_ids: list[int] = []
    if project_summary:
        output["summary"] = project_summary.get("summary")
        source_fragment_ids.extend(project_summary.get("source_fragment_ids") or [])
    if profile_card:
        output["profile_card"] = profile_card
        source_fragment_ids.extend(profile_card.get("source_fragment_ids") or [])
    if profile_evidence:
        output["profile_evidence"] = profile_evidence
        source_fragment_ids.extend(profile_evidence.get("source_fragment_ids") or [])
    if secondary_evidence:
        output["secondary_evidence"] = secondary_evidence
        source_fragment_ids.extend(secondary_evidence.get("source_fragment_ids") or [])
    if source_fragment_ids:
        output["source_fragment_ids"] = unique_ints([int(value) for value in source_fragment_ids])
    return output


def build_profile_card_field(primary_facts, project_profile_type: str | None, announcement_title: str = "") -> dict | None:
    profile = project_profile_type or "terminal_project"
    if profile == "terminal_project":
        return None

    fields_by_profile = {
        "service_company": [
            ("service_operation_summary", "summary", "service_operation_summary"),
            ("service_area_summary", "summary", "service_area_summary"),
            ("operator", "single", "operator"),
            ("customer", "single", "customer"),
            ("cargo_types", "multi", "cargo_type"),
            ("ports", "multi", "port"),
            ("operating_mode", "single_summary", "operating_mode"),
        ],
        "dredging_maintenance": [
            ("dredging_summary", "summary", "dredging_summary"),
            ("customer", "single", "customer"),
            ("developer", "single", "developer"),
            ("designer", "single", "designer"),
            ("operator", "single", "operator"),
            ("affected_berths", "summary", "berths_summary"),
            ("ports", "multi", "port"),
            ("timeline_summary", "summary", "timeline_summary"),
        ],
        "port_wide_project": [
            ("port_area_summary", "summary", "port_area_summary"),
            ("service_area_summary", "summary", "service_area_summary"),
            ("customer", "single", "customer"),
            ("developer", "single", "developer"),
            ("ports", "multi", "port"),
            ("water_area", "single", "water_area"),
            ("land_plot", "single", "land_plot"),
            ("site_address", "single", "site_address"),
            ("object_location", "single", "object_location"),
            ("timeline_summary", "summary", "timeline_summary"),
        ],
        "rosmorport_project": [
            ("port_area_summary", "summary", "port_area_summary"),
            ("dredging_summary", "summary", "dredging_summary"),
            ("customer", "single", "customer"),
            ("developer", "single", "developer"),
            ("operator", "single", "operator"),
            ("affected_berths", "summary", "berths_summary"),
            ("ports", "multi", "port"),
            ("water_area", "single", "water_area"),
            ("land_plot", "single", "land_plot"),
            ("site_address", "single", "site_address"),
            ("object_location", "single", "object_location"),
        ],
        "plarn_project": [
            ("summary", "summary", "project_summary"),
            ("ports", "multi", "port"),
            ("object_location", "single", "object_location"),
        ],
        "environmental_only": [
            ("summary", "summary", "project_summary"),
            ("ports", "multi", "port"),
            ("object_location", "single", "object_location"),
        ],
    }
    specs = fields_by_profile.get(profile)
    if not specs:
        return None

    fields: dict = {}
    source_fragment_ids: list[int] = []
    for field_name, builder, fact_type in specs:
        if builder == "summary":
            value = build_summary_field(primary_facts, fact_type)
        elif builder == "single_summary":
            value = build_summary_like_single_field(primary_facts, fact_type)
        elif builder == "single":
            value = build_single_value_field(primary_facts, fact_type)
        elif builder == "multi":
            value = build_multi_value_field(primary_facts, fact_type)
        else:
            value = None
        if not value:
            continue
        fields[field_name] = value
        source_fragment_ids.extend(value.get("source_fragment_ids") or [])

    if profile in {"port_wide_project", "rosmorport_project"} and "port_area_summary" not in fields:
        port_area_fallback = build_port_area_fallback_field(primary_facts)
        if port_area_fallback:
            fields["port_area_summary"] = port_area_fallback
            source_fragment_ids.extend(port_area_fallback.get("source_fragment_ids") or [])

    if profile == "service_company":
        if "customer" not in fields:
            title_customer = infer_customer_from_title(announcement_title)
            if title_customer:
                fields["customer"] = build_title_single_value_field(title_customer)
        if "ports" not in fields:
            title_port = infer_port_from_title(announcement_title)
            if title_port:
                fields["ports"] = build_title_multi_value_field([title_port])
        if "service_operation_summary" not in fields:
            title_operation = infer_service_operation_from_title(announcement_title)
            if title_operation:
                fields["service_operation_summary"] = {
                    "summary": title_operation,
                    "values": [],
                    "status": "inferred_from_title",
                    "confidence": "low",
                    "source": "ovos_notice_title",
                }

    if profile == "dredging_maintenance" and "dredging_summary" not in fields:
        title_dredging_summary = infer_dredging_summary_from_title(announcement_title)
        if title_dredging_summary:
            fields["dredging_summary"] = {
                "summary": title_dredging_summary,
                "values": [],
                "status": "inferred_from_title",
                "confidence": "low",
                "source": "ovos_notice_title",
            }

    if not fields:
        return None
    return {
        "profile_type": profile,
        "fields": fields,
        "status": "confirmed",
        "confidence": "medium",
        "source_fragment_ids": unique_ints([int(value) for value in source_fragment_ids]),
    }


def build_port_area_fallback_field(facts) -> dict | None:
    water_area_rows = [
        row
        for row in facts
        if row["fact_type"] == "water_area" and row["display_value"] and is_informative_water_area_value(str(row["display_value"]))
    ]
    if water_area_rows:
        row = sorted(rank_fact_candidates(water_area_rows), key=water_area_sort_key)[0]
        return {
            "summary": row["display_value"],
            "values": [],
            "status": "derived_from_location_fact",
            "confidence": row["confidence"],
            "source_fragment_ids": [int(row["fragment_id"])],
        }

    ports = build_multi_value_field(facts, "port")
    if ports:
        return {
            "summary": f"Портовая зона: {ports.get('display')}",
            "values": [],
            "status": "derived_from_port_fact",
            "confidence": ports.get("confidence", "low"),
            "source_fragment_ids": ports.get("source_fragment_ids") or [],
        }
    return None


def is_informative_water_area_value(value: str) -> bool:
    value_low = value.lower().strip(" .;:,")
    if value_low in {"акватории", "акватория"}:
        return False
    if len(value_low) < 18:
        return False
    if any(marker in value_low for marker in ("кормить рыбу", "размещается в здании", "образование", "акватория порта не")):
        return False
    return True


def water_area_sort_key(row) -> tuple[int, int, int]:
    value = str(row["display_value"] or "").lower()
    has_named_port = bool(re.search(r"порт\w*\s+[а-яёa-z-]+", value, flags=re.IGNORECASE))
    has_water_name = any(marker in value for marker in ("финск", "бьёркезунд", "залив", "пролив"))
    priority = 0 if has_named_port else 1 if has_water_name else 2
    return (priority, -len(value), int(row["id"]))


def build_profile_specific_evidence_field(primary_facts, project_profile_type: str | None) -> dict | None:
    profile_fact_types = {
        "service_company": ["service_operation_summary", "service_area_summary"],
        "dredging_maintenance": ["dredging_summary", "berths_summary"],
        "port_wide_project": ["port_area_summary", "service_area_summary"],
        "rosmorport_project": ["port_area_summary", "dredging_summary", "berths_summary"],
    }.get(project_profile_type or "")
    if not profile_fact_types:
        return None
    values: list[dict] = []
    source_fragment_ids: list[int] = []
    for fact_type in profile_fact_types:
        field = build_summary_field(primary_facts, fact_type)
        if not field:
            continue
        values.append(
            {
                "fact_type": fact_type,
                "summary": field.get("summary"),
                "confidence": field.get("confidence"),
                "source_fragment_ids": field.get("source_fragment_ids") or [],
            }
        )
        source_fragment_ids.extend(field.get("source_fragment_ids") or [])
    if not values:
        return None
    return {
        "values": values,
        "display": "; ".join(str(item.get("summary") or "") for item in values if item.get("summary")),
        "status": "confirmed",
        "confidence": "medium",
        "source_fragment_ids": unique_ints([int(value) for value in source_fragment_ids]),
    }


def build_secondary_evidence_field(facts) -> dict | None:
    evidence_fact_types = {"cargo_type", "annual_capacity", "line_capacity"}
    candidates = [
        row
        for row in facts
        if row["fact_type"] in evidence_fact_types and (row["display_value"] or row["raw_text"])
    ]
    if not candidates:
        return None
    values: list[dict] = []
    source_fragment_ids: list[int] = []
    seen: set[tuple[str, str, str]] = set()
    for row in rank_fact_candidates(candidates):
        normalized = parse_json_maybe(row["normalized_value_json"]) or {}
        value = str(row["display_value"] or row["raw_text"] or "").strip()
        if not value:
            continue
        key = (str(row["fact_type"]), str(row["fact_subtype"] or ""), value.lower())
        if key in seen:
            continue
        seen.add(key)
        item = {
            "fact_type": row["fact_type"],
            "fact_subtype": row["fact_subtype"],
            "value": value,
            "unit": row["unit"],
            "document_type": row["document_type"],
            "document_role_rank": row["document_role_rank"],
            "confidence": row["confidence"],
            "source_fragment_id": int(row["fragment_id"]),
        }
        if normalized.get("value") is not None:
            item["normalized_value"] = normalized.get("value")
        if normalized.get("role"):
            item["role"] = normalized.get("role")
        values.append(item)
        source_fragment_ids.append(int(row["fragment_id"]))
    if not values:
        return None
    display_parts = [
        f"{item['fact_type']}: {item['value']}" for item in values[:8]
    ]
    return {
        "values": values,
        "display": "; ".join(display_parts),
        "status": "secondary_evidence",
        "confidence": "low",
        "source_fragment_ids": unique_ints(source_fragment_ids),
    }


def unique_ints(values: list[int]) -> list[int]:
    output: list[int] = []
    seen: set[int] = set()
    for value in values:
        if value in seen:
            continue
        seen.add(value)
        output.append(value)
    return output


def build_summary_field(facts, summary_fact_type: str) -> dict | None:
    candidates = [row for row in facts if row["fact_type"] == summary_fact_type and row["display_value"]]
    if not candidates:
        return None
    row = rank_fact_candidates(candidates)[0]
    return {
        "summary": row["display_value"],
        "values": [],
        "status": "confirmed",
        "confidence": row["confidence"],
        "source_fragment_ids": [int(row["fragment_id"])],
    }


def build_summary_like_single_field(facts, fact_type: str) -> dict | None:
    candidates = [row for row in facts if row["fact_type"] == fact_type and row["display_value"]]
    if not candidates:
        return None
    row = rank_fact_candidates(candidates)[0]
    return {
        "summary": row["display_value"],
        "values": [],
        "status": "confirmed",
        "confidence": row["confidence"],
        "source_fragment_ids": [int(row["fragment_id"])],
    }


def build_special_materials_field(values: list[str], document_ids: list[int]) -> dict | None:
    if not values:
        return None
    return {
        "values": values,
        "display": "; ".join(values),
        "status": "confirmed",
        "confidence": "medium",
        "source_document_ids": document_ids,
    }


def aggregate_special_materials(documents) -> list[str]:
    values: list[str] = []
    seen: set[str] = set()
    for row in documents:
        payload = parse_json_maybe(row["special_materials_detected_json"])
        if not isinstance(payload, list):
            continue
        for item in payload:
            value = str(item).strip()
            if not value:
                continue
            key = value.lower()
            if key in seen:
                continue
            seen.add(key)
            values.append(value)
    return values


def aggregate_manual_review_reasons(documents) -> list[str]:
    reasons: list[str] = []
    seen: set[str] = set()
    for row in documents:
        if int(row["manual_review_flag"] or 0) != 1:
            continue
        value = str(row["manual_review_reason"] or "").strip()
        if not value:
            value = "document_manual_review"
        if value in seen:
            continue
        seen.add(value)
        reasons.append(value)
    return reasons


def rank_fact_candidates(rows) -> list:
    confidence_rank = {"high": 0, "medium": 1, "low": 2}
    return sorted(
        rows,
        key=lambda row: (
            confidence_rank.get(str(row["confidence"]), 9),
            0 if int(row["is_project_total"] or 0) == 1 else 1,
            int(row["id"]),
        ),
    )


def parse_json_maybe(value):
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return value
    try:
        return json.loads(value)
    except Exception:
        return None


def extract_docx_text_from_path(file_path: Path) -> str:
    with zipfile.ZipFile(file_path) as archive:
        xml_bytes = archive.read("word/document.xml")
    root = ET.fromstring(xml_bytes)
    chunks = [node.text.strip() for node in root.iter() if node.text and node.text.strip()]
    return "\n".join(chunks)


def extract_legacy_doc_text_from_path(file_path: Path) -> str:
    content = file_path.read_bytes()
    chunks: list[str] = []
    for encoding in ("utf-8", "utf-16le", "cp1251", "latin-1"):
        try:
            decoded = content.decode(encoding, errors="ignore")
        except Exception:
            continue
        decoded = decoded.strip()
        if decoded:
            chunks.append(decoded)
    return max(chunks, key=len, default="")


def find_source_archive_path(file_path: Path) -> str | None:
    for parent in file_path.parents:
        if parent.suffix.lower() in {".zip", ".rar", ".7z"}:
            return str(parent)
    return None


def find_path_inside_archive(file_path: Path) -> str | None:
    archive_path = find_source_archive_path(file_path)
    if archive_path is None:
        return None
    archive_parent = Path(archive_path).parent
    try:
        return str(file_path.relative_to(archive_parent))
    except ValueError:
        return file_path.name


def maybe_mark_excluded_file(path: Path) -> Path:
    if path.name.startswith("EXCLUDE_"):
        return path
    target = path.with_name(f"EXCLUDE_{path.name}")
    if target.exists():
        return target
    if not path.exists():
        LOGGER.info("Excluded file already missing or moved: %s", path)
        return path
    try:
        path.rename(target)
        return target
    except FileNotFoundError:
        LOGGER.info("Excluded file disappeared before rename: %s", path)
    except OSError as exc:
        LOGGER.warning("Failed to rename excluded file: %s reason=%s", path, exc)
    return path


def update_file_row(
    conn: sqlite3.Connection,
    file_id: int,
    pages: int | None,
    score: float,
    exclude_flag: int,
    exclude_reason: str | None,
    extracted_path: str | None,
    file_path: str,
    file_name: str,
) -> None:
    conn.execute(
        """
        UPDATE files
        SET
            file_name = ?,
            file_path = ?,
            pages = ?,
            score = ?,
            exclude_flag = ?,
            exclude_reason = ?,
            extracted_path = ?
        WHERE id = ?
        """,
        (file_name, file_path, pages, score, exclude_flag, exclude_reason, extracted_path, file_id),
    )
