from __future__ import annotations

import json
import logging
import re
import sqlite3
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from difflib import SequenceMatcher
from typing import Callable

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.m7_assembly import (
    replace_answer_evidence_pack,
    replace_card_evidence_and_project_card,
    replace_failed_material_mismatch,
    replace_failed_source_profile_issue,
)
from ovos_monitor.pipeline.m7_card_policy import not_applicable_card_fields
from ovos_monitor.pipeline.m7_card_field_trace import (
    CardFieldTraceInput,
    make_card_field_trace_input,
    remember_new_value_methods,
    remember_value_methods,
    replace_card_field_trace,
    replace_failed_card_field_trace,
)
from ovos_monitor.pipeline.m7_cargo_capacity_blocks import (
    CargoCapacityBlock,
    CargoCapacityRow,
    detect_cargo_capacity_blocks,
    extract_cargo_capacity_rows,
    extract_header_unit_table_rows,
    extract_implicit_thousand_ton_table_rows,
    rerank_cargo_capacity_blocks,
)
from ovos_monitor.pipeline.material_identity import MISMATCH_STATUS
from ovos_monitor.pipeline.m7_llm_extraction import LlmExtractionResult, ModelCaller, extract_with_llm, warmup_llm_extraction
from ovos_monitor.pipeline.m7_retrieval import (
    ANSWER_TOPICS,
    CARD_FIELDS,
    RetrievalCandidate,
    RetrievalWindow,
    augment_card_candidates_with_cargo_capacity_supplements,
    build_answer_windows,
    build_card_windows,
    get_retrieval_profile,
    retrieve_answer_candidates,
    retrieve_card_candidates,
)
from ovos_monitor.pipeline.m7_weaviate_retrieval import (
    retrieve_answer_candidates_from_weaviate,
    retrieve_card_candidates_from_weaviate,
)
from ovos_monitor.pipeline.m7_v2_preflight import (
    PROFILE_GENERATED_MISSING_CHUNKS,
    PROFILE_READY,
    ensure_m7_v2_source_profile,
    filter_pending_announcement_ids_for_m7_v2_build,
    select_announcement_ids_for_m7_v2_build,
)
from ovos_monitor.pipeline.m7_validation import (
    OBJECT_TYPE_PROJECT_LEVEL_PRIORITY,
    ValidatedExtractionValue,
    answer_quote_is_noise,
    answer_quote_is_relevant,
    cleanup_project_title_candidate,
    extract_org_name,
    extract_preferred_project_customer,
    extract_project_title,
    find_supporting_quote_for_field,
    make_answer_value_from_quote,
    normalize_extracted_value,
    normalize_object_type,
    normalize_port_value,
    normalize_work_type,
    validate_domain_value,
    validate_extraction_result,
    write_validation_errors,
)
from ovos_monitor.pipeline.port_normalizer import (
    canonical_key,
    extract_canonical_ports,
    load_port_list,
    normalize_for_match as normalize_port_text_for_match,
)


LOGGER = logging.getLogger(__name__)

M7_V2_LOCAL_LARGE_RUN_THRESHOLD = 10


class M7V2LargeRunProtectionError(ValueError):
    pass


@dataclass
class M7V2PipelineStats:
    announcements_selected: int = 0
    announcements_processed: int = 0
    announcements_skipped_ready: int = 0
    card_fields_requested: int = 0
    answer_topics_requested: int = 0
    llm_ok: int = 0
    llm_disabled: int = 0
    llm_cache_miss: int = 0
    llm_invalid_or_error: int = 0
    llm_warmup_failed: int = 0
    valid_values: int = 0
    invalid_values: int = 0
    project_cards_written: int = 0
    answer_packs_written: int = 0
    source_profile_ready: int = 0
    source_profile_generated: int = 0
    source_profile_needs_indexing: int = 0
    source_profile_gap_unresolved: int = 0
    source_material_missing: int = 0
    errors: list[str] = field(default_factory=list)


def run_m7_v2_pipeline(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    *,
    announcement_ids: list[int] | None = None,
    profile_name: str = "local_extended",
    cache_only: bool = False,
    max_cases: int | None = None,
    force_rebuild: bool = False,
    confirm_large_run: bool = False,
    large_run_threshold: int = M7_V2_LOCAL_LARGE_RUN_THRESHOLD,
    model_caller: ModelCaller | None = None,
) -> M7V2PipelineStats:
    stats = M7V2PipelineStats()
    if announcement_ids:
        ids = [int(case_id) for case_id in announcement_ids]
        if not force_rebuild:
            requested_count = len(ids)
            ids = filter_pending_announcement_ids_for_m7_v2_build(conn, ids)
            stats.announcements_skipped_ready = requested_count - len(ids)
    else:
        ids = select_announcement_ids_for_m7_v2_build(
            conn,
            chunking_profile=cfg.m7_source_chunks.chunking_profile,
            pending_only=not force_rebuild,
        )
    if max_cases is not None:
        ids = ids[: max(0, int(max_cases))]
    stats.announcements_selected = len(ids)
    enforce_large_run_protection(
        ids,
        cfg=cfg,
        profile_name=profile_name,
        cache_only=cache_only,
        confirm_large_run=confirm_large_run,
        large_run_threshold=large_run_threshold,
    )
    profile = get_retrieval_profile(profile_name)
    preflight = ensure_m7_v2_source_profile(conn, cfg, ids)
    for summary in preflight.summaries.values():
        if summary.status == PROFILE_READY:
            stats.source_profile_ready += 1
        elif summary.status == PROFILE_GENERATED_MISSING_CHUNKS:
            stats.source_profile_ready += 1
            stats.source_profile_generated += 1
        elif summary.status == "needs_indexing":
            stats.source_profile_needs_indexing += 1
        elif summary.status == "source_material_missing":
            stats.source_material_missing += 1
        else:
            stats.source_profile_gap_unresolved += 1

    ready_ids = [
        case_id
        for case_id in ids
        if preflight.summaries.get(int(case_id)) is not None
        and preflight.summaries[int(case_id)].status in {PROFILE_READY, PROFILE_GENERATED_MISSING_CHUNKS}
    ]
    if ready_ids and not cache_only and model_caller is None:
        warmup = warmup_llm_extraction(cfg)
        if not warmup.ok:
            stats.llm_warmup_failed += 1
            LOGGER.warning("M7 v2 LLM warmup failed: status=%s error=%s", warmup.status, warmup.error_message)
        elif warmup.status == "ok":
            LOGGER.info("M7 v2 LLM warmup complete")

    for announcement_id in ids:
        try:
            LOGGER.info("M7 v2 case start: announcement_id=%s", announcement_id)
            identity = load_material_identity(conn, announcement_id)
            if identity and identity["status"] == MISMATCH_STATUS:
                replace_failed_material_mismatch(
                    conn,
                    announcement_id=announcement_id,
                    expected_title=identity["expected_title"],
                    detected_title=identity["detected_title"],
                    score=identity["score"],
                    reason=identity["reason"],
                )
                replace_failed_card_field_trace(
                    conn,
                    announcement_id=announcement_id,
                    failure_status="failed_material_mismatch",
                    review_reasons=[
                        "material_identity:mismatch",
                        f"expected_title:{identity['expected_title'] or ''}",
                        f"detected_title:{identity['detected_title'] or ''}",
                        f"score:{identity['score'] if identity['score'] is not None else ''}",
                        f"reason:{identity['reason'] or ''}",
                    ],
                )
                stats.project_cards_written += 1
                stats.answer_packs_written += 1
                stats.announcements_processed += 1
                LOGGER.info(
                    "M7 v2 case complete: announcement_id=%s status=failed_material_mismatch",
                    announcement_id,
                )
                continue
            profile_summary = preflight.summaries.get(int(announcement_id))
            if profile_summary is not None and profile_summary.status not in {PROFILE_READY, PROFILE_GENERATED_MISSING_CHUNKS}:
                replace_failed_source_profile_issue(
                    conn,
                    announcement_id=announcement_id,
                    status=profile_summary.status,
                    chunking_profile=profile_summary.chunking_profile,
                    source_chunks_total=profile_summary.source_chunks_total,
                    active_profile_chunks=profile_summary.active_profile_chunks,
                    indexed_active_profile_chunks=profile_summary.indexed_active_profile_chunks,
                    legacy_chunks=profile_summary.legacy_chunks,
                    document_texts_available=profile_summary.document_texts_available,
                )
                replace_failed_card_field_trace(
                    conn,
                    announcement_id=announcement_id,
                    failure_status="failed_source_profile_gap",
                    review_reasons=[
                        f"source_profile:{profile_summary.status}",
                        f"chunking_profile:{profile_summary.chunking_profile}",
                    ],
                )
                stats.project_cards_written += 1
                stats.answer_packs_written += 1
                stats.announcements_processed += 1
                LOGGER.info(
                    "M7 v2 case complete: announcement_id=%s status=%s",
                    announcement_id,
                    profile_summary.status,
                )
                continue
            clear_m7_v2_validation_errors(conn, announcement_id)
            card_candidates, answer_candidates = retrieve_candidates_for_backend(
                conn,
                cfg,
                announcement_id,
                profile_name=profile.name,
            )
            card_candidates = augment_card_candidates_with_cargo_capacity_supplements(
                conn,
                announcement_id,
                card_candidates,
                profile_name=profile.name,
                chunking_profile=cfg.m7_source_chunks.chunking_profile,
            )
            card_windows = build_card_windows(conn, card_candidates, profile_name=profile.name)
            answer_windows = build_answer_windows(conn, answer_candidates, profile_name=profile.name)

            values_by_field: dict[str, list[ValidatedExtractionValue]] = {}
            card_trace_inputs: dict[str, CardFieldTraceInput] = {}
            card_value_methods: dict[str, str] = {}
            for field in CARD_FIELDS:
                base_candidates = card_candidates.get(field, [])[: profile.max_card_chunks_to_llm]
                candidates = window_candidates_for_topic(base_candidates, card_windows.get(field, [])) or base_candidates
                card_trace = make_card_field_trace_input(field, candidates)
                card_trace_inputs[field] = card_trace
                source_chunk_fallback = pre_llm_card_fallback_from_code_sources(
                    conn,
                    field,
                    announcement_id,
                    chunking_profile=cfg.m7_source_chunks.chunking_profile,
                )
                if source_chunk_fallback is not None:
                    card_trace.extraction_path = "pre_llm_code_fallback"
                    card_trace.llm_status = "skipped_pre_llm_code_fallback"
                    card_trace.llm_value_count = 0
                    values_by_field[field] = [source_chunk_fallback]
                    remember_value_methods(card_value_methods, [source_chunk_fallback], "pre_llm_code_fallback")
                    stats.valid_values += 1
                    stats.card_fields_requested += 1
                    continue
                local_fallback = pre_llm_card_fallback(field, candidates, profile.name)
                if local_fallback is not None:
                    card_trace.extraction_path = "pre_llm_local_fallback"
                    card_trace.llm_status = "skipped_pre_llm_local_fallback"
                    card_trace.llm_value_count = 0
                    values_by_field[field] = [local_fallback]
                    remember_value_methods(card_value_methods, [local_fallback], "pre_llm_local_fallback")
                    stats.valid_values += 1
                    stats.card_fields_requested += 1
                    continue
                result = extract_with_llm(
                    conn,
                    cfg,
                    announcement_id=announcement_id,
                    cache_scope="card_field",
                    field_or_topic=field,
                    candidates=candidates,
                    cache_only=cache_only,
                    model_caller=model_caller,
                )
                stats.card_fields_requested += 1
                account_llm_status(stats, result.response_status)
                write_llm_status_diagnostic(conn, announcement_id, result)
                card_trace.extraction_path = "llm"
                card_trace.llm_status = result.response_status
                card_trace.llm_request_hash = result.request_hash
                card_trace.llm_from_cache = result.from_cache
                card_trace.llm_value_count = llm_result_value_count(result)
                card_trace.empty_diagnostic = result.empty_diagnostic
                card_trace.error_message = result.error_message
                values = validate_extraction_result(result, candidates)
                write_validation_errors(conn, announcement_id=announcement_id, values=values)
                values_by_field[field] = values
                remember_value_methods(card_value_methods, values, "llm_validated")
                stats.valid_values += sum(1 for item in values if item.validation_status == "valid")
                stats.invalid_values += sum(1 for item in values if item.validation_status != "valid")

            apply_card_fallbacks(values_by_field, card_candidates)
            remember_new_value_methods(card_value_methods, values_by_field, "post_llm_card_fallback")
            apply_structured_cargo_capacity_fallbacks(
                conn,
                announcement_id,
                values_by_field,
                chunking_profile=cfg.m7_source_chunks.chunking_profile,
            )
            remember_new_value_methods(card_value_methods, values_by_field, "structured_cargo_capacity_fallback")
            append_cargo_type_source_chunk_hints(
                conn,
                announcement_id,
                values_by_field,
                chunking_profile=cfg.m7_source_chunks.chunking_profile,
            )
            remember_new_value_methods(card_value_methods, values_by_field, "source_chunk_cargo_type_fallback")
            append_single_cargo_capacity_from_total(values_by_field)
            remember_new_value_methods(card_value_methods, values_by_field, "single_cargo_total_capacity_fallback")
            append_port_metadata_fallbacks(conn, announcement_id, values_by_field)
            remember_new_value_methods(card_value_methods, values_by_field, "port_metadata_fallback")
            apply_card_scope_policy(values_by_field)

            values_by_topic: dict[str, list[ValidatedExtractionValue]] = {}
            for topic in ANSWER_TOPICS:
                base_candidates = answer_candidates.get(topic, [])[: profile.max_answer_windows_to_llm]
                candidates = window_candidates_for_topic(base_candidates, answer_windows.get(topic, [])) or base_candidates
                result = extract_with_llm(
                    conn,
                    cfg,
                    announcement_id=announcement_id,
                    cache_scope="answer_topic",
                    field_or_topic=topic,
                    candidates=candidates,
                    cache_only=cache_only,
                    model_caller=model_caller,
                )
                stats.answer_topics_requested += 1
                account_llm_status(stats, result.response_status)
                write_llm_status_diagnostic(conn, announcement_id, result)
                values = validate_extraction_result(result, candidates)
                write_validation_errors(conn, announcement_id=announcement_id, values=values)
                values_by_topic[topic] = values
                stats.valid_values += sum(1 for item in values if item.validation_status == "valid")
                stats.invalid_values += sum(1 for item in values if item.validation_status != "valid")

            apply_answer_fallbacks(values_by_topic, answer_candidates)

            replace_card_evidence_and_project_card(
                conn,
                announcement_id=announcement_id,
                values_by_field=values_by_field,
                model_name=cfg.m7_llm_extraction.model,
            )
            replace_card_field_trace(
                conn,
                announcement_id=announcement_id,
                trace_inputs=card_trace_inputs,
                values_by_field=values_by_field,
                value_methods=card_value_methods,
            )
            stats.project_cards_written += 1
            replace_answer_evidence_pack(
                conn,
                announcement_id=announcement_id,
                values_by_topic=values_by_topic,
                model_name=cfg.m7_llm_extraction.model,
            )
            stats.answer_packs_written += 1
            stats.announcements_processed += 1
            LOGGER.info(
                "M7 v2 case complete: announcement_id=%s status=processed",
                announcement_id,
            )
        except Exception as exc:
            stats.errors.append(f"{announcement_id}: {exc}")
            conn.rollback()
            LOGGER.exception("M7 v2 case failed: announcement_id=%s", announcement_id)
            continue
    conn.commit()
    return stats


def window_candidates_for_topic(
    candidates: list[RetrievalCandidate],
    windows: list[RetrievalWindow],
) -> list[RetrievalCandidate]:
    by_source_id = {candidate.source_id: candidate for candidate in candidates}
    output: list[RetrievalCandidate] = []
    for window in windows:
        anchor = by_source_id.get(window.anchor_source_id)
        if anchor is None:
            continue
        output.append(
            replace(
                anchor,
                text=window.window_text,
                score=window.score,
                context_source_ids=window.context_source_ids,
            )
        )
    return output


def enforce_large_run_protection(
    announcement_ids: list[int],
    *,
    cfg: AppConfig,
    profile_name: str,
    cache_only: bool,
    confirm_large_run: bool,
    large_run_threshold: int,
) -> None:
    if confirm_large_run or cache_only:
        return
    if not cfg.m7_llm_extraction.enabled:
        return
    if profile_name not in {"local_economy", "local_extended"}:
        return
    threshold = max(0, int(large_run_threshold))
    selected = len(announcement_ids)
    if selected <= threshold:
        return
    raise M7V2LargeRunProtectionError(
        "M7 v2 local LLM run is too broad: "
        f"selected={selected}, threshold={threshold}. "
        "Use --m7-v2-max-cases to run a smaller batch or add "
        "--m7-v2-confirm-large-run for an intentional large run."
    )


def load_material_identity(conn: sqlite3.Connection, announcement_id: int) -> dict | None:
    row = conn.execute(
        """
        SELECT
            material_identity_status AS status,
            material_identity_score AS score,
            material_identity_expected_title AS expected_title,
            material_identity_detected_title AS detected_title,
            material_identity_reason AS reason
        FROM monitoring_details
        WHERE announcement_id = ?
        """,
        (int(announcement_id),),
    ).fetchone()
    if row is None or not row["status"]:
        return None
    return {
        "status": row["status"],
        "score": row["score"],
        "expected_title": row["expected_title"],
        "detected_title": row["detected_title"],
        "reason": row["reason"],
    }


def pre_llm_card_fallback(field: str, candidates, profile_name: str) -> ValidatedExtractionValue | None:
    if field == "project_name":
        return fallback_project_name(candidates)
    return None


def pre_llm_card_fallback_from_code_sources(
    conn: sqlite3.Connection,
    field: str,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> ValidatedExtractionValue | None:
    if field == "project_name":
        site_fallback = fallback_project_name_from_site_metadata(
            conn,
            announcement_id,
            chunking_profile=chunking_profile,
        )
        if site_fallback is not None:
            return site_fallback
        return fallback_project_name_from_source_chunks(conn, announcement_id, chunking_profile=chunking_profile)
    if field == "customer":
        site_fallback = fallback_customer_from_site_metadata(conn, announcement_id, chunking_profile=chunking_profile)
        if site_fallback is not None:
            return site_fallback
        return fallback_customer_from_source_chunks(conn, announcement_id, chunking_profile=chunking_profile)
    if field == "port":
        return fallback_port_from_source_chunks(conn, announcement_id, chunking_profile=chunking_profile)
    if field == "object_location":
        return fallback_object_location_from_site_metadata(
            conn,
            announcement_id,
            chunking_profile=chunking_profile,
        )
    if field == "work_type":
        site_fallback = fallback_work_type_from_site_metadata(
            conn,
            announcement_id,
            chunking_profile=chunking_profile,
        )
        if site_fallback is not None:
            return site_fallback
        return fallback_work_type_from_source_chunks(conn, announcement_id, chunking_profile=chunking_profile)
    return None


def pre_llm_card_fallback_from_source_chunks(
    conn: sqlite3.Connection,
    field: str,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> ValidatedExtractionValue | None:
    return pre_llm_card_fallback_from_code_sources(
        conn,
        field,
        announcement_id,
        chunking_profile=chunking_profile,
    )


def fallback_project_name_from_site_metadata(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> ValidatedExtractionValue | None:
    title = load_site_project_title(conn, announcement_id)
    if not title:
        return None
    source_match = find_source_chunk_for_site_title(conn, announcement_id, title, chunking_profile=chunking_profile)
    validation_errors: list[str] = []
    if source_match is not None:
        source_id, quote, confidence = source_match
    else:
        source_id = first_source_chunk_id_for_card_anchor(
            conn,
            announcement_id,
            chunking_profile=chunking_profile,
        )
        if not source_id and chunking_profile:
            source_id = first_source_chunk_id_for_card_anchor(
                conn,
                announcement_id,
                chunking_profile=None,
            )
        if not source_id:
            return None
        quote = title
        confidence = "medium"
        validation_errors = ["site_title_not_confirmed_in_source"]
        if chunking_profile:
            validation_errors.append("site_title_not_confirmed_in_active_profile")
    return ValidatedExtractionValue(
        field_or_topic="project_name",
        source_id=source_id,
        quote=quote,
        raw_value=title,
        normalized_value=title,
        confidence=confidence,
        validation_status="valid",
        validation_errors=validation_errors,
    )


def fallback_customer_from_site_metadata(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> ValidatedExtractionValue | None:
    best: tuple[float, ValidatedExtractionValue] | None = None
    for customer in load_site_customer_texts(conn, announcement_id):
        cleaned_customer = cleanup_site_customer_text(customer)
        normalized = normalize_extracted_value("customer", cleaned_customer, customer)
        if not normalized:
            continue
        source_match = find_source_chunk_for_customer_text(
            conn,
            announcement_id,
            str(normalized),
            chunking_profile=chunking_profile,
        )
        if source_match is None:
            source_match = find_source_chunk_for_site_title(
                conn,
                announcement_id,
                str(normalized),
                chunking_profile=chunking_profile,
            )
        if source_match is None:
            continue
        source_id, quote, confidence = source_match
        preferred = extract_preferred_project_customer(quote)
        candidate_value = preferred[0] if preferred is not None else normalized
        candidate_quote = preferred[1] if preferred is not None else quote
        fallback = make_validated_card_fallback("customer", source_id, candidate_value, candidate_quote, f"Заказчик: {candidate_value}. {candidate_quote}")
        if fallback is not None:
            fallback = replace(fallback, confidence="high" if preferred is not None else confidence)
            score = customer_site_fallback_score(customer, str(candidate_value), candidate_quote, preferred is not None, confidence)
            if best is None or score > best[0]:
                best = (score, fallback)
    return best[1] if best is not None else None


def customer_site_fallback_score(
    site_text: str,
    value: str,
    quote: str,
    has_source_role: bool,
    confidence: str,
) -> float:
    key = normalize_project_title_for_compare(" ".join(str(part or "") for part in (site_text, value, quote)))
    score = 0.0
    if has_source_role:
        score += 100.0
    if confidence == "high":
        score += 15.0
    if "сведения о заказчике" in key or "заказчик строительства" in key or "заказчик объекта" in key:
        score += 35.0
    elif "заказчик" in key:
        score += 20.0
    if any(marker in key for marker in ("проектировщик", "разработчик", "исполнитель")) and "заказчик" not in key:
        score -= 40.0
    return score


def cleanup_site_customer_text(text: str | None) -> str | None:
    source = " ".join(str(text or "").split()).strip(" .;:-")
    if not source:
        return None
    preferred = extract_preferred_project_customer(source)
    if preferred is not None:
        return preferred[0]
    source = re.sub(r"\bА\s+кционерное\b", "Акционерное", source, flags=re.IGNORECASE)
    full_ao = re.search(r"(?:Акционерное\s+общество|Акционерное\s+Общество)\s*[«\"]([^»\"]+)[»\"]", source, flags=re.IGNORECASE)
    if full_ao:
        return f"АО «{full_ao.group(1).strip()}»"
    full_ooo = re.search(r"(?:Общество\s+с\s+ограниченной\s+ответственностью)\s*[«\"]([^»\"]+)[»\"]", source, flags=re.IGNORECASE)
    if full_ooo:
        return f"ООО «{full_ooo.group(1).strip()}»"
    org = extract_org_name(source)
    if org:
        normalized_org = normalize_extracted_value("customer", org, source)
        if normalized_org:
            return str(normalized_org)
    return source


def fallback_current_activity_work_type_from_site_metadata(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> ValidatedExtractionValue | None:
    fallback = fallback_work_type_from_site_metadata(conn, announcement_id, chunking_profile=chunking_profile)
    if fallback is not None and fallback.normalized_value == "current_activity":
        return fallback
    return None


def fallback_work_type_from_site_metadata(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> ValidatedExtractionValue | None:
    for title in load_site_metadata_texts(conn, announcement_id):
        normalized = normalize_work_type(None, title)
        if normalized not in {"current_activity", "capacity_expansion"}:
            continue
        source_match = find_source_chunk_for_site_title(
            conn,
            announcement_id,
            title or "",
            chunking_profile=chunking_profile,
        )
        if source_match is None:
            continue
        source_id, quote, confidence = source_match
        return ValidatedExtractionValue(
            field_or_topic="work_type",
            source_id=source_id,
            quote=quote,
            raw_value=normalized,
            normalized_value=normalized,
            confidence=confidence,
            validation_status="valid",
            validation_errors=[],
        )
    return None


def fallback_object_location_from_site_metadata(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> ValidatedExtractionValue | None:
    for text in load_site_metadata_texts(conn, announcement_id):
        location = extract_object_location_from_metadata_text(text)
        if not location:
            continue
        source_match = find_source_chunk_for_site_title(conn, announcement_id, text, chunking_profile=chunking_profile)
        if source_match is None:
            continue
        source_id, quote, confidence = source_match
        fallback = make_validated_card_fallback("object_location", source_id, location, quote, quote)
        if fallback is not None:
            return replace(fallback, confidence=confidence)
    return None


def extract_object_location_from_metadata_text(text: str | None) -> str | None:
    source = " ".join(str(text or "").split()).strip(" .;:-")
    if not source:
        return None
    address_match = re.search(
        r"(?:адрес\s+объекта|место\s+реализации|место\s+размещения)\s*[:\-–]\s*(.{20,320})",
        source,
        flags=re.IGNORECASE,
    )
    if address_match:
        return cleanup_metadata_location(address_match.group(1))
    location_patterns = (
        r"((?:в\s+границах|на\s+территории|в\s+акватории)\s+морского\s+порта.{20,260})",
        r"((?:в\s+г\.|в\s+городе)\s+[А-ЯЁA-Z][^.;]{10,220}(?:земельн|кадастров|порт|акватор)[^.;]{0,160})",
        r"((?:на\s+земельном\s+участке|на\s+земельных\s+участках)\s+[^.;]{20,260})",
    )
    for pattern in location_patterns:
        match = re.search(pattern, source, flags=re.IGNORECASE)
        if match:
            return cleanup_metadata_location(match.group(1))
    return None


def cleanup_metadata_location(value: str | None) -> str | None:
    text = " ".join(str(value or "").split()).strip(" .;:-")
    if not text:
        return None
    stop_match = re.search(
        r"\s+(?:раздел|том|материалы\s+овос|проектная\s+документация|заказчик)\b",
        text,
        flags=re.IGNORECASE,
    )
    if stop_match:
        text = text[: stop_match.start()]
    return text[:320].strip(" .;:-") or None


def fallback_capacity_expansion_work_type_from_project_name(
    project_name_values: list[ValidatedExtractionValue] | None,
) -> ValidatedExtractionValue | None:
    for value in project_name_values or []:
        if value.validation_status != "valid":
            continue
        text = " ".join(str(item or "") for item in (value.normalized_value, value.raw_value, value.quote))
        if normalize_work_type(None, text) != "capacity_expansion":
            continue
        return ValidatedExtractionValue(
            field_or_topic="work_type",
            source_id=value.source_id,
            quote=value.quote,
            raw_value="capacity_expansion",
            normalized_value="capacity_expansion",
            confidence=value.confidence,
            validation_status="valid",
            validation_errors=[],
        )
    return None


def load_site_project_title(conn: sqlite3.Connection, announcement_id: int) -> str | None:
    candidates = load_site_project_title_candidates(conn, announcement_id)
    if not candidates:
        return None
    candidates.sort(reverse=True)
    return candidates[0][2]


def load_site_project_title_candidates(conn: sqlite3.Connection, announcement_id: int) -> list[tuple[int, int, str]]:
    row = conn.execute(
        """
        SELECT
            a.title AS announcement_title,
            md.materials_match_title AS materials_match_title,
            md.activity_name AS activity_name,
            md.material_identity_expected_title AS expected_title
        FROM announcements a
        LEFT JOIN monitoring_details md ON md.announcement_id = a.id
        WHERE a.id = ?
        """,
        (int(announcement_id),),
    ).fetchone()
    if row is None:
        return []
    raw_titles = {
        field: cleanup_project_title_candidate(str(row[field] or ""))
        for field in ("materials_match_title", "activity_name", "announcement_title", "expected_title")
    }
    has_generic_document_title = any(is_generic_project_document_title(title) for title in raw_titles.values())
    candidates: list[tuple[int, int, str]] = []
    for priority, field in enumerate(("materials_match_title", "activity_name", "announcement_title", "expected_title")):
        title = raw_titles[field]
        if is_site_project_title_candidate(title):
            normalized = normalize_project_title_for_compare(title)
            source_priority = project_title_candidate_priority(
                field,
                title,
                base_priority=1000 - priority * 10,
                has_generic_document_title=has_generic_document_title,
            )
            length_bonus = min(len(normalized), 240)
            candidates.append((source_priority, length_bonus, title))
    return candidates


def project_title_candidate_priority(
    field: str,
    title: str,
    *,
    base_priority: int,
    has_generic_document_title: bool,
) -> int:
    if field == "activity_name" and has_generic_document_title and is_specific_activity_title(title):
        return 1040
    if is_generic_project_document_title(title):
        return base_priority - 25
    return base_priority


def is_generic_project_document_title(title: str | None) -> bool:
    normalized = normalize_project_title_for_compare(str(title or ""))
    return normalized.startswith(
        (
            "материалы обоснования хозяйственной деятельности",
            "обоснование хозяйственной деятельности",
        )
    )


def is_specific_activity_title(title: str | None) -> bool:
    normalized = normalize_project_title_for_compare(str(title or ""))
    if len(normalized) < 30:
        return False
    return normalized.startswith(
        (
            "деятельность по",
            "перевалка",
            "эксплуатация",
            "оказание услуг",
            "буксирное обеспечение",
        )
    )


def is_site_project_title_candidate(title: str | None) -> bool:
    if not title:
        return False
    normalized = normalize_project_title_for_compare(title)
    if len(normalized) < 18:
        return False
    noise = (
        "общественные обсуждения",
        "материалы общественных обсуждений",
        "овос",
        "документация",
        "извещение",
        "реестр",
    )
    return not any(item == normalized or normalized.startswith(item + " ") for item in noise)


def find_source_chunk_for_site_title(
    conn: sqlite3.Connection,
    announcement_id: int,
    title: str,
    *,
    chunking_profile: str | None = None,
) -> tuple[str, str, str] | None:
    profile_clause = ""
    params: list[object] = [int(announcement_id)]
    if chunking_profile:
        profile_clause = "AND IFNULL(chunking_profile, 'legacy_v1') = ?"
        params.append(chunking_profile)
    rows = conn.execute(
        f"""
        SELECT source_id, text, chunk_kind, document_role_rank, document_type, file_id, chunk_index
        FROM source_chunks
        WHERE announcement_id = ?
          AND IFNULL(document_role_rank, '') != 'exclude_from_primary_profile'
          {profile_clause}
        ORDER BY
          CASE WHEN chunk_kind = 'title_page' THEN 0 ELSE 1 END,
          CASE document_role_rank WHEN 'primary' THEN 0 WHEN 'secondary' THEN 1 ELSE 2 END,
          CASE document_type WHEN 'pz' THEN 0 WHEN 'pzu' THEN 1 WHEN 'tx' THEN 2 WHEN 'ovos' THEN 3 ELSE 4 END,
          file_id,
          chunk_index
        LIMIT 120
        """,
        params,
    ).fetchall()
    title_key = normalize_project_title_for_compare(title)
    best: tuple[float, str, str, str] | None = None
    for row in rows:
        text = str(row["text"] or "")
        text_key = normalize_project_title_for_compare(text[:1800])
        quote = find_site_title_quote(title, text)
        if quote:
            score = 1.0
        else:
            extracted = extract_project_title(text)
            if extracted is None:
                continue
            extracted_value, extracted_quote = extracted
            extracted_key = normalize_project_title_for_compare(extracted_value)
            score = SequenceMatcher(None, title_key, extracted_key).ratio()
            quote = extracted_quote
        if title_key and title_key in text_key:
            score = max(score, 0.98)
        if score < 0.72:
            continue
        confidence = "high" if score >= 0.9 else "medium"
        item = (score, str(row["source_id"]), quote, confidence)
        if best is None or item[0] > best[0]:
            best = item
    if best is None:
        return None
    return best[1], best[2], best[3]


def first_source_chunk_id_for_card_anchor(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> str | None:
    profile_clause = ""
    params: list[object] = [int(announcement_id)]
    if chunking_profile:
        profile_clause = "AND IFNULL(chunking_profile, 'legacy_v1') = ?"
        params.append(chunking_profile)
    row = conn.execute(
        f"""
        SELECT source_id
        FROM source_chunks
        WHERE announcement_id = ?
          AND IFNULL(document_role_rank, '') != 'exclude_from_primary_profile'
          {profile_clause}
        ORDER BY
          CASE WHEN chunk_kind = 'title_page' THEN 0 ELSE 1 END,
          CASE document_role_rank WHEN 'primary' THEN 0 WHEN 'secondary' THEN 1 ELSE 2 END,
          CASE document_type WHEN 'pz' THEN 0 WHEN 'pzu' THEN 1 WHEN 'tx' THEN 2 WHEN 'ovos' THEN 3 ELSE 4 END,
          file_id,
          chunk_index
        LIMIT 1
        """,
        params,
    ).fetchone()
    if row is None:
        return None
    return str(row["source_id"])


def find_source_chunk_for_customer_text(
    conn: sqlite3.Connection,
    announcement_id: int,
    customer: str,
    *,
    chunking_profile: str | None = None,
) -> tuple[str, str, str] | None:
    tokens = significant_customer_tokens(customer)
    if not tokens:
        return None
    best = find_customer_text_match_in_rows(
        fallback_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile, limit=1600),
        tokens,
    )
    if best is None and chunking_profile:
        best = find_customer_text_match_in_rows(
            fallback_source_chunk_rows(conn, announcement_id, chunking_profile=None, limit=1600),
            tokens,
        )
    if best is None:
        return None
    return best[1], best[2], best[3]


def find_customer_text_match_in_rows(rows, tokens: list[str]) -> tuple[float, str, str, str] | None:
    best: tuple[float, str, str, str] | None = None
    for row in rows:
        text = str(row["text"] or "")
        text_key = normalize_project_title_for_compare(text)
        if not all(token in text_key for token in tokens[: min(2, len(tokens))]):
            continue
        score = customer_source_match_score(row, text_key, tokens)
        if score < 20:
            continue
        quote = quote_around_customer_tokens(text, tokens)
        confidence = "high" if score >= 60 else "medium"
        item = (score, str(row["source_id"]), quote, confidence)
        if best is None or item[0] > best[0]:
            best = item
    return best


def fallback_source_chunk_rows(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
    limit: int = 800,
):
    rows = select_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile, limit=limit)
    if rows or not chunking_profile:
        return rows
    return select_source_chunk_rows(conn, announcement_id, chunking_profile=None, limit=limit)


def select_source_chunk_rows(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
    limit: int = 800,
):
    profile_clause = ""
    params: list[object] = [int(announcement_id)]
    if chunking_profile:
        profile_clause = "AND IFNULL(chunking_profile, 'legacy_v1') = ?"
        params.append(chunking_profile)
    params.append(int(limit))
    return conn.execute(
        f"""
        SELECT source_id, text, chunk_kind, section_path, document_role_rank, document_type, file_id, file_name, chunk_index
        FROM source_chunks
        WHERE announcement_id = ?
          AND IFNULL(document_role_rank, '') != 'exclude_from_primary_profile'
          {profile_clause}
        ORDER BY
          CASE WHEN chunk_kind = 'title_page' THEN 0 ELSE 1 END,
          CASE document_role_rank WHEN 'primary' THEN 0 WHEN 'secondary' THEN 1 ELSE 2 END,
          CASE document_type WHEN 'pz' THEN 0 WHEN 'pzu' THEN 1 WHEN 'tx' THEN 2 WHEN 'ovos' THEN 3 ELSE 4 END,
          file_id,
          chunk_index
        LIMIT ?
        """,
        params,
    ).fetchall()


def significant_customer_tokens(customer: str) -> list[str]:
    key = normalize_project_title_for_compare(customer)
    stop = {
        "ооо",
        "ао",
        "зао",
        "пао",
        "фгуп",
        "гбу",
        "гку",
        "фгбу",
        "фку",
        "муп",
        "ип",
        "общество",
        "акционерное",
        "ограниченной",
        "ответственностью",
        "компания",
    }
    output: list[str] = []
    for token in key.split():
        if len(token) < 4 or token in stop:
            continue
        output.append(token)
    return output[:4]


def customer_source_match_score(row, text_key: str, tokens: list[str]) -> float:
    score = 0.0
    score += sum(12 for token in tokens if token in text_key)
    if str(row["chunk_kind"] or "") == "title_page":
        score += 8
    section_key = normalize_project_title_for_compare(str(row["section_path"] or ""))
    if "заказчик" in section_key:
        score += 35
    if "сведения о заказчике" in text_key or "заказчик" in text_key:
        score += 30
    if "полное наименование" in text_key or "сокращенное наименование" in text_key:
        score += 20
    if "обосновывающей хозяйственную деятельность" in text_key:
        score += 8
    non_customer_markers = (
        "сведения об исполнителе",
        "генеральный проектировщик",
        "проектировщик",
        "разработчик материалов",
    )
    if any(marker in text_key for marker in non_customer_markers) and "заказчик" not in text_key:
        score -= 30
    return score


def quote_around_customer_tokens(text: str, tokens: list[str], *, max_chars: int = 460) -> str:
    source = str(text or "")
    source_key = source.lower().replace("ё", "е")
    positions = [source_key.find(token) for token in tokens if source_key.find(token) >= 0]
    start = max(0, min(positions) - 180) if positions else 0
    return extract_compact_quote(source, start, max_chars=max_chars) or " ".join(source[:max_chars].split())


def find_site_title_quote(title: str, text: str) -> str | None:
    source = str(text or "")
    title_words = [word for word in re.findall(r"[а-яa-z0-9]{4,}", normalize_project_title_for_compare(title)) if word]
    if len(title_words) < 2:
        return None
    source_key = normalize_project_title_for_compare(source)
    if not all(word in source_key for word in title_words[: min(6, len(title_words))]):
        return None
    first_word = title_words[0]
    source_lower = source.lower().replace("ё", "е")
    pos = source_lower.find(first_word)
    if pos < 0:
        return source[: min(len(source), 600)].strip()
    start = max(0, pos - 180)
    end = min(len(source), pos + max(320, len(title) + 120))
    return " ".join(source[start:end].split())


def normalize_project_title_for_compare(value: str | None) -> str:
    text = str(value or "").lower().replace("ё", "е")
    text = re.sub(r"[\u2010-\u2015\u2212]", "-", text)
    text = re.sub(r"\s*-\s*", "-", text)
    text = re.sub(r"[^0-9a-zа-я-]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def fallback_project_name_from_source_chunks(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> ValidatedExtractionValue | None:
    profile_clause = ""
    params: list[object] = [int(announcement_id)]
    if chunking_profile:
        profile_clause = "AND IFNULL(chunking_profile, 'legacy_v1') = ?"
        params.append(chunking_profile)
    rows = conn.execute(
        f"""
        SELECT source_id, text
        FROM source_chunks
        WHERE announcement_id = ?
          AND IFNULL(document_role_rank, '') != 'exclude_from_primary_profile'
          {profile_clause}
          AND (
            chunk_kind = 'title_page'
            OR lower(IFNULL(section_path, '')) LIKE '%наименование%'
            OR lower(text) LIKE '%наименование объекта%'
            OR lower(text) LIKE '%наименование планируемой%'
          )
        ORDER BY
          CASE WHEN chunk_kind = 'title_page' THEN 0 ELSE 1 END,
          CASE document_role_rank WHEN 'primary' THEN 0 WHEN 'secondary' THEN 1 ELSE 2 END,
          CASE document_type WHEN 'pz' THEN 0 WHEN 'pzu' THEN 1 WHEN 'tx' THEN 2 WHEN 'ovos' THEN 3 ELSE 4 END,
          file_id,
          chunk_index
        LIMIT 80
        """,
        params,
    ).fetchall()
    for row in rows:
        extracted = extract_project_title(str(row["text"] or ""))
        if extracted is None:
            continue
        value, quote = extracted
        return ValidatedExtractionValue(
            field_or_topic="project_name",
            source_id=str(row["source_id"]),
            quote=quote,
            raw_value=value,
            normalized_value=value,
            confidence="medium",
            validation_status="valid",
            validation_errors=[],
        )
    return None


def fallback_customer_from_source_chunks(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> ValidatedExtractionValue | None:
    profile_clause = ""
    params: list[object] = [int(announcement_id)]
    if chunking_profile:
        profile_clause = "AND IFNULL(chunking_profile, 'legacy_v1') = ?"
        params.append(chunking_profile)
    rows = conn.execute(
        f"""
        SELECT source_id, text, chunk_kind, section_path
        FROM source_chunks
        WHERE announcement_id = ?
          AND IFNULL(document_role_rank, '') != 'exclude_from_primary_profile'
          {profile_clause}
          AND (
            chunk_kind = 'title_page'
            OR lower(IFNULL(section_path, '')) LIKE '%заказчик%'
            OR IFNULL(text, '') LIKE '%заказчик%'
            OR IFNULL(text, '') LIKE '%Заказчик%'
            OR IFNULL(text, '') LIKE '%застройщик%'
            OR IFNULL(text, '') LIKE '%Застройщик%'
            OR IFNULL(text, '') LIKE '%инициатор%'
            OR IFNULL(text, '') LIKE '%Инициатор%'
          )
        ORDER BY
          CASE WHEN chunk_kind = 'title_page' THEN 0 ELSE 1 END,
          CASE
            WHEN IFNULL(text, '') LIKE '%Заказчик%Наименование предприятия%' THEN 0
            WHEN IFNULL(text, '') LIKE '%заказчик%наименование предприятия%' THEN 0
            WHEN IFNULL(text, '') LIKE '%Заказчик%Наименование организации%' THEN 0
            WHEN IFNULL(text, '') LIKE '%заказчик%наименование организации%' THEN 0
            WHEN IFNULL(text, '') LIKE '%Заказчик%Наименование юридического лица%' THEN 0
            WHEN IFNULL(text, '') LIKE '%заказчик%наименование юридического лица%' THEN 0
            WHEN lower(IFNULL(section_path, '')) LIKE '%заказчик%' THEN 1
            WHEN IFNULL(text, '') LIKE '%Сведения о заказчик%' OR IFNULL(text, '') LIKE '%сведения о заказчик%' THEN 2
            WHEN IFNULL(text, '') LIKE '%Заказчик:%' OR IFNULL(text, '') LIKE '%заказчик:%' THEN 3
            WHEN IFNULL(text, '') LIKE '%Заказчик -%' OR IFNULL(text, '') LIKE '%заказчик -%' THEN 3
            ELSE 4
          END,
          CASE document_role_rank WHEN 'primary' THEN 0 WHEN 'secondary' THEN 1 ELSE 2 END,
          CASE document_type WHEN 'pz' THEN 0 WHEN 'pzu' THEN 1 WHEN 'tx' THEN 2 WHEN 'ovos' THEN 3 ELSE 4 END,
          file_id,
          chunk_index
        LIMIT 500
        """,
        params,
    ).fetchall()
    title_rows = [row for row in rows if str(row["chunk_kind"] or "") == "title_page"]
    non_title_rows = [row for row in rows if str(row["chunk_kind"] or "") != "title_page"]
    for row in title_rows:
        text = str(row["text"] or "")
        extracted = extract_title_colon_customer(text)
        if extracted is None:
            continue
        value, quote = extracted
        fallback = make_validated_card_fallback("customer", str(row["source_id"]), value, quote, text)
        if fallback is not None:
            return replace(fallback, confidence="high")
    for row in non_title_rows + title_rows:
        text = str(row["text"] or "")
        extracted = extract_preferred_project_customer(text) or extract_customer_after_role_heading(text)
        if extracted is None:
            continue
        value, quote = extracted
        fallback = make_validated_card_fallback("customer", str(row["source_id"]), value, quote, text)
        if fallback is not None:
            return replace(fallback, confidence="high" if row in title_rows else fallback.confidence)
    return None


def fallback_port_from_source_chunks(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> ValidatedExtractionValue | None:
    best = find_port_fallback_in_rows(
        fallback_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile, limit=1600)
    )
    if best is None and chunking_profile:
        best = find_port_fallback_in_rows(
            fallback_source_chunk_rows(conn, announcement_id, chunking_profile=None, limit=1600)
        )
    return best[1] if best is not None else None


def find_port_fallback_in_rows(rows) -> tuple[float, ValidatedExtractionValue] | None:
    best: tuple[float, ValidatedExtractionValue] | None = None
    known_port_keys = {canonical_key(port) for port in load_port_list() if canonical_key(port)}
    for row in rows:
        text = str(row["text"] or "")
        for raw_port, quote in extract_ports_from_candidate_text(text):
            normalized = normalize_port_value(raw_port, quote)
            if not normalized:
                continue
            normalized_key = canonical_key(normalized)
            if normalized_key not in known_port_keys and not source_quote_explicitly_names_unknown_port(normalized, quote):
                continue
            quote_key = normalize_project_title_for_compare(quote)
            text_key = normalize_project_title_for_compare(text[:2200])
            score = port_source_match_score(row, quote_key, text_key)
            if score < 30:
                continue
            validation_errors = []
            if normalized_key not in known_port_keys:
                validation_errors = ["unknown_port_name"]
            value = ValidatedExtractionValue(
                field_or_topic="port",
                source_id=str(row["source_id"]),
                quote=quote,
                raw_value=raw_port,
                normalized_value=normalized,
                confidence=("low" if validation_errors else "high" if score >= 70 else "medium"),
                validation_status="valid",
                validation_errors=validation_errors,
            )
            if best is None or score > best[0]:
                best = (score, value)
    return best


def source_quote_explicitly_names_unknown_port(port_name: str, quote: str) -> bool:
    port_key = normalize_project_title_for_compare(port_name)
    quote_key = normalize_project_title_for_compare(quote)
    if not port_key or port_key in {"ооо", "ао", "зао", "пао", "фгуп", "муп"}:
        return False
    return any(
        marker in quote_key
        for marker in (
            f"морской порт {port_key}",
            f"морского порта {port_key}",
            f"в порту {port_key}",
        )
    )


def port_source_match_score(row, quote_key: str, text_key: str) -> float:
    score = 0.0
    if "морского порта" in quote_key or "морской порт" in quote_key:
        score += 35
    if "границах" in quote_key and ("акватор" in quote_key or "порт" in quote_key):
        score += 25
    if "объект капитального строительства" in quote_key or "объект расположен" in quote_key or "размещен" in quote_key:
        score += 25
    if str(row["chunk_kind"] or "") == "title_page":
        score += 12
    section_key = normalize_project_title_for_compare(str(row["section_path"] or ""))
    if "месторасположение" in section_key or "сведения о категории земель" in section_key:
        score += 12
    if "схема границ морского порта" in quote_key and "проектируемый" not in quote_key:
        score -= 20
    if "адрес исполнителя" in text_key or "сведения об исполнителе" in text_key:
        score -= 30
    return score


def fallback_work_type_from_source_chunks(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> ValidatedExtractionValue | None:
    best = find_work_type_fallback_in_rows(
        fallback_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile, limit=1600)
    )
    if best is None and chunking_profile:
        best = find_work_type_fallback_in_rows(
            fallback_source_chunk_rows(conn, announcement_id, chunking_profile=None, limit=1600)
        )
    return best[1] if best is not None else None


def find_work_type_fallback_in_rows(rows) -> tuple[float, ValidatedExtractionValue] | None:
    best: tuple[float, ValidatedExtractionValue] | None = None
    for row in rows:
        text = str(row["text"] or "")
        quote = find_supporting_quote_for_field("work_type", None, text) or extract_work_type_quote_from_text(text)
        if not quote:
            continue
        normalized = normalize_work_type(None, quote)
        if normalized == "unknown":
            continue
        text_key = normalize_project_title_for_compare(text[:1800])
        quote_key = normalize_project_title_for_compare(quote)
        score = work_type_source_match_score(row, normalized, quote_key, text_key)
        if score < 25:
            continue
        value = ValidatedExtractionValue(
            field_or_topic="work_type",
            source_id=str(row["source_id"]),
            quote=quote,
            raw_value=normalized,
            normalized_value=normalized,
            confidence="high" if score >= 65 else "medium",
            validation_status="valid",
            validation_errors=[],
        )
        if best is None or score > best[0]:
            best = (score, value)
    return best


def extract_work_type_quote_from_text(text: str | None) -> str | None:
    source = str(text or "")
    patterns = (
        "предусмотрено строительство",
        "строительство объекта",
        "строительство причала",
        "новое строительство",
        "реконструкция",
        "реконструкции",
        "модернизация",
        "техническое перевооружение",
        "деятельность по эксплуатации",
        "хозяйственная деятельность",
    )
    key = source.lower().replace("ё", "е")
    positions = [key.find(pattern) for pattern in patterns if key.find(pattern) >= 0]
    if not positions:
        return None
    return extract_compact_quote(source, max(0, min(positions) - 160), max_chars=420)


def work_type_source_match_score(row, normalized: str, quote_key: str, text_key: str) -> float:
    score = 0.0
    if normalized == "new_construction" and any(
        marker in quote_key
        for marker in ("предусмотрено строительство", "строительство объекта", "строительство причал")
    ):
        score += 55
    if normalized == "reconstruction" and "реконструкц" in quote_key:
        score += 45
    if normalized == "capacity_expansion" and any(marker in quote_key for marker in ("расширен", "увеличен", "мощност")):
        score += 45
    if normalized == "current_activity" and any(
        marker in quote_key for marker in ("деятельность по эксплуатации", "хозяйственная деятельность", "техническому обслуживанию")
    ):
        score += 45
    if "проектной документацией" in quote_key or "настоящей проектной документации" in quote_key:
        score += 15
    if str(row["chunk_kind"] or "") == "title_page":
        score += 8
    if "содержание" in text_key and "pageref" in text_key:
        score -= 25
    return score


def extract_title_colon_customer(text: str) -> tuple[str, str] | None:
    source = str(text or "")
    match = re.search(
        r"за\s*казчик\s*:\s*([^.\n;]+)",
        source,
        flags=re.IGNORECASE,
    )
    if not match:
        return None
    value = normalize_extracted_value("customer", extract_org_name(match.group(1)) or match.group(1), match.group(0))
    if not value:
        return None
    quote = extract_compact_quote(source, match.start(), max_chars=260)
    return value, quote or str(value)


def extract_customer_after_role_heading(text: str) -> tuple[str, str] | None:
    source = str(text or "")
    match = re.search(
        r"(?:^|\n|\r|[.;]\s*)за\s*казчик\s*[:\-–]?\s+(?:наименование\s+(?:предприятия|организации|юридического\s+лица)\s+)?"
        r"([^.\n;]+)",
        source,
        flags=re.IGNORECASE,
    )
    if not match:
        return None
    value = normalize_extracted_value("customer", extract_org_name(match.group(1)) or match.group(1), match.group(0))
    if not value:
        return None
    quote = extract_compact_quote(source, match.start(), max_chars=360)
    return value, quote or str(value)


def extract_compact_quote(text: str, start: int, *, max_chars: int = 360) -> str:
    source = str(text or "")
    start = max(0, int(start))
    end = min(len(source), start + max_chars)
    quote = source[start:end]
    next_role = re.search(
        r"\n\s*(?:генеральный\s+проектировщик|проектировщик|разработчик|подрядчик|исполнитель)\b",
        quote,
        flags=re.IGNORECASE,
    )
    if next_role:
        quote = quote[: next_role.start()]
    return re.sub(r"\s+", " ", quote).strip(" .;:-")


def apply_card_fallbacks(
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    card_candidates,
) -> None:
    if not has_valid_value(values_by_field.get("project_name", [])):
        fallback = fallback_project_name(card_candidates.get("project_name", []))
        if fallback is not None:
            values_by_field.setdefault("project_name", []).append(fallback)
    if not has_valid_value(values_by_field.get("customer", [])):
        fallback = fallback_customer(card_candidates.get("customer", []))
        if fallback is not None:
            values_by_field.setdefault("customer", []).append(fallback)
    if not has_valid_value(values_by_field.get("object_type", [])):
        fallback = fallback_object_type(
            list(card_candidates.get("object_type", []))
            + list(card_candidates.get("project_name", []))
            + list(card_candidates.get("object_location", []))
        )
        if fallback is not None:
            values_by_field.setdefault("object_type", []).append(fallback)
    append_project_name_object_type_hint(values_by_field)
    if not has_valid_value(values_by_field.get("work_type", [])):
        fallback = fallback_current_activity_work_type_from_project_name(values_by_field.get("project_name", []))
        if fallback is not None:
            values_by_field.setdefault("work_type", []).append(fallback)
    if not has_valid_value(values_by_field.get("work_type", [])):
        fallback = fallback_capacity_expansion_work_type_from_project_name(values_by_field.get("project_name", []))
        if fallback is not None:
            values_by_field.setdefault("work_type", []).append(fallback)
    if not has_valid_value(values_by_field.get("work_type", [])):
        fallback = fallback_work_type(
            list(card_candidates.get("work_type", []))
            + list(card_candidates.get("project_name", []))
            + list(card_candidates.get("object_type", []))
        )
        if fallback is not None:
            values_by_field.setdefault("work_type", []).append(fallback)
    append_project_name_work_type_hint(values_by_field)
    if not has_valid_value(values_by_field.get("cargo_type", [])):
        fallback = fallback_cargo_type(
            list(card_candidates.get("cargo_type", []))
            + list(card_candidates.get("total_capacity", []))
            + list(card_candidates.get("project_name", []))
            + list(card_candidates.get("object_type", []))
        )
        if fallback is not None:
            values_by_field.setdefault("cargo_type", []).append(fallback)
    append_cargo_type_hints(
        values_by_field,
        list(card_candidates.get("cargo_type", []))
        + list(card_candidates.get("cargo_capacities", []))
        + list(card_candidates.get("total_capacity", [])),
    )
    append_capacity_table_hints(
        values_by_field,
        list(card_candidates.get("cargo_capacities", []))
        + list(card_candidates.get("total_capacity", []))
        + list(card_candidates.get("cargo_type", [])),
    )
    prune_duplicate_cargo_capacity_values(values_by_field)
    prune_aggregate_cargo_capacity_values(values_by_field)
    append_service_object_type_hints(values_by_field)
    append_port_title_fallbacks(
        values_by_field,
        list(card_candidates.get("port", []))
        + list(card_candidates.get("object_location", []))
        + list(card_candidates.get("project_name", [])),
    )


def fallback_current_activity_work_type_from_project_name(
    project_name_values: list[ValidatedExtractionValue] | None,
) -> ValidatedExtractionValue | None:
    for value in project_name_values or []:
        if value.validation_status != "valid":
            continue
        text = " ".join(str(item or "") for item in (value.normalized_value, value.raw_value, value.quote))
        if normalize_work_type(None, text) != "current_activity":
            continue
        return ValidatedExtractionValue(
            field_or_topic="work_type",
            source_id=value.source_id,
            quote=value.quote,
            raw_value="current_activity",
            normalized_value="current_activity",
            confidence=value.confidence,
            validation_status="valid",
            validation_errors=[],
        )
    return None


def retrieve_candidates_for_backend(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    announcement_id: int,
    *,
    profile_name: str,
) -> tuple[dict[str, list], dict[str, list]]:
    backend = (cfg.m7_retrieval.backend or "sqlite").strip().lower()
    if backend == "sqlite":
        return (
            retrieve_card_candidates(
                conn,
                announcement_id,
                profile_name=profile_name,
                chunking_profile=cfg.m7_source_chunks.chunking_profile,
            ),
            retrieve_answer_candidates(
                conn,
                announcement_id,
                profile_name=profile_name,
                chunking_profile=cfg.m7_source_chunks.chunking_profile,
            ),
        )
    if backend == "weaviate":
        try:
            return (
                retrieve_card_candidates_from_weaviate(conn, cfg, announcement_id, profile_name=profile_name),
                retrieve_answer_candidates_from_weaviate(conn, cfg, announcement_id, profile_name=profile_name),
            )
        except Exception:
            if not cfg.m7_retrieval.allow_sqlite_fallback:
                raise
            return (
                retrieve_card_candidates(
                    conn,
                    announcement_id,
                    profile_name=profile_name,
                    chunking_profile=cfg.m7_source_chunks.chunking_profile,
                ),
                retrieve_answer_candidates(
                    conn,
                    announcement_id,
                    profile_name=profile_name,
                    chunking_profile=cfg.m7_source_chunks.chunking_profile,
                ),
            )
    raise ValueError(f"Unknown M7 retrieval backend: {cfg.m7_retrieval.backend}")


def apply_card_scope_policy(values_by_field: dict[str, list[ValidatedExtractionValue]]) -> None:
    object_type = first_valid_normalized_value(values_by_field.get("object_type", []))
    for field in not_applicable_card_fields(object_type):
        values_by_field[field] = []


def first_valid_normalized_value(values: list[ValidatedExtractionValue]) -> str | None:
    for value in values:
        if value.validation_status == "valid" and value.normalized_value:
            return str(value.normalized_value)
    return None


def apply_answer_fallbacks(
    values_by_topic: dict[str, list[ValidatedExtractionValue]],
    answer_candidates,
) -> None:
    if not has_valid_value(values_by_topic.get("dredging", [])):
        fallback = fallback_answer_topic("dredging", answer_candidates.get("dredging", []))
        if fallback is not None:
            values_by_topic.setdefault("dredging", []).append(fallback)


def has_valid_value(values: list[ValidatedExtractionValue]) -> bool:
    return any(value.validation_status == "valid" for value in values)


def fallback_project_name(candidates) -> ValidatedExtractionValue | None:
    for candidate in candidates:
        if not is_safe_project_name_candidate(candidate):
            continue
        extracted = extract_project_title(candidate.text)
        if extracted is None:
            continue
        value, quote = extracted
        return ValidatedExtractionValue(
            field_or_topic="project_name",
            source_id=candidate.source_id,
            quote=quote,
            raw_value=value,
            normalized_value=value,
            confidence="medium",
            validation_status="valid",
            validation_errors=[],
        )
    return None


def is_safe_project_name_candidate(candidate) -> bool:
    if candidate.chunk_kind == "title_page":
        return True
    context = " ".join(
        str(part or "")
        for part in (candidate.section_path, candidate.text[:500])
    ).lower()
    title_markers = (
        "наименование объекта",
        "наименование планируемой",
        "наименование намечаемой",
        "проектная документация",
        "экологическое обоснование хозяйственной деятельности",
        "титульный лист",
        "состав документации",
    )
    return any(marker in context for marker in title_markers)


def fallback_customer(candidates) -> ValidatedExtractionValue | None:
    for candidate in candidates:
        extracted = extract_preferred_project_customer(candidate.text)
        if extracted is None:
            continue
        value, quote = extracted
        fallback = make_validated_card_fallback(
            "customer",
            candidate.source_id,
            value,
            quote,
            candidate.text,
        )
        if fallback is not None:
            return fallback
    return None


def fallback_card_field_from_quote(field: str, candidates) -> ValidatedExtractionValue | None:
    for candidate in candidates:
        quote = find_supporting_quote_for_field(field, None, candidate.text)
        if not quote:
            continue
        fallback = make_validated_card_fallback(
            field,
            candidate.source_id,
            quote,
            quote,
            candidate.text,
        )
        if fallback is not None:
            return fallback
    return None


def make_validated_card_fallback(
    field: str,
    source_id: str,
    raw_value,
    quote: str,
    candidate_text: str,
) -> ValidatedExtractionValue | None:
    normalized = normalize_extracted_value(field, raw_value, quote)
    if normalized in (None, "", []):
        return None
    errors = validate_domain_value(
        field,
        raw_value,
        normalized,
        quote,
        candidate_text,
        cache_scope="card_field",
    )
    if errors:
        return None
    return ValidatedExtractionValue(
        field_or_topic=field,
        source_id=source_id,
        quote=quote,
        raw_value=raw_value,
        normalized_value=normalized,
        confidence="medium",
        validation_status="valid",
        validation_errors=[],
    )


def fallback_object_type(candidates) -> ValidatedExtractionValue | None:
    best: tuple[int, ValidatedExtractionValue] | None = None
    for candidate in candidates:
        quote = find_supporting_quote_for_field("object_type", None, candidate.text) or candidate.text[:260]
        fallback = make_validated_card_fallback(
            "object_type",
            candidate.source_id,
            normalize_object_type(quote),
            quote,
            candidate.text,
        )
        if fallback is None or fallback.normalized_value == "unknown":
            continue
        score = object_type_candidate_score(str(fallback.normalized_value), candidate, quote)
        if best is None or score > best[0]:
            best = (score, fallback)
    return best[1] if best is not None else None


def append_project_name_object_type_hint(values_by_field: dict[str, list[ValidatedExtractionValue]]) -> None:
    project_name_values = values_by_field.get("project_name", [])
    object_type_values = values_by_field.setdefault("object_type", [])
    existing = {
        str(value.normalized_value)
        for value in object_type_values
        if value.validation_status == "valid" and value.normalized_value
    }
    project_level_types = {
        "terminal_complex",
        "berth",
        "cargo_front",
        "warehouse_or_storage",
        "rail_infrastructure",
        "conveyor_infrastructure",
        "hydrotechnical_structure",
        "logistics_center",
        "dredging_area",
        "shore_protection",
        "port_wide_infrastructure",
        "bunkering_or_ship_supply",
        "port_service_activity",
        "non_typical",
    }
    for value in project_name_values or []:
        if value.validation_status != "valid":
            continue
        source_text = " ".join(str(part or "") for part in (value.normalized_value, value.raw_value, value.quote))
        object_type = normalize_object_type(source_text)
        if object_type not in project_level_types:
            continue
        if object_type in existing and any(
            existing_value.validation_status == "valid"
            and existing_value.normalized_value == object_type
            and existing_value.source_id == value.source_id
            for existing_value in object_type_values
        ):
            continue
        object_type_values.append(
            ValidatedExtractionValue(
                field_or_topic="object_type",
                source_id=value.source_id,
                quote=value.quote,
                raw_value=object_type,
                normalized_value=object_type,
                confidence=value.confidence,
                validation_status="valid",
                validation_errors=[],
            )
        )
        existing.add(object_type)


def append_project_name_work_type_hint(values_by_field: dict[str, list[ValidatedExtractionValue]]) -> None:
    project_name_values = values_by_field.get("project_name", [])
    work_type_values = values_by_field.setdefault("work_type", [])
    existing = {
        (str(value.normalized_value), str(value.source_id))
        for value in work_type_values
        if value.validation_status == "valid"
    }
    for value in project_name_values or []:
        if value.validation_status != "valid":
            continue
        source_text = " ".join(str(part or "") for part in (value.normalized_value, value.raw_value, value.quote))
        work_type = normalize_work_type(None, source_text)
        if work_type == "unknown":
            continue
        key = (work_type, str(value.source_id))
        if key in existing:
            continue
        work_type_values.append(
            ValidatedExtractionValue(
                field_or_topic="work_type",
                source_id=value.source_id,
                quote=value.quote,
                raw_value=work_type,
                normalized_value=work_type,
                confidence=value.confidence if value.confidence in {"high", "medium"} else "medium",
                validation_status="valid",
                validation_errors=[],
            )
        )
        existing.add(key)


def object_type_candidate_score(object_type: str, candidate, quote: str) -> int:
    score = OBJECT_TYPE_PROJECT_LEVEL_PRIORITY.get(object_type, 0)
    chunk_kind = str(getattr(candidate, "chunk_kind", "") or "")
    section_path = str(getattr(candidate, "section_path", "") or "")
    topic_hint = str(getattr(candidate, "topic_hint", "") or "")
    document_role_rank = str(getattr(candidate, "document_role_rank", "") or "")
    ranking_text = " ".join([chunk_kind, section_path, topic_hint, quote]).lower()
    if chunk_kind == "title_page":
        score += 90
    if any(marker in ranking_text for marker in ("наименование объекта", "титульный лист", "название проекта")):
        score += 70
    if any(marker in ranking_text for marker in ("буксирное обеспечение", "швартов", "оказание услуг", "полигон аквакультур", "аквакультур")):
        score += 95
    if any(marker in ranking_text for marker in ("состав проекта", "основные проектные решения", "назначение объекта")):
        score += 45
    if document_role_rank == "primary":
        score += 25
    if topic_hint in {"project_composition", "berths", "technology"}:
        score += 20
    return score


def fallback_work_type(candidates) -> ValidatedExtractionValue | None:
    for candidate in candidates:
        quote = find_supporting_quote_for_field("work_type", None, candidate.text)
        if not quote:
            continue
        from ovos_monitor.pipeline.m7_validation import normalize_work_type

        normalized = normalize_work_type(None, quote)
        if normalized == "unknown":
            continue
        return ValidatedExtractionValue(
            field_or_topic="work_type",
            source_id=candidate.source_id,
            quote=quote,
            raw_value=normalized,
            normalized_value=normalized,
            confidence="medium",
            validation_status="valid",
            validation_errors=[],
        )
    return None


def fallback_cargo_type(candidates) -> ValidatedExtractionValue | None:
    for candidate in candidates:
        cargos = extract_cargo_values_from_text(candidate.text)
        if not cargos:
            continue
        quote = extract_cargo_quote(candidate.text) or candidate.text[:360]
        fallback = make_validated_card_fallback(
            "cargo_type",
            candidate.source_id,
            cargos,
            quote,
            candidate.text,
        )
        if fallback is not None:
            return fallback
    return None


def append_cargo_type_hints(
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    candidates,
) -> None:
    existing = {
        normalize_project_title_for_compare(str(item))
        for value in values_by_field.get("cargo_type", [])
        if value.validation_status == "valid"
        for item in (value.normalized_value if isinstance(value.normalized_value, list) else [value.normalized_value])
        if item
    }
    for candidate in candidates:
        cargos = [
            cargo
            for cargo in extract_cargo_values_from_text(candidate.text)
            if normalize_project_title_for_compare(cargo) not in existing
        ]
        if not cargos:
            continue
        quote = extract_cargo_quote(candidate.text) or candidate.text[:360]
        fallback = make_validated_card_fallback(
            "cargo_type",
            candidate.source_id,
            cargos,
            quote,
            candidate.text,
        )
        if fallback is None:
            continue
        values_by_field.setdefault("cargo_type", []).append(fallback)
        for cargo in fallback.normalized_value if isinstance(fallback.normalized_value, list) else [fallback.normalized_value]:
            existing.add(normalize_project_title_for_compare(str(cargo)))


def append_capacity_table_hints(
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    candidates,
) -> None:
    if not has_valid_value(values_by_field.get("total_capacity", [])):
        for candidate in candidates:
            quote = extract_total_capacity_quote(candidate.text)
            if not quote:
                continue
            fallback = make_validated_card_fallback(
                "total_capacity",
                candidate.source_id,
                quote,
                quote,
                candidate.text,
            )
            if fallback is not None:
                values_by_field.setdefault("total_capacity", []).append(fallback)
                break

    existing = {
        normalize_project_title_for_compare(str(value.normalized_value or value.raw_value))
        for value in values_by_field.get("cargo_capacities", [])
        if value.validation_status == "valid"
    }
    for candidate in candidates:
        for raw_value, quote in extract_cargo_capacity_rows_from_text(candidate.text):
            key = normalize_project_title_for_compare(raw_value)
            if key in existing:
                continue
            fallback = make_validated_card_fallback(
                "cargo_capacities",
                candidate.source_id,
                raw_value,
                quote,
                candidate.text,
            )
            if fallback is None:
                continue
            values_by_field.setdefault("cargo_capacities", []).append(fallback)
            existing.add(key)
            append_cargo_type_from_capacity_row(values_by_field, candidate, raw_value, quote)


def append_cargo_type_from_capacity_row(
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    candidate,
    raw_value: str,
    quote: str,
) -> None:
    cargo_part = re.split(r"\s[-–—:]\s", str(raw_value or ""), maxsplit=1)[0]
    cargos = extract_cargo_values_from_text(f"номенклатура грузов: {cargo_part}")
    if not cargos:
        return
    existing = {
        normalize_project_title_for_compare(str(item))
        for value in values_by_field.get("cargo_type", [])
        if value.validation_status == "valid"
        for item in (value.normalized_value if isinstance(value.normalized_value, list) else [value.normalized_value])
        if item
    }
    cargos = [cargo for cargo in cargos if normalize_project_title_for_compare(cargo) not in existing]
    if not cargos:
        return
    fallback = make_validated_card_fallback(
        "cargo_type",
        candidate.source_id,
        cargos,
        quote,
        candidate.text,
    )
    if fallback is None:
        return
    values_by_field.setdefault("cargo_type", []).append(fallback)


def append_cargo_type_source_chunk_hints(
    conn: sqlite3.Connection,
    announcement_id: int,
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    *,
    chunking_profile: str | None = None,
) -> None:
    existing = cargo_type_existing_keys(values_by_field)
    rows = fallback_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile, limit=1800)
    ranked: list[tuple[float, sqlite3.Row, list[str], str]] = []
    for row in rows:
        text = str(row["text"] or "")
        score = strong_cargo_source_chunk_score(row, text)
        if score <= 0:
            continue
        cargos = [
            cargo
            for cargo in extract_cargo_values_from_text(text)
            if normalize_project_title_for_compare(cargo) not in existing
        ]
        if not cargos:
            continue
        quote = extract_cargo_quote(text) or text[:420]
        ranked.append((score, row, cargos, quote))
    ranked.sort(key=lambda item: item[0], reverse=True)
    for score, row, cargos, quote in ranked[:8]:
        fallback = make_validated_card_fallback(
            "cargo_type",
            str(row["source_id"]),
            cargos,
            quote,
            str(row["text"] or ""),
        )
        if fallback is None:
            continue
        confidence = "high" if score >= 10 else "medium"
        fallback = replace(fallback, confidence=confidence)
        values_by_field.setdefault("cargo_type", []).append(fallback)
        for cargo in fallback.normalized_value if isinstance(fallback.normalized_value, list) else [fallback.normalized_value]:
            existing.add(normalize_project_title_for_compare(str(cargo)))


def cargo_type_existing_keys(values_by_field: dict[str, list[ValidatedExtractionValue]]) -> set[str]:
    return {
        normalize_project_title_for_compare(str(item))
        for value in values_by_field.get("cargo_type", [])
        if value.validation_status == "valid"
        for item in (value.normalized_value if isinstance(value.normalized_value, list) else [value.normalized_value])
        if item
    }


def strong_cargo_source_chunk_score(row: sqlite3.Row, text: str) -> float:
    key = normalize_project_title_for_compare(" ".join(str(part or "") for part in (row["section_path"], text[:1400])))
    if not key:
        return 0.0
    if any(marker in key for marker in ("отход", "выброс", "сброс", "загрязняющ")) and not any(
        marker in key for marker in ("номенклатура груз", "наименование груза", "перегрузке", "перевалке")
    ):
        return 0.0
    strong_markers = (
        "номенклатура груз",
        "наименование груза",
        "перегружаемых груз",
        "переваливаемых груз",
        "терминального комплекса по перегрузке",
        "комплекса по перегрузке",
        "специализируется на перегрузке",
        "перегружаются грузы",
        "грузооборот",
    )
    marker_score = 0.0
    for marker in strong_markers:
        if marker in key:
            marker_score += 4.0
    production_special = "производство пиломатериал" in key or "продукция деревообработ" in key
    if marker_score <= 0 and not production_special:
        return 0.0
    score = marker_score
    if str(row["chunk_kind"] or "") == "table":
        score += 2.0
    if "section_primary:cargo" in str(row["section_path"] or "") or "section_primary:capacity" in str(row["section_path"] or ""):
        score += 2.0
    if str(row["document_role_rank"] or "") == "primary":
        score += 1.0
    if production_special:
        score += 6.0
    return score if score >= 4.0 else 0.0


def apply_structured_cargo_capacity_fallbacks(
    conn: sqlite3.Connection,
    announcement_id: int,
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    *,
    chunking_profile: str | None = None,
) -> None:
    blocks = detect_cargo_capacity_blocks(
        conn,
        announcement_id,
        chunking_profile=chunking_profile,
        max_blocks=20,
    )
    rows = [
        row
        for row in extract_cargo_capacity_rows(rerank_cargo_capacity_blocks(blocks))
        if row.validation_status == "valid"
    ] if blocks else []
    rows.extend(
        extract_direct_header_unit_cargo_capacity_rows(
            conn,
            announcement_id,
            chunking_profile=chunking_profile,
        )
    )
    rows = merge_same_block_cargo_capacity_rows(rows)
    if not rows:
        return

    if not has_valid_value(values_by_field.get("total_capacity", [])):
        for row in rows:
            if row.row_kind != "total_capacity":
                continue
            fallback = structured_capacity_row_to_value("total_capacity", row)
            if fallback is None:
                continue
            values_by_field.setdefault("total_capacity", []).append(fallback)
            break

    existing_capacity_keys = {
        cargo_capacity_dedupe_key(value)
        for value in values_by_field.get("cargo_capacities", [])
        if value.validation_status == "valid" and cargo_capacity_dedupe_key(value)
    }
    for row in rows:
        if row.row_kind != "per_cargo_capacity":
            continue
        fallback = structured_capacity_row_to_value("cargo_capacities", row)
        if fallback is None:
            continue
        key = cargo_capacity_dedupe_key(fallback)
        if key and key in existing_capacity_keys:
            continue
        values_by_field.setdefault("cargo_capacities", []).append(fallback)
        if key:
            existing_capacity_keys.add(key)
        append_cargo_type_from_structured_capacity_row(values_by_field, row)
    prune_duplicate_cargo_capacity_values(values_by_field)


def append_single_cargo_capacity_from_total(values_by_field: dict[str, list[ValidatedExtractionValue]]) -> None:
    if has_valid_value(values_by_field.get("cargo_capacities", [])):
        return
    cargo_label = select_single_cargo_capacity_label(values_by_field)
    if not cargo_label:
        return
    total_value = first_valid_capacity_value(values_by_field.get("total_capacity", []))
    if total_value is None or not isinstance(total_value.normalized_value, dict):
        return
    normalized = dict(total_value.normalized_value)
    raw_capacity = str(normalized.get("raw") or total_value.raw_value or "").strip()
    normalized["raw"] = f"{cargo_label}: {raw_capacity}" if raw_capacity else cargo_label
    normalized["source_text"] = str(normalized.get("source_text") or total_value.quote or "")
    values_by_field.setdefault("cargo_capacities", []).append(
        ValidatedExtractionValue(
            field_or_topic="cargo_capacities",
            source_id=total_value.source_id,
            quote=total_value.quote,
            raw_value=normalized["raw"],
            normalized_value=normalized,
            confidence="medium" if total_value.confidence == "high" else total_value.confidence,
            validation_status="valid",
            validation_errors=[],
            context_source_ids=total_value.context_source_ids,
        )
    )


def first_valid_capacity_value(values: list[ValidatedExtractionValue]) -> ValidatedExtractionValue | None:
    for value in values:
        if value.validation_status == "valid" and isinstance(value.normalized_value, dict):
            return value
    return None


def select_single_cargo_capacity_label(values_by_field: dict[str, list[ValidatedExtractionValue]]) -> str | None:
    invalid_capacity_cargo = cargo_label_from_invalid_cargo_capacity_values(values_by_field.get("cargo_capacities", []))
    if invalid_capacity_cargo:
        return invalid_capacity_cargo
    labels = valid_cargo_type_labels(values_by_field.get("cargo_type", []))
    if not labels:
        return None
    if len(labels) == 1:
        return labels[0]
    grouped_label = single_group_cargo_label(labels)
    if grouped_label:
        return grouped_label
    return None


def cargo_label_from_invalid_cargo_capacity_values(values: list[ValidatedExtractionValue]) -> str | None:
    for value in values:
        if value.validation_status == "valid":
            continue
        if "capacity_number_or_unit_missing" not in set(value.validation_errors or []):
            continue
        text = str(value.raw_value or "")
        if re.search(r"\d", text):
            continue
        labels = normalize_extracted_value("cargo_type", text, text) or extract_cargo_values_from_text(
            f"номенклатура грузов: {text}"
        )
        if labels and len(labels) <= 2:
            return " и ".join(labels)
    return None


def valid_cargo_type_labels(values: list[ValidatedExtractionValue]) -> list[str]:
    labels: list[str] = []
    seen: set[str] = set()
    for value in values:
        if value.validation_status != "valid":
            continue
        raw_items = value.normalized_value if isinstance(value.normalized_value, list) else [value.normalized_value]
        for item in raw_items:
            label = str(item or "").strip()
            key = normalize_project_title_for_compare(label)
            if not label or key in seen:
                continue
            labels.append(label)
            seen.add(key)
    return labels


def single_group_cargo_label(labels: list[str]) -> str | None:
    keys = {normalize_project_title_for_compare(label) for label in labels}
    oil_group = {"нефть", "нефтепродукты"}
    grain_group = {"зерновые грузы", "зерно пшеницы", "зерно"}
    if keys <= oil_group:
        return "нефть и нефтепродукты" if len(keys) > 1 else labels[0]
    if keys <= grain_group:
        return "зерновые грузы" if "зерновые грузы" in keys else "зерно"
    return None


def merge_same_block_cargo_capacity_rows(rows: list[CargoCapacityRow]) -> list[CargoCapacityRow]:
    grouped: dict[tuple[str, str, str], list[CargoCapacityRow]] = {}
    passthrough: list[CargoCapacityRow] = []
    for row in rows:
        cargo_key = normalize_project_title_for_compare(row.cargo_normalized_candidate or row.cargo_raw)
        if (
            row.row_kind == "per_cargo_capacity"
            and row.validation_status == "valid"
            and row.block_id.startswith("direct_header_unit_table:")
            and row.value_number is not None
            and row.unit_raw
            and "тыс" in row.unit_raw.casefold()
            and cargo_key
        ):
            grouped.setdefault((row.block_id, cargo_key, str(row.unit_normalized or row.unit_raw)), []).append(row)
        else:
            passthrough.append(row)
    merged: list[CargoCapacityRow] = []
    for items in grouped.values():
        if len(items) == 1:
            merged.append(items[0])
            continue
        first = items[0]
        total_value_number = sum(float(item.value_number or 0.0) for item in items)
        total_thousand_tons = total_value_number / 1000.0
        value_raw = format_capacity_number(total_thousand_tons)
        source_ids = list(dict.fromkeys(source_id for item in items for source_id in item.source_ids))
        quote_parts = [item.quote for item in items if item.quote]
        merged.append(
            replace(
                first,
                source_ids=source_ids,
                value_raw=value_raw,
                value_number=total_value_number,
                quote=trim_joined_quote(quote_parts),
                confidence="medium",
            )
        )
    return passthrough + merged


def format_capacity_number(value: float) -> str:
    if abs(value - round(value)) < 0.000001:
        return str(int(round(value)))
    return f"{value:.3f}".rstrip("0").rstrip(".")


def trim_joined_quote(parts: list[str]) -> str:
    return "; ".join(parts)[:900]


def extract_direct_header_unit_cargo_capacity_rows(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> list[CargoCapacityRow]:
    """Read table rows where the annual unit is in the table header, not in each row."""
    extracted: list[CargoCapacityRow] = []
    seen: set[tuple[str, str, str, str]] = set()
    rows_to_scan = list(select_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile, limit=2000))
    if chunking_profile:
        rows_to_scan.extend(select_source_chunk_rows(conn, announcement_id, chunking_profile=None, limit=3000))
    seen_source_ids: set[str] = set()
    for row in rows_to_scan:
        source_id = str(row["source_id"])
        if source_id in seen_source_ids:
            continue
        seen_source_ids.add(source_id)
        text = str(row["text"] or "")
        if not text.strip():
            continue
        block = CargoCapacityBlock(
            announcement_id=int(announcement_id),
            block_id=f"direct_header_unit_table:{source_id}",
            source_ids=[source_id],
            anchor_source_id=source_id,
            file_id=int(row["file_id"] or 0),
            file_name=str(row["file_name"] or ""),
            document_type=str(row["document_type"] or "") or None,
            document_role_rank=str(row["document_role_rank"] or "") or None,
            section_path=str(row["section_path"] or "") or None,
            block_kind="per_cargo_capacity",
            text=text,
            detection_signals=["direct_header_unit_table"],
            confidence="high",
        )
        capacity_rows = []
        capacity_rows.extend(extract_header_unit_table_rows(block, text))
        capacity_rows.extend(extract_implicit_thousand_ton_table_rows(block, text))
        for capacity_row in capacity_rows:
            if capacity_row.validation_status != "valid":
                continue
            dedupe_key = (
                capacity_row.row_kind,
                str(capacity_row.cargo_normalized_candidate or capacity_row.cargo_raw or "").casefold(),
                f"{capacity_row.value_number:.6f}" if capacity_row.value_number is not None else str(capacity_row.value_raw or ""),
                str(capacity_row.unit_normalized or capacity_row.unit_raw or "").casefold(),
            )
            if dedupe_key in seen:
                continue
            seen.add(dedupe_key)
            extracted.append(capacity_row)
    return extracted


def structured_capacity_row_to_value(field: str, row: CargoCapacityRow) -> ValidatedExtractionValue | None:
    source_id = row.source_ids[0] if row.source_ids else row.block_id
    raw_value = structured_capacity_row_raw_value(row)
    if not raw_value:
        return None
    fallback = make_validated_card_fallback(
        field,
        source_id,
        raw_value,
        row.quote,
        row.quote,
    )
    if fallback is None:
        return None
    confidence = row.confidence if row.confidence in {"high", "medium", "low"} else fallback.confidence
    return replace(fallback, confidence=confidence)


def structured_capacity_row_raw_value(row: CargoCapacityRow) -> str | None:
    value = " ".join(str(item or "").strip() for item in (row.value_raw, row.unit_raw) if str(item or "").strip())
    if row.row_kind == "total_capacity":
        return row.quote if row.quote else value or None
    cargo = str(row.cargo_normalized_candidate or row.cargo_raw or "").strip()
    if not cargo or not value:
        return None
    return f"{cargo} - {value}"


def append_cargo_type_from_structured_capacity_row(
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    row: CargoCapacityRow,
) -> None:
    cargo = str(row.cargo_normalized_candidate or row.cargo_raw or "").strip()
    if not cargo:
        return
    candidate = type(
        "StructuredCargoCandidate",
        (),
        {
            "source_id": row.source_ids[0] if row.source_ids else row.block_id,
            "text": f"номенклатура грузов: {row.quote}",
        },
    )()
    append_cargo_type_from_capacity_row(values_by_field, candidate, f"{cargo} - {row.value_raw or ''} {row.unit_raw or ''}", row.quote)


def prune_aggregate_cargo_capacity_values(values_by_field: dict[str, list[ValidatedExtractionValue]]) -> None:
    cargo_values = values_by_field.get("cargo_capacities", [])
    valid_cargo_values = [value for value in cargo_values if value.validation_status == "valid"]
    if len(valid_cargo_values) <= 1:
        return
    total_keys = {
        capacity_identity_key(value.normalized_value)
        for value in values_by_field.get("total_capacity", [])
        if value.validation_status == "valid" and capacity_identity_key(value.normalized_value)
    }
    if not total_keys:
        return
    filtered: list[ValidatedExtractionValue] = []
    for value in cargo_values:
        key = capacity_identity_key(value.normalized_value)
        if value.validation_status == "valid" and key in total_keys and quote_looks_like_aggregate_capacity(value.quote):
            continue
        filtered.append(value)
    values_by_field["cargo_capacities"] = filtered


def prune_duplicate_cargo_capacity_values(values_by_field: dict[str, list[ValidatedExtractionValue]]) -> None:
    values = values_by_field.get("cargo_capacities", [])
    if len(values) <= 1:
        return
    filtered: list[ValidatedExtractionValue] = []
    seen: set[str] = set()
    for value in values:
        key = cargo_capacity_dedupe_key(value) if value.validation_status == "valid" else None
        if key and key in seen:
            continue
        if key:
            seen.add(key)
        filtered.append(value)
    values_by_field["cargo_capacities"] = filtered


def capacity_identity_key(value) -> str | None:
    if not isinstance(value, dict):
        return None
    amount = value.get("value")
    unit = value.get("unit")
    if amount is None or not unit:
        return None
    try:
        amount_key = f"{float(amount):.6f}".rstrip("0").rstrip(".")
    except (TypeError, ValueError):
        amount_key = str(amount)
    return f"{amount_key}|{unit}"


def cargo_capacity_dedupe_key(value: ValidatedExtractionValue) -> str | None:
    amount_key = capacity_identity_key(value.normalized_value)
    if not amount_key:
        return None
    cargo_key = cargo_label_key_from_capacity_value(value)
    return f"{cargo_key}|{amount_key}" if cargo_key else amount_key


def cargo_label_key_from_capacity_value(value: ValidatedExtractionValue) -> str | None:
    texts: list[str] = []
    if value.raw_value:
        texts.append(str(value.raw_value))
    if isinstance(value.normalized_value, dict):
        for key in ("raw", "source_text"):
            if value.normalized_value.get(key):
                texts.append(str(value.normalized_value[key]))
    texts.append(str(value.quote or ""))
    for text in texts:
        cargos = extract_cargo_values_from_text(f"номенклатура грузов: {text}")
        if cargos:
            return normalize_project_title_for_compare(cargos[0])
        raw_label = re.split(r"\s[-–:]\s|\d", text, maxsplit=1)[0].strip(" .;:-")
        raw_label_key = normalize_project_title_for_compare(raw_label)
        if len(raw_label_key) >= 3 and raw_label_key not in {"наименование груза количество", "груз"}:
            return raw_label_key
    return None


def quote_looks_like_aggregate_capacity(quote: str) -> bool:
    key = normalize_project_title_for_compare(quote)
    aggregate_markers = (
        "общий",
        "годовой грузооборот",
        "расчетный грузооборот",
        "проектный грузооборот",
        "грузооборот объекта",
        "грузооборот комплекса",
        "грузооборот подразделения",
    )
    per_cargo_markers = ("в том числе", "из них", "по видам груз", "номенклатура груз")
    return any(marker in key for marker in aggregate_markers) and not any(marker in key for marker in per_cargo_markers)


def append_service_object_type_hints(values_by_field: dict[str, list[ValidatedExtractionValue]]) -> None:
    existing = {
        (str(value.normalized_value), str(value.source_id))
        for value in values_by_field.get("object_type", [])
        if value.validation_status == "valid"
    }
    source_fields = ("project_name", "cargo_type", "total_capacity", "work_type", "object_location")
    for field in source_fields:
        for value in values_by_field.get(field, []):
            if value.validation_status != "valid":
                continue
            text = " ".join(str(item or "") for item in (value.normalized_value, value.raw_value, value.quote))
            detected = detect_project_service_object_type(text)
            if not detected:
                continue
            key = (detected, str(value.source_id))
            if key in existing:
                continue
            existing.add(key)
            values_by_field.setdefault("object_type", []).append(
                ValidatedExtractionValue(
                    field_or_topic="object_type",
                    source_id=value.source_id,
                    quote=value.quote,
                    raw_value=detected,
                    normalized_value=detected,
                    confidence=value.confidence if value.confidence in {"high", "medium"} else "medium",
                    validation_status="valid",
                    validation_errors=[],
                )
            )


def detect_project_service_object_type(text: str | None) -> str | None:
    key = normalize_project_title_for_compare(text)
    if not key:
        return None
    if "полигон аквакультур" in key or ("аквакультур" in key and "эксплуатац" in key):
        return "non_typical"
    if "буксирное обеспечение" in key or ("швартов" in key and ("оказание услуг" in key or "услуг" in key)):
        return "port_service_activity"
    negative_bunkering = (
        "бункеровка не предусмотрена",
        "бункеровке не предусмотрена",
        "бункеровка судов не предусмотрена",
    )
    if any(marker in key for marker in negative_bunkering):
        return None
    if (
        "танкер-бункеровщик" in key
        or "бункеровщик" in key
        or ("бункеровк" in key and ("суд" in key or "топлив" in key))
        or "топливо судовое" in key
    ):
        return "bunkering_or_ship_supply"
    if (
        "перегрузк" in key
        and "нефтепродукт" in key
        and "внутренних морских вод" in key
        and "морских порт" in key
    ):
        return "bunkering_or_ship_supply"
    return None


def extract_cargo_values_from_text(text: str | None) -> list[str]:
    normalized = normalize_project_title_for_compare(str(text or ""))
    cargo_operation_markers = (
        "номенклатура груз",
        "перевалк",
        "перегрузк",
        "перегружаем",
        "переваливаем",
        "отгрузк",
        "отгружаем",
        "выгрузк",
        "погрузк",
        "прием",
        "принимаем",
        "хранен",
        "храним",
        "грузооборот",
        "производство",
    )
    if not any(marker in normalized for marker in cargo_operation_markers):
        return []
    noise_markers = (
        "строительные материалы",
        "отход",
        "выброс",
        "сброс",
        "загрязняющ",
        "источник воздействия",
        "источники воздействия",
    )
    if any(marker in normalized for marker in noise_markers) and not any(
        marker in normalized for marker in ("номенклатура груз", "грузооборот", "перевалк", "перегрузк")
    ):
        return []
    patterns = (
        (r"\bсемен\w+\s+масличн\w+\s+культур", "семена масличных культур"),
        (r"\bзерн\w+", "зерновые грузы"),
        (r"\bподсолнечник\w*", "подсолнечник"),
        (r"\bмасличн\w+\s+культур", "масличные культуры"),
        (r"\bзернобобов\w+", "зернобобовые культуры"),
        (r"\bнефтепродукт\w+", "нефтепродукты"),
        (r"\bмазут\b", "мазут"),
        (r"\bтоплив\w+\s+судов\w+\s+маловязк\w+", "топливо судовое маловязкое (MGO)"),
        (r"\b(?:тсм|mgo)\b", "топливо судовое маловязкое (MGO)"),
        (r"\bугол[ьяь]\b|\bуголь\b", "уголь"),
        (r"\bстандартизированн\w+\s+контейнер", "стандартизированные контейнеры"),
        (r"\bконтейнер\w+|\bконтейне\s*р\w*", "контейнеры"),
        (r"\bteu\b|\bдфэ\b", "контейнеры"),
        (r"\bметаллопродукц\w*", "металлопродукция"),
        (r"\bжелезобетон\w+\s+издел", "железобетонные изделия"),
        (r"\bгенеральн\w+\s+груз", "генеральные грузы"),
        (r"\bнасыпн\w+\s+груз", "насыпные грузы"),
        (r"\bналивн\w+\s+груз", "наливные грузы"),
        (r"\bсух\w+\s+груз", "сухие грузы"),
        (r"\bрастительн\w+\s+мас", "растительные масла"),
        (r"\bшрот\w*", "шрот"),
        (r"\bжмых\w*", "жмых"),
        (r"\bруд[аы]\b|\bрудн\w+\s+груз", "руды"),
        (r"\bцветн\w+\s+металл", "цветные металлы"),
        (r"\bчерн\w+\s+металл", "черные металлы"),
        (r"\bклинкер\w*", "клинкер"),
        (r"\bсер[аы]\b", "сера"),
        (r"\bпиломатериал\w*", "пиломатериалы"),
        (r"\bпродукц\w+\s+деревообработк\w*", "продукция деревообработки"),
        (r"\bдревесин\w+", "древесина"),
        (r"\bминеральн\w+\s+удобрен\w+", "минеральные удобрения"),
        (r"\bудобрен\w+", "удобрения"),
        (r"\bцемент\w*", "цемент"),
        (r"\bшлак\w*", "шлак"),
        (r"\bгипс\w*", "гипс"),
        (r"\bинертн\w+\s+(?:материал|груз)", "инертные грузы"),
        (r"\bщеб[её]н\w*", "щебень"),
        (r"\bпесок\b|\bпеск\w+", "песок"),
        (r"\bкраб\w*", "краб"),
        (r"\bводн\w+\s+биологическ\w+\s+ресурс", "водные биоресурсы"),
    )
    output: list[str] = []
    seen: set[str] = set()
    for pattern, label in patterns:
        if not re.search(pattern, normalized, flags=re.IGNORECASE):
            continue
        if label == "контейнеры" and normalize_project_title_for_compare("стандартизированные контейнеры") in seen:
            continue
        if label == "масличные культуры" and normalize_project_title_for_compare("семена масличных культур") in seen:
            continue
        key = normalize_project_title_for_compare(label)
        if key in seen:
            continue
        seen.add(key)
        output.append(label)
    return output


def extract_cargo_quote(text: str | None) -> str | None:
    source = str(text or "")
    markers = (
        "номенклатура груз",
        "перевалк",
        "перегрузк",
        "отгрузк",
        "выгрузк",
        "погрузк",
        "грузооборот",
        "прием",
        "приём",
        "хранен",
    )
    normalized = source.lower().replace("ё", "е")
    positions = [normalized.find(marker) for marker in markers if normalized.find(marker) >= 0]
    if not positions:
        return None
    return extract_compact_quote(source, min(positions), max_chars=420)


def extract_total_capacity_quote(text: str | None) -> str | None:
    source = str(text or "")
    normalized = normalize_project_title_for_compare(source)
    if not normalized or not has_annual_capacity_unit(normalized):
        return None
    markers = (
        "проектная мощность",
        "мощность объекта",
        "мощность комплекса",
        "производительность комплекса",
        "общий годовой грузооборот",
        "общий расчетный грузооборот",
        "расчетный грузооборот",
        "проектный грузооборот",
        "планируемый грузооборот",
        "планируемый годовой грузооборот",
        "плановый грузооборот",
        "плановый годовой грузооборот",
        "годовой грузооборот",
        "общий объем перевалки",
        "общий объём перевалки",
        "объем перевалки",
        "объём перевалки",
        "объем производимой продукции",
        "объём производимой продукции",
    )
    candidates: list[str] = []
    for marker in markers:
        pos = normalized.find(marker)
        if pos < 0:
            continue
        quote = extract_compact_quote(source, pos, max_chars=520)
        if quote and re.search(r"\d", quote):
            candidates.append(quote)
    if not candidates:
        return None
    candidates.sort(key=score_total_capacity_quote_candidate, reverse=True)
    best = candidates[0]
    return best if score_total_capacity_quote_candidate(best) > 0 else None


def score_total_capacity_quote_candidate(quote: str) -> float:
    normalized = normalize_project_title_for_compare(quote)
    score = 0.0
    preferred = (
        "общий годовой грузооборот",
        "общий расчетный грузооборот",
        "общий грузооборот",
        "общая проектная мощность",
        "суммарный грузооборот",
        "проектная мощность объекта",
        "проектная мощность комплекса",
        "мощность объекта",
        "мощность комплекса",
        "производительность комплекса",
        "грузооборот объекта",
        "грузооборот комплекса",
        "грузооборот терминала",
        "плановый годовой грузооборот",
        "планируемый годовой грузооборот",
        "планируемый годовой объем",
        "объем производимой продукции",
        "объём производимой продукции",
        "с учетом реализации проекта",
        "с учётом реализации проекта",
    )
    if any(marker in normalized for marker in preferred):
        score += 3.0
    if any(marker in normalized for marker in ("годовой грузооборот", "т/год", "тонн в год", "teu", "дфэ")):
        score += 0.8
    if any(marker in normalized for marker in ("составляет", "составит", "планируем", "принят")):
        score += 0.4
    component_noise = (
        "на один причал",
        "на 1 причал",
        "одного причала",
        "по одному причалу",
        "для одного причала",
        "на одну линию",
        "одной линии",
        "производительность линии",
        "производительность линий",
        "производительность судопогруз",
        "пропускная способность причального фронта",
        "пропускная способность причала",
        "пропускная способность грузового фронта",
        "расчетная пропускная способность причального фронта",
        "расчётная пропускная способность причального фронта",
    )
    if any(marker in normalized for marker in component_noise):
        score -= 3.0
    if any(marker in normalized for marker in ("компрессор", "насос", "кран", "т/ч", "тонн/ч", "м3/мин")):
        score -= 4.0
    return score


def extract_cargo_capacity_rows_from_text(text: str | None) -> list[tuple[str, str]]:
    source = str(text or "")
    normalized = normalize_project_title_for_compare(source)
    if not normalized or not has_annual_capacity_unit(normalized):
        return []
    table_markers = (
        "грузооборот",
        "производственная программа",
        "номенклатура груз",
        "в том числе",
        "из них",
        "по видам груз",
        "перечень груз",
    )
    if not any(marker in normalized for marker in table_markers):
        return []
    rows: list[tuple[str, str]] = []
    seen: set[str] = set()
    for cargo_pattern, cargo_label in CARGO_CAPACITY_LABEL_PATTERNS:
        pattern = re.compile(
            rf"(?P<cargo>{cargo_pattern})(?P<tail>[^.\n;:|]{{0,120}}?)(?P<amount>{CAPACITY_AMOUNT_PATTERN})",
            flags=re.IGNORECASE,
        )
        for match in pattern.finditer(source):
            quote = extract_cargo_capacity_context(source, match.start(), match.end())
            if not quote:
                continue
            raw_value = f"{cargo_label} - {match.group('amount').strip()}"
            key = normalize_project_title_for_compare(raw_value)
            if key in seen:
                continue
            if is_noise_cargo_capacity_context(quote):
                continue
            seen.add(key)
            rows.append((raw_value, quote))
    return rows


CAPACITY_AMOUNT_PATTERN = (
    r"\d+(?:[\s\u00a0]\d{3})*(?:[,.]\d+)?\s*"
    r"(?:млн\.?|тыс\.?|тысяч)?\s*"
    r"(?:teu|дфэ|контейнер(?:ов)?|шт(?:\.|ук)?|т\.?/?год|тонн(?:а|ы|н)?(?:\s+в\s+год)?|т(?:\s+в\s+год)?)"
)

CARGO_CAPACITY_LABEL_PATTERNS = (
    (r"семен\w+\s+масличн\w+\s+культур", "семена масличных культур"),
    (r"подсолнечник\w*", "подсолнечник"),
    (r"зерн\w+", "зерновые грузы"),
    (r"масличн\w+\s+культур", "масличные культуры"),
    (r"зернобобов\w+", "зернобобовые культуры"),
    (r"стандартизированн\w+\s+контейнер\w*", "стандартизированные контейнеры"),
    (r"контейнер\w+|teu|дфэ", "контейнеры"),
    (r"металлопродукц\w*", "металлопродукция"),
    (r"железобетон\w+\s+издел\w*", "железобетонные изделия"),
    (r"генеральн\w+\s+груз\w*", "генеральные грузы"),
    (r"насыпн\w+\s+груз\w*", "насыпные грузы"),
    (r"наливн\w+\s+груз\w*", "наливные грузы"),
    (r"сух\w+\s+груз\w*", "сухие грузы"),
    (r"инертн\w+\s+(?:материал\w*|груз\w*)", "инертные грузы"),
    (r"нефтепродукт\w*", "нефтепродукты"),
    (r"мазут\w*", "мазут"),
    (r"топлив\w+\s+судов\w+\s+маловязк\w+|(?:\bтсм\b|\bmgo\b)", "топливо судовое маловязкое (MGO)"),
    (r"угол[ьяь]|уголь", "уголь"),
    (r"минеральн\w+\s+удобрен\w*", "минеральные удобрения"),
    (r"удобрен\w*", "удобрения"),
    (r"цемент\w*", "цемент"),
    (r"шлак\w*", "шлак"),
    (r"гипс\w*", "гипс"),
    (r"щеб[её]н\w*", "щебень"),
    (r"песок|песк\w+", "песок"),
    (r"растительн\w+\s+мас\w*", "растительные масла"),
    (r"шрот\w*", "шрот"),
    (r"жмых\w*", "жмых"),
    (r"руд[аы]|рудн\w+\s+груз\w*", "руды"),
    (r"клинкер\w*", "клинкер"),
    (r"сер[аы]", "сера"),
)


def has_annual_capacity_unit(text: str) -> bool:
    return bool(
        re.search(
            r"(?:т\.?\s*/?\s*год|тонн(?:а|ы|н)?\s+в\s+год|teu\s*/?\s*год|дфэ\s*/?\s*год|контейнер(?:ов)?\s+в\s+год)",
            text,
            flags=re.IGNORECASE,
        )
    )


def extract_cargo_capacity_context(source: str, start: int, end: int) -> str:
    left = max(
        source.rfind("\n", 0, start),
        source.rfind(";", 0, start),
        source.rfind(".", 0, start),
    )
    right_candidates = [idx for idx in (source.find("\n", end), source.find(";", end), source.find(".", end)) if idx >= 0]
    right = min(right_candidates) if right_candidates else min(len(source), end + 180)
    row = source[left + 1 : right].strip(" .;:-\n\t")
    prefix_start = max(0, start - 220)
    prefix = source[prefix_start:start]
    if any(marker in normalize_project_title_for_compare(prefix) for marker in ("грузооборот", "производственная программа", "номенклатура груз", "по видам груз")):
        prefix = extract_compact_quote(source, max(0, start - 140), max_chars=180)
        if prefix and row not in prefix:
            row = f"{prefix}. {row}"
    return re.sub(r"\s+", " ", row).strip(" .;:-")


def is_noise_cargo_capacity_context(quote: str) -> bool:
    normalized = normalize_project_title_for_compare(quote)
    noise = (
        "строительные материалы",
        "отход",
        "выброс",
        "сброс",
        "компрессор",
        "насос",
        "кран",
        "емкость склада",
        "вместимость склада",
        "резервуар",
    )
    return any(marker in normalized for marker in noise)


def append_port_title_fallbacks(
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    project_name_candidates,
) -> None:
    existing_keys = {
        port_identity_key(str(value.normalized_value))
        for value in values_by_field.get("port", [])
        if value.validation_status == "valid" and value.normalized_value
    }
    metadata_source_id = first_existing_card_source_id(values_by_field, ("port", "project_name", "object_location"))
    if not metadata_source_id:
        return
    for candidate in project_name_candidates:
        extracted = extract_ports_from_candidate_text(candidate.text)
        for raw_port, quote in extracted:
            normalized = normalize_port_value(raw_port, quote)
            if not normalized:
                continue
            normalized_key = port_identity_key(normalized)
            if normalized_key in existing_keys:
                continue
            existing_keys.add(normalized_key)
            values_by_field.setdefault("port", []).append(
                ValidatedExtractionValue(
                    field_or_topic="port",
                    source_id=candidate.source_id,
                    quote=quote,
                    raw_value=raw_port,
                    normalized_value=normalized,
                    confidence="medium",
                    validation_status="valid",
                    validation_errors=[],
                )
            )


def append_port_metadata_fallbacks(
    conn: sqlite3.Connection,
    announcement_id: int,
    values_by_field: dict[str, list[ValidatedExtractionValue]],
) -> None:
    existing_keys = {
        port_identity_key(str(value.normalized_value))
        for value in values_by_field.get("port", [])
        if value.validation_status == "valid" and value.normalized_value
    }
    metadata_source_id = first_existing_card_source_id(values_by_field, ("port", "project_name", "object_location"))
    if not metadata_source_id:
        return
    title_candidates = load_site_metadata_texts(conn, announcement_id)
    metadata_ports: list[tuple[str, str]] = []
    seen_metadata: set[str] = set()
    known_port_by_key = {canonical_key(port): port for port in load_port_list() if canonical_key(port)}
    for title in title_candidates:
        extracted_ports = extract_ports_from_candidate_text(title)
        title_key = normalize_port_text_for_match(title)
        if "морских портов" in title_key or "акватории морских портов" in title_key:
            quote = " ".join(str(title or "").split())
            known_ports = [
                (canonical, quote)
                for canonical in load_port_list()
                if canonical_key(canonical) and canonical_key(canonical) in title_key
            ]
            extracted_ports.extend(known_ports)
        if len(extracted_ports) < 2:
            continue
        for raw_port, quote in extracted_ports:
            normalized = known_port_by_key.get(canonical_key(str(raw_port or ""))) or normalize_port_value(raw_port, quote)
            if not normalized:
                continue
            key = port_identity_key(normalized)
            if key in seen_metadata:
                continue
            seen_metadata.add(key)
            metadata_ports.append((normalized, quote))
    if len(metadata_ports) < 2:
        return
    for raw_port, quote in metadata_ports:
        normalized = known_port_by_key.get(canonical_key(str(raw_port or ""))) or normalize_port_value(raw_port, quote)
        if not normalized:
            continue
        normalized_key = port_identity_key(normalized)
        if normalized_key in existing_keys:
            continue
        existing_keys.add(normalized_key)
        values_by_field.setdefault("port", []).append(
            ValidatedExtractionValue(
                field_or_topic="port",
                source_id=metadata_source_id,
                quote=quote,
                raw_value=raw_port,
                normalized_value=normalized,
                confidence="medium",
                validation_status="valid",
                validation_errors=[],
            )
        )


def first_existing_card_source_id(
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    fields: tuple[str, ...],
) -> str | None:
    for field in fields:
        for value in values_by_field.get(field, []):
            if value.validation_status == "valid" and value.source_id:
                return value.source_id
    return None


def extract_ports_from_candidate_text(text: str) -> list[tuple[str, str]]:
    extracted = extract_ports_from_multi_port_title(text)
    seen = {port_identity_key(port) for port, _quote in extracted}
    quote = extract_port_quote_from_text(text)
    for match in extract_canonical_ports(text):
        key = port_identity_key(match.canonical)
        if key in seen:
            continue
        seen.add(key)
        extracted.append((match.canonical, quote or match.canonical))
    return extracted


def load_site_metadata_texts(conn: sqlite3.Connection, announcement_id: int) -> list[str]:
    row = conn.execute(
        """
        SELECT
            a.title AS announcement_title,
            md.materials_match_title AS materials_match_title,
            md.activity_name AS activity_name,
            md.material_identity_expected_title AS expected_title
        FROM announcements a
        LEFT JOIN monitoring_details md ON md.announcement_id = a.id
        WHERE a.id = ?
        """,
        (int(announcement_id),),
    ).fetchone()
    if row is None:
        return []
    values: list[str] = []
    seen: set[str] = set()
    for field in ("materials_match_title", "activity_name", "announcement_title", "expected_title"):
        text = " ".join(str(row[field] or "").split()).strip()
        key = normalize_project_title_for_compare(text)
        if not text or key in seen:
            continue
        seen.add(key)
        values.append(text)
    return values


def load_site_customer_texts(conn: sqlite3.Connection, announcement_id: int) -> list[str]:
    row = conn.execute(
        """
        SELECT
            a.customer AS announcement_customer,
            md.customer_details AS customer_details,
            md.customer_details_candidate AS customer_details_candidate
        FROM announcements a
        LEFT JOIN monitoring_details md ON md.announcement_id = a.id
        WHERE a.id = ?
        """,
        (int(announcement_id),),
    ).fetchone()
    if row is None:
        return []
    values: list[str] = []
    seen: set[str] = set()
    for field in ("customer_details", "announcement_customer", "customer_details_candidate"):
        text = " ".join(str(row[field] or "").split()).strip()
        key = normalize_project_title_for_compare(text)
        if not text or key in seen:
            continue
        seen.add(key)
        values.append(text)
    return values


def extract_port_quote_from_text(text: str) -> str | None:
    quote = find_supporting_quote_for_field("port", None, text)
    if quote:
        return quote
    source = " ".join(str(text or "").split())
    return source[:420] if source else None


def extract_ports_from_multi_port_title(text: str) -> list[tuple[str, str]]:
    source = str(text or "")
    source = re.sub(r"САНКТ-\s+ПЕТЕРБУРГ", "САНКТ-ПЕТЕРБУРГ", source, flags=re.IGNORECASE)
    match = re.search(
        r"морских\s+портов\s*(?::|[-–—])?\s*(.+?)(?=\s+в\s+20\d{2}|Раздел|Часть|Том|Заказчик|\n\n|$)",
        source,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if not match:
        return []
    quote = " ".join(match.group(0).split())
    ports_part = re.sub(r"\s+и\s+", ", ", match.group(1), flags=re.IGNORECASE)
    result: list[tuple[str, str]] = []
    for item in ports_part.split(","):
        name = " ".join(item.split()).strip(" .;:-")
        if not name:
            continue
        result.append((name, quote))
    return result


def port_identity_key(value: str) -> str:
    return re.sub(r"[^a-zа-яё0-9]+", "", value.lower().replace("ё", "е"))


def fallback_answer_topic(topic: str, candidates) -> ValidatedExtractionValue | None:
    for candidate in candidates:
        quote = find_answer_topic_quote(topic, candidate.text)
        if not quote:
            continue
        return ValidatedExtractionValue(
            field_or_topic=topic,
            source_id=candidate.source_id,
            quote=quote,
            raw_value=make_answer_value_from_quote(quote),
            normalized_value=make_answer_value_from_quote(quote),
            confidence="medium",
            validation_status="valid",
            validation_errors=[],
        )
    return None


def find_answer_topic_quote(topic: str, text: str) -> str | None:
    if topic == "dredging":
        strong_markers = (
            "проектируемые работы относятся",
            "производство дноуглубления",
            "ремонтные дноуглубительные работы",
            "необходимо выполнение дноуглубительных работ",
            "дноуглубительные работы не треб",
            "дноуглубительные работы не предусмотр",
            "дноуглубительные работы не предусматри",
            "поддержанию проектных глубин",
            "поддержание проектных глубин",
            "подлежащих дноуглублению",
            "общая площадь акваторий",
            "извлекаемый грунт",
        )
        lines = [line.strip(" ;:-\t") for line in str(text or "").splitlines()]
        for index, line in enumerate(lines):
            normalized = line.lower().replace("ё", "е")
            if any(marker in normalized for marker in strong_markers):
                quote = extend_line_with_following_lines(lines, index)
                if not answer_quote_is_noise(topic, quote, text):
                    return quote
        return None
    for line in str(text or "").splitlines():
        line = line.strip(" ;:-\t")
        if answer_quote_is_relevant(topic, line) and not answer_quote_is_noise(topic, line, text):
            return line
    return None


def extend_line_with_following_lines(lines: list[str], index: int, *, max_chars: int = 260) -> str:
    quote = lines[index].strip(" ;:-\t")
    cursor = index + 1
    while quote and cursor < len(lines) and len(quote) < max_chars and not re.search(r"[.!?)]\s*$", quote):
        next_line = lines[cursor].strip(" ;:-\t")
        cursor += 1
        if not next_line:
            continue
        quote = f"{quote} {next_line}".strip()
    if len(quote) > max_chars:
        quote = quote[: max_chars - 1].rstrip() + "..."
    return quote


def clear_m7_v2_validation_errors(conn: sqlite3.Connection, announcement_id: int) -> None:
    conn.execute("DELETE FROM validation_errors WHERE announcement_id = ?", (int(announcement_id),))


def write_llm_status_diagnostic(
    conn: sqlite3.Connection,
    announcement_id: int,
    result: LlmExtractionResult,
) -> None:
    if result.response_status == "ok":
        return
    if result.response_status in {"disabled"}:
        return
    now = datetime.now(UTC).isoformat()
    field = result.field_or_topic if result.cache_scope == "card_field" else None
    topic = result.field_or_topic if result.cache_scope == "answer_topic" else None
    message = result.error_message or result.empty_diagnostic or result.response_status
    error_type = f"llm_{result.response_status}"
    payload = {
        "cache_scope": result.cache_scope,
        "field_or_topic": result.field_or_topic,
        "request_hash": result.request_hash,
        "response_status": result.response_status,
        "error_message": result.error_message,
        "empty_diagnostic": result.empty_diagnostic,
        "from_cache": result.from_cache,
    }
    conn.execute(
        """
        INSERT INTO validation_errors (
            announcement_id, field, topic, error_type, error_message,
            payload_json, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            int(announcement_id),
            field,
            topic,
            error_type,
            message,
            json.dumps(payload, ensure_ascii=False, sort_keys=True),
            now,
        ),
    )


def llm_result_value_count(result: LlmExtractionResult) -> int:
    payload = result.response_json if isinstance(result.response_json, dict) else {}
    values = payload.get("values")
    return len(values) if isinstance(values, list) else 0


def select_announcement_ids_with_source_chunks(
    conn: sqlite3.Connection,
    *,
    chunking_profile: str | None = None,
) -> list[int]:
    profile_clause = ""
    params: list[object] = []
    if chunking_profile:
        profile_clause = "WHERE IFNULL(chunking_profile, 'legacy_v1') = ?"
        params.append(chunking_profile)
    return [
        int(row[0])
        for row in conn.execute(
            f"""
            SELECT announcement_id
            FROM source_chunks
            {profile_clause}
            GROUP BY announcement_id
            ORDER BY announcement_id
            """,
            params,
        ).fetchall()
    ]


def account_llm_status(stats: M7V2PipelineStats, status: str) -> None:
    if status == "ok":
        stats.llm_ok += 1
    elif status == "disabled":
        stats.llm_disabled += 1
    elif status == "cache_miss":
        stats.llm_cache_miss += 1
    else:
        stats.llm_invalid_or_error += 1
