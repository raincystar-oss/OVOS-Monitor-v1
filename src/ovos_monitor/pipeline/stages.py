from __future__ import annotations

import logging
import json
import sqlite3
import subprocess
import sys
from datetime import UTC, datetime
from dataclasses import dataclass, field
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from ovos_monitor.core.config import AppConfig
from ovos_monitor.core.metrics import RunMetrics
from ovos_monitor.db import (
    AnnouncementForUpsert,
    connect_sqlite,
    load_announcement_index,
    preview_announcement_state,
    remember_announcement,
    upsert_announcement,
)
from ovos_monitor.pipeline.detail_parser import parse_details_for_included
from ovos_monitor.pipeline.document_pipeline import run_document_pipeline
from ovos_monitor.pipeline.downloader import run_download_cycle
from ovos_monitor.pipeline.indexer import run_indexing
from ovos_monitor.pipeline.list_crawler import crawl_announcements
from ovos_monitor.pipeline.m7_v2_pipeline import run_m7_v2_pipeline
from ovos_monitor.pipeline.rule_filter import apply_rule_filter
from ovos_monitor.pipeline.source_chunk_generation import run_source_chunk_generation
from ovos_monitor.pipeline.source_chunk_indexer import run_source_chunk_indexing
from ovos_monitor.pipeline.yandex_agent import YandexAgentRunStats, run_yandex_agent, select_yandex_candidates

LOGGER = logging.getLogger(__name__)


@dataclass
class StageResult:
    name: str
    ok: bool = True
    counters: dict[str, int] = field(default_factory=dict)
    details: str = ""


def run_m1_list_crawler(conn: sqlite3.Connection, cfg: AppConfig, metrics: RunMetrics) -> StageResult:
    announcement_index = load_announcement_index(conn)
    crawl_mode = cfg.schedule.crawl_mode.strip().lower()
    if crawl_mode == "incremental":
        metrics.inc("crawl_mode_incremental", 1)
    else:
        metrics.inc("crawl_mode_full", 1)

    def to_upsert_item(item) -> AnnouncementForUpsert:
        return AnnouncementForUpsert(
            source_name=item.source_name,
            post_url=item.post_url,
            title=item.title,
            published_at=item.published_at,
            region=item.region,
            customer=item.customer,
        )

    announcements, crawl_stats = crawl_announcements(
        cfg,
        crawl_mode=crawl_mode,
        always_scan_pages=cfg.schedule.crawl_always_scan_pages,
        stop_after_known_pages=cfg.schedule.crawl_stop_after_known_pages,
        classify_item=lambda item: preview_announcement_state(announcement_index, to_upsert_item(item)),
        remember_item=lambda item: remember_announcement(announcement_index, to_upsert_item(item)),
    )
    metrics.inc("crawl_pages_scanned", crawl_stats["pages_scanned"])
    metrics.inc("crawl_failed_pages", crawl_stats["pages_failed"])
    metrics.inc("crawl_records_parsed", crawl_stats["records_parsed"])
    metrics.inc("crawl_record_failed", crawl_stats["records_failed"])
    metrics.inc("crawl_known_only_pages", crawl_stats["known_only_pages"])
    metrics.inc("crawl_early_stop_triggered", crawl_stats["early_stop_triggered"])
    metrics.inc("crawl_total", len(announcements))

    seen_at = datetime.now(UTC).isoformat()
    new_count = 0
    updated_count = 0
    unchanged_count = 0

    for item in announcements:
        try:
            state = upsert_announcement(
                conn,
                AnnouncementForUpsert(
                    source_name=item.source_name,
                    post_url=item.post_url,
                    title=item.title,
                    published_at=item.published_at,
                    region=item.region,
                    customer=item.customer,
                ),
                seen_at=seen_at,
            )
        except Exception:
            LOGGER.exception("Failed to store announcement: %s", item.post_url)
            metrics.inc("crawl_store_failed", 1)
            continue

        if state == "new":
            new_count += 1
        elif state == "updated":
            updated_count += 1
        else:
            unchanged_count += 1

    conn.commit()
    metrics.inc("crawl_new", new_count)
    metrics.inc("crawl_updated", updated_count)
    metrics.inc("crawl_unchanged", unchanged_count)
    LOGGER.info(
        "M1 complete: total=%s new=%s updated=%s unchanged=%s",
        len(announcements),
        new_count,
        updated_count,
        unchanged_count,
    )
    return StageResult(
        name="m1_list_crawler",
        details=f"Parsed={len(announcements)} new={new_count} updated={updated_count}",
        counters={
            "new": new_count,
            "updated": updated_count,
            "unchanged": unchanged_count,
            "known_only_pages": int(crawl_stats["known_only_pages"]),
            "early_stop_triggered": int(crawl_stats["early_stop_triggered"]),
        },
    )


def run_m2_state_store(conn: sqlite3.Connection, cfg: AppConfig, metrics: RunMetrics) -> StageResult:
    del cfg
    total = conn.execute("SELECT COUNT(*) AS cnt FROM announcements").fetchone()["cnt"]
    included = conn.execute(
        "SELECT COUNT(*) AS cnt FROM announcements WHERE include_flag = 1"
    ).fetchone()["cnt"]
    metrics.inc("state_store_ready", 1)
    metrics.inc("announcements_total", int(total))
    metrics.inc("announcements_included", int(included))
    LOGGER.info("M2 state store: announcements_total=%s include_flag_true=%s", total, included)
    return StageResult(
        name="m2_state_store",
        details=f"announcements_total={total} include_flag_true={included}",
        counters={"announcements_total": int(total), "announcements_included": int(included)},
    )


def run_m3_rule_filter(conn: sqlite3.Connection, cfg: AppConfig, metrics: RunMetrics) -> StageResult:
    stats = apply_rule_filter(
        conn,
        cfg.filters,
        use_lemmas=cfg.document_rules.enable_lemmatization,
    )
    metrics.inc("filter_total", stats.total)
    metrics.inc("filter_included", stats.included)
    metrics.inc("filter_excluded", stats.excluded)
    metrics.inc("filter_include_keyword_hits", stats.include_keyword_hits)
    metrics.inc("filter_exclude_keyword_hits", stats.exclude_keyword_hits)
    metrics.inc("filter_whitelist_hits", stats.whitelist_hits)
    metrics.inc("filter_blacklist_hits", stats.blacklist_hits)
    metrics.inc("filter_region_include_hits", stats.region_include_hits)
    metrics.inc("filter_region_exclude_hits", stats.region_exclude_hits)
    metrics.inc("filter_region_limited_rejected", stats.region_limited_rejected)
    metrics.inc("filter_out_of_date_range", stats.out_of_date_range)
    metrics.inc("filter_missing_required_include_signal", stats.missing_required_include_signal)
    LOGGER.info(
        "M3 complete: total=%s included=%s excluded=%s",
        stats.total,
        stats.included,
        stats.excluded,
    )
    return StageResult(
        name="m3_rule_filter",
        details=f"included={stats.included} excluded={stats.excluded}",
        counters={
            "total": stats.total,
            "included": stats.included,
            "excluded": stats.excluded,
        },
    )


def run_m4_detail_parser(conn: sqlite3.Connection, cfg: AppConfig, metrics: RunMetrics) -> StageResult:
    stats = parse_details_for_included(conn, cfg)
    metrics.inc("detail_selected", stats.total_selected)
    metrics.inc("detail_parse_success", stats.success)
    metrics.inc("detail_parse_failed", stats.failed)
    metrics.inc("detail_inserted", stats.inserted)
    metrics.inc("detail_updated", stats.updated)
    metrics.inc("detail_materials_url_found", stats.materials_url_found)
    metrics.inc("detail_source_url_found", stats.source_url_found)
    metrics.inc("detail_field_coverage_hits", stats.field_coverage_hits)
    metrics.inc("fallback_attempted", stats.fallback_attempted)
    metrics.inc("fallback_candidates_found", stats.fallback_candidates_found)
    metrics.inc("fallback_admin_hits", stats.fallback_admin_hits)
    metrics.inc("fallback_executor_hits", stats.fallback_executor_hits)
    metrics.inc("fallback_customer_hits", stats.fallback_customer_hits)
    metrics.inc("detail_llm_fallback_attempted", stats.llm_fallback_attempted)
    metrics.inc("detail_llm_fallback_applied", stats.llm_fallback_applied)
    metrics.inc("detail_llm_fallback_errors", stats.llm_fallback_errors)
    LOGGER.info(
        "M4 complete: selected=%s success=%s failed=%s materials_url=%s llm_attempted=%s llm_applied=%s llm_errors=%s",
        stats.total_selected,
        stats.success,
        stats.failed,
        stats.materials_url_found,
        stats.llm_fallback_attempted,
        stats.llm_fallback_applied,
        stats.llm_fallback_errors,
    )
    return StageResult(
        name="m4_detail_parser",
        details=f"selected={stats.total_selected} success={stats.success} failed={stats.failed}",
        counters={
            "selected": stats.total_selected,
            "success": stats.success,
            "failed": stats.failed,
        },
    )


def run_m5_m6_downloads(conn: sqlite3.Connection, cfg: AppConfig, metrics: RunMetrics) -> StageResult:
    if cfg.download.yandex_parallel_enabled and cfg.download.yandex_browser_enabled:
        stats, yandex_stats = run_parallel_download_cycle(cfg)
        metrics.inc("download_yandex_candidates_total", yandex_stats.candidates_total)
        metrics.inc("download_yandex_attempts", yandex_stats.assets_total)
        metrics.inc("download_yandex_success", yandex_stats.success)
        metrics.inc("download_yandex_captcha_blocked", yandex_stats.captcha_blocked)
        metrics.inc("download_yandex_source_unavailable", yandex_stats.source_unavailable)
        metrics.inc("download_yandex_failed", yandex_stats.failed)
        metrics.inc("download_yandex_files_saved", yandex_stats.files_saved)
        metrics.inc("download_yandex_bytes_total", yandex_stats.bytes_downloaded)
        metrics.inc("download_yandex_duplicate_announcements_closed", yandex_stats.duplicate_announcements_closed)
        LOGGER.info(
            "M5/M6 Yandex worker: candidates=%s attempts=%s success=%s captcha_blocked=%s source_unavailable=%s failed=%s files=%s duplicates_closed=%s",
            yandex_stats.candidates_total,
            yandex_stats.assets_total,
            yandex_stats.success,
            yandex_stats.captcha_blocked,
            yandex_stats.source_unavailable,
            yandex_stats.failed,
            yandex_stats.files_saved,
            yandex_stats.duplicate_announcements_closed,
        )
    else:
        stats = run_download_cycle(conn, cfg)
    metrics.inc("download_candidates_total", stats.candidates_total)
    metrics.inc("download_attempts", stats.attempts)
    metrics.inc("download_success", stats.success)
    metrics.inc("download_failed", stats.failed)
    metrics.inc("download_source_unavailable", stats.source_unavailable)
    metrics.inc("download_pending", stats.pending)
    metrics.inc("download_retries_scheduled", stats.retries_scheduled)
    metrics.inc("download_files_saved", stats.files_saved)
    metrics.inc("download_archives_extracted", stats.archives_extracted)
    metrics.inc("download_bytes_total", stats.bytes_downloaded)
    metrics.inc("download_duplicate_announcements_closed", stats.duplicate_announcements_closed)
    metrics.inc("download_due_event", stats.due_event)
    metrics.inc("download_due_periodic", stats.due_periodic)
    metrics.inc("download_validation_failures_total", stats.validation_failures_total)
    metrics.inc("download_validation_empty_file", stats.validation_empty_file)
    metrics.inc("download_validation_content_length_mismatch", stats.validation_content_length_mismatch)
    metrics.inc("download_validation_html_payload", stats.validation_html_payload)
    metrics.inc("download_validation_bad_zip", stats.validation_bad_zip)
    metrics.inc("download_validation_bad_pdf", stats.validation_bad_pdf)
    metrics.inc("download_validation_other", stats.validation_other)
    LOGGER.info(
        "M5/M6 complete: candidates=%s attempts=%s success=%s pending=%s source_unavailable=%s failed=%s files=%s duplicates_closed=%s validation_total=%s empty=%s content_length=%s html=%s bad_zip=%s bad_pdf=%s other=%s",
        stats.candidates_total,
        stats.attempts,
        stats.success,
        stats.pending,
        stats.source_unavailable,
        stats.failed,
        stats.files_saved,
        stats.duplicate_announcements_closed,
        stats.validation_failures_total,
        stats.validation_empty_file,
        stats.validation_content_length_mismatch,
        stats.validation_html_payload,
        stats.validation_bad_zip,
        stats.validation_bad_pdf,
        stats.validation_other,
    )
    return StageResult(
        name="m5_m6_downloads",
        details=f"attempts={stats.attempts} success={stats.success} pending={stats.pending} source_unavailable={stats.source_unavailable} failed={stats.failed} duplicates_closed={stats.duplicate_announcements_closed}",
        counters={
            "attempts": stats.attempts,
            "success": stats.success,
            "pending": stats.pending,
            "source_unavailable": stats.source_unavailable,
            "failed": stats.failed,
            "files_saved": stats.files_saved,
            "duplicate_announcements_closed": stats.duplicate_announcements_closed,
        },
    )


def run_parallel_download_cycle(cfg: AppConfig):
    expected_yandex_candidates = _count_pending_yandex_candidates(cfg)
    with ThreadPoolExecutor(max_workers=1) as executor:
        normal_future = executor.submit(_run_standard_download_worker, cfg)
        yandex_process = _start_yandex_download_worker_subprocess(cfg)
        standard_stats = normal_future.result()
        yandex_stats = _collect_yandex_download_worker_subprocess(
            yandex_process,
            expected_candidates=expected_yandex_candidates,
            fail_on_error=cfg.download.yandex_worker_fail_on_error,
        )
    return merge_download_stats(standard_stats, yandex_stats), yandex_stats


def _run_standard_download_worker(cfg: AppConfig):
    conn = connect_sqlite(cfg.paths.sqlite_path)
    try:
        return run_download_cycle(conn, cfg, include_yandex=False)
    finally:
        conn.close()


def _run_yandex_download_worker(cfg: AppConfig):
    conn = connect_sqlite(cfg.paths.sqlite_path)
    try:
        return run_yandex_agent(
            conn,
            cfg,
            limit=cfg.download.yandex_max_candidates_per_run,
            pending_only=True,
            results_path="data/logs/yandex_parallel_results.jsonl",
        )
    finally:
        conn.close()


def _start_yandex_download_worker_subprocess(cfg: AppConfig) -> subprocess.Popen[str]:
    config_path = cfg.config_path or "config/config.yaml"
    root_dir = Path(__file__).resolve().parents[3]
    script_path = root_dir / "scripts" / "run_yandex_user_browser_agent.py"
    command = [
        sys.executable,
        str(script_path),
        "--config",
        config_path,
        "--limit",
        str(cfg.download.yandex_max_candidates_per_run),
        "--results-path",
        "data/logs/yandex_parallel_results.jsonl",
    ]
    if cfg.download.yandex_browser_cdp_url:
        command.extend(["--cdp-url", str(cfg.download.yandex_browser_cdp_url)])
    return subprocess.Popen(
        command,
        cwd=root_dir,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
    )


def _collect_yandex_download_worker_subprocess(
    process: subprocess.Popen[str],
    *,
    expected_candidates: int,
    fail_on_error: bool,
) -> YandexAgentRunStats:
    stdout, stderr = process.communicate()
    if stderr.strip():
        LOGGER.info("Yandex worker stderr: %s", stderr.strip())
    if process.returncode != 0:
        LOGGER.error("Yandex worker subprocess failed: returncode=%s", process.returncode)
        if expected_candidates > 0 and fail_on_error:
            reason = stderr.strip() or stdout.strip() or "unknown worker error"
            raise RuntimeError(
                f"Yandex worker failed with pending candidates={expected_candidates}: {reason}"
            )
        return YandexAgentRunStats()
    payload = _extract_last_json_line(stdout)
    if payload is None:
        LOGGER.error("Yandex worker subprocess returned no JSON summary")
        if expected_candidates > 0 and fail_on_error:
            raise RuntimeError(
                f"Yandex worker returned no JSON summary with pending candidates={expected_candidates}"
            )
        return YandexAgentRunStats()
    return YandexAgentRunStats(
        candidates_total=int(payload.get("candidates_total", 0)),
        assets_total=int(payload.get("assets_total", 0)),
        success=int(payload.get("success", 0)),
        captcha_blocked=int(payload.get("captcha_blocked", 0)),
        source_unavailable=int(payload.get("source_unavailable", 0)),
        failed=int(payload.get("failed", 0)),
        files_saved=int(payload.get("files_saved", 0)),
        bytes_downloaded=int(payload.get("bytes_downloaded", 0)),
        duplicate_announcements_closed=int(payload.get("duplicate_announcements_closed", 0)),
    )


def _extract_last_json_line(stdout: str) -> dict | None:
    for line in reversed(stdout.splitlines()):
        candidate = line.strip()
        if not candidate:
            continue
        try:
            payload = json.loads(candidate)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict):
            return payload
    return None


def merge_download_stats(standard_stats, yandex_stats: YandexAgentRunStats):
    standard_stats.candidates_total += yandex_stats.candidates_total
    standard_stats.attempts += yandex_stats.assets_total
    standard_stats.success += yandex_stats.success
    standard_stats.pending += yandex_stats.captcha_blocked
    standard_stats.failed += yandex_stats.failed
    standard_stats.files_saved += yandex_stats.files_saved
    standard_stats.bytes_downloaded += yandex_stats.bytes_downloaded
    standard_stats.retries_scheduled += yandex_stats.captcha_blocked
    standard_stats.duplicate_announcements_closed += yandex_stats.duplicate_announcements_closed
    return standard_stats


def _count_pending_yandex_candidates(cfg: AppConfig) -> int:
    conn = connect_sqlite(cfg.paths.sqlite_path)
    try:
        conn.row_factory = sqlite3.Row
        candidates = select_yandex_candidates(
            conn,
            cfg,
            limit=cfg.download.yandex_max_candidates_per_run,
            pending_only=True,
        )
        return len(candidates)
    finally:
        conn.close()


def run_m7_document_pipeline(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    metrics: RunMetrics,
    *,
    announcement_ids: list[int] | None = None,
    cache_only: bool = False,
    max_files: int | None = None,
    reprocess: bool = False,
) -> StageResult:
    stats = run_document_pipeline(
        conn,
        cfg,
        announcement_ids=announcement_ids,
        cache_only=cache_only,
        max_files=max_files,
        reprocess=reprocess,
    )
    metrics.inc("files_discovered_from_disk", stats.discovered_from_disk)
    metrics.inc("files_total", stats.files_total)
    metrics.inc("files_processed", stats.files_processed)
    metrics.inc("files_kept", stats.files_kept)
    metrics.inc("files_excluded_lt3pages", stats.files_excluded_lt3pages)
    metrics.inc("files_excluded_semantic", stats.files_excluded_semantic)
    metrics.inc("files_missing", stats.files_missing)
    metrics.inc("llm_scoring_calls", stats.llm_scoring_calls)
    metrics.inc("llm_scoring_errors", stats.llm_scoring_errors)
    metrics.inc("files_relevant_saved", stats.relevant_saved)
    LOGGER.info(
        "M7 complete: total=%s processed=%s kept=%s excluded=%s",
        stats.files_total,
        stats.files_processed,
        stats.files_kept,
        stats.files_excluded_lt3pages + stats.files_excluded_semantic,
    )
    return StageResult(
        name="m7_document_pipeline",
        details=f"processed={stats.files_processed} kept={stats.files_kept}",
        counters={
            "processed": stats.files_processed,
            "kept": stats.files_kept,
            "excluded_lt3": stats.files_excluded_lt3pages,
            "excluded_semantic": stats.files_excluded_semantic,
        },
    )


def run_m8_indexer(conn: sqlite3.Connection, cfg: AppConfig, metrics: RunMetrics) -> StageResult:
    stats = run_indexing(conn, cfg)
    metrics.inc("index_files_selected", stats.files_selected)
    metrics.inc("index_success", stats.files_indexed)
    metrics.inc("index_failed", stats.files_failed)
    metrics.inc("index_chunks_total", stats.chunks_total)
    metrics.inc("index_chunks_indexed", stats.chunks_indexed)
    metrics.inc("index_chunks_failed", stats.chunks_failed)
    metrics.inc("embedding_calls", stats.embedding_calls)
    metrics.inc("embedding_errors", stats.embedding_errors)
    metrics.inc("weaviate_errors", stats.weaviate_errors)
    LOGGER.info(
        "M8 complete: files_selected=%s files_indexed=%s files_failed=%s chunks=%s",
        stats.files_selected,
        stats.files_indexed,
        stats.files_failed,
        stats.chunks_total,
    )
    return StageResult(
        name="m8_indexer",
        details=f"files_indexed={stats.files_indexed} files_failed={stats.files_failed}",
        counters={
            "files_selected": stats.files_selected,
            "files_indexed": stats.files_indexed,
            "files_failed": stats.files_failed,
            "chunks_total": stats.chunks_total,
        },
    )


def run_m7_source_chunk_indexer(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    metrics: RunMetrics,
    *,
    announcement_ids: list[int] | None = None,
    limit: int | None = None,
    force: bool = False,
) -> StageResult:
    stats = run_source_chunk_indexing(
        conn,
        cfg,
        announcement_ids=announcement_ids,
        limit=limit,
        force=force,
    )
    metrics.inc("m7_source_chunks_selected", stats.source_chunks_selected)
    metrics.inc("m7_source_chunks_indexed", stats.source_chunks_indexed)
    metrics.inc("m7_source_chunks_failed", stats.source_chunks_failed)
    metrics.inc("m7_source_chunk_embedding_calls", stats.embedding_calls)
    metrics.inc("m7_source_chunk_embedding_errors", stats.embedding_errors)
    metrics.inc("m7_source_chunk_weaviate_errors", stats.weaviate_errors)
    LOGGER.info(
        "M7 SourceChunk index complete: selected=%s indexed=%s failed=%s",
        stats.source_chunks_selected,
        stats.source_chunks_indexed,
        stats.source_chunks_failed,
    )
    return StageResult(
        name="m7_source_chunk_indexer",
        details=f"source_chunks_indexed={stats.source_chunks_indexed} source_chunks_failed={stats.source_chunks_failed}",
        counters={
            "source_chunks_selected": stats.source_chunks_selected,
            "source_chunks_indexed": stats.source_chunks_indexed,
            "source_chunks_failed": stats.source_chunks_failed,
        },
    )


def run_m7_v2_source_chunk_generation(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    metrics: RunMetrics,
    *,
    announcement_ids: list[int] | None = None,
    max_cases: int | None = None,
) -> StageResult:
    stats = run_source_chunk_generation(
        conn,
        cfg,
        announcement_ids=announcement_ids,
        max_cases=max_cases,
    )
    metrics.inc("m7_v2_chunk_announcements_selected", stats.announcements_selected)
    metrics.inc("m7_v2_chunk_document_texts_selected", stats.document_texts_selected)
    metrics.inc("m7_v2_chunk_document_texts_processed", stats.document_texts_processed)
    metrics.inc("m7_v2_chunk_document_texts_skipped", stats.document_texts_skipped)
    metrics.inc("m7_v2_chunks_written", stats.chunks_written)
    metrics.inc("m7_v2_material_identity_matched", stats.material_identity_matched)
    metrics.inc("m7_v2_material_identity_weak_match", stats.material_identity_weak_match)
    metrics.inc("m7_v2_material_identity_mismatch", stats.material_identity_mismatch)
    metrics.inc("m7_v2_material_identity_unknown", stats.material_identity_unknown)
    metrics.inc("m7_v2_chunk_generation_errors", len(stats.errors))
    LOGGER.info(
        "M7 v2 SourceChunk generation complete: announcements=%s document_texts=%s processed=%s skipped=%s chunks=%s identity_matched=%s identity_weak=%s identity_mismatch=%s identity_unknown=%s errors=%s",
        stats.announcements_selected,
        stats.document_texts_selected,
        stats.document_texts_processed,
        stats.document_texts_skipped,
        stats.chunks_written,
        stats.material_identity_matched,
        stats.material_identity_weak_match,
        stats.material_identity_mismatch,
        stats.material_identity_unknown,
        len(stats.errors),
    )
    return StageResult(
        name="m7_v2_source_chunk_generation",
        ok=not stats.errors,
        details=f"announcements={stats.announcements_selected} chunks={stats.chunks_written} errors={len(stats.errors)}",
        counters={
            "announcements_selected": stats.announcements_selected,
            "document_texts_processed": stats.document_texts_processed,
            "document_texts_skipped": stats.document_texts_skipped,
            "chunks_written": stats.chunks_written,
            "material_identity_matched": stats.material_identity_matched,
            "material_identity_weak_match": stats.material_identity_weak_match,
            "material_identity_mismatch": stats.material_identity_mismatch,
            "material_identity_unknown": stats.material_identity_unknown,
            "errors": len(stats.errors),
        },
    )


def run_m7_v2_build(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    metrics: RunMetrics,
    *,
    announcement_ids: list[int] | None = None,
    profile_name: str = "local_extended",
    cache_only: bool = False,
    max_cases: int | None = None,
    force_rebuild: bool = False,
    confirm_large_run: bool = False,
) -> StageResult:
    stats = run_m7_v2_pipeline(
        conn,
        cfg,
        announcement_ids=announcement_ids,
        profile_name=profile_name,
        cache_only=cache_only,
        max_cases=max_cases,
        force_rebuild=force_rebuild,
        confirm_large_run=confirm_large_run,
    )
    metrics.inc("m7_v2_announcements_selected", stats.announcements_selected)
    metrics.inc("m7_v2_announcements_processed", stats.announcements_processed)
    metrics.inc("m7_v2_announcements_skipped_ready", stats.announcements_skipped_ready)
    metrics.inc("m7_v2_card_fields_requested", stats.card_fields_requested)
    metrics.inc("m7_v2_answer_topics_requested", stats.answer_topics_requested)
    metrics.inc("m7_v2_llm_ok", stats.llm_ok)
    metrics.inc("m7_v2_llm_disabled", stats.llm_disabled)
    metrics.inc("m7_v2_llm_cache_miss", stats.llm_cache_miss)
    metrics.inc("m7_v2_llm_invalid_or_error", stats.llm_invalid_or_error)
    metrics.inc("m7_v2_llm_warmup_failed", stats.llm_warmup_failed)
    metrics.inc("m7_v2_valid_values", stats.valid_values)
    metrics.inc("m7_v2_invalid_values", stats.invalid_values)
    metrics.inc("m7_v2_project_cards_written", stats.project_cards_written)
    metrics.inc("m7_v2_answer_packs_written", stats.answer_packs_written)
    metrics.inc("m7_v2_source_profile_ready", stats.source_profile_ready)
    metrics.inc("m7_v2_source_profile_generated", stats.source_profile_generated)
    metrics.inc("m7_v2_source_profile_needs_indexing", stats.source_profile_needs_indexing)
    metrics.inc("m7_v2_source_profile_gap_unresolved", stats.source_profile_gap_unresolved)
    metrics.inc("m7_v2_source_material_missing", stats.source_material_missing)
    LOGGER.info(
        "M7 v2 build complete: selected=%s processed=%s skipped_ready=%s cards=%s packs=%s valid_values=%s invalid_values=%s source_ready=%s generated=%s needs_indexing=%s profile_gap_unresolved=%s source_missing=%s errors=%s",
        stats.announcements_selected,
        stats.announcements_processed,
        stats.announcements_skipped_ready,
        stats.project_cards_written,
        stats.answer_packs_written,
        stats.valid_values,
        stats.invalid_values,
        stats.source_profile_ready,
        stats.source_profile_generated,
        stats.source_profile_needs_indexing,
        stats.source_profile_gap_unresolved,
        stats.source_material_missing,
        len(stats.errors),
    )
    return StageResult(
        name="m7_v2_build",
        ok=not stats.errors,
        details=f"processed={stats.announcements_processed} cards={stats.project_cards_written} packs={stats.answer_packs_written}",
        counters={
            "announcements_selected": stats.announcements_selected,
            "announcements_processed": stats.announcements_processed,
            "announcements_skipped_ready": stats.announcements_skipped_ready,
            "project_cards_written": stats.project_cards_written,
            "answer_packs_written": stats.answer_packs_written,
            "valid_values": stats.valid_values,
            "invalid_values": stats.invalid_values,
            "source_profile_ready": stats.source_profile_ready,
            "source_profile_generated": stats.source_profile_generated,
            "source_profile_needs_indexing": stats.source_profile_needs_indexing,
            "source_profile_gap_unresolved": stats.source_profile_gap_unresolved,
            "source_material_missing": stats.source_material_missing,
        },
    )
