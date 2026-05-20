from __future__ import annotations

import argparse
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from ovos_monitor.core.config import AppConfig, load_app_config
from ovos_monitor.core.logging import setup_logging
from ovos_monitor.core.metrics import RunMetrics
from ovos_monitor.core.pathing import resolve_config_path
from ovos_monitor.db import connect_sqlite, initialize_schema
from ovos_monitor.export import (
    export_m7_classification_review,
    export_m7_v2_queue_report,
    export_m7_v2_quality_report,
    export_m7_v2_retrieval_review,
)
from ovos_monitor.exporter import export_excel_snapshot
from ovos_monitor.pipeline.stages import (
    run_m1_list_crawler,
    run_m2_state_store,
    run_m3_rule_filter,
    run_m4_detail_parser,
    run_m5_m6_downloads,
    run_m7_document_pipeline,
    run_m7_source_chunk_indexer,
    run_m7_v2_build,
    run_m7_v2_source_chunk_generation,
    run_m8_indexer,
)
from ovos_monitor.pipeline.m7_v2_config_guard import (
    M7_V2_ARCHITECTURE_STAGES,
    assert_m7_v2_architecture_config,
)

LOGGER = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="OVOS monitoring agent")
    parser.add_argument("--config", default="config/config.yaml", help="Path to config.yaml")
    parser.add_argument(
        "--stage",
        default="all",
        choices=[
            "all",
            "weekly",
            "m1",
            "m3",
            "m4",
            "m5m6",
            "m7",
            "m7-v2-chunks",
            "m7-index",
            "m7-v2-build",
            "m7-v2-queue",
            "m7-v2-quality",
            "m7-v2-retrieval-review",
            "m8",
            "export",
            "m7-review",
        ],
        help="Run only one stage",
    )
    parser.add_argument(
        "--crawl-mode",
        choices=["incremental", "full"],
        help="Override M1 crawl mode from config",
    )
    parser.add_argument(
        "--announcement-ids",
        help="Comma-separated announcement ids for focused M7 or M7 review runs, e.g. 320,47,750",
    )
    parser.add_argument(
        "--m7-disable-llm-scoring",
        action="store_true",
        help="Disable M7 LLM scoring for this run only; config.yaml is not modified.",
    )
    parser.add_argument(
        "--m7-cache-only",
        action="store_true",
        help="For focused test runs, use only cached M7 text and skip files that require parsing.",
    )
    parser.add_argument(
        "--m7-max-files",
        type=int,
        help="For focused test runs, process at most this many M7 queue files.",
    )
    parser.add_argument(
        "--m7-reprocess",
        action="store_true",
        help="Reset M7 state only for --announcement-ids before a focused M7 regression run.",
    )
    parser.add_argument(
        "--m7-review-output",
        help="Optional output path for --stage m7-review.",
    )
    parser.add_argument(
        "--m7-index-limit",
        type=int,
        help="For --stage m7-index, index at most this many SourceChunks.",
    )
    parser.add_argument(
        "--m7-index-force",
        action="store_true",
        help="For --stage m7-index, re-index SourceChunks even when they already have an index timestamp.",
    )
    parser.add_argument(
        "--m7-v2-profile",
        default="local_extended",
        choices=["local_economy", "local_extended", "cloud", "manual"],
        help="Retrieval/extraction profile for new M7 v2 stages.",
    )
    parser.add_argument(
        "--m7-v2-cache-only",
        action="store_true",
        help="For --stage m7-v2-build, use only cached LLM extraction responses.",
    )
    parser.add_argument(
        "--m7-v2-pending-only",
        action="store_true",
        help="For --stage m7-v2-build, explicitly use the default pending-only queue.",
    )
    parser.add_argument(
        "--m7-v2-force-rebuild",
        action="store_true",
        help="For --stage m7-v2-build, rebuild selected announcement ids even when M7 v2 outputs already exist.",
    )
    parser.add_argument(
        "--m7-v2-rebuild-all",
        action="store_true",
        help="For --stage m7-v2-build, rebuild all eligible announcements instead of the default pending-only queue.",
    )
    parser.add_argument(
        "--m7-v2-confirm-large-run",
        action="store_true",
        help="For --stage m7-v2-build, explicitly allow a broad local LLM run.",
    )
    parser.add_argument(
        "--m7-v2-max-cases",
        type=int,
        help="For --stage m7-v2-chunks or m7-v2-build, process at most this many announcements.",
    )
    parser.add_argument(
        "--m7-v2-batch-size",
        type=int,
        help="Alias for --m7-v2-max-cases in --stage m7-v2-build production batch runs.",
    )
    parser.add_argument(
        "--m7-v2-allow-non-architecture-config",
        action="store_true",
        help="Allow M7 v2 stages to run with a non-architecture config for explicit debug runs.",
    )
    return parser.parse_args()


def parse_announcement_ids(value: str | None) -> list[int] | None:
    if not value:
        return None
    ids: list[int] = []
    for part in value.split(","):
        text = part.strip()
        if not text:
            continue
        ids.append(int(text))
    return ids or None


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def ensure_directories(cfg: AppConfig) -> None:
    Path(cfg.paths.root_download_dir).mkdir(parents=True, exist_ok=True)
    Path(cfg.paths.archive_log_dir).mkdir(parents=True, exist_ok=True)
    Path(cfg.paths.extracted_dir).mkdir(parents=True, exist_ok=True)
    Path(cfg.paths.logs_dir).mkdir(parents=True, exist_ok=True)
    Path(cfg.paths.export_dir).mkdir(parents=True, exist_ok=True)


def save_run_start(conn, run_id: str, started_at: str) -> None:
    conn.execute(
        "INSERT INTO pipeline_runs (run_id, started_at, status) VALUES (?, ?, ?)",
        (run_id, started_at, "running"),
    )
    conn.commit()


def save_run_finish(conn, run_id: str, status: str, metrics: dict) -> None:
    conn.execute(
        "UPDATE pipeline_runs SET finished_at = ?, status = ?, metrics_json = ? WHERE run_id = ?",
        (_utc_now(), status, json.dumps(metrics, ensure_ascii=False), run_id),
    )
    conn.commit()


def main() -> int:
    args = parse_args()
    announcement_ids = parse_announcement_ids(args.announcement_ids)
    if args.m7_reprocess and not announcement_ids:
        raise SystemExit("--m7-reprocess requires --announcement-ids")
    if args.m7_v2_force_rebuild and not announcement_ids and not args.m7_v2_rebuild_all:
        raise SystemExit("--m7-v2-force-rebuild requires --announcement-ids or --m7-v2-rebuild-all")
    if args.m7_v2_rebuild_all and announcement_ids:
        raise SystemExit("--m7-v2-rebuild-all cannot be combined with --announcement-ids; use --m7-v2-force-rebuild for selected ids")
    if args.m7_v2_pending_only and (args.m7_v2_force_rebuild or args.m7_v2_rebuild_all):
        raise SystemExit("--m7-v2-pending-only cannot be combined with rebuild flags")
    if args.m7_v2_batch_size is not None and args.m7_v2_max_cases is not None and args.m7_v2_batch_size != args.m7_v2_max_cases:
        raise SystemExit("--m7-v2-batch-size and --m7-v2-max-cases must match when both are provided")
    m7_v2_build_limit = args.m7_v2_batch_size if args.m7_v2_batch_size is not None else args.m7_v2_max_cases
    cfg_path = resolve_config_path(args.config)
    cfg = load_app_config(cfg_path)
    if args.crawl_mode:
        cfg.schedule.crawl_mode = args.crawl_mode
    if args.m7_disable_llm_scoring:
        cfg.document_rules.llm_scoring_enabled = False
    setup_logging(cfg.paths.logs_dir)
    ensure_directories(cfg)

    conn = connect_sqlite(cfg.paths.sqlite_path)
    initialize_schema(conn)

    run_id = str(uuid4())
    started_at = _utc_now()
    metrics = RunMetrics()
    save_run_start(conn, run_id, started_at)

    LOGGER.info("Run started: %s", run_id)
    pipeline_status = "success"

    try:
        if args.stage in M7_V2_ARCHITECTURE_STAGES:
            assert_m7_v2_architecture_config(
                cfg,
                args.stage,
                allow_non_architecture_config=args.m7_v2_allow_non_architecture_config,
            )
        if args.stage in {"all", "weekly", "m1"}:
            with metrics.timed("m1_duration"):
                run_m1_list_crawler(conn, cfg, metrics)
                run_m2_state_store(conn, cfg, metrics)
        if args.stage in {"all", "weekly", "m3"}:
            with metrics.timed("m3_duration"):
                run_m3_rule_filter(conn, cfg, metrics)
        if args.stage in {"all", "weekly", "m4"}:
            with metrics.timed("m4_duration"):
                run_m4_detail_parser(conn, cfg, metrics)
        if args.stage in {"all", "weekly", "m5m6"}:
            with metrics.timed("m5m6_duration"):
                run_m5_m6_downloads(conn, cfg, metrics)
        if args.stage in {"all", "m7"}:
            with metrics.timed("m7_duration"):
                run_m7_document_pipeline(
                    conn,
                    cfg,
                    metrics,
                    announcement_ids=announcement_ids,
                    cache_only=args.m7_cache_only,
                    max_files=args.m7_max_files,
                    reprocess=args.m7_reprocess,
                )
        if args.stage == "m7-index":
            with metrics.timed("m7_source_chunk_index_duration"):
                run_m7_source_chunk_indexer(
                    conn,
                    cfg,
                    metrics,
                    announcement_ids=announcement_ids,
                    limit=args.m7_index_limit,
                    force=args.m7_index_force,
                )
        if args.stage == "m7-v2-chunks":
            with metrics.timed("m7_v2_source_chunk_generation_duration"):
                run_m7_v2_source_chunk_generation(
                    conn,
                    cfg,
                    metrics,
                    announcement_ids=announcement_ids,
                    max_cases=args.m7_v2_max_cases,
                )
        if args.stage == "m7-v2-build":
            with metrics.timed("m7_v2_build_duration"):
                run_m7_v2_build(
                    conn,
                    cfg,
                    metrics,
                    announcement_ids=announcement_ids,
                    profile_name=args.m7_v2_profile,
                    cache_only=args.m7_v2_cache_only,
                    max_cases=m7_v2_build_limit,
                    force_rebuild=args.m7_v2_force_rebuild or args.m7_v2_rebuild_all,
                    confirm_large_run=args.m7_v2_confirm_large_run,
                )
        if args.stage == "m7-v2-queue":
            with metrics.timed("m7_v2_queue_report_duration"):
                output_path = args.m7_review_output or str(
                    Path("data/analysis") / "m7_v2_queue_report.xlsx"
                )
                exported_path = export_m7_v2_queue_report(
                    conn,
                    output_path,
                    announcement_ids=announcement_ids,
                    cfg=cfg,
                )
                metrics.inc("m7_v2_queue_report_success", 1)
                LOGGER.info("M7 v2 queue report exported: %s", exported_path)
        if args.stage in {"all", "m8"}:
            with metrics.timed("m8_duration"):
                run_m8_indexer(conn, cfg, metrics)
        if args.stage == "m7-review":
            with metrics.timed("m7_review_export_duration"):
                output_path = args.m7_review_output or str(
                    Path(cfg.paths.export_dir) / "m7_classification_review.xlsx"
                )
                exported_path = export_m7_classification_review(
                    conn,
                    output_path,
                    announcement_ids=announcement_ids,
                )
                metrics.inc("m7_review_export_success", 1)
                LOGGER.info("M7 classification review exported: %s", exported_path)
        if args.stage == "m7-v2-retrieval-review":
            with metrics.timed("m7_v2_retrieval_review_export_duration"):
                output_path = args.m7_review_output or str(
                    Path("data/analysis") / "m7_v2_retrieval_review.xlsx"
                )
                exported_path = export_m7_v2_retrieval_review(
                    conn,
                    output_path,
                    announcement_ids=announcement_ids,
                    profile_name=args.m7_v2_profile,
                    cfg=cfg,
                )
                metrics.inc("m7_v2_retrieval_review_export_success", 1)
                LOGGER.info("M7 v2 retrieval review exported: %s", exported_path)
        if args.stage == "m7-v2-quality":
            with metrics.timed("m7_v2_quality_report_duration"):
                output_path = args.m7_review_output or str(
                    Path("data/analysis") / "m7_v2_quality_report.json"
                )
                exported_path = export_m7_v2_quality_report(
                    conn,
                    output_path,
                    announcement_ids=announcement_ids,
                )
                metrics.inc("m7_v2_quality_report_success", 1)
                LOGGER.info("M7 v2 quality report exported: %s", exported_path)
        if args.stage in {"all", "weekly", "export"}:
            with metrics.timed("export_duration"):
                export_path = export_excel_snapshot(conn, cfg.paths.export_dir)
                metrics.inc("export_excel_success", 1)
                LOGGER.info("Excel exported: %s", export_path)
    except Exception:
        LOGGER.exception("Pipeline failed")
        pipeline_status = "failed"
    finally:
        snapshot = metrics.snapshot()
        snapshot["run_id"] = run_id
        snapshot["started_at"] = started_at
        snapshot["finished_at"] = _utc_now()
        save_run_finish(conn, run_id, pipeline_status, snapshot)
        conn.close()

    LOGGER.info("Run finished: %s status=%s", run_id, pipeline_status)
    return 0 if pipeline_status == "success" else 1


if __name__ == "__main__":
    raise SystemExit(main())
