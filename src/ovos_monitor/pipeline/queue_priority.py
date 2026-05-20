from __future__ import annotations

import json
import sqlite3


CRAWL_METRIC_KEYS = (
    "crawl_pages_scanned",
    "crawl_new",
    "crawl_updated",
    "crawl_unchanged",
    "crawl_mode_incremental",
    "crawl_mode_full",
)


def parse_metrics_json(payload: str | None) -> dict:
    if not payload:
        return {}
    try:
        data = json.loads(payload)
    except (TypeError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def has_crawl_metrics(metrics: dict) -> bool:
    return any(key in metrics for key in CRAWL_METRIC_KEYS)


def get_latest_crawl_started_at(conn: sqlite3.Connection, *, limit: int = 200) -> str | None:
    rows = conn.execute(
        """
        SELECT started_at, metrics_json
        FROM pipeline_runs
        ORDER BY id DESC
        LIMIT ?
        """,
        (limit,),
    ).fetchall()
    for row in rows:
        metrics = parse_metrics_json(row["metrics_json"])
        if not has_crawl_metrics(metrics):
            continue
        started_at = str(row["started_at"] or "").strip()
        if started_at:
            return started_at
    return None


def is_changed_in_latest_crawl(last_changed_at: str | None, latest_crawl_started_at: str | None) -> bool:
    changed = str(last_changed_at or "").strip()
    threshold = str(latest_crawl_started_at or "").strip()
    if not changed or not threshold:
        return False
    return changed >= threshold
