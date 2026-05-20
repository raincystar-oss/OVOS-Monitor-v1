from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from ovos_monitor.pipeline.m7_retrieval import ANSWER_TOPICS, CARD_FIELDS


FATAL_VALIDATION_ERRORS = {
    "unknown_source_id",
    "quote_not_found_in_source",
    "object_type_not_allowed",
    "work_type_not_allowed",
}


def build_m7_v2_quality_report(
    conn: sqlite3.Connection,
    *,
    announcement_ids: list[int] | None = None,
) -> dict[str, Any]:
    ids = announcement_ids or select_ids_with_source_chunks(conn)
    report: dict[str, Any] = {
        "announcement_ids": ids,
        "cases_total": len(ids),
        "source_chunks_total": count_rows(conn, "source_chunks", ids),
        "project_cards_v2_total": count_rows(conn, "project_cards_v2", ids),
        "answer_evidence_packs_total": count_rows(conn, "answer_evidence_packs", ids),
        "evidence_items_total": count_rows(conn, "evidence_items", ids),
        "card_evidence_total": count_rows(conn, "evidence_items", ids, "evidence_type = 'card_evidence'"),
        "answer_evidence_total": count_rows(conn, "evidence_items", ids, "evidence_type = 'answer_evidence'"),
        "validation_errors_total": count_rows(conn, "validation_errors", ids),
        "validation_rejections_total": count_rows(conn, "validation_errors", ids),
        "invalid_evidence_items_total": count_rows(
            conn,
            "evidence_items",
            ids,
            "validation_status IS NOT NULL AND validation_status != 'valid'",
        ),
        "review_issues_open_total": count_rows(conn, "review_issues", ids, "status = 'open'"),
        "card_status_counts": count_group(conn, "project_cards_v2", "status", ids),
        "validation_error_counts": count_group(conn, "validation_errors", "error_type", ids),
        "card_field_coverage": card_field_coverage(conn, ids),
        "answer_topic_coverage": answer_topic_coverage(conn, ids),
    }
    report["validation_rejection_fatal_like_total"] = sum(
        count for error_type, count in report["validation_error_counts"].items() if error_type in FATAL_VALIDATION_ERRORS
    )
    report["fatal_validation_errors_total"] = report["invalid_evidence_items_total"]
    report["structural_gate_status"] = structural_gate_status(report)
    report["notes"] = build_quality_notes(report)
    return report


def export_m7_v2_quality_report(
    conn: sqlite3.Connection,
    output_path: str | Path,
    *,
    announcement_ids: list[int] | None = None,
) -> Path:
    report = build_m7_v2_quality_report(conn, announcement_ids=announcement_ids)
    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return output


def select_ids_with_source_chunks(conn: sqlite3.Connection) -> list[int]:
    return [
        int(row[0])
        for row in conn.execute(
            """
            SELECT announcement_id
            FROM source_chunks
            GROUP BY announcement_id
            ORDER BY announcement_id
            """
        ).fetchall()
    ]


def count_rows(
    conn: sqlite3.Connection,
    table: str,
    announcement_ids: list[int],
    extra_clause: str | None = None,
) -> int:
    params: list[Any] = []
    clauses: list[str] = []
    if announcement_ids:
        placeholders = ",".join("?" for _ in announcement_ids)
        clauses.append(f"announcement_id IN ({placeholders})")
        params.extend(announcement_ids)
    if extra_clause:
        clauses.append(extra_clause)
    where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    row = conn.execute(f"SELECT COUNT(*) FROM {table}{where}", params).fetchone()
    return int(row[0] or 0)


def count_group(
    conn: sqlite3.Connection,
    table: str,
    column: str,
    announcement_ids: list[int],
) -> dict[str, int]:
    params: list[Any] = []
    where = ""
    if announcement_ids:
        placeholders = ",".join("?" for _ in announcement_ids)
        where = f"WHERE announcement_id IN ({placeholders})"
        params.extend(announcement_ids)
    rows = conn.execute(
        f"""
        SELECT {column}, COUNT(*)
        FROM {table}
        {where}
        GROUP BY {column}
        ORDER BY {column}
        """,
        params,
    ).fetchall()
    return {str(row[0] or "NULL"): int(row[1]) for row in rows}


def card_field_coverage(conn: sqlite3.Connection, announcement_ids: list[int]) -> dict[str, int]:
    coverage = {field: 0 for field in CARD_FIELDS}
    if not announcement_ids:
        return coverage
    placeholders = ",".join("?" for _ in announcement_ids)
    rows = conn.execute(
        f"""
        SELECT *
        FROM project_cards_v2
        WHERE announcement_id IN ({placeholders})
        """,
        announcement_ids,
    ).fetchall()
    for row in rows:
        for field in CARD_FIELDS:
            column = f"{field}_json"
            if field == "cargo_type":
                column = "cargo_type_json"
            if field == "total_capacity":
                column = "total_capacity_json"
            if field == "cargo_capacities":
                column = "cargo_capacities_json"
            payload = parse_json(row[column])
            if isinstance(payload, dict) and payload.get("confidence") != "missing" and payload.get("value") not in (None, [], ""):
                coverage[field] += 1
    return coverage


def answer_topic_coverage(conn: sqlite3.Connection, announcement_ids: list[int]) -> dict[str, int]:
    coverage = {topic: 0 for topic in ANSWER_TOPICS}
    if not announcement_ids:
        return coverage
    placeholders = ",".join("?" for _ in announcement_ids)
    rows = conn.execute(
        f"""
        SELECT topic, COUNT(*)
        FROM answer_evidence_pack_topics
        WHERE announcement_id IN ({placeholders})
          AND coverage_status = 'present'
        GROUP BY topic
        """,
        announcement_ids,
    ).fetchall()
    for topic, count in rows:
        if topic in coverage:
            coverage[topic] = int(count)
    return coverage


def structural_gate_status(report: dict[str, Any]) -> str:
    if report["cases_total"] == 0:
        return "failed_no_cases"
    if report["source_chunks_total"] == 0:
        return "failed_no_source_chunks"
    if report["project_cards_v2_total"] == 0:
        return "needs_build_no_project_cards_v2"
    if report["answer_evidence_packs_total"] == 0:
        return "needs_build_no_answer_packs"
    if report["fatal_validation_errors_total"] > 0:
        return "needs_review_invalid_evidence_items"
    return "structural_pass"


def build_quality_notes(report: dict[str, Any]) -> list[str]:
    notes: list[str] = []
    if report["project_cards_v2_total"] < report["cases_total"]:
        notes.append("not all cases have project_cards_v2")
    if report["answer_evidence_packs_total"] < report["cases_total"]:
        notes.append("not all cases have answer_evidence_packs")
    if report["fatal_validation_errors_total"]:
        notes.append("persisted invalid evidence items require manual review")
    elif report["validation_rejections_total"]:
        notes.append("validation_errors are rejected LLM candidates; inspect counts when tuning prompts/rules")
    if not notes:
        notes.append("structural quality gate passed; semantic gold comparison is still required")
    return notes


def parse_json(value: str | None) -> Any:
    if value is None:
        return None
    try:
        return json.loads(value)
    except Exception:
        return value
