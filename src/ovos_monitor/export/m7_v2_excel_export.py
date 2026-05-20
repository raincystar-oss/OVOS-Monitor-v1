from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from pathlib import Path
from typing import Any

from openpyxl import Workbook
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.m7_v2_pipeline import retrieve_candidates_for_backend
from ovos_monitor.pipeline.m7_v2_preflight import build_m7_v2_queue_rows, load_source_profile_summaries
from ovos_monitor.pipeline.m7_retrieval import (
    CARD_FIELDS,
    build_answer_windows,
    candidate_rows_for_export,
    retrieve_all_candidates,
    score_distribution,
    window_rows_for_export,
)


def export_m7_v2_queue_report(
    conn: sqlite3.Connection,
    output_path: str | Path,
    *,
    announcement_ids: list[int] | None = None,
    cfg: AppConfig | None = None,
) -> Path:
    chunking_profile = cfg.m7_source_chunks.chunking_profile if cfg is not None else None
    backend = cfg.m7_retrieval.backend if cfg is not None else "sqlite"
    rows = build_m7_v2_queue_rows(
        conn,
        announcement_ids=announcement_ids,
        chunking_profile=chunking_profile,
        backend=backend,
    )
    workbook = Workbook()
    workbook.remove(workbook.active)
    write_sheet(workbook, "m7_v2_queue", rows)

    status_rows: list[dict[str, Any]] = []
    counts: dict[str, int] = defaultdict(int)
    for row in rows:
        counts[str(row.get("m7_queue_status") or "unknown")] += 1
    for status, count in sorted(counts.items()):
        status_rows.append({"m7_queue_status": status, "count": count})
    write_sheet(workbook, "status_counts", status_rows)

    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    workbook.save(output)
    return output


def export_m7_v2_retrieval_review(
    conn: sqlite3.Connection,
    output_path: str | Path,
    *,
    announcement_ids: list[int] | None = None,
    profile_name: str = "local_extended",
    cfg: AppConfig | None = None,
) -> Path:
    chunking_profile = cfg.m7_source_chunks.chunking_profile if cfg is not None else None
    ids = announcement_ids or select_announcement_ids_with_source_chunks(conn, chunking_profile=chunking_profile)
    workbook = Workbook()
    workbook.remove(workbook.active)

    summary_rows: list[dict[str, Any]] = []
    card_rows: list[dict[str, Any]] = []
    answer_rows: list[dict[str, Any]] = []
    window_rows: list[dict[str, Any]] = []
    card_candidates_by_case: dict[int, dict[str, list[Any]]] = {}

    for announcement_id in ids:
        if cfg is None:
            card_candidates, answer_candidates = retrieve_all_candidates(
                conn,
                announcement_id,
                profile_name=profile_name,
            )
            retrieval_backend = "sqlite"
        else:
            card_candidates, answer_candidates = retrieve_candidates_for_backend(
                conn,
                cfg,
                announcement_id,
                profile_name=profile_name,
            )
            retrieval_backend = cfg.m7_retrieval.backend
        card_candidates_by_case[int(announcement_id)] = card_candidates
        windows_by_topic = build_answer_windows(
            conn,
            answer_candidates,
            profile_name=profile_name,
        )

        for candidates in card_candidates.values():
            card_rows.extend(candidate_rows_for_export(candidates))
        for candidates in answer_candidates.values():
            answer_rows.extend(candidate_rows_for_export(candidates))
        for windows in windows_by_topic.values():
            window_rows.extend(window_rows_for_export(windows))

        card_dist = score_distribution(card_candidates)
        answer_dist = score_distribution(answer_candidates)
        summary_rows.append(
            {
                "announcement_id": announcement_id,
                "profile_name": profile_name,
                "retrieval_backend": retrieval_backend,
                "source_profile_status": source_profile_status(
                    conn,
                    announcement_id,
                    chunking_profile=chunking_profile,
                    backend=retrieval_backend,
                ),
                "source_chunks": count_source_chunks(conn, announcement_id, chunking_profile=chunking_profile),
                "source_chunks_total": count_source_chunks(conn, announcement_id, chunking_profile=None),
                "indexed_active_profile_chunks": count_indexed_source_chunks(conn, announcement_id, chunking_profile=chunking_profile),
                "card_fields_with_candidates": int(card_dist["fields_with_candidates"]),
                "card_avg_top_score": card_dist["avg_top_score"],
                "card_min_top_score": card_dist["min_top_score"],
                "card_max_top_score": card_dist["max_top_score"],
                "answer_topics_with_candidates": int(answer_dist["fields_with_candidates"]),
                "answer_avg_top_score": answer_dist["avg_top_score"],
                "answer_min_top_score": answer_dist["min_top_score"],
                "answer_max_top_score": answer_dist["max_top_score"],
            }
        )

    write_sheet(workbook, "summary", summary_rows)
    write_sheet(workbook, "card_candidates", card_rows)
    write_sheet(workbook, "answer_candidates", answer_rows)
    write_sheet(workbook, "answer_windows", window_rows)
    write_sheet(workbook, "card_field_trace", build_card_field_trace_rows(conn, ids, card_candidates_by_case))
    write_sheet(workbook, "project_cards_v2", load_project_cards_v2_rows(conn, ids))
    write_sheet(workbook, "evidence_items", load_evidence_item_rows(conn, ids))
    write_sheet(workbook, "answer_pack_topics", load_answer_pack_topic_rows(conn, ids))
    write_sheet(workbook, "validation_errors", load_validation_error_rows(conn, ids))
    write_sheet(workbook, "review_issues", load_review_issue_rows(conn, ids))
    write_sheet(
        workbook,
        "source_profile_summary",
        load_source_profile_summaries(
            conn,
            ids,
            chunking_profile=chunking_profile or "legacy_v1",
            backend=(cfg.m7_retrieval.backend if cfg is not None else "sqlite"),
        ),
    )
    write_sheet(workbook, "source_chunks_sample", load_source_chunk_sample_rows(conn, ids, chunking_profile=chunking_profile))

    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    workbook.save(output)
    return output


def select_announcement_ids_with_source_chunks(
    conn: sqlite3.Connection,
    *,
    chunking_profile: str | None = None,
) -> list[int]:
    profile_clause = ""
    params: list[Any] = []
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


def count_source_chunks(conn: sqlite3.Connection, announcement_id: int, *, chunking_profile: str | None = None) -> int:
    profile_clause = ""
    params: list[Any] = [int(announcement_id)]
    if chunking_profile:
        profile_clause = " AND IFNULL(chunking_profile, 'legacy_v1') = ?"
        params.append(chunking_profile)
    row = conn.execute(
        f"SELECT COUNT(*) FROM source_chunks WHERE announcement_id = ?{profile_clause}",
        params,
    ).fetchone()
    return int(row[0] or 0)


def count_indexed_source_chunks(conn: sqlite3.Connection, announcement_id: int, *, chunking_profile: str | None = None) -> int:
    profile_clause = ""
    params: list[Any] = [int(announcement_id)]
    if chunking_profile:
        profile_clause = " AND IFNULL(chunking_profile, 'legacy_v1') = ?"
        params.append(chunking_profile)
    row = conn.execute(
        f"""
        SELECT COUNT(*)
        FROM source_chunks
        WHERE announcement_id = ?
          AND weaviate_indexed_at IS NOT NULL
          {profile_clause}
        """,
        params,
    ).fetchone()
    return int(row[0] or 0)


def source_profile_status(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None,
    backend: str,
) -> str:
    if not chunking_profile:
        chunking_profile = "legacy_v1"
    rows = load_source_profile_summaries(
        conn,
        [int(announcement_id)],
        chunking_profile=chunking_profile,
        backend=backend,
    )
    return str((rows[0] if rows else {}).get("source_profile_status") or "")


def load_project_cards_v2_rows(conn: sqlite3.Connection, announcement_ids: list[int]) -> list[dict[str, Any]]:
    rows = query_by_announcement_ids(
        conn,
        """
        SELECT announcement_id, status, document_set_type, project_name_json, customer_json,
               port_json, object_location_json, object_type_json, work_type_json,
               cargo_type_json, total_capacity_json, cargo_capacities_json,
               review_reasons_json, evidence_refs_json, updated_at
        FROM project_cards_v2
        """,
        announcement_ids,
    )
    return [dict(row) for row in rows]


def build_card_field_trace_rows(
    conn: sqlite3.Connection,
    announcement_ids: list[int],
    card_candidates_by_case: dict[int, dict[str, list[Any]]],
) -> list[dict[str, Any]]:
    cards = load_project_cards_v2_payloads(conn, announcement_ids)
    evidence = load_card_evidence_by_ref(conn, announcement_ids)
    validation_errors = load_validation_errors_by_field(conn, announcement_ids)
    llm_cache = load_latest_llm_cache_by_field(conn, announcement_ids)
    rows: list[dict[str, Any]] = []
    for announcement_id in announcement_ids:
        card = cards.get(int(announcement_id), {})
        for field in CARD_FIELDS:
            payload = parse_json_payload(card.get(f"{field}_json"))
            candidates = (card_candidates_by_case.get(int(announcement_id), {}) or {}).get(field, [])
            top1 = candidates[0] if candidates else None
            selected_refs = value_as_list(payload.get("evidence_refs"))
            selected_items = [evidence[ref] for ref in selected_refs if ref in evidence]
            llm = llm_cache.get((int(announcement_id), field), {})
            rejected = validation_errors.get((int(announcement_id), field), [])
            rows.append(
                {
                    "announcement_id": int(announcement_id),
                    "field": field,
                    "card_value": stringify_json_value(payload.get("value")),
                    "card_confidence": payload.get("confidence"),
                    "card_status": payload.get("status"),
                    "card_resolution_note": payload.get("resolution_note"),
                    "card_applicability": payload.get("applicability"),
                    "card_validation_errors": "; ".join(value_as_list(payload.get("validation_errors"))),
                    "actual_evidence_refs": "; ".join(selected_refs),
                    "selected_source_ids": "; ".join(str(item.get("source_id") or "") for item in selected_items),
                    "selected_validation_statuses": "; ".join(str(item.get("validation_status") or "") for item in selected_items),
                    "selected_validation_errors": "; ".join(
                        stringify_json_value(item.get("validation_errors_json")) for item in selected_items
                    ),
                    "selected_quotes_preview": " || ".join(str(item.get("quote") or "")[:500] for item in selected_items),
                    "validation_rejection_count": len(rejected),
                    "validation_rejection_types": "; ".join(sorted({str(item.get("error_type") or "") for item in rejected if item.get("error_type")})),
                    "validation_rejection_source_ids": "; ".join(
                        sorted({str(item.get("source_id") or "") for item in rejected if item.get("source_id")})
                    ),
                    "was_sent_to_llm": "yes" if llm else "no",
                    "llm_response_status": llm.get("response_status", ""),
                    "llm_model_name": llm.get("model_name", ""),
                    "llm_prompt_version": llm.get("prompt_version", ""),
                    "llm_values_count": llm.get("values_count", ""),
                    "llm_error_message": llm.get("error_message", ""),
                    "llm_candidate_count": llm.get("candidate_count", ""),
                    "candidate_count": len(candidates),
                    "top1_source_id": getattr(top1, "source_id", "") if top1 is not None else "",
                    "top1_score": getattr(top1, "score", "") if top1 is not None else "",
                    "top1_query_id": candidate_score_detail(top1, "query_id"),
                    "top1_query_text": candidate_score_detail(top1, "query_text"),
                    "top1_vector_score": candidate_score_detail(top1, "vector_score"),
                    "top1_rerank_score": candidate_score_detail(top1, "rerank_score"),
                    "top1_section_path": getattr(top1, "section_path", "") if top1 is not None else "",
                    "top1_chunk_kind": getattr(top1, "chunk_kind", "") if top1 is not None else "",
                    "top1_document_type": getattr(top1, "document_type", "") if top1 is not None else "",
                    "top1_document_role_rank": getattr(top1, "document_role_rank", "") if top1 is not None else "",
                    "top1_retrieval_scope": getattr(top1, "retrieval_scope", "") if top1 is not None else "",
                    "top1_preview": candidate_text_preview(getattr(top1, "text", "") if top1 is not None else ""),
                    "top5_source_ids": "; ".join(getattr(item, "source_id", "") for item in candidates[:5]),
                    "top5_scores": "; ".join(str(getattr(item, "score", "")) for item in candidates[:5]),
                    "top5_sections": " || ".join(str(getattr(item, "section_path", "") or "") for item in candidates[:5]),
                }
            )
    return rows


def load_project_cards_v2_payloads(conn: sqlite3.Connection, announcement_ids: list[int]) -> dict[int, dict[str, Any]]:
    rows = query_by_announcement_ids(conn, "SELECT * FROM project_cards_v2", announcement_ids)
    return {int(row["announcement_id"]): dict(row) for row in rows}


def load_card_evidence_by_ref(conn: sqlite3.Connection, announcement_ids: list[int]) -> dict[str, dict[str, Any]]:
    rows = query_by_announcement_ids(
        conn,
        """
        SELECT evidence_id, announcement_id, source_id, field, validation_status,
               validation_errors_json, quote, normalized_value_json
        FROM evidence_items
        WHERE evidence_type = 'card_evidence'
        """,
        announcement_ids,
    )
    return {str(row["evidence_id"]): dict(row) for row in rows}


def load_validation_errors_by_field(
    conn: sqlite3.Connection,
    announcement_ids: list[int],
) -> dict[tuple[int, str], list[dict[str, Any]]]:
    output: dict[tuple[int, str], list[dict[str, Any]]] = defaultdict(list)
    for row in load_validation_error_rows(conn, announcement_ids):
        field = str(row.get("field") or row.get("topic") or "")
        if not field:
            continue
        output[(int(row["announcement_id"]), field)].append(row)
    return output


def load_latest_llm_cache_by_field(
    conn: sqlite3.Connection,
    announcement_ids: list[int],
) -> dict[tuple[int, str], dict[str, Any]]:
    rows = query_by_announcement_ids(
        conn,
        """
        SELECT announcement_id, cache_scope, provider, model_name, prompt_version,
               request_json, response_json, response_status, error_message, updated_at
        FROM llm_extraction_cache
        WHERE cache_scope = 'card_field'
        """,
        announcement_ids,
    )
    output: dict[tuple[int, str], dict[str, Any]] = {}
    for row in rows:
        request = parse_json_payload(row["request_json"])
        field = str(request.get("field_or_topic") or "")
        if field not in CARD_FIELDS:
            continue
        response = parse_json_payload(row["response_json"])
        values = response.get("values") if isinstance(response, dict) else None
        candidate_chunks = request.get("candidate_chunks") if isinstance(request, dict) else None
        item = {
            "response_status": row["response_status"],
            "provider": row["provider"],
            "model_name": row["model_name"],
            "prompt_version": row["prompt_version"],
            "error_message": row["error_message"],
            "updated_at": row["updated_at"],
            "values_count": len(values) if isinstance(values, list) else "",
            "candidate_count": len(candidate_chunks) if isinstance(candidate_chunks, list) else "",
        }
        key = (int(row["announcement_id"]), field)
        previous = output.get(key)
        if previous is None or str(item["updated_at"] or "") >= str(previous.get("updated_at") or ""):
            output[key] = item
    return output


def parse_json_payload(value: Any) -> dict[str, Any]:
    if not value:
        return {}
    if isinstance(value, dict):
        return value
    try:
        parsed = json.loads(str(value))
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def value_as_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, list):
        return [str(item) for item in value if item is not None]
    return [str(value)]


def stringify_json_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except Exception:
            return value
        return stringify_json_value(parsed)
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def candidate_score_detail(candidate: Any, key: str) -> Any:
    if candidate is None:
        return ""
    return (getattr(candidate, "score_details", {}) or {}).get(key, "")


def candidate_text_preview(text: str, max_chars: int = 700) -> str:
    clean = " ".join(str(text or "").split())
    if len(clean) <= max_chars:
        return clean
    return clean[: max_chars - 1].rstrip() + "…"


def load_evidence_item_rows(conn: sqlite3.Connection, announcement_ids: list[int]) -> list[dict[str, Any]]:
    rows = query_by_announcement_ids(
        conn,
        """
        SELECT announcement_id, evidence_id, evidence_type, field, topic, source_id,
               file_id, document_type, document_role_rank, document_set_type,
               section_path, chunk_kind, confidence, importance, extraction_method,
               model_name, validation_status, quote, brief, normalized_value_json,
               validation_errors_json
        FROM evidence_items
        """,
        announcement_ids,
    )
    return [dict(row) for row in rows]


def load_answer_pack_topic_rows(conn: sqlite3.Connection, announcement_ids: list[int]) -> list[dict[str, Any]]:
    rows = query_by_announcement_ids(
        conn,
        """
        SELECT announcement_id, topic, coverage_status, summary, evidence_refs_json, notes_json
        FROM answer_evidence_pack_topics
        """,
        announcement_ids,
    )
    return [dict(row) for row in rows]


def load_validation_error_rows(conn: sqlite3.Connection, announcement_ids: list[int]) -> list[dict[str, Any]]:
    rows = query_by_announcement_ids(
        conn,
        """
        SELECT announcement_id, evidence_id, source_id, field, topic, error_type,
               error_message, payload_json, created_at
        FROM validation_errors
        """,
        announcement_ids,
    )
    return [dict(row) for row in rows]


def load_review_issue_rows(conn: sqlite3.Connection, announcement_ids: list[int]) -> list[dict[str, Any]]:
    rows = query_by_announcement_ids(
        conn,
        """
        SELECT announcement_id, issue_type, severity, field, topic, evidence_id,
               source_id, message, details_json, status, created_at, resolved_at
        FROM review_issues
        """,
        announcement_ids,
    )
    return [dict(row) for row in rows]


def load_source_chunk_sample_rows(
    conn: sqlite3.Connection,
    announcement_ids: list[int],
    *,
    chunking_profile: str | None = None,
) -> list[dict[str, Any]]:
    if not announcement_ids:
        return []
    rows: list[dict[str, Any]] = []
    for announcement_id in announcement_ids:
        profile_clause = ""
        params: list[Any] = [int(announcement_id)]
        if chunking_profile:
            profile_clause = "AND IFNULL(chunking_profile, 'legacy_v1') = ?"
            params.append(chunking_profile)
        chunk_rows = conn.execute(
            f"""
            SELECT announcement_id, source_id, file_id, file_name, document_type,
                   document_role_rank, document_set_type, section_path, chunk_index,
                   chunk_kind, extraction_source, retrieval_scope, indexing_tier, table_role,
                   chunking_profile, embedding_version, topic_hint,
                   substr(text, 1, 700) AS text_preview
            FROM source_chunks
            WHERE announcement_id = ?
              {profile_clause}
            ORDER BY file_id, chunk_index
            LIMIT 50
            """,
            params,
        ).fetchall()
        rows.extend(dict(row) for row in chunk_rows)
    return rows


def query_by_announcement_ids(
    conn: sqlite3.Connection,
    base_sql: str,
    announcement_ids: list[int],
) -> list[sqlite3.Row]:
    sql = base_sql.strip()
    params: list[Any] = []
    if announcement_ids:
        placeholders = ",".join("?" for _ in announcement_ids)
        connector = " AND " if " WHERE " in f" {sql.upper()} " else " WHERE "
        sql += f"{connector}announcement_id IN ({placeholders})"
        params.extend(int(item) for item in announcement_ids)
    sql += " ORDER BY announcement_id"
    return conn.execute(sql, params).fetchall()


def write_sheet(workbook: Workbook, title: str, rows: list[dict[str, Any]]) -> None:
    sheet = workbook.create_sheet(title=title)
    if not rows:
        sheet.append(["note"])
        sheet.append(["no rows"])
        return
    headers = list(rows[0].keys())
    sheet.append(headers)
    for row in rows:
        sheet.append([normalize_cell_value(row.get(header)) for header in headers])
    freeze_and_size(sheet, headers)


def normalize_cell_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return value
    text = value if isinstance(value, str) else str(value)
    return ILLEGAL_CHARACTERS_RE.sub("", text)


def freeze_and_size(sheet, headers: list[str]) -> None:
    sheet.freeze_panes = "A2"
    for idx, header in enumerate(headers, start=1):
        width = 14
        if "preview" in header:
            width = 80
        elif header in {"file_name", "section_path", "context_source_ids"}:
            width = 42
        elif header in {"source_id", "anchor_source_id"}:
            width = 32
        sheet.column_dimensions[sheet.cell(row=1, column=idx).column_letter].width = width
