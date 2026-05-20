from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from ovos_monitor.pipeline.m7_retrieval import CARD_FIELDS, RetrievalCandidate, candidate_preview
from ovos_monitor.pipeline.m7_validation import ValidatedExtractionValue


@dataclass
class CardFieldTraceInput:
    field: str
    candidate_source_ids: list[str] = field(default_factory=list)
    candidate_scores: list[dict[str, Any]] = field(default_factory=list)
    grouped_window_used: bool = False
    grouped_window_source_ids: list[str] = field(default_factory=list)
    extraction_path: str | None = None
    llm_status: str | None = None
    llm_request_hash: str | None = None
    llm_from_cache: bool | None = None
    llm_value_count: int | None = None
    empty_diagnostic: str | None = None
    error_message: str | None = None


def make_card_field_trace_input(field: str, candidates: list[RetrievalCandidate]) -> CardFieldTraceInput:
    grouped_ids: list[str] = []
    grouped_used = False
    for candidate in candidates:
        context_ids = candidate.context_source_ids or []
        if context_ids and context_ids != [candidate.source_id]:
            grouped_used = True
            grouped_ids.extend(context_ids)
    return CardFieldTraceInput(
        field=field,
        candidate_source_ids=[candidate.source_id for candidate in candidates],
        candidate_scores=summarize_candidates(candidates),
        grouped_window_used=grouped_used,
        grouped_window_source_ids=dedupe_preserve_order(grouped_ids),
    )


def summarize_candidates(candidates: list[RetrievalCandidate]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rank, candidate in enumerate(candidates, start=1):
        rows.append(
            {
                "rank": rank,
                "source_id": candidate.source_id,
                "score": candidate.score,
                "candidate_source": candidate.score_details.get("candidate_source"),
                "query_id": candidate.score_details.get("query_id"),
                "supplement_query_id": candidate.score_details.get("supplement_query_id"),
                "pre_merge_rank": candidate.score_details.get("pre_merge_rank"),
                "supplement_rank": candidate.score_details.get("supplement_rank"),
                "context_source_ids": candidate.context_source_ids or [candidate.source_id],
                "document_type": candidate.document_type,
                "document_role_rank": candidate.document_role_rank,
                "section_path": candidate.section_path,
                "chunk_kind": candidate.chunk_kind,
                "retrieval_scope": candidate.retrieval_scope,
                "table_role": candidate.table_role,
                "score_details": candidate.score_details,
                "preview": candidate_preview(candidate.text, max_chars=300),
            }
        )
    return rows


def remember_value_methods(
    value_methods: dict[str, str],
    values: list[ValidatedExtractionValue],
    method: str,
) -> None:
    for value in values:
        value_methods.setdefault(value_signature(value), method)


def remember_new_value_methods(
    value_methods: dict[str, str],
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    method: str,
) -> None:
    for values in values_by_field.values():
        remember_value_methods(value_methods, values, method)


def value_signature(value: ValidatedExtractionValue) -> str:
    payload = {
        "field": value.field_or_topic,
        "source_id": value.source_id,
        "quote": value.quote,
        "raw_value": value.raw_value,
        "normalized_value": value.normalized_value,
        "status": value.validation_status,
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str)


def replace_card_field_trace(
    conn: sqlite3.Connection,
    *,
    announcement_id: int,
    trace_inputs: dict[str, CardFieldTraceInput],
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    value_methods: dict[str, str],
) -> None:
    conn.execute("DELETE FROM m7_v2_card_field_trace WHERE announcement_id = ?", (int(announcement_id),))
    card_row = conn.execute(
        "SELECT * FROM project_cards_v2 WHERE announcement_id = ?",
        (int(announcement_id),),
    ).fetchone()
    now = datetime.now(UTC).isoformat()
    for field_name in CARD_FIELDS:
        trace = trace_inputs.get(field_name) or CardFieldTraceInput(field=field_name)
        values = values_by_field.get(field_name, [])
        value_sources = build_value_source_rows(values, value_methods)
        fallback_sources = [row for row in value_sources if not str(row.get("method") or "").startswith("llm")]
        final_payload = parse_final_field_payload(card_row, field_name)
        validation_errors = dedupe_preserve_order(
            error
            for value in values
            for error in (value.validation_errors or [])
        )
        decision_note = build_decision_note(trace, final_payload, fallback_sources)
        conn.execute(
            """
            INSERT INTO m7_v2_card_field_trace (
                announcement_id, field, candidate_source_ids_json, candidate_scores_json,
                grouped_window_used, grouped_window_source_ids_json, llm_status,
                llm_request_hash, llm_from_cache, llm_value_count, validated_value_count,
                invalid_value_count, validation_errors_json, value_sources_json,
                fallback_sources_json, final_value_json, final_status, final_confidence,
                evidence_refs_json, decision_note, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                int(announcement_id),
                field_name,
                dumps_json(trace.candidate_source_ids),
                dumps_json(trace.candidate_scores),
                1 if trace.grouped_window_used else 0,
                dumps_json(trace.grouped_window_source_ids),
                trace.llm_status,
                trace.llm_request_hash,
                None if trace.llm_from_cache is None else 1 if trace.llm_from_cache else 0,
                trace.llm_value_count,
                sum(1 for value in values if value.validation_status == "valid"),
                sum(1 for value in values if value.validation_status != "valid"),
                dumps_json(validation_errors),
                dumps_json(value_sources),
                dumps_json(fallback_sources),
                dumps_json(final_payload.get("value")),
                final_payload.get("status"),
                final_payload.get("confidence"),
                dumps_json(final_payload.get("evidence_refs") or []),
                decision_note,
                now,
                now,
            ),
        )
    conn.commit()


def replace_failed_card_field_trace(
    conn: sqlite3.Connection,
    *,
    announcement_id: int,
    failure_status: str,
    review_reasons: list[str] | None = None,
) -> None:
    conn.execute("DELETE FROM m7_v2_card_field_trace WHERE announcement_id = ?", (int(announcement_id),))
    now = datetime.now(UTC).isoformat()
    reasons = review_reasons or []
    for field_name in CARD_FIELDS:
        conn.execute(
            """
            INSERT INTO m7_v2_card_field_trace (
                announcement_id, field, candidate_source_ids_json, candidate_scores_json,
                grouped_window_used, grouped_window_source_ids_json, llm_status,
                llm_request_hash, llm_from_cache, llm_value_count, validated_value_count,
                invalid_value_count, validation_errors_json, value_sources_json,
                fallback_sources_json, final_value_json, final_status, final_confidence,
                evidence_refs_json, decision_note, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                int(announcement_id),
                field_name,
                dumps_json([]),
                dumps_json([]),
                0,
                dumps_json([]),
                "skipped_failed_case",
                None,
                None,
                0,
                0,
                0,
                dumps_json(reasons),
                dumps_json([]),
                dumps_json([]),
                dumps_json(None),
                failure_status,
                "missing",
                dumps_json([]),
                "; ".join(["path:failed_case", f"status:{failure_status}", *reasons]),
                now,
                now,
            ),
        )
    conn.commit()


def build_value_source_rows(
    values: list[ValidatedExtractionValue],
    value_methods: dict[str, str],
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for value in values:
        rows.append(
            {
                "method": value_methods.get(value_signature(value), "unknown_or_untracked"),
                "source_id": value.source_id,
                "context_source_ids": value.context_source_ids or [value.source_id],
                "validation_status": value.validation_status,
                "validation_errors": value.validation_errors,
                "confidence": value.confidence,
                "raw_value": value.raw_value,
                "normalized_value": value.normalized_value,
                "quote": value.quote,
            }
        )
    return rows


def parse_final_field_payload(card_row: sqlite3.Row | None, field_name: str) -> dict[str, Any]:
    if card_row is None:
        return {"value": None, "confidence": "missing", "evidence_refs": [], "status": "missing"}
    raw = card_row[f"{field_name}_json"]
    if not raw:
        return {"value": None, "confidence": "missing", "evidence_refs": [], "status": "missing"}
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError:
        return {"value": raw, "confidence": "low", "evidence_refs": [], "status": "needs_review"}
    return payload if isinstance(payload, dict) else {"value": payload, "confidence": "low", "evidence_refs": [], "status": "needs_review"}


def build_decision_note(
    trace: CardFieldTraceInput,
    final_payload: dict[str, Any],
    fallback_sources: list[dict[str, Any]],
) -> str:
    parts: list[str] = []
    if trace.extraction_path:
        parts.append(f"path:{trace.extraction_path}")
    if trace.llm_status:
        parts.append(f"llm:{trace.llm_status}")
    if trace.grouped_window_used:
        parts.append("grouped_window")
    if fallback_sources:
        methods = dedupe_preserve_order(str(row.get("method") or "") for row in fallback_sources)
        parts.append("fallback:" + ",".join(methods))
    if final_payload.get("resolution_note"):
        parts.append(f"resolution:{final_payload['resolution_note']}")
    if final_payload.get("applicability"):
        parts.append(f"applicability:{final_payload['applicability']}")
    if final_payload.get("status"):
        parts.append(f"status:{final_payload['status']}")
    if trace.empty_diagnostic and trace.llm_status != "ok":
        parts.append(f"empty:{trace.empty_diagnostic}")
    if trace.error_message and trace.llm_status != "ok":
        parts.append(f"error:{trace.error_message}")
    return "; ".join(parts)


def dumps_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


def dedupe_preserve_order(values) -> list[Any]:
    output: list[Any] = []
    seen: set[str] = set()
    for value in values:
        key = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
        if key in seen:
            continue
        seen.add(key)
        output.append(value)
    return output
