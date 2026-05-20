from __future__ import annotations

import json
import sqlite3
from typing import Any


def build_m7_context_package(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    topics: list[str] | None = None,
    extra_source_chunks_limit: int = 0,
) -> dict[str, Any]:
    topic_filter = set(topics or [])
    project_card = load_project_card_v2(conn, announcement_id)
    answer_topics = load_answer_pack_topics(conn, announcement_id, topic_filter=topic_filter)
    evidence_refs = set()
    if project_card:
        evidence_refs.update(project_card.get("evidence_refs", []))
    for topic in answer_topics:
        evidence_refs.update(topic.get("evidence_refs", []))
    evidence_items = load_evidence_items(conn, sorted(evidence_refs))
    source_ids = sorted({item.get("source_id") for item in evidence_items if item.get("source_id")})
    source_chunks = load_source_chunks_by_ids(conn, source_ids)
    if extra_source_chunks_limit > 0:
        source_chunks.extend(load_extra_source_chunks(conn, announcement_id, extra_source_chunks_limit))
    return {
        "announcement_id": int(announcement_id),
        "project_card": project_card,
        "answer_topics": answer_topics,
        "evidence_items": evidence_items,
        "source_chunks": source_chunks,
    }


def load_project_card_v2(conn: sqlite3.Connection, announcement_id: int) -> dict[str, Any] | None:
    row = conn.execute(
        """
        SELECT *
        FROM project_cards_v2
        WHERE announcement_id = ?
        """,
        (int(announcement_id),),
    ).fetchone()
    if row is None:
        return None
    fields = {
        "project_name": parse_json(row["project_name_json"]),
        "customer": parse_json(row["customer_json"]),
        "port": parse_json(row["port_json"]),
        "object_location": parse_json(row["object_location_json"]),
        "object_type": parse_json(row["object_type_json"]),
        "work_type": parse_json(row["work_type_json"]),
        "cargo_type": parse_json(row["cargo_type_json"]),
        "total_capacity": parse_json(row["total_capacity_json"]),
        "cargo_capacities": parse_json(row["cargo_capacities_json"]),
    }
    return {
        "announcement_id": int(row["announcement_id"]),
        "status": row["status"],
        "document_set_type": row["document_set_type"],
        "fields": fields,
        "review_reasons": parse_json(row["review_reasons_json"]) or [],
        "evidence_refs": parse_json(row["evidence_refs_json"]) or [],
    }


def load_answer_pack_topics(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    topic_filter: set[str],
) -> list[dict[str, Any]]:
    params: list[Any] = [int(announcement_id)]
    clause = ""
    if topic_filter:
        placeholders = ",".join("?" for _ in topic_filter)
        clause = f" AND topic IN ({placeholders})"
        params.extend(sorted(topic_filter))
    rows = conn.execute(
        f"""
        SELECT topic, coverage_status, summary, evidence_refs_json, notes_json
        FROM answer_evidence_pack_topics
        WHERE announcement_id = ?{clause}
        ORDER BY topic
        """,
        params,
    ).fetchall()
    return [
        {
            "topic": row["topic"],
            "coverage_status": row["coverage_status"],
            "summary": row["summary"],
            "evidence_refs": parse_json(row["evidence_refs_json"]) or [],
            "notes": parse_json(row["notes_json"]) or [],
        }
        for row in rows
    ]


def load_evidence_items(conn: sqlite3.Connection, evidence_refs: list[str]) -> list[dict[str, Any]]:
    if not evidence_refs:
        return []
    placeholders = ",".join("?" for _ in evidence_refs)
    rows = conn.execute(
        f"""
        SELECT evidence_id, source_id, evidence_type, field, topic, quote, brief,
               normalized_value_json, confidence, importance, extraction_method,
               model_name, validation_status
        FROM evidence_items
        WHERE evidence_id IN ({placeholders})
        ORDER BY id
        """,
        evidence_refs,
    ).fetchall()
    return [
        {
            "evidence_id": row["evidence_id"],
            "source_id": row["source_id"],
            "evidence_type": row["evidence_type"],
            "field": row["field"],
            "topic": row["topic"],
            "quote": row["quote"],
            "brief": row["brief"],
            "normalized_value": parse_json(row["normalized_value_json"]),
            "confidence": row["confidence"],
            "importance": row["importance"],
            "extraction_method": row["extraction_method"],
            "model_name": row["model_name"],
            "validation_status": row["validation_status"],
        }
        for row in rows
    ]


def load_source_chunks_by_ids(conn: sqlite3.Connection, source_ids: list[str]) -> list[dict[str, Any]]:
    if not source_ids:
        return []
    placeholders = ",".join("?" for _ in source_ids)
    rows = conn.execute(
        f"""
        SELECT source_id, announcement_id, file_id, file_name, document_type,
               document_role_rank, document_set_type, section_path, chunk_index,
               chunk_kind, extraction_source, retrieval_scope, indexing_tier, table_role,
               chunking_profile, embedding_version, topic_hint, text
        FROM source_chunks
        WHERE source_id IN ({placeholders})
        ORDER BY file_id, chunk_index
        """,
        source_ids,
    ).fetchall()
    return [source_chunk_to_dict(row) for row in rows]


def load_extra_source_chunks(
    conn: sqlite3.Connection,
    announcement_id: int,
    limit: int,
) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT source_id, announcement_id, file_id, file_name, document_type,
               document_role_rank, document_set_type, section_path, chunk_index,
               chunk_kind, extraction_source, retrieval_scope, indexing_tier, table_role,
               chunking_profile, embedding_version, topic_hint, text
        FROM source_chunks
        WHERE announcement_id = ?
        ORDER BY file_id, chunk_index
        LIMIT ?
        """,
        (int(announcement_id), int(limit)),
    ).fetchall()
    return [source_chunk_to_dict(row) for row in rows]


def source_chunk_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "source_id": row["source_id"],
        "announcement_id": int(row["announcement_id"]),
        "file_id": row["file_id"],
        "file_name": row["file_name"],
        "document_type": row["document_type"],
        "document_role_rank": row["document_role_rank"],
        "document_set_type": row["document_set_type"],
        "section_path": row["section_path"],
        "chunk_index": row["chunk_index"],
        "chunk_kind": row["chunk_kind"],
        "extraction_source": row["extraction_source"],
        "retrieval_scope": row["retrieval_scope"],
        "indexing_tier": row["indexing_tier"],
        "table_role": row["table_role"],
        "chunking_profile": row["chunking_profile"],
        "embedding_version": row["embedding_version"],
        "topic_hint": row["topic_hint"],
        "text": row["text"],
    }


def parse_json(value: str | None) -> Any:
    if value is None:
        return None
    try:
        return json.loads(value)
    except Exception:
        return value
