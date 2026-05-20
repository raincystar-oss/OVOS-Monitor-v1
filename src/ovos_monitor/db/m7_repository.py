from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from typing import Any


def _json_dumps(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


@dataclass
class DocumentTextForUpsert:
    announcement_id: int
    file_id: int
    document_name: str
    document_path: str
    source_archive_path: str | None
    path_inside_archive: str | None
    ovos_notice_url: str | None
    materials_url: str | None
    ovos_notice_published_at: str | None
    materials_downloaded_at: str | None
    raw_text_path: str | None
    clean_text_path: str | None
    page_count: int | None
    parse_status: str
    parse_error: str | None
    has_text: int
    is_scanned: int
    ocr_status: str | None
    is_relevant: int
    relevance_score: float | None
    document_type: str | None
    document_role_rank: str | None
    project_scope_hint: str | None
    profile_hint: str | None
    classification_confidence: str | None
    classification_reason: str | None
    classification_signals_json: Any | None
    special_materials_detected_json: Any | None
    manual_review_flag: int
    manual_review_reason: str | None
    created_at: str
    updated_at: str


@dataclass
class DocumentFragmentRecord:
    announcement_id: int
    file_id: int
    fragment_index: int
    fragment_text: str
    page_from: int | None
    page_to: int | None
    char_start: int | None
    char_end: int | None
    selection_reason: str | None
    parse_quality: str | None
    fragment_kind: str | None = None
    fragment_format: str | None = None
    topic_primary: str | None = None
    topic_secondary_json: Any | None = None
    fragment_role: str | None = None
    source_scope: str | None = None
    fact_candidate_types_json: Any | None = None
    fact_extraction_mode: str | None = None
    brief_extractive: str | None = None
    brief_status: str | None = None
    evidence_priority: str | None = None
    evidence_reason: str | None = None
    llm_action: str | None = None
    fragment_confidence: str | None = None
    inline_blocks_json: Any | None = None
    is_duplicate: int = 0
    duplicate_of_fragment_id: int | None = None
    created_at: str = ""


@dataclass
class DocumentFactRecord:
    fragment_id: int
    announcement_id: int
    fact_type: str
    fact_subtype: str | None
    object_type: str | None
    object_key: str | None
    raw_text: str
    normalized_value_json: Any | None
    display_value: str | None
    unit: str | None
    time_scope: str
    confidence: str
    is_project_total: int
    page_from: int | None
    page_to: int | None
    created_at: str


@dataclass
class SourceChunkRecord:
    source_id: str
    announcement_id: int
    document_text_id: int
    file_id: int
    file_name: str
    document_type: str | None
    document_role_rank: str | None
    document_set_type: str | None
    section_path: str | None
    page_start: int | None
    page_end: int | None
    chunk_index: int
    chunk_hash: str
    chunk_kind: str
    extraction_source: str
    retrieval_scope: str | None
    indexing_tier: str | None
    table_role: str | None
    chunking_profile: str | None
    embedding_version: str | None
    topic_hint: str | None
    text_quality_flags_json: Any | None
    text: str
    created_at: str
    updated_at: str


@dataclass
class ProjectCardForUpsert:
    announcement_id: int
    project_title: str
    project_title_source: str
    customer_json: Any | None
    basin_json: Any | None
    port_json: Any | None
    region_json: Any | None
    object_location_json: Any | None
    project_kind_json: Any | None
    cargo_types_json: Any | None
    cargo_capacities_json: Any | None
    annual_capacity_total_json: Any | None
    timeline_json: Any | None
    operating_mode_json: Any | None
    staff_count_json: Any | None
    berths_json: Any | None
    warehouses_json: Any | None
    rail_json: Any | None
    vessels_json: Any | None
    equipment_json: Any | None
    special_materials_detected_json: Any | None
    additional_findings_json: Any | None
    document_set_type: str | None
    project_scope_type: str | None
    profile_type: str | None
    project_profile_type: str
    project_profile_confidence: str
    profile_requires_custom_schema: int
    profile_detection_reason: str | None
    card_confidence: str
    needs_manual_review: int
    manual_review_reasons_json: Any | None
    supporting_fragment_ids_json: Any | None
    source_document_ids_json: Any | None
    last_updated_at: str


def upsert_document_text(conn: sqlite3.Connection, item: DocumentTextForUpsert) -> int:
    existing = conn.execute(
        "SELECT id FROM document_texts WHERE file_id = ?",
        (item.file_id,),
    ).fetchone()

    payload = (
        item.announcement_id,
        item.file_id,
        item.document_name,
        item.document_path,
        item.source_archive_path,
        item.path_inside_archive,
        item.ovos_notice_url,
        item.materials_url,
        item.ovos_notice_published_at,
        item.materials_downloaded_at,
        item.raw_text_path,
        item.clean_text_path,
        item.page_count,
        item.parse_status,
        item.parse_error,
        item.has_text,
        item.is_scanned,
        item.ocr_status,
        item.is_relevant,
        item.relevance_score,
        item.document_type,
        item.document_role_rank,
        item.project_scope_hint,
        item.profile_hint,
        item.classification_confidence,
        item.classification_reason,
        _json_dumps(item.classification_signals_json),
        _json_dumps(item.special_materials_detected_json),
        item.manual_review_flag,
        item.manual_review_reason,
        item.created_at,
        item.updated_at,
    )

    if existing is None:
        cursor = conn.execute(
            """
            INSERT INTO document_texts (
                announcement_id, file_id, document_name, document_path,
                source_archive_path, path_inside_archive, ovos_notice_url, materials_url,
                ovos_notice_published_at, materials_downloaded_at, raw_text_path, clean_text_path,
                page_count, parse_status, parse_error, has_text, is_scanned, ocr_status,
                is_relevant, relevance_score, document_type, document_role_rank, project_scope_hint,
                profile_hint, classification_confidence, classification_reason, classification_signals_json,
                special_materials_detected_json, manual_review_flag, manual_review_reason, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            payload,
        )
        return int(cursor.lastrowid)

    document_text_id = int(existing["id"])
    conn.execute(
        """
        UPDATE document_texts
        SET
            announcement_id = ?,
            file_id = ?,
            document_name = ?,
            document_path = ?,
            source_archive_path = ?,
            path_inside_archive = ?,
            ovos_notice_url = ?,
            materials_url = ?,
            ovos_notice_published_at = ?,
            materials_downloaded_at = ?,
            raw_text_path = ?,
            clean_text_path = ?,
            page_count = ?,
            parse_status = ?,
            parse_error = ?,
            has_text = ?,
            is_scanned = ?,
            ocr_status = ?,
            is_relevant = ?,
            relevance_score = ?,
            document_type = ?,
            document_role_rank = ?,
            project_scope_hint = ?,
            profile_hint = ?,
            classification_confidence = ?,
            classification_reason = ?,
            classification_signals_json = ?,
            special_materials_detected_json = ?,
            manual_review_flag = ?,
            manual_review_reason = ?,
            created_at = ?,
            updated_at = ?
        WHERE id = ?
        """,
        payload + (document_text_id,),
    )
    return document_text_id


def replace_document_fragments(
    conn: sqlite3.Connection,
    document_text_id: int,
    fragments: list[DocumentFragmentRecord],
) -> list[int]:
    conn.execute("DELETE FROM document_fragments WHERE document_text_id = ?", (document_text_id,))
    fragment_ids: list[int] = []
    for item in fragments:
        cursor = conn.execute(
            """
            INSERT INTO document_fragments (
                document_text_id, announcement_id, file_id, fragment_index, fragment_text,
                page_from, page_to, char_start, char_end, selection_reason, parse_quality,
                fragment_kind, fragment_format, topic_primary, topic_secondary_json,
                fragment_role, source_scope, fact_candidate_types_json, fact_extraction_mode,
                brief_extractive, brief_status, evidence_priority, evidence_reason,
                llm_action, fragment_confidence,
                inline_blocks_json, is_duplicate, duplicate_of_fragment_id, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                document_text_id,
                item.announcement_id,
                item.file_id,
                item.fragment_index,
                item.fragment_text,
                item.page_from,
                item.page_to,
                item.char_start,
                item.char_end,
                item.selection_reason,
                item.parse_quality,
                item.fragment_kind,
                item.fragment_format,
                item.topic_primary,
                _json_dumps(item.topic_secondary_json),
                item.fragment_role,
                item.source_scope,
                _json_dumps(item.fact_candidate_types_json),
                item.fact_extraction_mode,
                item.brief_extractive,
                item.brief_status,
                item.evidence_priority,
                item.evidence_reason,
                item.llm_action,
                item.fragment_confidence,
                _json_dumps(item.inline_blocks_json),
                item.is_duplicate,
                item.duplicate_of_fragment_id,
                item.created_at,
            ),
        )
        fragment_ids.append(int(cursor.lastrowid))
    return fragment_ids


def replace_document_facts(
    conn: sqlite3.Connection,
    document_text_id: int,
    facts: list[DocumentFactRecord],
) -> list[int]:
    conn.execute("DELETE FROM document_facts WHERE document_text_id = ?", (document_text_id,))
    announcement_row = conn.execute(
        "SELECT announcement_id FROM document_texts WHERE id = ?",
        (document_text_id,),
    ).fetchone()
    if announcement_row is None:
        raise ValueError(f"document_text_id={document_text_id} not found")

    fact_ids: list[int] = []
    for item in facts:
        cursor = conn.execute(
            """
            INSERT INTO document_facts (
                document_text_id, fragment_id, announcement_id, fact_type, fact_subtype,
                object_type, object_key, raw_text, normalized_value_json, display_value,
                unit, time_scope, confidence, is_project_total, page_from, page_to, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                document_text_id,
                item.fragment_id,
                item.announcement_id,
                item.fact_type,
                item.fact_subtype,
                item.object_type,
                item.object_key,
                item.raw_text,
                _json_dumps(item.normalized_value_json),
                item.display_value,
                item.unit,
                item.time_scope,
                item.confidence,
                item.is_project_total,
                item.page_from,
                item.page_to,
                item.created_at,
            ),
        )
        fact_ids.append(int(cursor.lastrowid))
    return fact_ids


def replace_source_chunks(
    conn: sqlite3.Connection,
    document_text_id: int,
    chunks: list[SourceChunkRecord],
    *,
    chunking_profile: str | None = None,
) -> list[str]:
    if chunks:
        profiles = sorted({item.chunking_profile or "legacy_v1" for item in chunks})
        placeholders = ",".join("?" for _ in profiles)
        conn.execute(
            f"""
            DELETE FROM source_chunks
            WHERE document_text_id = ?
              AND IFNULL(chunking_profile, 'legacy_v1') IN ({placeholders})
            """,
            (document_text_id, *profiles),
        )
    elif chunking_profile:
        conn.execute(
            """
            DELETE FROM source_chunks
            WHERE document_text_id = ?
              AND IFNULL(chunking_profile, 'legacy_v1') = ?
            """,
            (document_text_id, chunking_profile),
        )
    else:
        conn.execute("DELETE FROM source_chunks WHERE document_text_id = ?", (document_text_id,))
    source_ids: list[str] = []
    for item in chunks:
        conn.execute(
            """
            INSERT INTO source_chunks (
                source_id, announcement_id, document_text_id, file_id, file_name,
                document_type, document_role_rank, document_set_type, section_path,
                page_start, page_end, chunk_index, chunk_hash, chunk_kind,
                extraction_source, retrieval_scope, indexing_tier, table_role,
                chunking_profile, embedding_version, topic_hint, text_quality_flags_json, text,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                item.source_id,
                item.announcement_id,
                item.document_text_id,
                item.file_id,
                item.file_name,
                item.document_type,
                item.document_role_rank,
                item.document_set_type,
                item.section_path,
                item.page_start,
                item.page_end,
                item.chunk_index,
                item.chunk_hash,
                item.chunk_kind,
                item.extraction_source,
                item.retrieval_scope,
                item.indexing_tier,
                item.table_role,
                item.chunking_profile,
                item.embedding_version,
                item.topic_hint,
                _json_dumps(item.text_quality_flags_json),
                item.text,
                item.created_at,
                item.updated_at,
            ),
        )
        source_ids.append(item.source_id)
    return source_ids


def upsert_project_card(conn: sqlite3.Connection, item: ProjectCardForUpsert) -> int:
    existing = conn.execute(
        "SELECT id FROM project_cards WHERE announcement_id = ?",
        (item.announcement_id,),
    ).fetchone()

    payload = (
        item.announcement_id,
        item.project_title,
        item.project_title_source,
        _json_dumps(item.customer_json),
        _json_dumps(item.basin_json),
        _json_dumps(item.port_json),
        _json_dumps(item.region_json),
        _json_dumps(item.object_location_json),
        _json_dumps(item.project_kind_json),
        _json_dumps(item.cargo_types_json),
        _json_dumps(item.cargo_capacities_json),
        _json_dumps(item.annual_capacity_total_json),
        _json_dumps(item.timeline_json),
        _json_dumps(item.operating_mode_json),
        _json_dumps(item.staff_count_json),
        _json_dumps(item.berths_json),
        _json_dumps(item.warehouses_json),
        _json_dumps(item.rail_json),
        _json_dumps(item.vessels_json),
        _json_dumps(item.equipment_json),
        _json_dumps(item.special_materials_detected_json),
        _json_dumps(item.additional_findings_json),
        item.document_set_type,
        item.project_scope_type,
        item.profile_type,
        item.project_profile_type,
        item.project_profile_confidence,
        item.profile_requires_custom_schema,
        item.profile_detection_reason,
        item.card_confidence,
        item.needs_manual_review,
        _json_dumps(item.manual_review_reasons_json),
        _json_dumps(item.supporting_fragment_ids_json),
        _json_dumps(item.source_document_ids_json),
        item.last_updated_at,
    )

    if existing is None:
        cursor = conn.execute(
            """
            INSERT INTO project_cards (
                announcement_id, project_title, project_title_source, customer_json, basin_json,
                port_json, region_json, object_location_json, project_kind_json, cargo_types_json,
                cargo_capacities_json, annual_capacity_total_json, timeline_json, operating_mode_json,
                staff_count_json, berths_json, warehouses_json, rail_json, vessels_json, equipment_json,
                special_materials_detected_json, additional_findings_json, document_set_type,
                project_scope_type, profile_type, project_profile_type,
                project_profile_confidence, profile_requires_custom_schema, profile_detection_reason,
                card_confidence, needs_manual_review, manual_review_reasons_json,
                supporting_fragment_ids_json, source_document_ids_json, last_updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            payload,
        )
        return int(cursor.lastrowid)

    project_card_id = int(existing["id"])
    conn.execute(
        """
        UPDATE project_cards
        SET
            announcement_id = ?,
            project_title = ?,
            project_title_source = ?,
            customer_json = ?,
            basin_json = ?,
            port_json = ?,
            region_json = ?,
            object_location_json = ?,
            project_kind_json = ?,
            cargo_types_json = ?,
            cargo_capacities_json = ?,
            annual_capacity_total_json = ?,
            timeline_json = ?,
            operating_mode_json = ?,
            staff_count_json = ?,
            berths_json = ?,
            warehouses_json = ?,
            rail_json = ?,
            vessels_json = ?,
            equipment_json = ?,
            special_materials_detected_json = ?,
            additional_findings_json = ?,
            document_set_type = ?,
            project_scope_type = ?,
            profile_type = ?,
            project_profile_type = ?,
            project_profile_confidence = ?,
            profile_requires_custom_schema = ?,
            profile_detection_reason = ?,
            card_confidence = ?,
            needs_manual_review = ?,
            manual_review_reasons_json = ?,
            supporting_fragment_ids_json = ?,
            source_document_ids_json = ?,
            last_updated_at = ?
        WHERE id = ?
        """,
        payload + (project_card_id,),
    )
    return project_card_id
