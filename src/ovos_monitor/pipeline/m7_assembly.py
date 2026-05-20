from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from datetime import UTC, datetime
from typing import Any

from ovos_monitor.pipeline.m7_card_policy import (
    APPLICABILITY_NOT_APPLICABLE,
    APPLICABILITY_OPTIONAL,
    CARD_CARGO_CAPACITY_FIELDS,
    card_field_applicability,
    not_applicable_card_fields,
)
from ovos_monitor.pipeline.m7_validation import ValidatedExtractionValue
from ovos_monitor.pipeline.m7_retrieval import ANSWER_TOPICS
from ovos_monitor.pipeline.port_normalizer import canonical_key, load_port_list


CARD_EVIDENCE_TYPE = "card_evidence"
ANSWER_EVIDENCE_TYPE = "answer_evidence"

SINGLE_VALUE_FIELDS = {
    "project_name",
    "customer",
    "port",
    "object_location",
    "object_type",
    "work_type",
    "total_capacity",
}
LIST_VALUE_FIELDS = {"cargo_type", "cargo_capacities"}


def replace_card_evidence_and_project_card(
    conn: sqlite3.Connection,
    *,
    announcement_id: int,
    values_by_field: dict[str, list[ValidatedExtractionValue]],
    extraction_method: str = "llm",
    model_name: str | None = None,
) -> list[str]:
    conn.execute(
        "DELETE FROM evidence_items WHERE announcement_id = ? AND evidence_type = ?",
        (int(announcement_id), CARD_EVIDENCE_TYPE),
    )
    conn.execute("DELETE FROM project_cards_v2 WHERE announcement_id = ?", (int(announcement_id),))

    values_by_field = filter_not_applicable_card_values(values_by_field)
    evidence_by_field: dict[str, list[dict[str, Any]]] = {}
    for field, values in values_by_field.items():
        valid_values = [value for value in values if value.validation_status == "valid"]
        if not valid_values:
            continue
        evidence_by_field[field] = []
        for value in valid_values:
            evidence_id = insert_evidence_item(
                conn,
                announcement_id=announcement_id,
                value=value,
                evidence_type=CARD_EVIDENCE_TYPE,
                extraction_method=extraction_method,
                model_name=model_name,
            )
            evidence_by_field[field].append({"evidence_id": evidence_id, "value": value})

    evidence_refs = [item["evidence_id"] for items in evidence_by_field.values() for item in items]
    field_json: dict[str, Any] = {}
    for field in [
        "project_name",
        "customer",
        "port",
        "object_location",
        "object_type",
        "work_type",
        "cargo_type",
        "total_capacity",
        "cargo_capacities",
    ]:
        assembled = assemble_card_field(field, evidence_by_field.get(field, []))
        field_json[field] = assembled

    apply_card_field_applicability_policy(field_json)
    review_reasons = build_card_review_reasons(field_json)
    status = determine_card_status(field_json, review_reasons)
    now = datetime.now(UTC).isoformat()
    conn.execute(
        """
        INSERT INTO project_cards_v2 (
            announcement_id, project_name_json, customer_json, port_json,
            object_location_json, object_type_json, work_type_json, cargo_type_json,
            total_capacity_json, cargo_capacities_json, document_set_type, status,
            review_reasons_json, evidence_refs_json, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            int(announcement_id),
            json.dumps(field_json["project_name"], ensure_ascii=False),
            json.dumps(field_json["customer"], ensure_ascii=False),
            json.dumps(field_json["port"], ensure_ascii=False),
            json.dumps(field_json["object_location"], ensure_ascii=False),
            json.dumps(field_json["object_type"], ensure_ascii=False),
            json.dumps(field_json["work_type"], ensure_ascii=False),
            json.dumps(field_json["cargo_type"], ensure_ascii=False),
            json.dumps(field_json["total_capacity"], ensure_ascii=False),
            json.dumps(field_json["cargo_capacities"], ensure_ascii=False),
            get_document_set_type(conn, announcement_id),
            status,
            json.dumps(review_reasons, ensure_ascii=False),
            json.dumps(evidence_refs, ensure_ascii=False),
            now,
            now,
        ),
    )
    conn.commit()
    return evidence_refs


def filter_not_applicable_card_values(
    values_by_field: dict[str, list[ValidatedExtractionValue]],
) -> dict[str, list[ValidatedExtractionValue]]:
    object_type = first_valid_normalized_card_value(values_by_field.get("object_type", []))
    fields_to_clear = not_applicable_card_fields(object_type)
    if not fields_to_clear:
        return values_by_field
    filtered = dict(values_by_field)
    for field in fields_to_clear:
        filtered[field] = []
    return filtered


def first_valid_normalized_card_value(values: list[ValidatedExtractionValue]) -> str | None:
    for value in values:
        if value.validation_status == "valid" and value.normalized_value:
            return str(value.normalized_value)
    return None


def build_card_review_reasons(field_json: dict[str, Any]) -> list[str]:
    review_reasons: list[str] = []
    port_present = field_json.get("port", {}).get("confidence") != "missing"
    port_or_location_present = (
        port_present or field_json.get("object_location", {}).get("confidence") != "missing"
    )
    for field, assembled in field_json.items():
        if field == "object_location" and port_present:
            continue
        if assembled.get("status") == "needs_review":
            review_reasons.append(f"{field}:conflict")
        if field in {"port", "object_location"} and port_or_location_present:
            continue
        if assembled.get("confidence") == "missing" and assembled.get("applicability") not in {
            APPLICABILITY_OPTIONAL,
            APPLICABILITY_NOT_APPLICABLE,
        }:
            review_reasons.append(f"{field}:missing")
    return review_reasons


def apply_card_field_applicability_policy(field_json: dict[str, Any]) -> None:
    object_type = normalized_object_type_from_card(field_json)
    for field in CARD_CARGO_CAPACITY_FIELDS:
        applicability = card_field_applicability(object_type, field)
        current = dict(field_json.get(field) or {})
        if applicability == APPLICABILITY_NOT_APPLICABLE:
            field_json[field] = {
                "value": [] if field in LIST_VALUE_FIELDS else None,
                "confidence": "missing",
                "evidence_refs": [],
                "status": APPLICABILITY_NOT_APPLICABLE,
                "applicability": applicability,
            }
            continue
        current["applicability"] = applicability
        if current.get("confidence") == "missing" and applicability == APPLICABILITY_OPTIONAL:
            current["status"] = "optional_missing"
        field_json[field] = current


def normalized_object_type_from_card(field_json: dict[str, Any]) -> str | None:
    value = (field_json.get("object_type") or {}).get("value")
    if isinstance(value, str) and value:
        return value
    return "unknown"


def replace_failed_material_mismatch(
    conn: sqlite3.Connection,
    *,
    announcement_id: int,
    expected_title: str | None,
    detected_title: str | None,
    score: float | None,
    reason: str | None,
) -> None:
    conn.execute(
        "DELETE FROM evidence_items WHERE announcement_id = ?",
        (int(announcement_id),),
    )
    conn.execute("DELETE FROM answer_evidence_pack_topics WHERE announcement_id = ?", (int(announcement_id),))
    conn.execute("DELETE FROM answer_evidence_packs WHERE announcement_id = ?", (int(announcement_id),))
    conn.execute("DELETE FROM project_cards_v2 WHERE announcement_id = ?", (int(announcement_id),))

    site_metadata = load_site_metadata_for_failed_material(conn, announcement_id)
    missing_field = {"value": None, "confidence": "missing", "evidence_refs": [], "status": "missing"}
    project_name_field = site_metadata_field(site_metadata.get("project_name"), "project_name")
    customer_field = site_metadata_field(site_metadata.get("customer"), "customer")
    review_reasons = [
        "material_identity:mismatch",
        "site_metadata_only",
        "source_documents_not_confirmed",
        f"expected_title:{expected_title or ''}",
        f"detected_title:{detected_title or ''}",
        f"score:{score if score is not None else ''}",
        f"reason:{reason or ''}",
    ]
    now = datetime.now(UTC).isoformat()
    conn.execute(
        """
        INSERT INTO project_cards_v2 (
            announcement_id, project_name_json, customer_json, port_json,
            object_location_json, object_type_json, work_type_json, cargo_type_json,
            total_capacity_json, cargo_capacities_json, document_set_type, status,
            review_reasons_json, evidence_refs_json, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            int(announcement_id),
            json.dumps(project_name_field, ensure_ascii=False),
            json.dumps(customer_field, ensure_ascii=False),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps({**missing_field, "value": []}, ensure_ascii=False),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps({**missing_field, "value": []}, ensure_ascii=False),
            get_document_set_type(conn, announcement_id),
            "failed_material_mismatch",
            json.dumps(review_reasons, ensure_ascii=False),
            json.dumps([], ensure_ascii=False),
            now,
            now,
        ),
    )
    conn.execute(
        """
        INSERT INTO answer_evidence_packs (
            announcement_id, status, global_notes_json, evidence_refs_json, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            int(announcement_id),
            "failed_material_mismatch",
            json.dumps(review_reasons, ensure_ascii=False),
            json.dumps([], ensure_ascii=False),
            now,
            now,
        ),
    )
    conn.commit()


def load_site_metadata_for_failed_material(conn: sqlite3.Connection, announcement_id: int) -> dict[str, str | None]:
    row = conn.execute(
        """
        SELECT
            a.title AS announcement_title,
            a.customer AS announcement_customer,
            md.material_identity_expected_title AS expected_title,
            md.materials_match_title AS materials_match_title,
            md.activity_name AS activity_name,
            md.customer_details_candidate AS customer_details_candidate,
            md.customer_details AS customer_details
        FROM announcements a
        LEFT JOIN monitoring_details md ON md.announcement_id = a.id
        WHERE a.id = ?
        """,
        (int(announcement_id),),
    ).fetchone()
    if row is None:
        return {"project_name": None, "customer": None}
    project_name = first_clean_text(
        row["expected_title"],
        row["materials_match_title"],
        row["announcement_title"],
        row["activity_name"],
    )
    customer = first_clean_text(
        row["announcement_customer"],
        row["customer_details_candidate"],
        row["customer_details"],
    )
    return {"project_name": project_name, "customer": customer}


def site_metadata_field(value: str | None, field_name: str) -> dict[str, Any]:
    if not value:
        return {"value": None, "confidence": "missing", "evidence_refs": [], "status": "missing"}
    return {
        "value": value,
        "confidence": "medium",
        "evidence_refs": [],
        "status": "needs_review",
        "source": "site_metadata",
        "resolution_note": f"{field_name}_from_site_metadata_only_material_mismatch",
        "validation_errors": ["material_mismatch_not_confirmed_in_source_documents"],
    }


def first_clean_text(*values: Any) -> str | None:
    for value in values:
        cleaned = clean_site_metadata_text(value)
        if cleaned:
            return cleaned
    return None


def clean_site_metadata_text(value: Any) -> str | None:
    text = " ".join(str(value or "").split()).strip(" .;:-")
    return text or None


def replace_failed_source_profile_issue(
    conn: sqlite3.Connection,
    *,
    announcement_id: int,
    status: str,
    chunking_profile: str,
    source_chunks_total: int,
    active_profile_chunks: int,
    indexed_active_profile_chunks: int,
    legacy_chunks: int,
    document_texts_available: int,
) -> None:
    conn.execute(
        "DELETE FROM evidence_items WHERE announcement_id = ?",
        (int(announcement_id),),
    )
    conn.execute("DELETE FROM answer_evidence_pack_topics WHERE announcement_id = ?", (int(announcement_id),))
    conn.execute("DELETE FROM answer_evidence_packs WHERE announcement_id = ?", (int(announcement_id),))
    conn.execute("DELETE FROM project_cards_v2 WHERE announcement_id = ?", (int(announcement_id),))

    missing_field = {"value": None, "confidence": "missing", "evidence_refs": []}
    review_reasons = [
        f"source_profile:{status}",
        f"chunking_profile:{chunking_profile}",
        f"source_chunks_total:{source_chunks_total}",
        f"active_profile_chunks:{active_profile_chunks}",
        f"indexed_active_profile_chunks:{indexed_active_profile_chunks}",
        f"legacy_chunks:{legacy_chunks}",
        f"document_texts_available:{document_texts_available}",
    ]
    now = datetime.now(UTC).isoformat()
    card_status = "failed_source_profile_gap"
    conn.execute(
        """
        INSERT INTO project_cards_v2 (
            announcement_id, project_name_json, customer_json, port_json,
            object_location_json, object_type_json, work_type_json, cargo_type_json,
            total_capacity_json, cargo_capacities_json, document_set_type, status,
            review_reasons_json, evidence_refs_json, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            int(announcement_id),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps({**missing_field, "value": []}, ensure_ascii=False),
            json.dumps(missing_field, ensure_ascii=False),
            json.dumps({**missing_field, "value": []}, ensure_ascii=False),
            get_document_set_type(conn, announcement_id),
            card_status,
            json.dumps(review_reasons, ensure_ascii=False),
            json.dumps([], ensure_ascii=False),
            now,
            now,
        ),
    )
    conn.execute(
        """
        INSERT INTO answer_evidence_packs (
            announcement_id, status, global_notes_json, evidence_refs_json, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            int(announcement_id),
            card_status,
            json.dumps(review_reasons, ensure_ascii=False),
            json.dumps([], ensure_ascii=False),
            now,
            now,
        ),
    )
    conn.commit()


def replace_answer_evidence_pack(
    conn: sqlite3.Connection,
    *,
    announcement_id: int,
    values_by_topic: dict[str, list[ValidatedExtractionValue]],
    extraction_method: str = "llm",
    model_name: str | None = None,
) -> list[str]:
    conn.execute(
        "DELETE FROM evidence_items WHERE announcement_id = ? AND evidence_type = ?",
        (int(announcement_id), ANSWER_EVIDENCE_TYPE),
    )
    conn.execute("DELETE FROM answer_evidence_pack_topics WHERE announcement_id = ?", (int(announcement_id),))
    conn.execute("DELETE FROM answer_evidence_packs WHERE announcement_id = ?", (int(announcement_id),))

    evidence_by_topic: dict[str, list[str]] = {}
    for topic, values in values_by_topic.items():
        valid_values = dedupe_answer_values([value for value in values if value.validation_status == "valid"])
        if not valid_values:
            continue
        evidence_by_topic[topic] = []
        for value in valid_values:
            evidence_id = insert_evidence_item(
                conn,
                announcement_id=announcement_id,
                value=value,
                evidence_type=ANSWER_EVIDENCE_TYPE,
                extraction_method=extraction_method,
                model_name=model_name,
                topic=topic,
                brief=make_extractive_brief(value.quote),
                importance=importance_from_confidence(value.confidence),
            )
            evidence_by_topic[topic].append(evidence_id)

    all_refs = [evidence_id for refs in evidence_by_topic.values() for evidence_id in refs]
    now = datetime.now(UTC).isoformat()
    status = "verified" if len(evidence_by_topic) >= 4 else "partial" if evidence_by_topic else "failed"
    cursor = conn.execute(
        """
        INSERT INTO answer_evidence_packs (
            announcement_id, status, global_notes_json, evidence_refs_json,
            created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            int(announcement_id),
            status,
            json.dumps([], ensure_ascii=False),
            json.dumps(all_refs, ensure_ascii=False),
            now,
            now,
        ),
    )
    pack_id = int(cursor.lastrowid)

    for topic in ANSWER_TOPICS:
        refs = evidence_by_topic.get(topic, [])
        coverage_status = "present" if refs else "missing"
        conn.execute(
            """
            INSERT INTO answer_evidence_pack_topics (
                pack_id, announcement_id, topic, coverage_status, summary,
                evidence_refs_json, notes_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                pack_id,
                int(announcement_id),
                topic,
                coverage_status,
                build_topic_summary(conn, refs),
                json.dumps(refs, ensure_ascii=False),
                json.dumps([], ensure_ascii=False),
                now,
                now,
            ),
        )
    conn.commit()
    return all_refs


def insert_evidence_item(
    conn: sqlite3.Connection,
    *,
    announcement_id: int,
    value: ValidatedExtractionValue,
    evidence_type: str,
    extraction_method: str,
    model_name: str | None,
    topic: str | None = None,
    brief: str | None = None,
    importance: str | None = None,
) -> str:
    source = conn.execute(
        """
        SELECT file_id, document_type, document_role_rank, document_set_type,
               section_path, page_start, page_end, chunk_kind
        FROM source_chunks
        WHERE source_id = ?
        """,
        (value.source_id,),
    ).fetchone()
    if source is None:
        raise ValueError(f"source_id not found for evidence: {value.source_id}")

    evidence_id = build_evidence_id(
        announcement_id=announcement_id,
        evidence_type=evidence_type,
        field=value.field_or_topic if evidence_type == CARD_EVIDENCE_TYPE else None,
        topic=topic,
        source_id=value.source_id,
        quote=value.quote,
    )
    now = datetime.now(UTC).isoformat()
    conn.execute(
        """
        INSERT INTO evidence_items (
            evidence_id, announcement_id, source_id, context_source_ids_json, file_id, document_type,
            document_role_rank, document_set_type, section_path, page_start,
            page_end, chunk_kind, evidence_type, field, topic, quote, brief,
            extracted_value_json, normalized_value_json, confidence, importance,
            extraction_method, model_name, validation_status, validation_errors_json,
            created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(evidence_id) DO UPDATE SET
            context_source_ids_json = excluded.context_source_ids_json,
            quote = excluded.quote,
            brief = excluded.brief,
            extracted_value_json = excluded.extracted_value_json,
            normalized_value_json = excluded.normalized_value_json,
            confidence = excluded.confidence,
            importance = excluded.importance,
            validation_status = excluded.validation_status,
            validation_errors_json = excluded.validation_errors_json,
            updated_at = excluded.updated_at
        """,
        (
            evidence_id,
            int(announcement_id),
            value.source_id,
            json.dumps(value.context_source_ids or [value.source_id], ensure_ascii=False),
            int(source["file_id"]) if source["file_id"] is not None else None,
            source["document_type"],
            source["document_role_rank"],
            source["document_set_type"],
            source["section_path"],
            source["page_start"],
            source["page_end"],
            source["chunk_kind"],
            evidence_type,
            value.field_or_topic if evidence_type == CARD_EVIDENCE_TYPE else None,
            topic,
            value.quote,
            brief,
            json.dumps(value.raw_value, ensure_ascii=False),
            json.dumps(value.normalized_value, ensure_ascii=False),
            value.confidence,
            importance,
            extraction_method,
            model_name,
            value.validation_status,
            json.dumps(value.validation_errors, ensure_ascii=False),
            now,
            now,
        ),
    )
    return evidence_id


def make_extractive_brief(text: str, max_chars: int = 420) -> str:
    clean = " ".join(str(text or "").split())
    if len(clean) <= max_chars:
        return clean
    return clean[: max_chars - 1].rstrip() + "…"


def importance_from_confidence(confidence: str) -> str:
    if confidence == "high":
        return "core"
    if confidence == "medium":
        return "supporting"
    return "low"


def build_topic_summary(conn: sqlite3.Connection, evidence_refs: list[str]) -> str | None:
    if not evidence_refs:
        return None
    placeholders = ",".join("?" for _ in evidence_refs)
    rows = conn.execute(
        f"""
        SELECT brief, quote
        FROM evidence_items
        WHERE evidence_id IN ({placeholders})
        ORDER BY id ASC
        LIMIT 2
        """,
        evidence_refs,
    ).fetchall()
    parts = [row["brief"] or make_extractive_brief(row["quote"], max_chars=260) for row in rows]
    return " ".join(part for part in parts if part) or None


def assemble_card_field(field: str, items: list[dict[str, Any]]) -> dict[str, Any]:
    if not items:
        return {"value": None, "confidence": "missing", "evidence_refs": [], "status": "missing"}
    values = [item["value"] for item in items]
    evidence_refs = dedupe_values([item["evidence_id"] for item in items])
    if field in LIST_VALUE_FIELDS:
        merged: list[Any] = []
        seen: set[str] = set()
        for value in values:
            normalized = value.normalized_value
            normalized_items = normalized if isinstance(normalized, list) else [normalized]
            for normalized_item in normalized_items:
                key = json.dumps(normalized_item, ensure_ascii=False, sort_keys=True)
                if key in seen:
                    continue
                seen.add(key)
                merged.append(normalized_item)
        return {
            "value": merged,
            "confidence": best_confidence(values),
            "evidence_refs": evidence_refs,
            "status": "valid",
        }

    if field == "object_location":
        return assemble_object_location_field(values, evidence_refs)
    if field == "port":
        compatible_ports = assemble_compatible_ports(values, evidence_refs)
        if compatible_ports is not None:
            return compatible_ports
    if field == "customer":
        compatible_customer = assemble_compatible_customer(values, evidence_refs)
        if compatible_customer is not None:
            return compatible_customer
    if field == "object_type":
        voted_object_type = assemble_voted_object_type(values, evidence_refs)
        if voted_object_type is not None:
            return voted_object_type
        compatible_object_type = assemble_compatible_object_type(values, evidence_refs)
        if compatible_object_type is not None:
            return compatible_object_type
    if field == "total_capacity":
        compatible_capacity = assemble_compatible_capacity(values, evidence_refs)
        if compatible_capacity is not None:
            return compatible_capacity
    if field == "work_type":
        voted_work_type = assemble_voted_work_type(values, evidence_refs)
        if voted_work_type is not None:
            return voted_work_type
        preferred_work_type = assemble_preferred_work_type(values, evidence_refs)
        if preferred_work_type is not None:
            return preferred_work_type

    unique_values = dedupe_values([value.normalized_value for value in values])
    if len(unique_values) > 1:
        return {
            "value": None,
            "confidence": "low",
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "needs_review",
            "resolution_note": "conflicting_values",
        }
    if field == "project_name":
        validation_errors = dedupe_values(
            error
            for value in values
            for error in (value.validation_errors or [])
        )
        if "site_title_not_confirmed_in_source" in validation_errors:
            return {
                "value": unique_values[0],
                "confidence": best_confidence(values),
                "evidence_refs": evidence_refs,
                "status": "needs_review",
                "resolution_note": "site_title_not_confirmed_in_source",
                "validation_errors": validation_errors,
            }
    if field == "port":
        validation_errors = dedupe_values(
            error
            for value in values
            for error in (value.validation_errors or [])
        )
        if "unknown_port_name" in validation_errors:
            return {
                "value": unique_values[0],
                "confidence": best_confidence(values),
                "evidence_refs": evidence_refs,
                "status": "needs_review",
                "resolution_note": "unknown_port_name",
                "normalization_status": "unknown_port_name",
                "validation_errors": validation_errors,
            }
    return {
        "value": unique_values[0],
        "confidence": best_confidence(values),
        "evidence_refs": evidence_refs,
        "status": "valid",
    }


def assemble_compatible_customer(values: list[ValidatedExtractionValue], evidence_refs: list[str]) -> dict[str, Any] | None:
    unique_values = dedupe_values([value.normalized_value for value in values])
    if len(unique_values) <= 1:
        return None
    role_preferred = choose_preferred_customer_by_role(values)
    if role_preferred is not None:
        return {
            "value": role_preferred.normalized_value,
            "confidence": role_preferred.confidence,
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "valid",
            "resolution_note": "selected_technical_customer_over_subdocument_customer",
        }
    best_explicit = choose_single_high_confidence_value(values)
    if best_explicit is not None:
        return {
            "value": best_explicit.normalized_value,
            "confidence": best_explicit.confidence,
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "valid",
            "resolution_note": "selected_single_high_confidence_customer",
        }
    if not customer_values_are_compatible(unique_values):
        return None
    best_value = max((str(value) for value in unique_values), key=len)
    return {
        "value": best_value,
        "confidence": best_confidence(values),
        "evidence_refs": evidence_refs,
        "candidates": unique_values,
        "status": "valid",
        "resolution_note": "merged_compatible_customer_names",
    }


def customer_values_are_compatible(values: list[Any]) -> bool:
    keys = [customer_name_key(str(value)) for value in values if value]
    if len(keys) <= 1 or any(not key for key in keys):
        return False
    longest = max(keys, key=len)
    return all(longest.startswith(key) or key.startswith(longest) or key in longest for key in keys)


def customer_name_key(value: str) -> str:
    clean = normalize_evidence_quote_key(value)
    clean = re.sub(r"\b(ооо|ао|зао|пао|фгуп|муп|ип)\b", " ", clean)
    return re.sub(r"\s+", " ", clean).strip()


def choose_preferred_customer_by_role(values: list[ValidatedExtractionValue]) -> ValidatedExtractionValue | None:
    role_markers = (
        "застройщик (технический заказчик)",
        "технический заказчик",
        "застройщик",
    )
    preferred = [
        value
        for value in values
        if any(marker in normalize_evidence_quote_key(value.quote) for marker in role_markers)
    ]
    if not preferred:
        return None
    confidence_order = {"high": 3, "medium": 2, "low": 1, "missing": 0}
    preferred.sort(key=lambda item: confidence_order.get(item.confidence, 0), reverse=True)
    return preferred[0]


def assemble_compatible_ports(values: list[ValidatedExtractionValue], evidence_refs: list[str]) -> dict[str, Any] | None:
    unique_values = dedupe_values([value.normalized_value for value in values])
    if len(unique_values) <= 1:
        return None
    if len(unique_values) > 30:
        return None
    validation_errors = dedupe_values(
        error
        for value in values
        for error in (value.validation_errors or [])
    )
    if "unknown_port_name" in validation_errors:
        return {
            "value": "; ".join(str(item) for item in unique_values),
            "confidence": best_confidence(values),
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "needs_review",
            "resolution_note": "unknown_port_name",
            "normalization_status": "unknown_port_name",
            "validation_errors": validation_errors,
        }
    known_port_keys = {canonical_key(port) for port in load_port_list() if canonical_key(port)}
    unique_keys = [canonical_key(str(value)) for value in unique_values if value]
    if unique_keys and all(key in known_port_keys for key in unique_keys):
        return {
            "value": "; ".join(str(item) for item in unique_values),
            "confidence": best_confidence(values),
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "valid",
            "resolution_note": "merged_multi_port_project",
        }
    keys = [normalize_evidence_quote_key(str(value)) for value in unique_values if value]
    if not keys:
        return None
    quote_keys = [normalize_evidence_quote_key(value.quote) for value in values if value.quote]
    if not all(any(key and token in quote_key for token in key.split()[:2]) for key, quote_key in zip(keys, quote_keys, strict=False)):
        return None
    return {
        "value": "; ".join(str(item) for item in unique_values),
        "confidence": best_confidence(values),
        "evidence_refs": evidence_refs,
        "candidates": unique_values,
        "status": "valid",
        "resolution_note": "merged_multi_port_project",
    }


def assemble_voted_object_type(values: list[ValidatedExtractionValue], evidence_refs: list[str]) -> dict[str, Any] | None:
    unique_values = dedupe_values([value.normalized_value for value in values])
    if len(unique_values) <= 1:
        return None
    scored = sorted(
        ((object_type_vote_score(value), -index, value) for index, value in enumerate(values)),
        key=lambda item: (item[0], item[1]),
        reverse=True,
    )
    if not scored:
        return None
    best_score, _index, best = scored[0]
    second_score = scored[1][0] if len(scored) > 1 else -999.0
    if best_score < 50 or best_score - second_score < 8:
        return None
    return {
        "value": best.normalized_value,
        "confidence": best_confidence(values),
        "evidence_refs": evidence_refs,
        "candidates": unique_values,
        "status": "valid",
        "resolution_note": "selected_by_object_type_voting",
    }


def object_type_vote_score(value: ValidatedExtractionValue) -> float:
    object_type = str(value.normalized_value or "")
    quote = normalize_evidence_quote_key(" ".join(str(part or "") for part in (value.raw_value, value.normalized_value, value.quote)))
    score = {"high": 18.0, "medium": 10.0, "low": 3.0}.get(value.confidence, 0.0)
    score += {
        "non_typical": 24.0,
        "dredging_area": 22.0,
        "shore_protection": 20.0,
        "port_wide_infrastructure": 18.0,
        "bunkering_or_ship_supply": 18.0,
        "port_service_activity": 18.0,
        "conveyor_infrastructure": 16.0,
        "rail_infrastructure": 14.0,
        "warehouse_or_storage": 12.0,
        "hydrotechnical_structure": 12.0,
        "berth": 10.0,
        "terminal_complex": 8.0,
    }.get(object_type, 0.0)
    if object_type == "dredging_area" and any(marker in quote for marker in ("дноуглуб", "поддержание глубин", "поддержание проектных глубин", "поддержанию проектных глубин", "поддержания проектных глубин")):
        score += 45.0
    if object_type == "non_typical" and any(marker in quote for marker in ("приплав", "аквакультур", "искусственный земельный участок")):
        score += 38.0
    if object_type == "conveyor_infrastructure" and any(marker in quote for marker in ("конвейер", "транспортер", "эстакад", "линия отгрузки", "линии отгрузки")):
        score += 36.0
    if object_type == "terminal_complex" and any(marker in quote for marker in ("дноуглуб", "поддержание глубин", "приплав", "аквакультур", "искусственный земельный участок")):
        score -= 35.0
    if object_type == "terminal_complex" and any(marker in quote for marker in ("терминал", "перегрузочный комплекс", "перевалочный комплекс")):
        score += 12.0
    if object_type == "berth" and any(marker in quote for marker in ("причал", "причальн")):
        score += 12.0
    if object_type == "berth" and any(marker in quote for marker in ("поддержание проектных глубин", "поддержанию проектных глубин", "приплав")):
        score -= 18.0
    return score


def assemble_compatible_object_type(values: list[ValidatedExtractionValue], evidence_refs: list[str]) -> dict[str, Any] | None:
    unique_values = dedupe_values([value.normalized_value for value in values])
    if len(unique_values) <= 1:
        return None
    for service_type in ("bunkering_or_ship_supply", "port_service_activity", "non_typical"):
        preferred_service = choose_preferred_object_type(values, service_type)
        if preferred_service is None:
            continue
        return {
            "value": preferred_service,
            "confidence": best_confidence(values),
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "valid",
            "resolution_note": "selected_service_object_type",
        }
    preferred_berth = choose_preferred_object_type(values, "berth")
    if preferred_berth is not None and "terminal_complex" in {str(item) for item in unique_values}:
        berth_quotes = " ".join(
            normalize_evidence_quote_key(value.quote)
            for value in values
            if value.normalized_value == "berth"
        )
        if any(
            marker in berth_quotes
            for marker in (
                "наименование объекта",
                "название проекта",
                "реконструкция причала",
                "строительство причала",
                "причал для маломерных судов",
            )
        ):
            return {
                "value": preferred_berth,
                "confidence": best_confidence(values),
                "evidence_refs": evidence_refs,
                "candidates": unique_values,
                "status": "valid",
                "resolution_note": "selected_project_berth_over_terminal_context",
            }
    berth_component_types = {
        "cargo_front",
        "warehouse_or_storage",
        "rail_infrastructure",
        "conveyor_infrastructure",
        "hydrotechnical_structure",
    }
    if preferred_berth is not None and (set(str(item) for item in unique_values) - {"berth"}).issubset(berth_component_types):
        return {
            "value": preferred_berth,
            "confidence": best_confidence(values),
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "valid",
            "resolution_note": "selected_berth_over_component_object_types",
        }
    preferred_terminal = choose_preferred_object_type(values, "terminal_complex")
    if preferred_terminal is not None and object_type_values_are_compatible(unique_values):
        return {
            "value": preferred_terminal,
            "confidence": best_confidence(values),
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "valid",
            "resolution_note": "selected_terminal_over_component_object_types",
        }
    if object_type_values_are_compatible(unique_values):
        preferred = "terminal_complex" if "terminal_complex" in unique_values else str(unique_values[0])
        return {
            "value": preferred,
            "confidence": best_confidence(values),
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "valid",
            "resolution_note": "merged_compatible_object_type",
        }
    return None


def assemble_voted_work_type(values: list[ValidatedExtractionValue], evidence_refs: list[str]) -> dict[str, Any] | None:
    unique_values = dedupe_values([value.normalized_value for value in values])
    if len(unique_values) <= 1:
        return None
    scored = sorted(
        ((work_type_vote_score(value), -index, value) for index, value in enumerate(values)),
        key=lambda item: (item[0], item[1]),
        reverse=True,
    )
    if not scored:
        return None
    best_score, _index, best = scored[0]
    second_score = scored[1][0] if len(scored) > 1 else -999.0
    if best_score < 30 or best_score - second_score < 6:
        return None
    return {
        "value": best.normalized_value,
        "confidence": best_confidence(values),
        "evidence_refs": evidence_refs,
        "candidates": unique_values,
        "status": "valid",
        "resolution_note": "selected_by_work_type_voting",
    }


def work_type_vote_score(value: ValidatedExtractionValue) -> float:
    work_type = str(value.normalized_value or "")
    quote = normalize_evidence_quote_key(" ".join(str(part or "") for part in (value.raw_value, value.normalized_value, value.quote)))
    score = {"high": 18.0, "medium": 10.0, "low": 3.0}.get(value.confidence, 0.0)
    if work_type == "dredging_maintenance" and any(marker in quote for marker in ("дноуглуб", "поддержание глубин", "поддержание проектных глубин", "поддержанию проектных глубин", "поддержания проектных глубин")):
        score += 48.0
    if work_type == "current_activity" and any(marker in quote for marker in ("обоснование хозяйственной деятельности", "деятельность по эксплуатации", "эксплуатации рейдов приплава", "план ларн", "пларн")):
        score += 34.0
    if work_type == "new_construction" and any(marker in quote for marker in ("новое строительство", "строительство объекта", "создание искусственного земельного участка", "формирование искусственного земельного участка")):
        score += 36.0
    if work_type == "capacity_expansion" and any(marker in quote for marker in ("расширен", "увеличен", "увеличение мощ", "повышение пропуск", "дополнительн")):
        score += 38.0
    if work_type == "reconstruction" and any(marker in quote for marker in ("реконструкц", "модернизац", "техническое перевооруж")):
        score += 28.0
    if work_type == "reconstruction" and any(marker in quote for marker in ("автомобильных дорог", "территориальными управлениями", "объектов капитального ремонта")):
        score -= 35.0
    if work_type == "current_activity" and any(marker in quote for marker in ("поддержание проектных глубин", "поддержанию проектных глубин", "дноуглуб")):
        score -= 18.0
    return score


def object_type_values_are_compatible(values: list[Any]) -> bool:
    value_set = {str(value) for value in values}
    if "terminal_complex" in value_set:
        component_types = {
            "berth",
            "cargo_front",
            "warehouse_or_storage",
            "rail_infrastructure",
            "conveyor_infrastructure",
            "hydrotechnical_structure",
            "port_wide_infrastructure",
            "dredging_area",
        }
        return bool(value_set - {"terminal_complex"}) and (value_set - {"terminal_complex"}).issubset(component_types)
    return False


def choose_preferred_object_type(values: list[ValidatedExtractionValue], target: str) -> str | None:
    target_values = [value for value in values if value.normalized_value == target]
    if not target_values:
        return None
    if target in {"bunkering_or_ship_supply", "port_service_activity", "non_typical"}:
        return target
    if target == "terminal_complex":
        target_quote = " ".join(normalize_evidence_quote_key(value.quote) for value in target_values)
        if any(marker in target_quote for marker in ("терминал", "перегрузочный комплекс", "комплекс")):
            return target
    if target == "berth":
        target_quote = " ".join(normalize_evidence_quote_key(value.quote) for value in target_values)
        if "причал" in target_quote or "причальн" in target_quote:
            return target
        return target
    return None


def assemble_compatible_capacity(values: list[ValidatedExtractionValue], evidence_refs: list[str]) -> dict[str, Any] | None:
    unique_values = dedupe_values([value.normalized_value for value in values])
    if len(unique_values) <= 1:
        return None
    preferred_total = choose_preferred_total_capacity(values)
    if preferred_total is not None:
        return {
            "value": preferred_total.normalized_value,
            "confidence": preferred_total.confidence,
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "valid",
            "resolution_note": "selected_total_capacity_over_component_values",
        }
    if not capacity_values_are_compatible(unique_values):
        return None
    preferred = max(unique_values, key=lambda item: len(str(item.get("source_text", ""))) if isinstance(item, dict) else 0)
    return {
        "value": preferred,
        "confidence": best_confidence(values),
        "evidence_refs": evidence_refs,
        "candidates": unique_values,
        "status": "valid",
        "resolution_note": "merged_compatible_capacity_values",
    }


def capacity_values_are_compatible(values: list[Any]) -> bool:
    comparable: list[tuple[float, str]] = []
    for value in values:
        if not isinstance(value, dict):
            return False
        numeric = value.get("value")
        unit = value.get("unit")
        if numeric is None or not unit:
            return False
        try:
            comparable.append((round(float(numeric), 6), str(unit)))
        except (TypeError, ValueError):
            return False
    return len(set(comparable)) == 1


def choose_preferred_total_capacity(values: list[ValidatedExtractionValue]) -> ValidatedExtractionValue | None:
    capacity_values = [value for value in values if isinstance(value.normalized_value, dict)]
    if len(capacity_values) <= 1:
        return None
    scored = sorted(
        ((total_capacity_preference_score(value), index, value) for index, value in enumerate(capacity_values)),
        key=lambda item: (item[0], -item[1]),
        reverse=True,
    )
    if scored:
        best_score, _index, best_value = scored[0]
        second_score = scored[1][0] if len(scored) > 1 else -999.0
        if best_score >= 2.0 and best_score - second_score >= 0.75:
            return best_value
    same_unit = {str(value.normalized_value.get("unit")) for value in capacity_values}
    if len(same_unit) == 1 and all(total_capacity_preference_score(value) >= 1.5 for value in capacity_values):
        try:
            return max(capacity_values, key=lambda item: float(item.normalized_value.get("value") or 0))
        except (TypeError, ValueError):
            return None
    return None


def total_capacity_preference_score(value: ValidatedExtractionValue) -> float:
    quote = normalize_evidence_quote_key(value.quote)
    score = 0.0
    strong_total_markers = (
        "общий годовой грузооборот",
        "общий расчетный грузооборот",
        "общий грузооборот",
        "общая проектная мощность",
        "общая мощность",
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
    if any(marker in quote for marker in strong_total_markers):
        score += 3.0
    if "годовой грузооборот" in quote or "т/год" in quote or "тонн в год" in quote:
        score += 0.8
    if any(marker in quote for marker in ("составляет", "составит", "принята", "принятый", "планируем")):
        score += 0.4
    component_markers = (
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
    if any(marker in quote for marker in component_markers):
        score -= 3.0
    if any(marker in quote for marker in ("компрессор", "насос", "кран", "т/ч", "тонн/ч", "м3/мин")):
        score -= 4.0
    return score


def assemble_preferred_work_type(values: list[ValidatedExtractionValue], evidence_refs: list[str]) -> dict[str, Any] | None:
    unique_values = dedupe_values([value.normalized_value for value in values])
    if len(unique_values) <= 1:
        return None
    current_activity_values = [value for value in values if value.normalized_value == "current_activity"]
    if current_activity_values and any(
        marker in normalize_evidence_quote_key(value.quote)
        for value in current_activity_values
        for marker in ("обоснование хозяйственной деятельности", "осуществления деятельности", "для осуществления деятельности")
    ):
        return {
            "value": "current_activity",
            "confidence": best_confidence(current_activity_values),
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "valid",
            "resolution_note": "selected_current_activity_for_business_justification",
        }
    reconstruction_values = [value for value in values if value.normalized_value == "reconstruction"]
    if reconstruction_values and any(
        marker in normalize_evidence_quote_key(value.quote)
        for value in reconstruction_values
        for marker in (
            "вид строительства реконструкция",
            "проектом предусмотрена реконструкция",
            "реконструируемый",
            "реконструкция объекта",
        )
    ):
        return {
            "value": "reconstruction",
            "confidence": best_confidence(reconstruction_values),
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "valid",
            "resolution_note": "selected_reconstruction_over_generic_construction_mentions",
        }
    return None


def assemble_object_location_field(values: list[ValidatedExtractionValue], evidence_refs: list[str]) -> dict[str, Any]:
    unique_values = dedupe_values([value.normalized_value for value in values])
    if len(unique_values) <= 1:
        return {
            "value": unique_values[0] if unique_values else None,
            "confidence": best_confidence(values),
            "evidence_refs": evidence_refs,
            "status": "valid" if unique_values else "missing",
        }
    if all(is_project_location_quote(value.quote) for value in values) or object_location_values_are_compatible(unique_values):
        return {
            "value": "; ".join(str(item) for item in unique_values),
            "confidence": best_confidence(values),
            "evidence_refs": evidence_refs,
            "candidates": unique_values,
            "status": "valid",
            "resolution_note": "merged_project_location_details",
        }
    return {
        "value": None,
        "confidence": "low",
        "evidence_refs": evidence_refs,
        "candidates": unique_values,
        "status": "needs_review",
        "resolution_note": "conflicting_values",
    }


def object_location_values_are_compatible(values: list[Any]) -> bool:
    if not values or len(values) > 10:
        return False
    core_location_markers = (
        "порт",
        "акватор",
        "залив",
        "море",
        "река",
        "причал",
        "ковш",
    )
    location_markers = core_location_markers + (
        "район",
        "мыс",
        "буг",
        "колено",
        "берег",
        "участок",
        "территор",
        "область",
        "город",
        "мурманск",
        "ростов",
        "высоцк",
        "выборг",
        "приморск",
        "усть-луга",
        "санкт-петербург",
        "тамань",
        "таман",
        "темрюк",
        "краснодар",
        "волна",
        "черн",
        "полуостров",
        "побереж",
        "рпк",
        "координат",
        "сш",
        "вд",
    )
    keys = [normalize_evidence_quote_key(str(value)) for value in values]
    coordinate_re = re.compile(r"\d{2}\s*\d{2}|[ns]\b|[ew]\b", re.IGNORECASE)
    has_core = any(any(marker in key for marker in core_location_markers) for key in keys)
    if not has_core:
        return False
    return all(any(marker in key for marker in location_markers) or bool(coordinate_re.search(key)) for key in keys)


def choose_single_high_confidence_value(values: list[ValidatedExtractionValue]) -> ValidatedExtractionValue | None:
    high_values = [value for value in values if value.confidence == "high"]
    if len(high_values) != 1:
        return None
    high_value = high_values[0]
    other_values = [value for value in values if value is not high_value]
    if not other_values:
        return None
    if all(value.confidence in {"low", "missing"} for value in other_values):
        return high_value
    return None


def determine_card_status(field_json: dict[str, Any], review_reasons: list[str]) -> str:
    port_present = field_json.get("port", {}).get("confidence") != "missing"
    if any(
        item.get("status") == "needs_review"
        for field, item in field_json.items()
        if not (field == "object_location" and port_present)
    ):
        return "needs_review"
    if missing_core_card_fields(field_json):
        filled = sum(1 for item in field_json.values() if item.get("confidence") != "missing")
        return "partial" if filled >= 2 else "needs_review" if filled > 0 else "failed"
    blocking_reasons = [
        reason
        for reason in review_reasons
        if reason not in {"cargo_capacities:missing"}
    ]
    if blocking_reasons:
        return "partial"
    if all_core_requirements_met(field_json):
        return "verified"
    filled = sum(1 for item in field_json.values() if item.get("confidence") != "missing")
    if filled >= 2:
        return "partial"
    if filled > 0:
        return "needs_review"
    return "failed"


def missing_core_card_fields(field_json: dict[str, Any]) -> bool:
    required = ("project_name", "customer", "object_type", "work_type")
    if any(field_json.get(field, {}).get("confidence") == "missing" for field in required):
        return True
    port_present = field_json.get("port", {}).get("confidence") != "missing"
    location_present = field_json.get("object_location", {}).get("confidence") != "missing"
    return not (port_present or location_present)


def all_core_requirements_met(field_json: dict[str, Any]) -> bool:
    return not missing_core_card_fields(field_json)


def best_confidence(values: list[ValidatedExtractionValue]) -> str:
    order = {"high": 3, "medium": 2, "low": 1, "missing": 0}
    best = max((value.confidence for value in values), key=lambda item: order.get(item, 0))
    return best


def dedupe_values(values: list[Any]) -> list[Any]:
    output: list[Any] = []
    seen: set[str] = set()
    for value in values:
        key = json.dumps(value, ensure_ascii=False, sort_keys=True)
        if key in seen:
            continue
        seen.add(key)
        output.append(value)
    return output


def dedupe_answer_values(values: list[ValidatedExtractionValue]) -> list[ValidatedExtractionValue]:
    output: list[ValidatedExtractionValue] = []
    seen: set[str] = set()
    for value in values:
        key = normalize_evidence_quote_key(value.quote)
        if not key:
            key = json.dumps(value.normalized_value, ensure_ascii=False, sort_keys=True)
        topic_key = f"{value.field_or_topic}:{key}"
        if topic_key in seen:
            continue
        duplicate_index = find_near_duplicate_answer(output, value.field_or_topic, key)
        if duplicate_index is not None:
            existing = output[duplicate_index]
            if len(key) > len(normalize_evidence_quote_key(existing.quote)):
                output[duplicate_index] = value
            continue
        seen.add(topic_key)
        output.append(value)
    return output


def find_near_duplicate_answer(values: list[ValidatedExtractionValue], topic: str, key: str) -> int | None:
    if not key:
        return None
    for index, value in enumerate(values):
        if value.field_or_topic != topic:
            continue
        existing_key = normalize_evidence_quote_key(value.quote)
        if not existing_key:
            continue
        if key in existing_key or existing_key in key:
            return index
        if answer_quote_overlap(key, existing_key) >= 0.82:
            return index
    return None


def answer_quote_overlap(left: str, right: str) -> float:
    left_tokens = set(re.findall(r"[a-zа-я0-9]{4,}", left))
    right_tokens = set(re.findall(r"[a-zа-я0-9]{4,}", right))
    if not left_tokens or not right_tokens:
        return 0.0
    return len(left_tokens & right_tokens) / min(len(left_tokens), len(right_tokens))


def normalize_evidence_quote_key(text: str) -> str:
    clean = str(text or "").lower().replace("ё", "е")
    clean = re.sub(r"[^0-9a-zа-я]+", " ", clean)
    return re.sub(r"\s+", " ", clean).strip()


def is_project_location_quote(text: str) -> bool:
    clean = normalize_evidence_quote_key(text)
    markers = (
        "участок проектирования расположен",
        "участок проектирования располагается",
        "в административном отношении участок расположен",
        "объект расположен",
        "проектируемый объект расположен",
        "площадка расположена",
        "территория проектирования",
        "место реализации",
        "место размещения",
        "акватория морского порта",
        "территория порта",
    )
    return any(marker in clean for marker in markers)


def build_evidence_id(
    *,
    announcement_id: int,
    evidence_type: str,
    field: str | None,
    topic: str | None,
    source_id: str,
    quote: str,
) -> str:
    prefix = "card" if evidence_type == CARD_EVIDENCE_TYPE else "answer"
    logical = field or topic or "unknown"
    digest = hashlib.sha1(f"{source_id}\n{quote}".encode("utf-8", errors="ignore")).hexdigest()[:12]
    return f"ev_{prefix}_{int(announcement_id)}_{logical}_{digest}"


def get_document_set_type(conn: sqlite3.Connection, announcement_id: int) -> str | None:
    row = conn.execute(
        """
        SELECT document_set_type
        FROM source_chunks
        WHERE announcement_id = ? AND document_set_type IS NOT NULL
        GROUP BY document_set_type
        ORDER BY COUNT(*) DESC
        LIMIT 1
        """,
        (int(announcement_id),),
    ).fetchone()
    if row is None:
        return None
    return row["document_set_type"]
