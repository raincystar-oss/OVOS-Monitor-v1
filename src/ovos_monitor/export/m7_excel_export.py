from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path
from typing import Any

from openpyxl import Workbook

from ovos_monitor.pipeline.document_structure import (
    evidence_use_for_section,
    fact_gate_for_section,
)

SPECIAL_MATERIAL_COLUMNS = [
    ("has_situational_plan", "situational_plan"),
    ("has_berth_passport", "berth_passport"),
    ("has_transshipment_contract", "transshipment_contract"),
    ("has_layout_scheme", "layout_scheme"),
    ("has_equipment_sheet", "equipment_sheet"),
    ("has_working_tech_maps", "working_tech_maps"),
]

MATERIALS_COLUMNS = [
    "announcement_id",
    "project_title",
    "customer",
    "basin",
    "port",
    "cargo_types",
    "project_kind",
    "ovos_notice_url",
    "materials_url",
    "ovos_notice_published_at",
    "materials_downloaded_at",
    "file_id",
    "document_name",
    "document_path",
    "file_ext",
    "file_size_bytes",
    "page_count",
    "source_archive_path",
    "path_inside_archive",
    "source_url",
    "download_url",
    "parse_status",
    "parse_error",
    "has_text",
    "is_scanned",
    "ocr_status",
    "is_relevant",
    "relevance_score",
    "document_type",
    "document_role_rank",
    "project_scope_hint",
    "profile_hint",
    "classification_confidence",
    "classification_reason",
    "has_situational_plan",
    "has_berth_passport",
    "has_transshipment_contract",
    "has_layout_scheme",
    "has_equipment_sheet",
    "has_working_tech_maps",
    "special_materials_detected",
    "manual_review_flag",
    "manual_review_reason",
    "notes",
]

PROJECTS_COLUMNS = [
    "announcement_id",
    "project_title",
    "customer",
    "port",
    "region",
    "object_location",
    "project_kind",
    "cargo_types",
    "annual_capacity_value",
    "annual_capacity_unit",
    "annual_capacity_raw",
    "annual_capacity_confidence",
    "service_operation_type",
    "service_ports",
    "service_area",
    "affected_berths_or_exclusions",
    "cargo_or_product",
    "vessel_operation_context",
    "profile_note",
    "document_set_type",
    "project_scope_type",
    "profile_type",
    "project_profile_type",
    "project_profile_confidence",
    "profile_requires_custom_schema",
    "profile_detection_reason",
    "card_confidence",
    "needs_manual_review",
    "manual_review_reasons",
    "source_document_count",
    "supporting_fragment_count",
    "ovos_notice_url",
    "materials_url",
    "last_updated_at",
]

CLASSIFICATION_REVIEW_COLUMNS = [
    "announcement_id",
    "project_title",
    "document_set_type",
    "project_scope_type",
    "profile_type",
    "file_id",
    "document_name",
    "document_path",
    "file_ext",
    "page_count",
    "document_type",
    "document_role_rank",
    "project_scope_hint",
    "profile_hint",
    "classification_confidence",
    "classification_reason",
    "is_relevant",
    "relevance_score",
    "exclude_flag",
    "exclude_reason",
    "parse_status",
    "manual_review_flag",
    "manual_review_reason",
    "fragment_id",
    "fragment_index",
    "section_type",
    "section_heading",
    "section_confidence",
    "evidence_use",
    "fact_allowed",
    "fact_blocked_reason",
    "fragment_selection_reason",
    "fragment_parse_quality",
    "fragment_preview",
]

DOCUMENT_REVIEW_COLUMNS = [
    "announcement_id",
    "project_title",
    "document_set_type",
    "project_scope_type",
    "profile_type",
    "file_id",
    "document_name",
    "document_path",
    "file_ext",
    "page_count",
    "document_type",
    "document_role_rank",
    "project_scope_hint",
    "profile_hint",
    "classification_confidence",
    "classification_reason",
    "is_relevant",
    "relevance_score",
    "exclude_flag",
    "exclude_reason",
    "parse_status",
    "manual_review_flag",
    "manual_review_reason",
    "fragment_count",
    "fact_count",
]

EVIDENCE_PACK_COLUMNS = [
    "announcement_id",
    "project_title",
    "project_profile_type",
    "evidence_tier",
    "evidence_use",
    "llm_include",
    "llm_use",
    "fragment_id",
    "fragment_index",
    "file_id",
    "document_name",
    "document_type",
    "document_role_rank",
    "section_type",
    "section_heading",
    "section_confidence",
    "topic_primary",
    "fragment_role",
    "evidence_priority",
    "fact_id",
    "fact_type",
    "fact_subtype",
    "fact_value",
    "fact_unit",
    "fact_confidence",
    "evidence_value",
    "review_action",
    "review_reason",
    "low_value_reason",
    "source_priority",
    "selection_reason",
    "parse_quality",
    "fragment_preview",
    "fragment_text_full",
]

TABLE_CANDIDATE_COLUMNS = [
    "announcement_id",
    "project_title",
    "project_profile_type",
    "document_name",
    "document_type",
    "document_role_rank",
    "file_id",
    "document_text_id",
    "fragment_id",
    "fragment_index",
    "page_from",
    "page_to",
    "section_heading",
    "section_type",
    "topic_primary",
    "fragment_role",
    "current_evidence_action",
    "current_evidence_value",
    "current_fragment_role",
    "is_table_like",
    "table_detection_reason",
    "table_parse_quality",
    "table_topic_rule",
    "table_topic_confidence",
    "table_use_mode_rule",
    "table_use_reason",
    "table_review_recommendation",
    "table_review_recommendation_reason",
    "fragment_chars",
    "fragment_text_preview",
    "fragment_text_full",
]

QUALITY_SUMMARY_COLUMNS = [
    "announcement_id",
    "project_title",
    "project_profile_type",
    "quality_status",
    "error_count",
    "warning_count",
    "info_count",
    "primary_fact_rows",
    "answer_context_rows",
    "secondary_evidence_rows",
    "primary_documents",
    "fragments",
    "facts",
    "pending_files",
    "missing_expected_fields",
    "top_warnings",
]

QUALITY_REPORT_COLUMNS = [
    "announcement_id",
    "project_title",
    "project_profile_type",
    "severity",
    "check_area",
    "check_name",
    "issue",
    "metric_value",
    "expected",
    "details",
]

PRIMARY_PROFILE_DOCUMENT_TYPES = {
    "pz",
    "tx",
    "business_justification",
    "generic_project_doc",
    "pzu2",
}

SECONDARY_MODEL_FACT_TYPES = {"cargo_type", "annual_capacity", "line_capacity"}

MODEL_EVIDENCE_LIMITS = {
    "primary_fact": 40,
    "answer_context": 30,
    "secondary_evidence": 20,
    "excluded_debug": 0,
}


def export_m7_materials_registry(
    conn: sqlite3.Connection,
    output_path: str | Path,
    *,
    announcement_id: int | None = None,
) -> str:
    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)

    workbook = Workbook()
    default_sheet = workbook.active
    workbook.remove(default_sheet)

    materials_rows = build_materials_rows(conn, announcement_id=announcement_id)
    write_rows_sheet(workbook, "materials", MATERIALS_COLUMNS, materials_rows)
    write_dictionary_sheet(workbook, "dictionary", build_materials_dictionary_rows())

    workbook.save(output)
    return str(output)


def export_m7_project_registry(
    conn: sqlite3.Connection,
    output_path: str | Path,
    *,
    announcement_id: int | None = None,
) -> str:
    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)

    workbook = Workbook()
    default_sheet = workbook.active
    workbook.remove(default_sheet)

    project_rows = build_project_rows(conn, announcement_id=announcement_id)
    write_rows_sheet(workbook, "projects", PROJECTS_COLUMNS, project_rows)
    write_dictionary_sheet(workbook, "dictionary", build_projects_dictionary_rows())

    workbook.save(output)
    return str(output)


def export_m7_classification_review(
    conn: sqlite3.Connection,
    output_path: str | Path,
    *,
    announcement_ids: list[int] | None = None,
) -> str:
    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)

    workbook = Workbook()
    default_sheet = workbook.active
    workbook.remove(default_sheet)

    rows = build_classification_review_rows(conn, announcement_ids=announcement_ids)
    document_rows = build_document_review_rows(conn, announcement_ids=announcement_ids)
    evidence_rows = build_evidence_pack_rows(conn, announcement_ids=announcement_ids)
    review_evidence_rows = build_evidence_pack_rows(conn, announcement_ids=announcement_ids, include_rejected=True)
    rejected_rows = [row for row in review_evidence_rows if row.get("review_action") == "exclude"]
    table_candidate_rows = build_table_candidate_rows(conn, announcement_ids=announcement_ids, review_rows=review_evidence_rows)
    project_rows = build_project_review_rows(conn, announcement_ids=announcement_ids)
    quality_rows = build_quality_report_rows(conn, announcement_ids=announcement_ids)
    quality_summary_rows = build_quality_summary_rows(quality_rows, evidence_rows)
    write_rows_sheet(workbook, "classification_review", CLASSIFICATION_REVIEW_COLUMNS, rows)
    write_rows_sheet(workbook, "documents", DOCUMENT_REVIEW_COLUMNS, document_rows)
    write_rows_sheet(workbook, "evidence_pack", EVIDENCE_PACK_COLUMNS, evidence_rows)
    write_rows_sheet(workbook, "review_evidence_pack", EVIDENCE_PACK_COLUMNS, review_evidence_rows)
    write_rows_sheet(workbook, "rejected_fragments", EVIDENCE_PACK_COLUMNS, rejected_rows)
    write_rows_sheet(workbook, "table_candidates", TABLE_CANDIDATE_COLUMNS, table_candidate_rows)
    write_rows_sheet(workbook, "project_cards", PROJECTS_COLUMNS, project_rows)
    write_rows_sheet(workbook, "quality_summary", QUALITY_SUMMARY_COLUMNS, quality_summary_rows)
    write_rows_sheet(workbook, "quality_report", QUALITY_REPORT_COLUMNS, quality_rows)
    write_dictionary_sheet(workbook, "dictionary", build_classification_review_dictionary_rows())

    workbook.save(output)
    return str(output)


def build_project_review_rows(
    conn: sqlite3.Connection,
    *,
    announcement_ids: list[int] | None,
) -> list[dict[str, Any]]:
    if not announcement_ids:
        return build_project_rows(conn, announcement_id=None)
    rows: list[dict[str, Any]] = []
    for announcement_id in announcement_ids:
        rows.extend(build_project_rows(conn, announcement_id=announcement_id))
    return rows


def build_materials_rows(conn: sqlite3.Connection, *, announcement_id: int | None) -> list[dict[str, Any]]:
    sql = """
        SELECT
            dt.*,
            a.title AS project_title,
            f.file_ext,
            f.file_path AS file_path_from_files,
            d.materials_url AS download_url,
            d.bytes_downloaded AS file_size_bytes,
            pc.customer_json,
            pc.basin_json,
            pc.port_json,
            pc.project_kind_json,
            pc.cargo_types_json
        FROM document_texts dt
        JOIN announcements a ON a.id = dt.announcement_id
        LEFT JOIN files f ON f.id = dt.file_id
        LEFT JOIN downloads d ON d.id = f.download_id
        LEFT JOIN project_cards pc ON pc.announcement_id = dt.announcement_id
        WHERE (? IS NULL OR dt.announcement_id = ?)
        ORDER BY dt.announcement_id ASC, dt.id ASC
    """
    rows = conn.execute(sql, (announcement_id, announcement_id)).fetchall()
    result: list[dict[str, Any]] = []
    for row in rows:
        special_materials = parse_json_array(row["special_materials_detected_json"])
        result.append(
            {
                "announcement_id": row["announcement_id"],
                "project_title": row["project_title"] or "",
                "customer": extract_json_value(row["customer_json"]),
                "basin": extract_json_value(row["basin_json"]),
                "port": extract_json_value(row["port_json"]),
                "cargo_types": extract_json_display(row["cargo_types_json"]),
                "project_kind": extract_json_display_or_value(row["project_kind_json"]),
                "ovos_notice_url": row["ovos_notice_url"] or "",
                "materials_url": row["materials_url"] or "",
                "ovos_notice_published_at": row["ovos_notice_published_at"] or "",
                "materials_downloaded_at": row["materials_downloaded_at"] or "",
                "file_id": row["file_id"],
                "document_name": row["document_name"] or "",
                "document_path": row["document_path"] or row["file_path_from_files"] or "",
                "file_ext": row["file_ext"] or "",
                "file_size_bytes": row["file_size_bytes"],
                "page_count": row["page_count"],
                "source_archive_path": row["source_archive_path"] or "",
                "path_inside_archive": row["path_inside_archive"] or "",
                "source_url": "",
                "download_url": row["download_url"] or "",
                "parse_status": row["parse_status"] or "",
                "parse_error": row["parse_error"] or "",
                "has_text": int(row["has_text"] or 0),
                "is_scanned": int(row["is_scanned"] or 0),
                "ocr_status": row["ocr_status"] or "",
                "is_relevant": int(row["is_relevant"] or 0),
                "relevance_score": row["relevance_score"],
                "document_type": row["document_type"] or "",
                "document_role_rank": row["document_role_rank"] or "",
                "project_scope_hint": row["project_scope_hint"] or "",
                "profile_hint": row["profile_hint"] or "",
                "classification_confidence": row["classification_confidence"] or "",
                "classification_reason": row["classification_reason"] or "",
                "has_situational_plan": marker_to_int(special_materials, "situational_plan"),
                "has_berth_passport": marker_to_int(special_materials, "berth_passport"),
                "has_transshipment_contract": marker_to_int(special_materials, "transshipment_contract"),
                "has_layout_scheme": marker_to_int(special_materials, "layout_scheme"),
                "has_equipment_sheet": marker_to_int(special_materials, "equipment_sheet"),
                "has_working_tech_maps": marker_to_int(special_materials, "working_tech_maps"),
                "special_materials_detected": join_values(special_materials),
                "manual_review_flag": int(row["manual_review_flag"] or 0),
                "manual_review_reason": row["manual_review_reason"] or "",
                "notes": "",
            }
        )
    return result


def build_project_rows(conn: sqlite3.Connection, *, announcement_id: int | None) -> list[dict[str, Any]]:
    sql = """
        SELECT
            pc.*,
            a.post_url AS ovos_notice_url,
            md.materials_url
        FROM project_cards pc
        JOIN announcements a ON a.id = pc.announcement_id
        LEFT JOIN monitoring_details md ON md.announcement_id = pc.announcement_id
        WHERE (? IS NULL OR pc.announcement_id = ?)
        ORDER BY pc.announcement_id ASC
    """
    rows = conn.execute(sql, (announcement_id, announcement_id)).fetchall()
    result: list[dict[str, Any]] = []
    for row in rows:
        annual_capacity = parse_json_object(row["annual_capacity_total_json"])
        additional_findings = parse_json_object(row["additional_findings_json"])
        profile_card = parse_json_object(additional_findings.get("profile_card"))
        project_profile_type = row["project_profile_type"] or ""
        project_title = row["project_title"] or ""
        port_display = extract_json_display(row["port_json"])
        service_port_display = choose_service_port_display(
            project_title,
            port_display,
            extract_profile_card_field_display(profile_card, "ports"),
        )
        service_operation = extract_profile_card_field_summary(profile_card, "service_operation_summary")
        service_area = extract_profile_card_field_summary(profile_card, "service_area_summary")
        service_ports = compact_service_port_display(service_port_display)
        object_location = extract_json_value(row["object_location_json"])
        compact_object_location = (
            compact_service_area_display(object_location, service_area, service_ports)
            if project_profile_type == "service_company"
            else compact_nonterminal_location_display(object_location, profile_card, project_profile_type, project_title)
        )
        compact_port = (
            service_ports
            if project_profile_type == "service_company"
            else compact_nonterminal_port_display(
                project_profile_type,
                port_display,
                extract_profile_card_field_display(profile_card, "ports"),
                project_title,
            )
        )
        compact_customer = compact_customer_display(
            extract_json_value(row["customer_json"]),
            extract_profile_card_field_display(profile_card, "customer"),
            infer_legal_customer_from_title(project_title),
        )
        cargo_types = extract_json_display(row["cargo_types_json"])
        result.append(
            {
                "announcement_id": row["announcement_id"],
                "project_title": project_title,
                "customer": compact_customer,
                "basin": extract_json_value(row["basin_json"]),
                "port": compact_port,
                "region": extract_json_value(row["region_json"]),
                "object_location": compact_object_location,
                "project_kind": extract_json_display_or_value(row["project_kind_json"]),
                "ovos_notice_url": row["ovos_notice_url"] or "",
                "materials_url": row["materials_url"] or "",
                "cargo_types": cargo_types,
                "annual_capacity_value": annual_capacity.get("value"),
                "annual_capacity_unit": annual_capacity.get("unit") or "",
                "annual_capacity_raw": compact_annual_capacity_raw(annual_capacity),
                "annual_capacity_confidence": annual_capacity.get("confidence") or "",
                "timeline_summary": extract_json_summary(row["timeline_json"]),
                "operating_mode_summary": extract_json_summary(row["operating_mode_json"]),
                "staff_count_summary": extract_json_summary(row["staff_count_json"]),
                "berths_summary": extract_json_summary(row["berths_json"]),
                "warehouses_summary": extract_json_summary(row["warehouses_json"]),
                "rail_summary": extract_json_summary(row["rail_json"]),
                "vessels_summary": extract_json_summary(row["vessels_json"]),
                "equipment_summary": extract_json_summary(row["equipment_json"]),
                "special_materials_detected": extract_json_display(row["special_materials_detected_json"]),
                "profile_card_summary": extract_profile_card_summary(profile_card),
                "service_operation_summary": extract_profile_card_field_summary(profile_card, "service_operation_summary"),
                "service_area_summary": extract_profile_card_field_summary(profile_card, "service_area_summary"),
                "dredging_summary": extract_profile_card_field_summary(profile_card, "dredging_summary"),
                "port_area_summary": extract_profile_card_field_summary(profile_card, "port_area_summary"),
                "service_operation_type": service_operation if project_profile_type == "service_company" else "",
                "service_ports": service_ports if project_profile_type == "service_company" else "",
                "service_area": compact_object_location if project_profile_type == "service_company" else "",
                "affected_berths_or_exclusions": extract_profile_card_field_summary(profile_card, "affected_berths")
                if project_profile_type == "service_company"
                else "",
                "cargo_or_product": cargo_types if project_profile_type == "service_company" else "",
                "vessel_operation_context": extract_profile_card_field_summary(profile_card, "vessel_operation_context")
                if project_profile_type == "service_company"
                else "",
                "profile_note": build_project_profile_note(project_profile_type),
                "additional_findings": extract_json_summary(row["additional_findings_json"]),
                "document_set_type": row["document_set_type"] or "",
                "project_scope_type": row["project_scope_type"] or "",
                "profile_type": row["profile_type"] or "",
                "project_profile_type": project_profile_type,
                "project_profile_confidence": row["project_profile_confidence"] or "",
                "profile_requires_custom_schema": int(row["profile_requires_custom_schema"] or 0),
                "profile_detection_reason": row["profile_detection_reason"] or "",
                "card_confidence": row["card_confidence"] or "",
                "needs_manual_review": int(row["needs_manual_review"] or 0),
                "manual_review_reasons": join_values(parse_json_array(row["manual_review_reasons_json"])),
                "source_document_count": len(parse_json_array(row["source_document_ids_json"])),
                "supporting_fragment_count": len(parse_json_array(row["supporting_fragment_ids_json"])),
                "last_updated_at": row["last_updated_at"] or "",
            }
        )
    return result


def build_classification_review_rows(
    conn: sqlite3.Connection,
    *,
    announcement_ids: list[int] | None,
) -> list[dict[str, Any]]:
    filter_sql, params = build_ids_filter("dt.announcement_id", announcement_ids)
    sql = f"""
        SELECT
            dt.*,
            a.title AS project_title,
            f.file_ext,
            f.exclude_flag,
            f.exclude_reason,
            pc.document_set_type,
            pc.project_scope_type,
            pc.profile_type,
            df.id AS fragment_id,
            df.fragment_index,
            df.selection_reason AS fragment_selection_reason,
            df.parse_quality AS fragment_parse_quality,
            df.inline_blocks_json AS fragment_inline_blocks_json,
            df.fragment_text AS fragment_text
        FROM document_texts dt
        JOIN announcements a ON a.id = dt.announcement_id
        LEFT JOIN files f ON f.id = dt.file_id
        LEFT JOIN project_cards pc ON pc.announcement_id = dt.announcement_id
        LEFT JOIN document_fragments df ON df.document_text_id = dt.id
        WHERE 1 = 1
        {filter_sql}
        ORDER BY dt.announcement_id ASC, dt.file_id ASC, df.fragment_index ASC
    """
    rows = conn.execute(sql, params).fetchall()
    result: list[dict[str, Any]] = []
    for row in rows:
        section_data = parse_json_object(row["fragment_inline_blocks_json"])
        section_type = str(section_data.get("section_type") or "")
        section_heading = str(section_data.get("section_heading") or "")
        section_confidence = str(section_data.get("section_confidence") or "")
        fact_allowed, fact_blocked_reason = fact_gate_for_section(
            document_role_rank=row["document_role_rank"],
            section_type=section_type or None,
        )
        result.append(
            {
                "announcement_id": row["announcement_id"],
                "project_title": row["project_title"] or "",
                "document_set_type": row["document_set_type"] or "",
                "project_scope_type": row["project_scope_type"] or "",
                "profile_type": row["profile_type"] or "",
                "file_id": row["file_id"],
                "document_name": row["document_name"] or "",
                "document_path": row["document_path"] or "",
                "file_ext": row["file_ext"] or "",
                "page_count": row["page_count"],
                "document_type": row["document_type"] or "",
                "document_role_rank": row["document_role_rank"] or "",
                "project_scope_hint": row["project_scope_hint"] or "",
                "profile_hint": row["profile_hint"] or "",
                "classification_confidence": row["classification_confidence"] or "",
                "classification_reason": row["classification_reason"] or "",
                "is_relevant": int(row["is_relevant"] or 0),
                "relevance_score": row["relevance_score"],
                "exclude_flag": int(row["exclude_flag"] or 0),
                "exclude_reason": row["exclude_reason"] or "",
                "parse_status": row["parse_status"] or "",
                "manual_review_flag": int(row["manual_review_flag"] or 0),
                "manual_review_reason": row["manual_review_reason"] or "",
                "fragment_id": row["fragment_id"] or "",
                "fragment_index": row["fragment_index"] if row["fragment_index"] is not None else "",
                "section_type": section_type,
                "section_heading": section_heading,
                "section_confidence": section_confidence,
                "evidence_use": evidence_use_for_section(
                    document_role_rank=row["document_role_rank"],
                    section_type=section_type or None,
                ),
                "fact_allowed": int(fact_allowed),
                "fact_blocked_reason": "" if fact_allowed else fact_blocked_reason,
                "fragment_selection_reason": row["fragment_selection_reason"] or "",
                "fragment_parse_quality": row["fragment_parse_quality"] or "",
                "fragment_preview": make_text_preview(row["fragment_text"] or ""),
            }
        )
    return result


def build_document_review_rows(
    conn: sqlite3.Connection,
    *,
    announcement_ids: list[int] | None,
) -> list[dict[str, Any]]:
    filter_sql, params = build_ids_filter("dt.announcement_id", announcement_ids)
    rows = conn.execute(
        f"""
        SELECT
            dt.announcement_id,
            a.title AS project_title,
            pc.document_set_type,
            pc.project_scope_type,
            pc.profile_type,
            dt.file_id,
            dt.document_name,
            dt.document_path,
            f.file_ext,
            dt.page_count,
            dt.document_type,
            dt.document_role_rank,
            dt.project_scope_hint,
            dt.profile_hint,
            dt.classification_confidence,
            dt.classification_reason,
            dt.is_relevant,
            dt.relevance_score,
            f.exclude_flag,
            f.exclude_reason,
            dt.parse_status,
            dt.manual_review_flag,
            dt.manual_review_reason,
            COUNT(DISTINCT frag.id) AS fragment_count,
            COUNT(DISTINCT fact.id) AS fact_count
        FROM document_texts dt
        JOIN announcements a ON a.id = dt.announcement_id
        LEFT JOIN files f ON f.id = dt.file_id
        LEFT JOIN project_cards pc ON pc.announcement_id = dt.announcement_id
        LEFT JOIN document_fragments frag ON frag.document_text_id = dt.id
        LEFT JOIN document_facts fact ON fact.document_text_id = dt.id
        WHERE 1 = 1
        {filter_sql}
        GROUP BY dt.id
        ORDER BY dt.announcement_id ASC, dt.file_id ASC, dt.id ASC
        """,
        params,
    ).fetchall()
    return [
        {
            "announcement_id": row["announcement_id"],
            "project_title": row["project_title"] or "",
            "document_set_type": row["document_set_type"] or "",
            "project_scope_type": row["project_scope_type"] or "",
            "profile_type": row["profile_type"] or "",
            "file_id": row["file_id"],
            "document_name": row["document_name"] or "",
            "document_path": row["document_path"] or "",
            "file_ext": row["file_ext"] or "",
            "page_count": row["page_count"],
            "document_type": row["document_type"] or "",
            "document_role_rank": row["document_role_rank"] or "",
            "project_scope_hint": row["project_scope_hint"] or "",
            "profile_hint": row["profile_hint"] or "",
            "classification_confidence": row["classification_confidence"] or "",
            "classification_reason": row["classification_reason"] or "",
            "is_relevant": int(row["is_relevant"] or 0),
            "relevance_score": row["relevance_score"],
            "exclude_flag": int(row["exclude_flag"] or 0),
            "exclude_reason": row["exclude_reason"] or "",
            "parse_status": row["parse_status"] or "",
            "manual_review_flag": int(row["manual_review_flag"] or 0),
            "manual_review_reason": row["manual_review_reason"] or "",
            "fragment_count": int(row["fragment_count"] or 0),
            "fact_count": int(row["fact_count"] or 0),
        }
        for row in rows
    ]


def build_evidence_pack_rows(
    conn: sqlite3.Connection,
    *,
    announcement_ids: list[int] | None,
    include_rejected: bool = False,
) -> list[dict[str, Any]]:
    filter_sql, params = build_ids_filter("df.announcement_id", announcement_ids)
    sql = f"""
        SELECT
            df.id AS fragment_id,
            df.announcement_id,
            df.file_id,
            df.fragment_index,
            df.fragment_text,
            df.topic_primary,
            df.fragment_role,
            df.evidence_priority,
            df.selection_reason,
            df.parse_quality,
            df.inline_blocks_json,
            df.is_duplicate,
            dt.document_name,
            dt.document_type,
            dt.document_role_rank,
            a.title AS project_title,
            pc.project_profile_type,
            fact.id AS fact_id,
            fact.fact_type,
            fact.fact_subtype,
            fact.display_value AS fact_value,
            fact.unit AS fact_unit,
            fact.confidence AS fact_confidence
        FROM document_fragments df
        JOIN document_texts dt ON dt.id = df.document_text_id
        JOIN announcements a ON a.id = df.announcement_id
        LEFT JOIN project_cards pc ON pc.announcement_id = df.announcement_id
        LEFT JOIN document_facts fact ON fact.fragment_id = df.id
        WHERE 1 = 1
        {filter_sql}
        ORDER BY df.announcement_id ASC, df.file_id ASC, df.fragment_index ASC, fact.id ASC
    """
    rows = conn.execute(sql, params).fetchall()
    result: list[dict[str, Any]] = []
    for row in rows:
        section_data = parse_json_object(row["inline_blocks_json"])
        section_type = str(section_data.get("section_type") or "")
        section_heading = str(section_data.get("section_heading") or "")
        section_confidence = str(section_data.get("section_confidence") or "")
        evidence_use = evidence_use_for_section(
            document_role_rank=row["document_role_rank"],
            section_type=section_type or None,
        )
        evidence_tier = classify_evidence_tier(
            document_type=row["document_type"],
            document_role_rank=row["document_role_rank"],
            evidence_use=evidence_use,
            fact_type=row["fact_type"],
            has_fact=row["fact_id"] is not None,
            is_duplicate=int(row["is_duplicate"] or 0) == 1,
        )
        output_topic_primary = normalize_export_topic_for_profile(
            project_profile_type=str(row["project_profile_type"] or ""),
            topic_primary=str(row["topic_primary"] or section_type or ""),
            fact_type=str(row["fact_type"] or ""),
            fragment_text=str(row["fragment_text"] or ""),
        )
        output_row = {
            "announcement_id": row["announcement_id"],
            "project_title": row["project_title"] or "",
            "project_profile_type": row["project_profile_type"] or "",
            "evidence_tier": evidence_tier,
            "evidence_use": evidence_use,
            "llm_include": llm_include_for_evidence_tier(evidence_tier),
            "llm_use": llm_use_for_evidence_tier(evidence_tier),
            "fragment_id": row["fragment_id"],
            "fragment_index": row["fragment_index"],
            "file_id": row["file_id"],
            "document_name": row["document_name"] or "",
            "document_type": row["document_type"] or "",
            "document_role_rank": row["document_role_rank"] or "",
            "section_type": section_type,
            "section_heading": section_heading,
            "section_confidence": section_confidence,
            "topic_primary": output_topic_primary,
            "fragment_role": row["fragment_role"] or "",
            "evidence_priority": row["evidence_priority"] or "",
            "fact_id": row["fact_id"] or "",
            "fact_type": row["fact_type"] or "",
            "fact_subtype": row["fact_subtype"] or "",
            "fact_value": row["fact_value"] or "",
            "fact_unit": row["fact_unit"] or "",
            "fact_confidence": row["fact_confidence"] or "",
            "source_priority": evidence_source_priority(evidence_tier),
            "selection_reason": row["selection_reason"] or "",
            "parse_quality": row["parse_quality"] or "",
            "fragment_preview": make_text_preview(row["fragment_text"] or "", max_chars=1000),
            "fragment_text_full": make_text_preview(row["fragment_text"] or "", max_chars=32000),
        }
        review = evaluate_export_evidence_row(output_row)
        output_row.update(review)
        if output_row["review_action"] == "exclude":
            output_row["llm_include"] = 0
            output_row["llm_use"] = "debug_only"
            output_row["evidence_tier"] = "excluded_debug"
            output_row["source_priority"] = 9
        elif output_row["review_action"] == "demote":
            output_row["llm_include"] = 0
            output_row["llm_use"] = "review_only"
        if include_rejected or output_row["review_action"] == "keep":
            result.append(output_row)
    if include_rejected:
        return result
    return limit_and_dedupe_evidence_rows(result)


def build_table_candidate_rows(
    conn: sqlite3.Connection,
    *,
    announcement_ids: list[int] | None,
    review_rows: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    review_by_fragment: dict[int, dict[str, Any]] = {}
    for row in review_rows or []:
        fragment_id = row.get("fragment_id")
        if fragment_id in (None, ""):
            continue
        current = review_by_fragment.get(int(fragment_id))
        if current is None or evidence_review_rank(row) < evidence_review_rank(current):
            review_by_fragment[int(fragment_id)] = row

    filter_sql, params = build_ids_filter("df.announcement_id", announcement_ids)
    rows = conn.execute(
        f"""
        SELECT
            df.id AS fragment_id,
            df.document_text_id,
            df.announcement_id,
            df.file_id,
            df.fragment_index,
            df.fragment_text,
            df.page_from,
            df.page_to,
            df.inline_blocks_json,
            df.topic_primary,
            df.fragment_role,
            dt.document_name,
            dt.document_type,
            dt.document_role_rank,
            a.title AS project_title,
            pc.project_profile_type
        FROM document_fragments df
        JOIN document_texts dt ON dt.id = df.document_text_id
        JOIN announcements a ON a.id = df.announcement_id
        LEFT JOIN project_cards pc ON pc.announcement_id = df.announcement_id
        WHERE 1 = 1
        {filter_sql}
        ORDER BY df.announcement_id ASC, df.file_id ASC, df.fragment_index ASC
        """,
        params,
    ).fetchall()

    result: list[dict[str, Any]] = []
    for row in rows:
        text = str(row["fragment_text"] or "")
        table_meta = classify_table_candidate(text)
        if not table_meta["is_table_like"]:
            continue
        section_data = parse_json_object(row["inline_blocks_json"])
        review = review_by_fragment.get(int(row["fragment_id"]), {})
        recommendation, recommendation_reason = recommend_table_review_action(
            table_use_mode=str(table_meta["table_use_mode_rule"] or ""),
            current_evidence_action=str(review.get("review_action") or ""),
            document_role_rank=str(row["document_role_rank"] or ""),
        )
        result.append(
            {
                "announcement_id": row["announcement_id"],
                "project_title": row["project_title"] or "",
                "project_profile_type": row["project_profile_type"] or "",
                "document_name": row["document_name"] or "",
                "document_type": row["document_type"] or "",
                "document_role_rank": row["document_role_rank"] or "",
                "file_id": row["file_id"],
                "document_text_id": row["document_text_id"],
                "fragment_id": row["fragment_id"],
                "fragment_index": row["fragment_index"],
                "page_from": row["page_from"],
                "page_to": row["page_to"],
                "section_heading": str(section_data.get("section_heading") or ""),
                "section_type": str(section_data.get("section_type") or ""),
                "topic_primary": row["topic_primary"] or "",
                "fragment_role": row["fragment_role"] or "",
                "current_evidence_action": review.get("review_action", ""),
                "current_evidence_value": review.get("evidence_value", ""),
                "current_fragment_role": row["fragment_role"] or "",
                "is_table_like": int(table_meta["is_table_like"]),
                "table_detection_reason": table_meta["table_detection_reason"],
                "table_parse_quality": table_meta["table_parse_quality"],
                "table_topic_rule": table_meta["table_topic_rule"],
                "table_topic_confidence": table_meta["table_topic_confidence"],
                "table_use_mode_rule": table_meta["table_use_mode_rule"],
                "table_use_reason": table_meta["table_use_reason"],
                "table_review_recommendation": recommendation,
                "table_review_recommendation_reason": recommendation_reason,
                "fragment_chars": len(text),
                "fragment_text_preview": make_text_preview(text, max_chars=2500),
                "fragment_text_full": make_text_preview(text, max_chars=32000),
            }
        )
    return result


def evidence_review_rank(row: dict[str, Any]) -> int:
    action = str(row.get("review_action") or "")
    if action == "keep":
        return 0
    if action == "demote":
        return 1
    if action == "exclude":
        return 2
    return 3


def recommend_table_review_action(
    *,
    table_use_mode: str,
    current_evidence_action: str,
    document_role_rank: str,
) -> tuple[str, str]:
    if table_use_mode == "table_noise":
        return "exclude_table", "rule_mode_table_noise"
    if document_role_rank == "exclude_from_primary_profile":
        return "manual_review_only", "document_excluded_from_primary_profile"
    if table_use_mode == "table_fact_extractable":
        if current_evidence_action == "keep":
            return "candidate_fact_review", "explicit_table_fact_signal_in_kept_fragment"
        return "manual_fact_review", "explicit_table_fact_signal_but_fragment_not_kept"
    if table_use_mode == "table_as_evidence":
        if current_evidence_action == "keep":
            return "keep_as_evidence_context", "useful_table_context_already_kept"
        if current_evidence_action == "demote":
            return "review_as_secondary_context", "useful_table_context_demoted_by_evidence_review"
        return "manual_review_only", "useful_topic_but_current_evidence_review_excludes"
    return "manual_review_only", "unknown_table_review_state"


def evaluate_export_evidence_row(row: dict[str, Any]) -> dict[str, str]:
    text = normalize_dedupe_text(str(row.get("fragment_text_full") or row.get("fragment_preview") or ""))
    topic = str(row.get("topic_primary") or row.get("section_type") or "")
    fact_type = str(row.get("fact_type") or "")
    tier = str(row.get("evidence_tier") or "")
    fragment_role = str(row.get("fragment_role") or "")
    evidence_priority = str(row.get("evidence_priority") or "")
    document_name = str(row.get("document_name") or "")
    project_profile_type = str(row.get("project_profile_type") or "")
    if not text:
        return evidence_review("exclude", "exclude", "empty_fragment", "empty fragment")
    if tier == "excluded_debug":
        return evidence_review("exclude", "exclude", "excluded_debug_tier", "legacy evidence tier excludes row")
    if fragment_role == "noise" or evidence_priority == "exclude":
        return evidence_review("exclude", "exclude", "fragment_marked_noise", "fragment annotation marks this row as noise")
    if document_name.startswith("EXCLUDE_") and not is_stale_exclude_name_overridden(row):
        return evidence_review("exclude", "exclude", "excluded_document_name", "document is explicitly marked EXCLUDE")
    if is_contact_or_organization_address_export_context(text):
        return evidence_review("exclude", "exclude", "contact_or_org_address_block", "contact/address block is not project-site evidence")
    if is_natural_conditions_export_context(text):
        return evidence_review("exclude", "exclude", "natural_conditions_context", "geology/natural conditions are not KB project evidence")
    if project_profile_type == "service_company" and is_terminal_topic_noise_for_service(topic, fact_type, text):
        return evidence_review("exclude", "exclude", "service_terminal_topic_noise", "terminal infrastructure topic is not core service-company evidence")
    if project_profile_type == "dredging_maintenance" and is_terminal_topic_noise_for_dredging(topic, fact_type, text):
        return evidence_review("exclude", "exclude", "dredging_terminal_topic_noise", "terminal cargo/capacity topic is not core dredging evidence")
    if looks_like_export_noise(text):
        return evidence_review("exclude", "exclude", "clear_noise", "normative/ecology/safety/auxiliary noise")
    if len(text) < 120 and not fact_type and not (
        project_profile_type == "service_company" and topic == "cargo" and is_service_cargo_table_row(text)
    ):
        return evidence_review("exclude", "exclude", "short_context_without_fact", "short fragment without structured fact")
    if topic in {"location", "berths"} and is_coordinate_or_boundary_context(text):
        return evidence_review("low", "demote", "coordinate_or_boundary_context", "coordinate/boundary list is weak review-only evidence")
    if fact_type in {"annual_capacity", "line_capacity"} or topic == "capacity":
        if not (
            project_profile_type == "service_company" and is_service_capacity_or_cargo_volume_context(text)
        ) and not is_capacity_export_evidence(text, fact_type, str(row.get("fact_unit") or "")):
            return evidence_review("exclude", "exclude", "capacity_without_project_capacity", "capacity topic without project/terminal throughput")
    if fact_type == "cargo_type" or topic == "cargo":
        if is_cargo_export_noise(text):
            return evidence_review("exclude", "exclude", "cargo_false_positive", "cargo words belong to pollution/safety/neighbour context")
        if not has_export_signal(
            text,
            [
                "номенклатура грузов",
                "перегружаемых грузов",
                "перевал",
                "перегруз",
                "отгруз",
                "прием",
                "приём",
                "перевоз",
                "выгруз",
                "нефтебаза-судно",
                "судно-нефтебаза",
                "судно-судно",
                "наливной",
                "итого топлива",
                "грузооборот",
                "грузов",
                "РЅРѕРјРµРЅРєР»Р°С‚СѓСЂР° РіСЂСѓР·РѕРІ",
                "РїРµСЂРµРіСЂСѓР¶Р°РµРјС‹С… РіСЂСѓР·РѕРІ",
                "РїРµСЂРµРІР°Р»",
                "РїРµСЂРµРіСЂСѓР·",
                "РѕС‚РіСЂСѓР·",
                "РїСЂРёРµРј",
                "РїСЂРёС‘Рј",
                "РіСЂСѓР·РѕРѕР±РѕСЂРѕС‚",
                "РіСЂСѓР·РѕРІ",
            ],
        ):
            return evidence_review("exclude", "exclude", "cargo_without_operation", "cargo topic lacks cargo nomenclature/handling operation")
    if topic == "equipment" and is_equipment_export_noise(text):
        return evidence_review("exclude", "exclude", "auxiliary_or_generic_equipment", "equipment text is auxiliary/generic")
    if topic == "vessels" and is_vessels_export_noise(text):
        return evidence_review("exclude", "exclude", "vessel_context_noise", "vessel text is ecology/service/background noise")
    if topic == "technology" and is_technology_export_noise(text):
        return evidence_review("exclude", "exclude", "generic_or_construction_technology", "technology text is construction/environmental procedure")
    if topic == "technology" and not is_operational_technology_export_evidence(text):
        return evidence_review("exclude", "exclude", "generic_or_construction_technology", "technology text lacks cargo-handling/process evidence")
    if topic in {"auxiliary_equipment_noise", "environmental_noise", "regulatory_noise"}:
        return evidence_review("exclude", "exclude", "classified_noise_topic", "fragment classifier marked this as noise")
    if topic == "location" and not is_location_export_evidence(text):
        return evidence_review("low", "demote", "location_without_object_location", "location is broad context, not object location")
    if topic == "berths" and not has_export_signal(text, ["причал", "отбойн", "шпунт", "сваи", "кордон", "отметка дна", "длина прич"]):
        return evidence_review("exclude", "exclude", "berth_without_characteristics", "berth topic lacks berth characteristics")
    return evidence_review("high" if fact_type or topic in {"project_identity", "location", "cargo", "capacity"} else "medium", "keep", "", "usable KB evidence")


def is_stale_exclude_name_overridden(row: dict[str, Any]) -> bool:
    document_type = str(row.get("document_type") or "")
    document_role_rank = str(row.get("document_role_rank") or "")
    topic = str(row.get("topic_primary") or row.get("section_type") or "")
    fact_type = str(row.get("fact_type") or "")
    fragment_role = str(row.get("fragment_role") or "")
    evidence_priority = str(row.get("evidence_priority") or "")
    text = normalize_dedupe_text(str(row.get("fragment_text_full") or row.get("fragment_preview") or ""))
    if document_type not in {"tx", "pz", "ovos", "pd"}:
        return False
    if document_role_rank not in {"primary", "secondary"}:
        return False
    if fragment_role == "noise" or evidence_priority == "exclude":
        return False
    if fact_type in {"customer", "port", "object_location", "cargo_type", "annual_capacity"}:
        return True
    if topic in {"project_identity", "project_description", "location", "cargo", "capacity", "technology", "berths"} and has_export_signal(
        text,
        [
            "объект строительства",
            "проектом предусмотрено",
            "перевалк",
            "перегруз",
            "отгруз",
            "заказчик",
            "морского порта",
            "причал",
            "РѕР±СЉРµРєС‚ СЃС‚СЂРѕРёС‚РµР»СЊСЃС‚РІР°",
            "РїСЂРѕРµРєС‚РѕРј РїСЂРµРґСѓСЃРјРѕС‚СЂРµРЅРѕ",
            "РїРµСЂРµРІР°Р»Рє",
            "РїРµСЂРµРіСЂСѓР·",
            "РѕС‚РіСЂСѓР·",
            "Р·Р°РєР°Р·С‡РёРє",
            "РјРѕСЂСЃРєРѕРіРѕ РїРѕСЂС‚Р°",
            "РїСЂРёС‡Р°Р»",
        ],
    ):
        return True
    return False


def normalize_export_topic_for_profile(project_profile_type: str, topic_primary: str, fact_type: str, fragment_text: str) -> str:
    topic = topic_primary
    if project_profile_type == "dredging_maintenance" and topic in {"berths", "technology", "project_identity"}:
        if is_dredging_work_context(fragment_text) or is_dredging_area_context(fragment_text):
            return "dredging"
    return topic


def evidence_review(value: str, action: str, low_reason: str, reason: str) -> dict[str, str]:
    return {
        "evidence_value": value,
        "review_action": action,
        "low_value_reason": low_reason,
        "review_reason": reason,
    }


def has_export_signal(text: str, markers: list[str]) -> bool:
    return any(marker in text or marker.lower() in text for marker in markers)


def export_signal_count(text: str, markers: list[str]) -> int:
    return sum(1 for marker in markers if marker in text or marker.lower() in text)


def looks_like_export_noise(text: str) -> bool:
    return has_export_signal(
        text,
        [
            "план лрн",
            "пларн",
            "млрн",
            "ликвидации разлив",
            "максимального расчетного объема разлива",
            "источник выброс",
            "загрязняющих веществ",
            "сточные воды",
            "складирование отходов",
            "биологические ресурсы",
            "водные биологические ресурсы",
            "оОПТ",
            "оопт",
            "особо охраняемые природные территории",
            "особо охраняемым природным территориям",
            "государственный природный заповедник",
            "памятник природы",
            "природный парк",
            "сброс сточных вод",
            "обязательные постановления",
            "распоряжение капитана морского порта",
            "требования к надежности электроснабжения",
            "качество электроэнергии",
            "энергетической эффективности",
            "приборы учета электрической энергии",
            "наружное освещение",
            "заземлен",
            "молниезащит",
            "насосная станция противопожарного водоснабжения",
            "противопожарного водоснабжения предназначена",
            "пожарной безопасности",
            "мероприятия по охране труда",
            "работы по охране труда",
            "судебное обжалование решений контрольного",
            "контрольного (надзорного) органа",
            "федеральный закон от 31.07.2020 № 248-фз",
            "правопритязания и сведения о наличии",
            "государственной регистрации права",
            "обременения объекта недвижимости",
            "хозяйственно-бытовые нужды",
            "хозяйственно-бытовые потребности",
            "противопожарные нужды",
            "техническое обслуживание и ремонт подъемно",
            "утверждаю",
            "подпись, фамилия, инициалы руководителя",
            "главный инженер проекта",
        ],
    )


def is_contact_or_organization_address_export_context(text: str) -> bool:
    if has_export_signal(text, ["сведения о заказчике", "заказчик:"]):
        return False
    project_location_markers = [
        "место реализации",
        "месторасположение",
        "объект расположен",
        "площадка расположена",
        "причал",
        "в акватории морского порта",
        "в границах морского порта",
        "перевал",
        "перегруз",
    ]
    if has_export_signal(text, ["юридический адрес", "почтовый адрес", "фактический адрес"]) and not has_export_signal(
        text, project_location_markers
    ):
        return True
    contact_hits = export_signal_count(
        text,
        [
            "полное наименование организации",
            "сокращенное наименование организации",
            "полное наименование:",
            "сокращенное наименование:",
            "юридический адрес",
            "почтовый адрес",
            "фактический адрес",
            "тел.",
            "телефон",
            "e-mail",
            "электронная почта",
            "контактное лицо",
            "разработчик документации",
        ],
    )
    if contact_hits < 2:
        return False
    return not has_export_signal(text, project_location_markers)


def is_natural_conditions_export_context(text: str) -> bool:
    if has_export_signal(text, ["место реализации", "месторасположение", "объект расположен"]):
        return False
    return export_signal_count(
        text,
        [
            "рельеф и геологическое строение",
            "геоморфологическом отношении",
            "инженерно-геолог",
            "геологическ",
            "литологическ",
            "аллювиальн",
            "суглин",
            "галечник",
            "пойме р.",
            "пойма реки",
            "поверхность участка",
            "грунтовые воды",
            "гидрогеологическ",
        ],
    ) >= 2


def is_coordinate_or_boundary_context(text: str) -> bool:
    coord_hits = len(re.findall(r"\d{2}[°]\d{2}", text)) + text.count("северной широты") + text.count("восточной долготы")
    return coord_hits >= 4 or has_export_signal(text, ["ограничен прямыми линиями", "точки с координатами", "границы морского порта"])


def is_capacity_export_evidence(text: str, fact_type: str, unit: str) -> bool:
    if has_export_signal(text, ["компрессор", "насос", "очистные сооружения", "сточные воды", "дождевые воды", "годовой расход", "чел/час", "проектных глубин", "дноуглуб", "отходы производства", "производительность используемого автопарка"]):
        return False
    if not re.search(r"\d[\d\s,.]*(?:млн|тыс|тысяч|тонн|т/год|т/час|т/сутки|тонн/год|тонн в год|teu|дфэ|контейнер)", text):
        return False
    if fact_type == "line_capacity":
        return unit in {"тыс. т/час", "тыс. т/сутки"} and has_export_signal(text, ["линия", "конвейер", "отгруз", "перегруз", "производительность"])
    return has_export_signal(text, ["грузооборот", "проектная мощность", "годовой объем", "годовой объём", "объем перевалки", "объём перевалки", "перевал", "перегруз", "терминал", "причал"])


def is_cargo_export_noise(text: str) -> bool:
    if is_service_cargo_operation_context(text):
        return False
    if re.search(r"(?:ооо|оао|ао|пао|зао|фгуп|муп|гуп)\s*[\"«]?\s*[^.;\n]{0,80}нефтепродукт", text, flags=re.IGNORECASE):
        if not has_export_signal(text, ["номенклатура нефтепродукт", "перевалка нефтепродукт", "перегрузка нефтепродукт"]):
            return True
    if re.search(r"(?:рѕрѕрѕ|рѕр°рѕ|р°рѕ|рїр°рѕ|р·р°рѕ|с„рірѓрї|рјсѓрї|рісѓрї)\s*[\"«В«]?\s*[^.;\n]{0,80}рѕрµс„с‚рµрїсђрѕрґсѓрєс‚", text, flags=re.IGNORECASE):
        if not has_export_signal(text, ["РЅРѕРјРµРЅРєР»Р°С‚СѓСЂР° РЅРµС„С‚РµРїСЂРѕРґСѓРєС‚", "РїРµСЂРµРІР°Р»РєР° РЅРµС„С‚РµРїСЂРѕРґСѓРєС‚", "РїРµСЂРµРіСЂСѓР·РєР° РЅРµС„С‚РµРїСЂРѕРґСѓРєС‚"]):
            return True
    return has_export_signal(text, ["разлив", "пларн", "млрн", "ларн", "класс опасности", "опасные вещества", "гидрогеологические условия", "нулевой вариант", "конвенция", "пднв", "не входит разработка решений", "ндт", "очистка стоков"])


def is_service_cargo_operation_context(text: str) -> bool:
    text_low = text.lower()
    return has_export_signal(
        text_low,
        [
            "перевозка светлых нефтепродуктов",
            "перевозка нефтепродуктов",
            "выгрузкой на нефтебазу",
            "выгрузка на нефтебазу",
            "морским грузовым транспортом",
            "собственной шланголинии",
            "малотоннажного флота",
            "нефтебаза-судно",
            "судно-нефтебаза",
            "судно-судно",
            "обрабатываемых грузов",
            "планируемый объем перевалки",
            "планируемый объём перевалки",
        ],
    )


def is_service_cargo_table_row(text: str) -> bool:
    text_low = text.lower()
    if not re.search(r"\d", text_low):
        return False
    if has_export_signal(text_low, ["итого топлива", "нефтебаза-судно", "судно-нефтебаза", "судно-судно"]):
        return True
    return has_export_signal(
        text_low,
        [
            "топливо дизельное",
            "дизельное топливо",
            "топливо для реактивных двигателей",
            "автомобильный бензин",
            "топливо судовое",
            "наливной",
        ],
    )


def is_terminal_topic_noise_for_dredging(topic: str, fact_type: str, text: str) -> bool:
    if topic in {"cargo", "capacity", "warehouses", "rail"} or fact_type in {"cargo_type", "annual_capacity", "line_capacity"}:
        return True
    if topic in {"equipment", "vessels"}:
        return True
    if has_export_signal(text, ["дноуглубительной техники", "земснаряд", "самоотвозный землесос", "грунтоотвоз", "шаланд"]):
        return True
    return False


def is_dredging_work_context(text: str) -> bool:
    return has_export_signal(
        text.lower(),
        [
            "дноуглуб",
            "ремонтное черпание",
            "поддержание проектных глубин",
            "поддержанию проектных глубин",
            "участок дноуглубления",
            "объектов дноуглубления",
            "требующих дноуглубления",
            "проектная отметка дна",
            "проектных отметок",
        ],
    )


def is_dredging_area_context(text: str) -> bool:
    text_low = text.lower()
    if not has_export_signal(text_low, ["акватория", "подходной канал", "судоходный путь", "днур"]):
        return False
    return has_export_signal(
        text_low,
        [
            "акватория причала",
            "операционная акватория",
            "проектная отметка дна",
            "площадь акватории",
            "площадь днур",
            "причала портофлота",
            "судоходный путь",
            "всего по порту",
            "требующих дноуглубления",
            "участка дноуглубления",
            "объекта дноуглубления",
            "объектов дноуглубления",
            "ремонтное дноуглубление",
            "поддержание проектных глубин",
            "поддержанию проектных глубин",
        ],
    )


def is_terminal_topic_noise_for_service(topic: str, fact_type: str, text: str) -> bool:
    if topic in {"berths", "warehouses", "rail", "equipment"}:
        return True
    if topic == "capacity" or fact_type in {"annual_capacity", "line_capacity"}:
        return not is_service_capacity_or_cargo_volume_context(text)
    if topic == "vessels" and not has_export_signal(text, ["бункеров", "снабжение судов", "портовый флот", "погруз", "перегруз", "нефтепродукт"]):
        return True
    return False


def is_service_capacity_or_cargo_volume_context(text: str) -> bool:
    text_low = text.lower()
    return has_export_signal(
        text_low,
        [
            "планируемый объем перевалки",
            "планируемый объём перевалки",
            "объем перевалки",
            "объём перевалки",
            "обрабатываемых грузов",
            "номенклатура грузов",
            "номенклатура обрабатываемых грузов",
            "планируемой мощности",
            "планируемая мощность",
            "мощность планируемой деятельности",
            "т/год",
            "тонн/год",
            "тонн в год",
            "бункеров",
            "перевал",
            "перегруз",
            "нефтепродукт",
            "работ, услуг",
            "оказание услуг",
        ],
    )


def is_equipment_export_noise(text: str) -> bool:
    return has_export_signal(text, ["компрессор", "сжатого воздуха", "насос", "электрооборуд", "кабельные линии", "кип", "датчик", "охран", "система телевизионного наблюдения", "строительные операции", "бункеровка судов водой", "снабжение судов водой", "водоотведение", "сточных вод", "азота диоксид", "азота оксид", "углерод оксид", "формальдегид", "бенз(а)пирен", "перечень загрязняющих веществ", "источник выброс", "инженерной подготовке строительства", "освобождение строительной площадки"])


def is_vessels_export_noise(text: str) -> bool:
    return has_export_signal(
        text,
        [
            "мусор от бытовых помещений судов",
            "инспекционных проверок",
            "предотвращению загрязнения",
            "сточных вод",
            "водоснабжение",
            "водоотведение",
            "пожарные суда",
            "ледовой режим",
            "промыслового лова",
            "водные биологические ресурсы",
            "социальная сфера",
        ],
    )


def is_technology_export_noise(text: str) -> bool:
    return has_export_signal(text, ["организация строительства", "технологической последовательности строительства", "строительно-монтажных работ", "мероприятия по предотвращению загрязнения", "экологической безопасности"])


def is_operational_technology_export_evidence(text: str) -> bool:
    return has_export_signal(
        text,
        [
            "технологическ",
            "технология",
            "схеме",
            "перевал",
            "перегруз",
            "отгруз",
            "прием",
            "приём",
            "погруз",
            "разгруз",
            "производственн",
            "операц",
            "грузооборот",
            "судооборот",
        ],
    )


def is_location_export_evidence(text: str) -> bool:
    if "ситуационная карта" in text and not has_export_signal(
        text,
        ["морского порта", "портовая", "ул.", "улица", "адрес", "кадастров"],
    ):
        return False
    if has_export_signal(text, ["ближайш", "нормируем", "публичной кадастровой карты", "санитарно-защитн", "водоохранн", "особые режимы природопользования", "условиями использования территории", "зоны с особыми режимами", "затрагиваемые муниципальные образования", "трансграничного воздействия", "наличие территорий и (или) акваторий", "зон с ограниченным режимом природопользования", "особо охраняемые природные территории", "районирование территории рф по давлению ветра", "давлению ветра", "нормативное значение ветрового давления", "изученность территории", "топографических и картографических материалов", "станций наблюдений", "отбора гидрохимических", "гидробиологических проб", "опасные гидрометеоролог", "визуальное обследование строительных конструкций", "дефектов и повреждений", "паводки", "наводнения", "шторма", "ледовые явления", "питание рабочих", "пунктах приема питания", "территориистроительной площадки", "поверхностный сток", "атмосферные осадки", "дождя и снега", "лоцманская проводка", "средства навигационного оборудования", "ледовой режим", "объектов культурного наследия"]):
        return False
    return has_export_signal(text, ["объект расположен", "проектируемый объект", "площадка расположена", "месторасположение", "место реализации", "адрес", "в акватории морского порта", "в границах морского порта"])


def llm_include_for_evidence_tier(evidence_tier: str) -> int:
    return 1 if evidence_tier in {"primary_fact", "answer_context", "secondary_evidence"} else 0


def llm_use_for_evidence_tier(evidence_tier: str) -> str:
    mapping = {
        "primary_fact": "project_card_fact",
        "answer_context": "answer_context",
        "secondary_evidence": "secondary_context",
        "excluded_debug": "debug_only",
    }
    return mapping.get(evidence_tier, "debug_only")


def classify_evidence_tier(
    *,
    document_type: str | None,
    document_role_rank: str | None,
    evidence_use: str,
    fact_type: str | None = None,
    has_fact: bool,
    is_duplicate: bool,
) -> str:
    if is_duplicate:
        return "excluded_debug"
    doc_type = document_type or ""
    role = document_role_rank or ""
    if doc_type == "ovos":
        if has_fact and fact_type not in SECONDARY_MODEL_FACT_TYPES:
            return "excluded_debug"
        return "secondary_evidence"
    if has_fact and role == "primary" and doc_type in PRIMARY_PROFILE_DOCUMENT_TYPES:
        return "primary_fact"
    if has_fact and fact_type not in SECONDARY_MODEL_FACT_TYPES:
        return "excluded_debug"
    if has_fact:
        return "secondary_evidence"
    if evidence_use == "secondary_context":
        return "secondary_evidence"
    if evidence_use in {"card_fact", "answer_context"} and role == "primary":
        return "answer_context"
    return "excluded_debug"


def evidence_source_priority(evidence_tier: str) -> int:
    priority = {
        "primary_fact": 1,
        "answer_context": 2,
        "secondary_evidence": 3,
        "excluded_debug": 9,
    }
    return priority.get(evidence_tier, 9)


def limit_and_dedupe_evidence_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    sorted_rows = sorted(
        rows,
        key=lambda row: (
            int(row["announcement_id"] or 0),
            int(row["source_priority"] or 9),
            fact_type_priority(str(row.get("fact_type") or "")),
            int(row["file_id"] or 0),
            int(row["fragment_index"] or 0),
            int(row["fact_id"] or 0),
        ),
    )
    output: list[dict[str, Any]] = []
    counts: dict[tuple[int, str], int] = {}
    seen: set[tuple[int, str, str, str, str]] = set()
    seen_fragments: set[tuple[int, int, str]] = set()
    for row in sorted_rows:
        tier = str(row["evidence_tier"] or "excluded_debug")
        limit = MODEL_EVIDENCE_LIMITS.get(tier, 0)
        if limit <= 0:
            continue
        aid = int(row["announcement_id"] or 0)
        counter_key = (aid, tier)
        if counts.get(counter_key, 0) >= limit:
            continue
        fragment_key = (aid, int(row.get("fragment_id") or 0), str(row.get("topic_primary") or row.get("section_type") or ""))
        if fragment_key[1] and fragment_key in seen_fragments:
            continue
        dedupe_key = evidence_dedupe_key(row)
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)
        seen_fragments.add(fragment_key)
        counts[counter_key] = counts.get(counter_key, 0) + 1
        output.append(row)
    return output


def build_quality_report_rows(
    conn: sqlite3.Connection,
    *,
    announcement_ids: list[int] | None,
) -> list[dict[str, Any]]:
    filter_sql, params = build_ids_filter("a.id", announcement_ids)
    announcements = conn.execute(
        f"""
        SELECT
            a.id AS announcement_id,
            a.title AS project_title,
            pc.project_profile_type,
            pc.document_set_type,
            pc.card_confidence,
            pc.customer_json,
            pc.port_json,
            pc.object_location_json,
            pc.cargo_types_json,
            pc.annual_capacity_total_json,
            pc.additional_findings_json
        FROM announcements a
        LEFT JOIN project_cards pc ON pc.announcement_id = a.id
        WHERE 1 = 1
        {filter_sql}
        ORDER BY a.id ASC
        """,
        params,
    ).fetchall()
    rows: list[dict[str, Any]] = []
    for announcement in announcements:
        aid = int(announcement["announcement_id"])
        profile = announcement["project_profile_type"] or ""
        title = announcement["project_title"] or ""

        def add(
            severity: str,
            area: str,
            name: str,
            issue: str,
            metric: Any = "",
            expected: str = "",
            details: str = "",
        ) -> None:
            rows.append(
                {
                    "announcement_id": aid,
                    "project_title": title,
                    "project_profile_type": profile,
                    "severity": severity,
                    "check_area": area,
                    "check_name": name,
                    "issue": issue,
                    "metric_value": metric,
                    "expected": expected,
                    "details": details,
                }
            )

        counts = load_quality_counts(conn, aid)
        add(
            "info",
            "summary",
            "pipeline_counts",
            "M7 output counts",
            (
                f"documents={counts['documents']}; primary_documents={counts['primary_documents']}; "
                f"fragments={counts['fragments']}; facts={counts['facts']}; pending_files={counts['pending_files']}"
            ),
            "",
            f"card_confidence={announcement['card_confidence'] or ''}",
        )
        if counts["pending_files"] > 0:
            add(
                "warning",
                "pipeline",
                "pending_files_processed",
                "Some files are not processed by M7 yet",
                counts["pending_files"],
                "0",
                "files.score IS NULL; rerun M7 before judging extraction quality",
            )

        if not profile:
            add("error", "card", "card_exists", "project_card is missing", "", "project_card row")
            continue

        low_priority_document_set = is_low_priority_document_set(announcement)

        if counts["primary_documents"] == 0 and not low_priority_document_set:
            add("error", "documents", "primary_documents_present", "No primary documents selected", 0, ">=1")
        elif counts["primary_documents"] == 0 and low_priority_document_set:
            add("info", "documents", "primary_documents_not_required", "No primary documents selected for low-priority document set", 0, "not required")
        if counts["fragments"] == 0 and not low_priority_document_set:
            add("error", "fragments", "fragments_present", "No fragments selected", 0, ">=1")
        elif counts["fragments"] == 0 and low_priority_document_set:
            add("info", "fragments", "fragments_not_required", "No fragments selected for low-priority document set", 0, "not required")
        if counts["facts"] == 0:
            add("warning", "facts", "facts_present", "No structured facts extracted", 0, ">=1")

        check_expected_profile_fields(announcement, add)
        for issue in load_suspicious_fact_issues(conn, aid):
            add(
                issue["severity"],
                "facts",
                issue["check_name"],
                issue["issue"],
                issue["metric_value"],
                issue["expected"],
                issue["details"],
            )
    return rows


def is_low_priority_document_set(row: sqlite3.Row) -> bool:
    return (row["document_set_type"] or "") in {"plarn_larn", "larn_plan"} or (row["project_profile_type"] or "") in {
        "plarn_project",
        "environmental_only",
    }


def load_quality_counts(conn: sqlite3.Connection, announcement_id: int) -> dict[str, int]:
    documents = conn.execute(
        "SELECT COUNT(*) FROM document_texts WHERE announcement_id = ?",
        (announcement_id,),
    ).fetchone()[0]
    primary_documents = conn.execute(
        "SELECT COUNT(*) FROM document_texts WHERE announcement_id = ? AND document_role_rank = 'primary'",
        (announcement_id,),
    ).fetchone()[0]
    fragments = conn.execute(
        "SELECT COUNT(*) FROM document_fragments WHERE announcement_id = ?",
        (announcement_id,),
    ).fetchone()[0]
    facts = conn.execute(
        "SELECT COUNT(*) FROM document_facts WHERE announcement_id = ?",
        (announcement_id,),
    ).fetchone()[0]
    pending_files = conn.execute(
        """
        SELECT COUNT(*)
        FROM files
        WHERE announcement_id = ?
          AND score IS NULL
          AND COALESCE(file_ext, '') NOT IN ('.txt', '.json')
          AND COALESCE(file_name, '') NOT LIKE 'm7_%'
        """,
        (announcement_id,),
    ).fetchone()[0]
    return {
        "documents": int(documents or 0),
        "primary_documents": int(primary_documents or 0),
        "fragments": int(fragments or 0),
        "facts": int(facts or 0),
        "pending_files": int(pending_files or 0),
    }


def check_expected_profile_fields(row: sqlite3.Row, add_issue) -> None:
    profile = row["project_profile_type"] or ""
    additional_findings = parse_json_object(row["additional_findings_json"])
    profile_card = parse_json_object(additional_findings.get("profile_card"))
    fields = profile_card.get("fields") if isinstance(profile_card.get("fields"), dict) else {}
    expected_by_profile = {
        "terminal_project": [
            ("customer_json", "customer"),
            ("port_json", "port"),
            ("cargo_types_json", "cargo_types"),
        ],
        "service_company": [
            ("profile_card.customer", "customer"),
            ("profile_card.ports", "ports"),
        ],
        "dredging_maintenance": [
            ("profile_card.customer", "customer"),
            ("profile_card.ports", "ports"),
            ("profile_card.dredging_summary", "dredging_summary"),
        ],
        "port_wide_project": [
            ("profile_card.ports", "ports"),
            ("profile_card.port_area_summary", "port_area_summary"),
        ],
        "rosmorport_project": [
            ("profile_card.ports", "ports"),
        ],
    }
    for field_key, label in expected_by_profile.get(profile, []):
        if label == "port" and not is_port_expected_for_terminal(row):
            continue
        if field_key.startswith("profile_card."):
            value = extract_json_summary(fields.get(field_key.split(".", 1)[1]))
        else:
            value = extract_json_summary(row[field_key])
        if not value:
            add_issue(
                "warning",
                "card",
                "expected_field_present",
                f"Expected field is empty: {label}",
                "",
                label,
                f"profile={profile}",
            )


def is_port_expected_for_terminal(row: sqlite3.Row) -> bool:
    if (row["project_profile_type"] or "") != "terminal_project":
        return True
    title = str(row["project_title"] or "").lower()
    object_location = extract_json_display_or_value(row["object_location_json"]).lower()
    combined = f"{title}\n{object_location}"
    inland_markers = ["на реке", "река ", "р. дон", "р. ", "внутренн", "промзон", "ростовской промзоне"]
    seaport_markers = ["морск", "порт", "акватори"]
    if any(marker in combined for marker in inland_markers) and not any(marker in object_location for marker in seaport_markers):
        return False
    return True


def load_suspicious_fact_issues(conn: sqlite3.Connection, announcement_id: int) -> list[dict[str, Any]]:
    issues: list[dict[str, Any]] = []
    rows = conn.execute(
        """
        SELECT id, fragment_id, fact_type, display_value, raw_text
        FROM document_facts
        WHERE announcement_id = ?
        ORDER BY id ASC
        """,
        (announcement_id,),
    ).fetchall()
    short_value_allowed_types = {
        "berth_number",
        "staff_count",
        "annual_capacity",
        "line_capacity",
        "berth_length",
        "berth_depth",
        "berth_draft",
    }
    noise_markers = [
        "отход",
        "кодекс",
        "инфраструктур",
        "федерац",
        "регион",
        "расположены на земельном участке с кадастровым номером:",
    ]
    for row in rows:
        value = str(row["display_value"] or row["raw_text"] or "").strip()
        if not value:
            issues.append(make_quality_fact_issue(row, "warning", "empty_fact_value", "Empty fact value", 0, ">0", ""))
            continue
        value_low = value.lower()
        if len(value) <= 2 and row["fact_type"] not in short_value_allowed_types:
            issues.append(make_quality_fact_issue(row, "warning", "short_fact_value", "Very short fact value", len(value), ">2", value))
        if len(value) > 260:
            issues.append(make_quality_fact_issue(row, "warning", "long_fact_value", "Very long fact value", len(value), "<=260", value[:500]))
        if value.endswith(":"):
            issues.append(make_quality_fact_issue(row, "warning", "trailing_colon", "Fact value ends with colon", value, "complete phrase", value))
        if row["fact_type"] in {"port", "object_location", "land_plot", "water_area", "berth_area"} and any(
            marker in value_low for marker in noise_markers
        ):
            issues.append(make_quality_fact_issue(row, "warning", "location_noise_marker", "Location-like fact contains a noise marker", value, "clean location", value))
    return issues[:80]


def make_quality_fact_issue(
    row: sqlite3.Row,
    severity: str,
    check_name: str,
    issue: str,
    metric_value: Any,
    expected: str,
    details: str,
) -> dict[str, Any]:
    return {
        "severity": severity,
        "check_name": check_name,
        "issue": issue,
        "metric_value": metric_value,
        "expected": expected,
        "details": f"fact_id={row['id']}; fragment_id={row['fragment_id']}; fact_type={row['fact_type']}; value={details}",
    }


def build_quality_summary_rows(
    quality_rows: list[dict[str, Any]],
    evidence_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    by_aid: dict[int, dict[str, Any]] = {}

    def ensure(aid: int, title: str = "", profile: str = "") -> dict[str, Any]:
        if aid not in by_aid:
            by_aid[aid] = {
                "announcement_id": aid,
                "project_title": title,
                "project_profile_type": profile,
                "error_count": 0,
                "warning_count": 0,
                "info_count": 0,
                "primary_fact_rows": 0,
                "answer_context_rows": 0,
                "secondary_evidence_rows": 0,
                "primary_documents": "",
                "fragments": "",
                "facts": "",
                "pending_files": "",
                "missing_expected_fields": [],
                "top_warnings": [],
            }
        item = by_aid[aid]
        if title and not item["project_title"]:
            item["project_title"] = title
        if profile and not item["project_profile_type"]:
            item["project_profile_type"] = profile
        return item

    for row in quality_rows:
        aid = int(row.get("announcement_id") or 0)
        if aid <= 0:
            continue
        item = ensure(aid, str(row.get("project_title") or ""), str(row.get("project_profile_type") or ""))
        severity = str(row.get("severity") or "")
        if severity == "error":
            item["error_count"] += 1
        elif severity == "warning":
            item["warning_count"] += 1
            if len(item["top_warnings"]) < 5:
                item["top_warnings"].append(f"{row.get('check_name')}: {row.get('metric_value')}")
        elif severity == "info":
            item["info_count"] += 1
        if row.get("check_name") == "expected_field_present":
            item["missing_expected_fields"].append(str(row.get("expected") or row.get("metric_value") or ""))
        if row.get("check_name") == "pipeline_counts":
            parse_pipeline_counts(str(row.get("metric_value") or ""), item)

    for row in evidence_rows:
        aid = int(row.get("announcement_id") or 0)
        if aid <= 0:
            continue
        item = ensure(aid, str(row.get("project_title") or ""))
        tier = str(row.get("evidence_tier") or "")
        if tier == "primary_fact":
            item["primary_fact_rows"] += 1
        elif tier == "answer_context":
            item["answer_context_rows"] += 1
        elif tier == "secondary_evidence":
            item["secondary_evidence_rows"] += 1

    result: list[dict[str, Any]] = []
    for aid in sorted(by_aid):
        item = by_aid[aid]
        status = "ok"
        if item["error_count"]:
            status = "error"
        elif item["warning_count"]:
            status = "warning"
        result.append(
            {
                "announcement_id": item["announcement_id"],
                "project_title": item["project_title"],
                "project_profile_type": item["project_profile_type"],
                "quality_status": status,
                "error_count": item["error_count"],
                "warning_count": item["warning_count"],
                "info_count": item["info_count"],
                "primary_fact_rows": item["primary_fact_rows"],
                "answer_context_rows": item["answer_context_rows"],
                "secondary_evidence_rows": item["secondary_evidence_rows"],
                "primary_documents": item["primary_documents"],
                "fragments": item["fragments"],
                "facts": item["facts"],
                "pending_files": item["pending_files"],
                "missing_expected_fields": join_values(item["missing_expected_fields"]),
                "top_warnings": join_values(item["top_warnings"]),
            }
        )
    return result


def parse_pipeline_counts(value: str, item: dict[str, Any]) -> None:
    matches = dict(re.findall(r"([a-z_]+)=(\d+)", value))
    if "primary_documents" in matches:
        item["primary_documents"] = int(matches["primary_documents"])
    if "fragments" in matches:
        item["fragments"] = int(matches["fragments"])
    if "facts" in matches:
        item["facts"] = int(matches["facts"])
    if "pending_files" in matches:
        item["pending_files"] = int(matches["pending_files"])


def evidence_dedupe_key(row: dict[str, Any]) -> tuple[int, str, str, str, str]:
    aid = int(row["announcement_id"] or 0)
    tier = str(row.get("evidence_tier") or "")
    fact_type = str(row.get("fact_type") or "")
    fact_value = normalize_dedupe_text(str(row.get("fact_value") or ""))
    if fact_type and fact_value:
        return (aid, tier, fact_type, str(row.get("fact_unit") or ""), fact_value)
    return (
        aid,
        tier,
        str(row.get("document_type") or ""),
        str(row.get("section_type") or ""),
        normalize_dedupe_text(str(row.get("fragment_preview") or ""))[:180],
    )


def normalize_dedupe_text(value: str) -> str:
    return re.sub(r"\s+", " ", value).strip().lower()


def classify_table_candidate(text: str) -> dict[str, Any]:
    normalized = normalize_dedupe_text(text)
    lines = [line.strip() for line in str(text or "").splitlines() if line.strip()]
    compact_lines = [normalize_dedupe_text(line) for line in lines]
    raw_low_lines = [line.lower().replace("ё", "е") for line in lines]
    header_hits = count_any_hits(
        normalized,
        [
            "наименование",
            "ед. изм",
            "единица измерения",
            "количество",
            "значение",
            "показатель",
            "характеристика",
            "параметр",
        ],
    )
    unit_line_count = sum(1 for line in compact_lines if has_measurement_unit(line))
    numeric_line_count = sum(1 for line in compact_lines if re.search(r"\d", line))
    row_like_count = sum(1 for line in raw_low_lines if is_row_like_table_line(line))
    regular_short_lines = sum(1 for line in compact_lines if 8 <= len(line) <= 180 and re.search(r"\d|[-–—:;]", line))
    reason_parts: list[str] = []
    if header_hits:
        reason_parts.append(f"header_hits={header_hits}")
    if unit_line_count:
        reason_parts.append(f"unit_lines={unit_line_count}")
    if numeric_line_count:
        reason_parts.append(f"numeric_lines={numeric_line_count}")
    if row_like_count:
        reason_parts.append(f"row_like_lines={row_like_count}")
    if regular_short_lines >= 3:
        reason_parts.append(f"regular_short_lines={regular_short_lines}")

    is_table_like = (
        header_hits >= 2
        or (len(lines) >= 3 and unit_line_count >= 2 and numeric_line_count >= 2)
        or (len(lines) >= 3 and row_like_count >= 3)
        or (len(lines) >= 5 and regular_short_lines >= 4 and numeric_line_count >= 2)
    )
    if not is_table_like:
        return {
            "is_table_like": False,
            "table_detection_reason": "; ".join(reason_parts),
            "table_parse_quality": "",
            "table_topic_rule": "",
            "table_topic_confidence": "",
            "table_use_mode_rule": "",
            "table_use_reason": "",
        }

    if header_hits >= 2 and unit_line_count >= 2 and row_like_count >= 2:
        parse_quality = "high"
    elif unit_line_count >= 2 or row_like_count >= 3:
        parse_quality = "medium"
    else:
        parse_quality = "low"

    topic, topic_confidence = classify_table_topic_rule(normalized)
    use_mode, use_reason = classify_table_use_mode_rule(normalized, topic, parse_quality)
    return {
        "is_table_like": True,
        "table_detection_reason": "; ".join(reason_parts),
        "table_parse_quality": parse_quality,
        "table_topic_rule": topic,
        "table_topic_confidence": topic_confidence,
        "table_use_mode_rule": use_mode,
        "table_use_reason": use_reason,
    }


def classify_table_topic_rule(text: str) -> tuple[str, str]:
    if is_table_noise_context(text):
        return "noise_table", "high"

    generic_noise_hits = count_table_noise_context_hits(text)
    if generic_noise_hits >= 2 and not count_any_hits(
        text,
        [
            "грузооборот",
            "перевал",
            "перегруз",
            "мощност",
            "наименование груза",
            "причал №",
            "конструктивный тип сооружения",
            "длина прич",
        ],
    ):
        return "noise_table", "high"

    engineering_noise_hits = count_any_hits(
        text,
        [
            "сейсмич",
            "ветров",
            "снегов",
            "нормативная нагруз",
            "климатическ",
            "категорируется",
            "класс опасности здания",
            "степень огнестойкости",
            "публичный сервитут",
            "земельных участках, изымаемых",
        ],
    )
    if engineering_noise_hits >= 2 and not count_any_hits(
        text,
        ["грузооборот", "перевал", "перегруз", "мощност", "наименование груза"],
    ):
        return "noise_table", "high"

    environmental_hits = count_any_hits(
        text,
        [
            "отход",
            "выброс",
            "сброс",
            "загрязняющ",
            "пдк",
            "фкко",
            "класс опасности",
            "мониторинг",
            "проба",
            "станция наблюдений",
            "фоновые концентрации",
        ],
    )
    if environmental_hits >= 1:
        return "environmental_table", "high" if environmental_hits >= 2 else "medium"

    topic_signals = [
        (
            "capacity_table",
            ["грузооборот", "мощность", "пропускная способность", "т/год", "тонн/год", "teu", "дфэ"],
        ),
        ("cargo_table", ["номенклатура груз", "вид груза", "наименование груза", "перегружаемых грузов"]),
        (
            "berth_characteristics_table",
            ["причал", "длина", "ширина", "глубина", "отметка дна", "конструктивный тип"],
        ),
        (
            "equipment_table",
            ["оборудован", "количество", "кран", "конвейер", "судопогруз", "производительность"],
        ),
        ("warehouse_table", ["склад", "резервуар", "емкость", "вместимость", "хранение"]),
        ("vessel_table", ["судно", "дедвейт", "осадка", "длина судна", "тип судна"]),
        (
            "project_composition_table",
            ["состав проект", "перечень зданий", "перечень сооружений", "проектируемые объекты", "экспликация зданий"],
        ),
    ]
    best_topic = "unknown_table"
    best_hits = 0
    for topic, signals in topic_signals:
        hits = count_any_hits(text, signals)
        if hits > best_hits:
            best_topic = topic
            best_hits = hits
    if best_hits >= 3:
        return best_topic, "high"
    if best_hits >= 1:
        return best_topic, "medium"
    return "unknown_table", "low"


def classify_table_use_mode_rule(text: str, topic: str, parse_quality: str) -> tuple[str, str]:
    if topic in {"environmental_table", "noise_table"}:
        return "table_noise", "environmental_or_noise_topic"
    if is_auxiliary_consumption_table(text):
        return "table_noise", "auxiliary_consumption_or_fuel_table"
    if parse_quality == "low" and topic == "unknown_table":
        return "table_noise", "low_quality_unknown_table"
    if topic == "unknown_table":
        return "table_as_evidence", "unknown_table_review_needed"
    if has_extractable_table_fact_signal(text, topic) and parse_quality in {"high", "medium"}:
        return "table_fact_extractable", "explicit_object_parameter_value_unit_signal"
    return "table_as_evidence", "useful_topic_but_fact_extraction_not_safe"


def has_extractable_table_fact_signal(text: str, topic: str) -> bool:
    if topic in {"capacity_table", "cargo_table"}:
        return bool(
            re.search(r"\d+(?:[,.]\d+)?\s*(?:тыс\.?|млн)?\s*(?:т|тонн)(?:/|\s+в\s+)?год", text)
            or re.search(r"\d+(?:[,.]\d+)?\s*(?:тыс\.?\s*)?(?:teu|дфэ)", text)
            or ("т/год" in text and bool(re.search(r"\d", text)))
            or ("teu" in text and bool(re.search(r"\d", text)))
            or ("дфэ" in text and bool(re.search(r"\d", text)))
        )
    if topic == "berth_characteristics_table":
        return "причал" in text and bool(re.search(r"(?:длина|глубина|ширина|отметка)\D{0,40}\d+(?:[,.]\d+)?\s*м", text))
    if topic == "equipment_table":
        return any(marker in text for marker in ["кран", "конвейер", "судопогруз"]) and bool(
            re.search(r"(?:количество|шт\.?|производительность)\D{0,60}\d+", text)
        )
    if topic == "warehouse_table":
        return any(marker in text for marker in ["склад", "резервуар", "емкость", "вместимость"]) and bool(
            re.search(r"\d+(?:[,.]\d+)?\s*(?:тыс\.?|млн)?\s*(?:т|м3|м2|куб)", text)
        )
    return False


def is_auxiliary_consumption_table(text: str) -> bool:
    return count_any_hits(
        text,
        [
            "расход топлива",
            "расход электроэнерг",
            "заправка",
            "литров в сутки",
            "дизельного топлива",
            "расход воды",
            "сточных вод",
        ],
    ) >= 1 and not count_any_hits(text, ["грузооборот", "перевал", "перегруз", "мощност"])


def is_table_noise_context(text: str) -> bool:
    if count_any_hits(text, ["грузооборот", "годовой грузооборот", "наименование груза", "перевалка груз"]):
        return False
    if count_any_hits(text, ["экспликация зданий", "экспликация сооружений"]) and count_any_hits(
        text, ["причал", "швартовный пал", "резервуар", "проектируем"]
    ):
        return False
    if count_any_hits(
        text,
        [
            "топографическими картами",
            "топографические карты",
            "инженерно-топографическими планами",
            "инженерно-топографические планы",
            "геодезических сетях",
            "государственной геодезической сетью",
            "инженерно-гидрографические работы",
            "русловая съемка",
            "промеры глубин",
        ],
    ):
        return True
    if count_any_hits(
        text,
        [
            "качество электроэнергии",
            "надежности электроснабжения",
            "энергетической эффективности",
            "приборами учета",
            "заземление",
            "молниезащит",
            "наружного освещения",
        ],
    ) and not count_any_hits(text, ["конвейер", "нори", "судопогруз", "перегруз"]):
        return True
    if count_any_hits(
        text,
        [
            "идентификационные сведения об объекте",
            "принадлежность к опасным производственным объектам",
            "пожарная и взрывопожарная опасность",
            "уровень ответственности",
            "определяется проектом",
        ],
    ) >= 2:
        return True
    if count_any_hits(
        text,
        [
            "норийная вышка представляет собой",
            "отгрузочные башни",
            "стальные сооружения",
            "размеры сооружения в осях",
            "максимальной высотой",
            "отметка верха фундамента",
        ],
    ) >= 3 and not count_any_hits(text, ["производительность", "подача зерна", "транспортируется", "погрузки зернового"]):
        return True
    if count_any_hits(
        text,
        [
            "температура отходящих газов",
            "удельный расход топлива",
            "расход топлива",
            "энерговооружение",
            "дизель-генератор",
            "системы обогрева",
        ],
    ) >= 2 and not count_any_hits(text, ["грузооборот", "перевал"]):
        return True
    if count_any_hits(
        text,
        [
            "раздел 6. технологические решения",
            "генеральный директор",
            "главный инженер проекта",
            "система менеджмента качества",
            "обозначение наименование стр",
        ],
    ) >= 2:
        return True
    return False


def count_table_noise_context_hits(text: str) -> int:
    return count_any_hits(
        text,
        [
            "организация строительства",
            "строительный городок",
            "монтажные площадки",
            "сотовой связи",
            "смр",
            "опалубк",
            "бетонирован",
            "геодезической разбивочной",
            "вибропогружател",
            "транспортирование и хранение шпунтовых",
            "лоцманской проводки",
            "районы обязательной лоцманской",
            "общие правила плавания",
            "общие правила стоянки",
            "организации плавания судов во льдах",
            "суточного графика расстановки",
            "капитана морского порта",
            "система управления движением судов",
            "судс",
            "гмссб",
            "gmdss",
            "гидрографическая изученность",
            "морские навигационные карты",
            "картографическ",
            "безопасности мореплавания",
            "овч",
            "приказ минтранса",
            "федеральный закон",
            "международная конвенция",
            "кодекс торгового мореплавания",
            "нормативно-правовая основа",
            "экологической экспертизе",
            "водоохранной зоны",
            "прибрежной защитной полосы",
            "зоны затопления",
            "санитарно-защитн",
            "приаэродромной территории",
            "зона с особыми условиями",
            "публичный сервитут",
            "юридический адрес",
            "почтовый адрес",
            "водоотведение",
            "септик",
            "хозяйственно-бытовые сточные воды",
            "сточные воды предприятия",
            "заземл",
            "пуэ",
            "электроэнерг",
            "электроснабж",
            "энергетической эффективности",
            "приборов учета",
            "противопожарн",
            "промышленной безопасности",
            "охране окружающей среды",
        ],
    )


def count_any_hits(text: str, markers: list[str]) -> int:
    return sum(1 for marker in markers if marker in text)


def has_measurement_unit(line: str) -> bool:
    return bool(
        re.search(
            r"(?:\bм\b|м2|м3|\bт\b|тонн|т/год|т/сут|т/ч|teu|дфэ|шт\.?|га\b|кв\.?\s*м|куб\.?\s*м)",
            line,
            flags=re.IGNORECASE,
        )
    )


def is_row_like_table_line(line: str) -> bool:
    if len(line) > 220:
        return False
    return bool(
        re.search(r"\S+\s{2,}\S+", line)
        or re.search(r"\S+\s+[-–—:]\s+\S+", line)
        or (re.search(r"\d", line) and has_measurement_unit(line))
    )


def fact_type_priority(fact_type: str) -> int:
    priority = {
        "annual_capacity": 1,
        "line_capacity": 2,
        "cargo_type": 3,
        "berth_number": 4,
        "berth_length": 5,
        "berth_depth": 6,
        "object_location": 7,
        "port": 8,
        "project_summary": 9,
        "berths_summary": 10,
        "service_operation_summary": 11,
        "service_area_summary": 12,
        "dredging_summary": 13,
        "port_area_summary": 14,
        "equipment_summary": 15,
        "customer": 20,
        "": 30,
    }
    return priority.get(fact_type, 15)


def write_rows_sheet(workbook: Workbook, sheet_name: str, headers: list[str], rows: list[dict[str, Any]]) -> None:
    sheet = workbook.create_sheet(title=sheet_name)
    sheet.append(headers)
    for row in rows:
        sheet.append([normalize_excel_value(row.get(header)) for header in headers])


def write_dictionary_sheet(workbook: Workbook, sheet_name: str, rows: list[dict[str, str]]) -> None:
    headers = ["section", "field_name", "label_ru", "description_ru", "format_or_values", "notes"]
    sheet = workbook.create_sheet(title=sheet_name)
    sheet.append(headers)
    for row in rows:
        sheet.append([row.get(header, "") for header in headers])


def build_materials_dictionary_rows() -> list[dict[str, str]]:
    return [
        dictionary_row("project", "announcement_id", "ID объявления", "Идентификатор проекта/объявления", "integer", ""),
        dictionary_row("project", "project_title", "Название проекта", "Название проекта из объявления OVOS", "string", ""),
        dictionary_row("project", "customer", "Заказчик", "Итоговый заказчик из project_card", "string", ""),
        dictionary_row("project", "port", "Порт", "Порт проекта", "string", ""),
        dictionary_row("project", "cargo_types", "Грузы", "Список видов грузов", "value1; value2", ""),
        dictionary_row("document", "document_name", "Имя документа", "Название файла документа", "string", ""),
        dictionary_row("document", "document_path", "Путь к документу", "Локальный путь к файлу", "path", ""),
        dictionary_row("document", "file_ext", "Расширение", "Расширение исходного файла", "pdf/docx/txt/...", ""),
        dictionary_row("processing", "parse_status", "Статус парсинга", "Результат чтения и нормализации документа", "parsed/failed/...", ""),
        dictionary_row("processing", "is_relevant", "Документ релевантен", "Флаг relevance gate", "0/1", ""),
        dictionary_row("processing", "manual_review_flag", "Нужна ручная проверка", "Флаг ручной проверки документа", "0/1", ""),
        dictionary_row("special", "special_materials_detected", "Спецматериалы", "Список найденных специальных материалов", "value1; value2", ""),
        dictionary_row("special", "has_situational_plan", "Есть ситуационный план", "Флаг маркера situational_plan", "0/1", ""),
    ]


def build_projects_dictionary_rows() -> list[dict[str, str]]:
    return [
        dictionary_row("project", "announcement_id", "ID объявления", "Идентификатор проекта/объявления", "integer", ""),
        dictionary_row("project", "project_title", "Название проекта", "Название проекта", "string", ""),
        dictionary_row("project", "customer", "Заказчик", "Итоговый заказчик", "string", ""),
        dictionary_row("project", "port", "Порт", "Порт терминального/портового проекта; для service_company зона портов хранится отдельно в service_ports", "string", ""),
        dictionary_row("project", "object_location", "Локация объекта", "Более точная локация объекта", "string", ""),
        dictionary_row("project", "project_kind", "Вид проекта", "Вид проекта: строительство / реконструкция / иное", "string", ""),
        dictionary_row("project", "cargo_types", "Грузы", "Список видов грузов, если они надежно подтверждены", "value1; value2", ""),
        dictionary_row("capacity", "annual_capacity_value", "Общая мощность", "Только общая мощность проекта, если она подтверждена", "number", "Не суммируется автоматически из мощностей по грузам"),
        dictionary_row("capacity", "annual_capacity_unit", "Единица мощности", "Единица измерения общей мощности", "тыс. т/год", ""),
        dictionary_row("service", "service_operation_type", "Тип сервисной операции", "Для service_company: бункеровка, рейдовая перегрузка, обслуживание, снабжение и т.п.", "string", ""),
        dictionary_row("service", "service_ports", "Порты оказания услуги", "Для service_company: список портов/портовых зон, где оказывается услуга; не заменяет поле port терминального проекта", "value1; value2", ""),
        dictionary_row("service", "service_area", "Зона оказания услуги", "Для service_company: акватории, рейды, якорные места, участки портов и иные зоны деятельности", "string", ""),
        dictionary_row("service", "affected_berths_or_exclusions", "Причалы/исключения", "Для service_company: перечни причалов, исключения по осадке или зоне обслуживания, если явно указаны", "string", ""),
        dictionary_row("service", "cargo_or_product", "Груз/продукт услуги", "Для service_company: груз или продукт, если услуга связана с конкретным грузом", "value1; value2", ""),
        dictionary_row("service", "vessel_operation_context", "Судовая схема услуги", "Для service_company: сведения о рейдовой/судовой схеме, если выделены как отдельный фрагмент", "string", ""),
        dictionary_row("profile", "profile_note", "Пояснение профиля", "Краткая машинная пометка о том, как интерпретировать карточку данного профиля", "string", ""),
        dictionary_row("profile", "project_profile_type", "Профиль проекта", "Классификация профиля проекта", "terminal_project/service_company/port_wide_project/rosmorport_project/plarn_project/unknown_other", ""),
        dictionary_row("profile", "profile_requires_custom_schema", "Требуется custom schema", "Флаг safe minimum режима", "0/1", ""),
        dictionary_row("quality", "card_confidence", "Уверенность в карточке", "Итоговая оценка качества project_card", "high/medium/low", ""),
        dictionary_row("quality", "needs_manual_review", "Нужна ручная проверка", "Флаг ручной проверки проекта", "0/1", ""),
    ]


def build_classification_review_dictionary_rows() -> list[dict[str, str]]:
    return [
        dictionary_row("project", "announcement_id", "ID объявления", "Идентификатор объявления", "integer", ""),
        dictionary_row("project", "document_set_type", "Тип комплекта документов", "Агрегированный тип комплекта по M7 classification", "project_documentation/business_justification/environmental_justification/plarn_larn/mixed/unknown", ""),
        dictionary_row("project", "project_scope_type", "Тип охвата проекта", "Агрегированный scope проекта", "terminal_core/service_project/dredging/...", ""),
        dictionary_row("project", "profile_type", "Тип профиля", "terminal/infra_support/mixed", "terminal/infra_support/mixed", ""),
        dictionary_row("document", "document_type", "Тип документа", "Rule-based document type", "pz/tx/ovos/plrn/vbr/...", ""),
        dictionary_row("document", "document_role_rank", "Роль документа", "Приоритет документа для primary profile", "primary/secondary/exclude_from_primary_profile", ""),
        dictionary_row("document", "project_scope_hint", "Scope hint", "Scope, найденный на уровне документа", "terminal_core/service_project/...", ""),
        dictionary_row("document", "classification_reason", "Причина классификации", "Краткие сработавшие правила", "string", ""),
        dictionary_row("processing", "is_relevant", "Релевантен", "Текущий M7 relevance flag", "0/1", ""),
        dictionary_row("processing", "exclude_reason", "Причина исключения", "Причина exclusion на уровне files", "string", ""),
        dictionary_row("fragment", "section_type", "Section type", "Document section class used for fragment selection", "project_description/location/capacity/...", ""),
        dictionary_row("fragment", "section_heading", "Section heading", "Heading from which the fragment was extracted", "string", ""),
        dictionary_row("fragment", "evidence_use", "Evidence use", "How M7 can use this fragment", "card_fact/answer_context/secondary_context/excluded", ""),
        dictionary_row("fragment", "fact_allowed", "Fact allowed", "Whether structured fact extraction is allowed from this fragment", "0/1", ""),
        dictionary_row("fragment", "fact_blocked_reason", "Fact blocked reason", "Rule that blocked structured fact extraction", "string", ""),
    ]


def build_ids_filter(column_name: str, ids: list[int] | None) -> tuple[str, tuple[int, ...]]:
    if not ids:
        return "", ()
    unique_ids = []
    seen: set[int] = set()
    for value in ids:
        item = int(value)
        if item in seen:
            continue
        seen.add(item)
        unique_ids.append(item)
    placeholders = ",".join("?" for _ in unique_ids)
    return f"AND {column_name} IN ({placeholders})", tuple(unique_ids)


def dictionary_row(
    section: str,
    field_name: str,
    label_ru: str,
    description_ru: str,
    format_or_values: str,
    notes: str,
) -> dict[str, str]:
    return {
        "section": section,
        "field_name": field_name,
        "label_ru": label_ru,
        "description_ru": description_ru,
        "format_or_values": format_or_values,
        "notes": notes,
    }


def parse_json_object(payload: Any) -> dict[str, Any]:
    if not payload:
        return {}
    if isinstance(payload, dict):
        return payload
    try:
        data = json.loads(payload)
    except (TypeError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def parse_json_array(payload: Any) -> list[Any]:
    if not payload:
        return []
    if isinstance(payload, list):
        return payload
    try:
        data = json.loads(payload)
    except (TypeError, json.JSONDecodeError):
        return []
    return data if isinstance(data, list) else []


def extract_json_value(payload: Any) -> str:
    data = parse_json_object(payload)
    value = data.get("value")
    return "" if value is None else str(value)


def extract_json_display(payload: Any) -> str:
    data = parse_json_object(payload)
    display = data.get("display")
    if display in (None, ""):
        display = data.get("display_value")
    if display not in (None, ""):
        return str(display)
    values = data.get("values")
    if isinstance(values, list):
        return join_values(values)
    return ""


def extract_json_display_or_value(payload: Any) -> str:
    display = extract_json_display(payload)
    if display:
        return display
    return extract_json_value(payload)


def extract_json_summary(payload: Any) -> str:
    data = parse_json_object(payload)
    summary = data.get("summary")
    if summary not in (None, ""):
        return str(summary)
    return extract_json_display_or_value(payload)


def extract_profile_card_field_summary(profile_card: dict[str, Any], field_name: str) -> str:
    fields = profile_card.get("fields")
    if not isinstance(fields, dict):
        return ""
    return extract_json_summary(fields.get(field_name))


def extract_profile_card_field_display(profile_card: dict[str, Any], field_name: str) -> str:
    fields = profile_card.get("fields")
    if not isinstance(fields, dict):
        return ""
    return extract_json_display_or_value(fields.get(field_name))


def clean_compact_value(value: Any) -> str:
    if value in (None, ""):
        return ""
    text = str(value).strip()
    return re.sub(r"\s+", " ", text)


def has_legal_org_prefix(value: str) -> bool:
    return bool(re.search(r"\b(ООО|АО|ПАО|ЗАО|ОАО|ФГУП|ГБУ|МУП)\b", value, flags=re.IGNORECASE))


def infer_legal_customer_from_title(title: str) -> str:
    match = re.search(r"\b(ООО|АО|ПАО|ЗАО|ОАО|ФГУП|ГБУ|МУП)\s*[«\"]([^»\"]{2,120})[»\"]", title or "")
    if not match:
        return ""
    return f"{match.group(1)} «{match.group(2).strip()}»"


def compact_customer_display(card_customer: str, profile_customer: str, title_customer: str) -> str:
    card_clean = clean_compact_value(card_customer)
    profile_clean = clean_compact_value(profile_customer)
    title_clean = clean_compact_value(title_customer)
    if not profile_clean:
        if has_legal_org_prefix(card_clean):
            return card_clean
        if has_legal_org_prefix(title_clean):
            return title_clean
        return card_clean
    if not card_clean:
        return profile_clean
    if has_legal_org_prefix(card_clean):
        return card_clean
    if has_legal_org_prefix(profile_clean):
        return profile_clean
    if has_legal_org_prefix(title_clean):
        return title_clean
    return card_clean


def compact_service_port_display(port_display: str) -> str:
    display = clean_compact_value(port_display)
    if not display:
        return ""
    parts = [part.strip() for part in display.split(";") if part.strip()]
    if not parts or len(parts) > 12:
        return ""
    for part in parts:
        if len(part) > 45:
            return ""
        if "," in part:
            return ""
        if re.search(r"\b(район|пос[её]лок|город|санатор|пансионат|лагер|территори|акватори)\b", part, flags=re.IGNORECASE):
            return ""
    return "; ".join(parts)


def compact_service_area_display(object_location: str, service_area: str, port_display: str) -> str:
    object_clean = clean_compact_value(object_location)
    if object_clean:
        return object_clean
    service_area_clean = clean_compact_value(service_area)
    if service_area_clean:
        return service_area_clean
    port_clean = compact_service_port_display(port_display)
    if not port_clean:
        return ""
    ports = [part.strip() for part in port_clean.split(";") if part.strip()]
    if len(ports) == 1:
        return f"Акватория морского порта {ports[0]}."
    return f"Акватории морских портов {', '.join(ports)}."


def extract_title_ports(title: str) -> list[str]:
    title_low = clean_compact_value(title).lower()
    markers = [
        ("большой порт санкт-петербург", "Большой порт Санкт-Петербург"),
        ("пассажирский порт санкт-петербург", "Пассажирский порт Санкт-Петербург"),
        ("усть-луга", "Усть-Луга"),
        ("высоцк", "Высоцк"),
        ("выборг", "Выборг"),
        ("приморск", "Приморск"),
        ("новороссийск", "Новороссийск"),
        ("ростов-на-дону", "Ростов-на-Дону"),
        ("ростов на дону", "Ростов-на-Дону"),
        ("архангельск", "Архангельск"),
        ("мурманск", "Мурманск"),
        ("магадан", "Магадан"),
        ("тамань", "Тамань"),
        ("кавказ", "Кавказ"),
        ("темрюк", "Темрюк"),
        ("керчь", "Керчь"),
        ("владивосток", "Владивосток"),
        ("находка", "Находка"),
        ("восточный", "Восточный"),
        ("посьет", "Посьет"),
        ("зарубино", "Зарубино"),
        ("советская гавань", "Советская Гавань"),
        ("корсаков", "Корсаков"),
        ("ванино", "Ванино"),
        ("петропавловск-камчатский", "Петропавловск-Камчатский"),
        ("певек", "Певек"),
        ("анадырь", "Анадырь"),
        ("азов", "Азов"),
        ("махачкала", "Махачкала"),
    ]
    result: list[str] = []
    for marker, canonical in markers:
        if marker in title_low and canonical not in result:
            result.append(canonical)
    return result


def compact_title_port_display(title: str) -> str:
    ports = extract_title_ports(title)
    return "; ".join(ports)


def compact_nonterminal_port_display(
    project_profile_type: str,
    port_display: str,
    profile_ports_display: str,
    project_title: str,
) -> str:
    if project_profile_type not in {"dredging_maintenance", "port_wide_project"}:
        return clean_compact_value(port_display)
    title_ports = extract_title_ports(project_title)
    if len(title_ports) > 1:
        return "; ".join(title_ports)
    profile_ports = compact_service_port_display(profile_ports_display)
    if profile_ports and ";" in profile_ports:
        return profile_ports
    if title_ports:
        return title_ports[0]
    return clean_compact_value(port_display)


def choose_service_port_display(project_title: str, port_display: str, profile_ports_display: str) -> str:
    title_ports_display = compact_title_port_display(project_title)
    title_clean = compact_service_port_display(title_ports_display)
    card_clean = compact_service_port_display(port_display)
    profile_clean = compact_service_port_display(profile_ports_display)

    if title_clean and title_clean.count(";") >= 1:
        return title_clean
    if card_clean and (not profile_clean or card_clean.count(";") >= profile_clean.count(";")):
        return card_clean
    if profile_clean:
        return profile_clean
    if title_clean:
        return title_clean
    return ""


def compact_nonterminal_location_display(
    object_location: str,
    profile_card: dict[str, Any],
    project_profile_type: str,
    project_title: str,
) -> str:
    object_clean = clean_compact_value(object_location)
    if object_clean:
        return object_clean
    direct_profile_location = extract_profile_card_field_display(profile_card, "object_location")
    if direct_profile_location:
        return direct_profile_location
    water_area = extract_profile_card_field_display(profile_card, "water_area")
    if water_area:
        return water_area
    port_area = clean_compact_value(extract_profile_card_field_summary(profile_card, "port_area_summary"))
    if port_area:
        return port_area
    if project_profile_type not in {"dredging_maintenance", "port_wide_project"}:
        return ""
    title_ports = extract_title_ports(project_title)
    if len(title_ports) > 1:
        return f"Акватории морских портов {', '.join(title_ports)}."
    if len(title_ports) == 1:
        return f"Акватория морского порта {title_ports[0]}."
    return ""


def compact_annual_capacity_raw(annual_capacity: dict[str, Any]) -> str:
    raw = annual_capacity.get("raw")
    unit = clean_compact_value(annual_capacity.get("unit"))
    if raw not in (None, ""):
        if isinstance(raw, (int, float)) and unit:
            return f"{raw:g} {unit}"
        return clean_compact_value(raw)
    value = annual_capacity.get("value")
    if value not in (None, "") and unit:
        if isinstance(value, (int, float)):
            return f"{value:g} {unit}"
        value_clean = clean_compact_value(value)
        return f"{value_clean} {unit}" if value_clean else ""
    return ""


def build_project_profile_note(project_profile_type: str) -> str:
    notes = {
        "service_company": "service activity; service_ports/service_area describe operating area, not a single terminal port",
        "dredging_maintenance": "dredging/maintenance profile; infrastructure details belong in evidence_pack",
        "port_wide_project": "port-wide profile; detailed infrastructure belongs in evidence_pack",
        "rosmorport_project": "Rosmorport/broad infrastructure profile; detailed objects belong in evidence_pack",
        "plarn_project": "low-priority PLARN/environmental-safety profile",
        "environmental_only": "environmental-only profile; not a primary KB terminal input",
        "unknown_other": "non-typical or insufficiently structured profile",
    }
    return notes.get(project_profile_type or "", "")


def extract_profile_card_summary(profile_card: dict[str, Any]) -> str:
    fields = profile_card.get("fields")
    if not isinstance(fields, dict):
        return ""
    preferred_order = [
        "service_operation_summary",
        "service_area_summary",
        "dredging_summary",
        "port_area_summary",
        "affected_berths",
        "ports",
        "object_location",
    ]
    parts: list[str] = []
    for field_name in preferred_order:
        value = extract_json_summary(fields.get(field_name))
        if value:
            parts.append(f"{field_name}: {value}")
    if not parts:
        for field_name, payload in fields.items():
            value = extract_json_summary(payload)
            if value:
                parts.append(f"{field_name}: {value}")
    return "; ".join(parts[:6])


def marker_to_int(values: list[Any], marker: str) -> int:
    normalized = {str(item).strip() for item in values}
    return 1 if marker in normalized else 0


def join_values(values: list[Any]) -> str:
    cleaned = [str(item).strip() for item in values if str(item).strip()]
    return "; ".join(cleaned)


def make_text_preview(value: str, max_chars: int = 600) -> str:
    compact = " ".join(str(value or "").split())
    if len(compact) <= max_chars:
        return compact
    return compact[: max_chars - 3].rstrip() + "..."


def normalize_excel_value(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, str):
        return re.sub(r"[\x00-\x08\x0b-\x0c\x0e-\x1f]", "", value)
    return value
