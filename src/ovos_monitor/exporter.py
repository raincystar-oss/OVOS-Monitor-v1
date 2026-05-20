from __future__ import annotations

import sqlite3
from pathlib import Path

from openpyxl import Workbook
from ovos_monitor.ui.service import get_manual_url_needed


def export_excel_snapshot(conn: sqlite3.Connection, export_dir: str, file_name: str = "ovos_snapshot.xlsx") -> str:
    Path(export_dir).mkdir(parents=True, exist_ok=True)
    output_path = Path(export_dir) / file_name

    workbook = Workbook()
    default_sheet = workbook.active
    workbook.remove(default_sheet)

    write_announcements_sheet(conn=conn, workbook=workbook)
    write_sheet_from_query(
        conn=conn,
        workbook=workbook,
        sheet_name="monitoring_details",
        query="""
            SELECT
                id, announcement_id, source_url,
                customer_details, customer_details_candidate,
                customer_email, customer_domain,
                executor_name, executor_email, executor_domain,
                activity_name, activity_name_candidate,
                activity_goal, activity_goal_candidate,
                access_open_date, access_deadline, materials_url,
                materials_url_candidate_1, materials_url_candidate_2, materials_url_candidate_3,
                materials_candidate_confidence_1, materials_candidate_confidence_2, materials_candidate_confidence_3,
                materials_candidate_source_1, materials_candidate_source_2, materials_candidate_source_3,
                materials_candidate_reason_1, materials_candidate_reason_2, materials_candidate_reason_3,
                materials_discovery_status, materials_discovery_type, materials_discovery_source_url,
                materials_notice_file_url, materials_project_page_url, materials_handoff_url,
                materials_assets_json, materials_match_title, materials_match_score,
                materials_discovery_domains_scanned, materials_discovery_links_found, materials_discovery_candidates_kept,
                materials_published_at,
                materials_deadline,
                COALESCE(materials_published_at, access_open_date) AS effective_open_date,
                COALESCE(materials_deadline, access_deadline, access_open_date) AS effective_deadline,
                parsed_at
            FROM monitoring_details
            ORDER BY id ASC
        """,
    )
    write_sheet_from_query(
        conn=conn,
        workbook=workbook,
        sheet_name="downloads",
        query="""
            SELECT
                id, announcement_id, materials_url, attempt_at, status, http_status,
                error_message, saved_path, retry_count, next_retry_at, bytes_downloaded, duration_ms
            FROM downloads
            ORDER BY id ASC
        """,
    )
    write_sheet_from_query(
        conn=conn,
        workbook=workbook,
        sheet_name="files",
        query="""
            SELECT
                id, announcement_id, download_id, file_name, file_path, file_ext, pages,
                score, exclude_flag, exclude_reason, extracted_path, indexed_flag, created_at
            FROM files
            ORDER BY id ASC
        """,
    )
    write_manual_url_needed_sheet(conn=conn, workbook=workbook)

    workbook.save(output_path)
    return str(output_path)


def write_sheet_from_query(conn: sqlite3.Connection, workbook: Workbook, sheet_name: str, query: str) -> None:
    rows = conn.execute(query).fetchall()
    sheet = workbook.create_sheet(title=sheet_name)
    if not rows:
        return
    headers = list(rows[0].keys())
    sheet.append(headers)
    for row in rows:
        sheet.append([row[col] for col in headers])


def write_announcements_sheet(conn: sqlite3.Connection, workbook: Workbook) -> None:
    rows = conn.execute(
        """
        SELECT
            id, source_name, post_url, title, published_at, region, customer,
            include_flag, include_reason, first_seen_at, last_seen_at
        FROM announcements
        ORDER BY id ASC
        """
    ).fetchall()
    sheet = workbook.create_sheet(title="announcements")
    if not rows:
        return

    headers = [
        "id",
        "source_name",
        "post_url",
        "title",
        "published_at",
        "region",
        "customer",
        "include_flag",
        "include_reason",
        "matched_title_keywords",
        "matched_customer_keywords",
        "matched_exclude_title_keywords",
        "region_limited_rejected",
        "no_include_signal",
        "first_seen_at",
        "last_seen_at",
    ]
    sheet.append(headers)

    for row in rows:
        reason = (row["include_reason"] or "").strip()
        parsed = parse_include_reason(reason)
        sheet.append(
            [
                row["id"],
                row["source_name"],
                row["post_url"],
                row["title"],
                row["published_at"],
                row["region"],
                row["customer"],
                row["include_flag"],
                row["include_reason"],
                parsed["matched_title_keywords"],
                parsed["matched_customer_keywords"],
                parsed["matched_exclude_title_keywords"],
                parsed["region_limited_rejected"],
                parsed["no_include_signal"],
                row["first_seen_at"],
                row["last_seen_at"],
            ]
        )


def parse_include_reason(reason: str) -> dict[str, str]:
    parts = [p.strip() for p in reason.split(";") if p and p.strip()]
    title_hits: list[str] = []
    customer_hits: list[str] = []
    exclude_title_hits: list[str] = []
    region_limited_rejected = "0"
    no_include_signal = "0"

    for part in parts:
        if part.startswith("include_title_keyword:"):
            payload = part.split(":", 1)[1].strip()
            if payload:
                title_hits.append(payload)
            continue
        if part.startswith("include_customer_keyword:"):
            payload = part.split(":", 1)[1].strip()
            if payload:
                customer_hits.append(payload)
            continue
        if part.startswith("exclude_title_keyword:"):
            payload = part.split(":", 1)[1].strip()
            if payload:
                exclude_title_hits.append(payload)
            continue
        if part.startswith("region_not_allowed_for_keywords:"):
            region_limited_rejected = "1"
            continue
        if part == "no_include_signal":
            no_include_signal = "1"

    return {
        "matched_title_keywords": "; ".join(title_hits),
        "matched_customer_keywords": "; ".join(customer_hits),
        "matched_exclude_title_keywords": "; ".join(exclude_title_hits),
        "region_limited_rejected": region_limited_rejected,
        "no_include_signal": no_include_signal,
    }


def write_manual_url_needed_sheet(conn: sqlite3.Connection, workbook: Workbook) -> None:
    queue = get_manual_url_needed(conn, limit=500)
    latest_crawl_started_at = queue["latest_crawl_started_at"]
    sheet = workbook.create_sheet(title="manual_url_needed")
    headers = [
        "queue_type",
        "action_required",
        "latest_crawl_started_at",
        "announcement_id",
        "title",
        "region",
        "customer",
        "post_url",
        "published_at",
        "first_seen_at",
        "last_changed_at",
        "last_seen_at",
        "access_open_date",
        "access_deadline",
        "materials_published_at",
        "materials_deadline",
        "materials_discovery_status",
        "materials_discovery_type",
        "manual_review_status",
        "manual_reviewed_at",
        "manual_review_comment",
        "materials_url_candidate_1",
        "materials_url_candidate_2",
        "materials_url_candidate_3",
        "materials_candidate_source_1",
        "materials_candidate_source_2",
        "materials_candidate_source_3",
        "materials_candidate_reason_1",
        "materials_candidate_reason_2",
        "materials_candidate_reason_3",
    ]
    sheet.append(headers)
    for row in queue["fresh_rows"] + queue["recent_rows"]:
        sheet.append(
            [
                row["queue_type"],
                row["action_required"],
                latest_crawl_started_at,
                row["announcement_id"],
                row["title"],
                row["region"],
                row["customer"],
                row["post_url"],
                row["published_at"],
                row["first_seen_at"],
                row["last_changed_at"],
                row["last_seen_at"],
                row["access_open_date"],
                row["access_deadline"],
                row["materials_published_at"],
                row["materials_deadline"],
                row["materials_discovery_status"],
                row["materials_discovery_type"],
                row["manual_review_status"],
                row["manual_reviewed_at"],
                row["manual_review_comment"],
                row["materials_url_candidate_1"],
                row["materials_url_candidate_2"],
                row["materials_url_candidate_3"],
                row["materials_candidate_source_1"],
                row["materials_candidate_source_2"],
                row["materials_candidate_source_3"],
                row["materials_candidate_reason_1"],
                row["materials_candidate_reason_2"],
                row["materials_candidate_reason_3"],
            ]
        )
