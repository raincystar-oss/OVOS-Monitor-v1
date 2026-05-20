from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass


@dataclass
class MonitoringDetailsForUpsert:
    announcement_id: int
    source_url: str | None
    customer_details: str | None
    customer_details_candidate: str | None
    customer_email: str | None
    customer_domain: str | None
    executor_name: str | None
    executor_email: str | None
    executor_domain: str | None
    activity_name: str | None
    activity_name_candidate: str | None
    activity_goal: str | None
    activity_goal_candidate: str | None
    access_open_date: str | None
    access_deadline: str | None
    materials_url: str | None
    materials_url_candidate_1: str | None
    materials_url_candidate_2: str | None
    materials_url_candidate_3: str | None
    materials_candidate_confidence_1: float | None
    materials_candidate_confidence_2: float | None
    materials_candidate_confidence_3: float | None
    materials_candidate_source_1: str | None
    materials_candidate_source_2: str | None
    materials_candidate_source_3: str | None
    materials_candidate_reason_1: str | None
    materials_candidate_reason_2: str | None
    materials_candidate_reason_3: str | None
    materials_discovery_status: str | None
    materials_discovery_type: str | None
    materials_discovery_source_url: str | None
    materials_notice_file_url: str | None
    materials_project_page_url: str | None
    materials_handoff_url: str | None
    materials_assets_json: str | None
    materials_match_title: str | None
    materials_match_score: float | None
    materials_discovery_domains_scanned: int | None
    materials_discovery_links_found: int | None
    materials_discovery_candidates_kept: int | None
    materials_published_at: str | None
    materials_deadline: str | None
    parsed_at: str


def upsert_monitoring_details(conn: sqlite3.Connection, item: MonitoringDetailsForUpsert) -> str:
    exists = conn.execute(
        "SELECT 1 FROM monitoring_details WHERE announcement_id = ?",
        (item.announcement_id,),
    ).fetchone()

    if exists is None:
        conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, customer_details, customer_details_candidate,
                customer_email, customer_domain, executor_name, executor_email, executor_domain,
                activity_name, activity_name_candidate, activity_goal, activity_goal_candidate,
                access_open_date, access_deadline, materials_url,
                materials_url_candidate_1, materials_url_candidate_2, materials_url_candidate_3,
                materials_candidate_confidence_1, materials_candidate_confidence_2, materials_candidate_confidence_3,
                materials_candidate_source_1, materials_candidate_source_2, materials_candidate_source_3,
                materials_candidate_reason_1, materials_candidate_reason_2, materials_candidate_reason_3,
                materials_discovery_status, materials_discovery_type, materials_discovery_source_url,
                materials_notice_file_url, materials_project_page_url, materials_handoff_url,
                materials_assets_json, materials_match_title, materials_match_score,
                materials_discovery_domains_scanned, materials_discovery_links_found, materials_discovery_candidates_kept,
                materials_published_at, materials_deadline, parsed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                item.announcement_id,
                item.source_url,
                item.customer_details,
                item.customer_details_candidate,
                item.customer_email,
                item.customer_domain,
                item.executor_name,
                item.executor_email,
                item.executor_domain,
                item.activity_name,
                item.activity_name_candidate,
                item.activity_goal,
                item.activity_goal_candidate,
                item.access_open_date,
                item.access_deadline,
                item.materials_url,
                item.materials_url_candidate_1,
                item.materials_url_candidate_2,
                item.materials_url_candidate_3,
                item.materials_candidate_confidence_1,
                item.materials_candidate_confidence_2,
                item.materials_candidate_confidence_3,
                item.materials_candidate_source_1,
                item.materials_candidate_source_2,
                item.materials_candidate_source_3,
                item.materials_candidate_reason_1,
                item.materials_candidate_reason_2,
                item.materials_candidate_reason_3,
                item.materials_discovery_status,
                item.materials_discovery_type,
                item.materials_discovery_source_url,
                item.materials_notice_file_url,
                item.materials_project_page_url,
                item.materials_handoff_url,
                item.materials_assets_json,
                item.materials_match_title,
                item.materials_match_score,
                item.materials_discovery_domains_scanned,
                item.materials_discovery_links_found,
                item.materials_discovery_candidates_kept,
                item.materials_published_at,
                item.materials_deadline,
                item.parsed_at,
            ),
        )
        return "inserted"

    conn.execute(
        """
        UPDATE monitoring_details
        SET
            source_url = ?,
            customer_details = ?,
            customer_details_candidate = ?,
            customer_email = ?,
            customer_domain = ?,
            executor_name = ?,
            executor_email = ?,
            executor_domain = ?,
            activity_name = ?,
            activity_name_candidate = ?,
            activity_goal = ?,
            activity_goal_candidate = ?,
            access_open_date = ?,
            access_deadline = ?,
            materials_url = ?,
            materials_url_candidate_1 = ?,
            materials_url_candidate_2 = ?,
            materials_url_candidate_3 = ?,
            materials_candidate_confidence_1 = ?,
            materials_candidate_confidence_2 = ?,
            materials_candidate_confidence_3 = ?,
            materials_candidate_source_1 = ?,
            materials_candidate_source_2 = ?,
            materials_candidate_source_3 = ?,
            materials_candidate_reason_1 = ?,
            materials_candidate_reason_2 = ?,
            materials_candidate_reason_3 = ?,
            materials_discovery_status = ?,
            materials_discovery_type = ?,
            materials_discovery_source_url = ?,
            materials_notice_file_url = ?,
            materials_project_page_url = ?,
            materials_handoff_url = ?,
            materials_assets_json = ?,
            materials_match_title = ?,
            materials_match_score = ?,
            materials_discovery_domains_scanned = ?,
            materials_discovery_links_found = ?,
            materials_discovery_candidates_kept = ?,
            materials_published_at = ?,
            materials_deadline = ?,
            parsed_at = ?
        WHERE announcement_id = ?
        """,
        (
            item.source_url,
            item.customer_details,
            item.customer_details_candidate,
            item.customer_email,
            item.customer_domain,
            item.executor_name,
            item.executor_email,
            item.executor_domain,
            item.activity_name,
            item.activity_name_candidate,
            item.activity_goal,
            item.activity_goal_candidate,
            item.access_open_date,
            item.access_deadline,
            item.materials_url,
            item.materials_url_candidate_1,
            item.materials_url_candidate_2,
            item.materials_url_candidate_3,
            item.materials_candidate_confidence_1,
            item.materials_candidate_confidence_2,
            item.materials_candidate_confidence_3,
            item.materials_candidate_source_1,
            item.materials_candidate_source_2,
            item.materials_candidate_source_3,
            item.materials_candidate_reason_1,
            item.materials_candidate_reason_2,
            item.materials_candidate_reason_3,
            item.materials_discovery_status,
            item.materials_discovery_type,
            item.materials_discovery_source_url,
            item.materials_notice_file_url,
            item.materials_project_page_url,
            item.materials_handoff_url,
            item.materials_assets_json,
            item.materials_match_title,
            item.materials_match_score,
            item.materials_discovery_domains_scanned,
            item.materials_discovery_links_found,
            item.materials_discovery_candidates_kept,
            item.materials_published_at,
            item.materials_deadline,
            item.parsed_at,
            item.announcement_id,
        ),
    )
    return "updated"
