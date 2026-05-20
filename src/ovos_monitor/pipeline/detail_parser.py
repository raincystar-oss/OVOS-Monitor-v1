from __future__ import annotations

import logging
import json
import re
import sqlite3
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup, Tag
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ovos_monitor.core.config import AppConfig
from ovos_monitor.core.url_normalization import normalize_known_source_url
from ovos_monitor.db import MonitoringDetailsForUpsert, upsert_monitoring_details
from ovos_monitor.pipeline.regional_discovery.asset_classifier import looks_like_material_delivery_url
from ovos_monitor.pipeline.llm_materials_assist import (
    LlmAssistUnavailable,
    LlmCandidate,
    resolve_materials_with_llm,
)
from ovos_monitor.pipeline.list_crawler import clean_text, normalize_date
from ovos_monitor.pipeline.regional_discovery import (
    ProjectContext,
    resolve_materials_entrypoint,
    resolve_materials_via_region,
    should_promote_file_like_candidate,
)
from ovos_monitor.pipeline.regional_discovery.search import (
    build_site_search_urls,
    iter_site_search_pages,
)
from ovos_monitor.pipeline.regional_discovery.url_rules import (
    FILE_EXTENSIONS,
    is_generic_llm_target,
    is_weak_project_page_path,
    looks_like_irrelevant_document_url,
    looks_like_technical_asset_url,
    looks_like_trusted_share_url,
)
from ovos_monitor.pipeline.queue_priority import get_latest_crawl_started_at

LOGGER = logging.getLogger(__name__)

DOWNLOAD_PENDING_REFRESH_REASON = "download_pending"

WEAK_ENTRYPOINT_MAX_SEARCH_URLS = 3
WEAK_ENTRYPOINT_MAX_QUERIES = 3
WEAK_ENTRYPOINT_MAX_REQUEST_URLS = 2
WEAK_ENTRYPOINT_MAX_RESULT_PAGES = 1
WEAK_ENTRYPOINT_MAX_FOLLOWUP_PAGES = 3

LEGAL_FORM_REPLACEMENTS: list[tuple[str, str]] = [
    (r"Федеральное государственное бюджетное учреждение", "ФГБУ"),
    (r"Муниципальное бюджетное учреждение", "МБУ"),
    (r"Государственное бюджетное учреждение", "ГБУ"),
    (r"Федеральное государственное унитарное предприятие", "ФГУП"),
    (r"Муниципальное унитарное предприятие", "МУП"),
    (r"Государственное унитарное предприятие", "ГУП"),
    (r"Публичное акционерное общество", "ПАО"),
    (r"Закрытое акционерное общество", "ЗАО"),
    (r"Открытое акционерное общество", "ОАО"),
    (r"Акционерное общество", "АО"),
    (r"Общество с ограниченной ответственностью", "ООО"),
    (r"Индивидуальный предприниматель", "ИП"),
]


@dataclass
class DetailParseStats:
    total_selected: int = 0
    success: int = 0
    failed: int = 0
    inserted: int = 0
    updated: int = 0
    materials_url_found: int = 0
    source_url_found: int = 0
    field_coverage_hits: int = 0
    fallback_attempted: int = 0
    fallback_candidates_found: int = 0
    fallback_admin_hits: int = 0
    fallback_executor_hits: int = 0
    fallback_customer_hits: int = 0
    llm_fallback_attempted: int = 0
    llm_fallback_applied: int = 0
    llm_fallback_errors: int = 0


@dataclass
class MaterialsCandidate:
    url: str
    confidence: float
    source: str
    reason: str


FIELD_SYNONYMS: dict[str, list[str]] = {
    "source_url": [
        "ссылка, по которой размещен анонс",
        "ссылка по которой размещен анонс",
        "источник анонса",
        "источник",
        "ссылка на источник",
    ],
    "customer_details": [
        "заказчик",
        "сведения о заказчике",
        "информация о заказчике",
        "наименование заказчика",
        "инициатор обсуждений",
        "инициатор",
    ],
    "activity_name": [
        "наименование деятельности",
        "наименование планируемой хозяйственной и иной деятельности",
        "наименование планируемой хозяйственной и (или) иной деятельности",
        "наименование планируемой (намечаемой) хозяйственной и иной деятельности",
        "наименование планируемой хозяйственной деятельности",
        "вид деятельности",
        "планируемая деятельность",
    ],
    "activity_goal": [
        "цель деятельности",
        "цель планируемой хозяйственной деятельности",
        "цель планируемой хозяйственной и иной деятельности",
        "цель планируемой (намечаемой) хозяйственной и иной деятельности",
        "цель планируемой хозяйственной и (или) иной деятельности",
        "цель",
        "цели деятельности",
    ],
    "access_open_date": [
        "дата открытия доступа",
        "дата открытия доступа к объекту",
        "дата начала доступа",
        "дата размещения объекта обсуждений",
    ],
    "access_deadline": [
        "срок доступности объекта обсуждений",
        "срок размещения объекта обсуждений",
        "срок доступности объекта",
        "срок доступа",
        "дата окончания доступа",
        "окончание доступа",
    ],
    "materials_url": [
        "электронная ссылка на место размещения материалов",
        "можно ознакомиться по ссылке",
        "ссылка на место размещения материалов",
        "ссылка на материалы",
        "место размещения материалов",
        "по ссылке",
        "материалы размещены по ссылке",
        "объект обсуждений размещен для ознакомления общественности в электронном виде по ссылке",
        "объект обсуждений размещен в электронном виде по ссылке",
        "объект обсуждений размещен по ссылке",
        "информация о размещении объекта обсуждений в сети интернет",
        "информация о размещении окончательных материалов оценки воздействия на окружающую среду в сети интернет",
    ],
    "materials_published_at": [
        "дата размещения материалов",
        "дата и срок размещения в сети Интернет",
        "дата публикации материалов",
        "размещение материалов",
    ],
    "materials_deadline": [
        "срок размещения материалов",
        "сроки размещения материалов",
        "окончание размещения материалов",
        "срок доступности до",
    ],
}


def parse_details_for_included(conn: sqlite3.Connection, cfg: AppConfig) -> DetailParseStats:
    stats = DetailParseStats()
    session = build_session(cfg)
    llm_unavailable_for_run = False
    run_token = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    diagnostics_path = prepare_m4_diagnostics_path(cfg, run_token)
    if cfg.fallback.enable_web_search:
        LOGGER.warning(
            "fallback.enable_web_search is set but external web search fallback is not implemented; setting is ignored."
        )
    if cfg.fallback.disable_retries_for_discovery:
        LOGGER.warning(
            "Fallback discovery runs with retries disabled (test mode). "
            "Set fallback.disable_retries_for_discovery=false for production."
        )
    if cfg.fallback.discovery_recent_days:
        LOGGER.warning(
            "Fallback discovery is limited to recent %s days (test mode). "
            "Set fallback.discovery_recent_days=null for production.",
            cfg.fallback.discovery_recent_days,
        )

    rows = select_detail_rows(conn, cfg)
    export_m4_selected_batch(rows, cfg, run_token)

    stats.total_selected = len(rows)
    for row in rows:
        announcement_id = int(row["id"])
        post_url = row["post_url"]
        title = row["title"] or ""
        region = row["region"] or ""
        customer = row["customer"] or ""
        published_at = (row["published_at"] or "").strip()
        last_seen_at = (row["last_seen_at"] or "").strip()
        try:
            prev = conn.execute(
                "SELECT materials_url FROM monitoring_details WHERE announcement_id = ?",
                (announcement_id,),
            ).fetchone()
            prev_materials_url = (prev["materials_url"] or "").strip() if prev else ""
            html = fetch_page(session, post_url, cfg.http.timeout_sec)
            parsed = parse_detail_page(html, post_url)
            materials_result = None
            entrypoint_result = None
            regional_result = None
            llm_attempted = False
            llm_applied = False
            llm_error: str | None = None
            project_context = ProjectContext(
                announcement_id=announcement_id,
                title=title,
                region=region,
                customer=customer,
                post_url=post_url,
                published_at=published_at,
                parsed_customer=parsed.customer_details,
                parsed_activity_name=parsed.activity_name,
            )
            if cfg.fallback.discovery_enabled and parsed.materials_url:
                entrypoint_result = resolve_materials_entrypoint(
                    session=session,
                    cfg=cfg,
                    project=project_context,
                    entrypoint_url=parsed.materials_url,
                    source="ovos",
                )
                materials_result = entrypoint_result
                if entrypoint_result.direct_materials_url:
                    parsed.materials_url = normalize_candidate_url(
                        entrypoint_result.direct_materials_url,
                        page_url=post_url,
                    )
                    parsed.materials_discovery_status = "confirmed"
                else:
                    parsed.materials_url = None
            entrypoint_has_usable_result = is_strong_entrypoint_result(materials_result)
            if cfg.fallback.discovery_enabled and not entrypoint_has_usable_result:
                regional_result = resolve_materials_via_region(
                    session=session,
                    cfg=cfg,
                    project=project_context,
                )
                if regional_result.direct_materials_url:
                    parsed.materials_url = normalize_candidate_url(
                        regional_result.direct_materials_url,
                        page_url=post_url,
                    )
                    parsed.materials_discovery_status = "confirmed"
                elif regional_result.project_page_url:
                    project_page_candidate = normalize_candidate_url(
                        regional_result.project_page_url,
                        page_url=post_url,
                    )
                    if project_page_candidate and should_promote_file_like_candidate(project_page_candidate, regional_result):
                        parsed.materials_url = project_page_candidate
                        parsed.materials_discovery_status = "confirmed"
                if regional_result.status != "none" or materials_result is None:
                    materials_result = regional_result
            weak_entrypoint_candidates: list[MaterialsCandidate] = []
            weak_entrypoint_links_found = 0
            weak_entrypoint_domain_used = None
            scanned_domains = 0
            links_found = 0
            weak_search_seed_url = None
            if cfg.fallback.discovery_enabled and not parsed.materials_url:
                weak_search_seed_url = get_site_search_seed_url(entrypoint_result, materials_result)
            if weak_search_seed_url:
                weak_entrypoint_candidates, weak_entrypoint_links_found, weak_entrypoint_domain_used = (
                    find_candidates_via_weak_entrypoint_site_search(
                        session=session,
                        cfg=cfg,
                        project_page_url=weak_search_seed_url,
                        query_title=title,
                        customer=customer,
                        page_text=clean_text(html),
                    )
                )
            candidates: list[MaterialsCandidate] = []
            generic_candidates: list[MaterialsCandidate] = []
            should_discover = cfg.fallback.generic_discovery_enabled and (
                not parsed.materials_url or cfg.fallback.force_discovery_even_if_materials_url_present
            )
            if should_discover and cfg.fallback.discovery_recent_days:
                if not is_within_recent_days(published_at or last_seen_at, cfg.fallback.discovery_recent_days):
                    should_discover = False
            if should_discover:
                stats.fallback_attempted += 1
                generic_candidates, scanned_domains, links_found = discover_materials_candidates(
                    session=session,
                    cfg=cfg,
                    html=html,
                    page_url=post_url,
                    title=title,
                    region=region,
                    customer=customer,
                    executor_name=parsed.executor_name,
                    executor_domain=parsed.executor_domain,
                    customer_domain=parsed.customer_domain,
                )
                if generic_candidates:
                    stats.fallback_candidates_found += len(generic_candidates)
                    for cand in generic_candidates:
                        if cand.source == "admin":
                            stats.fallback_admin_hits += 1
                        elif cand.source == "executor":
                            stats.fallback_executor_hits += 1
                        elif cand.source == "customer":
                            stats.fallback_customer_hits += 1
            candidates = merge_materials_candidates(weak_entrypoint_candidates, generic_candidates)
            if candidates:
                apply_materials_candidates(parsed, candidates, max_candidates=cfg.fallback.max_candidates)
                promote_strong_materials_candidate(parsed, candidates)
            total_domains_scanned = scanned_domains + (1 if weak_entrypoint_domain_used else 0)
            total_links_found = links_found + weak_entrypoint_links_found
            if candidates or total_domains_scanned or total_links_found:
                parsed.materials_discovery_domains_scanned = total_domains_scanned
                parsed.materials_discovery_links_found = total_links_found
                parsed.materials_discovery_candidates_kept = len(candidates)
            if cfg.m4_llm_fallback.enabled and not llm_unavailable_for_run and not parsed.materials_url:
                stats.llm_fallback_attempted += 1
                llm_attempted = True
                try:
                    llm_suggestion = resolve_materials_with_llm(
                        cfg=cfg,
                        announcement_id=announcement_id,
                        page_url=post_url,
                        title=title,
                        region=region,
                        customer=customer,
                        html=html,
                        existing_candidates=[
                            LlmCandidate(
                                url=candidate.url,
                                title=None,
                                context=candidate.reason,
                                source=candidate.source,
                                confidence=candidate.confidence,
                            )
                            for candidate in candidates
                        ],
                    )
                except LlmAssistUnavailable as exc:
                    stats.llm_fallback_errors += 1
                    llm_unavailable_for_run = True
                    llm_error = str(exc)
                    LOGGER.warning("M4 LLM fallback disabled for this run: %s", exc)
                except Exception as exc:
                    stats.llm_fallback_errors += 1
                    llm_error = str(exc)
                    LOGGER.warning(
                        "M4 LLM fallback failed announcement_id=%s url=%s error=%s",
                        announcement_id,
                        post_url,
                        exc,
                    )
                else:
                    if llm_suggestion:
                        if apply_llm_materials_suggestion(
                            parsed,
                            llm_suggestion,
                            page_url=post_url,
                            session=session,
                            cfg=cfg,
                        ):
                            stats.llm_fallback_applied += 1
                            llm_applied = True
            reconcile_materials_discovery_status(
                parsed=parsed,
                materials_result=materials_result,
                candidates=candidates,
            )
            status = upsert_monitoring_details(
                conn,
                MonitoringDetailsForUpsert(
                    announcement_id=announcement_id,
                    source_url=post_url,
                    customer_details=parsed.customer_details,
                    customer_details_candidate=parsed.customer_details_candidate,
                    customer_email=parsed.customer_email,
                    customer_domain=parsed.customer_domain,
                    executor_name=parsed.executor_name,
                    executor_email=parsed.executor_email,
                    executor_domain=parsed.executor_domain,
                    activity_name=parsed.activity_name,
                    activity_name_candidate=parsed.activity_name_candidate,
                    activity_goal=parsed.activity_goal,
                    activity_goal_candidate=parsed.activity_goal_candidate,
                    access_open_date=parsed.access_open_date,
                    access_deadline=parsed.access_deadline,
                    materials_url=parsed.materials_url,
                    materials_url_candidate_1=parsed.materials_url_candidate_1,
                    materials_url_candidate_2=parsed.materials_url_candidate_2,
                    materials_url_candidate_3=parsed.materials_url_candidate_3,
                    materials_candidate_confidence_1=parsed.materials_candidate_confidence_1,
                    materials_candidate_confidence_2=parsed.materials_candidate_confidence_2,
                    materials_candidate_confidence_3=parsed.materials_candidate_confidence_3,
                    materials_candidate_source_1=parsed.materials_candidate_source_1,
                    materials_candidate_source_2=parsed.materials_candidate_source_2,
                    materials_candidate_source_3=parsed.materials_candidate_source_3,
                    materials_candidate_reason_1=parsed.materials_candidate_reason_1,
                    materials_candidate_reason_2=parsed.materials_candidate_reason_2,
                    materials_candidate_reason_3=parsed.materials_candidate_reason_3,
                    materials_discovery_status=parsed.materials_discovery_status,
                    materials_discovery_type=materials_result.status if materials_result else None,
                    materials_discovery_source_url=materials_result.source_url if materials_result else None,
                    materials_notice_file_url=materials_result.notice_file_url if materials_result else None,
                    materials_project_page_url=materials_result.project_page_url if materials_result else None,
                    materials_handoff_url=materials_result.handoff_url if materials_result else None,
                    materials_assets_json=json.dumps(materials_result.asset_urls, ensure_ascii=False) if materials_result and materials_result.asset_urls else None,
                    materials_match_title=materials_result.matched_title if materials_result else None,
                    materials_match_score=materials_result.confidence if materials_result else None,
                    materials_discovery_domains_scanned=parsed.materials_discovery_domains_scanned,
                    materials_discovery_links_found=parsed.materials_discovery_links_found,
                    materials_discovery_candidates_kept=parsed.materials_discovery_candidates_kept,
                    materials_published_at=parsed.materials_published_at,
                    materials_deadline=parsed.materials_deadline,
                    parsed_at=datetime.now(UTC).isoformat(),
                ),
            )
            sync_detail_refresh_state(
                conn,
                announcement_id=announcement_id,
                materials_url=parsed.materials_url,
            )

            stats.success += 1
            if status == "inserted":
                stats.inserted += 1
            else:
                stats.updated += 1
            if parsed.materials_url:
                stats.materials_url_found += 1
            stats.source_url_found += 1
            stats.field_coverage_hits += parsed.non_empty_fields_count()
            write_m4_diagnostic(
                diagnostics_path,
                {
                    "announcement_id": announcement_id,
                    "post_url": post_url,
                    "title": title,
                    "region": region,
                    "customer": customer,
                    "materials_url": parsed.materials_url,
                    "materials_discovery_status": parsed.materials_discovery_status,
                    "entrypoint_status": getattr(entrypoint_result, "status", None),
                    "entrypoint_reason": getattr(entrypoint_result, "reason", None),
                    "regional_status": getattr(regional_result, "status", None),
                    "regional_reason": getattr(regional_result, "reason", None),
                    "materials_discovery_type": getattr(materials_result, "status", None),
                    "materials_discovery_reason": getattr(materials_result, "reason", None),
                    "materials_url_candidate_1": parsed.materials_url_candidate_1,
                    "materials_candidate_source_1": parsed.materials_candidate_source_1,
                    "materials_candidate_reason_1": parsed.materials_candidate_reason_1,
                    "llm_attempted": llm_attempted,
                    "llm_applied": llm_applied,
                    "llm_error": llm_error,
                },
            )
        except Exception:
            stats.failed += 1
            LOGGER.exception("Failed to parse detail page announcement_id=%s url=%s", announcement_id, post_url)
            write_m4_diagnostic(
                diagnostics_path,
                {
                    "announcement_id": announcement_id,
                    "post_url": post_url,
                    "title": title,
                    "region": region,
                    "customer": customer,
                    "materials_discovery_status": "exception",
                },
            )
        finally:
            if cfg.http.page_sleep_sec > 0:
                time.sleep(cfg.http.page_sleep_sec)

    conn.commit()
    return stats


def build_session(cfg: AppConfig) -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=cfg.http.max_retries,
        read=cfg.http.max_retries,
        connect=cfg.http.max_retries,
        backoff_factor=cfg.http.backoff_sec,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET"]),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    session.headers.update({"User-Agent": cfg.http.user_agent})
    return session


def select_detail_rows(conn: sqlite3.Connection, cfg: AppConfig) -> list[sqlite3.Row]:
    fixed_file = (cfg.schedule.detail_fixed_batch_file or "").strip()
    if fixed_file:
        fixed_path = Path(fixed_file)
        if not fixed_path.is_absolute():
            fixed_path = Path.cwd() / fixed_path
        if fixed_path.exists():
            fixed_ids = load_fixed_batch_ids(fixed_path)
            if fixed_ids:
                LOGGER.info("M4 using fixed batch file: %s ids=%s", fixed_path, len(fixed_ids))
                return fetch_announcements_by_ids(conn, fixed_ids)
        rows = fetch_dynamic_detail_rows(conn, cfg)
        export_fixed_batch_file(fixed_path, rows)
        LOGGER.info("M4 fixed batch captured: %s ids=%s", fixed_path, len(rows))
        return rows
    return fetch_dynamic_detail_rows(conn, cfg)


def fetch_dynamic_detail_rows(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    *,
    now: datetime | None = None,
) -> list[sqlite3.Row]:
    latest_crawl_started_at = get_latest_crawl_started_at(conn) or ""
    rows = conn.execute(
        """
        SELECT
            a.id,
            a.post_url,
            a.title,
            a.region,
            a.customer,
            a.published_at,
            a.first_seen_at,
            a.last_changed_at,
            a.last_seen_at,
            IFNULL(a.needs_refresh, 0) AS needs_refresh,
            a.refresh_reason,
            d.announcement_id AS detail_announcement_id,
            d.materials_url AS detail_materials_url,
            d.parsed_at AS detail_parsed_at
        FROM announcements a
        LEFT JOIN monitoring_details d ON d.announcement_id = a.id
        WHERE a.include_flag = 1
        ORDER BY
            CASE
                WHEN ? <> '' AND COALESCE(a.last_changed_at, '') >= ? THEN 0
                ELSE 1
            END,
            CASE
                WHEN IFNULL(a.needs_refresh, 0) = 1 AND COALESCE(a.refresh_reason, '') = ? THEN 0
                WHEN IFNULL(a.needs_refresh, 0) = 1 THEN 1
                WHEN d.announcement_id IS NULL THEN 2
                ELSE 3
            END,
            COALESCE(a.last_changed_at, '') DESC,
            COALESCE(a.last_seen_at, '') DESC,
            a.id DESC
        """,
        (latest_crawl_started_at, latest_crawl_started_at, DOWNLOAD_PENDING_REFRESH_REASON),
    ).fetchall()
    selected: list[sqlite3.Row] = []
    effective_now = now or datetime.now(UTC)
    for row in rows:
        if should_process_detail_row(row, cfg, now=effective_now):
            selected.append(row)
        if len(selected) >= cfg.schedule.detail_batch_size:
            break
    return selected


def should_process_detail_row(
    row: sqlite3.Row,
    cfg: AppConfig,
    *,
    now: datetime | None = None,
) -> bool:
    detail_announcement_id = row["detail_announcement_id"] if "detail_announcement_id" in row.keys() else None
    existing_materials_url = ""
    if "detail_materials_url" in row.keys():
        existing_materials_url = (row["detail_materials_url"] or "").strip()
    refresh_reason = ""
    if "refresh_reason" in row.keys():
        refresh_reason = (row["refresh_reason"] or "").strip()
    if detail_announcement_id is None:
        return True
    if int(row["needs_refresh"] or 0):
        if refresh_reason == DOWNLOAD_PENDING_REFRESH_REASON and existing_materials_url:
            return False
        return True
    if existing_materials_url:
        return False
    recent_days = int(getattr(cfg.schedule, "detail_recheck_recent_days", 0) or 0)
    if recent_days <= 0:
        return False
    published_at = (row["published_at"] or "").strip() if "published_at" in row.keys() else ""
    first_seen_at = (row["first_seen_at"] or "").strip() if "first_seen_at" in row.keys() else ""
    last_seen_at = (row["last_seen_at"] or "").strip() if "last_seen_at" in row.keys() else ""
    freshness_reference = first_non_empty(published_at, first_seen_at, last_seen_at) or ""
    if not freshness_reference or not is_within_recent_days(freshness_reference, recent_days):
        return False
    detail_parsed_at = (row["detail_parsed_at"] or "").strip() if "detail_parsed_at" in row.keys() else ""
    return is_detail_recheck_due(
        detail_parsed_at,
        getattr(cfg.schedule, "detail_recheck_interval_hours", 0),
        now=now,
    )


def is_detail_recheck_due(parsed_at: str | None, interval_hours: int, *, now: datetime | None = None) -> bool:
    if not parsed_at:
        return True
    parsed_dt = parse_iso_datetime_value(parsed_at)
    if parsed_dt is None:
        return True
    if int(interval_hours or 0) <= 0:
        return True
    effective_now = now or datetime.now(UTC)
    return effective_now >= parsed_dt + timedelta(hours=int(interval_hours))


def sync_detail_refresh_state(
    conn: sqlite3.Connection,
    *,
    announcement_id: int,
    materials_url: str | None,
) -> None:
    if (materials_url or "").strip():
        conn.execute(
            """
            UPDATE announcements
            SET needs_refresh = 1,
                refresh_reason = ?
            WHERE id = ?
            """,
            (DOWNLOAD_PENDING_REFRESH_REASON, announcement_id),
        )
        return
    conn.execute(
        """
        UPDATE announcements
        SET needs_refresh = 0,
            refresh_reason = NULL
        WHERE id = ?
        """,
        (announcement_id,),
    )


def parse_iso_datetime_value(value: str | None) -> datetime | None:
    if not value:
        return None
    candidate = value.strip()
    if not candidate:
        return None
    if candidate.endswith("Z"):
        candidate = f"{candidate[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def fetch_announcements_by_ids(conn: sqlite3.Connection, announcement_ids: list[int]) -> list[sqlite3.Row]:
    if not announcement_ids:
        return []
    placeholders = ", ".join("?" for _ in announcement_ids)
    rows = conn.execute(
        f"""
        SELECT a.id, a.post_url, a.title, a.region, a.customer, a.published_at, a.last_seen_at, a.needs_refresh
        FROM announcements a
        WHERE a.include_flag = 1
          AND a.id IN ({placeholders})
        """,
        tuple(announcement_ids),
    ).fetchall()
    by_id = {int(row["id"]): row for row in rows}
    return [by_id[announcement_id] for announcement_id in announcement_ids if announcement_id in by_id]


def load_fixed_batch_ids(path: Path) -> list[int]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    ids = payload.get("announcement_ids") or []
    return [int(item) for item in ids if str(item).strip().isdigit()]


def export_fixed_batch_file(path: Path, rows: list[sqlite3.Row]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "captured_at": datetime.now(UTC).isoformat(),
        "announcement_ids": [int(row["id"]) for row in rows],
        "records": [
            {
                "announcement_id": int(row["id"]),
                "post_url": row["post_url"],
                "title": row["title"],
                "region": row["region"],
                "customer": row["customer"],
                "published_at": row["published_at"],
                "last_changed_at": row["last_changed_at"] if "last_changed_at" in row.keys() else None,
                "last_seen_at": row["last_seen_at"],
            }
            for row in rows
        ],
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def export_m4_selected_batch(rows: list[sqlite3.Row], cfg: AppConfig, run_token: str) -> None:
    logs_dir = Path(cfg.paths.logs_dir)
    logs_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "captured_at": datetime.now(UTC).isoformat(),
        "announcement_ids": [int(row["id"]) for row in rows],
        "records": [
            {
                "announcement_id": int(row["id"]),
                "post_url": row["post_url"],
                "title": row["title"],
                "region": row["region"],
                "customer": row["customer"],
                "published_at": row["published_at"],
                "last_seen_at": row["last_seen_at"],
            }
            for row in rows
        ],
    }
    (logs_dir / f"m4_selected_batch_{run_token}.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    (logs_dir / "m4_selected_batch_latest.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def prepare_m4_diagnostics_path(cfg: AppConfig, run_token: str) -> Path:
    logs_dir = Path(cfg.paths.logs_dir)
    logs_dir.mkdir(parents=True, exist_ok=True)
    return logs_dir / f"m4_diagnostics_{run_token}.jsonl"


def write_m4_diagnostic(path: Path, payload: dict[str, object]) -> None:
    with path.open("a", encoding="utf-8") as output:
        output.write(json.dumps(payload, ensure_ascii=False) + "\n")


def fetch_page(session: requests.Session, url: str, timeout_sec: int) -> str:
    response = session.get(url, timeout=timeout_sec)
    response.raise_for_status()
    return response.text


@dataclass
class ParsedDetails:
    source_url: str | None = None
    customer_details: str | None = None
    customer_details_candidate: str | None = None
    customer_email: str | None = None
    customer_domain: str | None = None
    executor_name: str | None = None
    executor_email: str | None = None
    executor_domain: str | None = None
    activity_name: str | None = None
    activity_name_candidate: str | None = None
    activity_goal: str | None = None
    activity_goal_candidate: str | None = None
    access_open_date: str | None = None
    access_deadline: str | None = None
    materials_url: str | None = None
    materials_url_candidate_1: str | None = None
    materials_url_candidate_2: str | None = None
    materials_url_candidate_3: str | None = None
    materials_candidate_confidence_1: float | None = None
    materials_candidate_confidence_2: float | None = None
    materials_candidate_confidence_3: float | None = None
    materials_candidate_source_1: str | None = None
    materials_candidate_source_2: str | None = None
    materials_candidate_source_3: str | None = None
    materials_candidate_reason_1: str | None = None
    materials_candidate_reason_2: str | None = None
    materials_candidate_reason_3: str | None = None
    materials_discovery_status: str | None = None
    materials_discovery_domains_scanned: int | None = None
    materials_discovery_links_found: int | None = None
    materials_discovery_candidates_kept: int | None = None
    materials_published_at: str | None = None
    materials_deadline: str | None = None

    def non_empty_fields_count(self) -> int:
        return sum(
            1
            for value in [
                self.source_url,
                self.customer_details,
                self.activity_name,
                self.activity_goal,
                self.access_open_date,
                self.access_deadline,
                self.materials_url,
                self.materials_published_at,
                self.materials_deadline,
            ]
            if value
        )


def parse_detail_page(html: str, page_url: str) -> ParsedDetails:
    soup = BeautifulSoup(html, "html.parser")
    kv = extract_key_value_map(soup)
    page_text = clean_text(soup.get_text("\n", strip=True))

    parsed = ParsedDetails()
    parsed.source_url = normalize_candidate_url(
        first_non_empty(
            extract_first_url(value_from_map(kv, "source_url")),
            find_url_by_anchor_text(soup, ("источник", "анонс", "размещен"), page_url),
        ),
        page_url=page_url,
    )
    parsed.customer_details = normalize_customer_name(value_from_map(kv, "customer_details"))
    parsed.customer_details_candidate = normalize_customer_name(extract_customer_from_section(page_text))
    parsed.customer_email = extract_email_near_marker(
        page_text, markers=("заказчик", "сведения о заказчике", "данные заказчика")
    )
    parsed.customer_domain = email_to_domain(parsed.customer_email)
    parsed.executor_name = normalize_customer_name(extract_executor_name_from_section(page_text))
    parsed.executor_email = extract_email_near_marker(
        page_text,
        markers=("исполнитель", "исполнитель работ", "сведения об исполнителе"),
    )
    parsed.executor_domain = email_to_domain(parsed.executor_email)
    parsed.activity_name = normalize_text_field(value_from_map(kv, "activity_name"))
    parsed.activity_name_candidate = normalize_text_field(extract_activity_name_from_section(page_text))
    parsed.activity_goal = normalize_text_field(value_from_map(kv, "activity_goal"))
    parsed.activity_goal_candidate = normalize_text_field(extract_activity_goal_from_section(page_text))
    parsed.access_open_date = normalize_date(value_from_map(kv, "access_open_date"))
    parsed.access_deadline = normalize_date(value_from_map(kv, "access_deadline"))
    if not parsed.access_open_date or not parsed.access_deadline:
        range_open, range_deadline = extract_access_date_range(page_text)
        if not parsed.access_open_date and range_open:
            parsed.access_open_date = range_open
        if not parsed.access_deadline and range_deadline:
            parsed.access_deadline = range_deadline
    materials_candidate = first_non_empty(
        extract_first_url(value_from_map(kv, "materials_url")),
        extract_materials_url_from_text(page_text),
        find_materials_url_fallback(soup, page_url),
    )
    parsed.materials_url = normalize_candidate_url(materials_candidate, page_url=page_url)
    parsed.materials_discovery_status = "confirmed" if parsed.materials_url else "none"
    parsed.materials_published_at = normalize_date(value_from_map(kv, "materials_published_at"))
    parsed.materials_deadline = normalize_date(value_from_map(kv, "materials_deadline"))

    # Unify date fields for downstream stages:
    # prefer materials dates; if absent, fallback to access dates.
    if not parsed.materials_published_at:
        parsed.materials_published_at = parsed.access_open_date
    if not parsed.materials_deadline:
        parsed.materials_deadline = parsed.access_deadline or parsed.access_open_date

    return parsed


def extract_activity_name_from_section(page_text: str) -> str | None:
    if not page_text:
        return None

    compact = clean_text(page_text)
    # Fallback for pages where activity block uses generic "Наименование:"
    # inside section "Данные планируемой ... деятельности".
    section_pattern = re.compile(
        (
            r"\u0414\u0430\u043d\u043d\u044b\u0435\s+"
            r"\u043f\u043b\u0430\u043d\u0438\u0440\u0443\u0435\u043c\u043e\u0439"
            r"(?:\s*\([^)]+\))?\s+"
            r"\u0445\u043e\u0437\u044f\u0439\u0441\u0442\u0432\u0435\u043d\u043d\u043e\u0439(?:\s+\u0438\s+\u0438\u043d\u043e\u0439)?\s+"
            r"\u0434\u0435\u044f\u0442\u0435\u043b\u044c\u043d\u043e\u0441\u0442\u0438"
            r".{0,800}?"
            r"\u041d\u0430\u0438\u043c\u0435\u043d\u043e\u0432\u0430\u043d\u0438\u0435\s*:\s*"
            r"(.{5,1200}?)"
            r"(?=\s+"
            r"(?:"
            r"\u041c\u0435\u0441\u0442\u043e\s+\u0440\u0435\u0430\u043b\u0438\u0437\u0430\u0446\u0438\u0438|"
            r"\u0426\u0435\u043b\u044c\s+\u043e\u0441\u0443\u0449\u0435\u0441\u0442\u0432\u043b\u0435\u043d\u0438\u044f|"
            r"\u0421\u0440\u043e\u043a\u0438\s+\u043f\u0440\u043e\u0432\u0435\u0434\u0435\u043d\u0438\u044f|"
            r"\u0414\u0430\u043d\u043d\u044b\u0435\s+\u0443\u043f\u043e\u043b\u043d\u043e\u043c\u043e\u0447\u0435\u043d\u043d\u043e\u0433\u043e|"
            r"\u0418\u043d\u0444\u043e\u0440\u043c\u0430\u0446\u0438\u044f\s+\u043e\s+\u043c\u0435\u0441\u0442\u0435"
            r")"
            r"|$)"
        ),
        flags=re.IGNORECASE | re.DOTALL,
    )
    match = section_pattern.search(compact)
    if not match:
        return None
    return clean_text(match.group(1))


def extract_customer_from_section(page_text: str) -> str | None:
    if not page_text:
        return None

    compact = clean_text(page_text)
    # Fallback for pages where customer appears in plain text blocks.
    patterns = [
        re.compile(
            (
                r"(?:\u0421\u0432\u0435\u0434\u0435\u043d\u0438\u044f|"
                r"\u0414\u0430\u043d\u043d\u044b\u0435|"
                r"\u0418\u043d\u0444\u043e\u0440\u043c\u0430\u0446\u0438\u044f)"
                r"\s+\u043e\s+\u0437\u0430\u043a\u0430\u0437\u0447\u0438\u043a\u0435"
                r".{0,600}?"
                r"(?:\u041f\u043e\u043b\u043d\u043e\u0435\s+\u043d\u0430\u0438\u043c\u0435\u043d\u043e\u0432\u0430\u043d\u0438\u0435|"
                r"\u041d\u0430\u0438\u043c\u0435\u043d\u043e\u0432\u0430\u043d\u0438\u0435)\s*:\s*"
                r"(.{3,500}?)"
                r"(?=\s+(?:\u041a\u0440\u0430\u0442\u043a\u043e\u0435|"
                r"\u0418\u041d\u041d|"
                r"\u041e\u0413\u0420\u041d|"
                r"\u0413\u043e\u0440\u043e\u0434|"
                r"\u0418\u043d\u0434\u0435\u043a\u0441|"
                r"\u0422\u0435\u043b\u0435\u0444\u043e\u043d|"
                r"\u0410\u0434\u0440\u0435\u0441|"
                r"\u0414\u0430\u043d\u043d\u044b\u0435\s+\u043f\u043b\u0430\u043d\u0438\u0440\u0443\u0435\u043c\u043e\u0439))"
            ),
            flags=re.IGNORECASE | re.DOTALL,
        ),
        re.compile(
            (
                r"(?:\u0417\u0430\u043a\u0430\u0437\u0447\u0438\u043a|"
                r"\u0417\u0430\u043a\u0430\u0437\u0447\u0438\u043a\s+\u0440\u0430\u0431\u043e\u0442)"
                r"\s*:\s*(.{3,500}?)"
                r"(?=\s+(?:\u0418\u041d\u041d|"
                r"\u041e\u0413\u0420\u041d|"
                r"\u041a\u041f\u041f|"
                r"\u042e\u0440\u0438\u0434\u0438\u0447\u0435\u0441\u043a\u0438\u0439\s+\u0430\u0434\u0440\u0435\u0441|"
                r"\u0422\u0435\u043b\u0435\u0444\u043e\u043d|"
                r"\u0415-?mail|$))"
            ),
            flags=re.IGNORECASE | re.DOTALL,
        ),
    ]

    for pattern in patterns:
        match = pattern.search(compact)
        if match:
            return clean_text(match.group(1))
    return None


def extract_activity_goal_from_section(page_text: str) -> str | None:
    if not page_text:
        return None

    compact = clean_text(page_text)
    patterns = [
        re.compile(
            (
                r"(?:\u0426\u0435\u043b\u044c\s+\u043e\u0441\u0443\u0449\u0435\u0441\u0442\u0432\u043b\u0435\u043d\u0438\u044f|"
                r"\u0426\u0435\u043b\u044c\s+\u043f\u043b\u0430\u043d\u0438\u0440\u0443\u0435\u043c\u043e\u0439(?:\s*\([^)]+\))?\s+"
                r"\u0445\u043e\u0437\u044f\u0439\u0441\u0442\u0432\u0435\u043d\u043d\u043e\u0439(?:\s+\u0438\s+\u0438\u043d\u043e\u0439)?\s+"
                r"\u0434\u0435\u044f\u0442\u0435\u043b\u044c\u043d\u043e\u0441\u0442\u0438|"
                r"\u0426\u0435\u043b\u044c)\s*:\s*"
                r"(.{5,1200}?)"
                r"(?=\s+(?:\u0421\u0440\u043e\u043a\u0438\s+\u043f\u0440\u043e\u0432\u0435\u0434\u0435\u043d\u0438\u044f|"
                r"\u0418\u043d\u0444\u043e\u0440\u043c\u0430\u0446\u0438\u044f\s+\u043e\s+\u043c\u0435\u0441\u0442\u0435|"
                r"\u0414\u0430\u043d\u043d\u044b\u0435\s+\u0443\u043f\u043e\u043b\u043d\u043e\u043c\u043e\u0447\u0435\u043d\u043d\u043e\u0433\u043e|$))"
            ),
            flags=re.IGNORECASE | re.DOTALL,
        )
    ]

    for pattern in patterns:
        match = pattern.search(compact)
        if match:
            return clean_text(match.group(1))
    return None


def extract_executor_name_from_section(page_text: str) -> str | None:
    if not page_text:
        return None
    compact = clean_text(page_text)
    patterns = [
        re.compile(
            (
                r"(?:\u0421\u0432\u0435\u0434\u0435\u043d\u0438\u044f\s+\u043e\u0431?\s+\u0438\u0441\u043f\u043e\u043b\u043d\u0438\u0442\u0435\u043b\u0435|"
                r"\u0418\u0441\u043f\u043e\u043b\u043d\u0438\u0442\u0435\u043b\u044c(?:\s+\u0440\u0430\u0431\u043e\u0442)?(?:\s+\u043f\u043e)?\s+\u043e\u0446\u0435\u043d\u043a\u0435)"
                r".{0,500}?"
                r"(?:\u041f\u043e\u043b\u043d\u043e\u0435\s+\u043d\u0430\u0438\u043c\u0435\u043d\u043e\u0432\u0430\u043d\u0438\u0435|"
                r"\u041d\u0430\u0438\u043c\u0435\u043d\u043e\u0432\u0430\u043d\u0438\u0435|"
                r"\u0418\u0441\u043f\u043e\u043b\u043d\u0438\u0442\u0435\u043b\u044c)\s*[:\-]\s*"
                r"(.{3,500}?)"
                r"(?=\s+(?:\u0418\u041d\u041d|\u041e\u0413\u0420\u041d|\u041a\u041f\u041f|\u0422\u0435\u043b\u0435\u0444\u043e\u043d|\u0410\u0434\u0440\u0435\u0441|\u0415-?mail|$))"
            ),
            flags=re.IGNORECASE | re.DOTALL,
        ),
    ]
    for pattern in patterns:
        match = pattern.search(compact)
        if match:
            candidate = clean_text(match.group(1))
            if "заказчик" in candidate.lower():
                continue
            return candidate
    return None


def extract_email_near_marker(page_text: str, markers: tuple[str, ...]) -> str | None:
    if not page_text:
        return None
    compact = clean_text(page_text)
    email_pattern = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}", flags=re.IGNORECASE)
    for marker in markers:
        marker_pos = compact.lower().find(marker.lower())
        if marker_pos < 0:
            continue
        window = compact[marker_pos : marker_pos + 1200]
        match = email_pattern.search(window)
        if match:
            email = match.group(0).lower()
            if is_public_email_domain(email_to_domain(email)):
                return None
            return email
    first = email_pattern.search(compact)
    if not first:
        return None
    email = first.group(0).lower()
    return None if is_public_email_domain(email_to_domain(email)) else email


def email_to_domain(email: str | None) -> str | None:
    if not email or "@" not in email:
        return None
    domain = email.split("@", 1)[1].strip().lower()
    if domain.startswith("www."):
        domain = domain[4:]
    return domain or None


def is_public_email_domain(domain: str | None) -> bool:
    if not domain:
        return False
    public = {
        "mail.ru",
        "bk.ru",
        "list.ru",
        "inbox.ru",
        "yandex.ru",
        "yandex.com",
        "gmail.com",
        "outlook.com",
        "hotmail.com",
        "icloud.com",
        "rambler.ru",
    }
    return domain.lower() in public


def discover_materials_candidates(
    session: requests.Session,
    cfg: AppConfig,
    html: str,
    page_url: str,
    title: str,
    region: str,
    customer: str,
    executor_name: str | None,
    executor_domain: str | None,
    customer_domain: str | None,
) -> tuple[list[MaterialsCandidate], int, int]:
    soup = BeautifulSoup(html, "html.parser")
    page_text = clean_text(soup.get_text("\n", strip=True))
    candidates: list[MaterialsCandidate] = []
    scan_domains: list[str] = []
    links_found = 0

    if cfg.fallback.enable_admin_search:
        admin_domains = get_admin_domains_for_region(cfg, region=region)
        scan_domains.extend(admin_domains)
        for domain in admin_domains:
            domain_candidates, found_links = find_candidates_on_domain(
                    session=session,
                    cfg=cfg,
                    domain=domain,
                    source="admin",
                    query_title=title,
                    page_text=page_text,
            )
            links_found += found_links
            candidates.extend(domain_candidates)

    if cfg.fallback.enable_executor_search and executor_domain:
        scan_domains.append(executor_domain)
        domain_candidates, found_links = find_candidates_on_domain(
                session=session,
                cfg=cfg,
                domain=executor_domain,
                source="executor",
                query_title=title,
                page_text=page_text,
        )
        links_found += found_links
        candidates.extend(domain_candidates)

    if cfg.fallback.enable_customer_search and customer_domain:
        scan_domains.append(customer_domain)
        domain_candidates, found_links = find_candidates_on_domain(
                session=session,
                cfg=cfg,
                domain=customer_domain,
                source="customer",
                query_title=title,
                page_text=page_text,
        )
        links_found += found_links
        candidates.extend(domain_candidates)

    # Optional weak fallback: try by customer name as domain hint.
    if cfg.fallback.enable_customer_search and not customer_domain and customer:
        hinted_domains = derive_domain_hints_from_name(customer)
        for domain in hinted_domains:
            scan_domains.append(domain)
            domain_candidates, found_links = find_candidates_on_domain(
                    session=session,
                    cfg=cfg,
                    domain=domain,
                    source="customer",
                    query_title=title,
                    page_text=page_text,
            )
            links_found += found_links
            candidates.extend(domain_candidates)

    if cfg.fallback.enable_executor_search and not executor_domain and executor_name:
        hinted_domains = derive_domain_hints_from_name(executor_name)
        for domain in hinted_domains:
            scan_domains.append(domain)
            domain_candidates, found_links = find_candidates_on_domain(
                    session=session,
                    cfg=cfg,
                    domain=domain,
                    source="executor",
                    query_title=title,
                    page_text=page_text,
            )
            links_found += found_links
            candidates.extend(domain_candidates)

    unique: dict[str, MaterialsCandidate] = {}
    for cand in candidates:
        key = cand.url.rstrip("/").lower()
        prev = unique.get(key)
        if not prev or cand.confidence > prev.confidence:
            unique[key] = cand

    ordered = sorted(unique.values(), key=lambda x: x.confidence, reverse=True)
    LOGGER.info(
        "Discovery: scanned_domains=%s candidates=%s",
        len({d for d in scan_domains if d}),
        len(ordered),
    )
    return ordered[: max(1, cfg.fallback.max_candidates)], len({d for d in scan_domains if d}), links_found


def get_admin_domains_for_region(cfg: AppConfig, region: str) -> list[str]:
    if not region:
        return []
    norm_region = normalize_region_for_lookup(region)
    alias = cfg.fallback.region_aliases.get(norm_region)
    lookup = alias or norm_region
    return cfg.fallback.admin_sites_by_region.get(lookup, [])


def normalize_region_for_lookup(value: str) -> str:
    return " ".join(value.strip().lower().split())


def derive_domain_hints_from_name(name: str) -> list[str]:
    if not name:
        return []
    cleaned = re.sub(r"[^A-Za-z0-9А-Яа-я\s-]", " ", name)
    tokens = [t.lower() for t in cleaned.split() if len(t) >= 4]
    if not tokens:
        return []
    slug = "-".join(tokens[:2])
    return [f"{slug}.ru"]


def find_candidates_on_domain(
    session: requests.Session,
    cfg: AppConfig,
    domain: str,
    source: str,
    query_title: str,
    page_text: str,
) -> tuple[list[MaterialsCandidate], int]:
    domain = domain.strip().lower()
    if not domain:
        return [], 0
    domain = normalize_idn_domain(domain)
    if not domain.startswith("http://") and not domain.startswith("https://"):
        base_url = f"https://{domain}"
    else:
        base_url = domain

    probe_paths = [
        "",
        "/ovos",
        "/eco",
        "/ecology",
        "/news",
        "/documents",
        "/public-discussions",
        "/obshchestvennye-obsuzhdeniya",
    ][: max(1, cfg.fallback.max_pages_per_domain)]

    candidates: list[MaterialsCandidate] = []
    links_found = 0
    for path in probe_paths:
        page_url = base_url.rstrip("/") + path
        try:
            response = fetch_discovery_page(session=session, cfg=cfg, page_url=page_url)
            if response.status_code >= 400:
                continue
            html = response.text
        except Exception:
            continue

        soup = BeautifulSoup(html, "html.parser")
        all_links = [normalize_candidate_url(link.get("href"), page_url=page_url) for link in soup.find_all("a")]
        all_links = [url for url in all_links if url]
        links_found += len(all_links)
        for url in all_links:
            score = score_candidate_url(url=url, query_title=query_title, page_text=page_text)
            if score <= cfg.fallback.score_threshold:
                continue
            reason = build_candidate_reason(url=url, query_title=query_title)
            candidates.append(MaterialsCandidate(url=url, confidence=score, source=source, reason=reason))
    return candidates, links_found


def find_candidates_via_weak_entrypoint_site_search(
    session: requests.Session,
    cfg: AppConfig,
    project_page_url: str | None,
    query_title: str,
    customer: str,
    page_text: str,
) -> tuple[list[MaterialsCandidate], int, str | None]:
    parsed = urlparse((project_page_url or "").strip())
    if not parsed.scheme or not parsed.netloc:
        return [], 0, None

    base_url = f"{parsed.scheme}://{parsed.netloc}"
    queries = build_weak_entrypoint_search_queries(query_title=query_title, customer=customer)
    if not queries:
        return [], 0, parsed.netloc.lower()

    candidates: list[MaterialsCandidate] = []
    links_found = 0
    seen_pages: set[str] = set()
    seen_links: set[str] = set()
    search_urls = build_site_search_urls(base_url)[:WEAK_ENTRYPOINT_MAX_SEARCH_URLS]
    queries = queries[:WEAK_ENTRYPOINT_MAX_QUERIES]
    for search_url in search_urls:
        for query in queries:
            for result_page_url, soup in iter_site_search_pages(
                session,
                cfg,
                search_url,
                query,
                max_request_urls=WEAK_ENTRYPOINT_MAX_REQUEST_URLS,
                max_result_pages=WEAK_ENTRYPOINT_MAX_RESULT_PAGES,
            ):
                page_key = result_page_url.rstrip("/").lower()
                if page_key in seen_pages:
                    continue
                seen_pages.add(page_key)
                for link in soup.find_all("a"):
                    normalized = normalize_candidate_url(link.get("href"), page_url=result_page_url)
                    if not normalized:
                        continue
                    candidate_key = normalized.rstrip("/").lower()
                    if candidate_key in seen_links:
                        continue
                    seen_links.add(candidate_key)
                    links_found += 1
                    score = score_candidate_url(
                        url=normalized,
                        query_title=query_title,
                        page_text=page_text,
                    )
                    if score <= cfg.fallback.score_threshold:
                        continue
                    candidates.append(
                        MaterialsCandidate(
                            url=normalized,
                            confidence=score,
                            source="weak_entrypoint_search",
                            reason=f"weak_entrypoint_site_search; query={query[:80]}",
                        )
                    )

    follow_up_candidates, follow_up_links = expand_material_candidates_from_pages(
        session=session,
        cfg=cfg,
        candidates=candidates,
        query_title=query_title,
        page_text=page_text,
        base_netloc=parsed.netloc.lower(),
    )
    links_found += follow_up_links
    candidates.extend(follow_up_candidates)

    unique: dict[str, MaterialsCandidate] = {}
    for candidate in candidates:
        key = candidate.url.rstrip("/").lower()
        previous = unique.get(key)
        if previous is None or candidate.confidence > previous.confidence:
            unique[key] = candidate
    ordered = sorted(unique.values(), key=lambda item: item.confidence, reverse=True)
    return ordered[: max(1, cfg.fallback.max_candidates)], links_found, parsed.netloc.lower()


def get_site_search_seed_url(entrypoint_result, materials_result) -> str | None:
    if entrypoint_result and is_weak_entrypoint_project_page_result(entrypoint_result):
        return (getattr(entrypoint_result, "project_page_url", None) or "").strip() or None

    if not materials_result:
        return None

    result_status = getattr(materials_result, "status", None)
    if result_status == "project_page":
        project_page_url = (getattr(materials_result, "project_page_url", None) or "").strip()
        if not project_page_url:
            return None
        parsed = urlparse(project_page_url)
        path = (parsed.path or "").strip("/").lower()
        if not path or is_generic_llm_target(project_page_url, project_page_url):
            return project_page_url
        return None

    if result_status == "notice_file":
        return (
            (getattr(materials_result, "source_url", None) or "").strip()
            or (getattr(materials_result, "notice_file_url", None) or "").strip()
            or None
        )

    return None


def build_weak_entrypoint_search_queries(query_title: str, customer: str) -> list[str]:
    ordered: list[str] = []
    title = clean_text(query_title or "")
    customer_name = clean_text(customer or "")
    if title:
        ordered.append(title[:180])

    title_tokens = [token for token in tokenize_for_match(title) if len(token) >= 5]
    customer_tokens = [token for token in tokenize_for_match(customer_name) if len(token) >= 5]
    if len(title_tokens) >= 3:
        ordered.append(" ".join(title_tokens[:3]))
    if len(title_tokens) >= 2 and customer_tokens:
        ordered.append(" ".join(title_tokens[:2] + customer_tokens[:1]))
    if customer_tokens:
        ordered.append(" ".join(customer_tokens[:2]))
    ordered.extend(title_tokens[:4])

    queries: list[str] = []
    seen: set[str] = set()
    for query in ordered:
        normalized = " ".join((query or "").split()).strip().lower()
        if not normalized or normalized in seen:
            continue
        seen.add(normalized)
        queries.append(query.strip())
    return queries[:WEAK_ENTRYPOINT_MAX_QUERIES]


def expand_material_candidates_from_pages(
    session: requests.Session,
    cfg: AppConfig,
    candidates: list[MaterialsCandidate],
    query_title: str,
    page_text: str,
    base_netloc: str,
) -> tuple[list[MaterialsCandidate], int]:
    expanded: list[MaterialsCandidate] = []
    links_found = 0
    visited_pages: set[str] = set()
    seen_urls: set[str] = set()
    page_candidates = [candidate for candidate in candidates if not looks_like_strong_material_candidate(candidate.url)]
    for candidate in page_candidates[:WEAK_ENTRYPOINT_MAX_FOLLOWUP_PAGES]:
        page_url = candidate.url
        page_key = page_url.rstrip("/").lower()
        if page_key in visited_pages:
            continue
        visited_pages.add(page_key)
        try:
            response = fetch_discovery_page(session=session, cfg=cfg, page_url=page_url)
            if response.status_code >= 400:
                continue
        except Exception:
            continue

        soup = BeautifulSoup(response.text, "html.parser")
        for link in soup.find_all("a"):
            normalized = normalize_candidate_url(link.get("href"), page_url=response.url)
            if not normalized:
                continue
            if looks_like_irrelevant_document_url(normalized):
                continue
            normalized_parsed = urlparse(normalized)
            if (normalized_parsed.netloc or "").lower() != base_netloc and not looks_like_strong_material_candidate(normalized):
                continue
            link_text = clean_text(link.get_text(" ", strip=True) or "")
            if (
                looks_like_strong_material_candidate(normalized)
                and not looks_like_trusted_share_url(normalized)
                and not has_query_overlap_hint(query_title, normalized, link_text)
            ):
                continue
            if (
                (normalized_parsed.netloc or "").lower() != base_netloc
                and not looks_like_trusted_share_url(normalized)
                and not has_query_overlap_hint(query_title, normalized, link_text)
            ):
                continue
            candidate_key = normalized.rstrip("/").lower()
            if candidate_key in seen_urls:
                continue
            seen_urls.add(candidate_key)
            links_found += 1
            score = score_candidate_url(
                    url=normalized,
                    query_title=query_title,
                    page_text=f"{page_text} {link_text}".strip(),
                )
            if looks_like_strong_material_candidate(normalized):
                score += 0.2
            if score <= cfg.fallback.score_threshold:
                continue
            expanded.append(
                MaterialsCandidate(
                    url=normalized,
                    confidence=min(1.0, score),
                    source="weak_entrypoint_page_followup",
                    reason=f"weak_entrypoint_page_followup; from={page_url[:120]}",
                )
            )
    return expanded, links_found


def fetch_discovery_page(session: requests.Session, cfg: AppConfig, page_url: str) -> requests.Response:
    if cfg.fallback.disable_retries_for_discovery:
        # Test mode: no retries for discovery pages to keep M4 fast.
        return requests.get(
            page_url,
            timeout=cfg.fallback.timeout_sec,
            allow_redirects=True,
            headers={"User-Agent": cfg.http.user_agent},
            verify=cfg.fallback.verify_ssl_for_discovery,
        )
    return session.get(page_url, timeout=cfg.fallback.timeout_sec)


def normalize_idn_domain(domain: str) -> str:
    raw = domain.strip()
    if not raw:
        return raw
    try:
        parsed = urlparse(raw)
        host = parsed.netloc or parsed.path
        if not host:
            return raw
        ascii_host = host.encode("idna").decode("ascii")
        if parsed.scheme:
            return f"{parsed.scheme}://{ascii_host}"
        return ascii_host
    except Exception:
        return raw


def is_within_recent_days(value: str, days: int) -> bool:
    if not value or days <= 0:
        return False
    try:
        cleaned = value.replace("Z", "+00:00")
        dt = datetime.fromisoformat(cleaned)
    except Exception:
        return False
    now = datetime.now(UTC)
    delta = now - dt.astimezone(UTC)
    return delta.days <= days


def score_candidate_url(url: str, query_title: str, page_text: str) -> float:
    url_low = url.lower()
    if looks_like_technical_asset_url(url) or looks_like_irrelevant_document_url(url):
        return 0.0
    score = 0.0
    if any(token in url_low for token in FILE_EXTENSIONS):
        score += 0.5
    if looks_like_trusted_share_url(url):
        score += 0.45
    if any(token in url_low for token in ("ovos", "обсуж", "discussion", "public", "ecolog", "eco")):
        score += 0.3

    title_tokens = tokenize_for_match(query_title)[:6]
    hit_count = sum(1 for token in title_tokens if token and token in url_low)
    if title_tokens:
        score += min(0.4, 0.08 * hit_count)

    page_tokens = ("овос", "обсужд", "материал", "опросный", "эколог")
    if any(token in page_text.lower() for token in page_tokens):
        score += 0.1

    return min(1.0, score)


def tokenize_for_match(text: str) -> list[str]:
    return [t.lower() for t in re.findall(r"[A-Za-zА-Яа-я0-9]{4,}", text or "")]


def has_query_overlap_hint(query_title: str, url: str, context_text: str = "") -> bool:
    query_tokens = tokenize_for_match(query_title)[:8]
    if not query_tokens:
        return False
    haystack = f"{url} {context_text}".lower()
    return any(token and token in haystack for token in query_tokens)


def build_candidate_reason(url: str, query_title: str) -> str:
    file_like = "file_link" if re.search(r"\.(pdf|docx?|zip|rar|7z)(\?|$)", url, flags=re.IGNORECASE) else "page_link"
    return f"{file_like}; matched_by_domain_scan; title_hint={query_title[:80]}"


def looks_like_strong_material_candidate(url: str) -> bool:
    url_low = (url or "").lower()
    if not url_low:
        return False
    if looks_like_technical_asset_url(url) or looks_like_irrelevant_document_url(url):
        return False
    return any(token in url_low for token in FILE_EXTENSIONS) or looks_like_trusted_share_url(url) or looks_like_material_delivery_url(url)


def promote_strong_materials_candidate(parsed: ParsedDetails, candidates: list[MaterialsCandidate]) -> None:
    if parsed.materials_url or not candidates:
        return
    top = candidates[0]
    if top.confidence < 0.72:
        return

    if not looks_like_strong_material_candidate(top.url):
        return
    parsed.materials_url = top.url
    parsed.materials_discovery_status = "confirmed"


def merge_materials_candidates(*candidate_groups: list[MaterialsCandidate]) -> list[MaterialsCandidate]:
    merged: dict[str, MaterialsCandidate] = {}
    for group in candidate_groups:
        for candidate in group:
            key = candidate.url.rstrip("/").lower()
            previous = merged.get(key)
            if previous is None or candidate.confidence > previous.confidence:
                merged[key] = candidate
    return sorted(merged.values(), key=lambda item: item.confidence, reverse=True)


def apply_materials_candidates(parsed: ParsedDetails, candidates: list[MaterialsCandidate], max_candidates: int) -> None:
    slots = candidates[: max(1, max_candidates)]
    parsed.materials_url_candidate_1 = slots[0].url if len(slots) > 0 else None
    parsed.materials_url_candidate_2 = slots[1].url if len(slots) > 1 else None
    parsed.materials_url_candidate_3 = slots[2].url if len(slots) > 2 else None

    parsed.materials_candidate_confidence_1 = slots[0].confidence if len(slots) > 0 else None
    parsed.materials_candidate_confidence_2 = slots[1].confidence if len(slots) > 1 else None
    parsed.materials_candidate_confidence_3 = slots[2].confidence if len(slots) > 2 else None

    parsed.materials_candidate_source_1 = slots[0].source if len(slots) > 0 else None
    parsed.materials_candidate_source_2 = slots[1].source if len(slots) > 1 else None
    parsed.materials_candidate_source_3 = slots[2].source if len(slots) > 2 else None

    parsed.materials_candidate_reason_1 = slots[0].reason if len(slots) > 0 else None
    parsed.materials_candidate_reason_2 = slots[1].reason if len(slots) > 1 else None
    parsed.materials_candidate_reason_3 = slots[2].reason if len(slots) > 2 else None

    if parsed.materials_url:
        parsed.materials_discovery_status = "confirmed"
    elif slots:
        parsed.materials_discovery_status = "found_candidates"
    else:
        parsed.materials_discovery_status = "none"


def apply_llm_materials_suggestion(
    parsed: ParsedDetails,
    suggestion,
    page_url: str,
    *,
    session: requests.Session,
    cfg: AppConfig,
) -> bool:
    normalized_url = normalize_candidate_url(suggestion.best_materials_url, page_url=page_url)
    if not normalized_url:
        return False
    if not is_valid_llm_materials_url(normalized_url, page_url=page_url, session=session, cfg=cfg):
        return False
    parsed.materials_url = normalized_url
    parsed.materials_discovery_status = "llm_confirmed"
    if not parsed.materials_url_candidate_1:
        parsed.materials_url_candidate_1 = normalized_url
        parsed.materials_candidate_confidence_1 = suggestion.confidence
        parsed.materials_candidate_source_1 = "llm_fallback"
        parsed.materials_candidate_reason_1 = suggestion.reason
    return True


def is_valid_llm_materials_url(url: str, *, page_url: str, session: requests.Session, cfg: AppConfig) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    low = url.lower()

    if not host:
        return False
    if looks_like_technical_asset_url(url) or looks_like_irrelevant_document_url(url):
        return False
    looks_like_delivery = low.endswith(FILE_EXTENSIONS) or looks_like_trusted_share_url(url)
    if not looks_like_delivery:
        if is_generic_llm_target(url, page_url):
            return False

    try:
        response = session.get(url, timeout=cfg.http.timeout_sec, allow_redirects=True, stream=True)
        try:
            if response.status_code >= 400:
                return False
        finally:
            response.close()
    except Exception:
        return False

    return True


def reconcile_materials_discovery_status(
    *,
    parsed: ParsedDetails,
    materials_result,
    candidates: list[MaterialsCandidate],
) -> None:
    if parsed.materials_url:
        if parsed.materials_discovery_status not in {"llm_confirmed", "confirmed"}:
            parsed.materials_discovery_status = "confirmed"
        return
    # Prevent stale "confirmed" from leaking into persisted state when only
    # an entrypoint/project page was found but no direct materials URL exists.
    if parsed.materials_discovery_status in {"confirmed", "llm_confirmed"}:
        parsed.materials_discovery_status = None
    if candidates:
        parsed.materials_discovery_status = "found_candidates"
        return
    result_status = getattr(materials_result, "status", None)
    if result_status == "project_page":
        parsed.materials_discovery_status = "project_page_only"
        return
    if result_status == "notice_file":
        parsed.materials_discovery_status = "notice_file_only"
        return
    parsed.materials_discovery_status = "none"


def normalize_customer_name(raw_value: str | None) -> str | None:
    if not raw_value:
        return None

    text = clean_text(raw_value)
    # Drop common service prefixes that should not be part of company name.
    text = re.sub(
        r"^\s*(Сведения о заказчике|Информация о заказчике)\s*:?\s*",
        "",
        text,
        flags=re.IGNORECASE,
    )
    text = re.sub(
        r"^\s*(Полное наименование|Наименование юридического лица|Наименование)\s*:?\s*",
        "",
        text,
        flags=re.IGNORECASE,
    )
    # Common boilerplate template before actual name.
    text = re.sub(
        r"^\s*Полное и сокращенное\s*\(при наличии\)\s*наименования[^:]{0,300}:\s*",
        "",
        text,
        flags=re.IGNORECASE,
    )
    # If a generic preface still remains before colon, keep value part only.
    if ":" in text:
        left, right = text.split(":", 1)
        left_low = left.lower()
        if any(
            token in left_low
            for token in (
                "сведения о заказчике",
                "полное и сокращенное",
                "наименование",
                "фамилия, имя и отчество",
            )
        ):
            text = right.strip()
    # Keep only the first customer block if executor/authority data is appended.
    for split_marker in (
        "Сведения об исполнителе",
        "Уполномоченный орган",
        "Орган, ответственный за организацию общественных обсуждений",
    ):
        if split_marker.lower() in text.lower():
            text = text[: text.lower().find(split_marker.lower())].strip()
            break

    # Prefer short legal form in parentheses, e.g. (ООО «СП Терминал»).
    short_in_brackets = re.search(
        r"\((ООО|АО|ПАО|ЗАО|ОАО|ИП|ФГБУ|ФГУП|ГУП|МУП)\s*[\"«][^\"»]+[\"»]\)",
        text,
        flags=re.IGNORECASE,
    )
    if short_in_brackets:
        return abbreviate_legal_form_text(clean_text(short_in_brackets.group(0).strip("()")))

    # Then try direct short legal form in text.
    short_direct = re.search(
        r"\b(ООО|АО|ПАО|ЗАО|ОАО|ИП|ФГБУ|ФГУП|ГУП|МУП)\s*[\"«][^\"»]+[\"»]",
        text,
        flags=re.IGNORECASE,
    )
    if short_direct:
        return abbreviate_legal_form_text(clean_text(short_direct.group(0)))

    # Fallback to full legal form with quoted name.
    full_form = re.search(
        r"(Общество с ограниченной ответственностью|Акционерное общество|Публичное акционерное общество)\s*[\"«][^\"»]+[\"»]",
        text,
        flags=re.IGNORECASE,
    )
    if full_form:
        return abbreviate_legal_form_text(clean_text(full_form.group(0)))

    # Public institutions often appear in full form.
    institution_form = re.search(
        r"(Государственное бюджетное учреждение|Федеральное государственное бюджетное учреждение|Муниципальное бюджетное учреждение)\s*[\"«][^\"»]+[\"»]",
        text,
        flags=re.IGNORECASE,
    )
    if institution_form:
        return abbreviate_legal_form_text(clean_text(institution_form.group(0)))

    # Last resort: first sentence-like fragment before requisites.
    for marker in ("ОГРН", "ИНН", "КПП", "Юридический адрес", "Телефон", "E-mail", "ФИО руководителя"):
        idx = text.lower().find(marker.lower())
        if idx > 0:
            candidate = text[:idx].strip(" ,;.-")
            return abbreviate_legal_form_text(candidate[:300]) if candidate else None
    return abbreviate_legal_form_text(text[:300]) if text else None


def abbreviate_legal_form_text(text: str) -> str:
    normalized = text
    for pattern, replacement in LEGAL_FORM_REPLACEMENTS:
        normalized = re.sub(rf"\b{pattern}\b", replacement, normalized, flags=re.IGNORECASE)
    return clean_text(normalized)


def is_weak_entrypoint_project_page_result(result) -> bool:
    if getattr(result, "status", None) != "project_page":
        return False
    reason = (getattr(result, "reason", None) or "").strip().lower()
    project_page_url = (getattr(result, "project_page_url", None) or "").strip()
    if reason.endswith("promotion_error"):
        return True
    if not project_page_url:
        return True

    parsed = urlparse(project_page_url)
    path = (parsed.path or "").strip("/").lower()
    if not path:
        return True
    if is_weak_project_page_path(path):
        return True
    return False


def is_strong_entrypoint_result(result) -> bool:
    if not result:
        return False
    if getattr(result, "direct_materials_url", None):
        return True
    if getattr(result, "asset_urls", None):
        return True
    if getattr(result, "status", None) != "project_page":
        return False

    project_page_url = (getattr(result, "project_page_url", None) or "").strip()
    if not project_page_url or is_weak_entrypoint_project_page_result(result):
        return False
    if looks_like_strong_material_candidate(project_page_url):
        return True
    return should_promote_file_like_candidate(project_page_url, result)


def normalize_text_field(raw_value: str | None) -> str | None:
    if not raw_value:
        return None
    text = clean_text(raw_value)
    # Remove accidental spaces before punctuation.
    text = re.sub(r"\s+([,.;:!?])", r"\1", text)
    # Normalize spaces around quotes/brackets.
    text = re.sub(r"[ \t]+([»\"'\)])", r"\1", text)
    text = re.sub(r"([«\"'\(])[ \t]+", r"\1", text)
    return text or None


def extract_access_date_range(text: str) -> tuple[str | None, str | None]:
    if not text:
        return None, None
    compact = clean_text(text)
    dmy = r"\d{1,2}\s*[./]\s*\d{1,2}\s*[./]\s*\d{2,4}\s*г?\.?"
    patterns = [
        rf"({dmy})\D{{1,40}}({dmy})",
        r"(\d{1,2}\s+[А-Яа-яA-Za-z]+\s+\d{4})\D{1,30}(\d{1,2}\s+[А-Яа-яA-Za-z]+\s+\d{4})",
    ]
    for pattern in patterns:
        match = re.search(pattern, compact, flags=re.IGNORECASE)
        if not match:
            continue
        open_date = normalize_date(match.group(1))
        deadline = normalize_date(match.group(2))
        if not open_date and not deadline:
            continue
        if open_date and deadline and deadline < open_date:
            return open_date, None
        return open_date, deadline
    return None, None


def extract_key_value_map(soup: BeautifulSoup) -> dict[str, str]:
    result: dict[str, str] = {}

    for row in soup.select("table tr"):
        cells = row.find_all(["th", "td"])
        if len(cells) >= 2:
            key = clean_text(cells[0].get_text(" ", strip=True))
            value = clean_text(cells[1].get_text(" ", strip=True))
            if key and value:
                result[key.lower()] = value

    known_aliases: list[str] = []
    for aliases in FIELD_SYNONYMS.values():
        known_aliases.extend([clean_text(a).lower() for a in aliases if a])

    for node in soup.find_all(["p", "li", "div"]):
        text = clean_text(node.get_text(" ", strip=True))
        if ":" not in text:
            dot_key = text.rstrip(".").strip().lower()
            if dot_key and dot_key != text.lower() and len(dot_key) < 120:
                if any(alias in dot_key for alias in known_aliases):
                    next_value = extract_following_text_value(node)
                    if next_value:
                        result.setdefault(dot_key, next_value)
            continue
        key, value = text.split(":", 1)
        key = clean_text(key).lower()
        value = clean_text(value)
        if key and value and len(key) < 120:
            result.setdefault(key, value)
            continue
        if key and not value and len(key) < 120:
            next_value = extract_following_text_value(node)
            if next_value:
                result.setdefault(key, next_value)

    return result


def extract_following_text_value(node: Tag) -> str | None:
    current = node
    for _ in range(5):
        if current is None:
            break
        current = current.find_next_sibling()
        if not isinstance(current, Tag):
            continue
        if current.name not in {"p", "li", "div"}:
            continue
        text = clean_text(current.get_text(" ", strip=True))
        if not text:
            continue
        if ":" in text:
            maybe_key = clean_text(text.split(":", 1)[0]).lower()
            if maybe_key and len(maybe_key) < 120:
                return None
        return text[:1000]
    return None


def value_from_map(values: dict[str, str], field_name: str) -> str | None:
    aliases = FIELD_SYNONYMS.get(field_name, [])
    for key, value in values.items():
        for alias in aliases:
            if alias in key:
                return value[:1000]
    return None


def find_url_by_anchor_text(soup: BeautifulSoup, terms: tuple[str, ...], page_url: str) -> str | None:
    for link in soup.find_all("a"):
        href = (link.get("href") or "").strip()
        text = clean_text(link.get_text(" ", strip=True)).lower()
        if not href:
            continue
        if any(term in text for term in terms):
            candidate = normalize_candidate_url(href, page_url=page_url)
            if candidate:
                return candidate
    return None


def find_materials_url_fallback(soup: BeautifulSoup, page_url: str) -> str | None:
    candidates: list[str] = []
    for link in soup.find_all("a"):
        href = (link.get("href") or "").strip()
        if not href:
            continue
        text = clean_text(link.get_text(" ", strip=True)).lower()
        candidate = normalize_candidate_url(href, page_url=page_url)
        if not candidate:
            continue
        if any(term in text for term in ("материал", "документ", "обсуждени", "обществен")):
            candidates.append(candidate)
            continue
        parsed = urlparse(candidate)
        if any(token in parsed.path.lower() for token in (".pdf", ".doc", ".docx", ".zip", ".rar", ".7z")):
            candidates.append(candidate)
    return candidates[0] if candidates else None


def first_non_empty(*values: str | None) -> str | None:
    for value in values:
        if value:
            return value
    return None


def extract_first_url(text: str | None) -> str | None:
    if not text:
        return None
    text = re.sub(r"(https?://)\s+", r"\1", text, flags=re.IGNORECASE)
    broken_match = re.search(
        r"(https?://[A-Za-z0-9\-._~:/?#\[\]@!$&'()*+,;=%]+(?:\s+[A-Za-z0-9\-._~:/?#\[\]@!$&'()*+,;=%]+)*)",
        text,
    )
    if broken_match:
        return cleanup_url_candidate(broken_match.group(1))
    match = re.search(r"(https?://[^\s<>\")']+)", text)
    if not match:
        return None
    return cleanup_url_candidate(match.group(1))


def extract_materials_url_from_text(text: str) -> str | None:
    if not text:
        return None
    text = re.sub(r"(https?://)\s+", r"\1", text, flags=re.IGNORECASE)
    url_token = r"https?://[A-Za-z0-9\-._~:/?#\[\]@!$&'()*+,;=%]+(?:\s+[A-Za-z0-9\-._~:/?#\[\]@!$&'()*+,;=%-]+)*"
    ignored_hosts = {
        "o-v-o-s.ru",
        "www.o-v-o-s.ru",
        "twitter.com",
        "t.me",
        "telegram.me",
        "www.facebook.com",
        "www.linkedin.com",
        "vk.com",
        "connect.ok.ru",
        "api.whatsapp.com",
        "counter.yadro.ru",
    }
    for raw in re.findall(url_token, text, flags=re.IGNORECASE):
        candidate = cleanup_url_candidate(raw)
        parsed = urlparse(candidate)
        host = (parsed.hostname or "").lower()
        if not host:
            continue
        if host in ignored_hosts:
            continue
        return candidate
    return extract_first_url(text)

def normalize_candidate_url(url: str | None, page_url: str) -> str | None:
    if not url:
        return None
    candidate = urljoin(page_url, cleanup_url_candidate(url)).strip()
    candidate = normalize_known_source_url(candidate)
    parsed = urlparse(candidate)
    if parsed.scheme not in ("http", "https"):
        return None
    if is_uninformative_url(candidate, page_url):
        return None
    return candidate


def cleanup_url_candidate(value: str) -> str:
    cleaned = value.strip()
    cleaned = re.sub(r"\s+", "", cleaned)
    # If two URLs are glued together, keep only the first one.
    second_proto = re.search(r"https?://", cleaned[8:], flags=re.IGNORECASE)
    if second_proto:
        cut_at = 8 + second_proto.start()
        cleaned = cleaned[:cut_at]
    cleaned = cleaned.rstrip(".,);]>}")
    cleaned = re.sub(r"[\(\[\{]+$", "", cleaned)
    # Some pages contain visual separators like "____" right after URL.
    cleaned = re.sub(r"_{4,}$", "", cleaned)
    return cleaned


def is_uninformative_url(candidate: str, page_url: str) -> bool:
    parsed = urlparse(candidate)
    page_parsed = urlparse(page_url)
    path = parsed.path.strip("/")
    path_low = path.lower()
    service_paths = {
        "esia",
        "login",
        "signin",
        "signup",
        "auth",
        "authorization",
    }
    if not path and parsed.netloc.lower() == page_parsed.netloc.lower():
        return True
    if candidate.rstrip("/") == page_url.rstrip("/"):
        return True
    if path_low in service_paths:
        return True
    return False
