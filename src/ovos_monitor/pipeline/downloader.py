from __future__ import annotations

import json
import logging
import hashlib
import re
import shutil
import sqlite3
import struct
import time
import unicodedata
import zipfile
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from pathlib import PurePosixPath
from urllib.parse import parse_qs, quote, urljoin, urlparse

import requests
import urllib3
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.exceptions import InsecureRequestWarning
from urllib3.util.retry import Retry

from ovos_monitor.core.config import AppConfig
from ovos_monitor.core.url_normalization import normalize_known_source_url
from ovos_monitor.pipeline.queue_priority import get_latest_crawl_started_at
from ovos_monitor.pipeline.regional_discovery.asset_classifier import detect_material_type, normalize_material_text
from ovos_monitor.pipeline.regional_discovery.material_policy import DEFAULT_MATERIALS_POLICY, is_target_material_type
from ovos_monitor.pipeline.storage_paths import (
    ensure_unique_path as shared_ensure_unique_path,
    resolve_announcement_dir,
    sanitize_download_filename,
)
from ovos_monitor.pipeline.yandex_browser import YandexBrowserSession, try_download_yandex_with_browser
from ovos_monitor.pipeline.yandex_selenium import YandexSeleniumSession

LOGGER = logging.getLogger(__name__)

DOWNLOAD_PENDING_REFRESH_REASON = "download_pending"
TERMINAL_DOWNLOAD_STATUSES = {"success", "source_unavailable"}

FILE_EXTENSIONS = (".pdf", ".doc", ".docx", ".xls", ".xlsx", ".zip", ".rar", ".7z", ".rtf", ".txt")
TARGET_SIZE_HINT_TOKENS = (
    "ovos",
    "моос",
    "moos",
    "оос",
    "пмоос",
    "other_material",
    "vbr",
    "вбр",
    "tx",
    "тх",
    "pz",
    "пз",
    "pzu2",
    "пзу2",
    "plrn",
)


@dataclass
class DownloadRunStats:
    candidates_total: int = 0
    attempts: int = 0
    success: int = 0
    failed: int = 0
    source_unavailable: int = 0
    pending: int = 0
    retries_scheduled: int = 0
    files_saved: int = 0
    archives_extracted: int = 0
    bytes_downloaded: int = 0
    duplicate_announcements_closed: int = 0
    due_event: int = 0
    due_periodic: int = 0
    validation_failures_total: int = 0
    validation_empty_file: int = 0
    validation_content_length_mismatch: int = 0
    validation_html_payload: int = 0
    validation_bad_zip: int = 0
    validation_bad_pdf: int = 0
    validation_other: int = 0


@dataclass
class DownloadCandidate:
    announcement_id: int
    post_url: str
    materials_url: str
    asset_records: list[dict[str, object]]
    materials_published_at: str | None
    needs_refresh: bool = False


@dataclass
class DownloadOutcome:
    status: str
    error_message: str | None
    http_status: int | None
    saved_paths: list[str]
    bytes_downloaded: int
    duration_ms: int
    validation_error_codes: list[str] = field(default_factory=list)


class DownloadValidationError(ValueError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def run_download_cycle(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    *,
    include_yandex: bool = True,
) -> DownloadRunStats:
    stats = DownloadRunStats()
    now = datetime.now(UTC)
    candidates = select_candidates(conn, cfg, now, stats, include_yandex=include_yandex)
    stats.candidates_total = len(candidates)

    session = build_session(cfg)
    yandex_browser_session = open_yandex_browser_session(cfg) if include_yandex else None
    consecutive_yandex_captcha_hits = 0
    yandex_temporarily_blocked = False
    try:
        for candidate in candidates:
            is_yandex_candidate = candidate_contains_yandex_assets(candidate)
            if is_yandex_candidate and yandex_temporarily_blocked:
                LOGGER.info(
                    "Skipping Yandex candidate announcement_id=%s after captcha threshold reached for this run",
                    candidate.announcement_id,
                )
                continue
            outcome, retry_count, next_retry_at = process_candidate(
                conn,
                session,
                cfg,
                candidate,
                now,
                yandex_browser_session=yandex_browser_session,
            )
            stats.attempts += 1
            stats.bytes_downloaded += outcome.bytes_downloaded
            stats.files_saved += len(outcome.saved_paths)
            record_validation_metrics(stats, outcome.validation_error_codes)
            if outcome.status == "success":
                stats.success += 1
                if is_yandex_candidate:
                    consecutive_yandex_captcha_hits = 0
                conn.execute(
                    """
                    UPDATE announcements
                    SET needs_refresh = 0,
                        refresh_reason = NULL
                    WHERE id = ?
                    """,
                    (candidate.announcement_id,),
                )
                stats.duplicate_announcements_closed += clear_refresh_state_for_materials_url(
                    conn,
                    candidate.materials_url,
                    current_announcement_id=candidate.announcement_id,
                )
            elif outcome.status == "pending":
                stats.pending += 1
                stats.retries_scheduled += 1
                if is_yandex_candidate and is_yandex_captcha_error(outcome.error_message):
                    consecutive_yandex_captcha_hits += 1
                    if consecutive_yandex_captcha_hits >= max(1, cfg.download.yandex_captcha_stop_after):
                        yandex_temporarily_blocked = True
                        LOGGER.info(
                            "Yandex branch paused for this run after %s consecutive captcha hits",
                            consecutive_yandex_captcha_hits,
                        )
                elif is_yandex_candidate:
                    consecutive_yandex_captcha_hits = 0
            elif outcome.status == "source_unavailable":
                stats.source_unavailable += 1
                stats.duplicate_announcements_closed += clear_refresh_state_for_materials_url(
                    conn,
                    candidate.materials_url,
                    current_announcement_id=candidate.announcement_id,
                )
                if is_yandex_candidate:
                    consecutive_yandex_captcha_hits = 0
            else:
                stats.failed += 1
                if is_yandex_candidate and is_yandex_captcha_error(outcome.error_message):
                    consecutive_yandex_captcha_hits += 1
                    if consecutive_yandex_captcha_hits >= max(1, cfg.download.yandex_captcha_stop_after):
                        yandex_temporarily_blocked = True
                        LOGGER.info(
                            "Yandex branch paused for this run after %s consecutive captcha hits",
                            consecutive_yandex_captcha_hits,
                        )
                elif is_yandex_candidate:
                    consecutive_yandex_captcha_hits = 0

            download_id = insert_download_attempt(
                conn=conn,
                announcement_id=candidate.announcement_id,
                materials_url=candidate.materials_url,
                attempt_at=now.isoformat(),
                status=outcome.status,
                http_status=outcome.http_status,
                error_message=outcome.error_message,
                saved_path="; ".join(outcome.saved_paths) if outcome.saved_paths else None,
                retry_count=retry_count,
                next_retry_at=next_retry_at.isoformat() if next_retry_at else None,
                bytes_downloaded=outcome.bytes_downloaded,
                duration_ms=outcome.duration_ms,
            )
            if outcome.saved_paths:
                write_files_registry(conn, candidate.announcement_id, download_id, outcome.saved_paths, now.isoformat())
                stats.archives_extracted += sum(1 for path in outcome.saved_paths if path.endswith(".zip"))
            conn.commit()
            if is_yandex_candidate and cfg.download.yandex_pause_sec > 0:
                time.sleep(cfg.download.yandex_pause_sec)
            if cfg.http.page_sleep_sec > 0:
                time.sleep(cfg.http.page_sleep_sec)
    finally:
        if yandex_browser_session is not None:
            yandex_browser_session.close()
    return stats


def select_candidates(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    now: datetime,
    stats: DownloadRunStats,
    *,
    include_yandex: bool = True,
) -> list[DownloadCandidate]:
    latest_crawl_started_at = get_latest_crawl_started_at(conn) or ""
    rows = conn.execute(
        """
        SELECT
            a.id AS announcement_id,
            a.post_url,
            a.last_changed_at,
            a.last_seen_at,
            d.materials_url,
            d.materials_assets_json,
            d.materials_published_at,
            d.parsed_at,
            IFNULL(a.needs_refresh, 0) AS needs_refresh,
            a.refresh_reason
        FROM announcements a
        JOIN monitoring_details d ON d.announcement_id = a.id
        WHERE a.include_flag = 1
          AND (
                (d.materials_url IS NOT NULL AND TRIM(d.materials_url) <> '')
                OR
                (d.materials_assets_json IS NOT NULL AND TRIM(d.materials_assets_json) <> '')
              )
        ORDER BY
            CASE
                WHEN ? <> '' AND COALESCE(a.last_changed_at, '') >= ? THEN 0
                ELSE 1
            END,
            CASE
                WHEN IFNULL(a.needs_refresh, 0) = 1 AND COALESCE(a.refresh_reason, '') = ? THEN 0
                WHEN IFNULL(a.needs_refresh, 0) = 1 THEN 1
                ELSE 2
            END,
            COALESCE(a.last_changed_at, '') DESC,
            COALESCE(d.parsed_at, '') DESC,
            COALESCE(a.last_seen_at, '') DESC,
            a.id DESC
        """
        ,
        (latest_crawl_started_at, latest_crawl_started_at, DOWNLOAD_PENDING_REFRESH_REASON),
    ).fetchall()

    selected: list[DownloadCandidate] = []
    yandex_selected = 0
    for row in rows:
        asset_records = extract_asset_records(row["materials_assets_json"])
        primary_url = (row["materials_url"] or "").strip()
        if not primary_url and asset_records:
            primary_url = str(asset_records[0].get("url") or "").strip()
        if not primary_url:
            continue
        candidate = DownloadCandidate(
            announcement_id=int(row["announcement_id"]),
            post_url=row["post_url"],
            materials_url=primary_url,
            asset_records=asset_records or [{"url": primary_url, "is_goal": False}],
            materials_published_at=row["materials_published_at"],
            needs_refresh=bool(int(row["needs_refresh"] or 0)),
        )
        is_yandex_candidate = candidate_contains_yandex_assets(candidate)
        if is_yandex_candidate and not include_yandex:
            continue
        if is_yandex_candidate and yandex_selected >= max(0, cfg.download.yandex_max_candidates_per_run):
            continue
        latest = get_effective_latest_attempt(conn, candidate.announcement_id, candidate.materials_url)
        latest_status = (latest["status"] or "").lower() if latest else ""
        if latest_status in TERMINAL_DOWNLOAD_STATUSES and candidate.needs_refresh:
            stats.duplicate_announcements_closed += clear_refresh_state_for_materials_url(
                conn,
                candidate.materials_url,
                current_announcement_id=candidate.announcement_id,
            )
            candidate.needs_refresh = False
        strategy = cfg.download.strategy.strip().lower()
        if latest_status == "source_unavailable" and not candidate.needs_refresh:
            continue
        if latest_status == "success" and strategy != "periodic" and not candidate.needs_refresh:
            continue

        due_event = is_due_event(candidate, cfg, now, latest_status)
        due_periodic = is_due_periodic(candidate, cfg, now, latest, allow_success=(strategy == "periodic"))
        if due_event:
            stats.due_event += 1
        if due_periodic:
            stats.due_periodic += 1
        if is_due_by_strategy(strategy, due_event, due_periodic):
            selected.append(candidate)
            if is_yandex_candidate:
                yandex_selected += 1
        if len(selected) >= cfg.download.batch_size:
            break
    return selected


def is_due_by_strategy(strategy: str, due_event: bool, due_periodic: bool) -> bool:
    norm = strategy.strip().lower()
    if norm == "event":
        return due_event
    if norm == "periodic":
        return due_periodic
    return due_event or due_periodic


def is_due_event(candidate: DownloadCandidate, cfg: AppConfig, now: datetime, latest_status: str) -> bool:
    if latest_status == "success":
        return False
    published = parse_iso_date(candidate.materials_published_at)
    if published is None:
        return False
    due_date = published + timedelta(days=cfg.download.event_delay_days)
    return now.date() >= due_date


def is_due_periodic(
    candidate: DownloadCandidate,
    cfg: AppConfig,
    now: datetime,
    latest,
    allow_success: bool,
) -> bool:
    if candidate.needs_refresh:
        return True
    if latest is None:
        return True
    status = (latest["status"] or "").lower()
    if status == "success":
        if not allow_success:
            return False
        attempted_at = parse_iso_datetime(latest["attempt_at"])
        if attempted_at is None:
            return True
        return now >= attempted_at + timedelta(days=cfg.download.periodic_days)
    next_retry_at = parse_iso_datetime(latest["next_retry_at"])
    if next_retry_at and now < next_retry_at:
        return False
    retries = int(latest["retry_count"] or 0)
    return retries <= cfg.download.max_retries


def process_candidate(
    conn: sqlite3.Connection,
    session: requests.Session,
    cfg: AppConfig,
    candidate: DownloadCandidate,
    now: datetime,
    *,
    yandex_browser_session: YandexBrowserSession | None = None,
) -> tuple[DownloadOutcome, int, datetime | None]:
    start = time.perf_counter()
    latest = get_effective_latest_attempt(conn, candidate.announcement_id, candidate.materials_url)
    prev_retry_count = int(latest["retry_count"] or 0) if latest else 0

    try:
        saved_paths: list[str] = []
        bytes_downloaded = 0
        http_status = None
        errors: list[str] = []
        validation_error_codes: list[str] = []
        download_assets = dedupe_asset_records(candidate.asset_records or [{"url": candidate.materials_url, "is_goal": False}])
        for asset in download_assets:
            download_url = normalize_known_source_url(str(asset.get("url") or "").strip())
            if not download_url:
                continue
            last_error: Exception | None = None
            attempts_total = max(1, cfg.download.integrity_retry_attempts + 1)
            for asset_attempt in range(attempts_total):
                try:
                    refreshed_url = refresh_ephemeral_asset_url(
                        session=session,
                        cfg=cfg,
                        asset_record=asset,
                        source_url=download_url,
                        timeout_sec=cfg.http.timeout_sec,
                    )
                    downloaded_paths, downloaded_bytes, current_status = download_materials(
                        session=session,
                        cfg=cfg,
                        announcement_id=candidate.announcement_id,
                        source_url=refreshed_url,
                        asset_record=asset,
                        filename_suffix="",
                        root_download_dir=cfg.paths.root_download_dir,
                        extracted_dir=cfg.paths.extracted_dir,
                        timeout_sec=cfg.http.timeout_sec,
                        max_links_per_page=cfg.download.max_links_per_page,
                        max_file_mb=cfg.download.max_file_mb,
                        max_goal_file_mb=cfg.download.max_goal_file_mb,
                        yandex_browser_session=yandex_browser_session,
                    )
                    downloaded_paths = mark_goal_saved_files(downloaded_paths, asset)
                    saved_paths.extend(downloaded_paths)
                    bytes_downloaded += downloaded_bytes
                    if current_status is not None:
                        http_status = current_status
                    last_error = None
                    break
                except DownloadValidationError as exc:
                    last_error = exc
                    validation_error_codes.append(exc.code)
                    LOGGER.warning(
                        "Downloaded file validation failed announcement_id=%s url=%s attempt=%s/%s error=%s",
                        candidate.announcement_id,
                        download_url,
                        asset_attempt + 1,
                        attempts_total,
                        exc,
                    )
                    if asset_attempt + 1 < attempts_total:
                        continue
                except Exception as exc:
                    last_error = exc
                    break
            if last_error is not None:
                errors.append(f"{download_url}: {last_error}")
        if saved_paths:
            duration_ms = int((time.perf_counter() - start) * 1000)
            return (
                DownloadOutcome(
                    status="success",
                    error_message="; ".join(errors) if errors else None,
                    http_status=http_status,
                    saved_paths=saved_paths,
                    bytes_downloaded=bytes_downloaded,
                    duration_ms=duration_ms,
                    validation_error_codes=validation_error_codes,
                ),
                prev_retry_count,
                None,
            )
        duration_ms = int((time.perf_counter() - start) * 1000)
        joined_errors = "; ".join(errors) if errors else "No downloadable files found"
        if is_source_unavailable_error(candidate.materials_url, joined_errors):
            return (
                DownloadOutcome(
                    status="source_unavailable",
                    error_message=joined_errors,
                    http_status=http_status,
                    saved_paths=[],
                    bytes_downloaded=bytes_downloaded,
                    duration_ms=duration_ms,
                    validation_error_codes=validation_error_codes,
                ),
                prev_retry_count,
                None,
            )
        retry_count = prev_retry_count + 1
        next_retry = compute_next_retry(now, cfg.download.retry_base_hours, retry_count)
        return (
            DownloadOutcome(
                status="pending",
                error_message=joined_errors,
                http_status=http_status,
                saved_paths=[],
                bytes_downloaded=bytes_downloaded,
                duration_ms=duration_ms,
                validation_error_codes=validation_error_codes,
            ),
            retry_count,
            next_retry,
        )
    except requests.HTTPError as exc:
        duration_ms = int((time.perf_counter() - start) * 1000)
        retry_count = prev_retry_count + 1
        status_code = exc.response.status_code if exc.response is not None else None
        if is_source_unavailable_http(candidate.materials_url, status_code):
            return (
                DownloadOutcome(
                    status="source_unavailable",
                    error_message=f"HTTP error: {exc}",
                    http_status=status_code,
                    saved_paths=[],
                    bytes_downloaded=0,
                    duration_ms=duration_ms,
                    validation_error_codes=[],
                ),
                prev_retry_count,
                None,
            )
        next_retry = compute_next_retry(now, cfg.download.retry_base_hours, retry_count)
        status = "failed" if retry_count > cfg.download.max_retries else "pending"
        return (
            DownloadOutcome(
                status=status,
                error_message=f"HTTP error: {exc}",
                http_status=status_code,
                saved_paths=[],
                bytes_downloaded=0,
                duration_ms=duration_ms,
                validation_error_codes=[],
            ),
            retry_count,
            next_retry if status == "pending" else None,
        )
    except Exception as exc:
        duration_ms = int((time.perf_counter() - start) * 1000)
        retry_count = prev_retry_count + 1
        next_retry = compute_next_retry(now, cfg.download.retry_base_hours, retry_count)
        status = "failed" if retry_count > cfg.download.max_retries else "pending"
        return (
            DownloadOutcome(
                status=status,
                error_message=f"Download error: {exc}",
                http_status=None,
                saved_paths=[],
                bytes_downloaded=0,
                duration_ms=duration_ms,
                validation_error_codes=[],
            ),
            retry_count,
            next_retry if status == "pending" else None,
        )


def build_session(cfg: AppConfig) -> requests.Session:
    if cfg.http.insecure_domains:
        urllib3.disable_warnings(InsecureRequestWarning)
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


def download_materials(
    session: requests.Session,
    cfg: AppConfig,
    announcement_id: int,
    source_url: str,
    asset_record: dict[str, object] | None,
    filename_suffix: str,
    root_download_dir: str,
    extracted_dir: str,
    timeout_sec: int,
    max_links_per_page: int,
    max_file_mb: int,
    max_goal_file_mb: int,
    yandex_browser_session: YandexBrowserSession | None = None,
) -> tuple[list[str], int, int | None]:
    target_dir = resolve_announcement_dir(root_download_dir, announcement_id)
    target_dir.mkdir(parents=True, exist_ok=True)

    if (
        is_yandex_share_url(source_url)
        and cfg.download.yandex_browser_use_as_primary
        and yandex_browser_session is not None
    ):
        browser_saved = try_download_yandex_browser_fallback(
            cfg=cfg,
            announcement_id=announcement_id,
            source_url=source_url,
            target_dir=target_dir,
            extracted_dir=extracted_dir,
            asset_record=asset_record,
            yandex_browser_session=yandex_browser_session,
        )
        if browser_saved is not None:
            saved_files, browser_bytes = browser_saved
            return saved_files, browser_bytes, None

    response = request_get(session, cfg=cfg, source_url=source_url, timeout_sec=timeout_sec)
    response.raise_for_status()
    content_type = (response.headers.get("Content-Type") or "").lower()
    status_code = response.status_code
    effective_url = (getattr(response, "url", None) or source_url).strip() or source_url
    if is_yandex_share_url(source_url) and is_yandex_captcha_url(effective_url):
        response.close()
        browser_saved = try_download_yandex_browser_fallback(
            cfg=cfg,
            announcement_id=announcement_id,
            source_url=source_url,
            target_dir=target_dir,
            extracted_dir=extracted_dir,
            asset_record=asset_record,
            yandex_browser_session=yandex_browser_session,
        )
        if browser_saved is not None:
            saved_files, browser_bytes = browser_saved
            return saved_files, browser_bytes, status_code
        raise ValueError(f"Yandex captcha blocked: {effective_url}")

    bytes_total = 0
    saved_files: list[str] = []
    response_filename = extract_filename(response, effective_url)
    effective_max_file_mb = resolve_max_file_mb(
        asset_record=asset_record,
        source_url=source_url,
        max_file_mb=max_file_mb,
        max_goal_file_mb=max_goal_file_mb,
        response_filename=response_filename,
    )
    if looks_like_file_url(effective_url) or looks_like_file_url(source_url) or "text/html" not in content_type:
        saved, saved_size = save_streamed_response_file(
            response,
            target_dir,
            effective_url,
            effective_max_file_mb,
            filename_suffix,
        )
        bytes_total += saved_size
        saved_files.append(str(saved))
        extract_if_zip(saved, extracted_dir, announcement_id, asset_record)
        response.close()
        return saved_files, bytes_total, status_code

    page_html = response.text
    response.close()
    shared_candidates_count = 0

    bitrix_public_folder_page = is_bitrix_public_share_url(effective_url) and "text/html" in content_type

    if (is_known_shared_host_url(effective_url) or is_known_shared_host_url(source_url)) and not bitrix_public_folder_page:
        shared_candidates = build_shared_download_candidates(
            source_url=effective_url,
            session=session,
            cfg=cfg,
            timeout_sec=timeout_sec,
        )[:max_links_per_page]
        shared_candidates_count = len(shared_candidates)
        shared_saved, shared_bytes, shared_errors, yandex_captcha_blocked = try_download_candidate_links(
            candidate_links=shared_candidates,
            session=session,
            cfg=cfg,
            announcement_id=announcement_id,
            target_dir=target_dir,
            extracted_dir=extracted_dir,
            timeout_sec=timeout_sec,
            asset_record=asset_record,
            max_file_mb=max_file_mb,
            max_goal_file_mb=max_goal_file_mb,
            filename_suffix=filename_suffix,
        )
        if shared_saved:
            return shared_saved, shared_bytes, status_code
        if yandex_captcha_blocked:
            browser_saved = try_download_yandex_browser_fallback(
                cfg=cfg,
                announcement_id=announcement_id,
                source_url=source_url,
                target_dir=target_dir,
                extracted_dir=extracted_dir,
                asset_record=asset_record,
                yandex_browser_session=yandex_browser_session,
            )
            if browser_saved is not None:
                saved_files, browser_bytes = browser_saved
                return saved_files, shared_bytes + browser_bytes, status_code
            raise ValueError(shared_errors[0] if shared_errors else f"Yandex captcha blocked: {effective_url}")

    file_links = extract_file_links_from_html(page_html, effective_url)
    if is_bitrix_public_share_url(effective_url):
        # Bitrix public folders often expose many direct file endpoints in one page.
        # Prefer those URLs over archive/download-page noise and don't truncate them too early.
        direct_file_links = [link for link in file_links if is_bitrix_file_download_url(link)]
        if direct_file_links:
            file_links = direct_file_links
        else:
            archive_links = [link for link in file_links if is_bitrix_direct_download_url(link)]
            if archive_links:
                file_links = archive_links
    else:
        file_links = file_links[:max_links_per_page]
    if not file_links:
        file_links = build_shared_download_candidates(
            source_url=effective_url,
            session=session,
            cfg=cfg,
            timeout_sec=timeout_sec,
        )[:max_links_per_page]
        shared_candidates_count = max(shared_candidates_count, len(file_links))
    for link in file_links:
        try:
            file_response = request_get(session, cfg=cfg, source_url=link, timeout_sec=timeout_sec)
            file_response.raise_for_status()
            file_max_file_mb = resolve_max_file_mb(
                asset_record=asset_record,
                source_url=link,
                max_file_mb=max_file_mb,
                max_goal_file_mb=max_goal_file_mb,
                response_filename=extract_filename(file_response, link),
            )
            saved, saved_size = save_streamed_response_file(
                file_response,
                target_dir,
                link,
                file_max_file_mb,
                filename_suffix,
            )
            bytes_total += saved_size
            saved_files.append(str(saved))
            extract_if_zip(saved, extracted_dir, announcement_id, asset_record)
            file_response.close()
        except Exception as exc:
            LOGGER.warning(
                "File download failed announcement_id=%s link=%s error=%s",
                announcement_id,
                link,
                exc,
            )
    if not saved_files:
        LOGGER.info(
            "No downloadable files found announcement_id=%s host=%s html_links=%s shared_candidates=%s source_url=%s",
            announcement_id,
            (urlparse(effective_url).hostname or "").lower(),
            len(file_links),
            shared_candidates_count,
            effective_url,
        )
    return saved_files, bytes_total, status_code


def try_download_candidate_links(
    candidate_links: list[str],
    session: requests.Session,
    cfg: AppConfig,
    announcement_id: int,
    target_dir: Path,
    extracted_dir: str,
    timeout_sec: int,
    asset_record: dict[str, object] | None,
    max_file_mb: int,
    max_goal_file_mb: int,
    filename_suffix: str,
) -> tuple[list[str], int, list[str], bool]:
    saved_files: list[str] = []
    bytes_total = 0
    errors: list[str] = []
    yandex_captcha_blocked = False
    for link in candidate_links:
        try:
            response = request_get(session, cfg=cfg, source_url=link, timeout_sec=timeout_sec)
            response.raise_for_status()
            effective_url = (getattr(response, "url", None) or link).strip() or link
            if is_yandex_captcha_url(effective_url):
                response.close()
                yandex_captcha_blocked = True
                errors.append(f"Yandex captcha blocked: {effective_url}")
                break
            content_type = (response.headers.get("Content-Type") or "").lower()
            if "text/html" in content_type:
                response.close()
                continue
            effective_max_file_mb = resolve_max_file_mb(
                asset_record=asset_record,
                source_url=link,
                max_file_mb=max_file_mb,
                max_goal_file_mb=max_goal_file_mb,
                response_filename=extract_filename(response, link),
            )
            saved, saved_size = save_streamed_response_file(
                response,
                target_dir,
                link,
                effective_max_file_mb,
                filename_suffix,
            )
            bytes_total += saved_size
            saved_files.append(str(saved))
            extract_if_zip(saved, extracted_dir, announcement_id, None)
            response.close()
        except Exception as exc:
            errors.append(f"{link}: {exc}")
            LOGGER.debug(
                "Candidate download failed announcement_id=%s link=%s error=%s",
                announcement_id,
                link,
                exc,
            )
    return saved_files, bytes_total, errors, yandex_captcha_blocked


def save_streamed_response_file(
    response: requests.Response,
    target_dir: Path,
    source_url: str,
    max_file_mb: int,
    filename_suffix: str = "",
) -> tuple[Path, int]:
    filename = append_filename_suffix(extract_filename(response, source_url), filename_suffix)
    path = ensure_unique_path(target_dir / filename)
    temp_path = path.with_name(f"{path.name}.part")
    max_bytes = max(1, max_file_mb) * 1024 * 1024
    bytes_written = 0
    try:
        with temp_path.open("wb") as file:
            for chunk in response.iter_content(chunk_size=1024 * 256):
                if not chunk:
                    continue
                bytes_written += len(chunk)
                if bytes_written > max_bytes:
                    raise DownloadValidationError("file_too_large", f"File exceeds max_file_mb limit: {source_url}")
                file.write(chunk)
        validate_downloaded_file(
            temp_path,
            source_url=source_url,
            content_type=response.headers.get("Content-Type"),
            content_length_header=response.headers.get("Content-Length"),
            content_encoding=response.headers.get("Content-Encoding"),
        )
        temp_path.replace(path)
        return path, bytes_written
    except Exception:
        safe_unlink(temp_path)
        raise


def resolve_max_file_mb(
    asset_record: dict[str, object] | None,
    source_url: str,
    max_file_mb: int,
    max_goal_file_mb: int,
    response_filename: str | None = None,
) -> int:
    if asset_record and bool(asset_record.get("is_goal")):
        return max(max_file_mb, max_goal_file_mb)
    asset_material_type = None
    asset_title = ""
    asset_source = ""
    if asset_record:
        asset_material_type = str(asset_record.get("material_type") or "").strip() or None
        asset_title = str(asset_record.get("title") or "")
        asset_source = str(asset_record.get("source") or "").strip().lower()
    if is_target_material_type(asset_material_type, DEFAULT_MATERIALS_POLICY):
        return max(max_file_mb, max_goal_file_mb)
    if asset_source == "public_share_archive":
        return max(max_file_mb, max_goal_file_mb)
    if (
        has_target_size_hint(source_url)
        or has_target_size_hint(asset_title)
        or has_target_size_hint(response_filename)
    ):
        return max(max_file_mb, max_goal_file_mb)
    if is_yandex_archive_download(source_url, response_filename):
        return max(max_file_mb, max_goal_file_mb)
    return max_file_mb


def has_target_size_hint(value: str | None) -> bool:
    if not value:
        return False
    normalized = normalize_material_text(value)
    return any(token in normalized for token in TARGET_SIZE_HINT_TOKENS)


def is_yandex_archive_download(source_url: str, response_filename: str | None) -> bool:
    filename = (response_filename or "").lower().strip()
    if not filename.endswith(".zip"):
        return False
    host = (urlparse(source_url).hostname or "").lower()
    if host in {"disk.yandex.ru", "360.yandex.ru", "disk.360.yandex.ru", "downloader.disk.yandex.ru"}:
        return True
    return False


def is_source_unavailable_http(source_url: str, status_code: int | None) -> bool:
    host = (urlparse(source_url).hostname or "").lower()
    if host == "cloud.mail.ru" and status_code == 404:
        return True
    return False


def is_source_unavailable_error(source_url: str, error_message: str | None) -> bool:
    host = (urlparse(source_url).hostname or "").lower()
    text = (error_message or "").lower()
    if host == "cloud.mail.ru" and "404 client error" in text:
        return True
    return False


def extract_filename(response: requests.Response, source_url: str) -> str:
    cd = response.headers.get("Content-Disposition", "")
    match = re.search(r'filename\*?=(?:UTF-8\'\')?"?([^";]+)"?', cd, flags=re.IGNORECASE)
    if match:
        return sanitize_filename(match.group(1).strip())

    parsed = urlparse(source_url)
    name = Path(parsed.path).name
    if name:
        return sanitize_filename(name)
    return f"download_{int(time.time())}.bin"


def sanitize_filename(name: str) -> str:
    return sanitize_download_filename(name)


def append_filename_suffix(filename: str, suffix: str) -> str:
    if not suffix:
        return filename
    path = Path(filename)
    if path.stem.endswith(suffix):
        return filename
    return f"{path.stem}{suffix}{path.suffix}"


def mark_goal_saved_files(saved_paths: list[str], asset_record: dict[str, object]) -> list[str]:
    output: list[str] = []
    for saved_path in saved_paths:
        path = Path(saved_path)
        if not path.exists():
            output.append(saved_path)
            continue
        if should_mark_saved_file_as_goal(
            path,
            asset_record,
            total_files=len(saved_paths),
            include_asset_title_context=True,
        ):
            goal_path = ensure_goal_suffix(path)
            if goal_path != path:
                path.rename(goal_path)
                output.append(str(goal_path))
                continue
        output.append(str(path))
    return output


def should_mark_saved_file_as_goal(
    path: Path,
    asset_record: dict[str, object],
    total_files: int,
    *,
    include_asset_title_context: bool = True,
) -> bool:
    if path.stem.endswith("_goal"):
        return True
    asset_title_context = str(asset_record.get("title") or "") if include_asset_title_context else ""
    file_material_type = detect_material_type(
        normalize_material_text(path.stem),
        normalize_material_text(asset_title_context),
    )
    if is_target_material_type(file_material_type, DEFAULT_MATERIALS_POLICY):
        return True
    asset_material_type = str(asset_record.get("material_type") or "").strip() or None
    if total_files == 1 and is_target_material_type(asset_material_type, DEFAULT_MATERIALS_POLICY):
        return True
    if total_files == 1 and bool(asset_record.get("is_goal")):
        return True
    return False


def ensure_goal_suffix(path: Path) -> Path:
    if path.stem.endswith("_goal"):
        return path
    candidate = path.with_name(f"{path.stem}_goal{path.suffix}")
    return ensure_unique_path(candidate)


def mark_goal_extracted_files(root: Path, asset_record: dict[str, object]) -> None:
    extracted_files = [path for path in root.rglob("*") if path.is_file()]
    total_files = len(extracted_files)
    if total_files == 0:
        return
    for path in extracted_files:
        if not should_mark_saved_file_as_goal(
            path,
            asset_record,
            total_files=total_files,
            include_asset_title_context=False,
        ):
            continue
        goal_path = ensure_goal_suffix(path)
        if goal_path != path:
            try:
                path.rename(goal_path)
            except OSError:
                fallback_goal_path = build_flat_goal_fallback_path(root, path)
                shutil.move(str(path), str(fallback_goal_path))


def ensure_unique_path(path: Path) -> Path:
    return shared_ensure_unique_path(path)


def build_flat_goal_fallback_path(root: Path, source_path: Path) -> Path:
    suffix = source_path.suffix
    stem = source_path.stem
    if not stem.endswith("_goal"):
        stem = f"{stem}_goal"
    digest = hashlib.sha1(str(source_path).encode("utf-8", errors="ignore")).hexdigest()[:12]
    shortened_stem = stem[:50].rstrip(". ") or "file_goal"
    return ensure_unique_path(root / f"{shortened_stem}_{digest}{suffix}")


def try_download_yandex_browser_fallback(
    cfg: AppConfig,
    announcement_id: int,
    source_url: str,
    target_dir: Path,
    extracted_dir: str,
    asset_record: dict[str, object] | None,
    yandex_browser_session: YandexBrowserSession | YandexSeleniumSession | None = None,
) -> tuple[list[str], int] | None:
    if not (cfg.download.yandex_browser_enabled and is_yandex_share_url(source_url)):
        return None

    if yandex_browser_session is not None:
        result = yandex_browser_session.download_share(source_url, target_dir)
    else:
        cdp_endpoint_url = str(cfg.download.yandex_browser_cdp_url or "").strip() or None
        if cdp_endpoint_url:
            session = YandexSeleniumSession(
                debugger_address=cdp_endpoint_url.replace("http://", "").replace("https://", ""),
                browser_family=cfg.download.yandex_browser_family,
                timeout_sec=cfg.download.yandex_browser_timeout_sec,
            )
            try:
                session.open()
                result = session.download_share(source_url, target_dir)
            finally:
                session.close()
        else:
            profile_dir = Path(cfg.download.yandex_browser_profile_dir)
            result = try_download_yandex_with_browser(
                share_url=source_url,
                download_dir=target_dir,
                profile_dir=profile_dir,
                timeout_sec=cfg.download.yandex_browser_timeout_sec,
                headed=cfg.download.yandex_browser_headed,
            )
    if not result.success:
        if result.error_message:
            LOGGER.info(
                "Yandex browser fallback failed announcement_id=%s url=%s error=%s",
                announcement_id,
                source_url,
                result.error_message,
            )
        return None

    saved_files: list[str] = []
    for saved_path in result.saved_paths:
        path = Path(saved_path)
        if not path.exists():
            continue
        validate_downloaded_file(path, source_url=source_url)
        extract_if_zip(path, extracted_dir, announcement_id, asset_record)
        saved_files.append(str(path))
    if asset_record:
        saved_files = mark_goal_saved_files(saved_files, asset_record)
    bytes_downloaded = sum(_safe_file_size(Path(saved_path)) for saved_path in saved_files)
    return (saved_files, bytes_downloaded) if saved_files else None


def open_yandex_browser_session(cfg: AppConfig) -> YandexBrowserSession | YandexSeleniumSession | None:
    if not cfg.download.yandex_browser_enabled:
        return None
    cdp_endpoint_url = str(cfg.download.yandex_browser_cdp_url or "").strip() or None
    if cdp_endpoint_url:
        session = YandexSeleniumSession(
            debugger_address=cdp_endpoint_url.replace("http://", "").replace("https://", ""),
            browser_family=cfg.download.yandex_browser_family,
            timeout_sec=cfg.download.yandex_browser_timeout_sec,
        )
        try:
            session.open()
            return session
        except Exception as exc:
            LOGGER.info("Yandex selenium session open failed error=%s", exc)
            return None
    profile_dir = None if cdp_endpoint_url else Path(cfg.download.yandex_browser_profile_dir)
    session = YandexBrowserSession(
        profile_dir=profile_dir,
        headed=cfg.download.yandex_browser_headed,
        timeout_sec=cfg.download.yandex_browser_timeout_sec,
        cdp_endpoint_url=cdp_endpoint_url,
    )
    try:
        session.open()
        return session
    except Exception as exc:
        LOGGER.info("Yandex browser session open failed error=%s", exc)
        return None


def _safe_file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except Exception:
        return 0


def looks_like_file_url(url: str) -> bool:
    lower = url.lower()
    return any(lower.endswith(ext) for ext in FILE_EXTENSIONS)


def is_yandex_share_url(url: str) -> bool:
    host = (urlparse(url).hostname or "").lower()
    return host in {"disk.yandex.ru", "360.yandex.ru", "disk.360.yandex.ru"}


def candidate_contains_yandex_assets(candidate: DownloadCandidate) -> bool:
    if is_yandex_share_url(candidate.materials_url):
        return True
    return any(is_yandex_share_url(str(asset.get("url") or "").strip()) for asset in candidate.asset_records)


def is_yandex_captcha_error(error_message: str | None) -> bool:
    text = str(error_message or "").lower()
    return "yandex captcha blocked" in text or "showcaptcha" in text


def is_yandex_captcha_url(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    path = (parsed.path or "").lower()
    return host in {"disk.yandex.ru", "360.yandex.ru", "disk.360.yandex.ru"} and "showcaptcha" in path


def is_ecosky_share_url(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    return host == "server.ecosky.org" and "/sharing/" in parsed.path


def is_bitrix_public_share_url(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    path = parsed.path or ""
    if host == "bitrix24public.com":
        return "/docs/pub/" in path
    return host.endswith(".bitrix24.ru") and ("/~" in path or "/docs/pub/" in path)


def is_bitrix_direct_download_url(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    path = (parsed.path or "").lower()
    if host not in {"bitrix24public.com"} and not host.endswith(".bitrix24.ru"):
        return False
    return any(token in path for token in ("downloadfileunderfolder", "downloadfolderarchive", "/download"))


def is_bitrix_file_download_url(url: str) -> bool:
    parsed = urlparse(url)
    path = (parsed.path or "").lower()
    return is_bitrix_direct_download_url(url) and "downloadfileunderfolder" in path


def is_known_shared_host_url(url: str) -> bool:
    return is_yandex_share_url(url) or is_ecosky_share_url(url) or is_bitrix_public_share_url(url)


def extract_file_links_from_html(html: str, base_url: str) -> list[str]:
    soup = BeautifulSoup(html, "html.parser")
    links: list[str] = []
    base_host = (urlparse(base_url).hostname or "").lower()
    for anchor in soup.find_all("a"):
        href = (anchor.get("href") or "").strip()
        if not href:
            continue
        text = (anchor.get_text(" ", strip=True) or "").lower()
        candidate_urls = [href]
        for attr_name in ("data-url", "data-download-url", "data-file", "data-href"):
            attr_value = (anchor.get(attr_name) or "").strip()
            if attr_value:
                candidate_urls.append(attr_value)
        onclick = (anchor.get("onclick") or "").strip()
        if onclick:
            candidate_urls.extend(re.findall(r"""https?://[^'"\s)]+|/[^'"\s)]+""", onclick))

        for raw_url in candidate_urls:
            absolute = urljoin(base_url, raw_url)
            parsed = urlparse(absolute)
            path = parsed.path.lower()
            if any(path.endswith(ext) for ext in FILE_EXTENSIONS):
                links.append(absolute)
                continue
            if any(token in text for token in ("скач", "материал", "документ", "пдф", "pdf", "zip", "download")):
                links.append(absolute)
                continue
            if "download" in absolute.lower():
                links.append(absolute)
                continue
            if base_host.endswith(".bitrix24.ru") and parsed.hostname and parsed.hostname.lower() == base_host:
                if any(token in path for token in ("download", "disk", "docs", "pub")):
                    links.append(absolute)
    return dedupe_preserve_order(links)


def build_shared_download_candidates(
    source_url: str,
    session: requests.Session,
    cfg: AppConfig,
    timeout_sec: int,
) -> list[str]:
    parsed = urlparse(source_url)
    path = parsed.path.rstrip("/")
    host = (parsed.hostname or "").lower()
    candidates: list[str] = []

    if is_yandex_captcha_url(source_url):
        return []

    if is_yandex_share_url(source_url):
        direct = resolve_yandex_public_download(source_url, session, cfg, timeout_sec)
        if direct:
            candidates.append(direct)
        candidates.append(f"{source_url.rstrip('/')}?download=1")
        candidates.append(f"{source_url.rstrip('/')}/download")

    if host in {"cloud.mail.ru", "my.mail.ru"}:
        candidates.append(f"{source_url.rstrip('/')}?download=1")
        candidates.append(f"{source_url.rstrip('/')}/?download=1")

    if is_ecosky_share_url(source_url):
        candidates.append(f"{source_url.rstrip('/')}/download")
        candidates.append(f"{source_url.rstrip('/')}?download=1")

    if is_bitrix_public_share_url(source_url):
        candidates.append(f"{source_url.rstrip('/')}?download=1")
        candidates.append(f"{source_url.rstrip('/')}/?download=1")
        candidates.append(f"{source_url.rstrip('/')}?download=Y")
        candidates.append(f"{source_url.rstrip('/')}/download/")
        candidates.append(f"{source_url.rstrip('/')}/?download=Y")

    # nextcloud/owncloud style shared links: /s/<token> -> /s/<token>/download
    if re.search(r"/s/[A-Za-z0-9]+$", path):
        candidates.append(f"{source_url.rstrip('/')}/download")

    return dedupe_preserve_order([u for u in candidates if u])


def resolve_yandex_public_download(
    source_url: str,
    session: requests.Session,
    cfg: AppConfig,
    timeout_sec: int,
) -> str | None:
    api_url = (
        "https://cloud-api.yandex.net/v1/disk/public/resources/download"
        f"?public_key={quote(source_url, safe='')}"
    )
    try:
        response = request_get_raw(session, cfg, api_url, timeout_sec)
        response.raise_for_status()
        payload = response.json()
        href = payload.get("href")
        if isinstance(href, str) and href.startswith("http"):
            return href
    except Exception as exc:
        LOGGER.debug("Yandex direct link resolve failed url=%s error=%s", source_url, exc)
    return None


def dedupe_preserve_order(values: list[str]) -> list[str]:
    seen: set[str] = set()
    output: list[str] = []
    for value in values:
        if value in seen:
            continue
        seen.add(value)
        output.append(value)
    return output


def extract_asset_records(payload: str | None) -> list[dict[str, object]]:
    if not payload:
        return []
    try:
        data = json.loads(payload)
    except Exception:
        return []
    output: list[dict[str, object]] = []
    if isinstance(data, list):
        for item in data:
            if isinstance(item, str):
                url = item.strip()
                is_goal = False
                title = None
                material_type = None
            elif isinstance(item, dict):
                url = normalize_known_source_url(str(item.get("url") or "").strip())
                is_goal = bool(item.get("is_goal"))
                title = item.get("title")
                material_type = item.get("material_type")
                source = item.get("source")
                source_page_url = item.get("source_page_url")
            else:
                url = ""
                is_goal = False
                title = None
                material_type = None
                source = None
                source_page_url = None
            if url:
                output.append(
                    {
                        "url": url,
                        "is_goal": is_goal,
                        "title": title,
                        "material_type": material_type,
                        "source": source,
                        "source_page_url": source_page_url,
                    }
                )
    return dedupe_asset_records(output)


def dedupe_asset_records(records: list[dict[str, object]]) -> list[dict[str, object]]:
    seen: set[str] = set()
    output: list[dict[str, object]] = []
    for record in records:
        url = normalize_known_source_url(str(record.get("url") or "").strip())
        if not url or url in seen:
            continue
        seen.add(url)
        output.append(
            {
                "url": url,
                "is_goal": bool(record.get("is_goal")),
                "title": record.get("title"),
                "material_type": record.get("material_type"),
                "source": record.get("source"),
                "source_page_url": record.get("source_page_url"),
            }
        )
    return output


def refresh_ephemeral_asset_url(
    session: requests.Session,
    cfg: AppConfig,
    asset_record: dict[str, object] | None,
    source_url: str,
    timeout_sec: int,
) -> str:
    if not asset_record:
        return source_url
    if not is_bitrix_file_download_url(source_url):
        return source_url

    source_page_url = str(asset_record.get("source_page_url") or "").strip()
    if not source_page_url:
        return source_url

    file_id = extract_query_param(source_url, "fileId")
    if not file_id:
        return source_url

    try:
        response = request_get_raw(session, cfg=cfg, source_url=source_page_url, timeout_sec=timeout_sec)
        response.raise_for_status()
        content_type = (response.headers.get("Content-Type") or "").lower()
        if "text/html" not in content_type:
            response.close()
            return source_url
        page_html = response.text
        effective_url = (getattr(response, "url", None) or source_page_url).strip() or source_page_url
        response.close()
        file_links = extract_file_links_from_html(page_html, effective_url)
        refreshed = find_matching_bitrix_file_link(
            file_links=file_links,
            file_id=file_id,
            asset_title=str(asset_record.get("title") or "").strip(),
        )
        return refreshed or source_url
    except Exception as exc:
        LOGGER.debug("Bitrix asset URL refresh failed source_url=%s error=%s", source_url, exc)
        return source_url


def find_matching_bitrix_file_link(file_links: list[str], file_id: str, asset_title: str = "") -> str | None:
    normalized_title = sanitize_title_token(asset_title)
    best_match = None
    for link in file_links:
        if not is_bitrix_file_download_url(link):
            continue
        if extract_query_param(link, "fileId") != file_id:
            continue
        if normalized_title:
            link_title = sanitize_title_token(Path(urlparse(link).path).name)
            if link_title and normalized_title in link_title:
                return link
        if best_match is None:
            best_match = link
    return best_match


def extract_query_param(url: str, name: str) -> str | None:
    values = parse_qs(urlparse(url).query).get(name)
    if not values:
        return None
    value = str(values[0] or "").strip()
    return value or None


def sanitize_title_token(value: str) -> str:
    text = normalize_material_text(value or "")
    return re.sub(r"[^a-zа-я0-9]+", "", text)


def extract_if_zip(
    path: Path,
    extracted_dir: str,
    announcement_id: int,
    asset_record: dict[str, object] | None,
) -> None:
    if path.suffix.lower() != ".zip":
        return
    target = resolve_announcement_dir(extracted_dir, announcement_id) / build_safe_archive_root_name(path)
    target.mkdir(parents=True, exist_ok=True)
    try:
        with zipfile.ZipFile(path, "r") as zipf:
            broken_member = zipf.testzip()
            if broken_member is not None:
                raise DownloadValidationError("bad_zip", f"Corrupted zip member: {broken_member}")
            extract_zip_safely(zipf, target)
        if asset_record:
            mark_goal_extracted_files(target, asset_record)
    except (zipfile.BadZipFile, DownloadValidationError) as exc:
        shutil.rmtree(target, ignore_errors=True)
        safe_unlink(path)
        raise DownloadValidationError("bad_zip", f"Invalid zip archive: {path.name}: {exc}") from exc


def extract_zip_safely(zipf: zipfile.ZipFile, target: Path) -> None:
    for member in zipf.infolist():
        member_name = normalize_zip_member_name(zipf, member)
        extracted_path = build_safe_zip_member_path(target, member_name)
        if extracted_path is None:
            continue
        final_path = extracted_path
        if is_probably_too_long_windows_path(final_path):
            final_path = build_flat_fallback_zip_member_path(target, member_name)
        if member.is_dir():
            if not is_probably_too_long_windows_path(final_path):
                try:
                    final_path.mkdir(parents=True, exist_ok=True)
                except OSError:
                    pass
            continue
        try:
            final_path.parent.mkdir(parents=True, exist_ok=True)
        except OSError:
            final_path = build_flat_fallback_zip_member_path(target, member_name)
            final_path.parent.mkdir(parents=True, exist_ok=True)
        with zipf.open(member, "r") as source:
            try:
                with final_path.open("wb") as output:
                    shutil.copyfileobj(source, output)
            except OSError:
                final_path = build_flat_fallback_zip_member_path(target, member_name)
                final_path.parent.mkdir(parents=True, exist_ok=True)
                with final_path.open("wb") as output:
                    shutil.copyfileobj(source, output)


def normalize_zip_member_name(zipf: zipfile.ZipFile, member: zipfile.ZipInfo) -> str:
    raw_name = read_zip_member_raw_name(zipf, member)
    if not raw_name:
        return member.filename
    return decode_zip_member_name(raw_name, member.flag_bits)


def read_zip_member_raw_name(zipf: zipfile.ZipFile, member: zipfile.ZipInfo) -> bytes | None:
    fp = getattr(zipf, "fp", None)
    if fp is None:
        return None
    current_pos = fp.tell()
    try:
        fp.seek(member.header_offset)
        header = fp.read(zipfile.sizeFileHeader)
        if len(header) != zipfile.sizeFileHeader:
            return None
        values = struct.unpack(zipfile.structFileHeader, header)
        if values[0] != zipfile.stringFileHeader:
            return None
        filename_len = values[10]
        extra_len = values[11]
        raw_name = fp.read(filename_len)
        if len(raw_name) != filename_len:
            return None
        if extra_len:
            fp.seek(extra_len, 1)
        return raw_name
    except Exception:
        return None
    finally:
        try:
            fp.seek(current_pos)
        except Exception:
            pass


def decode_zip_member_name(raw_name: bytes, flag_bits: int) -> str:
    if not raw_name:
        return ""
    if flag_bits & 0x800:
        try:
            return raw_name.decode("utf-8")
        except UnicodeDecodeError:
            pass
    candidates: list[str] = []
    for encoding in ("cp866", "cp1251", "utf-8", "cp437", "latin-1"):
        try:
            decoded = raw_name.decode(encoding)
        except UnicodeDecodeError:
            continue
        candidates.append(decoded)
    if not candidates:
        return decode_percent_u_sequences(raw_name.decode("utf-8", errors="replace"))
    return decode_percent_u_sequences(max(candidates, key=score_decoded_zip_name))


def score_decoded_zip_name(value: str) -> tuple[int, int, int, int]:
    text = value or ""
    lower = normalize_material_text(text)
    cyrillic_count = sum(1 for ch in text.lower() if "а" <= ch <= "я" or ch == "ё")
    target_hits = sum(
        1
        for token in ("овос", "плрн", "вбр", "поясн", "материал", "документ", "pdf", "doc", "xls", "zip")
        if token in lower
    )
    weird_count = sum(1 for ch in text if ch in "Æ¼τΓΣ∩⌐∞≤≥⁄")
    replacement_count = text.count("\ufffd") + text.count("?")
    return (target_hits, cyrillic_count, -weird_count, -replacement_count)


def decode_percent_u_sequences(value: str) -> str:
    def replace_match(match: re.Match[str]) -> str:
        try:
            return chr(int(match.group(1), 16))
        except Exception:
            return match.group(0)

    return re.sub(r"%U([0-9A-Fa-f]{4})", replace_match, value)


def build_safe_zip_member_path(target: Path, member_name: str) -> Path | None:
    raw_parts = [part for part in PurePosixPath(member_name.replace("\\", "/")).parts if part not in ("", ".", "..", "/")]
    if not raw_parts:
        return None
    safe_parts = [sanitize_archive_path_component(part) for part in raw_parts]
    safe_parts = [part for part in safe_parts if part]
    if not safe_parts:
        return None

    current = target
    for idx, part in enumerate(safe_parts):
        is_last = idx == len(safe_parts) - 1
        current = current / shorten_archive_component_for_path(part, is_file=is_last)
    return current


def sanitize_archive_path_component(value: str) -> str:
    normalized = unicodedata.normalize("NFKC", value or "")
    normalized = normalized.replace("\x00", "")
    normalized = re.sub(r'[<>:"/\\\\|?*]', "_", normalized)
    normalized = "".join(ch if ord(ch) >= 32 else "_" for ch in normalized)
    normalized = re.sub(r"\s+", " ", normalized).strip().strip(". ")
    return normalized or "file"


def shorten_archive_component_for_path(value: str, *, is_file: bool) -> str:
    max_length = 48
    if len(value) <= max_length:
        return value
    if not is_file:
        return value[:max_length].rstrip(". ") or "folder"
    suffix = Path(value).suffix
    stem = Path(value).stem
    keep = max_length - len(suffix)
    if keep <= 8:
        return value[:max_length].rstrip(". ") or "file"
    shortened = f"{stem[:keep].rstrip('. ')}{suffix}"
    return shortened or "file"


def build_flat_fallback_zip_member_path(target: Path, member_name: str) -> Path:
    raw_name = PurePosixPath(member_name.replace("\\", "/")).name or "file"
    safe_name = sanitize_archive_path_component(raw_name)
    suffix = Path(safe_name).suffix
    stem = Path(safe_name).stem or "file"
    digest = hashlib.sha1(member_name.encode("utf-8", errors="ignore")).hexdigest()[:12]
    shortened_stem = stem[:40].rstrip(". ") or "file"
    fallback_name = f"{shortened_stem}_{digest}{suffix}"
    return ensure_unique_path(target / fallback_name)


def is_probably_too_long_windows_path(path: Path) -> bool:
    return len(str(path)) >= 240


def build_safe_archive_root_name(path: Path) -> str:
    safe_stem = sanitize_archive_path_component(path.stem)
    safe_stem = shorten_archive_component_for_path(safe_stem, is_file=False)
    digest = hashlib.sha1(str(path).encode("utf-8", errors="ignore")).hexdigest()[:10]
    return f"{safe_stem}_{digest}"


def compute_next_retry(now: datetime, base_hours: int, retry_count: int) -> datetime:
    hours = max(1, base_hours) * (2 ** max(0, retry_count - 1))
    return now + timedelta(hours=hours)


def get_latest_attempt(conn: sqlite3.Connection, announcement_id: int, materials_url: str):
    try:
        return conn.execute(
            """
            SELECT status, attempt_at, retry_count, next_retry_at
            FROM downloads
            WHERE announcement_id = ? AND materials_url = ?
            ORDER BY attempt_at DESC, id DESC
            LIMIT 1
            """,
            (announcement_id, materials_url),
        ).fetchone()
    except sqlite3.OperationalError:
        return None


def get_latest_attempt_for_url(conn: sqlite3.Connection, materials_url: str):
    try:
        return conn.execute(
            """
            SELECT status, attempt_at, retry_count, next_retry_at
            FROM downloads
            WHERE materials_url = ?
            ORDER BY attempt_at DESC, id DESC
            LIMIT 1
            """,
            (materials_url,),
        ).fetchone()
    except sqlite3.OperationalError:
        return None


def get_effective_latest_attempt(conn: sqlite3.Connection, announcement_id: int, materials_url: str):
    direct_latest = get_latest_attempt(conn, announcement_id, materials_url)
    url_latest = get_latest_attempt_for_url(conn, materials_url)
    return choose_latest_attempt(direct_latest, url_latest)


def choose_latest_attempt(*attempt_rows):
    best_row = None
    best_attempt_at = ""
    for row in attempt_rows:
        if row is None:
            continue
        attempt_at = str(row["attempt_at"] or "")
        if best_row is None or attempt_at >= best_attempt_at:
            best_row = row
            best_attempt_at = attempt_at
    return best_row


def clear_refresh_state_for_materials_url(
    conn: sqlite3.Connection,
    materials_url: str,
    *,
    current_announcement_id: int | None = None,
) -> int:
    normalized_url = str(materials_url or "").strip()
    if not normalized_url:
        return 0
    rows = conn.execute(
        """
        SELECT a.id
        FROM announcements a
        JOIN monitoring_details d ON d.announcement_id = a.id
        WHERE d.materials_url = ?
          AND IFNULL(a.needs_refresh, 0) = 1
        """,
        (normalized_url,),
    ).fetchall()
    conn.execute(
        """
        UPDATE announcements
        SET needs_refresh = 0,
            refresh_reason = NULL
        WHERE id IN (
            SELECT a.id
            FROM announcements a
            JOIN monitoring_details d ON d.announcement_id = a.id
            WHERE d.materials_url = ?
        )
        """,
        (normalized_url,),
    )
    updated_ids = {int(row[0]) for row in rows}
    if current_announcement_id is not None:
        updated_ids.discard(int(current_announcement_id))
    return len(updated_ids)


def parse_iso_date(value: str | None) -> date | None:
    if not value:
        return None
    match = re.search(r"(\d{4})-(\d{2})-(\d{2})", value)
    if not match:
        return None
    try:
        return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
    except ValueError:
        return None


def parse_iso_datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def request_get(
    session: requests.Session,
    cfg: AppConfig,
    source_url: str,
    timeout_sec: int,
) -> requests.Response:
    verify = should_verify_ssl(source_url, cfg)
    return session.get(source_url, timeout=timeout_sec, stream=True, verify=verify)


def request_get_raw(
    session: requests.Session,
    cfg: AppConfig,
    source_url: str,
    timeout_sec: int,
) -> requests.Response:
    verify = should_verify_ssl(source_url, cfg)
    return session.get(source_url, timeout=timeout_sec, verify=verify)


def should_verify_ssl(url: str, cfg: AppConfig) -> bool:
    if not cfg.http.verify_ssl:
        return False
    host = (urlparse(url).hostname or "").lower()
    insecure_hosts = {item.lower().strip() for item in cfg.http.insecure_domains if item.strip()}
    return host not in insecure_hosts


def insert_download_attempt(
    conn: sqlite3.Connection,
    announcement_id: int,
    materials_url: str,
    attempt_at: str,
    status: str,
    http_status: int | None,
    error_message: str | None,
    saved_path: str | None,
    retry_count: int,
    next_retry_at: str | None,
    bytes_downloaded: int,
    duration_ms: int,
) -> int:
    cursor = conn.execute(
        """
        INSERT INTO downloads (
            announcement_id, materials_url, attempt_at, status, http_status,
            error_message, saved_path, retry_count, next_retry_at, bytes_downloaded, duration_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            announcement_id,
            materials_url,
            attempt_at,
            status,
            http_status,
            error_message,
            saved_path,
            retry_count,
            next_retry_at,
            bytes_downloaded,
            duration_ms,
        ),
    )
    return int(cursor.lastrowid)


def write_files_registry(
    conn: sqlite3.Connection,
    announcement_id: int,
    download_id: int,
    saved_paths: list[str],
    created_at: str,
) -> None:
    for file_path in saved_paths:
        path = Path(file_path)
        file_ext = path.suffix.lower().lstrip(".")
        file_hash = compute_sha256(path)
        if file_hash:
            existing_hash = conn.execute(
                """
                SELECT id
                FROM files
                WHERE announcement_id = ? AND file_hash = ?
                LIMIT 1
                """,
                (announcement_id, file_hash),
            ).fetchone()
            if existing_hash is not None:
                continue
        existing = conn.execute(
            """
            SELECT id
            FROM files
            WHERE announcement_id = ? AND file_path = ?
            LIMIT 1
            """,
            (announcement_id, str(path)),
        ).fetchone()
        if existing is not None:
            continue
        conn.execute(
            """
            INSERT INTO files (
                announcement_id, download_id, file_name, file_path, file_ext, file_hash, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (announcement_id, download_id, path.name, str(path), file_ext, file_hash, created_at),
        )


def compute_sha256(path: Path) -> str | None:
    try:
        sha = hashlib.sha256()
        with path.open("rb") as file:
            for chunk in iter(lambda: file.read(1024 * 1024), b""):
                if not chunk:
                    break
                sha.update(chunk)
        return sha.hexdigest()
    except Exception:
        LOGGER.exception("Failed to compute file hash: %s", path)
        return None


def validate_downloaded_file(
    path: Path,
    *,
    source_url: str,
    content_type: str | None = None,
    content_length_header: str | None = None,
    content_encoding: str | None = None,
) -> None:
    if not path.exists():
        raise DownloadValidationError("missing_file", f"Downloaded file missing: {source_url}")
    file_size = _safe_file_size(path)
    if file_size <= 0:
        safe_unlink(path)
        raise DownloadValidationError("empty_file", f"Downloaded file is empty: {source_url}")
    expected_size = parse_expected_content_length(content_length_header, content_encoding)
    if expected_size is not None and file_size != expected_size:
        safe_unlink(path)
        raise DownloadValidationError(
            "content_length_mismatch",
            f"Incomplete download: expected {expected_size} bytes, got {file_size} bytes for {source_url}"
        )
    if looks_like_html_payload(path, content_type):
        safe_unlink(path)
        raise DownloadValidationError("html_payload", f"Downloaded HTML/error page instead of file: {source_url}")
    suffix = path.suffix.lower()
    if suffix in {".zip", ".docx", ".xlsx"}:
        validate_zip_like_file(path, source_url)
        return
    if suffix == ".pdf":
        validate_pdf_file(path, source_url)


def parse_expected_content_length(content_length_header: str | None, content_encoding: str | None) -> int | None:
    header = str(content_length_header or "").strip()
    encoding = str(content_encoding or "").strip().lower()
    if not header or (encoding and encoding != "identity"):
        return None
    try:
        value = int(header)
    except (TypeError, ValueError):
        return None
    return value if value >= 0 else None


def looks_like_html_payload(path: Path, content_type: str | None) -> bool:
    normalized_content_type = (content_type or "").lower()
    suffix = path.suffix.lower()
    if suffix in {".html", ".htm"}:
        return False
    if "text/html" in normalized_content_type:
        return True
    try:
        prefix = path.read_bytes()[:2048].lstrip().lower()
    except OSError:
        return False
    return prefix.startswith(b"<html") or prefix.startswith(b"<!doctype html") or prefix.startswith(b"<body")


def validate_zip_like_file(path: Path, source_url: str) -> None:
    try:
        with zipfile.ZipFile(path, "r") as zipf:
            broken_member = zipf.testzip()
            if broken_member is not None:
                raise DownloadValidationError("bad_zip", f"Corrupted zip member: {broken_member}")
    except (zipfile.BadZipFile, DownloadValidationError) as exc:
        safe_unlink(path)
        raise DownloadValidationError("bad_zip", f"Invalid zip-like file for {source_url}: {exc}") from exc


def validate_pdf_file(path: Path, source_url: str) -> None:
    try:
        with path.open("rb") as file:
            head = file.read(1024)
            file.seek(max(0, _safe_file_size(path) - 2048))
            tail = file.read(2048)
    except OSError as exc:
        safe_unlink(path)
        raise DownloadValidationError("bad_pdf", f"Failed to inspect PDF for {source_url}: {exc}") from exc
    if not head.startswith(b"%PDF-"):
        safe_unlink(path)
        raise DownloadValidationError("bad_pdf", f"Invalid PDF header for {source_url}")
    if b"%%EOF" not in tail:
        safe_unlink(path)
        raise DownloadValidationError("bad_pdf", f"Incomplete PDF tail for {source_url}")


def safe_unlink(path: Path) -> None:
    try:
        if path.exists():
            path.unlink()
    except OSError:
        pass


def record_validation_metrics(stats: DownloadRunStats, codes: list[str]) -> None:
    for code in codes:
        stats.validation_failures_total += 1
        if code == "empty_file":
            stats.validation_empty_file += 1
        elif code == "content_length_mismatch":
            stats.validation_content_length_mismatch += 1
        elif code == "html_payload":
            stats.validation_html_payload += 1
        elif code == "bad_zip":
            stats.validation_bad_zip += 1
        elif code == "bad_pdf":
            stats.validation_bad_pdf += 1
        else:
            stats.validation_other += 1
