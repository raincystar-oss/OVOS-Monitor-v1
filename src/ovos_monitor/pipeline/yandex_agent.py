from __future__ import annotations

import json
import logging
import time
import sqlite3
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.downloader import (
    DOWNLOAD_PENDING_REFRESH_REASON,
    TERMINAL_DOWNLOAD_STATUSES,
    DownloadValidationError,
    clear_refresh_state_for_materials_url,
    compute_next_retry,
    dedupe_asset_records,
    extract_asset_records,
    extract_if_zip,
    get_effective_latest_attempt,
    insert_download_attempt,
    is_yandex_share_url,
    mark_goal_saved_files,
    parse_iso_datetime,
    validate_downloaded_file,
    write_files_registry,
)
from ovos_monitor.pipeline.queue_priority import get_latest_crawl_started_at
from ovos_monitor.pipeline.storage_paths import resolve_announcement_dir
from ovos_monitor.pipeline.yandex_browser import YandexBrowserSession
from ovos_monitor.pipeline.yandex_selenium import YandexBrowserResult, YandexSeleniumSession

LOGGER = logging.getLogger(__name__)


@dataclass
class YandexAgentAsset:
    url: str
    is_goal: bool
    title: str | None
    material_type: str | None
    source: str | None
    source_page_url: str | None


@dataclass
class YandexAgentCandidate:
    announcement_id: int
    post_url: str
    yandex_assets: list[YandexAgentAsset]


@dataclass
class YandexAgentAssetResult:
    announcement_id: int
    url: str
    status: str
    saved_paths: list[str]
    bytes_downloaded: int
    error_message: str | None
    attempted_at: str
    duration_ms: int
    retry_count: int = 0
    next_retry_at: str | None = None


@dataclass
class YandexAgentRunStats:
    candidates_total: int = 0
    assets_total: int = 0
    success: int = 0
    captcha_blocked: int = 0
    source_unavailable: int = 0
    failed: int = 0
    files_saved: int = 0
    bytes_downloaded: int = 0
    duplicate_announcements_closed: int = 0


def select_yandex_candidates(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    *,
    limit: int | None = None,
    announcement_ids: list[int] | None = None,
    pending_only: bool = True,
    stats: YandexAgentRunStats | None = None,
) -> list[YandexAgentCandidate]:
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
            d.parsed_at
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

    selected: list[YandexAgentCandidate] = []
    requested_ids = set(announcement_ids or [])
    seen_urls: set[str] = set()
    now = datetime.now(UTC)
    for row in rows:
        announcement_id = int(row["announcement_id"])
        if requested_ids and announcement_id not in requested_ids:
            continue

        asset_records = extract_asset_records(row["materials_assets_json"])
        primary_url = str(row["materials_url"] or "").strip()
        if primary_url and not asset_records:
            asset_records = [{"url": primary_url, "is_goal": False}]
        yandex_assets = [
            YandexAgentAsset(
                url=str(asset.get("url") or "").strip(),
                is_goal=bool(asset.get("is_goal")),
                title=_optional_str(asset.get("title")),
                material_type=_optional_str(asset.get("material_type")),
                source=_optional_str(asset.get("source")),
                source_page_url=_optional_str(asset.get("source_page_url")),
            )
            for asset in dedupe_asset_records(asset_records)
            if is_yandex_share_url(str(asset.get("url") or "").strip())
        ]
        if not yandex_assets:
            continue

        if pending_only and _all_assets_successful(conn, announcement_id, yandex_assets):
            for asset in yandex_assets:
                closed_count = clear_refresh_state_for_materials_url(
                    conn,
                    asset.url,
                    current_announcement_id=announcement_id,
                )
                if stats is not None:
                    stats.duplicate_announcements_closed += closed_count
            continue

        filtered_assets: list[YandexAgentAsset] = []
        for asset in yandex_assets:
            if asset.url in seen_urls:
                continue
            if pending_only and _asset_is_in_retry_backoff(conn, announcement_id, asset, cfg, now):
                continue
            filtered_assets.append(asset)
            seen_urls.add(asset.url)
        if not filtered_assets:
            continue

        selected.append(
            YandexAgentCandidate(
                announcement_id=announcement_id,
                post_url=str(row["post_url"] or "").strip(),
                yandex_assets=filtered_assets,
            )
        )
        if limit is not None and len(selected) >= limit:
            break
    return selected


def run_yandex_agent(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    *,
    limit: int | None = None,
    pending_only: bool = True,
    announcement_ids: list[int] | None = None,
    results_path: str | Path | None = None,
    browser_session: YandexBrowserSession | YandexSeleniumSession | None = None,
) -> YandexAgentRunStats:
    stats = YandexAgentRunStats()
    candidates = select_yandex_candidates(
        conn,
        cfg,
        limit=limit,
        announcement_ids=announcement_ids,
        pending_only=pending_only,
        stats=stats,
    )
    stats.candidates_total = len(candidates)
    if not candidates:
        return stats

    output_path = Path(results_path or "data/logs/yandex_agent_results.jsonl")
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("a", encoding="utf-8") as stream:
        for candidate in candidates:
            for asset in candidate.yandex_assets:
                stats.assets_total += 1
                session = browser_session
                owns_session = session is None
                try:
                    if session is None:
                        session = open_yandex_asset_session(cfg)
                    result = _download_asset(conn, candidate, asset, session, cfg)
                finally:
                    if owns_session and session is not None:
                        session.close()
                stats.duplicate_announcements_closed += persist_yandex_agent_result(conn, result)
                _update_stats(stats, result)
                stream.write(json.dumps(asdict(result), ensure_ascii=False) + "\n")
                stream.flush()
                conn.commit()
    return stats


def open_yandex_asset_session(cfg: AppConfig) -> YandexBrowserSession | YandexSeleniumSession:
    cdp_endpoint_url = str(cfg.download.yandex_browser_cdp_url or "").strip() or None
    if cdp_endpoint_url:
        session = YandexSeleniumSession(
            debugger_address=cdp_endpoint_url.replace("http://", "").replace("https://", ""),
            browser_family=cfg.download.yandex_browser_family,
            timeout_sec=cfg.download.yandex_browser_timeout_sec,
        )
    else:
        session = YandexBrowserSession(
            profile_dir=Path(cfg.download.yandex_browser_profile_dir),
            headed=cfg.download.yandex_browser_headed,
            timeout_sec=cfg.download.yandex_browser_timeout_sec,
            cdp_endpoint_url=None,
        )
    session.open()
    return session


def _download_asset(
    conn: sqlite3.Connection,
    candidate: YandexAgentCandidate,
    asset: YandexAgentAsset,
    session: YandexBrowserSession | YandexSeleniumSession,
    cfg: AppConfig,
) -> YandexAgentAssetResult:
    started_at = time.perf_counter()
    attempted_at = datetime.now(UTC).isoformat()
    latest = get_effective_latest_attempt(conn, candidate.announcement_id, asset.url)
    prev_retry_count = int(latest["retry_count"] or 0) if latest else 0
    target_dir = resolve_announcement_dir(cfg.paths.root_download_dir, candidate.announcement_id)
    browser_result = None
    final_saved_paths: list[str] = []
    validation_error: DownloadValidationError | None = None
    attempts_total = max(1, int(cfg.download.yandex_ui_retry_attempts or 0) + 1)
    for attempt_idx in range(attempts_total):
        browser_result = session.download_share(asset.url, target_dir)
        if browser_result.success:
            finalized_paths, validation_error = _finalize_saved_paths(
                browser_result.saved_paths,
                candidate,
                asset,
                cfg,
            )
            if finalized_paths:
                final_saved_paths = finalized_paths
                browser_result = YandexBrowserResult(
                    success=True,
                    saved_paths=final_saved_paths,
                    error_message=None,
                    captcha_detected=False,
                )
                break
            error_message = (
                f"Downloaded file validation failed: {validation_error}"
                if validation_error is not None
                else "Downloaded file validation failed"
            )
            LOGGER.warning(
                "Yandex downloaded file validation failed announcement_id=%s url=%s attempt=%s/%s error=%s",
                candidate.announcement_id,
                asset.url,
                attempt_idx + 1,
                attempts_total,
                error_message,
            )
            browser_result = YandexBrowserResult(
                success=False,
                saved_paths=[],
                error_message=error_message,
                captcha_detected=False,
            )
        if not should_retry_yandex_ui_failure(browser_result):
            break
        if attempt_idx + 1 < attempts_total:
            time.sleep(min(2.0, 0.5 * (attempt_idx + 1)))
    if browser_result is None:
        browser_result = YandexBrowserResult(
            success=False,
            saved_paths=[],
            error_message="Yandex browser returned no result",
            captcha_detected=False,
        )
    if not browser_result.success:
        error_message = browser_result.error_message or ""
        if browser_result.captcha_detected:
            status = "captcha_blocked"
        elif "blocked or unavailable" in error_message.lower():
            status = "source_unavailable"
        else:
            status = "failed"
        retry_count = prev_retry_count + 1 if status == "captcha_blocked" else prev_retry_count
        next_retry_at = (
            compute_next_retry(datetime.now(UTC), cfg.download.yandex_retry_base_hours, retry_count).isoformat()
            if status == "captcha_blocked"
            else None
        )
        return YandexAgentAssetResult(
            announcement_id=candidate.announcement_id,
            url=asset.url,
            status=status,
            saved_paths=[],
            bytes_downloaded=0,
            error_message=browser_result.error_message,
            attempted_at=attempted_at,
            duration_ms=int((time.perf_counter() - started_at) * 1000),
            retry_count=retry_count,
            next_retry_at=next_retry_at,
        )

    saved_paths = final_saved_paths or browser_result.saved_paths
    bytes_downloaded = sum(_safe_file_size(Path(path)) for path in saved_paths)
    return YandexAgentAssetResult(
        announcement_id=candidate.announcement_id,
        url=asset.url,
        status="success",
        saved_paths=saved_paths,
        bytes_downloaded=bytes_downloaded,
        error_message=None,
        attempted_at=attempted_at,
        duration_ms=int((time.perf_counter() - started_at) * 1000),
        retry_count=prev_retry_count,
        next_retry_at=None,
    )


def _finalize_saved_paths(
    saved_paths: list[str],
    candidate: YandexAgentCandidate,
    asset: YandexAgentAsset,
    cfg: AppConfig,
) -> tuple[list[str], DownloadValidationError | None]:
    asset_record = {
        "url": asset.url,
        "is_goal": asset.is_goal,
        "title": asset.title,
        "material_type": asset.material_type,
        "source": asset.source,
        "source_page_url": asset.source_page_url,
    }
    goal_paths = mark_goal_saved_files(saved_paths, asset_record)
    valid_paths: list[str] = []
    first_error: DownloadValidationError | None = None
    for saved_path in goal_paths:
        try:
            validate_downloaded_file(Path(saved_path), source_url=asset.url)
            extract_if_zip(
                Path(saved_path),
                cfg.paths.extracted_dir,
                candidate.announcement_id,
                asset_record,
            )
            valid_paths.append(saved_path)
        except DownloadValidationError as exc:
            if first_error is None:
                first_error = exc
    return valid_paths, first_error


def persist_yandex_agent_result(conn: sqlite3.Connection, result: YandexAgentAssetResult) -> int:
    download_id = insert_download_attempt(
        conn=conn,
        announcement_id=result.announcement_id,
        materials_url=result.url,
        attempt_at=result.attempted_at,
        status=result.status,
        http_status=None,
        error_message=result.error_message,
        saved_path="; ".join(result.saved_paths) if result.saved_paths else None,
        retry_count=result.retry_count,
        next_retry_at=result.next_retry_at,
        bytes_downloaded=result.bytes_downloaded,
        duration_ms=result.duration_ms,
    )
    if result.saved_paths:
        write_files_registry(
            conn,
            result.announcement_id,
            download_id,
            result.saved_paths,
            result.attempted_at,
        )
    if result.status in TERMINAL_DOWNLOAD_STATUSES:
        return clear_refresh_state_for_materials_url(
            conn,
            result.url,
            current_announcement_id=result.announcement_id,
        )
    return 0


def _all_assets_successful(
    conn: sqlite3.Connection,
    announcement_id: int,
    assets: list[YandexAgentAsset],
) -> bool:
    for asset in assets:
        row = get_effective_latest_attempt(conn, announcement_id, asset.url)
        latest_status = str(row["status"] or "").lower() if row is not None else ""
        if latest_status not in TERMINAL_DOWNLOAD_STATUSES:
            return False
    return True


def _asset_is_in_retry_backoff(
    conn: sqlite3.Connection,
    announcement_id: int,
    asset: YandexAgentAsset,
    cfg: AppConfig,
    now: datetime,
) -> bool:
    latest = get_effective_latest_attempt(conn, announcement_id, asset.url)
    if latest is None:
        return False
    latest_status = str(latest["status"] or "").lower()
    if latest_status in TERMINAL_DOWNLOAD_STATUSES:
        return True
    if latest_status != "captcha_blocked":
        return False
    next_retry_at = parse_iso_datetime(latest["next_retry_at"])
    if next_retry_at is not None:
        return now < next_retry_at
    retry_count = int(latest["retry_count"] or 0) + 1
    computed_retry_at = compute_next_retry(now, cfg.download.yandex_retry_base_hours, retry_count)
    return now < computed_retry_at


def _update_stats(stats: YandexAgentRunStats, result: YandexAgentAssetResult) -> None:
    if result.status == "success":
        stats.success += 1
        stats.files_saved += len(result.saved_paths)
        stats.bytes_downloaded += result.bytes_downloaded
        return
    if result.status == "source_unavailable":
        stats.source_unavailable += 1
        return
    if result.status == "captcha_blocked":
        stats.captcha_blocked += 1
        return
    stats.failed += 1


def should_retry_yandex_ui_failure(result: YandexBrowserResult) -> bool:
    if result.success or result.captcha_detected:
        return False
    error_text = str(result.error_message or "").lower()
    return any(
        token in error_text
        for token in (
            "download did not start",
            "download control not found",
            "downloaded file validation failed",
        )
    )


def _safe_file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except Exception:
        return 0


def _optional_str(value: object) -> str | None:
    text = str(value or "").strip()
    return text or None
