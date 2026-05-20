from __future__ import annotations

import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import requests

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.detail_parser import DOWNLOAD_PENDING_REFRESH_REASON
from ovos_monitor.pipeline.queue_priority import get_latest_crawl_started_at

RECENT_UNRESOLVED_LOOKBACK_DAYS = 120
RECENT_UNRESOLVED_GRACE_DAYS = 30


@dataclass
class Snippet:
    file_id: int
    announcement_id: int
    file_name: str
    file_path: str
    excerpt: str
    score: float
    post_url: str | None
    materials_url: str | None


def get_dashboard_status(conn: sqlite3.Connection) -> dict:
    manual_url_needed = get_manual_url_needed(conn, limit=100)
    counts = {
        "announcements_total": scalar(conn, "SELECT COUNT(*) FROM announcements"),
        "announcements_included": scalar(conn, "SELECT COUNT(*) FROM announcements WHERE include_flag = 1"),
        "details_total": scalar(conn, "SELECT COUNT(*) FROM monitoring_details"),
        "downloads_total": scalar(conn, "SELECT COUNT(*) FROM downloads"),
        "downloads_success": scalar(conn, "SELECT COUNT(*) FROM downloads WHERE status = 'success'"),
        "downloads_pending": scalar(conn, "SELECT COUNT(*) FROM downloads WHERE status = 'pending'"),
        "files_total": scalar(conn, "SELECT COUNT(*) FROM files"),
        "files_kept": scalar(conn, "SELECT COUNT(*) FROM files WHERE exclude_flag = 0"),
        "files_excluded": scalar(conn, "SELECT COUNT(*) FROM files WHERE exclude_flag = 1"),
        "files_indexed": scalar(conn, "SELECT COUNT(*) FROM files WHERE indexed_flag = 1"),
        "manual_url_needed": manual_url_needed["fresh_count"],
        "manual_url_recent": manual_url_needed["recent_count"],
        "material_identity_mismatch": manual_url_needed["material_mismatch_count"],
    }
    recent_runs = conn.execute(
        """
        SELECT run_id, started_at, finished_at, status, metrics_json
        FROM pipeline_runs
        ORDER BY id DESC
        LIMIT 15
        """
    ).fetchall()
    crawl_runs = conn.execute(
        """
        SELECT run_id, started_at, finished_at, status, metrics_json
        FROM pipeline_runs
        ORDER BY id DESC
        LIMIT 200
        """
    ).fetchall()
    recent_download_errors = conn.execute(
        """
        SELECT announcement_id, materials_url, error_message, attempt_at, retry_count, next_retry_at
        FROM downloads
        WHERE error_message IS NOT NULL AND TRIM(error_message) <> ''
        ORDER BY id DESC
        LIMIT 20
        """
    ).fetchall()
    recent_run_dicts = [dict(row) for row in recent_runs]
    return {
        "counts": counts,
        "latest_crawl_summary": build_latest_crawl_summary([dict(row) for row in crawl_runs]),
        "latest_download_summary": build_latest_download_summary(recent_run_dicts),
        "manual_url_needed": manual_url_needed,
        "recent_runs": recent_run_dicts,
        "recent_download_errors": [dict(row) for row in recent_download_errors],
    }


def get_manual_url_needed(conn: sqlite3.Connection, limit: int = 100) -> dict:
    latest_crawl_started_at = get_latest_crawl_started_at(conn) or ""
    rows = conn.execute(
        """
        SELECT
            a.id AS announcement_id,
            a.title,
            a.region,
            a.customer,
            a.post_url,
            a.published_at,
            a.first_seen_at,
            a.last_changed_at,
            a.last_seen_at,
            md.access_open_date,
            md.access_deadline,
            md.materials_published_at,
            md.materials_deadline,
            md.materials_discovery_status,
            md.materials_discovery_type,
            md.manual_review_status,
            md.manual_reviewed_at,
            md.manual_review_comment,
            md.material_identity_status,
            md.material_identity_score,
            md.material_identity_expected_title,
            md.material_identity_detected_title,
            md.material_identity_reason,
            md.materials_url_candidate_1,
            md.materials_url_candidate_2,
            md.materials_url_candidate_3,
            md.materials_candidate_source_1,
            md.materials_candidate_source_2,
            md.materials_candidate_source_3,
            md.materials_candidate_reason_1,
            md.materials_candidate_reason_2,
            md.materials_candidate_reason_3
        FROM announcements a
        JOIN monitoring_details md ON md.announcement_id = a.id
        WHERE a.include_flag = 1
          AND (
              md.materials_url IS NULL OR TRIM(md.materials_url) = ''
              OR md.material_identity_status = 'mismatch'
          )
        ORDER BY COALESCE(a.last_changed_at, '') DESC, COALESCE(a.last_seen_at, '') DESC, a.id DESC
        LIMIT ?
        """,
        (max(limit * 20, 2000),),
    ).fetchall()
    all_rows = [normalize_manual_queue_row(dict(row), latest_crawl_started_at) for row in rows]
    fresh_rows = [
        row
        for row in all_rows
        if row["queue_type"] == "fresh"
        and row["manual_review_status"] != "not_found"
    ][:limit]
    recent_rows = [
        row
        for row in all_rows
        if row["queue_type"] == "recent"
        and row["manual_review_status"] != "not_found"
    ][:limit]
    material_mismatch_rows = [
        row
        for row in all_rows
        if row.get("material_identity_status") == "mismatch"
        and row["manual_review_status"] != "not_found"
    ][:limit]
    return {
        "latest_crawl_started_at": latest_crawl_started_at,
        "fresh_count": len(fresh_rows),
        "recent_count": len(recent_rows),
        "material_mismatch_count": len(material_mismatch_rows),
        "fresh_rows": fresh_rows,
        "recent_rows": recent_rows,
        "material_mismatch_rows": material_mismatch_rows,
    }


def save_manual_materials_url(conn: sqlite3.Connection, announcement_id: int, materials_url: str) -> dict:
    normalized_url = str(materials_url or "").strip()
    if not normalized_url:
        raise ValueError("materials_url is required")
    row = conn.execute(
        """
        SELECT announcement_id
        FROM monitoring_details
        WHERE announcement_id = ?
        """,
        (announcement_id,),
    ).fetchone()
    if row is None:
        raise ValueError(f"announcement_id={announcement_id} has no monitoring_details row")
    conn.execute(
        """
        UPDATE monitoring_details
        SET
            materials_url = ?,
            materials_discovery_status = 'confirmed',
            materials_discovery_type = COALESCE(materials_discovery_type, 'manual'),
            material_identity_status = NULL,
            material_identity_score = NULL,
            material_identity_expected_title = NULL,
            material_identity_detected_title = NULL,
            material_identity_reason = NULL,
            material_identity_checked_at = NULL,
            manual_review_status = 'resolved',
            manual_reviewed_at = ?,
            manual_review_comment = NULL,
            materials_url_candidate_1 = COALESCE(materials_url_candidate_1, ?),
            materials_candidate_source_1 = CASE
                WHEN materials_candidate_source_1 IS NULL OR TRIM(materials_candidate_source_1) = '' THEN 'manual_input'
                ELSE materials_candidate_source_1
            END,
            materials_candidate_reason_1 = CASE
                WHEN materials_candidate_reason_1 IS NULL OR TRIM(materials_candidate_reason_1) = '' THEN 'manual_url_input'
                ELSE materials_candidate_reason_1
            END
        WHERE announcement_id = ?
        """,
        (normalized_url, utcnow_isoformat(), normalized_url, announcement_id),
    )
    conn.execute(
        """
        UPDATE announcements
        SET needs_refresh = 1,
            refresh_reason = ?
        WHERE id = ?
        """,
        (DOWNLOAD_PENDING_REFRESH_REASON, announcement_id),
    )
    conn.commit()
    return {
        "announcement_id": announcement_id,
        "materials_url": normalized_url,
        "refresh_reason": DOWNLOAD_PENDING_REFRESH_REASON,
        "status": "queued_for_download",
    }


def mark_manual_materials_not_found(
    conn: sqlite3.Connection,
    announcement_id: int,
    comment: str | None = None,
) -> dict:
    normalized_comment = str(comment or "").strip() or None
    row = conn.execute(
        """
        SELECT announcement_id
        FROM monitoring_details
        WHERE announcement_id = ?
        """,
        (announcement_id,),
    ).fetchone()
    if row is None:
        raise ValueError(f"announcement_id={announcement_id} has no monitoring_details row")
    reviewed_at = utcnow_isoformat()
    conn.execute(
        """
        UPDATE monitoring_details
        SET
            manual_review_status = 'not_found',
            manual_reviewed_at = ?,
            manual_review_comment = ?,
            materials_discovery_type = COALESCE(materials_discovery_type, 'manual_review')
        WHERE announcement_id = ?
        """,
        (reviewed_at, normalized_comment, announcement_id),
    )
    conn.commit()
    return {
        "announcement_id": announcement_id,
        "manual_review_status": "not_found",
        "manual_reviewed_at": reviewed_at,
        "manual_review_comment": normalized_comment,
        "status": "manual_review_saved",
    }


def normalize_manual_queue_row(row: dict, latest_crawl_started_at: str) -> dict:
    if row.get("material_identity_status") == "mismatch":
        row["action_required"] = "material_mismatch"
    else:
        row["action_required"] = "manual_url_needed"
    row["queue_type"] = classify_manual_queue_row(row, latest_crawl_started_at)
    row["effective_deadline_with_grace"] = compute_effective_deadline_with_grace(row)
    return row


def classify_manual_queue_row(row: dict, latest_crawl_started_at: str) -> str | None:
    if latest_crawl_started_at and str(row.get("last_changed_at") or "").strip() >= latest_crawl_started_at:
        return "fresh"
    if is_recent_unresolved_row(row):
        return "recent"
    return None


def is_recent_unresolved_row(row: dict) -> bool:
    now = datetime.now(UTC)
    deadline_with_grace = compute_effective_deadline_with_grace(row)
    if deadline_with_grace is not None:
        return deadline_with_grace >= now
    fallback_dates = (
        row.get("materials_published_at"),
        row.get("access_open_date"),
        row.get("published_at"),
        row.get("last_changed_at"),
        row.get("last_seen_at"),
        row.get("first_seen_at"),
    )
    threshold = now - timedelta(days=RECENT_UNRESOLVED_LOOKBACK_DAYS)
    for value in fallback_dates:
        parsed = parse_isoish_datetime(value)
        if parsed is not None and parsed >= threshold:
            return True
    return False


def compute_effective_deadline_with_grace(row: dict) -> datetime | None:
    deadline = parse_isoish_datetime(row.get("materials_deadline")) or parse_isoish_datetime(row.get("access_deadline"))
    if deadline is None:
        return None
    return deadline + timedelta(days=RECENT_UNRESOLVED_GRACE_DAYS)


def parse_isoish_datetime(value: str | None) -> datetime | None:
    cleaned = str(value or "").strip()
    if not cleaned:
        return None
    try:
        if len(cleaned) == 10 and cleaned.count("-") == 2:
            parsed = datetime.fromisoformat(f"{cleaned}T00:00:00+00:00")
        else:
            parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def utcnow_isoformat() -> str:
    return datetime.now(UTC).isoformat()


def build_latest_crawl_summary(recent_runs: list[dict]) -> dict | None:
    for row in recent_runs:
        metrics = parse_metrics_json(row.get("metrics_json"))
        if not has_crawl_metrics(metrics):
            continue
        crawl_mode = detect_crawl_mode(metrics)
        summary = {
            "run_id": row.get("run_id"),
            "started_at": row.get("started_at"),
            "finished_at": row.get("finished_at"),
            "status": row.get("status"),
            "crawl_mode": crawl_mode,
            "pages_scanned": int(metrics.get("crawl_pages_scanned", 0) or 0),
            "new": int(metrics.get("crawl_new", 0) or 0),
            "updated": int(metrics.get("crawl_updated", 0) or 0),
            "unchanged": int(metrics.get("crawl_unchanged", 0) or 0),
            "known_only_pages": int(metrics.get("crawl_known_only_pages", 0) or 0),
            "early_stop_triggered": bool(int(metrics.get("crawl_early_stop_triggered", 0) or 0)),
        }
        summary["comment"] = build_crawl_summary_comment(summary)
        return summary
    return None


def build_latest_download_summary(recent_runs: list[dict]) -> dict | None:
    for row in recent_runs:
        metrics = parse_metrics_json(row.get("metrics_json"))
        if not has_download_metrics(metrics):
            continue
        summary = {
            "run_id": row.get("run_id"),
            "started_at": row.get("started_at"),
            "finished_at": row.get("finished_at"),
            "status": row.get("status"),
            "candidates": int(metrics.get("download_candidates_total", 0) or 0),
            "attempts": int(metrics.get("download_attempts", 0) or 0),
            "success": int(metrics.get("download_success", 0) or 0),
            "pending": int(metrics.get("download_pending", 0) or 0),
            "source_unavailable": int(metrics.get("download_source_unavailable", 0) or 0),
            "failed": int(metrics.get("download_failed", 0) or 0),
            "files_saved": int(metrics.get("download_files_saved", 0) or 0),
            "duplicates_closed": int(metrics.get("download_duplicate_announcements_closed", 0) or 0),
        }
        summary["comment"] = build_download_summary_comment(summary)
        return summary
    return None


def parse_metrics_json(payload: str | None) -> dict:
    if not payload:
        return {}
    try:
        data = json.loads(payload)
    except (TypeError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def has_crawl_metrics(metrics: dict) -> bool:
    return any(
        key in metrics
        for key in (
            "crawl_pages_scanned",
            "crawl_new",
            "crawl_updated",
            "crawl_unchanged",
            "crawl_mode_incremental",
            "crawl_mode_full",
        )
    )


def has_download_metrics(metrics: dict) -> bool:
    return any(
        key in metrics
        for key in (
            "download_candidates_total",
            "download_attempts",
            "download_success",
            "download_pending",
            "download_source_unavailable",
            "download_failed",
            "download_duplicate_announcements_closed",
        )
    )


def detect_crawl_mode(metrics: dict) -> str:
    if int(metrics.get("crawl_mode_incremental", 0) or 0) > 0:
        return "incremental"
    if int(metrics.get("crawl_mode_full", 0) or 0) > 0:
        return "full"
    return "unknown"


def build_crawl_summary_comment(summary: dict) -> str:
    mode = summary.get("crawl_mode") or "unknown"
    pages = int(summary.get("pages_scanned", 0) or 0)
    new = int(summary.get("new", 0) or 0)
    updated = int(summary.get("updated", 0) or 0)
    unchanged = int(summary.get("unchanged", 0) or 0)
    if summary.get("early_stop_triggered"):
        return (
            f"M1 {mode}: scanned={pages}, new={new}, updated={updated}, "
            f"unchanged={unchanged}; stopped on known-only pages."
        )
    return (
        f"M1 {mode}: scanned={pages}, new={new}, updated={updated}, "
        f"unchanged={unchanged}."
    )


def build_download_summary_comment(summary: dict) -> str:
    return (
        f"M5/M6: candidates={int(summary.get('candidates', 0) or 0)}, "
        f"attempts={int(summary.get('attempts', 0) or 0)}, "
        f"success={int(summary.get('success', 0) or 0)}, "
        f"pending={int(summary.get('pending', 0) or 0)}, "
        f"duplicates_closed={int(summary.get('duplicates_closed', 0) or 0)}."
    )


def ask_question(conn: sqlite3.Connection, cfg: AppConfig, question: str, top_k: int = 5) -> dict:
    snippets = retrieve_snippets(conn, question=question, top_k=top_k)
    if not snippets:
        return {"answer": "Релевантные фрагменты не найдены.", "sources": []}

    answer = synthesize_answer_with_ollama(cfg, question, snippets)
    if answer is None:
        answer = build_extractive_answer(question, snippets)
    return {
        "answer": answer,
        "sources": [
            {
                "file_id": s.file_id,
                "announcement_id": s.announcement_id,
                "file_name": s.file_name,
                "file_path": s.file_path,
                "post_url": s.post_url,
                "materials_url": s.materials_url,
                "score": s.score,
                "excerpt": s.excerpt[:320],
            }
            for s in snippets
        ],
    }


def summarize_projects(conn: sqlite3.Connection, cfg: AppConfig, limit: int = 20) -> dict:
    rows = conn.execute(
        """
        SELECT
            a.id AS announcement_id,
            a.title,
            a.region,
            a.customer,
            a.post_url,
            COUNT(f.id) AS files_count,
            SUM(CASE WHEN f.exclude_flag = 0 THEN 1 ELSE 0 END) AS relevant_files,
            SUM(CASE WHEN f.indexed_flag = 1 THEN 1 ELSE 0 END) AS indexed_files
        FROM announcements a
        LEFT JOIN files f ON f.announcement_id = a.id
        WHERE a.include_flag = 1
        GROUP BY a.id, a.title, a.region, a.customer, a.post_url
        ORDER BY relevant_files DESC, files_count DESC, a.id DESC
        LIMIT ?
        """,
        (limit,),
    ).fetchall()
    projects = [dict(row) for row in rows]
    prompt = build_project_summary_prompt(projects)
    summary = summarize_with_ollama(cfg, prompt)
    return {
        "summary": summary or build_project_summary_fallback(projects),
        "projects": projects,
    }


def retrieve_snippets(conn: sqlite3.Connection, question: str, top_k: int) -> list[Snippet]:
    question_tokens = tokenize(question)
    rows = conn.execute(
        """
        SELECT
            f.id AS file_id,
            f.announcement_id,
            f.file_name,
            f.file_path,
            f.extracted_path,
            a.post_url,
            d.materials_url
        FROM files f
        LEFT JOIN announcements a ON a.id = f.announcement_id
        LEFT JOIN monitoring_details d ON d.announcement_id = f.announcement_id
        WHERE f.exclude_flag = 0 AND f.extracted_path IS NOT NULL
        ORDER BY f.score DESC, f.id DESC
        LIMIT 300
        """
    ).fetchall()
    scored: list[Snippet] = []
    for row in rows:
        extracted = Path(row["extracted_path"])
        if not extracted.exists():
            continue
        text = extracted.read_text(encoding="utf-8", errors="ignore")
        score, excerpt = score_text_for_question(text, question_tokens)
        if score <= 0:
            continue
        scored.append(
            Snippet(
                file_id=int(row["file_id"]),
                announcement_id=int(row["announcement_id"]),
                file_name=row["file_name"] or "",
                file_path=row["file_path"] or "",
                excerpt=excerpt,
                score=score,
                post_url=row["post_url"],
                materials_url=row["materials_url"],
            )
        )
    scored.sort(key=lambda s: s.score, reverse=True)
    return scored[: max(1, top_k)]


def score_text_for_question(text: str, tokens: list[str]) -> tuple[float, str]:
    if not text:
        return 0.0, ""
    lower = text.lower()
    score = 0.0
    for token in tokens:
        hits = lower.count(token)
        if hits:
            score += min(5, hits)
    if score <= 0:
        return 0.0, ""
    excerpt = extract_best_excerpt(text, tokens)
    return score, excerpt


def extract_best_excerpt(text: str, tokens: list[str], window: int = 700) -> str:
    lower = text.lower()
    positions = [lower.find(token) for token in tokens if token in lower]
    if not positions:
        return text[:window]
    pos = min(positions)
    start = max(0, pos - int(window * 0.3))
    end = min(len(text), start + window)
    return text[start:end].strip()


def tokenize(text: str) -> list[str]:
    raw = re.findall(r"[a-zA-Zа-яА-Я0-9]{3,}", text.lower())
    stop = {"что", "как", "для", "при", "это", "или", "есть", "где", "когда", "какой", "какие"}
    return [token for token in raw if token not in stop]


def synthesize_answer_with_ollama(cfg: AppConfig, question: str, snippets: list[Snippet]) -> str | None:
    context = "\n\n".join(
        f"[{idx + 1}] file={s.file_name} announcement={s.announcement_id}\n{s.excerpt}"
        for idx, s in enumerate(snippets)
    )[:12000]
    prompt = (
        "Ответь кратко по контексту. Если данных недостаточно, так и напиши.\n"
        "Добавь ссылки на источники в формате [1], [2].\n\n"
        f"Вопрос: {question}\n\nКонтекст:\n{context}"
    )
    try:
        return ollama_text(
            base_url=cfg.ollama.url,
            model=cfg.ollama.chat_model,
            prompt=prompt,
            timeout=max(10, cfg.document_rules.llm_timeout_sec),
        )
    except Exception:
        return None


def build_extractive_answer(question: str, snippets: list[Snippet]) -> str:
    lines = [f"Вопрос: {question}", "", "Найденные релевантные фрагменты:"]
    for idx, s in enumerate(snippets, start=1):
        lines.append(f"[{idx}] {s.file_name}: {s.excerpt[:280]}")
    return "\n".join(lines)


def summarize_with_ollama(cfg: AppConfig, prompt: str) -> str | None:
    try:
        return ollama_text(
            base_url=cfg.ollama.url,
            model=cfg.ollama.chat_model,
            prompt=prompt,
            timeout=max(10, cfg.document_rules.llm_timeout_sec),
        )
    except Exception:
        return None


def build_project_summary_prompt(projects: list[dict]) -> str:
    payload = json.dumps(projects[:20], ensure_ascii=False, indent=2)
    return (
        "Сделай краткий обзор проектов по данным JSON. "
        "Отметь топ-риски/приоритеты и проекты с наибольшей релевантностью.\n\n"
        f"{payload}"
    )


def build_project_summary_fallback(projects: list[dict]) -> str:
    if not projects:
        return "Нет проектов для обзора."
    lines = ["Краткий обзор (fallback):"]
    for item in projects[:10]:
        lines.append(
            f"- {item.get('title')} | регион={item.get('region')} | "
            f"relevant_files={item.get('relevant_files')} | indexed_files={item.get('indexed_files')}"
        )
    return "\n".join(lines)


def scalar(conn: sqlite3.Connection, query: str) -> int:
    return int(conn.execute(query).fetchone()[0])


def ollama_text(base_url: str, model: str, prompt: str, timeout: int) -> str | None:
    generate_resp = requests.post(
        f"{base_url.rstrip('/')}/api/generate",
        json={"model": model, "prompt": prompt, "stream": False},
        timeout=timeout,
    )
    if generate_resp.status_code < 400:
        data = generate_resp.json()
        text = (data.get("response") or "").strip()
        return text or None

    chat_resp = requests.post(
        f"{base_url.rstrip('/')}/api/chat",
        json={"model": model, "messages": [{"role": "user", "content": prompt}], "stream": False},
        timeout=timeout,
    )
    if chat_resp.status_code < 400:
        data = chat_resp.json()
        message = data.get("message") if isinstance(data, dict) else {}
        if isinstance(message, dict):
            text = (message.get("content") or "").strip()
            return text or None
    return None
