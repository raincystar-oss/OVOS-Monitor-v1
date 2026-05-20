from __future__ import annotations

import sqlite3
from dataclasses import dataclass
import re


@dataclass
class AnnouncementForUpsert:
    source_name: str
    post_url: str
    title: str
    published_at: str | None
    region: str | None
    customer: str | None


@dataclass
class ExistingAnnouncement:
    id: int | None
    post_url: str
    title: str
    published_at: str | None
    region: str | None
    customer: str | None
    logical_key: str | None


@dataclass
class AnnouncementIndex:
    by_post_url: dict[str, ExistingAnnouncement]
    by_logical_key: dict[str, ExistingAnnouncement]


def _norm(value: str | None) -> str:
    return (value or "").strip()


def _norm_key_part(value: str | None) -> str:
    text = re.sub(r"\s+", " ", (value or "").strip().lower())
    return text


def build_logical_key(title: str | None, customer: str | None, region: str | None) -> str | None:
    title_part = _norm_key_part(title)
    customer_part = _norm_key_part(customer)
    region_part = _norm_key_part(region)
    if not (title_part and customer_part and region_part):
        return None
    return "|".join([customer_part, title_part, region_part])


def load_announcement_index(conn: sqlite3.Connection) -> AnnouncementIndex:
    rows = conn.execute(
        """
        SELECT id, post_url, title, published_at, region, customer, logical_key
        FROM announcements
        """
    ).fetchall()
    by_post_url: dict[str, ExistingAnnouncement] = {}
    by_logical_key: dict[str, ExistingAnnouncement] = {}
    for row in rows:
        existing = _existing_from_row(row)
        if existing.post_url:
            by_post_url[existing.post_url] = existing
        if existing.logical_key:
            by_logical_key[existing.logical_key] = existing
    return AnnouncementIndex(by_post_url=by_post_url, by_logical_key=by_logical_key)


def preview_announcement_state(index: AnnouncementIndex, item: AnnouncementForUpsert) -> str:
    existing = find_existing_announcement(index, item)
    return classify_announcement_state(existing, item)


def remember_announcement(index: AnnouncementIndex, item: AnnouncementForUpsert) -> None:
    logical_key = build_logical_key(item.title, item.customer, item.region)
    existing = ExistingAnnouncement(
        id=None,
        post_url=item.post_url,
        title=item.title,
        published_at=item.published_at,
        region=item.region,
        customer=item.customer,
        logical_key=logical_key,
    )
    if existing.post_url:
        index.by_post_url[existing.post_url] = existing
    if existing.logical_key:
        index.by_logical_key[existing.logical_key] = existing


def find_existing_announcement(
    index: AnnouncementIndex,
    item: AnnouncementForUpsert,
) -> ExistingAnnouncement | None:
    logical_key = build_logical_key(item.title, item.customer, item.region)
    if logical_key:
        existing = index.by_logical_key.get(logical_key)
        if existing is not None:
            return existing
    return index.by_post_url.get(item.post_url)


def classify_announcement_state(
    existing: ExistingAnnouncement | None,
    item: AnnouncementForUpsert,
) -> str:
    if existing is None:
        return "new"
    changed = any(
        [
            _norm(existing.title) != _norm(item.title),
            _norm(existing.published_at) != _norm(item.published_at),
            _norm(existing.region) != _norm(item.region),
            _norm(existing.customer) != _norm(item.customer),
        ]
    )
    post_url_changed = _norm(existing.post_url) != _norm(item.post_url)
    return "updated" if (changed or post_url_changed) else "unchanged"


def determine_refresh_reason(
    existing: ExistingAnnouncement | None,
    item: AnnouncementForUpsert,
) -> str | None:
    if existing is None:
        return None
    if _norm(existing.post_url) != _norm(item.post_url):
        return "duplicate_logical_key_new_post_url"
    changed = any(
        [
            _norm(existing.title) != _norm(item.title),
            _norm(existing.published_at) != _norm(item.published_at),
            _norm(existing.region) != _norm(item.region),
            _norm(existing.customer) != _norm(item.customer),
        ]
    )
    if changed:
        return "duplicate_logical_key_fields_changed"
    return None


def _existing_from_row(row) -> ExistingAnnouncement:
    return ExistingAnnouncement(
        id=int(row["id"]) if row["id"] is not None else None,
        post_url=row["post_url"],
        title=row["title"],
        published_at=row["published_at"],
        region=row["region"],
        customer=row["customer"],
        logical_key=row["logical_key"] if "logical_key" in row.keys() else build_logical_key(row["title"], row["customer"], row["region"]),
    )


def upsert_announcement(
    conn: sqlite3.Connection,
    item: AnnouncementForUpsert,
    seen_at: str,
) -> str:
    logical_key = build_logical_key(item.title, item.customer, item.region)
    if logical_key:
        row = conn.execute(
            """
            SELECT id, post_url, title, published_at, region, customer, needs_refresh
            FROM announcements
            WHERE logical_key = ? OR post_url = ?
            ORDER BY CASE WHEN logical_key = ? THEN 0 ELSE 1 END, id ASC
            LIMIT 1
            """,
            (logical_key, item.post_url, logical_key),
        ).fetchone()
    else:
        row = conn.execute(
            """
            SELECT id, post_url, title, published_at, region, customer, needs_refresh
            FROM announcements
            WHERE post_url = ?
            LIMIT 1
            """,
            (item.post_url,),
        ).fetchone()

    existing = _existing_from_row(row) if row is not None else None
    if existing is None:
        conn.execute(
            """
            INSERT INTO announcements (
                source_name, post_url, title, published_at, region, customer,
                logical_key, include_flag, include_reason, needs_refresh, refresh_reason, first_seen_at, last_changed_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, NULL, 0, NULL, ?, ?, ?)
            """,
            (
                item.source_name,
                item.post_url,
                item.title,
                item.published_at,
                item.region,
                item.customer,
                logical_key,
                seen_at,
                seen_at,
                seen_at,
            ),
        )
        return "new"

    state = classify_announcement_state(existing, item)
    refresh_reason = determine_refresh_reason(existing, item)
    refresh_needed = refresh_reason is not None

    conn.execute(
        """
        UPDATE announcements
        SET
            source_name = ?,
            post_url = ?,
            title = ?,
            published_at = ?,
            region = ?,
            customer = ?,
            logical_key = ?,
            needs_refresh = CASE WHEN ? THEN 1 ELSE needs_refresh END,
            refresh_reason = CASE WHEN ? THEN ? ELSE refresh_reason END,
            last_changed_at = CASE WHEN ? THEN ? ELSE last_changed_at END,
            last_seen_at = ?
        WHERE id = ?
        """,
        (
            item.source_name,
            item.post_url,
            item.title,
            item.published_at,
            item.region,
            item.customer,
            logical_key,
            1 if refresh_needed else 0,
            1 if refresh_needed else 0,
            refresh_reason,
            1 if state != "unchanged" else 0,
            seen_at,
            seen_at,
            int(existing.id),
        ),
    )
    return state
