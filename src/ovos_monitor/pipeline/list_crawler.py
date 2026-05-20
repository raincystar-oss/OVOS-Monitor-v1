from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Callable, Iterable
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup, Tag
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ovos_monitor.core.config import AppConfig, SourceConfig

LOGGER = logging.getLogger(__name__)

RUS_MONTHS = {
    "января": 1,
    "февраля": 2,
    "марта": 3,
    "апреля": 4,
    "мая": 5,
    "июня": 6,
    "июля": 7,
    "августа": 8,
    "сентября": 9,
    "октября": 10,
    "ноября": 11,
    "декабря": 12,
}

CUSTOMER_LABELS = (
    "заказчик",
    "наименование заказчика",
    "сведения о заказчике",
    "инициатор",
)
REGION_LABELS = ("регион", "субъект", "местоположение", "территория")
CARD_METADATA_LABELS = tuple(dict.fromkeys(REGION_LABELS + CUSTOMER_LABELS))


@dataclass
class CrawledAnnouncement:
    source_name: str
    post_url: str
    title: str
    published_at: str | None
    region: str | None
    customer: str | None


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


def crawl_announcements(
    cfg: AppConfig,
    *,
    crawl_mode: str = "full",
    always_scan_pages: int = 0,
    stop_after_known_pages: int = 0,
    classify_item: Callable[[CrawledAnnouncement], str] | None = None,
    remember_item: Callable[[CrawledAnnouncement], None] | None = None,
) -> tuple[list[CrawledAnnouncement], dict[str, int]]:
    session = build_session(cfg)
    stats = {
        "pages_scanned": 0,
        "pages_failed": 0,
        "records_parsed": 0,
        "records_failed": 0,
        "known_only_pages": 0,
        "early_stop_triggered": 0,
    }
    all_items: list[CrawledAnnouncement] = []
    incremental_mode = crawl_mode.strip().lower() == "incremental"
    minimum_pages = max(0, int(always_scan_pages))
    known_pages_limit = max(1, int(stop_after_known_pages))

    for source in cfg.sources:
        empty_pages = 0
        failed_pages_streak = 0
        repeated_pages = 0
        known_only_pages_streak = 0
        prev_signature: tuple[str, ...] = ()
        effective_max_pages = source.max_pages
        page = 1
        while page <= effective_max_pages:
            page_url = build_page_url(source, page)
            try:
                html = fetch_page(session, page_url, timeout_sec=cfg.http.timeout_sec)
            except requests.HTTPError as exc:
                status = exc.response.status_code if exc.response is not None else None
                if status in (404, 410):
                    LOGGER.info("Pagination ended on status=%s page=%s", status, page_url)
                    break
                LOGGER.exception("Failed to fetch list page: %s", page_url)
                stats["pages_failed"] += 1
                failed_pages_streak += 1
                if failed_pages_streak >= cfg.http.stop_after_empty_pages:
                    break
                page += 1
                continue
            except Exception:
                LOGGER.exception("Failed to fetch list page: %s", page_url)
                stats["pages_failed"] += 1
                failed_pages_streak += 1
                if failed_pages_streak >= cfg.http.stop_after_empty_pages:
                    break
                page += 1
                continue

            stats["pages_scanned"] += 1
            failed_pages_streak = 0
            page_items, page_failed, discovered_pages = parse_list_page(html, source)
            if page == 1 and discovered_pages:
                effective_max_pages = min(source.max_pages, discovered_pages)
            stats["records_failed"] += page_failed
            stats["records_parsed"] += len(page_items)
            all_items.extend(page_items)
            page_states: list[str] = []
            if classify_item is not None:
                for page_item in page_items:
                    state = classify_item(page_item)
                    page_states.append(state)
                    if remember_item is not None:
                        remember_item(page_item)
            page_is_known_only = bool(page_states) and all(state == "unchanged" for state in page_states)
            if page_is_known_only:
                stats["known_only_pages"] += 1

            signature = tuple(sorted(item.post_url for item in page_items))
            if signature and signature == prev_signature:
                repeated_pages += 1
            else:
                repeated_pages = 0
            prev_signature = signature

            if not page_items:
                empty_pages += 1
                if empty_pages >= cfg.http.stop_after_empty_pages:
                    break
            else:
                empty_pages = 0

            if repeated_pages >= cfg.http.stop_after_empty_pages:
                LOGGER.info("Pagination ended on repeated page signature: %s", page_url)
                break

            if incremental_mode and classify_item is not None:
                if page > minimum_pages and page_is_known_only:
                    known_only_pages_streak += 1
                elif page_items:
                    known_only_pages_streak = 0
                if page > minimum_pages and known_only_pages_streak >= known_pages_limit:
                    stats["early_stop_triggered"] = 1
                    LOGGER.info(
                        "Incremental crawl stopped after %s consecutive known-only pages: %s",
                        known_only_pages_streak,
                        page_url,
                    )
                    break

            if cfg.http.page_sleep_sec > 0:
                time.sleep(cfg.http.page_sleep_sec)
            page += 1

    deduped = deduplicate_by_post_url(all_items)
    return deduped, stats


def build_page_url(source: SourceConfig, page: int) -> str:
    path = source.list_path if page == 1 else source.pagination_path.format(page=page)
    return urljoin(source.base_url.rstrip("/") + "/", path.lstrip("/"))


def fetch_page(session: requests.Session, url: str, timeout_sec: int) -> str:
    response = session.get(url, timeout=timeout_sec)
    response.raise_for_status()
    return response.text


def parse_list_page(html: str, source: SourceConfig) -> tuple[list[CrawledAnnouncement], int, int | None]:
    soup = BeautifulSoup(html, "html.parser")
    cards = find_cards(soup)
    discovered_pages = discover_max_page(soup)
    items: list[CrawledAnnouncement] = []
    failed = 0

    for card in cards:
        try:
            title, post_url = extract_title_and_url(card, source.base_url)
            if not post_url or not title:
                continue

            raw_block = card.get_text("\n", strip=True)
            published_at = extract_date(card, clean_text(raw_block))
            region = find_labeled_value(raw_block, REGION_LABELS, stop_labels=CARD_METADATA_LABELS)
            customer = find_labeled_value(raw_block, CUSTOMER_LABELS, stop_labels=CARD_METADATA_LABELS)

            items.append(
                CrawledAnnouncement(
                    source_name=source.name,
                    post_url=post_url,
                    title=title,
                    published_at=published_at,
                    region=region,
                    customer=customer,
                )
            )
        except Exception:
            failed += 1
            LOGGER.exception("Failed to parse announcement card")
    return items, failed, discovered_pages


def discover_max_page(soup: BeautifulSoup) -> int | None:
    page_numbers: list[int] = []
    for link in soup.select("a[href*='/page/']"):
        href = (link.get("href") or "").strip()
        match = re.search(r"/page/(\d+)/?", href)
        if not match:
            continue
        page_numbers.append(int(match.group(1)))
    if page_numbers:
        return max(page_numbers)
    return None


def find_cards(soup: BeautifulSoup) -> list[Tag]:
    cards: list[Tag] = []
    preferred_selectors = [
        "article",
        ".post",
        ".type-post",
        ".entry",
        ".posts-container > *",
        "main > *",
    ]
    for selector in preferred_selectors:
        selected = [node for node in soup.select(selector) if isinstance(node, Tag)]
        if len(selected) >= 3:
            cards = selected
            break

    if not cards:
        cards = [node for node in soup.find_all(["article", "div", "li"]) if node.find("a")]
    return cards


def extract_title_and_url(card: Tag, base_url: str) -> tuple[str | None, str | None]:
    for selector in [
        "h1 a",
        "h2 a",
        "h3 a",
        ".entry-title a",
        ".post-title a",
        "a[rel='bookmark']",
        "a",
    ]:
        link = card.select_one(selector)
        if not link:
            continue
        href = (link.get("href") or "").strip()
        title = clean_text(link.get_text(" ", strip=True))
        if href and title and len(title) > 5:
            return title, urljoin(base_url.rstrip("/") + "/", href)
    return None, None


def extract_date(card: Tag, raw_text: str) -> str | None:
    time_tag = card.find("time")
    if time_tag:
        datetime_attr = (time_tag.get("datetime") or "").strip()
        parsed = normalize_date(datetime_attr)
        if parsed:
            return parsed
        parsed = normalize_date(clean_text(time_tag.get_text(" ", strip=True)))
        if parsed:
            return parsed

    class_date_node = card.find(
        lambda node: isinstance(node, Tag)
        and node.has_attr("class")
        and any("date" in cls.lower() for cls in node.get("class", []))
    )
    if class_date_node:
        parsed = normalize_date(clean_text(class_date_node.get_text(" ", strip=True)))
        if parsed:
            return parsed

    return normalize_date(raw_text)


def normalize_date(value: str | None) -> str | None:
    if not value:
        return None
    text = clean_text(value).lower()
    # Normalize noisy date formatting like "22. 12.2025г." or "22 .12.2025".
    text = re.sub(r"\s*([./])\s*", r"\1", text)
    text = re.sub(r"(\d)\s*г\.?\b", r"\1", text)
    text = re.sub(r"\s+", " ", text).strip()

    iso_match = re.search(r"(\d{4}-\d{2}-\d{2})", text)
    if iso_match:
        return iso_match.group(1)

    dot_match = re.search(r"\b(\d{1,2})[./](\d{1,2})[./](\d{2,4})\b", text)
    if dot_match:
        day = int(dot_match.group(1))
        month = int(dot_match.group(2))
        year = int(dot_match.group(3))
        if year < 100:
            year += 2000
        return _safe_iso_date(year, month, day)

    ru_match = re.search(
        r"\b(\d{1,2})\s+(января|февраля|марта|апреля|мая|июня|июля|августа|сентября|октября|ноября|декабря)\s+(\d{4})\b",
        text,
    )
    if ru_match:
        day = int(ru_match.group(1))
        month = RUS_MONTHS[ru_match.group(2)]
        year = int(ru_match.group(3))
        return _safe_iso_date(year, month, day)

    return None


def _safe_iso_date(year: int, month: int, day: int) -> str | None:
    try:
        return datetime(year=year, month=month, day=day).date().isoformat()
    except ValueError:
        return None


def clean_text(value: str) -> str:
    return re.sub(r"\s+", " ", value).strip()


def find_labeled_value(
    text: str,
    labels: Iterable[str],
    *,
    stop_labels: Iterable[str] | None = None,
) -> str | None:
    for label in labels:
        pattern = rf"{re.escape(label)}\s*[:\-]\s*([^\n;|]+)"
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if match:
            value = clean_text(match.group(1))
            if stop_labels:
                value = _trim_at_known_labels(value, stop_labels, current_label=label)
            return value[:500] if value else None
    return None


def _trim_at_known_labels(value: str, labels: Iterable[str], *, current_label: str) -> str:
    trimmed = value
    for label in labels:
        if label.lower() == current_label.lower():
            continue
        trimmed = re.split(
            rf"\s*(?:-|;|\|)\s*{re.escape(label)}\s*[:\-]\s*",
            trimmed,
            maxsplit=1,
            flags=re.IGNORECASE,
        )[0]
    return clean_text(trimmed)


def deduplicate_by_post_url(items: list[CrawledAnnouncement]) -> list[CrawledAnnouncement]:
    result: dict[str, CrawledAnnouncement] = {}
    for item in items:
        if item.post_url:
            result[item.post_url] = item
    return list(result.values())
