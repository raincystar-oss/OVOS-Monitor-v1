from __future__ import annotations

import re
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup
import requests

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.regional_discovery.snapshot_sources import fetch_url


def iter_site_search_pages(
    session,
    cfg: AppConfig,
    search_url: str,
    query: str,
    page_filter=None,
    max_request_urls: int | None = None,
    max_result_pages: int | None = None,
):
    seen: set[str] = set()
    request_urls = build_site_search_request_urls(search_url, query)
    if max_request_urls is not None and max_request_urls > 0:
        request_urls = request_urls[:max_request_urls]
    yielded_pages = 0
    for request_url in request_urls:
        try:
            response = fetch_url(session, cfg, request_url)
            response.raise_for_status()
        except Exception:
            continue
        response.encoding = response.encoding or response.apparent_encoding or "utf-8"
        soup = BeautifulSoup(response.text, "html.parser")
        url = response.url
        if page_filter is not None and not page_filter(url, soup):
            continue
        if url not in seen:
            seen.add(url)
            yield url, soup
            yielded_pages += 1
            if max_result_pages is not None and yielded_pages >= max_result_pages:
                continue
        if site_search_has_encoding_error(response.text):
            continue
        for next_page in find_search_next_page_urls(soup=soup, page_url=url):
            if next_page in seen:
                continue
            try:
                next_response = fetch_url(session, cfg, next_page)
                next_response.raise_for_status()
                next_response.encoding = next_response.encoding or next_response.apparent_encoding or "utf-8"
                next_soup = BeautifulSoup(next_response.text, "html.parser")
                if page_filter is not None and not page_filter(next_response.url, next_soup):
                    continue
                seen.add(next_response.url)
                yield next_response.url, next_soup
                yielded_pages += 1
                if max_result_pages is not None and yielded_pages >= max_result_pages:
                    break
            except Exception:
                continue
        if max_result_pages is not None and yielded_pages >= max_result_pages:
            break


def build_site_search_urls(base_url: str) -> list[str]:
    return dedupe_urls_preserve_order([
        urljoin(base_url.rstrip("/") + "/", ""),
        urljoin(base_url.rstrip("/") + "/", "search/index.php"),
        urljoin(base_url.rstrip("/") + "/", "search/"),
    ])


def build_site_search_request_urls(search_url: str, query: str) -> list[str]:
    request_urls = [
        requests.Request(
            "GET",
            search_url,
            params={"q": query, "how": "r"},
        ).prepare().url,
        requests.Request(
            "GET",
            search_url,
            params={"q": query},
        ).prepare().url,
        requests.Request(
            "GET",
            search_url,
            params={"s": query},
        ).prepare().url,
    ]

    try:
        encoded_utf8 = request_urls[0]
        encoded_cp1251 = re.sub(
            r"q=[^&]*",
            "q=" + requests.utils.quote(query.encode("cp1251")),
            encoded_utf8,
            count=1,
        )
        if encoded_cp1251 not in request_urls:
            request_urls.append(encoded_cp1251)
    except Exception:
        pass
    return dedupe_urls_preserve_order(request_urls)


def site_search_has_encoding_error(text: str) -> bool:
    low = (text or "").lower()
    return "РїСѓСЃС‚РѕР№ РїРѕРёСЃРєРѕРІС‹Р№ Р·Р°РїСЂРѕСЃ" in low


def find_search_next_page_urls(soup: BeautifulSoup, page_url: str, limit: int = 3) -> list[str]:
    parsed_page = urlparse(page_url)
    base_netloc = (parsed_page.netloc or "").lower()
    current_key = page_url.rstrip("/").lower()
    seen: set[str] = set()
    ranked: list[tuple[float, str]] = []
    for link in soup.find_all("a"):
        href = (link.get("href") or "").strip()
        if not href:
            continue
        absolute = urljoin(page_url, href)
        parsed = urlparse(absolute)
        if not parsed.scheme or not parsed.netloc:
            continue
        if (parsed.netloc or "").lower() != base_netloc:
            continue
        key = absolute.rstrip("/").lower()
        if key == current_key or key in seen:
            continue

        text = " ".join((link.get_text(" ", strip=True) or "").split()).lower()
        classes = " ".join(link.get("class") or []).lower()
        rel = " ".join(link.get("rel") or []).lower()
        href_low = absolute.lower()
        score = 0.0

        if text in {"2", "3", "4", "5", "6", ">", ">>", "»", "next"}:
            score += 0.25
        if any(token in text for token in ("далее", "следующая")):
            score += 0.3
        if any(token in href_low for token in ("pagen_", "paged=", "page=", "nav=page-", "/page/")):
            score += 0.35
        if any(token in classes for token in ("page", "pager", "pagination", "next", "page-numbers")):
            score += 0.2
        if "next" in rel:
            score += 0.35
        if score <= 0:
            continue

        seen.add(key)
        ranked.append((score, absolute))

    ranked.sort(key=lambda item: item[0], reverse=True)
    return [url for _, url in ranked[:limit]]


def dedupe_urls_preserve_order(urls: list[str]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for url in urls:
        key = (url or "").strip().lower()
        if not key or key in seen:
            continue
        seen.add(key)
        result.append(url)
    return result
