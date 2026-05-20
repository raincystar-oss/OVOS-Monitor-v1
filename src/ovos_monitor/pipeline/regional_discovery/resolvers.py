from __future__ import annotations

import html
import logging
import re
from urllib.parse import urljoin

from bs4 import BeautifulSoup, Tag

from ovos_monitor.pipeline.list_crawler import clean_text
from ovos_monitor.pipeline.regional_discovery.asset_classifier import looks_like_material_delivery_url
from ovos_monitor.pipeline.regional_discovery.base import BaseRegionResolver
from ovos_monitor.pipeline.regional_discovery.matcher import (
    MatchCandidate,
    count_customer_alias_overlap,
    count_token_overlap,
    filter_project_tokens,
    score_candidate,
    tokenize,
)
from ovos_monitor.pipeline.regional_discovery.models import DiscoveryResult
from ovos_monitor.pipeline.regional_discovery.search import find_search_next_page_urls
from ovos_monitor.pipeline.regional_discovery.snapshot_sources import fetch_url

LOGGER = logging.getLogger(__name__)


class NoticeFileListResolver(BaseRegionResolver):
    name = "notice_file_list"

    def resolve(self, session, cfg, profile, project) -> DiscoveryResult:
        best_score = 0.0
        best_candidate: MatchCandidate | None = None
        source_url = None

        allowed_exts = tuple((profile.raw.get("file_extensions") or []))
        include_title_any = [x.lower() for x in profile.raw.get("entry_filters", {}).get("include_title_any", [])]
        exclude_title_any = [x.lower() for x in profile.raw.get("entry_filters", {}).get("exclude_title_any", [])]

        for start_url in profile.start_urls:
            source_url = start_url
            for page_url, soup in iterate_registry_pages(session, cfg, start_url, max_pages=14):
                for link in soup.find_all("a"):
                    href = (link.get("href") or "").strip()
                    title = clean_text(link.get_text(" ", strip=True))
                    if not href or not title:
                        continue
                    full_url = urljoin(page_url, href)
                    if allowed_exts and not full_url.lower().endswith(tuple(allowed_exts)):
                        continue
                    context_text = extract_link_context_text(link)
                    filter_text = (context_text or title).lower()
                    if exclude_title_any and any(token in filter_text for token in exclude_title_any):
                        continue
                    candidate = MatchCandidate(
                        title=context_text or title,
                        url=full_url,
                        snippet=context_text[:1000] if context_text else None,
                    )
                    score = score_candidate(project.title, project.customer, candidate)
                    score += score_customer_mismatch_penalty(project.customer, candidate.title, candidate.snippet)
                    date_score = score_candidate_publication_date(project.published_at, full_url, candidate.title, candidate.snippet)
                    has_include_marker = not include_title_any or any(token in filter_text for token in include_title_any)
                    if not has_include_marker and score < 0.55 and date_score <= 0:
                        continue
                    score += date_score
                    if has_include_marker:
                        score += 0.08
                    if score > best_score:
                        best_score = score
                        best_candidate = candidate

        if best_candidate is None or best_score < 0.35:
            return DiscoveryResult(status="none", reason="no_matching_notice_file")

        return DiscoveryResult(
            status="notice_file",
            confidence=best_score,
            source_type="region_registry",
            source_url=source_url,
            notice_file_url=best_candidate.url,
            matched_title=best_candidate.title,
            reason="matched_notice_file_entry",
        )


class MurmanskNoticeListResolver(BaseRegionResolver):
    name = "murmansk_notice_list"

    def resolve(self, session, cfg, profile, project) -> DiscoveryResult:
        best_score = 0.0
        best_candidate: MatchCandidate | None = None
        source_url = None

        for start_url in profile.start_urls:
            source_url = start_url
            response = fetch_url(session, cfg, start_url)
            response.raise_for_status()
            soup = BeautifulSoup(response.text, "html.parser")

            for link in soup.find_all("a"):
                href = (link.get("href") or "").strip()
                title = clean_text(link.get_text(" ", strip=True))
                if not href or not title:
                    continue
                full_url = urljoin(start_url, href)
                if not full_url.lower().endswith((".doc", ".docx", ".pdf")):
                    continue
                if "/files/grafiki/" not in full_url.lower():
                    continue
                if "памятка" in title.lower():
                    continue
                candidate = MatchCandidate(title=title[:700], url=full_url, snippet=href.lower())
                score = score_candidate(project.title, project.customer, candidate)
                if score > best_score:
                    best_score = score
                    best_candidate = candidate

        if best_candidate is None or best_score < 0.35:
            return DiscoveryResult(status="none", reason="no_matching_notice_file")

        return DiscoveryResult(
            status="notice_file",
            confidence=best_score,
            source_type="region_registry",
            source_url=source_url,
            notice_file_url=best_candidate.url,
            matched_title=best_candidate.title,
            matched_snippet=best_candidate.snippet,
            reason="matched_notice_file_entry",
        )


class RegistryBlocksResolver(BaseRegionResolver):
    name = "registry_blocks"

    def resolve(self, session, cfg, profile, project) -> DiscoveryResult:
        best_score = 0.0
        best_direct_url: str | None = None
        best_notice_url: str | None = None
        best_title: str | None = None
        best_snippet: str | None = None
        source_url = None
        block_markers = [x.lower() for x in profile.raw.get("block_markers", [])]
        materials_markers = [x.lower() for x in profile.raw.get("materials_link_any", [])]

        for start_url in profile.start_urls:
            source_url = start_url
            response = fetch_url(session, cfg, start_url)
            response.raise_for_status()
            soup = BeautifulSoup(response.text, "html.parser")
            blocks = collect_candidate_blocks(soup)

            for block in blocks:
                block_text = clean_text(block.get_text(" ", strip=True))
                if not block_text:
                    continue
                if block_markers and not any(marker in block_text.lower() for marker in block_markers):
                    continue
                links = [link for link in block.find_all("a") if (link.get("href") or "").strip()]
                if not links:
                    continue
                title = extract_block_title(block_text, links)
                candidate = MatchCandidate(title=title, url=urljoin(start_url, links[0].get("href")), snippet=block_text)
                score = score_candidate(project.title, project.customer, candidate)
                if score <= best_score:
                    continue

                direct_url = None
                notice_url = None
                for link in links:
                    href = urljoin(start_url, (link.get("href") or "").strip())
                    text = clean_text(link.get_text(" ", strip=True)).lower()
                    if any(marker in text for marker in materials_markers):
                        direct_url = href
                    elif any(marker in clean_text(block_text).lower() for marker in materials_markers):
                        if href.lower().endswith((".html", ".htm", "/")) or not href.lower().endswith((".doc", ".docx", ".pdf")):
                            direct_url = href
                    elif href.lower().endswith((".doc", ".docx", ".pdf")):
                        notice_url = href

                best_score = score
                best_direct_url = direct_url
                best_notice_url = notice_url
                best_title = title
                best_snippet = block_text[:1000]

        if best_score < 0.35:
            return DiscoveryResult(status="none", reason="no_matching_registry_block")
        if best_direct_url:
            return DiscoveryResult(
                status="direct",
                confidence=best_score,
                source_type="region_registry",
                source_url=source_url,
                direct_materials_url=best_direct_url,
                matched_title=best_title,
                matched_snippet=best_snippet,
                reason="materials_link_found_in_registry_block",
            )
        if best_notice_url:
            return DiscoveryResult(
                status="notice_file",
                confidence=best_score,
                source_type="region_registry",
                source_url=source_url,
                notice_file_url=best_notice_url,
                matched_title=best_title,
                matched_snippet=best_snippet,
                reason="notice_file_found_in_registry_block",
            )
        return DiscoveryResult(status="none", reason="matched_block_without_links")


class SpbRegistryResolver(BaseRegionResolver):
    name = "spb_registry"

    def resolve(self, session, cfg, profile, project) -> DiscoveryResult:
        best_score = 0.0
        best_direct_url: str | None = None
        best_notice_url: str | None = None
        best_title: str | None = None
        best_snippet: str | None = None
        source_url = None
        raw_markers = [x.lower() for x in profile.raw.get("entry_markers", [])]
        notice_markers = [marker for marker in raw_markers if "уведомлен" in marker] or raw_markers
        materials_markers = [x.lower() for x in profile.raw.get("materials_link_any", [])]

        for start_url in profile.start_urls:
            source_url = start_url
            response = fetch_url(session, cfg, start_url)
            response.raise_for_status()
            soup = BeautifulSoup(response.text, "html.parser")
            groups = collect_sequential_notice_groups(soup, notice_markers)

            for group in groups:
                group_text = clean_text(" ".join(item.get_text(" ", strip=True) for item in group))
                if not group_text:
                    continue
                if not is_candidate_year_compatible(project.published_at, group_text):
                    continue
                links = [link for item in group for link in item.find_all("a") if (link.get("href") or "").strip()]
                if not links:
                    continue

                title = extract_spb_group_title(links)
                if not title:
                    title = group_text[:600]
                candidate = MatchCandidate(
                    title=title,
                    url=urljoin(start_url, (links[0].get("href") or "").strip()),
                    snippet=group_text[:1500],
                )
                score = score_candidate(project.title, project.customer, candidate)
                if score <= best_score:
                    continue

                direct_url = None
                notice_url = None
                for link in links:
                    href = urljoin(start_url, (link.get("href") or "").strip())
                    text = clean_text(link.get_text(" ", strip=True)).lower()
                    if is_spb_materials_link(text=text, href=href, materials_markers=materials_markers):
                        direct_url = href
                        break
                    if is_spb_notice_link(text=text, href=href):
                        notice_url = href

                best_score = score
                best_direct_url = direct_url
                best_notice_url = notice_url
                best_title = title
                best_snippet = group_text[:1500]

        if best_score < 0.35:
            return DiscoveryResult(status="none", reason="no_matching_spb_registry_entry")
        if best_direct_url:
            return DiscoveryResult(
                status="direct",
                confidence=best_score,
                source_type="region_registry",
                source_url=source_url,
                direct_materials_url=best_direct_url,
                matched_title=best_title,
                matched_snippet=best_snippet,
                reason="materials_link_found_in_spb_registry_entry",
            )
        if best_notice_url:
            return DiscoveryResult(
                status="notice_file",
                confidence=best_score,
                source_type="region_registry",
                source_url=source_url,
                notice_file_url=best_notice_url,
                matched_title=best_title,
                matched_snippet=best_snippet,
                reason="notice_file_found_in_spb_registry_entry",
            )
        return DiscoveryResult(status="none", reason="matched_spb_entry_without_links")


class RegistryDetailPagesResolver(BaseRegionResolver):
    name = "registry_detail_pages"

    def resolve(self, session, cfg, profile, project) -> DiscoveryResult:
        best_score = 0.0
        best_detail_url: str | None = None
        best_title: str | None = None
        best_snippet: str | None = None
        top_candidates: list[tuple[float, str, str]] = []
        source_url = None
        entry_markers = [x.lower() for x in profile.raw.get("entry_filters", {}).get("include_title_any", [])]
        exclude_markers = [x.lower() for x in profile.raw.get("entry_filters", {}).get("exclude_title_any", [])]
        materials_markers = [x.lower() for x in profile.raw.get("detail_page", {}).get("materials_text_any", [])]

        for start_url in profile.start_urls:
            source_url = start_url
            for page_url, soup in iterate_registry_pages(session, cfg, start_url, max_pages=14):
                for link in soup.find_all("a"):
                    href = (link.get("href") or "").strip()
                    title = clean_text(link.get_text(" ", strip=True))
                    if not href or not title:
                        continue
                    context_text = extract_link_context_text(link)
                    filter_text = (context_text or title).lower()
                    if entry_markers and not any(marker in filter_text for marker in entry_markers):
                        continue
                    if exclude_markers and any(marker in filter_text for marker in exclude_markers):
                        continue
                    full_url = urljoin(page_url, href)
                    if full_url.lower().endswith((".doc", ".docx", ".pdf")):
                        continue
                    candidate = MatchCandidate(
                        title=context_text or title,
                        url=full_url,
                        snippet=context_text[:1000] if context_text else None,
                    )
                    score = score_candidate(project.title, project.customer, candidate)
                    score += score_customer_mismatch_penalty(project.customer, candidate.title, candidate.snippet)
                    score += score_candidate_publication_date(project.published_at, full_url, candidate.title, candidate.snippet)
                    top_candidates.append((score, full_url, candidate.title[:180]))
                    top_candidates.sort(key=lambda item: item[0], reverse=True)
                    if len(top_candidates) > 3:
                        top_candidates = top_candidates[:3]
                    if score > best_score:
                        best_score = score
                        best_detail_url = full_url
                        best_title = candidate.title
                        best_snippet = candidate.snippet

        if best_detail_url is None or best_score < 0.35:
            if top_candidates:
                LOGGER.info(
                    "Registry detail candidates announcement_id=%s customer=%s top=%s",
                    project.announcement_id,
                    project.customer,
                    [
                        {"score": round(score, 3), "url": url, "title": title}
                        for score, url, title in top_candidates
                    ],
                )
            return DiscoveryResult(status="none", reason="no_matching_detail_page")

        LOGGER.info(
            "Registry detail winner announcement_id=%s customer=%s best_score=%s best_url=%s top=%s",
            project.announcement_id,
            project.customer,
            round(best_score, 3),
            best_detail_url,
            [
                {"score": round(score, 3), "url": url, "title": title}
                for score, url, title in top_candidates
            ],
        )

        detail_response = fetch_url(session, cfg, best_detail_url)
        detail_response.raise_for_status()
        detail_soup = BeautifulSoup(detail_response.text, "html.parser")
        detail_text = clean_text(detail_soup.get_text(" ", strip=True)).lower()

        direct_url = None
        notice_url = None
        for link in detail_soup.find_all("a"):
            href = (link.get("href") or "").strip()
            if not href:
                continue
            absolute = urljoin(best_detail_url, href)
            link_text = clean_text(link.get_text(" ", strip=True)).lower()
            if any(marker in link_text for marker in materials_markers):
                direct_url = absolute
                break
            if any(marker in detail_text for marker in materials_markers):
                if absolute.lower().endswith((".doc", ".docx", ".pdf")):
                    notice_url = absolute
                elif looks_like_material_delivery_url(absolute):
                    direct_url = absolute

        if direct_url:
            return DiscoveryResult(
                status="direct",
                confidence=max(0.6, best_score),
                source_type="region_detail_page",
                source_url=best_detail_url,
                direct_materials_url=direct_url,
                matched_title=best_title,
                matched_snippet=best_snippet or detail_text[:1000],
                reason="materials_link_found_on_detail_page",
            )
        if notice_url:
            return DiscoveryResult(
                status="notice_file",
                confidence=best_score,
                source_type="region_detail_page",
                source_url=best_detail_url,
                notice_file_url=notice_url,
                matched_title=best_title,
                matched_snippet=best_snippet or detail_text[:1000],
                reason="notice_file_found_on_detail_page",
            )
        return DiscoveryResult(
            status="project_page",
            confidence=best_score,
            source_type="region_registry",
            source_url=best_detail_url,
            project_page_url=best_detail_url,
            matched_title=best_title,
            matched_snippet=best_snippet,
            reason="detail_page_without_materials_link",
        )


class FlatBulletinResolver(BaseRegionResolver):
    name = "flat_bulletin"

    def resolve(self, session, cfg, profile, project) -> DiscoveryResult:
        best_score = 0.0
        best_snippet = None
        best_url = None
        source_url = None
        include_text_any = [x.lower() for x in profile.raw.get("bulletin", {}).get("include_text_any", [])]
        materials_text_any = [x.lower() for x in profile.raw.get("bulletin", {}).get("materials_text_any", [])]
        split_pattern = profile.raw.get("bulletin", {}).get("split_by_date_regex") or r"\d{2}\.\d{2}\.\d{4}"

        for start_url in profile.start_urls:
            source_url = start_url
            response = fetch_url(session, cfg, start_url)
            response.raise_for_status()
            soup = BeautifulSoup(response.text, "html.parser")
            page_text = clean_text(soup.get_text("\n", strip=True))
            parts = split_bulletin_blocks(page_text, split_pattern)
            for part in parts:
                norm = part.lower()
                if include_text_any and not any(token in norm for token in include_text_any):
                    continue
                candidate = MatchCandidate(title=part[:500], url=start_url, snippet=part[:1000])
                score = score_candidate(project.title, project.customer, candidate)
                if materials_text_any and any(token in norm for token in materials_text_any):
                    score += 0.15
                if score <= best_score:
                    continue
                urls = extract_urls_from_html(soup, start_url, part)
                best_score = score
                best_snippet = part[:1000]
                best_url = urls[0] if urls else None

        if best_score < 0.35 or not best_url:
            return DiscoveryResult(status="none", reason="no_matching_bulletin_block")
        return DiscoveryResult(
            status="direct",
            confidence=best_score,
            source_type="region_bulletin",
            source_url=source_url,
            direct_materials_url=best_url,
            matched_title=project.title,
            matched_snippet=best_snippet,
            reason="inline_materials_url_found_in_bulletin",
        )


def split_bulletin_blocks(text: str, split_pattern: str) -> list[str]:
    import re

    matches = list(re.finditer(split_pattern, text))
    if not matches:
        return [text] if text else []
    parts: list[str] = []
    for index, match in enumerate(matches):
        start = match.start()
        end = matches[index + 1].start() if index + 1 < len(matches) else len(text)
        chunk = text[start:end].strip()
        if chunk:
            parts.append(chunk)
    return parts


def extract_urls_from_html(soup: BeautifulSoup, page_url: str, snippet: str) -> list[str]:
    urls: list[str] = []
    snippet_norm = snippet.lower()
    for link in soup.find_all("a"):
        href = (link.get("href") or "").strip()
        if not href:
            continue
        link_text = clean_text(link.get_text(" ", strip=True)).lower()
        if link_text and link_text in snippet_norm:
            urls.append(urljoin(page_url, href))
            continue
        absolute = urljoin(page_url, href)
        if absolute in snippet:
            urls.append(absolute)
    deduped: list[str] = []
    seen: set[str] = set()
    for url in urls:
        if url in seen:
            continue
        seen.add(url)
        deduped.append(url)
    return deduped


def extract_link_context_text(link: Tag) -> str:
    own_text = clean_text(link.get_text(" ", strip=True))
    if len(own_text) >= 20 and own_text.lower() not in {"doc", "docx", "pdf", "скачать"}:
        return own_text[:600]
    node = link.parent if isinstance(link.parent, Tag) else None
    best = own_text
    while node is not None:
        text = clean_text(node.get_text(" ", strip=True))
        link_count = len(node.find_all("a"))
        if 30 <= len(text) <= 600 and link_count <= 3:
            return text
        if 30 <= len(text) <= 900 and not best:
            best = text
        node = node.parent if isinstance(node.parent, Tag) else None
    return best or own_text


def score_customer_mismatch_penalty(customer: str | None, title: str, snippet: str | None) -> float:
    customer_tokens = set(filter_project_tokens(tokenize(customer)))
    if not customer_tokens:
        return 0.0

    candidate_text = " ".join(part for part in (title, snippet) if part)
    if count_customer_alias_overlap(customer, candidate_text) > 0:
        return 0.0
    candidate_tokens = set(filter_project_tokens(tokenize(candidate_text)))
    if not candidate_tokens:
        return 0.0

    customer_overlap = count_token_overlap(customer_tokens, candidate_tokens)
    if customer_overlap > 0:
        return 0.0

    low = candidate_text.lower()
    has_company_marker = any(marker in low for marker in ("ооо", "ао", "пао", "зао", "оао", "верп", "терминал", "порт"))
    if not has_company_marker:
        return 0.0
    return -0.55


def iterate_registry_pages(session, cfg, start_url: str, max_pages: int = 6):
    seen: set[str] = set()
    queue: list[str] = [start_url]

    while queue and len(seen) < max_pages:
        current_url = queue.pop(0)
        current_key = current_url.rstrip("/").lower()
        if current_key in seen:
            continue

        response = fetch_url(session, cfg, current_url)
        response.raise_for_status()
        response.encoding = response.encoding or response.apparent_encoding or "utf-8"
        soup = BeautifulSoup(response.text, "html.parser")
        final_url = (getattr(response, "url", None) or current_url).strip() or current_url
        final_key = final_url.rstrip("/").lower()
        if final_key in seen:
            continue

        seen.add(final_key)
        yield final_url, soup

        for next_url in build_registry_pagination_urls(soup, final_url, max_page=max_pages):
            next_key = next_url.rstrip("/").lower()
            if next_key not in seen and next_url not in queue:
                queue.append(next_url)


def build_registry_pagination_urls(soup: BeautifulSoup, page_url: str, max_page: int = 6) -> list[str]:
    bitrix_urls = extract_bitrix_ajax_pagination_urls(soup, page_url, max_page=max_page)
    if bitrix_urls:
        return bitrix_urls
    return dedupe_urls_preserve_order(list(find_search_next_page_urls(soup, page_url, limit=max_page)))


def extract_bitrix_ajax_pagination_urls(soup: BeautifulSoup, page_url: str, max_page: int = 6) -> list[str]:
    ranked: list[tuple[tuple[int, int, str], str]] = []
    seen: set[str] = set()

    for container in soup.select(".pagination"):
        for link in container.find_all("a"):
            onclick = (link.get("onclick") or "").strip()
            if "BX.ajax.insertToNode" not in onclick:
                continue
            match = re.search(r"BX\.ajax\.insertToNode\(\s*['\"]([^'\"]+)['\"]", onclick)
            if not match:
                continue
            ajax_url = urljoin(page_url, html.unescape(match.group(1)))
            key = ajax_url.rstrip("/").lower()
            if not key or key in seen:
                continue
            seen.add(key)

            text = clean_text(link.get_text(" ", strip=True))
            page_num = int(text) if text.isdigit() else 10**9
            ranked.append(((0 if text.isdigit() else 1, page_num, text.lower()), ajax_url))

    ranked.sort(key=lambda item: item[0])
    ordered = [url for _, url in ranked]
    if max_page > 0:
        ordered = ordered[:max_page]
    return ordered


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


def collect_candidate_blocks(soup: BeautifulSoup) -> list[Tag]:
    blocks: list[Tag] = []
    for node in soup.find_all(["li", "div", "p", "article", "section"]):
        if not isinstance(node, Tag):
            continue
        links = node.find_all("a")
        if not links:
            continue
        text = clean_text(node.get_text(" ", strip=True))
        if len(text) < 40:
            continue
        blocks.append(node)
    return blocks


def collect_sequential_notice_groups(soup: BeautifulSoup, notice_markers: list[str]) -> list[list[Tag]]:
    container = find_main_content_container(soup)
    nodes = [node for node in container.find_all(["p", "li", "div"], recursive=True) if isinstance(node, Tag)]
    groups: list[list[Tag]] = []
    current: list[Tag] = []

    for node in nodes:
        text = clean_text(node.get_text(" ", strip=True))
        if not text:
            continue
        low = text.lower()
        has_notice = any(marker in low for marker in notice_markers)
        if has_notice:
            if current:
                groups.append(current)
            current = [node]
            continue
        if current:
            current.append(node)
            if len(current) >= 8:
                groups.append(current)
                current = []

    if current:
        groups.append(current)
    return [group for group in groups if group]


def find_main_content_container(soup: BeautifulSoup) -> Tag:
    for selector in ("#content", "#main", "#sunit_body", ".content", ".main-content", "main"):
        node = soup.select_one(selector)
        if isinstance(node, Tag):
            return node
    return soup


def extract_spb_group_title(links: list[Tag]) -> str:
    for link in links:
        text = clean_text(link.get_text(" ", strip=True))
        low = text.lower()
        if len(text) >= 40 and "уведомлен" in low:
            return text[:600]
    return extract_block_title(
        " ".join(clean_text(link.get_text(" ", strip=True)) for link in links if clean_text(link.get_text(" ", strip=True))),
        links,
    )


def is_spb_notice_link(text: str, href: str) -> bool:
    low = (text or "").lower()
    href_low = (href or "").lower()
    if "уведомлен" in low:
        return True
    return href_low.endswith((".doc", ".docx", ".pdf"))


def is_spb_materials_link(text: str, href: str, materials_markers: list[str]) -> bool:
    low = (text or "").lower()
    href_low = (href or "").lower()
    strong_markers = [marker for marker in materials_markers if "ссылка" in marker]
    if any(marker in low for marker in strong_markers):
        return True
    if "материалы" in low and not href_low.endswith((".doc", ".docx", ".pdf")):
        return True
    return False


def is_candidate_year_compatible(project_published_at: str | None, candidate_text: str) -> bool:
    project_year = extract_year_from_date_text(project_published_at)
    if not project_year:
        return True

    candidate_years = extract_years(candidate_text)
    if not candidate_years:
        return True

    return project_year in candidate_years


def extract_year_from_date_text(value: str | None) -> int | None:
    if not value:
        return None
    match = re.search(r"(20\d{2})", value)
    if not match:
        return None
    return int(match.group(1))


def extract_years(text: str | None) -> set[int]:
    if not text:
        return set()
    return {int(year) for year in re.findall(r"20\d{2}", text)}


def score_candidate_publication_date(
    project_published_at: str | None,
    candidate_url: str,
    candidate_title: str | None,
    candidate_snippet: str | None,
) -> float:
    if not project_published_at:
        return 0.0

    project_date = normalize_iso_date(project_published_at)
    if not project_date:
        return 0.0

    candidate_text = " ".join(part for part in (candidate_url, candidate_title, candidate_snippet) if part)
    if not candidate_text:
        return 0.0

    compact = project_date.replace("-", "/")
    dotted = ".".join(reversed(project_date.split("-")))
    if compact in candidate_text:
        return 0.6
    if dotted in candidate_text:
        return 0.45

    project_year, project_month, project_day = project_date.split("-")
    if f"/{project_year}/{project_month}/{project_day}/" in candidate_url:
        return 0.6
    if project_year in candidate_text and project_month in candidate_text and project_day in candidate_text:
        return 0.3
    return 0.0


def normalize_iso_date(value: str | None) -> str | None:
    if not value:
        return None
    match = re.search(r"(20\d{2})-(\d{2})-(\d{2})", value)
    if not match:
        return None
    return f"{match.group(1)}-{match.group(2)}-{match.group(3)}"


def extract_block_title(block_text: str, links: list[Tag]) -> str:
    for link in links:
        text = clean_text(link.get_text(" ", strip=True))
        if len(text) >= 25:
            return text[:600]
    return block_text[:600]
