from __future__ import annotations

import re
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from ovos_monitor.pipeline.regional_discovery.asset_classifier import RawAssetCandidate
from ovos_monitor.pipeline.regional_discovery.blocks import PageBlock, get_block_soup
from ovos_monitor.pipeline.regional_discovery.files import extract_urls_from_text
from ovos_monitor.pipeline.regional_discovery.matcher import MatchCandidate, score_candidate, tokenize
from ovos_monitor.pipeline.regional_discovery.models import DiscoveryResult


ASSET_CONTEXT_MARKERS = (
    "материал",
    "объект общественного обсуждения",
    "общественн",
    "обсуждени",
    "скачать",
    "документ",
    "овос",
)

GENERIC_LINK_TITLES = {
    "скачать",
    "download",
    "файл",
    "документ",
    "pdf",
    "doc",
    "docx",
}


def extract_raw_assets_from_block(
    block: PageBlock,
    page_url: str,
    result: DiscoveryResult,
    *,
    is_generic_navigation_url,
    looks_like_direct_material_entry_url,
    score_notice_url,
    build_notice_url_contexts,
) -> list[RawAssetCandidate]:
    return extract_raw_assets_from_soup(
        soup=get_block_soup(block),
        page_url=page_url,
        result=result,
        is_generic_navigation_url=is_generic_navigation_url,
        looks_like_direct_material_entry_url=looks_like_direct_material_entry_url,
        score_notice_url=score_notice_url,
        build_notice_url_contexts=build_notice_url_contexts,
    )


def extract_raw_assets_from_soup(
    soup: BeautifulSoup,
    page_url: str,
    result: DiscoveryResult,
    *,
    is_generic_navigation_url,
    looks_like_direct_material_entry_url,
    score_notice_url,
    build_notice_url_contexts,
) -> list[RawAssetCandidate]:
    title_tokens = tokenize(result.matched_title or "")
    output: dict[str, RawAssetCandidate] = {}

    for link in soup.find_all("a"):
        href = (link.get("href") or "").strip()
        if not href:
            continue
        href_low = href.lower()
        if href_low.startswith(("mailto:", "javascript:", "tel:")):
            continue
        absolute = urljoin(page_url, href)
        absolute_low = absolute.lower()
        parsed = urlparse(absolute)
        if parsed.scheme not in {"http", "https"}:
            continue
        if any(token in absolute_low for token in ("/vote/", "vote_id=", "opros", "poll", "feedback", "anketa", "pos.gosuslugi.ru/form", "gosuslugi.ru/form")):
            continue
        if any(token in absolute_low for token in ("t.me/share", "vk.com/share.php", "/share/url?url=")):
            continue
        if is_generic_navigation_url(absolute):
            continue
        link_text = " ".join((link.get_text(" ", strip=True) or "").lower().split())
        local_context = extract_link_local_context(link).lower()
        if any(token in link_text for token in ("опрос", "голосован", "vote", "poll", "анкета")):
            continue
        if any(token in link_text for token in ("норматив", "документ", "контакты", "структура", "новости", "обратная связь")):
            continue
        if absolute_low.rstrip("/") == page_url.lower().rstrip("/"):
            continue
        if absolute_low.rstrip("/").endswith(("/press/news", "/media-center/newspress/news")):
            continue
        context_match = score_candidate(
            result.matched_title or "",
            None,
            MatchCandidate(title=(local_context or link_text)[:2000], url=absolute),
        )
        if any(token in absolute_low for token in ("disk.yandex", "cloud.mail", "docs.yandex", "bitrix24", "share", "sharing")) and context_match < 0.12:
            continue
        score = 0.0
        if any(marker in link_text for marker in ASSET_CONTEXT_MARKERS):
            score += 0.45
        if any(marker in local_context for marker in ASSET_CONTEXT_MARKERS):
            score += 0.35
        if any(marker in local_context for marker in ("материал", "объект общественного обсуждения", "предварительные материалы", "ссылка на материалы")):
            score += 0.35
        if any(marker in local_context for marker in ("проектная документация", "оценка воздействия на окружающую среду")):
            score += 0.4
        if any(marker in local_context for marker in ("уведомлен", "опросн", "opros")):
            score -= 0.45
        score += score_notice_url(absolute, text_low=f"{link_text} {local_context}", title_tokens=title_tokens)
        score += min(1.2, context_match)
        if absolute.lower().endswith((".pdf", ".doc", ".docx", ".zip", ".rar", ".7z")):
            score += 0.2
        if "/upload/" in absolute_low and absolute.lower().endswith((".pdf", ".doc", ".docx", ".zip", ".rar", ".7z")):
            score += 0.45
        if score <= 0.35:
            continue

        candidate = RawAssetCandidate(
            url=absolute,
            title=build_candidate_title(link_text, local_context, absolute),
            context=local_context[:2500] if local_context else None,
            source_page_url=page_url,
            source_type="project_page",
            score=round(score, 3),
        )
        keep_best_candidate(output, candidate)

    page_text = " ".join(soup.get_text(" ", strip=True).split())
    text_urls = [url for url in extract_urls_from_text(page_text) if urlparse(url).scheme in {"http", "https"}]
    text_contexts = build_notice_url_contexts(page_text, text_urls)
    for absolute in dedupe_urls_preserve_order(text_urls):
        if is_generic_navigation_url(absolute):
            continue
        if not looks_like_direct_material_entry_url(absolute):
            continue
        local_context = (text_contexts.get(absolute, "") or "").lower()
        context_match = score_candidate(
            result.matched_title or "",
            None,
            MatchCandidate(title=local_context[:2000], url=absolute),
        )
        score = 0.0
        if any(marker in local_context for marker in ASSET_CONTEXT_MARKERS):
            score += 0.45
        if any(marker in local_context for marker in ("проектная документация", "оценка воздействия на окружающую среду", "по ссылке")):
            score += 0.35
        if any(marker in local_context for marker in ("уведомлен", "опросн", "anketa", "vote", "poll")):
            score -= 0.45
        score += score_notice_url(absolute, text_low=local_context, title_tokens=title_tokens)
        score += min(1.2, context_match)
        if score <= 0.35:
            continue
        candidate = RawAssetCandidate(
            url=absolute,
            title=build_candidate_title("", local_context, absolute),
            context=local_context[:2500] if local_context else None,
            source_page_url=page_url,
            source_type="project_page",
            score=round(score, 3),
        )
        keep_best_candidate(output, candidate)

    return sorted(output.values(), key=lambda item: item.score, reverse=True)


def rank_raw_asset_candidates(candidates: list[RawAssetCandidate]) -> list[tuple[float, str]]:
    return [(candidate.score, candidate.url) for candidate in candidates]


def extract_link_local_context(link) -> str:
    chunks: list[str] = []
    parent = getattr(link, "parent", None)
    if parent is not None:
        parent_text = " ".join(parent.get_text(" ", strip=True).split())
        if parent_text:
            chunks.append(parent_text)
        for sibling in list(parent.previous_siblings)[:20]:
            if hasattr(sibling, "get_text"):
                text = " ".join(sibling.get_text(" ", strip=True).split())
            else:
                text = " ".join(str(sibling).split())
            if text:
                chunks.append(text)
            if "уведомление о проведении общественных обсуждений" in text.lower():
                break
    for sibling in list(link.previous_siblings)[:4]:
        if hasattr(sibling, "get_text"):
            text = " ".join(sibling.get_text(" ", strip=True).split())
        else:
            text = " ".join(str(sibling).split())
        if text:
            chunks.append(text)
    return " ".join(chunks)[:2500]


def build_candidate_title(link_text: str, local_context: str, absolute_url: str) -> str | None:
    title = normalize_candidate_title(link_text)
    if title and title.lower() not in GENERIC_LINK_TITLES:
        return title[:500]

    inferred = infer_title_from_context(local_context)
    if inferred:
        return inferred[:500]

    fallback = absolute_url.rsplit("/", 1)[-1] if absolute_url else ""
    return fallback[:500] or None


def normalize_candidate_title(value: str) -> str:
    text = " ".join((value or "").split()).strip()
    return text


def infer_title_from_context(local_context: str) -> str | None:
    context = " ".join((local_context or "").split())
    if not context:
        return None

    patterns = [
        r"((?:книга|том|раздел|материалы|плрн)[^|]{0,180})\s+скачать\b",
        r"\b((?:\d+(?:\.\d+)*[_\-. ]*)?[A-Za-zА-Яа-я0-9 _().-]{4,160}(?:ОВОС|ПЛРН|ВБР|ПЗУ2|ПЗУ1|ПЗ|ТХ\d*|МООС|ИОС\d+(?:\.\d+)?|КР\d*|ПОС\d*|ИГИ|ИГДИ|ИГМИ)[A-Za-zА-Яа-я0-9 _().-]{0,80})\b",
    ]
    for pattern in patterns:
        match = re.search(pattern, context, flags=re.IGNORECASE)
        if not match:
            continue
        candidate = " ".join(match.group(1).split()).strip(" |,:;-")
        if len(candidate) >= 4:
            return candidate

    chunks = [chunk.strip(" |,:;-") for chunk in context.split("|")]
    informative = [chunk for chunk in chunks if len(chunk) >= 4 and chunk.lower() not in GENERIC_LINK_TITLES]
    if informative:
        return informative[0]
    return None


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


def keep_best_candidate(output: dict[str, RawAssetCandidate], candidate: RawAssetCandidate) -> None:
    key = candidate.url.rstrip("/").lower()
    prev = output.get(key)
    if prev is None or candidate.score > prev.score:
        output[key] = candidate


def extract_public_share_entries(
    soup: BeautifulSoup,
    page_url: str,
    result: DiscoveryResult,
) -> tuple[list[RawAssetCandidate], list[str]]:
    title_tokens = tokenize(result.matched_title or "")
    file_candidates: dict[str, RawAssetCandidate] = {}
    folder_urls: list[str] = []

    for link in soup.find_all("a"):
        href = (link.get("href") or "").strip()
        if not href:
            continue
        href_low = href.lower()
        if href_low.startswith(("mailto:", "javascript:", "tel:")):
            continue

        absolute = urljoin(page_url, href)
        absolute_low = absolute.lower()
        if absolute_low.rstrip("/") == page_url.lower().rstrip("/"):
            continue

        link_text = " ".join((link.get_text(" ", strip=True) or "").lower().split())
        local_context = extract_link_local_context(link).lower()
        classes = " ".join(link.get("class") or []).lower()
        attrs_text = " ".join(
            str(link.get(name, "")).lower()
            for name in ("data-type", "data-mime", "data-file", "data-dir", "aria-label", "title")
        )
        combined = " ".join(part for part in (link_text, local_context, classes, attrs_text, absolute_low) if part)

        is_download = any(token in absolute_low for token in ("/download", "download=", "files="))
        is_file = looks_like_share_file_candidate(absolute_low, combined) or is_download
        is_folder = looks_like_share_folder_candidate(absolute_low, combined)

        context_match = score_candidate(
            result.matched_title or "",
            None,
            MatchCandidate(title=combined[:2000], url=absolute),
        )

        if is_folder and not is_file and absolute not in folder_urls:
            folder_urls.append(absolute)

        if not is_file:
            continue

        score = 0.35 + min(0.8, context_match)
        if any(marker in combined for marker in ASSET_CONTEXT_MARKERS):
            score += 0.25
        if any(token in combined for token in ("скачать", "download", "pdf", "doc", "zip")):
            score += 0.2
        if any(token in combined for token in ("материал", "обсужд", "слушан", "овос", "документац")):
            score += 0.25
        if any(token in absolute_low for token in (".pdf", ".doc", ".docx", ".zip", ".rar", ".7z", ".xls", ".xlsx")):
            score += 0.2
        if title_tokens:
            overlap = len(set(title_tokens[:16]) & set(tokenize(combined)))
            score += min(0.4, overlap * 0.08)

        candidate = RawAssetCandidate(
            url=absolute,
            title=build_candidate_title(link_text, local_context, absolute),
            context=local_context[:2500] if local_context else None,
            source_page_url=page_url,
            source_type="public_share_page",
            score=round(score, 3),
        )
        keep_best_candidate(file_candidates, candidate)

    return sorted(file_candidates.values(), key=lambda item: item.score, reverse=True), dedupe_urls_preserve_order(folder_urls)


def looks_like_share_file_candidate(url_low: str, combined_text: str) -> bool:
    if any(url_low.endswith(ext) for ext in (".pdf", ".doc", ".docx", ".zip", ".rar", ".7z", ".xls", ".xlsx")):
        return True
    if any(token in url_low for token in ("/download", "download=", "files=")):
        return True
    if any(token in combined_text for token in ("pdf", "doc", "docx", "zip", "rar", "7z", "скачать", "download")):
        return True
    return False


def looks_like_share_folder_candidate(url_low: str, combined_text: str) -> bool:
    if any(token in url_low for token in ("/index.php/s/", "/sharing/", "/public.php")) and not any(
        token in url_low for token in ("/download", "download=", "files=")
    ):
        return True
    if any(token in combined_text for token in ("folder", "dir", "каталог", "папк", "directory")):
        return True
    return False
