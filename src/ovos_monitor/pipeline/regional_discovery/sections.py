from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup, Tag

from ovos_monitor.pipeline.regional_discovery.matcher import tokenize


@dataclass
class SectionCandidate:
    url: str
    section_type: str | None
    label: str | None
    context: str | None
    score: float


def extract_section_candidates_from_soup(
    soup: BeautifulSoup,
    page_url: str,
    expected_section_type: str | None = None,
    project_text: str | None = None,
) -> list[SectionCandidate]:
    parsed_page = urlparse(page_url)
    base_netloc = (parsed_page.netloc or "").lower()
    candidates: dict[str, SectionCandidate] = {}
    project_tokens = [token for token in tokenize(project_text or "") if len(token) >= 5][:16]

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
        if absolute.rstrip("/").lower() == page_url.rstrip("/").lower():
            continue
        if looks_like_file_or_article_url(absolute):
            continue

        label = " ".join((link.get_text(" ", strip=True) or "").split()) or None
        context = extract_section_link_context(link, fallback=label)
        section_type = infer_section_type_from_link(label or "", absolute, context or "")
        if section_type is None:
            continue
        score = score_section_candidate(
            url=absolute,
            label=label,
            context=context,
            section_type=section_type,
            expected_section_type=expected_section_type,
            project_tokens=project_tokens,
            link=link,
        )
        if score <= 0:
            continue

        key = absolute.rstrip("/").lower()
        candidate = SectionCandidate(
            url=absolute,
            section_type=section_type,
            label=label,
            context=context,
            score=score,
        )
        current = candidates.get(key)
        if current is None or candidate.score > current.score:
            candidates[key] = candidate

    ranked = sorted(candidates.values(), key=lambda item: item.score, reverse=True)
    return ranked[:8]


def infer_section_type_from_link(text: str, url: str, context: str) -> str | None:
    haystack = " ".join(part for part in (text, context, url) if part).lower()
    if any(token in haystack for token in ("news", "novosti", "новост", "press/news", "media-center/newspress/news")):
        return "news"
    if any(
        token in haystack
        for token in (
            "public-discussions",
            "obshchestvennye-obsuzhdeniya",
            "obshchestvennyeobsuzhdeniya",
            "общественн",
            "обсужден",
        )
    ):
        return "public_discussions"
    if any(token in haystack for token in ("documents", "docs", "document", "документ", "документац")):
        return "documents"
    return None


def score_section_candidate(
    *,
    url: str,
    label: str | None,
    context: str | None,
    section_type: str,
    expected_section_type: str | None,
    project_tokens: list[str] | None = None,
    link: Tag | None = None,
) -> float:
    score = 0.2
    haystack = " ".join(part for part in (label, context, url) if part).lower()
    url_low = url.lower()

    if expected_section_type and section_type == expected_section_type:
        score += 0.45
    if label:
        score += 0.05
    if section_type == "news" and any(token in url_low for token in ("/news/", "/novosti/", "/press/news/", "/media-center/newspress/news/")):
        score += 0.2
    if section_type == "public_discussions" and any(token in url_low for token in ("/public-discussions/", "/obshchestvennye-obsuzhdeniya/", "/obshchestvennyeobsuzhdeniya")):
        score += 0.2
    if section_type == "documents" and any(token in url_low for token in ("/documents/", "/docs/", "/dokument")):
        score += 0.2
    if any(token in haystack for token in ("раздел", "section", "рубрика", "деятельность")):
        score += 0.05
    if project_tokens:
        hits = sum(1 for token in project_tokens if token in haystack)
        score += min(0.28, hits * 0.06)
    if any(token in haystack for token in ("главная", "контакты", "о компании", "обратная связь", "карта сайта")):
        score -= 0.18
    if link is not None:
        score += score_navigation_context(link)
        score += score_footer_penalty(link)
    return round(score, 3)


def looks_like_file_or_article_url(url: str) -> bool:
    low = (url or "").lower()
    if any(low.endswith(ext) for ext in (".pdf", ".doc", ".docx", ".zip", ".rar", ".7z", ".xls", ".xlsx")):
        return True
    if any(token in low for token in ("disk.yandex", "disk.360.yandex", "cloud.mail", "docs.yandex", "download=")):
        return True
    if any(token in low for token in ("obshchestven", "obsuzhden", "uvedomlen", "tpost/", "/media-center/newspress/news/")):
        return True
    return False


def extract_section_link_context(link: Tag, fallback: str | None = None) -> str | None:
    fragments: list[str] = []
    for node in iter_section_context_nodes(link):
        text = " ".join((node.get_text(" ", strip=True) or "").split())
        if text:
            fragments.append(text[:800])
    if not fragments:
        return fallback
    merged = " | ".join(fragments)
    return merged[:1600]


def iter_section_context_nodes(link: Tag):
    yielded: set[int] = set()
    if link.parent is not None:
        yielded.add(id(link.parent))
        yield link.parent
    for ancestor in link.parents:
        if not isinstance(ancestor, Tag):
            continue
        if id(ancestor) in yielded:
            continue
        tag_name = (ancestor.name or "").lower()
        classes = " ".join(ancestor.get("class") or []).lower()
        role = (ancestor.get("role") or "").lower()
        if tag_name in {"nav", "header", "aside", "menu", "ul"}:
            yielded.add(id(ancestor))
            yield ancestor
            continue
        if any(token in classes for token in ("menu", "nav", "navbar", "breadcrumb", "breadcrumbs", "sidebar", "catalog", "section")):
            yielded.add(id(ancestor))
            yield ancestor
            continue
        if role in {"navigation", "menu"}:
            yielded.add(id(ancestor))
            yield ancestor


def score_navigation_context(link: Tag) -> float:
    score = 0.0
    for ancestor in link.parents:
        if not isinstance(ancestor, Tag):
            continue
        tag_name = (ancestor.name or "").lower()
        classes = " ".join(ancestor.get("class") or []).lower()
        role = (ancestor.get("role") or "").lower()
        if tag_name in {"nav", "menu"} or role == "navigation":
            score += 0.18
            break
        if tag_name == "ol" and any(token in classes for token in ("breadcrumb", "breadcrumbs")):
            score += 0.14
            break
        if tag_name in {"header", "aside"}:
            score += 0.08
        if any(token in classes for token in ("menu", "nav", "navbar", "sidebar", "catalog")):
            score += 0.12
            break
        if any(token in classes for token in ("breadcrumb", "breadcrumbs")):
            score += 0.1
            break
    return min(0.22, score)


def score_footer_penalty(link: Tag) -> float:
    penalty = 0.0
    for ancestor in link.parents:
        if not isinstance(ancestor, Tag):
            continue
        tag_name = (ancestor.name or "").lower()
        classes = " ".join(ancestor.get("class") or []).lower()
        role = (ancestor.get("role") or "").lower()
        if tag_name == "footer" or role == "contentinfo":
            penalty -= 0.18
            break
        if any(token in classes for token in ("footer", "copyright", "bottom-nav", "bottom_menu")):
            penalty -= 0.14
            break
    return penalty
