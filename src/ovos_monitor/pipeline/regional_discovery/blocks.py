from __future__ import annotations

from dataclasses import dataclass

from bs4 import BeautifulSoup, Tag

from ovos_monitor.pipeline.regional_discovery.matcher import MatchCandidate, score_candidate, tokenize
from ovos_monitor.pipeline.regional_discovery.models import ProjectContext


@dataclass
class PageBlock:
    index: int
    title: str | None
    text: str
    html: str
    links: list[str]
    score: float = 0.0


def split_page_into_blocks(soup: BeautifulSoup) -> list[PageBlock]:
    blocks: list[PageBlock] = []
    seen_keys: set[str] = set()
    selectors = ("article", "section", "li", "tr", "div")

    index = 0
    for selector in selectors:
        for node in soup.find_all(selector):
            if not isinstance(node, Tag):
                continue
            text = " ".join(node.get_text(" ", strip=True).split())
            links = extract_block_links(node)
            if len(text) < 80 and len(links) < 2:
                continue
            if len(text) > 12000:
                continue
            if selector == "div" and len(text) < 180 and not links:
                continue
            key = f"{text[:250]}||{'|'.join(link.lower() for link in links[:6])}"
            if key in seen_keys:
                continue
            seen_keys.add(key)
            title = extract_block_title(node)
            blocks.append(
                PageBlock(
                    index=index,
                    title=title,
                    text=text,
                    html=str(node),
                    links=links,
                )
            )
            index += 1
    return blocks


def resolve_project_block(soup: BeautifulSoup, project: ProjectContext) -> PageBlock | None:
    blocks = split_page_into_blocks(soup)
    return select_best_block(blocks, project)


def select_best_block(blocks: list[PageBlock], project: ProjectContext) -> PageBlock | None:
    if not blocks:
        return None

    best_block: PageBlock | None = None
    best_score = 0.0
    for block in blocks:
        score = score_block(block, project)
        if score > best_score:
            best_score = score
            best_block = PageBlock(
                index=block.index,
                title=block.title,
                text=block.text,
                html=block.html,
                links=block.links,
                score=score,
            )

    if best_block is None:
        return None
    if best_block.score < 0.55:
        return None
    return best_block


def score_block(block: PageBlock, project: ProjectContext) -> float:
    candidate_text = " ".join(
        part for part in (block.title, block.text[:3000], " ".join(block.links[:8])) if part
    )
    score = score_candidate(
        project.title,
        project.customer or project.parsed_customer,
        MatchCandidate(title=candidate_text[:4000], url=project.post_url),
    )

    project_tokens = set(tokenize(project.title))
    customer_tokens = set(tokenize(project.customer or project.parsed_customer or ""))
    activity_tokens = set(tokenize(project.parsed_activity_name or ""))
    block_low = block.text.lower()

    overlap = sum(1 for token in project_tokens if token in block_low)
    score += min(0.6, overlap * 0.05)

    customer_overlap = sum(1 for token in customer_tokens if token in block_low)
    if customer_tokens:
        score += min(0.35, customer_overlap * 0.08)

    activity_overlap = sum(1 for token in activity_tokens if token in block_low)
    if activity_tokens:
        score += min(0.25, activity_overlap * 0.06)

    if any(marker in block_low for marker in ("материал", "скачать", "проектн", "оценк", "овос")):
        score += 0.12
    if not block.links:
        score -= 0.2

    return round(max(0.0, score), 3)


def get_block_soup(block: PageBlock) -> BeautifulSoup:
    return BeautifulSoup(block.html, "html.parser")


def extract_block_links(node: Tag) -> list[str]:
    links: list[str] = []
    for link in node.find_all("a"):
        href = (link.get("href") or "").strip()
        if href:
            links.append(href)
    return links


def extract_block_title(node: Tag) -> str | None:
    for tag_name in ("h1", "h2", "h3", "h4", "strong", "b"):
        title_tag = node.find(tag_name)
        if title_tag is None:
            continue
        title = " ".join(title_tag.get_text(" ", strip=True).split())
        if title:
            return title[:500]
    return None


def resolve_project_blocks(soup: BeautifulSoup, project: ProjectContext, *, min_score: float = 0.25) -> list[PageBlock]:
    blocks = split_page_into_blocks(soup)
    scored: list[PageBlock] = []
    for block in blocks:
        score = score_block(block, project)
        if score < min_score:
            continue
        scored.append(
            PageBlock(
                index=block.index,
                title=block.title,
                text=block.text,
                html=block.html,
                links=block.links,
                score=score,
            )
        )
    scored.sort(key=lambda item: item.score, reverse=True)
    return scored


def resolve_candidate_blocks(soup: BeautifulSoup, project: ProjectContext, *, min_score: float = 0.15, limit: int = 8) -> list[PageBlock]:
    blocks = split_page_into_blocks(soup)
    scored: list[PageBlock] = []
    for block in blocks:
        score = score_block(block, project)
        if score < min_score:
            continue
        scored.append(
            PageBlock(
                index=block.index,
                title=block.title,
                text=block.text,
                html=block.html,
                links=block.links,
                score=score,
            )
        )
    scored.sort(key=lambda item: item.score, reverse=True)
    return scored[:limit]
