from __future__ import annotations

import base64
import json
import logging
import re
from pathlib import Path
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup

from ovos_monitor.core.config import AppConfig
from ovos_monitor.core.url_normalization import normalize_known_source_url
from ovos_monitor.pipeline.regional_discovery.assets import (
    extract_public_share_entries,
    extract_raw_assets_from_block,
    extract_raw_assets_from_soup,
    rank_raw_asset_candidates,
)
from ovos_monitor.pipeline.regional_discovery.blocks import get_block_soup, resolve_candidate_blocks, resolve_project_block
from ovos_monitor.pipeline.regional_discovery.asset_classifier import (
    RawAssetCandidate,
    classify_assets,
    classify_asset,
    looks_like_material_delivery_url,
    select_material_assets,
    select_primary_asset,
)
from ovos_monitor.pipeline.regional_discovery.files import (
    extract_domain_like_urls_from_text,
    extract_notice_hyperlinks_from_response,
    extract_notice_text_from_response,
    extract_urls_from_text,
)
from ovos_monitor.pipeline.regional_discovery.matcher import MatchCandidate, score_candidate, tokenize
from ovos_monitor.pipeline.regional_discovery.models import DiscoveryResult, ProjectContext
from ovos_monitor.pipeline.regional_discovery.profiles import load_region_profiles
from ovos_monitor.pipeline.regional_discovery.resolvers import (
    FlatBulletinResolver,
    MurmanskNoticeListResolver,
    NoticeFileListResolver,
    RegistryBlocksResolver,
    RegistryDetailPagesResolver,
    SpbRegistryResolver,
)
from ovos_monitor.pipeline.regional_discovery.search import (
    build_site_search_request_urls,
    build_site_search_urls,
    find_search_next_page_urls,
    iter_site_search_pages,
)
from ovos_monitor.pipeline.regional_discovery.sections import extract_section_candidates_from_soup
from ovos_monitor.pipeline.regional_discovery.snapshot_sources import fetch_url, load_snapshot_response
from ovos_monitor.pipeline.regional_discovery.url_rules import (
    FILE_EXTENSIONS,
    is_generic_navigation_path,
    looks_like_public_share_url,
    looks_like_trusted_share_url,
)

LOGGER = logging.getLogger(__name__)


RESOLVERS = {
    "murmansk_notice_list": MurmanskNoticeListResolver(),
    "notice_file_list": NoticeFileListResolver(),
    "registry_blocks": RegistryBlocksResolver(),
    "registry_detail_pages": RegistryDetailPagesResolver(),
    "flat_bulletin": FlatBulletinResolver(),
    "spb_registry": SpbRegistryResolver(),
}


def resolve_materials_via_region(
    session,
    cfg: AppConfig,
    project: ProjectContext,
) -> DiscoveryResult:
    profiles_path = resolve_profiles_path(cfg)
    if profiles_path is None or not profiles_path.exists():
        return DiscoveryResult(status="none", reason="region_profiles_missing")

    profiles = load_region_profiles(str(profiles_path))
    region_key = normalize_region_lookup_key(project.region)
    profile = profiles.get(region_key)
    if profile is None:
        return DiscoveryResult(status="none", reason="no_region_profile")

    resolver = RESOLVERS.get(profile.resolver)
    if resolver is None:
        return DiscoveryResult(status="none", reason=f"unknown_resolver:{profile.resolver}")

    try:
        result = resolver.resolve(session=session, cfg=cfg, profile=profile, project=project)
    except Exception as exc:
        error_reason = classify_resolver_exception(exc, profile.resolver)
        LOGGER.warning(
            "Regional discovery failed announcement_id=%s region=%s resolver=%s reason=%s error=%s",
            project.announcement_id,
            project.region,
            profile.resolver,
            error_reason,
            exc,
        )
        return DiscoveryResult(status="none", reason=error_reason)

    if project.title:
        existing = " ".join(part for part in (result.matched_title, result.matched_snippet) if part)
        if project.title not in existing:
            result.matched_snippet = project.title

    if result.status == "notice_file" and result.notice_file_url:
        try:
            result = promote_notice_file_to_direct(session, cfg, result)
        except Exception as exc:
            LOGGER.warning(
                "Notice file promotion failed source_url=%s error=%s",
                result.notice_file_url,
                exc,
            )
            result.reason = "notice_file_promotion_error"
    if result.status == "project_page" and result.project_page_url:
        try:
            result = promote_project_page_to_direct(session, cfg, result)
        except Exception as exc:
            LOGGER.warning(
                "Project page promotion failed project_page_url=%s error=%s",
                result.project_page_url,
                exc,
            )
            result.reason = "project_page_promotion_error"
    return result


def resolve_materials_entrypoint(
    session,
    cfg: AppConfig,
    project: ProjectContext,
    entrypoint_url: str,
    source: str = "ovos",
) -> DiscoveryResult:
    url = normalize_known_source_url((entrypoint_url or "").strip())
    if not url:
        return DiscoveryResult(status="none", reason="empty_entrypoint")

    is_public_share = is_public_share_page_url(url)
    is_project_page = looks_like_project_page_url(url)
    is_direct_material = looks_like_direct_material_entry_url(url)

    result = DiscoveryResult(
        status="project_page" if is_public_share or is_project_page or not is_direct_material else "direct_single",
        source_type=source,
        source_url=url,
        project_page_url=url if is_public_share or is_project_page or not is_direct_material else None,
        direct_materials_url=url if is_direct_material and not is_project_page and not is_public_share else None,
        matched_title=project.title,
        matched_snippet=project.title,
        confidence=0.6,
        reason="entrypoint_from_source",
    )
    if result.project_page_url and not result.section_type:
        result.section_type, result.section_hint = infer_section_hint_from_url(result.project_page_url)

    if looks_like_notice_artifact_url(url):
        result.status = "notice_file"
        result.notice_file_url = url
        result.project_page_url = None
        result.direct_materials_url = None

    if result.status == "notice_file" and result.notice_file_url:
        try:
            result = promote_notice_file_to_direct(session, cfg, result)
        except Exception as exc:
            LOGGER.warning("Entrypoint notice promotion failed url=%s error=%s", url, exc)
            result.reason = "entrypoint_notice_promotion_error"
        return ensure_direct_result_assets(result)

    if result.status == "project_page" and result.project_page_url:
        try:
            result = promote_project_page_to_direct(session, cfg, result)
        except Exception as exc:
            LOGGER.warning("Entrypoint project page promotion failed url=%s error=%s", url, exc)
            result.reason = "entrypoint_project_page_promotion_error"
        return ensure_direct_result_assets(result)

    return ensure_direct_result_assets(result)


def classify_resolver_exception(exc: Exception, resolver_name: str) -> str:
    if isinstance(exc, requests.exceptions.SSLError):
        return f"resolver_error:ssl:{resolver_name}"
    if isinstance(exc, (requests.exceptions.ConnectTimeout, requests.exceptions.ReadTimeout, requests.exceptions.Timeout)):
        return f"resolver_error:timeout:{resolver_name}"
    if isinstance(exc, requests.exceptions.HTTPError):
        response = getattr(exc, "response", None)
        status_code = getattr(response, "status_code", None)
        if status_code:
            return f"resolver_error:http_{status_code}:{resolver_name}"
        return f"resolver_error:http:{resolver_name}"
    if isinstance(exc, requests.exceptions.RequestException):
        return f"resolver_error:network:{resolver_name}"
    return f"resolver_error:bug:{resolver_name}"


def promote_notice_file_to_direct(session, cfg: AppConfig, result: DiscoveryResult) -> DiscoveryResult:
    response = fetch_url(session, cfg, result.notice_file_url)
    response.raise_for_status()
    text = extract_notice_text_from_response(response)
    urls = [url for url in extract_urls_from_text(text) if "o-v-o-s.ru" not in url.lower()]
    urls.extend(
        url for url in extract_notice_hyperlinks_from_response(response)
        if "o-v-o-s.ru" not in url.lower()
    )
    urls = dedupe_urls_preserve_order(urls)
    ranked = rank_notice_urls(urls, text=text, result=result, contexts=build_notice_url_contexts(text, urls))
    if ranked:
        top_url = ranked[0][1]
        if looks_like_project_page_url(top_url):
            result.status = "project_page"
            result.project_page_url = top_url
            result.section_type, result.section_hint = infer_section_hint(text)
            result.reason = "project_page_extracted_from_notice_file"
            result.confidence = max(result.confidence, min(0.8, ranked[0][0]))
        else:
            result.status = "direct"
            result.direct_materials_url = top_url
            result.reason = "materials_url_extracted_from_notice_file"
            result.confidence = max(result.confidence, min(0.95, ranked[0][0]))
        return result

    domain_urls = [
        url
        for url in extract_domain_like_urls_from_text(text)
        if "o-v-o-s.ru" not in url.lower()
    ]
    ranked_domains = rank_notice_urls(
        domain_urls,
        text=text,
        result=result,
        contexts=build_notice_url_contexts(text, domain_urls),
    )
    if ranked_domains:
        result.status = "project_page"
        result.project_page_url = normalize_notice_project_page_url(ranked_domains[0][1], text)
        result.section_type, result.section_hint = infer_section_hint(text)
        result.reason = "project_page_extracted_from_notice_file"
        result.confidence = max(result.confidence, min(0.8, ranked_domains[0][0]))
    return result


def ensure_direct_result_assets(result: DiscoveryResult) -> DiscoveryResult:
    if result.asset_urls:
        return result
    if result.direct_materials_url and result.status.startswith("direct"):
        asset = classify_asset(
            RawAssetCandidate(
                url=result.direct_materials_url,
                title=result.matched_title,
                context=result.matched_snippet,
                source_page_url=result.source_url or result.project_page_url or result.direct_materials_url,
                source_type=result.source_type or "entrypoint",
                score=result.confidence or 0.5,
            )
        )
        result.asset_urls = [asset.as_dict()]
    return result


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


def resolve_profiles_path(cfg: AppConfig) -> Path | None:
    file_name = cfg.fallback.region_profiles_file
    if not file_name:
        return None
    path = Path(file_name)
    if path.is_absolute():
        return path
    root = Path.cwd()
    return (root / "config" / path.name).resolve() if not path.exists() else path.resolve()


def normalize_region_lookup_key(value: str | None) -> str:
    raw = (value or "").strip().lower()
    raw = raw.replace("ё", "е")
    raw = re.sub(r"\s*-\s*заказчик:.*$", "", raw)
    raw = re.sub(r"\s*-\s*инициатор:.*$", "", raw)
    raw = re.sub(r"\s*-\s*исполнитель:.*$", "", raw)
    raw = re.sub(r"\s+", " ", raw).strip()

    aliases = {
        "янао": "ямало-ненецкий автономный округ",
        "чукотка": "чукотский автономный округ",
        "спб": "санкт-петербург",
        "г. санкт-петербург": "санкт-петербург",
        "санкт петербург": "санкт-петербург",
    }
    return aliases.get(raw, raw)


def rank_notice_urls(
    urls: list[str],
    text: str,
    result: DiscoveryResult,
    contexts: dict[str, str] | None = None,
) -> list[tuple[float, str]]:
    ranked: list[tuple[float, str]] = []
    title_tokens = tokenize(result.matched_title or "")
    text_low = (text or "").lower()
    for url in urls:
        context = ""
        if contexts:
            context = contexts.get(url.lower(), "")
        score = score_notice_url(url, text_low=text_low, title_tokens=title_tokens, local_context=context)
        if score > 0:
            ranked.append((score, url))
    ranked.sort(key=lambda item: item[0], reverse=True)
    return ranked


def score_notice_url(url: str, text_low: str, title_tokens: list[str], local_context: str = "") -> float:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    path = (parsed.path or "").lower()
    url_low = url.lower()
    context_low = (local_context or "").lower()
    score = 0.0

    if looks_like_trusted_share_url(url) or "share" in host or "sharing" in host:
        score += 0.7
    if any(token in url_low for token in FILE_EXTENSIONS):
        score += 0.45
    if any(
        token in url_low
        for token in ("ovos", "обсуж", "obsuzhden", "obshchestven", "discussion", "public", "material", "материал")
    ):
        score += 0.25
    if any(token in url_low for token in ("news", "novosti", "zato-a.ru", "ecoexp.ru")):
        score += 0.18
    if any(token in path for token in ("public_debate", "pravoprimen", "kontrol", "nadzor", "news", "notifications")):
        score -= 0.2
    if host.endswith("gov-murman.ru") and "apatity.gov-murman.ru" in host:
        score -= 0.35
    if parsed.query:
        score += 0.05

    title_hits = 0
    for token in title_tokens[:10]:
        if len(token) < 5:
            continue
        if token in url_low:
            title_hits += 1
        elif token in text_low[max(0, text_low.find(url_low[:20])):]:
            title_hits += 0
    score += min(0.3, 0.06 * title_hits)

    if any(marker in text_low for marker in ("материалы доступны", "объект общественного обсуждения", "доступны по ссылке")):
        score += 0.1
    if "в сети" in text_low and "по ссылке" in text_low:
        score += 0.1
    if any(marker in text_low for marker in ("в разделе «новости»", 'в разделе "новости"', "в разделе «общественные обсуждения»", 'в разделе "общественные обсуждения"')):
        score += 0.18

    if any(
        marker in context_low
        for marker in (
            "доступ к объекту общественных обсуждений обеспечивается",
            "в сети интернет по ссылке",
            "объекту общественных обсуждений обеспечивается",
            "ознакомления",
            "ознакомление",
        )
    ):
        score += 0.45
    if "по ссылке" in context_low and "в сети" in context_low:
        score += 0.25
    if any(marker in context_low for marker in ("форма обратной связи", "вносить предложения", "замечания", "reception")):
        score -= 0.45
    if any(marker in context_low for marker in ("комитет", "комитета")) and "press/news" not in url_low:
        score -= 0.15
    if any(marker in url_low for marker in ("/reception/", "/kontaknajainfo/reception/")):
        score -= 0.55
    if "kpr.lenobl.ru/ru/deiatelnost/obshestvennye-obsuzhdeniya" in url_low and "по ссылке" not in context_low:
        score -= 0.5

    return round(score, 3)


def build_notice_url_contexts(text: str, urls: list[str]) -> dict[str, str]:
    text_norm = " ".join((text or "").split())
    text_low = text_norm.lower()
    result: dict[str, str] = {}
    for url in urls:
        key = (url or "").strip().lower()
        if not key:
            continue
        idx = text_low.find(key)
        if idx < 0:
            result[key] = ""
            continue
        start = max(0, idx - 220)
        end = min(len(text_norm), idx + len(url) + 120)
        result[key] = text_norm[start:end]
    return result


def looks_like_project_page_url(url: str) -> bool:
    parsed = urlparse(url)
    path = (parsed.path or "").strip("/")
    low = url.lower()
    if any(low.endswith(ext) for ext in (".pdf", ".doc", ".docx", ".zip", ".rar", ".7z")):
        return False
    if any(
        token in low
        for token in (
            "disk.yandex",
            "disk.360.yandex",
            "cloud.mail",
            "docs.yandex",
            "bitrix24",
            "sharing",
            "/download",
        )
    ):
        return False
    if not path:
        return True
    if path in {"news", "novosti", "documents", "public", "docs"}:
        return True
    if any(token in low for token in ("/press/news/", "/news/", "/novosti/", "/public-discussions/", "/category/news")):
        return True
    return False


def looks_like_file_asset_url(url: str) -> bool:
    low = (url or "").lower().strip()
    if not low:
        return False
    return any(low.endswith(ext) for ext in (".pdf", ".doc", ".docx", ".zip", ".rar", ".7z", ".xls", ".xlsx"))


def should_promote_file_like_candidate(url: str | None, result: DiscoveryResult) -> bool:
    candidate = (url or "").strip()
    if not looks_like_file_asset_url(candidate):
        return False

    candidate_low = candidate.lower()
    positive_markers = (
        "ovos",
        "оос",
        "оос",
        "moos",
        "моос",
        "pmoos",
        "материал",
        "обсужд",
        "слушан",
        "проект",
        "документац",
        "том",
        "книга",
    )
    negative_markers = (
        "договор",
        "dogovor",
        "contract",
        "соглашен",
        "услуг",
        "tariff",
        "price",
        "commercial",
    )

    if any(marker in candidate_low for marker in negative_markers):
        return False
    if any(marker in candidate_low for marker in positive_markers):
        return True

    project_text = " ".join(part for part in (result.matched_title, result.matched_snippet) if part)
    project_tokens = [token for token in tokenize(project_text) if len(token) >= 5]
    if not project_tokens:
        return False

    candidate_tokens = set(tokenize(candidate))
    overlap = sum(1 for token in project_tokens[:16] if token in candidate_tokens)
    return overlap >= 2


def looks_like_direct_material_entry_url(url: str) -> bool:
    return looks_like_material_delivery_url(url)


def normalize_notice_project_page_url(url: str, text: str) -> str:
    low = (url or "").lower()
    return url


def build_browser_headers(url: str, referer: str | None = None) -> dict[str, str]:
    parsed = urlparse(url)
    origin = f"{parsed.scheme}://{parsed.netloc}" if parsed.scheme and parsed.netloc else ""
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/133.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
    }
    if origin:
        headers["Origin"] = origin
    if referer:
        headers["Referer"] = referer
    return headers


def is_generic_navigation_url(url: str) -> bool:
    parsed = urlparse(url)
    path = (parsed.path or "").strip("/").lower()
    if not path:
        return True
    return is_generic_navigation_path(path)


def is_public_share_page_url(url: str) -> bool:
    return looks_like_public_share_url(url)


def is_public_share_page_fallback_candidate(url: str) -> bool:
    low = (url or "").lower().strip()
    if not low:
        return False
    if "server.ecosky.org/sharing/" in low:
        return True
    return False


def get_public_share_root(url: str) -> str:
    parsed = urlparse(url)
    base = f"{parsed.scheme}://{parsed.netloc}"
    path = parsed.path or ""
    bitrix_match = re.search(r"(/[^/]+\.bitrix24\.ru/docs/pub/[^/?#]+)", path, flags=re.IGNORECASE)
    if parsed.netloc.lower() == "bitrix24public.com" and bitrix_match:
        return f"{base}{bitrix_match.group(1)}"
    bitrix_direct_match = re.search(r"(/docs/pub/[^/?#]+)", path, flags=re.IGNORECASE)
    if parsed.netloc.lower().endswith(".bitrix24.ru") and bitrix_direct_match:
        return f"{base}{bitrix_direct_match.group(1)}"
    if parsed.netloc.lower().endswith(".bitrix24.ru") and "/~" in path:
        return f"{base}{path.split('?', 1)[0]}"
    for pattern in (r"(/index\.php/s/[^/?#]+)", r"(/sharing/[^/?#]+)"):
        match = re.search(pattern, path, flags=re.IGNORECASE)
        if match:
            return f"{base}{match.group(1)}"
    if "public.php" in path.lower():
        return f"{base}{path}"
    return base


def is_same_public_share_root(root_url: str, candidate_url: str) -> bool:
    root = get_public_share_root(root_url).rstrip("/").lower()
    candidate = get_public_share_root(candidate_url).rstrip("/").lower()
    return root == candidate


def extract_public_share_archive_url(soup: BeautifulSoup, page_url: str) -> str | None:
    if "bitrix24public.com" in (page_url or "").lower() or ".bitrix24.ru/" in (page_url or "").lower():
        return None
    node = soup.find("input", {"id": "initial-state-core-public-page-menu"})
    encoded = (node.get("value") or "").strip() if node else ""
    if encoded:
        try:
            payload = base64.b64decode(encoded).decode("utf-8")
            items = json.loads(payload)
            if isinstance(items, list):
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    href = (item.get("href") or "").strip()
                    item_id = (item.get("id") or "").strip().lower()
                    label = (item.get("label") or "").strip().lower()
                    if href and ("accept=zip" in href.lower() or item_id == "download" or "download" in label):
                        return urljoin(page_url, href)
        except Exception as exc:
            LOGGER.info("Failed to decode public share page menu page_url=%s error=%s", page_url, exc)

    token_node = soup.find("input", {"id": "initial-state-files_sharing-sharingToken"})
    encoded_token = (token_node.get("value") or "").strip() if token_node else ""
    if not encoded_token:
        return None
    try:
        token = json.loads(base64.b64decode(encoded_token).decode("utf-8"))
    except Exception:
        return None
    parsed = urlparse(page_url)
    if not token:
        return None
    return f"{parsed.scheme}://{parsed.netloc}/public.php/dav/files/{token}/?accept=zip"


def crawl_public_share_tree(
    session,
    cfg: AppConfig,
    root_url: str,
    result: DiscoveryResult,
    *,
    initial_soup: BeautifulSoup | None = None,
    max_depth: int = 3,
    max_pages: int = 20,
) -> list[RawAssetCandidate]:
    visited: set[str] = set()
    queue: list[tuple[str, int, BeautifulSoup | None]] = [(root_url, 0, initial_soup)]
    collected: dict[str, RawAssetCandidate] = {}
    pages_visited = 0

    while queue and pages_visited < max_pages:
        current_url, depth, cached_soup = queue.pop(0)
        current_key = current_url.rstrip("/").lower()
        if current_key in visited:
            continue
        if depth > max_depth:
            continue
        if not is_same_public_share_root(root_url, current_url):
            continue
        visited.add(current_key)

        try:
            if cached_soup is None:
                response = fetch_url(
                    session,
                    cfg,
                    current_url,
                    headers=build_browser_headers(current_url, referer=root_url),
                )
                response.raise_for_status()
                response.encoding = response.encoding or response.apparent_encoding or "utf-8"
                soup = BeautifulSoup(response.text, "html.parser")
            else:
                soup = cached_soup
        except Exception as exc:
            LOGGER.info(
                "Public share traversal fetch failed root_url=%s current_url=%s depth=%s error=%s",
                root_url,
                current_url,
                depth,
                exc,
            )
            continue

        pages_visited += 1
        files, folders = extract_public_share_entries(soup, current_url, result)
        files = prefer_individual_share_files(files)
        for candidate in files:
            existing = collected.get(candidate.url.rstrip("/").lower())
            if existing is None or candidate.score > existing.score:
                collected[candidate.url.rstrip("/").lower()] = candidate

        LOGGER.info(
            "Public share traversal root_url=%s current_url=%s depth=%s pages_visited=%s files=%s folders=%s",
            root_url,
            current_url,
            depth,
            pages_visited,
            len(files),
            len(folders),
        )

        if depth >= max_depth:
            continue
        for folder_url in folders:
            folder_key = folder_url.rstrip("/").lower()
            if folder_key in visited:
                continue
            if not is_same_public_share_root(root_url, folder_url):
                continue
            queue.append((folder_url, depth + 1, None))

    return sorted(collected.values(), key=lambda item: item.score, reverse=True)


def promote_project_page_to_direct(session, cfg: AppConfig, result: DiscoveryResult) -> DiscoveryResult:
    weak_file_candidate_url: str | None = None
    source_listing_context = looks_like_section_listing_url(result.source_url or result.project_page_url or "", result.section_type)

    if should_promote_file_like_candidate(result.project_page_url, result):
        if not source_listing_context:
            LOGGER.info(
                "Project page direct file fast-path promoted source_url=%s project_page_url=%s",
                result.source_url,
                result.project_page_url,
            )
            result.status = "direct_single"
            result.direct_materials_url = result.project_page_url
            result.reason = "file_like_project_page_url_promoted_to_direct"
            result.confidence = max(result.confidence, 0.85)
            return result
        weak_file_candidate_url = result.project_page_url
    if looks_like_file_asset_url(result.project_page_url):
        weak_file_candidate_url = result.project_page_url

    handoff_url = resolve_section_handoff_url(session, cfg, result)
    handoff_listing_context = looks_like_section_listing_url(handoff_url, result.section_type)
    if should_promote_file_like_candidate(handoff_url, result):
        if not handoff_listing_context:
            LOGGER.info(
                "Project page fast-path promoted to direct source_url=%s handoff_url=%s",
                result.source_url,
                handoff_url,
            )
            result.project_page_url = handoff_url
            result.status = "direct_single"
            result.direct_materials_url = handoff_url
            result.reason = "file_like_project_page_url_promoted_to_direct"
            result.confidence = max(result.confidence, 0.85)
            return result
        weak_file_candidate_url = weak_file_candidate_url or handoff_url
    if looks_like_file_asset_url(handoff_url):
        weak_file_candidate_url = weak_file_candidate_url or handoff_url
        fallback_page_url = (result.source_url or result.notice_file_url or "").strip()
        if not fallback_page_url or looks_like_file_asset_url(fallback_page_url):
            result.reason = "weak_file_candidate_kept_search_stopped"
            return result
        handoff_url = fallback_page_url
        result.handoff_url = handoff_url

    response = fetch_url(
        session,
        cfg,
        handoff_url,
        headers=build_browser_headers(handoff_url, referer=result.notice_file_url or result.source_url),
    )
    response.raise_for_status()
    response.encoding = response.encoding or response.apparent_encoding or "utf-8"
    handoff_url = (getattr(response, "url", None) or handoff_url).strip() or handoff_url
    soup = BeautifulSoup(response.text, "html.parser")
    if is_public_share_page_url(handoff_url):
        folderish_links = 0
        downloadable_links = 0
        for link in soup.find_all("a"):
            href = (link.get("href") or "").strip().lower()
            if not href:
                continue
            if any(token in href for token in ("/download", "download=", "files=", "/f/")):
                downloadable_links += 1
            if any(token in href for token in ("/index.php/s/", "/public.php", "/sharing/", "/folder", "/dir")):
                folderish_links += 1
        LOGGER.info(
            "Public share page detected announcement_source=%s handoff_url=%s title=%s anchors=%s downloadable_links=%s folderish_links=%s",
            result.source_url,
            handoff_url,
            soup.title.get_text(" ", strip=True)[:200] if soup.title else "",
            len(soup.find_all("a")),
            downloadable_links,
            folderish_links,
        )
        archive_url = extract_public_share_archive_url(soup, handoff_url)
        if archive_url:
            LOGGER.info(
                "Public share archive fast-path announcement_source=%s handoff_url=%s archive_url=%s",
                result.source_url,
                handoff_url,
                archive_url,
            )
            result.asset_urls = [
                classify_asset(
                    RawAssetCandidate(
                        url=archive_url,
                        title=result.matched_title,
                        context=result.matched_snippet,
                        source_page_url=handoff_url,
                        source_type="public_share_archive",
                        score=max(result.confidence, 0.9),
                    )
                ).as_dict()
            ]
            result.direct_materials_url = archive_url
            result.status = "direct_single"
            result.reason = "public_share_archive_url_extracted"
            result.confidence = max(result.confidence, 0.9)
            return result
        share_assets = crawl_public_share_tree(
            session=session,
            cfg=cfg,
            root_url=handoff_url,
            result=result,
            initial_soup=soup,
        )
        selected_share_assets = filter_assets_by_project_markers(select_material_assets(classify_assets(share_assets)), result)
        LOGGER.info(
            "Public share traversal selection announcement_source=%s handoff_url=%s crawled_assets=%s selected_assets=%s",
            result.source_url,
            handoff_url,
            len(share_assets),
            len(selected_share_assets),
        )
        if selected_share_assets:
            primary_asset = select_primary_asset(selected_share_assets)
            if primary_asset is not None:
                result.asset_urls = [asset.as_dict() for asset in selected_share_assets]
                result.direct_materials_url = primary_asset.url
                result.status = "direct_multi" if len(selected_share_assets) > 1 else "direct_single"
                result.reason = "materials_assets_extracted_from_public_share"
                result.confidence = max(result.confidence, min(0.95, primary_asset.priority))
                return result
        if downloadable_links > 0 or folderish_links > 0 or is_public_share_page_fallback_candidate(handoff_url):
            LOGGER.info(
                "Public share page fallback promoted announcement_source=%s handoff_url=%s",
                result.source_url,
                handoff_url,
            )
            result.direct_materials_url = handoff_url
            result.status = "direct_single"
            result.reason = "public_share_page_promoted_to_direct"
            result.confidence = max(result.confidence, 0.78)
            return result
    if looks_like_section_listing_url(handoff_url, result.section_type):
        article_url = find_matching_article_url(session=session, cfg=cfg, soup=soup, page_url=handoff_url, result=result)
        if not article_url:
            article_url = find_matching_article_via_site_search(session, cfg, result, handoff_url)
        if article_url and article_url.rstrip("/").lower() != handoff_url.rstrip("/").lower():
            article_response = fetch_url(
                session,
                cfg,
                article_url,
                headers=build_browser_headers(article_url, referer=handoff_url),
            )
            article_response.raise_for_status()
            article_response.encoding = article_response.encoding or article_response.apparent_encoding or "utf-8"
            result.project_page_url = article_url
            soup = BeautifulSoup(article_response.text, "html.parser")
            handoff_url = article_url

    project_context = build_project_context_from_result(result)
    block = resolve_project_block(soup, project_context)
    page_score, _ = score_route_candidate_page_soup(
        soup,
        handoff_url,
        result,
        project_context,
        include_article_lookup=False,
    )

    raw_assets = extract_page_asset_candidates(
        soup=soup,
        page_url=handoff_url,
        result=result,
        block=block,
    )
    if weak_file_candidate_url:
        raw_assets.append(
            RawAssetCandidate(
                url=weak_file_candidate_url,
                title=None,
                context=None,
                source_page_url=handoff_url,
                source_type="project_page_weak_file_candidate",
                score=0.2,
            )
        )
    if is_public_share_page_url(handoff_url):
        LOGGER.info(
            "Public share asset extraction announcement_source=%s handoff_url=%s raw_assets=%s selected_assets=%s weak_file_candidate=%s",
            result.source_url,
            handoff_url,
            len(raw_assets),
            len(select_material_assets(classify_assets(raw_assets))),
            bool(weak_file_candidate_url),
        )
    selected_assets = select_material_assets(classify_assets(raw_assets))
    selected_assets = filter_assets_by_project_markers(selected_assets, result)
    if selected_assets:
        primary_asset = select_primary_asset(selected_assets)
        if primary_asset is not None:
            result.asset_urls = [asset.as_dict() for asset in selected_assets]
            result.direct_materials_url = primary_asset.url
            result.status = "direct_multi" if len(selected_assets) > 1 else "direct_single"
            result.reason = "materials_assets_extracted_from_project_page"
            result.confidence = max(result.confidence, min(0.95, primary_asset.priority))
            return result
    ranked = rank_project_page_links(
        soup=soup,
        page_url=handoff_url,
        result=result,
        block=block,
    )
    if not ranked:
        article_url = find_matching_article_url(session=session, cfg=cfg, soup=soup, page_url=handoff_url, result=result)
        if article_url:
            result.project_page_url = article_url
            result.reason = "project_page_found_in_section"
            return result
        article_url = find_matching_article_via_site_search(session, cfg, result, handoff_url)
        if article_url:
            result.project_page_url = article_url
            result.reason = "project_page_found_via_site_search"
            return result
        return result
    top_url = ranked[0][1]
    if should_keep_as_project_page(ranked, top_url, block=block, page_score=page_score):
        return result
    if not looks_like_direct_material_entry_url(top_url):
        return result
    if is_generic_navigation_url(top_url):
        article_url = find_matching_article_url(session=session, cfg=cfg, soup=soup, page_url=handoff_url, result=result)
        if article_url:
            result.project_page_url = article_url
            return result
        article_url = find_matching_article_via_site_search(session, cfg, result, handoff_url)
        if article_url:
            result.project_page_url = article_url
            result.reason = "project_page_found_via_site_search"
            return result
        return result
    result.status = "direct"
    result.direct_materials_url = top_url
    result.reason = "materials_url_extracted_from_project_page"
    result.confidence = max(result.confidence, min(0.95, ranked[0][0]))
    return result


def build_project_context_from_result(result: DiscoveryResult) -> ProjectContext:
    project_text = result.matched_title or result.matched_snippet or ""
    return ProjectContext(
        announcement_id=0,
        title=project_text,
        region="",
        customer=None,
        post_url=result.source_url or result.project_page_url or "",
        parsed_activity_name=result.matched_title,
    )


def extract_page_asset_candidates(
    soup: BeautifulSoup,
    page_url: str,
    result: DiscoveryResult,
    block=None,
) -> list[RawAssetCandidate]:
    if block is not None:
        return extract_raw_assets_from_block(
            block=block,
            page_url=page_url,
            result=result,
            is_generic_navigation_url=is_generic_navigation_url,
            looks_like_direct_material_entry_url=looks_like_direct_material_entry_url,
            score_notice_url=score_notice_url,
            build_notice_url_contexts=build_notice_url_contexts,
        )
    return extract_raw_assets_from_soup(
        soup=soup,
        page_url=page_url,
        result=result,
        is_generic_navigation_url=is_generic_navigation_url,
        looks_like_direct_material_entry_url=looks_like_direct_material_entry_url,
        score_notice_url=score_notice_url,
        build_notice_url_contexts=build_notice_url_contexts,
    )


def rank_project_page_links(
    soup: BeautifulSoup,
    page_url: str,
    result: DiscoveryResult,
    block=None,
) -> list[tuple[float, str]]:
    return rank_raw_asset_candidates(
        extract_page_asset_candidates(soup=soup, page_url=page_url, result=result, block=block)
    )


def get_discovery_match_text(result: DiscoveryResult) -> str:
    return " ".join(part for part in (result.matched_title, result.matched_snippet) if part).strip()


def score_route_link_candidate(
    result: DiscoveryResult,
    url: str,
    link_text: str,
    *,
    block=None,
) -> float:
    score = score_news_article_candidate(get_discovery_match_text(result), link_text, url)
    if block is not None:
        score += min(0.25, getattr(block, "score", 0.0) * 0.1)
    if looks_like_notice_artifact_url(url):
        score -= 0.2
    if is_generic_navigation_url(url):
        score -= 0.2
    return round(score, 3)


def score_block_link_candidate(
    result: DiscoveryResult,
    url: str,
    link_text: str,
    *,
    block=None,
) -> float:
    score = score_route_link_candidate(result, url, link_text, block=block)
    block_score = getattr(block, "score", 0.0) if block is not None else 0.0
    if block is not None:
        score += min(0.3, block_score * 0.12)
        block_text = " ".join(part for part in (getattr(block, "title", None), getattr(block, "text", None)) if part).lower()
        if any(token in block_text for token in ("материал", "документац", "общественн", "обсуждени", "овос")):
            score += 0.15
        if any(token in block_text for token in ("уведомлен", "опросный лист", "анкета", "протокол")):
            score -= 0.15

    text_low = (link_text or "").lower()
    url_low = (url or "").lower()
    if any(token in text_low for token in ("материалы", "документация", "общественные обсуждения", "овос")):
        score += 0.15
    if any(token in url_low for token in ("obshchestven", "obsuzhden", "dokument", "ovos", "plrn", "vbr")):
        score += 0.08
    if any(token in text_low for token in ("читать далее", "подробнее", "далее", "перейти")):
        score -= 0.08
    return round(score, 3)


def score_route_candidate_page_soup(
    soup: BeautifulSoup,
    candidate_url: str,
    result: DiscoveryResult,
    project: ProjectContext,
    *,
    include_article_lookup: bool = True,
) -> tuple[float, object | None]:
    block = resolve_project_block(soup, project)
    score = 0.15
    if candidate_url.rstrip("/").lower() == (result.project_page_url or "").rstrip("/").lower():
        score += 0.1
    if block is not None:
        score += min(0.7, getattr(block, "score", 0.0))

    ranked = rank_project_page_links(
        soup=soup,
        page_url=candidate_url,
        result=result,
        block=block,
    )
    if ranked:
        top_score, top_url = ranked[0]
        if looks_like_direct_material_entry_url(top_url) and not is_generic_navigation_url(top_url):
            score += min(0.3, max(0.0, top_score) * 0.12)
        if looks_like_material_delivery_url(top_url):
            score += 0.08

    if include_article_lookup:
        article_url = find_matching_article_url(
            session=None,
            cfg=None,
            soup=soup,
            page_url=candidate_url,
            result=result,
            pre_resolved_block=block,
            allow_pagination=False,
        )
        if article_url:
            score += 0.35
            score += min(0.25, score_route_link_candidate(result, article_url, article_url, block=block))

    return round(score, 3), block


def evaluate_route_candidate_page(
    session,
    cfg: AppConfig,
    candidate_url: str,
    result: DiscoveryResult,
    project: ProjectContext,
    *,
    include_article_lookup: bool = True,
) -> tuple[float, object | None]:
    try:
        response = fetch_url(
            session,
            cfg,
            candidate_url,
            headers=build_browser_headers(candidate_url, referer=result.notice_file_url or result.source_url),
        )
        if response.status_code >= 400:
            return -1.0, None
        response.encoding = response.encoding or response.apparent_encoding or "utf-8"
        soup = BeautifulSoup(response.text, "html.parser")
        return score_route_candidate_page_soup(
            soup,
            candidate_url,
            result,
            project,
            include_article_lookup=include_article_lookup,
        )
    except Exception:
        return -1.0, None


def should_keep_as_project_page(
    ranked: list[tuple[float, str]],
    top_url: str,
    *,
    block=None,
    page_score: float | None = None,
) -> bool:
    if not ranked:
        return True
    if looks_like_notice_artifact_url(top_url):
        return True
    top_score = ranked[0][0]
    second_score = ranked[1][0] if len(ranked) >= 2 else 0.0
    block_score = getattr(block, "score", 0.0) if block is not None else 0.0
    if page_score is not None:
        if page_score >= 0.8 and top_score < 1.1:
            return True
        if block_score >= 0.55 and page_score >= top_score - 0.05:
            return True
        if page_score >= 0.7 and top_score - second_score < 0.25:
            return True
    if block is not None and getattr(block, "score", 0.0) >= 0.7 and len(ranked) >= 2:
        if ranked[0][0] - ranked[1][0] < 0.3:
            return True
    if len(ranked) >= 8 and ranked[0][0] - ranked[1][0] < 0.2:
        return True
    return False


def looks_like_notice_artifact_url(url: str) -> bool:
    low = (url or "").lower()
    return any(token in low for token in ("uvedomlen", "уведомлен", "opros", "опросн"))


def infer_section_hint(text: str) -> tuple[str | None, str | None]:
    low = (text or "").lower()
    if any(marker in low for marker in ("в разделе «новости»", 'в разделе "новости"', "в разделе новости")):
        return "news", "новости"
    if "press/news" in low:
        return "news", "новости"
    if any(marker in low for marker in ("в разделе «общественные обсуждения»", 'в разделе "общественные обсуждения"', "в разделе общественные обсуждения")):
        return "public_discussions", "общественные обсуждения"
    if any(marker in low for marker in ("в разделе «документы»", 'в разделе "документы"', "в разделе документы")):
        return "documents", "документы"
    return None, None


def infer_section_hint_from_url(url: str) -> tuple[str | None, str | None]:
    low = (url or "").lower()
    if any(token in low for token in ("/press/news/", "/media-center/newspress/news/", "/about/info/news/", "/news/", "/novosti/")):
        return "news", "news"
    if any(token in low for token in ("/public-discussions/", "/obshchestvennye-obsuzhdeniya/", "/obshchestvennyeobsuzhdeniya")):
        return "public_discussions", "public_discussions"
    if any(token in low for token in ("/documents/", "/docs/", "/dokument")):
        return "documents", "documents"
    return None, None


def resolve_section_handoff_url(session, cfg: AppConfig, result: DiscoveryResult) -> str:
    if not result.project_page_url:
        return ""
    if not result.section_type:
        return result.project_page_url

    parsed = urlparse(result.project_page_url)
    base = f"{parsed.scheme}://{parsed.netloc}"
    project = build_project_context_from_result(result)
    seed_candidate = result.project_page_url
    seed_score, _ = evaluate_route_candidate_page(
        session=session,
        cfg=cfg,
        candidate_url=seed_candidate,
        result=result,
        project=project,
    )
    if seed_score >= 0.6:
        return seed_candidate

    page_extracted_candidates = extract_section_candidates_from_page(
        session=session,
        cfg=cfg,
        page_url=seed_candidate,
        result=result,
    )
    candidates = dedupe_urls_preserve_order([
        seed_candidate,
        *page_extracted_candidates,
        *build_section_candidates(base, result.section_type),
    ])
    candidates = prefer_snapshot_known_urls(cfg, candidates)
    best_candidate = seed_candidate
    best_score = seed_score
    for candidate in candidates[1:]:
        score, _ = evaluate_route_candidate_page(
            session=session,
            cfg=cfg,
            candidate_url=candidate,
            result=result,
            project=project,
        )
        if score > best_score:
            best_score = score
            best_candidate = candidate
    return best_candidate


def extract_section_candidates_from_page(
    session,
    cfg: AppConfig,
    page_url: str,
    result: DiscoveryResult,
) -> list[str]:
    try:
        response = fetch_url(
            session,
            cfg,
            page_url,
            headers=build_browser_headers(page_url, referer=result.notice_file_url or result.source_url),
        )
        if response.status_code >= 400:
            return []
        response.encoding = response.encoding or response.apparent_encoding or "utf-8"
        soup = BeautifulSoup(response.text, "html.parser")
    except Exception:
        return []

    candidates = extract_section_candidates_from_soup(
        soup=soup,
        page_url=page_url,
        expected_section_type=result.section_type,
        project_text=get_discovery_match_text(result),
    )
    return [candidate.url for candidate in candidates]


def score_section_candidate_page(
    session,
    cfg: AppConfig,
    candidate: str,
    result: DiscoveryResult,
    project: ProjectContext,
) -> float:
    score, _ = evaluate_route_candidate_page(
        session=session,
        cfg=cfg,
        candidate_url=candidate,
        result=result,
        project=project,
    )
    return score


def build_section_candidates(base_url: str, section_type: str) -> list[str]:
    generic_suffixes = {
        "news": ["/news/", "/novosti/"],
        "public_discussions": ["/public-discussions/", "/obshchestvennye-obsuzhdeniya/"],
        "documents": ["/documents/", "/docs/"],
    }
    extended_suffixes = {
        "news": [
            "/about/info/news/",
            "/about/news/",
            "/press/news/",
            "/media-center/newspress/news/",
        ],
        "public_discussions": [
            "/activity/public-discussions/",
            "/documents/public-discussions/",
            "/deiatelnost/obshestvennye-obsuzhdeniya-planiruemoj-hozyajstvennoj-i-inoj-deyatelno/",
            "/deyatelnost/obshestvennye-obsuzhdeniya-planiruemoj-hozyajstvennoj-i-inoj-deyatelnosti/",
        ],
        "documents": [
            "/about/info/docs/",
            "/regulatory/documents/",
        ],
    }
    suffixes = [
        *generic_suffixes.get(section_type, []),
        *extended_suffixes.get(section_type, []),
    ]
    return dedupe_urls_preserve_order(
        [urljoin(base_url.rstrip("/") + "/", suffix.lstrip("/")) for suffix in suffixes]
    )


def find_matching_article_url(
    session,
    cfg: AppConfig,
    soup: BeautifulSoup,
    page_url: str,
    result: DiscoveryResult,
    *,
    pre_resolved_block=None,
    allow_pagination: bool = True,
) -> str | None:
    best_score = 0.0
    best_url = None
    project = build_project_context_from_result(result)
    page_iterable = [(page_url, soup)]
    if allow_pagination and session is not None and cfg is not None:
        page_iterable = iterate_section_pages(session, cfg, soup, page_url, result=result, project=project)
    for article_page_url, article_soup in page_iterable:
        block = pre_resolved_block if article_page_url == page_url and pre_resolved_block is not None else resolve_project_block(article_soup, project)
        search_soup = get_block_soup(block) if block is not None else article_soup
        for link in search_soup.find_all("a"):
            href = (link.get("href") or "").strip()
            text = " ".join((link.get_text(" ", strip=True) or "").split())
            if not href or not text:
                continue
            absolute = urljoin(article_page_url, href)
            if looks_like_file_asset_url(absolute):
                continue
            if result.section_type == "news" and not looks_like_news_article_url(absolute):
                continue
            if absolute.rstrip("/").lower() == article_page_url.rstrip("/").lower():
                continue
            if should_skip_article_candidate_in_snapshot_mode(cfg, absolute):
                continue
            score = score_block_link_candidate(result, absolute, text, block=block)
            if score > best_score:
                best_score = score
                best_url = absolute
    if best_score >= 0.25:
        return best_url
    return None


def find_matching_article_via_site_search(session, cfg: AppConfig, result: DiscoveryResult, handoff_url: str) -> str | None:
    parsed = urlparse(handoff_url or result.project_page_url or "")
    if not parsed.scheme or not parsed.netloc:
        return None

    base_url = f"{parsed.scheme}://{parsed.netloc}"
    search_urls = build_site_search_urls(base_url)
    queries = build_site_search_queries(result)
    if not queries:
        return None

    candidate_scores: dict[str, tuple[float, str]] = {}
    seen_pages: set[str] = set()
    project = build_project_context_from_result(result)
    page_filter = lambda candidate_url, soup: not should_skip_search_results_page(
        candidate_url,
        soup,
        result=result,
        project=project,
    )
    for search_url in search_urls:
        for query in queries:
            if should_skip_site_search_in_snapshot_mode(cfg, search_url, query):
                continue
            for page_url, soup in iter_site_search_pages(session, cfg, search_url, query, page_filter=page_filter):
                if page_url in seen_pages:
                    continue
                seen_pages.add(page_url)
                blocks = resolve_candidate_blocks(soup, project, min_score=0.15, limit=6)
                if blocks:
                    search_spaces = blocks
                else:
                    best_block = resolve_project_block(soup, project)
                    search_spaces = [best_block] if best_block is not None else []
                if not search_spaces:
                    search_spaces = [None]
                for block in search_spaces:
                    search_soup = get_block_soup(block) if block is not None else soup
                    for link in search_soup.find_all("a"):
                        href = (link.get("href") or "").strip()
                        text = " ".join((link.get_text(" ", strip=True) or "").split())
                        if not href or not text:
                            continue
                        absolute = urljoin(page_url, href)
                        if looks_like_file_asset_url(absolute):
                            continue
                        if not urlparse(absolute).netloc.endswith(parsed.netloc):
                            continue
                        if result.section_type == "news" and not looks_like_news_article_url(absolute):
                            continue
                        if should_skip_article_candidate_in_snapshot_mode(cfg, absolute):
                            continue
                        score = score_block_link_candidate(result, absolute, text, block=block)
                        if score < 0.2:
                            continue
                        key = absolute.rstrip("/").lower()
                        prev = candidate_scores.get(key)
                        if prev is None or score > prev[0]:
                            candidate_scores[key] = (score, absolute)

    if not candidate_scores:
        return None

    best_score = 0.0
    best_url = None
    ranked_urls = sorted(candidate_scores.values(), key=lambda item: item[0], reverse=True)[:8]
    for link_score, article_url in ranked_urls:
        article_score, _ = evaluate_route_candidate_page(
            session=session,
            cfg=cfg,
            candidate_url=article_url,
            result=result,
            project=project,
            include_article_lookup=False,
        )
        total_score = link_score + article_score
        if total_score > best_score:
            best_score = total_score
            best_url = article_url

    if best_score >= 0.6:
        return best_url
    return None


def should_skip_search_results_page(
    candidate_url: str,
    soup: BeautifulSoup,
    *,
    result: DiscoveryResult,
    project: ProjectContext,
) -> bool:
    blocks = resolve_candidate_blocks(soup, project, min_score=0.18, limit=6)
    if blocks:
        return False
    block = resolve_project_block(soup, project)
    if block is not None and getattr(block, "score", 0.0) >= 0.3:
        return False
    page_score, _ = score_route_candidate_page_soup(
        soup,
        candidate_url,
        result,
        project,
        include_article_lookup=False,
    )
    return page_score < 0.22


def should_skip_site_search_in_snapshot_mode(cfg: AppConfig, search_url: str, query: str) -> bool:
    if cfg is None:
        return False
    if not getattr(cfg.fallback, "snapshots_prefer_local", False):
        return False
    if not getattr(cfg.fallback, "snapshots_enabled", False):
        return False
    request_urls = build_site_search_request_urls(search_url, query)
    return not any(load_snapshot_response(cfg, request_url) is not None for request_url in request_urls)


def should_skip_article_candidate_in_snapshot_mode(cfg: AppConfig, article_url: str) -> bool:
    if cfg is None:
        return False
    if not getattr(cfg.fallback, "snapshots_prefer_local", False):
        return False
    if not getattr(cfg.fallback, "snapshots_enabled", False):
        return False
    if looks_like_direct_material_entry_url(article_url):
        return False
    return load_snapshot_response(cfg, article_url) is None


def build_site_search_queries(result: DiscoveryResult) -> list[str]:
    base_text = " ".join(
        part
        for part in (
            result.matched_title,
            result.matched_snippet,
        )
        if part
    )
    tokens = [token for token in tokenize(base_text) if len(token) >= 5]
    if not tokens:
        return []

    seen: set[str] = set()
    ordered = sorted(tokens, key=len, reverse=True)
    queries: list[str] = []
    for token in ordered:
        if token in seen:
            continue
        seen.add(token)
        queries.append(token)
        if len(queries) >= 4:
            break
    if len(ordered) >= 2:
        queries.append(" ".join(ordered[:2]))
    if len(ordered) >= 3:
        queries.append(" ".join(ordered[:3]))

    deduped: list[str] = []
    dedup_seen: set[str] = set()
    for query in queries:
        key = query.strip().lower()
        if not key or key in dedup_seen:
            continue
        dedup_seen.add(key)
        deduped.append(query)
    return deduped[:6]


def filter_assets_by_project_markers(assets, result: DiscoveryResult):
    if not assets:
        return assets

    goal_assets = [
        asset
        for asset in assets
        if bool(getattr(asset, "is_goal", False)) or bool(getattr(asset, "material_type", None))
    ]
    # If the page exposes a coherent cluster of target documents, prefer it over
    # generic docs-page noise such as tariffs, contracts, policies, etc.
    if len(goal_assets) >= 2:
        assets = goal_assets

    markers = extract_project_markers(" ".join(part for part in (result.matched_title, result.matched_snippet) if part))
    if not markers:
        return assets
    filtered = [asset for asset in assets if asset_matches_project_markers(asset, markers)]
    return filtered or assets


def prefer_individual_share_files(candidates: list[RawAssetCandidate]) -> list[RawAssetCandidate]:
    if not candidates:
        return candidates
    individual = [candidate for candidate in candidates if not is_share_archive_url(candidate.url)]
    return individual or candidates


def is_share_archive_url(url: str) -> bool:
    low = (url or "").lower()
    return "downloadfolderarchive" in low or "accept=zip" in low


def extract_project_markers(text: str) -> list[str]:
    low = (text or '').lower().replace('ё', 'е')
    markers: list[str] = []
    patterns = [
        r'd\s*\d{1,3}(?:\s*-\s*\d{1,3})?',
        r'bk\s*-?\s*\d{1,3}',
        r'бк\s*-?\s*\d{1,3}',
    ]
    for pattern in patterns:
        for match in re.findall(pattern, low, flags=re.IGNORECASE):
            marker = re.sub(r'\s+', '', match)
            marker = marker.replace('бк', 'bk').replace('д', 'd')
            if len(marker) >= 2 and marker not in markers:
                markers.append(marker)
    return markers[:8]


def asset_matches_project_markers(asset, markers: list[str]) -> bool:
    haystack = ' '.join(part for part in (asset.title or '', asset.url or '') if part).lower()
    haystack = haystack.replace('ё', 'е')
    haystack = haystack.replace('бк', 'bk').replace('д', 'd')
    haystack = re.sub(r'\s+', '', haystack)
    return any(marker in haystack for marker in markers)


def looks_like_news_article_url(url: str) -> bool:
    low = url.lower()
    if any(token in low for token in ("/vote/", "vote_id=", "opros", "poll", "feedback", "pos.gosuslugi.ru/form", "gosuslugi.ru/form")):
        return False
    if not any(token in low for token in ("/news/", "/novosti/", "/about/info/news/", "/media-center/newspress/news/")):
        return False
    if any(token in low for token in ("/news/?", "/novosti/?")):
        return False
    if low.rstrip("/").endswith(("/about/info/news", "/news", "/novosti", "/media-center/newspress/news", "/press/news")):
        return False
    return True


def looks_like_section_listing_url(url: str, section_type: str | None = None) -> bool:
    low = (url or "").lower().rstrip("/")
    if section_type == "news" and not looks_like_news_article_url(url):
        return True
    if section_type in {"public_discussions", "documents"}:
        return True
    if any(
        token in low
        for token in (
            "/category/news",
            "/press/news",
            "/media-center/newspress/news",
            "/obshchestvennyeobsuzhdeniya",
            "/obshchestvennye-obsuzhdeniya",
            "/public-discussions",
        )
    ):
        return True
    return False


def score_article_page_candidate(session, cfg: AppConfig, target_title: str, article_url: str) -> float:
    try:
        response = fetch_url(session, cfg, article_url)
        response.raise_for_status()
    except Exception:
        return 0.0

    response.encoding = response.encoding or "utf-8"
    soup = BeautifulSoup(response.text, "html.parser")
    page_text = " ".join(soup.get_text(" ", strip=True).split())
    candidate = MatchCandidate(title=page_text[:4000], url=article_url)
    score = score_candidate(target_title, None, candidate)

    title_tokens = tokenize(target_title)
    text_low = page_text.lower()
    token_hits = 0
    for token in title_tokens[:16]:
        if len(token) < 5:
            continue
        if token in text_low:
            token_hits += 1
    score += min(1.0, 0.08 * token_hits)

    if any(token in text_low for token in ("этап", "гидротехничес", "дноуглуб", "нерпа", "звездоч")):
        score += 0.1

    return round(score, 3)


def iterate_section_pages(
    session,
    cfg: AppConfig,
    initial_soup: BeautifulSoup,
    page_url: str,
    *,
    result: DiscoveryResult | None = None,
    project: ProjectContext | None = None,
):
    yield page_url, initial_soup
    seen = {page_url.rstrip("/").lower()}
    discovered = prefer_snapshot_known_urls(cfg, discover_section_pagination_urls(initial_soup, page_url))
    for candidate in discovered:
        key = candidate.rstrip("/").lower()
        if key in seen:
            continue
        try:
            response = fetch_url(session, cfg, candidate, timeout=10)
            if response.status_code >= 400:
                continue
            response.encoding = response.encoding or response.apparent_encoding or "utf-8"
            soup = BeautifulSoup(response.text, "html.parser")
            if should_skip_section_pagination_page(candidate, soup, result=result, project=project):
                continue
            seen.add(key)
            yield candidate, soup
        except Exception:
            continue

    for candidate in prefer_snapshot_known_urls(cfg, build_fallback_section_pagination_urls(page_url)):
        key = candidate.rstrip("/").lower()
        if key in seen:
            continue
        try:
            response = fetch_url(session, cfg, candidate, timeout=10)
            if response.status_code >= 400:
                continue
            response.encoding = response.encoding or response.apparent_encoding or "utf-8"
            soup = BeautifulSoup(response.text, "html.parser")
            if should_skip_section_pagination_page(candidate, soup, result=result, project=project):
                continue
            seen.add(key)
            yield candidate, soup
        except Exception:
            continue


def should_skip_section_pagination_page(
    candidate_url: str,
    soup: BeautifulSoup,
    *,
    result: DiscoveryResult | None = None,
    project: ProjectContext | None = None,
) -> bool:
    if result is None or project is None:
        return False
    page_score, block = score_route_candidate_page_soup(
        soup,
        candidate_url,
        result,
        project,
        include_article_lookup=False,
    )
    if block is not None and getattr(block, "score", 0.0) >= 0.3:
        return False
    return page_score < 0.22


def discover_section_pagination_urls(soup: BeautifulSoup, page_url: str, limit: int = 6) -> list[str]:
    parsed_page = urlparse(page_url)
    base_url = f"{parsed_page.scheme}://{parsed_page.netloc}"
    current_key = page_url.rstrip("/").lower()
    scored: list[tuple[int, str]] = []
    seen: set[str] = set()
    for link in soup.find_all("a"):
        href = (link.get("href") or "").strip()
        if not href:
            continue
        absolute = urljoin(page_url, href)
        parsed = urlparse(absolute)
        if not parsed.scheme or not parsed.netloc:
            continue
        if f"{parsed.scheme}://{parsed.netloc}".lower() != base_url.lower():
            continue
        key = absolute.rstrip("/").lower()
        if key == current_key or key in seen:
            continue

        text = " ".join((link.get_text(" ", strip=True) or "").split()).lower()
        classes = " ".join(link.get("class") or []).lower()
        rel = " ".join(link.get("rel") or []).lower()
        href_low = absolute.lower()

        is_pagination = False
        if text in {"2", "3", "4", "5", "6", "7", "8", "9", "10", ">", ">>", "далее", "следующая", "next"}:
            is_pagination = True
        if any(token in href_low for token in ("pagen_", "paged=", "page=", "nav=page-", "/page/")):
            is_pagination = True
        if any(token in classes for token in ("page", "pager", "pagination", "nav-links", "next", "page-numbers")):
            is_pagination = True
        if "next" in rel:
            is_pagination = True
        if not is_pagination:
            continue

        page_no = extract_page_number_from_url(absolute)
        if page_no is None and text.isdigit():
            page_no = int(text)
        score = page_no or 999
        seen.add(key)
        scored.append((score, absolute))

    scored.sort(key=lambda item: (item[0], item[1]))
    return [url for _, url in scored[:limit]]


def build_fallback_section_pagination_urls(page_url: str, max_page: int = 7) -> list[str]:
    base = page_url.split("?", 1)[0].rstrip("/") + "/"
    candidates: list[str] = []
    for page_no in range(2, max_page + 1):
        candidates.extend([
            urljoin(base, f"?PAGEN_1={page_no}"),
            urljoin(base, f"?nav=page-{page_no}"),
            urljoin(base, f"?paged={page_no}"),
            urljoin(base, f"?page={page_no}"),
        ])
    return dedupe_urls_preserve_order(candidates)


def extract_page_number_from_url(url: str) -> int | None:
    low = (url or "").lower()
    patterns = [
        r"[?&]pagen_\d+=(\d+)",
        r"[?&]paged=(\d+)",
        r"[?&]page=(\d+)",
        r"[?&]nav=page-(\d+)",
        r"/page/(\d+)/?",
    ]
    for pattern in patterns:
        match = re.search(pattern, low)
        if match:
            try:
                return int(match.group(1))
            except ValueError:
                return None
    return None


def prefer_snapshot_known_urls(cfg: AppConfig, urls: list[str]) -> list[str]:
    if not getattr(cfg.fallback, "snapshots_prefer_local", False):
        return urls
    if not getattr(cfg.fallback, "snapshots_enabled", False):
        return urls
    snapshot_urls = [url for url in urls if load_snapshot_response(cfg, url) is not None]
    return snapshot_urls


def score_news_article_candidate(target_title: str, link_text: str, url: str) -> float:
    score = score_candidate(target_title, None, MatchCandidate(title=link_text, url=url))
    url_low = url.lower()
    text_low = link_text.lower()
    target_tokens = set(tokenize(target_title))
    link_tokens = set(tokenize(f"{link_text} {url}"))
    overlap = len(target_tokens & link_tokens)
    score += min(0.6, overlap * 0.12)
    if any(token in text_low for token in ("материалы общественных обсуждений", "документация", "предварительные материалы", "окончательные материалы")):
        score += 0.25
    if any(token in text_low for token in ("уведомление", "общественных обсуждений", "овос")):
        score += 0.15
    if any(token in text_low for token in ("общественные обсуждения", "проектная документация", "реконструкция", "причал", "нефтеналивной")):
        score += 0.2
    if any(token in url_low for token in ("obshchestven", "obsuzhden", "proektn", "prichal", "neftenaliv", "dokumentacziya")):
        score += 0.15
    if "uvedomlen" in url_low or "уведомлен" in text_low:
        score -= 0.35
    if "/about/info/news/" in url_low or "/media-center/newspress/news/" in url_low:
        score += 0.1
    return round(score, 3)
