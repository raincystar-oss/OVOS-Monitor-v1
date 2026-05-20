from __future__ import annotations

from urllib.parse import urlparse


TRUSTED_SHARE_MARKERS = (
    "disk.yandex",
    "disk.360.yandex",
    "cloud.mail",
    "docs.yandex",
    "bitrix24",
    "sharing/",
    "/download",
)

PUBLIC_SHARE_URL_MARKERS = (
    ".bitrix24.ru/~",
    "bitrix24public.com/",
    "/docs/pub/",
    "/index.php/s/",
    "/public.php",
    "/sharing/",
)

GENERIC_NAVIGATION_PATHS = {
    "",
    "regulatory",
    "documents",
    "docs",
    "blog",
    "news",
    "novosti",
    "activity",
    "contacts",
    "contact",
    "about",
    "feedback",
    "structure",
    "official",
    "administration",
}

GENERIC_NAVIGATION_PREFIXES = (
    "blog/",
    "regulatory/",
    "documents/",
    "docs/",
    "about/",
    "contacts/",
    "activity/",
)

WEAK_PROJECT_PAGE_PATHS = {
    "public-hearings",
    "public-discussions",
}

WEAK_PROJECT_PAGE_SUFFIXES = (
    "public-hearings",
    "public-discussions",
)

LLM_GENERIC_PATHS = {
    "",
    "blog",
    "obshobs",
    "blog/obshobs",
    "news",
    "novosti",
    "documents",
    "docs",
    "activity",
    "contacts",
    "contact",
    "about",
    "feedback",
    "structure",
    "official",
    "administration",
    "public-hearings",
    "public-discussions",
}

LLM_GENERIC_PREFIXES = (
    "blog/",
    "region/",
    "documents/",
    "docs/",
    "activity/",
    "about/",
    "contacts/",
)

FILE_EXTENSIONS = (".pdf", ".doc", ".docx", ".zip", ".rar", ".7z", ".xls", ".xlsx")

NEWS_SECTION_MARKERS = (
    "news",
    "novosti",
)

NEWS_PATH_HINTS = (
    "/press/news/",
    "/news/",
    "/novosti/",
    "/category/news",
)

RECEPTION_PATH_HINTS = (
    "/reception/",
    "/kontaknajainfo/reception/",
)

TECHNICAL_ASSET_PATH_MARKERS = (
    "/image/",
    "/images/",
    "/img/",
    "/icons/",
    "/icon/",
    "/favicon",
    "/assets/",
    "/static/",
    "/sert",
    "/cert",
)

IRRELEVANT_DOCUMENT_HOSTS = {
    "zakupki.gov.ru",
}

IRRELEVANT_DOCUMENT_PATH_MARKERS = (
    "/open-budget/",
    "/public_budget/",
    "/department/public_service",
)


def looks_like_trusted_share_url(url: str) -> bool:
    low = (url or "").lower()
    return any(marker in low for marker in TRUSTED_SHARE_MARKERS)


def looks_like_public_share_url(url: str) -> bool:
    low = (url or "").lower().strip()
    return bool(low) and any(marker in low for marker in PUBLIC_SHARE_URL_MARKERS)


def is_generic_navigation_path(path: str) -> bool:
    normalized = (path or "").strip("/").lower()
    if normalized in GENERIC_NAVIGATION_PATHS:
        return True
    return any(normalized.startswith(prefix) for prefix in GENERIC_NAVIGATION_PREFIXES)


def is_weak_project_page_path(path: str) -> bool:
    normalized = (path or "").strip("/").lower()
    if normalized in WEAK_PROJECT_PAGE_PATHS:
        return True
    return any(normalized.endswith(suffix) for suffix in WEAK_PROJECT_PAGE_SUFFIXES)


def is_generic_llm_target(url: str, page_url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    path = (parsed.path or "").strip("/").lower()
    low = (url or "").lower()
    if low.startswith("https://o-v-o-s.ru/region/") or low.startswith("http://o-v-o-s.ru/region/"):
        return True
    if host == "o-v-o-s.ru" and (path == "region" or path.startswith("region/")):
        return True
    if path in LLM_GENERIC_PATHS:
        return True
    if any(path.endswith(suffix) for suffix in WEAK_PROJECT_PAGE_SUFFIXES):
        return True
    if any(path.startswith(prefix) for prefix in LLM_GENERIC_PREFIXES):
        return True
    page_host = (urlparse(page_url).hostname or "").lower()
    return host == page_host and path in {"", "news", "novosti", "documents", "docs"}


def looks_like_technical_asset_url(url: str) -> bool:
    parsed = urlparse(url)
    path = (parsed.path or "").lower()
    if not path:
        return False
    return any(marker in path for marker in TECHNICAL_ASSET_PATH_MARKERS)


def looks_like_irrelevant_document_url(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    path = (parsed.path or "").lower()
    if host in IRRELEVANT_DOCUMENT_HOSTS:
        return True
    return any(marker in path for marker in IRRELEVANT_DOCUMENT_PATH_MARKERS)

