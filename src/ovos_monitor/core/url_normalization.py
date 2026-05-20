from __future__ import annotations

from urllib.parse import urlparse, urlunparse


KNOWN_HOST_REWRITES = {
    "server.ecoskv.org": "server.ecosky.org",
}


def normalize_known_source_url(url: str | None) -> str | None:
    if not url:
        return url
    value = str(url).strip()
    if not value:
        return value
    parsed = urlparse(value)
    host = (parsed.hostname or "").lower()
    replacement = KNOWN_HOST_REWRITES.get(host)
    if not replacement:
        return value

    netloc = replacement
    if parsed.port:
        netloc = f"{replacement}:{parsed.port}"
    return urlunparse(parsed._replace(netloc=netloc))
