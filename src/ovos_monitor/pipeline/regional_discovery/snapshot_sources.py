from __future__ import annotations

from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from urllib.parse import urlparse

import yaml
import urllib3
from urllib3.exceptions import InsecureRequestWarning

from ovos_monitor.core.config import AppConfig


@dataclass
class SnapshotResponse:
    url: str
    status_code: int
    content: bytes
    encoding: str | None = None
    apparent_encoding: str | None = None
    headers: dict[str, str] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return decode_snapshot_bytes(self.content, self.encoding)

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"Snapshot response error status={self.status_code} url={self.url}")


@dataclass
class SnapshotEntry:
    file: str
    kind: str | None = None
    case_id: int | None = None


def fetch_url(session, cfg: AppConfig, url: str, *, headers: dict[str, str] | None = None, timeout: int | None = None):
    request_timeout = timeout or cfg.http.timeout_sec
    if should_disable_ssl_verification(cfg, url):
        urllib3.disable_warnings(InsecureRequestWarning)
    if getattr(cfg.fallback, 'snapshots_prefer_local', False):
        snapshot = load_snapshot_response(cfg, url)
        if snapshot is not None:
            return snapshot
    try:
        response = session.get(
            url,
            timeout=request_timeout,
            headers=headers,
            verify=not should_disable_ssl_verification(cfg, url),
        )
        response.raise_for_status()
        return response
    except Exception:
        snapshot = load_snapshot_response(cfg, url)
        if snapshot is not None:
            return snapshot
        raise


@lru_cache(maxsize=4)
def load_snapshot_mapping(snapshots_path: str) -> dict[str, SnapshotEntry]:
    path = Path(snapshots_path)
    if not path.exists():
        return {}
    with path.open('r', encoding='utf-8') as f:
        payload = yaml.safe_load(f) or {}
    raw = payload.get('snapshots') or {}
    result: dict[str, SnapshotEntry] = {}
    for url, meta in raw.items():
        if not isinstance(meta, dict):
            continue
        entry = SnapshotEntry(
            file=str(meta.get('file') or ''),
            kind=meta.get('kind'),
            case_id=meta.get('case_id'),
        )
        for key in build_snapshot_lookup_keys(url):
            result[key] = entry
    return result


def load_snapshot_response(cfg: AppConfig, url: str) -> SnapshotResponse | None:
    if not getattr(cfg.fallback, 'snapshots_enabled', False):
        return None
    snapshots_path = resolve_snapshots_path(cfg)
    if snapshots_path is None or not snapshots_path.exists():
        return None
    mapping = load_snapshot_mapping(str(snapshots_path))
    for key in build_snapshot_lookup_keys(url):
        entry = mapping.get(key)
        if entry is None:
            continue
        file_path = resolve_snapshot_file_path(project_root=snapshots_path.parents[2], relative_path=entry.file)
        if not file_path.exists():
            continue
        content = file_path.read_bytes()
        suffix = file_path.suffix.lower()
        encoding = None if suffix in {'.doc', '.docx', '.pdf', '.zip', '.rar', '.7z'} else 'utf-8'
        return SnapshotResponse(
            url=url,
            status_code=200,
            content=content,
            encoding=encoding,
            apparent_encoding=encoding,
            headers=build_snapshot_headers(file_path),
        )
    return None


def build_snapshot_headers(file_path: Path) -> dict[str, str]:
    suffix = file_path.suffix.lower()
    if suffix == '.docx':
        return {'Content-Type': 'application/vnd.openxmlformats-officedocument.wordprocessingml.document'}
    if suffix == '.doc':
        return {'Content-Type': 'application/msword'}
    if suffix == '.pdf':
        return {'Content-Type': 'application/pdf'}
    if suffix == '.html':
        return {'Content-Type': 'text/html; charset=utf-8'}
    return {}


def resolve_snapshots_path(cfg: AppConfig) -> Path | None:
    file_name = getattr(cfg.fallback, 'snapshots_file', None)
    if not file_name:
        return None
    path = Path(file_name)
    if path.is_absolute():
        return path
    return (Path.cwd() / path).resolve()


def should_disable_ssl_verification(cfg: AppConfig, url: str) -> bool:
    host = (urlparse(url).hostname or "").strip().lower()
    if not host:
        return False
    insecure_hosts = {item.strip().lower() for item in getattr(cfg.http, "insecure_domains", []) if item and item.strip()}
    return host in insecure_hosts


def resolve_snapshot_file_path(project_root: Path, relative_path: str) -> Path:
    path = Path(relative_path)
    if path.is_absolute():
        return path
    return (project_root / path).resolve()


def build_snapshot_lookup_keys(url: str) -> list[str]:
    raw = (url or '').strip()
    if not raw:
        return []
    keys: list[str] = []
    for candidate in (raw, raw.rstrip('/')):
        if candidate and candidate not in keys:
            keys.append(candidate)
        for normalized in normalize_url_variants(candidate):
            if normalized and normalized not in keys:
                keys.append(normalized)
    return keys


def normalize_url_variants(url: str) -> list[str]:
    try:
        parsed = urlparse(url)
    except Exception:
        return [url.rstrip('/')]
    scheme = (parsed.scheme or '').lower()
    raw_netloc = (parsed.netloc or '').strip()
    path = parsed.path or ''
    query = f'?{parsed.query}' if parsed.query else ''
    if not scheme or not raw_netloc:
        return [url.rstrip('/')]

    variants: list[str] = []
    netloc_candidates = [raw_netloc.lower()]
    try:
        ascii_netloc = raw_netloc.encode('idna').decode('ascii').lower()
        if ascii_netloc not in netloc_candidates:
            netloc_candidates.append(ascii_netloc)
    except Exception:
        pass
    try:
        unicode_netloc = raw_netloc.encode('ascii').decode('idna').lower()
        if unicode_netloc not in netloc_candidates:
            netloc_candidates.append(unicode_netloc)
    except Exception:
        pass

    for netloc in netloc_candidates:
        value = f'{scheme}://{netloc}{path}{query}'.rstrip('/')
        if value not in variants:
            variants.append(value)
    return variants


def decode_snapshot_bytes(content: bytes, preferred_encoding: str | None = None) -> str:
    encodings = [preferred_encoding, 'utf-8', 'utf-8-sig', 'cp1251', 'latin-1']
    for encoding in encodings:
        if not encoding:
            continue
        try:
            return content.decode(encoding)
        except Exception:
            continue
    return content.decode('utf-8', errors='replace')
