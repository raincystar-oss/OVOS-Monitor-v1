from __future__ import annotations

import hashlib
import re
import time
import unicodedata
from pathlib import Path

PRIMARY_ANNOUNCEMENT_DIR_PREFIX = "anncmnt_"
LEGACY_ANNOUNCEMENT_DIR_PREFIX = "announcement_"
ANNOUNCEMENT_DIR_PREFIXES = (
    PRIMARY_ANNOUNCEMENT_DIR_PREFIX,
    LEGACY_ANNOUNCEMENT_DIR_PREFIX,
)


def build_announcement_dir_name(announcement_id: int, *, legacy: bool = False) -> str:
    prefix = LEGACY_ANNOUNCEMENT_DIR_PREFIX if legacy else PRIMARY_ANNOUNCEMENT_DIR_PREFIX
    return f"{prefix}{int(announcement_id)}"


def resolve_announcement_dir(base_dir: str | Path, announcement_id: int) -> Path:
    root = Path(base_dir)
    for prefix in ANNOUNCEMENT_DIR_PREFIXES:
        candidate = root / f"{prefix}{int(announcement_id)}"
        if candidate.exists():
            return candidate
    return root / build_announcement_dir_name(announcement_id)


def parse_announcement_id_from_path(path: Path) -> int | None:
    for part in path.parts:
        for prefix in ANNOUNCEMENT_DIR_PREFIXES:
            match = re.match(rf"{re.escape(prefix)}(\d+)$", part)
            if match:
                return int(match.group(1))
    return None


def sanitize_download_filename(
    name: str,
    *,
    default_stem: str = "file",
    default_suffix: str = ".bin",
    max_stem_len: int = 48,
    max_ext_len: int = 12,
) -> str:
    cleaned = (name or "").strip().strip(".").replace("\x00", "")
    cleaned = cleaned.split("?")[0].split("#")[0]
    raw_path = Path(cleaned) if cleaned else Path(default_stem)
    ext = re.sub(r"[^A-Za-z0-9.]+", "", raw_path.suffix.lower())
    if len(ext) > max_ext_len:
        ext = ext[:max_ext_len]
    stem = sanitize_filename_stem(raw_path.stem or default_stem)
    if not stem:
        stem = default_stem
    if len(stem) > max_stem_len:
        digest = hashlib.sha1(cleaned.encode("utf-8", errors="ignore")).hexdigest()[:8]
        keep = max(8, max_stem_len - len(digest) - 1)
        stem = f"{stem[:keep].rstrip('._-')}_{digest}"
    return f"{stem}{ext or default_suffix}"


def sanitize_filename_stem(value: str) -> str:
    text = unicodedata.normalize("NFKC", value or "")
    text = text.replace("\x00", "")
    text = re.sub(r'[<>:"/\\|?*]+', "_", text)
    text = "".join(ch if ord(ch) >= 32 else "_" for ch in text)
    text = re.sub(r"\s+", "_", text).strip("._- ")
    text = re.sub(r"[^0-9A-Za-zА-Яа-яЁё._-]+", "_", text)
    text = re.sub(r"_+", "_", text).strip("._-")
    return text or f"file_{int(time.time())}"


def ensure_unique_path(path: Path) -> Path:
    if not path.exists():
        return path
    stem = path.stem
    suffix = path.suffix
    parent = path.parent
    idx = 1
    while True:
        candidate = parent / f"{stem}_{idx}{suffix}"
        if not candidate.exists():
            return candidate
        idx += 1


def normalize_downloaded_path(path: Path) -> Path:
    target = path.with_name(sanitize_download_filename(path.name))
    if target == path:
        return path
    if target.exists():
        target = ensure_unique_path(target)
    try:
        path.rename(target)
        return target
    except OSError:
        return path
