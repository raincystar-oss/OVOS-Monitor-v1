from __future__ import annotations

import os
import shutil
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class SyncStats:
    apply: bool
    source_root: str
    target_root: str
    source_files_considered: int = 0
    existing_in_target: int = 0
    missing_in_target: int = 0
    copied_files: int = 0
    failed_files: int = 0
    missing_bytes: int = 0
    copied_bytes: int = 0
    skipped_by_filter: int = 0
    missing_by_top: dict[str, int] = field(default_factory=dict)
    samples: list[dict[str, object]] = field(default_factory=list)


def sync_missing_files(
    source_root: str | Path,
    target_root: str | Path,
    *,
    apply: bool = False,
    top_level_filters: list[str] | None = None,
    sample_limit: int = 20,
) -> SyncStats:
    source_root_path = Path(source_root).resolve()
    target_root_path = Path(target_root).resolve()
    allowed_tops = {value.strip() for value in (top_level_filters or []) if value.strip()}
    stats = SyncStats(
        apply=apply,
        source_root=str(source_root_path),
        target_root=str(target_root_path),
    )

    for source_file in sorted(iter_files(source_root_path), key=lambda path: path.as_posix().lower()):
        rel_path = source_file.relative_to(source_root_path)
        top_level = rel_path.parts[0] if rel_path.parts else "."
        if allowed_tops and top_level not in allowed_tops:
            stats.skipped_by_filter += 1
            continue

        stats.source_files_considered += 1
        target_file = target_root_path / rel_path
        if target_file.exists():
            stats.existing_in_target += 1
            continue

        file_size = safe_file_size(source_file)
        stats.missing_in_target += 1
        stats.missing_bytes += file_size
        stats.missing_by_top[top_level] = stats.missing_by_top.get(top_level, 0) + 1
        add_sample(stats, rel_path.as_posix(), file_size, sample_limit)

        if not apply:
            continue

        try:
            copy_file_preserve_metadata(source_file, target_file)
        except OSError:
            stats.failed_files += 1
            continue

        stats.copied_files += 1
        stats.copied_bytes += file_size

    stats.missing_by_top = dict(sorted(stats.missing_by_top.items(), key=lambda item: (-item[1], item[0])))
    return stats


def iter_files(root: Path) -> list[Path]:
    return [path for path in root.rglob("*") if path.is_file()]


def safe_file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return 0


def add_sample(stats: SyncStats, rel_path: str, file_size: int, sample_limit: int) -> None:
    if len(stats.samples) >= sample_limit:
        return
    stats.samples.append(
        {
            "relative_path": rel_path,
            "size_bytes": file_size,
        }
    )


def copy_file_preserve_metadata(source_file: Path, target_file: Path) -> None:
    os.makedirs(to_extended_length_path(target_file.parent), exist_ok=True)
    shutil.copy2(
        to_extended_length_path(source_file),
        to_extended_length_path(target_file),
    )


def to_extended_length_path(path: str | Path) -> str:
    raw = str(Path(path).resolve())
    if os.name != "nt":
        return raw
    if raw.startswith("\\\\?\\"):
        return raw
    if raw.startswith("\\\\"):
        return "\\\\?\\UNC\\" + raw[2:]
    return "\\\\?\\" + raw
