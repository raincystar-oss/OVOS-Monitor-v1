from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from ovos_monitor.pipeline.storage_paths import (
    build_announcement_dir_name,
    ensure_unique_path,
    parse_announcement_id_from_path,
    sanitize_download_filename,
)


@dataclass
class FileMovePlan:
    file_id: int
    announcement_id: int
    old_rel: str
    new_rel: str
    old_name: str
    new_name: str
    old_abs: Path
    new_abs: Path


@dataclass
class TextArtifactPlan:
    file_id: int
    column: str
    old_rel: str
    new_rel: str
    old_abs: Path
    new_abs: Path


@dataclass
class MigrationStats:
    apply: bool
    files_considered: int = 0
    file_moves_planned: int = 0
    file_moves_applied: int = 0
    file_rows_updated: int = 0
    download_rows_updated: int = 0
    document_rows_updated: int = 0
    extracted_artifacts_considered: int = 0
    extracted_artifact_moves_planned: int = 0
    extracted_artifact_moves_applied: int = 0
    indexed_flags_reset: int = 0
    missing_source_paths: int = 0
    empty_dirs_removed: int = 0
    samples: list[dict[str, str]] = field(default_factory=list)


def migrate_storage_paths(
    conn: sqlite3.Connection,
    *,
    project_root: Path,
    download_root: str | Path,
    extracted_root: str | Path,
    apply: bool = False,
    announcement_ids: list[int] | None = None,
    reset_indexed: bool = True,
    sample_limit: int = 15,
) -> MigrationStats:
    stats = MigrationStats(apply=apply)
    project_root = project_root.resolve()
    download_root_path = resolve_project_path(project_root, download_root)
    extracted_root_path = resolve_project_path(project_root, extracted_root)
    selected_ids = {int(value) for value in (announcement_ids or [])}

    file_rows = load_file_rows(conn, selected_ids)
    file_updates: dict[int, dict[str, object]] = {}
    document_updates: dict[int, dict[str, object]] = {}
    path_mapping: dict[str, str] = {}

    for row in file_rows:
        stats.files_considered += 1
        plan = build_file_move_plan(project_root, download_root_path, row)
        if plan is None:
            continue
        stats.file_moves_planned += 1
        add_sample(stats, "file", plan.old_rel, plan.new_rel, sample_limit)
        outcome = apply_file_move(project_root, plan, apply=apply)
        if not outcome.success:
            stats.missing_source_paths += 1
            continue
        if outcome.changed and apply:
            stats.file_moves_applied += 1
        path_mapping[plan.old_rel] = outcome.final_rel
        update = file_updates.setdefault(
            plan.file_id,
            {
                "file_name": row["file_name"],
                "file_path": row["file_path"],
                "extracted_path": row["extracted_path"],
                "indexed_flag": int(row["indexed_flag"] or 0),
                "changed": False,
            },
        )
        if outcome.final_rel != row["file_path"]:
            update["file_name"] = Path(outcome.final_rel).name
            update["file_path"] = outcome.final_rel
            update["changed"] = True
            if reset_indexed and int(row["indexed_flag"] or 0) != 0:
                update["indexed_flag"] = 0
        document_updates[plan.file_id] = {
            "document_name": Path(outcome.final_rel).name,
            "document_path": outcome.final_rel,
        }

    text_rows = load_text_artifact_rows(conn, selected_ids)
    text_path_mapping: dict[str, str] = {}
    text_column_updates: dict[int, dict[str, str]] = {}
    for plan in build_text_artifact_plans(project_root, extracted_root_path, text_rows):
        stats.extracted_artifacts_considered += 1
        stats.extracted_artifact_moves_planned += 1
        add_sample(stats, plan.column, plan.old_rel, plan.new_rel, sample_limit)
        outcome = apply_file_move(project_root, plan, apply=apply)
        if not outcome.success:
            stats.missing_source_paths += 1
            continue
        if outcome.changed and apply:
            stats.extracted_artifact_moves_applied += 1
        text_path_mapping[plan.old_rel] = outcome.final_rel
        text_column_updates.setdefault(plan.file_id, {})[plan.column] = outcome.final_rel

    now = datetime.now(UTC).isoformat()
    if apply:
        for file_id, update in file_updates.items():
            if not update["changed"]:
                continue
            conn.execute(
                """
                UPDATE files
                SET file_name = ?, file_path = ?, indexed_flag = ?
                WHERE id = ?
                """,
                (
                    update["file_name"],
                    update["file_path"],
                    update["indexed_flag"],
                    file_id,
                ),
            )
            stats.file_rows_updated += 1
            if int(update["indexed_flag"]) == 0:
                stats.indexed_flags_reset += 1

        for file_id, update in document_updates.items():
            row = conn.execute(
                "SELECT id FROM document_texts WHERE file_id = ?",
                (file_id,),
            ).fetchone()
            if row is None:
                continue
            conn.execute(
                """
                UPDATE document_texts
                SET document_name = ?, document_path = ?, updated_at = ?
                WHERE file_id = ?
                """,
                (
                    update["document_name"],
                    update["document_path"],
                    now,
                    file_id,
                ),
            )
            stats.document_rows_updated += 1

        for file_id, columns in text_column_updates.items():
            assignments = []
            params: list[object] = []
            row = conn.execute(
                "SELECT extracted_path, indexed_flag FROM files WHERE id = ?",
                (file_id,),
            ).fetchone()
            if row is not None:
                extracted_path = row["extracted_path"]
                indexed_flag = int(row["indexed_flag"] or 0)
                changed = False
                for old_rel, new_rel in text_path_mapping.items():
                    if extracted_path and old_rel == extracted_path:
                        extracted_path = new_rel
                        changed = True
                if changed:
                    params.extend([extracted_path, 0 if reset_indexed else indexed_flag, file_id])
                    conn.execute(
                        "UPDATE files SET extracted_path = ?, indexed_flag = ? WHERE id = ?",
                        tuple(params),
                    )
                    stats.file_rows_updated += 1
                    if reset_indexed and indexed_flag != 0:
                        stats.indexed_flags_reset += 1
                params.clear()
            for column, value in columns.items():
                assignments.append(f"{column} = ?")
                params.append(value)
            assignments.append("updated_at = ?")
            params.append(now)
            params.append(file_id)
            conn.execute(
                f"UPDATE document_texts SET {', '.join(assignments)} WHERE file_id = ?",
                tuple(params),
            )
            stats.document_rows_updated += 1

        stats.download_rows_updated += update_string_field_with_mapping(conn, "downloads", "saved_path", path_mapping)
        stats.document_rows_updated += update_string_field_with_mapping(conn, "document_texts", "source_archive_path", path_mapping, updated_at=now)
        conn.commit()
        stats.empty_dirs_removed += cleanup_empty_announcement_dirs(download_root_path)
        stats.empty_dirs_removed += cleanup_empty_announcement_dirs(extracted_root_path)

    return stats


def load_file_rows(conn: sqlite3.Connection, selected_ids: set[int]) -> list[sqlite3.Row]:
    query = """
        SELECT id, announcement_id, file_name, file_path, extracted_path, indexed_flag
        FROM files
    """
    params: list[object] = []
    if selected_ids:
        placeholders = ", ".join("?" for _ in selected_ids)
        query += f" WHERE announcement_id IN ({placeholders})"
        params.extend(sorted(selected_ids))
    query += " ORDER BY id ASC"
    return conn.execute(query, tuple(params)).fetchall()


def load_text_artifact_rows(conn: sqlite3.Connection, selected_ids: set[int]) -> list[sqlite3.Row]:
    query = """
        SELECT file_id, announcement_id, raw_text_path, clean_text_path
        FROM document_texts
    """
    params: list[object] = []
    if selected_ids:
        placeholders = ", ".join("?" for _ in selected_ids)
        query += f" WHERE announcement_id IN ({placeholders})"
        params.extend(sorted(selected_ids))
    rows = conn.execute(query, tuple(params)).fetchall()
    return [row for row in rows if row["raw_text_path"] or row["clean_text_path"]]


def build_file_move_plan(project_root: Path, download_root: Path, row: sqlite3.Row) -> FileMovePlan | None:
    old_rel = str(row["file_path"] or "").strip()
    if not old_rel:
        return None
    old_abs = resolve_project_path(project_root, old_rel)
    announcement_id = int(row["announcement_id"])
    new_dir = download_root / build_announcement_dir_name(announcement_id)
    new_name = sanitize_download_filename(Path(old_rel).name)
    new_abs = new_dir / new_name
    new_rel = project_relative_path(project_root, new_abs)
    if old_rel == new_rel:
        return None
    return FileMovePlan(
        file_id=int(row["id"]),
        announcement_id=announcement_id,
        old_rel=old_rel,
        new_rel=new_rel,
        old_name=str(row["file_name"] or Path(old_rel).name),
        new_name=new_name,
        old_abs=old_abs,
        new_abs=new_abs,
    )


def build_text_artifact_plans(
    project_root: Path,
    extracted_root: Path,
    rows: list[sqlite3.Row],
) -> list[TextArtifactPlan]:
    plans: list[TextArtifactPlan] = []
    for row in rows:
        announcement_id = int(row["announcement_id"])
        for column in ("raw_text_path", "clean_text_path"):
            old_rel = str(row[column] or "").strip()
            if not old_rel:
                continue
            old_abs = resolve_project_path(project_root, old_rel)
            new_abs = rewrite_extracted_path(old_abs, extracted_root, announcement_id)
            new_rel = project_relative_path(project_root, new_abs)
            if old_rel == new_rel:
                continue
            plans.append(
                TextArtifactPlan(
                    file_id=int(row["file_id"]),
                    column=column,
                    old_rel=old_rel,
                    new_rel=new_rel,
                    old_abs=old_abs,
                    new_abs=new_abs,
                )
            )
    return plans


def rewrite_extracted_path(path: Path, extracted_root: Path, announcement_id: int) -> Path:
    try:
        relative = path.relative_to(extracted_root)
    except ValueError:
        return path
    parts = list(relative.parts)
    if not parts:
        return path
    parts[0] = build_announcement_dir_name(announcement_id)
    return extracted_root.joinpath(*parts)


@dataclass
class MoveOutcome:
    success: bool
    changed: bool
    final_abs: Path
    final_rel: str


def apply_file_move(project_root: Path, plan: FileMovePlan | TextArtifactPlan, *, apply: bool) -> MoveOutcome:
    old_abs = plan.old_abs
    target_abs = plan.new_abs
    final_abs = target_abs
    if old_abs == target_abs:
        if old_abs.exists():
            return MoveOutcome(True, False, final_abs, plan.new_rel)
        return MoveOutcome(False, False, final_abs, plan.new_rel)
    if old_abs.exists():
        if target_abs.exists():
            final_abs = ensure_unique_path(target_abs)
        if apply:
            final_abs.parent.mkdir(parents=True, exist_ok=True)
            old_abs.rename(final_abs)
        return MoveOutcome(True, True, final_abs, project_relative_path(project_root, final_abs))
    if target_abs.exists():
        return MoveOutcome(True, False, target_abs, project_relative_path(project_root, target_abs))
    return MoveOutcome(False, False, target_abs, plan.new_rel)


def update_string_field_with_mapping(
    conn: sqlite3.Connection,
    table: str,
    column: str,
    mapping: dict[str, str],
    *,
    updated_at: str | None = None,
) -> int:
    if not mapping:
        return 0
    rows = conn.execute(
        f"SELECT id, {column} FROM {table} WHERE {column} IS NOT NULL AND TRIM({column}) <> ''"
    ).fetchall()
    updated = 0
    for row in rows:
        original = row[column]
        if original is None:
            continue
        replaced = apply_path_mapping(str(original), mapping)
        if replaced == original:
            continue
        if updated_at is not None and table == "document_texts":
            conn.execute(
                f"UPDATE {table} SET {column} = ?, updated_at = ? WHERE id = ?",
                (replaced, updated_at, row["id"]),
            )
        else:
            conn.execute(
                f"UPDATE {table} SET {column} = ? WHERE id = ?",
                (replaced, row["id"]),
            )
        updated += 1
    return updated


def apply_path_mapping(value: str, mapping: dict[str, str]) -> str:
    output = value
    for old_rel, new_rel in sorted(mapping.items(), key=lambda item: len(item[0]), reverse=True):
        output = output.replace(old_rel, new_rel)
    return output


def cleanup_empty_announcement_dirs(root: Path) -> int:
    removed = 0
    if not root.exists():
        return removed
    directories = sorted(
        [
            path
            for path in root.rglob("*")
            if path.is_dir() and parse_announcement_id_from_path(path) is not None
        ],
        key=lambda path: len(path.parts),
        reverse=True,
    )
    for path in directories:
        try:
            next(path.iterdir())
        except StopIteration:
            path.rmdir()
            removed += 1
        except OSError:
            continue
    return removed


def add_sample(stats: MigrationStats, kind: str, old_rel: str, new_rel: str, sample_limit: int) -> None:
    if len(stats.samples) >= sample_limit:
        return
    stats.samples.append({"kind": kind, "from": old_rel, "to": new_rel})


def resolve_project_path(project_root: Path, raw_path: str | Path) -> Path:
    path = Path(raw_path)
    if path.is_absolute():
        return path
    return (project_root / path).resolve()


def project_relative_path(project_root: Path, path: Path) -> str:
    try:
        return str(path.resolve().relative_to(project_root.resolve()))
    except ValueError:
        return str(path)
