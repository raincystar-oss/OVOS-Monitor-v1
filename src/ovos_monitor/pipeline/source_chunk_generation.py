from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from ovos_monitor.core.config import AppConfig
from ovos_monitor.db import replace_source_chunks
from ovos_monitor.pipeline.material_identity import evaluate_and_store_material_identity
from ovos_monitor.pipeline.source_chunks import build_controlled_source_chunk_records, build_source_chunk_records

LOGGER = logging.getLogger(__name__)


@dataclass
class SourceChunkGenerationStats:
    announcements_selected: int = 0
    document_texts_selected: int = 0
    document_texts_processed: int = 0
    document_texts_skipped: int = 0
    chunks_written: int = 0
    material_identity_matched: int = 0
    material_identity_weak_match: int = 0
    material_identity_mismatch: int = 0
    material_identity_unknown: int = 0
    errors: list[str] = field(default_factory=list)


def run_source_chunk_generation(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    *,
    announcement_ids: list[int] | None = None,
    max_cases: int | None = None,
) -> SourceChunkGenerationStats:
    stats = SourceChunkGenerationStats()
    selected_ids = select_announcement_ids_for_source_chunk_generation(
        conn,
        chunking_profile=cfg.m7_source_chunks.chunking_profile,
        announcement_ids=announcement_ids,
        max_cases=max_cases,
    )
    stats.announcements_selected = len(selected_ids)
    created_at = datetime.now(UTC).isoformat()

    for announcement_id in selected_ids:
        rows = load_document_text_rows(conn, announcement_id)
        stats.document_texts_selected += len(rows)
        for row in rows:
            try:
                written = generate_chunks_for_document_text(conn, cfg, row, created_at=created_at)
            except Exception as exc:
                message = f"announcement_id={announcement_id} document_text_id={row['id']}: {exc}"
                stats.errors.append(message)
                LOGGER.exception("SourceChunk generation failed: %s", message)
                continue
            if written is None:
                stats.document_texts_skipped += 1
                continue
            stats.document_texts_processed += 1
            stats.chunks_written += written
        identity = evaluate_and_store_material_identity(conn, announcement_id)
        if identity.status == "matched":
            stats.material_identity_matched += 1
        elif identity.status == "weak_match":
            stats.material_identity_weak_match += 1
        elif identity.status == "mismatch":
            stats.material_identity_mismatch += 1
        else:
            stats.material_identity_unknown += 1
        conn.commit()
        LOGGER.info(
            "M7 v2 SourceChunk generation batch item complete: announcement_id=%s docs=%s chunks_written_total=%s material_identity=%s score=%s",
            announcement_id,
            len(rows),
            stats.chunks_written,
            identity.status,
            identity.score,
        )

    return stats


def select_announcement_ids_for_source_chunk_generation(
    conn: sqlite3.Connection,
    *,
    chunking_profile: str = "legacy_v1",
    announcement_ids: list[int] | None = None,
    max_cases: int | None = None,
) -> list[int]:
    if announcement_ids:
        ids = [int(value) for value in announcement_ids]
    else:
        rows = conn.execute(
            """
            SELECT DISTINCT dt.announcement_id
            FROM document_texts dt
            WHERE (dt.parse_status = 'parsed' OR dt.has_text = 1)
              AND (dt.clean_text_path IS NOT NULL OR dt.raw_text_path IS NOT NULL)
              AND NOT EXISTS (
                  SELECT 1
                  FROM source_chunks sc
                  WHERE sc.announcement_id = dt.announcement_id
                    AND IFNULL(sc.chunking_profile, 'legacy_v1') = ?
              )
            ORDER BY dt.announcement_id
            """
            ,
            (chunking_profile,),
        ).fetchall()
        ids = [int(row["announcement_id"]) for row in rows]
    if max_cases is not None:
        ids = ids[: max(0, int(max_cases))]
    return ids


def load_document_text_rows(conn: sqlite3.Connection, announcement_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        """
        SELECT
            dt.*,
            f.file_name AS stored_file_name,
            pc.document_set_type AS card_document_set_type
        FROM document_texts dt
        LEFT JOIN files f ON f.id = dt.file_id
        LEFT JOIN project_cards pc ON pc.announcement_id = dt.announcement_id
        WHERE dt.announcement_id = ?
          AND (dt.parse_status = 'parsed' OR dt.has_text = 1)
        ORDER BY dt.file_id, dt.id
        """,
        (announcement_id,),
    ).fetchall()


def generate_chunks_for_document_text(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    row: sqlite3.Row,
    *,
    created_at: str,
) -> int | None:
    document_text_id = int(row["id"])
    is_relevant = int(row["is_relevant"] or 0)
    document_role_rank = row["document_role_rank"]
    if not is_relevant or document_role_rank == "exclude_from_primary_profile":
        replace_source_chunks(conn, document_text_id, [], chunking_profile=cfg.m7_source_chunks.chunking_profile)
        return None

    clean_text = read_text_file(row["clean_text_path"] or row["raw_text_path"], cfg)
    if not clean_text:
        replace_source_chunks(conn, document_text_id, [], chunking_profile=cfg.m7_source_chunks.chunking_profile)
        return None

    file_name = row["stored_file_name"] or row["document_name"] or ""
    builder_kwargs = dict(
        announcement_id=int(row["announcement_id"]),
        document_text_id=document_text_id,
        file_id=int(row["file_id"]),
        file_name=file_name,
        text=clean_text,
        document_type=row["document_type"],
        document_role_rank=document_role_rank,
        document_set_type=row["card_document_set_type"],
        target_chars=cfg.m7_source_chunks.target_chars,
        max_chars=cfg.m7_source_chunks.max_chars,
        min_merge_chars=cfg.m7_source_chunks.min_merge_chars,
        long_paragraph_split_chars=cfg.m7_source_chunks.long_paragraph_split_chars,
        table_max_chars=cfg.m7_source_chunks.table_max_chars,
        table_row_group_chars=cfg.m7_source_chunks.table_row_group_chars,
        title_page_max_chars=cfg.m7_source_chunks.title_page_max_chars,
        toc_max_chars=cfg.m7_source_chunks.toc_max_chars,
        include_section_path_in_text=cfg.m7_source_chunks.include_section_path_in_text,
        chunking_profile=cfg.m7_source_chunks.chunking_profile,
        embedding_version=cfg.m7_source_chunks.embedding_version or cfg.ollama.embedding_model,
        created_at=created_at,
    )
    if use_controlled_source_chunk_builder(cfg):
        records = build_controlled_source_chunk_records(
            **builder_kwargs,
            fragments=load_document_fragment_rows(conn, document_text_id),
        )
    else:
        records = build_source_chunk_records(**builder_kwargs)
    source_ids = replace_source_chunks(
        conn,
        document_text_id,
        records,
        chunking_profile=cfg.m7_source_chunks.chunking_profile,
    )
    return len(source_ids)


def use_controlled_source_chunk_builder(cfg: AppConfig) -> bool:
    return bool(cfg.m7_source_chunks.controlled_mode) or cfg.m7_source_chunks.chunking_profile == "local_v3_controlled"


def load_document_fragment_rows(conn: sqlite3.Connection, document_text_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        """
        SELECT
            fragment_index, fragment_text, page_from, page_to, char_start, char_end,
            selection_reason, parse_quality, fragment_kind, fragment_format, topic_primary,
            topic_secondary_json, fragment_role, source_scope, fact_candidate_types_json,
            fact_extraction_mode, brief_extractive, brief_status, evidence_priority,
            evidence_reason, llm_action, fragment_confidence, inline_blocks_json,
            is_duplicate, duplicate_of_fragment_id
        FROM document_fragments
        WHERE document_text_id = ?
        ORDER BY fragment_index
        """,
        (int(document_text_id),),
    ).fetchall()


def read_text_file(path_value: str | None, cfg: AppConfig) -> str | None:
    if not path_value:
        return None
    candidates = candidate_paths(path_value, cfg)
    for path in candidates:
        if path.exists() and path.is_file():
            return path.read_text(encoding="utf-8", errors="ignore").strip()
    return None


def candidate_paths(path_value: str, cfg: AppConfig) -> list[Path]:
    path = Path(path_value)
    if path.is_absolute():
        return [path]
    candidates = [Path.cwd() / path]
    sqlite_parent = Path(cfg.paths.sqlite_path).parent
    if not sqlite_parent.is_absolute():
        candidates.append(Path.cwd() / sqlite_parent.parent.parent / path)
    extracted_parent = Path(cfg.paths.extracted_dir).parent
    if not extracted_parent.is_absolute():
        candidates.append(Path.cwd() / extracted_parent / path)
    return dedupe_paths(candidates)


def dedupe_paths(paths: list[Path]) -> list[Path]:
    seen: set[str] = set()
    output: list[Path] = []
    for path in paths:
        key = str(path)
        if key in seen:
            continue
        seen.add(key)
        output.append(path)
    return output
