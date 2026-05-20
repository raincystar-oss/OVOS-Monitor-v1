from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass, field

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.material_identity import MISMATCH_STATUS
from ovos_monitor.pipeline.source_chunk_generation import SourceChunkGenerationStats, run_source_chunk_generation


LOGGER = logging.getLogger(__name__)

PROFILE_READY = "ready"
PROFILE_GENERATED_MISSING_CHUNKS = "generated_missing_chunks"
PROFILE_NEEDS_INDEXING = "needs_indexing"
PROFILE_GAP = "profile_gap"
PROFILE_GAP_UNRESOLVED = "profile_gap_unresolved"
PROFILE_SOURCE_MATERIAL_MISSING = "source_material_missing"
M7_V2_RETRYABLE_OUTPUT_STATUSES = {"failed_source_profile_gap"}
M7_V2_MATERIAL_MISMATCH_OUTPUT_STATUS = "failed_material_mismatch"
M7_V2_MIN_INDEXED_ACTIVE_PROFILE_RATIO = 0.8

M7_QUEUE_READY_SKIP = "ready_skip"
M7_QUEUE_PENDING_BUILD = "pending_build"
M7_QUEUE_PENDING_RETRY = "pending_retry"
M7_QUEUE_BLOCKED_MATERIAL_MISMATCH = "blocked_material_mismatch"
M7_QUEUE_BLOCKED_NO_CHUNKS = "blocked_no_chunks"
M7_QUEUE_BLOCKED_INDEXING_FAILED = "blocked_indexing_failed"
M7_QUEUE_BLOCKED_PROFILE_GAP = "blocked_profile_gap"


@dataclass(frozen=True)
class SourceProfileSummary:
    announcement_id: int
    chunking_profile: str
    status: str
    source_chunks_total: int = 0
    active_profile_chunks: int = 0
    indexed_active_profile_chunks: int = 0
    legacy_chunks: int = 0
    document_texts_available: int = 0
    generated_chunks: int = 0

    @property
    def is_ready(self) -> bool:
        return self.status in {PROFILE_READY, PROFILE_GENERATED_MISSING_CHUNKS}

    @property
    def indexed_active_profile_ratio(self) -> float | None:
        if self.active_profile_chunks <= 0:
            return None
        return round(self.indexed_active_profile_chunks / self.active_profile_chunks, 4)

    @property
    def indexing_warning(self) -> str | None:
        ratio = self.indexed_active_profile_ratio
        if (
            self.status in {PROFILE_READY, PROFILE_GENERATED_MISSING_CHUNKS}
            and ratio is not None
            and self.indexed_active_profile_chunks < self.active_profile_chunks
        ):
            return "partial_indexing_allowed"
        return None


@dataclass
class M7V2PreflightResult:
    summaries: dict[int, SourceProfileSummary]
    generation_stats: SourceChunkGenerationStats | None = None
    generated_case_ids: list[int] = field(default_factory=list)

    @property
    def profile_gap_count(self) -> int:
        return sum(1 for item in self.summaries.values() if item.status in {PROFILE_GAP, PROFILE_GAP_UNRESOLVED})

    @property
    def needs_indexing_count(self) -> int:
        return sum(1 for item in self.summaries.values() if item.status == PROFILE_NEEDS_INDEXING)

    @property
    def source_material_missing_count(self) -> int:
        return sum(1 for item in self.summaries.values() if item.status == PROFILE_SOURCE_MATERIAL_MISSING)


@dataclass(frozen=True)
class M7V2BuildReadiness:
    announcement_id: int
    status: str
    card_status: str | None = None
    pack_status: str | None = None
    material_identity_status: str | None = None
    source_profile_status: str | None = None

    @property
    def is_pending(self) -> bool:
        return self.status in {M7_QUEUE_PENDING_BUILD, M7_QUEUE_PENDING_RETRY}

    @property
    def needs_m7_output(self) -> bool:
        return self.status != M7_QUEUE_READY_SKIP

    @property
    def is_blocked(self) -> bool:
        return self.status.startswith("blocked_")


def select_announcement_ids_for_m7_v2_build(
    conn: sqlite3.Connection,
    *,
    chunking_profile: str | None = None,
    pending_only: bool = True,
) -> list[int]:
    rows = conn.execute(
        """
        WITH candidate_ids AS (
            SELECT DISTINCT announcement_id
            FROM source_chunks
            WHERE (? IS NULL OR IFNULL(chunking_profile, 'legacy_v1') = ?)
            UNION
            SELECT DISTINCT announcement_id
            FROM document_texts
            WHERE (parse_status = 'parsed' OR has_text = 1)
              AND (clean_text_path IS NOT NULL OR raw_text_path IS NOT NULL)
        )
        SELECT candidate_ids.announcement_id
        FROM candidate_ids
        LEFT JOIN project_cards_v2 pc ON pc.announcement_id = candidate_ids.announcement_id
        LEFT JOIN answer_evidence_packs aep ON aep.announcement_id = candidate_ids.announcement_id
        ORDER BY candidate_ids.announcement_id
        """,
        [chunking_profile, chunking_profile],
    ).fetchall()
    ids = [int(row[0]) for row in rows]
    if not pending_only:
        return ids
    return filter_pending_announcement_ids_for_m7_v2_build(conn, ids)


def filter_pending_announcement_ids_for_m7_v2_build(
    conn: sqlite3.Connection,
    announcement_ids: list[int],
) -> list[int]:
    """Return only ids without ready M7 v2 outputs, preserving the caller order."""
    if not announcement_ids:
        return []
    return [case_id for case_id in announcement_ids if is_pending_for_m7_v2_build(conn, int(case_id))]


def is_pending_for_m7_v2_build(conn: sqlite3.Connection, announcement_id: int) -> bool:
    return classify_m7_v2_build_readiness(conn, announcement_id).needs_m7_output


def classify_m7_v2_build_readiness(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    source_profile_status: str | None = None,
) -> M7V2BuildReadiness:
    row = conn.execute(
        """
        SELECT
            pc.status AS card_status,
            aep.status AS pack_status,
            md.material_identity_status AS material_identity_status
        FROM (SELECT ? AS announcement_id) selected
        LEFT JOIN project_cards_v2 pc ON pc.announcement_id = selected.announcement_id
        LEFT JOIN answer_evidence_packs aep ON aep.announcement_id = selected.announcement_id
        LEFT JOIN monitoring_details md ON md.announcement_id = selected.announcement_id
        """,
        (int(announcement_id),),
    ).fetchone()
    card_status = str(row["card_status"]) if row is not None and row["card_status"] is not None else None
    pack_status = str(row["pack_status"]) if row is not None and row["pack_status"] is not None else None
    material_identity_status = (
        str(row["material_identity_status"])
        if row is not None and row["material_identity_status"] is not None
        else None
    )
    material_mismatch_output_ready = (
        card_status == M7_V2_MATERIAL_MISMATCH_OUTPUT_STATUS
        and pack_status == M7_V2_MATERIAL_MISMATCH_OUTPUT_STATUS
    )

    output_pending = card_status is None or pack_status is None
    output_retryable = card_status in M7_V2_RETRYABLE_OUTPUT_STATUSES or pack_status in M7_V2_RETRYABLE_OUTPUT_STATUSES
    if material_identity_status == MISMATCH_STATUS and not material_mismatch_output_ready:
        status = M7_QUEUE_BLOCKED_MATERIAL_MISMATCH
    elif not output_pending and not output_retryable:
        status = M7_QUEUE_READY_SKIP
    elif output_retryable:
        status = M7_QUEUE_PENDING_RETRY
    else:
        status = M7_QUEUE_PENDING_BUILD

    if status == M7_QUEUE_READY_SKIP:
        pass
    elif status == M7_QUEUE_BLOCKED_MATERIAL_MISMATCH:
        pass
    elif source_profile_status == PROFILE_SOURCE_MATERIAL_MISSING:
        status = M7_QUEUE_BLOCKED_NO_CHUNKS
    elif source_profile_status == PROFILE_NEEDS_INDEXING:
        status = M7_QUEUE_BLOCKED_INDEXING_FAILED
    elif source_profile_status in {PROFILE_GAP, PROFILE_GAP_UNRESOLVED}:
        status = M7_QUEUE_BLOCKED_PROFILE_GAP

    return M7V2BuildReadiness(
        announcement_id=int(announcement_id),
        status=status,
        card_status=card_status,
        pack_status=pack_status,
        material_identity_status=material_identity_status,
        source_profile_status=source_profile_status,
    )


def build_m7_v2_queue_rows(
    conn: sqlite3.Connection,
    announcement_ids: list[int] | None = None,
    *,
    chunking_profile: str | None = None,
    backend: str = "sqlite",
) -> list[dict[str, object]]:
    ids = announcement_ids or select_announcement_ids_for_m7_v2_build(
        conn,
        chunking_profile=chunking_profile,
        pending_only=False,
    )
    rows: list[dict[str, object]] = []
    for case_id in ids:
        summary = inspect_source_profile(
            conn,
            int(case_id),
            chunking_profile or "legacy_v1",
            backend=backend,
        )
        readiness = classify_m7_v2_build_readiness(
            conn,
            int(case_id),
            source_profile_status=summary.status,
        )
        site = load_m7_v2_queue_site_metadata(conn, int(case_id))
        rows.append(
            {
                "announcement_id": int(case_id),
                "project_name": site.get("project_name"),
                "post_url": site.get("post_url"),
                "m7_queue_status": readiness.status,
                "m7_next_action": m7_v2_next_action(readiness.status),
                "card_status": readiness.card_status,
                "answer_pack_status": readiness.pack_status,
                "material_identity_status": readiness.material_identity_status,
                "source_profile_status": readiness.source_profile_status,
                "chunking_profile": summary.chunking_profile,
                "source_chunks_total": summary.source_chunks_total,
                "active_profile_chunks": summary.active_profile_chunks,
                "indexed_active_profile_chunks": summary.indexed_active_profile_chunks,
                "indexed_active_profile_ratio": summary.indexed_active_profile_ratio,
                "indexing_warning": summary.indexing_warning,
                "legacy_chunks": summary.legacy_chunks,
                "document_texts_available": summary.document_texts_available,
            }
        )
    return rows


def load_m7_v2_queue_site_metadata(conn: sqlite3.Connection, announcement_id: int) -> dict[str, object]:
    row = conn.execute(
        """
        SELECT
            a.title AS project_name,
            a.post_url
        FROM announcements a
        WHERE a.id = ?
        """,
        (int(announcement_id),),
    ).fetchone()
    if row is None:
        return {"project_name": None, "post_url": None}
    return {"project_name": row["project_name"], "post_url": row["post_url"]}


def m7_v2_next_action(queue_status: str) -> str:
    if queue_status == M7_QUEUE_READY_SKIP:
        return "skip_ready"
    if queue_status == M7_QUEUE_PENDING_BUILD:
        return "build_pending"
    if queue_status == M7_QUEUE_PENDING_RETRY:
        return "retry_m7"
    if queue_status == M7_QUEUE_BLOCKED_MATERIAL_MISMATCH:
        return "fix_materials_upstream"
    if queue_status == M7_QUEUE_BLOCKED_NO_CHUNKS:
        return "run_chunks"
    if queue_status == M7_QUEUE_BLOCKED_INDEXING_FAILED:
        return "run_index"
    if queue_status == M7_QUEUE_BLOCKED_PROFILE_GAP:
        return "run_chunks_and_index"
    return "manual_review"


def ensure_m7_v2_source_profile(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    announcement_ids: list[int],
    *,
    auto_generate_missing_chunks: bool = True,
) -> M7V2PreflightResult:
    profile = cfg.m7_source_chunks.chunking_profile or "legacy_v1"
    backend = (cfg.m7_retrieval.backend or "sqlite").strip().lower()
    summaries = {
        int(case_id): inspect_source_profile(conn, int(case_id), profile, backend=backend)
        for case_id in announcement_ids
    }

    to_generate = [
        case_id
        for case_id, summary in summaries.items()
        if summary.active_profile_chunks == 0 and summary.document_texts_available > 0
    ]
    generation_stats = None
    if auto_generate_missing_chunks and to_generate:
        LOGGER.info(
            "M7 v2 preflight: generating missing source_chunks profile=%s cases=%s",
            profile,
            ",".join(str(case_id) for case_id in to_generate),
        )
        generation_stats = run_source_chunk_generation(conn, cfg, announcement_ids=to_generate)
        generated_by_case = count_active_chunks_by_case(conn, to_generate, profile)
        summaries = {
            int(case_id): mark_generated_status(
                inspect_source_profile(conn, int(case_id), profile, backend=backend),
                generated_chunks=generated_by_case.get(int(case_id), 0),
            )
            for case_id in announcement_ids
        }

    for summary in summaries.values():
        if not summary.is_ready:
            LOGGER.warning(
                "M7 v2 preflight: announcement_id=%s status=%s profile=%s active_chunks=%s indexed_active=%s legacy_chunks=%s document_texts=%s",
                summary.announcement_id,
                summary.status,
                summary.chunking_profile,
                summary.active_profile_chunks,
                summary.indexed_active_profile_chunks,
                summary.legacy_chunks,
                summary.document_texts_available,
            )

    return M7V2PreflightResult(
        summaries=summaries,
        generation_stats=generation_stats,
        generated_case_ids=to_generate if generation_stats is not None else [],
    )


def inspect_source_profile(
    conn: sqlite3.Connection,
    announcement_id: int,
    chunking_profile: str,
    *,
    backend: str = "sqlite",
) -> SourceProfileSummary:
    total = count_rows(
        conn,
        "SELECT count(*) FROM source_chunks WHERE announcement_id = ?",
        [announcement_id],
    )
    active = count_rows(
        conn,
        """
        SELECT count(*)
        FROM source_chunks
        WHERE announcement_id = ?
          AND IFNULL(chunking_profile, 'legacy_v1') = ?
        """,
        [announcement_id, chunking_profile],
    )
    indexed_active = count_rows(
        conn,
        """
        SELECT count(*)
        FROM source_chunks
        WHERE announcement_id = ?
          AND IFNULL(chunking_profile, 'legacy_v1') = ?
          AND weaviate_indexed_at IS NOT NULL
        """,
        [announcement_id, chunking_profile],
    )
    legacy = count_rows(
        conn,
        """
        SELECT count(*)
        FROM source_chunks
        WHERE announcement_id = ?
          AND IFNULL(chunking_profile, 'legacy_v1') != ?
        """,
        [announcement_id, chunking_profile],
    )
    document_texts = count_rows(
        conn,
        """
        SELECT count(*)
        FROM document_texts
        WHERE announcement_id = ?
          AND (parse_status = 'parsed' OR has_text = 1)
          AND (clean_text_path IS NOT NULL OR raw_text_path IS NOT NULL)
        """,
        [announcement_id],
    )
    status = classify_source_profile_status(
        active_profile_chunks=active,
        indexed_active_profile_chunks=indexed_active,
        legacy_chunks=legacy,
        document_texts_available=document_texts,
        backend=backend,
        min_indexed_active_profile_ratio=M7_V2_MIN_INDEXED_ACTIVE_PROFILE_RATIO,
    )
    return SourceProfileSummary(
        announcement_id=int(announcement_id),
        chunking_profile=chunking_profile,
        status=status,
        source_chunks_total=total,
        active_profile_chunks=active,
        indexed_active_profile_chunks=indexed_active,
        legacy_chunks=legacy,
        document_texts_available=document_texts,
    )


def classify_source_profile_status(
    *,
    active_profile_chunks: int,
    indexed_active_profile_chunks: int,
    legacy_chunks: int,
    document_texts_available: int,
    backend: str,
    min_indexed_active_profile_ratio: float = M7_V2_MIN_INDEXED_ACTIVE_PROFILE_RATIO,
) -> str:
    if active_profile_chunks > 0:
        if backend == "weaviate":
            indexed_ratio = indexed_active_profile_chunks / active_profile_chunks
            if indexed_ratio < min_indexed_active_profile_ratio:
                return PROFILE_NEEDS_INDEXING
        return PROFILE_READY
    if document_texts_available > 0 and legacy_chunks > 0:
        return PROFILE_GAP
    if document_texts_available > 0:
        return PROFILE_GAP_UNRESOLVED
    return PROFILE_SOURCE_MATERIAL_MISSING


def mark_generated_status(summary: SourceProfileSummary, *, generated_chunks: int) -> SourceProfileSummary:
    status = summary.status
    if generated_chunks > 0 and summary.status == PROFILE_READY:
        status = PROFILE_GENERATED_MISSING_CHUNKS
    return SourceProfileSummary(
        announcement_id=summary.announcement_id,
        chunking_profile=summary.chunking_profile,
        status=status,
        source_chunks_total=summary.source_chunks_total,
        active_profile_chunks=summary.active_profile_chunks,
        indexed_active_profile_chunks=summary.indexed_active_profile_chunks,
        legacy_chunks=summary.legacy_chunks,
        document_texts_available=summary.document_texts_available,
        generated_chunks=generated_chunks,
    )


def count_active_chunks_by_case(
    conn: sqlite3.Connection,
    announcement_ids: list[int],
    chunking_profile: str,
) -> dict[int, int]:
    if not announcement_ids:
        return {}
    placeholders = ",".join("?" for _ in announcement_ids)
    rows = conn.execute(
        f"""
        SELECT announcement_id, count(*) AS cnt
        FROM source_chunks
        WHERE announcement_id IN ({placeholders})
          AND IFNULL(chunking_profile, 'legacy_v1') = ?
        GROUP BY announcement_id
        """,
        [*announcement_ids, chunking_profile],
    ).fetchall()
    return {int(row["announcement_id"]): int(row["cnt"] or 0) for row in rows}


def load_source_profile_summaries(
    conn: sqlite3.Connection,
    announcement_ids: list[int],
    *,
    chunking_profile: str,
    backend: str = "sqlite",
) -> list[dict[str, int | str]]:
    return [
        {
            "announcement_id": summary.announcement_id,
            "chunking_profile": summary.chunking_profile,
            "source_profile_status": summary.status,
            "source_chunks_total": summary.source_chunks_total,
            "active_profile_chunks": summary.active_profile_chunks,
            "indexed_active_profile_chunks": summary.indexed_active_profile_chunks,
            "indexed_active_profile_ratio": summary.indexed_active_profile_ratio,
            "indexing_warning": summary.indexing_warning,
            "legacy_chunks": summary.legacy_chunks,
            "document_texts_available": summary.document_texts_available,
            "generated_chunks": summary.generated_chunks,
        }
        for summary in (
            inspect_source_profile(conn, int(case_id), chunking_profile, backend=backend)
            for case_id in announcement_ids
        )
    ]


def count_rows(conn: sqlite3.Connection, query: str, params: list[object]) -> int:
    return int(conn.execute(query, params).fetchone()[0] or 0)
