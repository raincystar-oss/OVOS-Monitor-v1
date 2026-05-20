from __future__ import annotations

import json
import logging
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

import requests

from ovos_monitor.core.config import AppConfig, effective_source_chunk_collection
from ovos_monitor.pipeline.indexer import embed_text

LOGGER = logging.getLogger(__name__)


@dataclass
class SourceChunkIndexStats:
    source_chunks_selected: int = 0
    source_chunks_indexed: int = 0
    source_chunks_failed: int = 0
    embedding_calls: int = 0
    embedding_errors: int = 0
    weaviate_errors: int = 0


def run_source_chunk_indexing(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    *,
    announcement_ids: list[int] | None = None,
    limit: int | None = None,
    force: bool = False,
) -> SourceChunkIndexStats:
    stats = SourceChunkIndexStats()
    collection = effective_source_chunk_collection(cfg)
    rows = select_source_chunks_for_indexing(
        conn,
        collection=collection,
        chunking_profile=cfg.m7_source_chunks.chunking_profile,
        announcement_ids=announcement_ids,
        limit=limit,
        force=force,
    )
    stats.source_chunks_selected = len(rows)
    if not rows:
        return stats

    session = requests.Session()
    configure_weaviate_session(session, cfg)
    timeout = max(15, cfg.document_rules.llm_timeout_sec)

    try:
        ensure_source_chunk_weaviate_class(session, cfg, timeout=timeout)
    except Exception:
        LOGGER.exception("SourceChunk Weaviate schema initialization failed")
        stats.source_chunks_failed = len(rows)
        stats.weaviate_errors += 1
        return stats

    for row in rows:
        source_id = row["source_id"]
        try:
            vector = embed_text(session, cfg, row["text"], timeout=timeout)
            stats.embedding_calls += 1
        except Exception as exc:
            stats.embedding_errors += 1
            stats.source_chunks_failed += 1
            mark_source_chunk_index_error(conn, source_id, str(exc))
            LOGGER.exception("SourceChunk embedding failed source_id=%s", source_id)
            continue

        payload = build_source_chunk_object_payload(row, vector, collection)
        try:
            upsert_object_to_weaviate(session, cfg, payload, timeout=timeout)
            mark_source_chunk_indexed(
                conn,
                source_id,
                collection=collection,
                object_id=payload["id"],
            )
            stats.source_chunks_indexed += 1
        except Exception as exc:
            stats.weaviate_errors += 1
            stats.source_chunks_failed += 1
            mark_source_chunk_index_error(conn, source_id, str(exc))
            LOGGER.exception("SourceChunk Weaviate indexing failed source_id=%s", source_id)

    conn.commit()
    return stats


def configure_weaviate_session(session: requests.Session, cfg: AppConfig) -> None:
    if "ngrok" in (cfg.weaviate.url or "").lower():
        session.headers.update({"ngrok-skip-browser-warning": "true"})


def select_source_chunks_for_indexing(
    conn: sqlite3.Connection,
    *,
    collection: str,
    chunking_profile: str | None = None,
    announcement_ids: list[int] | None = None,
    limit: int | None = None,
    force: bool = False,
) -> list[sqlite3.Row]:
    clauses = [
        "text IS NOT NULL",
        "TRIM(text) <> ''",
        "(retrieval_scope IS NULL OR retrieval_scope <> 'noise_or_low_value')",
        "(indexing_tier IS NULL OR indexing_tier <> 'noise_or_low_value')",
    ]
    params: list[object] = []
    if chunking_profile:
        clauses.append("IFNULL(chunking_profile, 'legacy_v1') = ?")
        params.append(chunking_profile)
    if not force:
        clauses.append("(weaviate_indexed_at IS NULL OR IFNULL(weaviate_collection, '') <> ?)")
        params.append(collection)
    if announcement_ids:
        placeholders = ",".join("?" for _ in announcement_ids)
        clauses.append(f"announcement_id IN ({placeholders})")
        params.extend(int(item) for item in announcement_ids)
    sql = f"""
        SELECT
            source_id, announcement_id, document_text_id, file_id, file_name,
            document_type, document_role_rank, document_set_type, section_path,
            page_start, page_end, chunk_index, chunk_hash, chunk_kind,
            extraction_source, retrieval_scope, indexing_tier, table_role,
            chunking_profile, embedding_version, topic_hint, text_quality_flags_json, text
        FROM source_chunks
        WHERE {' AND '.join(clauses)}
        ORDER BY announcement_id, file_id, chunk_index
    """
    if limit is not None:
        sql += " LIMIT ?"
        params.append(max(0, int(limit)))
    return conn.execute(sql, params).fetchall()


def ensure_source_chunk_weaviate_class(
    session: requests.Session,
    cfg: AppConfig,
    *,
    timeout: int,
) -> None:
    class_name = effective_source_chunk_collection(cfg)
    schema_url = f"{cfg.weaviate.url.rstrip('/')}/v1/schema"
    resp = session.get(schema_url, timeout=timeout)
    resp.raise_for_status()
    data = resp.json()
    classes = data.get("classes", []) if isinstance(data, dict) else []
    existing_classes = {item.get("class"): item for item in classes if isinstance(item, dict)}
    if class_name in existing_classes:
        ensure_source_chunk_weaviate_properties(
            session,
            cfg,
            class_name=class_name,
            class_payload=existing_classes[class_name],
            timeout=timeout,
        )
        return

    properties = source_chunk_weaviate_properties()
    payload = {
        "class": class_name,
        "description": "OVOS M7 source chunks for card/evidence retrieval",
        "vectorizer": "none",
        "properties": properties,
    }
    create_resp = session.post(schema_url, json=payload, timeout=timeout)
    create_resp.raise_for_status()


def source_chunk_weaviate_properties() -> list[dict[str, list[str] | str]]:
    return [
        {"name": "text", "dataType": ["text"]},
        {"name": "source_id", "dataType": ["text"]},
        {"name": "announcement_id", "dataType": ["int"]},
        {"name": "document_text_id", "dataType": ["int"]},
        {"name": "file_id", "dataType": ["int"]},
        {"name": "file_name", "dataType": ["text"]},
        {"name": "document_type", "dataType": ["text"]},
        {"name": "document_role_rank", "dataType": ["text"]},
        {"name": "document_set_type", "dataType": ["text"]},
        {"name": "section_path", "dataType": ["text"]},
        {"name": "page_start", "dataType": ["int"]},
        {"name": "page_end", "dataType": ["int"]},
        {"name": "chunk_index", "dataType": ["int"]},
        {"name": "chunk_hash", "dataType": ["text"]},
        {"name": "chunk_kind", "dataType": ["text"]},
        {"name": "extraction_source", "dataType": ["text"]},
        {"name": "retrieval_scope", "dataType": ["text"]},
        {"name": "indexing_tier", "dataType": ["text"]},
        {"name": "table_role", "dataType": ["text"]},
        {"name": "chunking_profile", "dataType": ["text"]},
        {"name": "embedding_version", "dataType": ["text"]},
        {"name": "topic_hint", "dataType": ["text"]},
        {"name": "text_quality_flags_json", "dataType": ["text"]},
    ]


def ensure_source_chunk_weaviate_properties(
    session: requests.Session,
    cfg: AppConfig,
    *,
    class_name: str,
    class_payload: dict,
    timeout: int,
) -> None:
    existing = {
        item.get("name")
        for item in class_payload.get("properties", [])
        if isinstance(item, dict)
    }
    base_url = cfg.weaviate.url.rstrip("/")
    for prop in source_chunk_weaviate_properties():
        if prop["name"] in existing:
            continue
        resp = session.post(f"{base_url}/v1/schema/{class_name}/properties", json=prop, timeout=timeout)
        if resp.status_code not in (200, 201):
            raise_weaviate_error(resp)


def build_source_chunk_object_payload(
    row: sqlite3.Row,
    vector: list[float],
    class_name: str,
) -> dict:
    object_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"ovos-source-chunk:{row['source_id']}"))
    properties = {
        "text": row["text"] or "",
        "source_id": row["source_id"],
        "announcement_id": int(row["announcement_id"]),
        "document_text_id": int(row["document_text_id"]),
        "file_id": int(row["file_id"]),
        "file_name": row["file_name"] or "",
        "document_type": row["document_type"] or "",
        "document_role_rank": row["document_role_rank"] or "",
        "document_set_type": row["document_set_type"] or "",
        "section_path": row["section_path"] or "",
        "chunk_index": int(row["chunk_index"]),
        "chunk_hash": row["chunk_hash"] or "",
        "chunk_kind": row["chunk_kind"] or "",
        "extraction_source": row["extraction_source"] or "",
        "retrieval_scope": row["retrieval_scope"] or "",
        "indexing_tier": row["indexing_tier"] or "",
        "table_role": row["table_role"] or "",
        "chunking_profile": row["chunking_profile"] or "",
        "embedding_version": row["embedding_version"] or "",
        "topic_hint": row["topic_hint"] or "",
        "text_quality_flags_json": row["text_quality_flags_json"] or "",
    }
    if row["page_start"] is not None:
        properties["page_start"] = int(row["page_start"])
    if row["page_end"] is not None:
        properties["page_end"] = int(row["page_end"])
    return {
        "class": class_name,
        "id": object_id,
        "vector": vector,
        "properties": properties,
    }


def upsert_object_to_weaviate(
    session: requests.Session,
    cfg: AppConfig,
    payload: dict,
    *,
    timeout: int,
) -> None:
    base_url = cfg.weaviate.url.rstrip("/")
    class_name = payload["class"]
    object_id = payload["id"]
    objects_url = f"{base_url}/v1/objects"
    object_url = f"{objects_url}/{class_name}/{object_id}"

    resp = session.post(objects_url, json=payload, timeout=timeout)
    if resp.status_code in (200, 201):
        return
    if not is_weaviate_existing_object_response(resp):
        raise_weaviate_error(resp)

    # Weaviate does not allow changing object ids. For deterministic re-indexing,
    # replace the existing object with the same id instead of trying to mutate it.
    delete_resp = session.delete(object_url, timeout=timeout)
    if delete_resp.status_code not in (200, 202, 204, 404):
        raise_weaviate_error(delete_resp)

    recreate_resp = session.post(objects_url, json=payload, timeout=timeout)
    if recreate_resp.status_code in (200, 201):
        return
    raise_weaviate_error(recreate_resp)


def is_weaviate_existing_object_response(resp: requests.Response) -> bool:
    if resp.status_code not in (409, 422):
        return False
    try:
        text = json.dumps(resp.json(), ensure_ascii=False).lower()
    except Exception:
        text = (resp.text or "").lower()
    return "already" in text or "exist" in text or "id" in text


def mark_source_chunk_indexed(
    conn: sqlite3.Connection,
    source_id: str,
    *,
    collection: str,
    object_id: str,
) -> None:
    now = datetime.now(UTC).isoformat()
    conn.execute(
        """
        UPDATE source_chunks
        SET weaviate_collection = ?,
            weaviate_object_id = ?,
            weaviate_indexed_at = ?,
            weaviate_index_error = NULL,
            updated_at = ?
        WHERE source_id = ?
        """,
        (collection, object_id, now, now, source_id),
    )


def mark_source_chunk_index_error(conn: sqlite3.Connection, source_id: str, message: str) -> None:
    now = datetime.now(UTC).isoformat()
    conn.execute(
        """
        UPDATE source_chunks
        SET weaviate_index_error = ?,
            updated_at = ?
        WHERE source_id = ?
        """,
        (message[:1000], now, source_id),
    )


def raise_weaviate_error(resp: requests.Response) -> None:
    try:
        err = json.dumps(resp.json(), ensure_ascii=False)
    except Exception:
        err = resp.text
    raise RuntimeError(f"Weaviate error {resp.status_code}: {err}")
