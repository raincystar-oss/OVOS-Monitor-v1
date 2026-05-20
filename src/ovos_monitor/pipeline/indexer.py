from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import uuid
from dataclasses import dataclass
from pathlib import Path

import requests

from ovos_monitor.core.config import AppConfig

LOGGER = logging.getLogger(__name__)


@dataclass
class IndexStats:
    files_selected: int = 0
    files_indexed: int = 0
    files_failed: int = 0
    chunks_total: int = 0
    chunks_indexed: int = 0
    chunks_failed: int = 0
    embedding_calls: int = 0
    embedding_errors: int = 0
    weaviate_errors: int = 0


def run_indexing(conn: sqlite3.Connection, cfg: AppConfig) -> IndexStats:
    stats = IndexStats()
    rows = conn.execute(
        """
        SELECT
            f.id AS file_id,
            f.announcement_id,
            f.file_name,
            f.file_path,
            f.extracted_path,
            f.created_at,
            d.materials_url,
            a.post_url
        FROM files f
        LEFT JOIN monitoring_details d ON d.announcement_id = f.announcement_id
        LEFT JOIN announcements a ON a.id = f.announcement_id
        WHERE f.exclude_flag = 0
          AND f.extracted_path IS NOT NULL
          AND IFNULL(f.indexed_flag, 0) = 0
          AND (
                f.file_hash IS NULL
                OR NOT EXISTS (
                    SELECT 1
                    FROM files fx
                    WHERE fx.announcement_id = f.announcement_id
                      AND fx.file_hash = f.file_hash
                      AND fx.id <> f.id
                      AND IFNULL(fx.indexed_flag, 0) = 1
                )
              )
        ORDER BY f.id ASC
        """
    ).fetchall()
    stats.files_selected = len(rows)
    if not rows:
        return stats

    session = requests.Session()
    timeout = max(15, cfg.document_rules.llm_timeout_sec)

    try:
        ensure_weaviate_class(session, cfg, timeout=timeout)
    except Exception:
        LOGGER.exception("Weaviate schema initialization failed")
        stats.files_failed = len(rows)
        stats.weaviate_errors += 1
        return stats

    for row in rows:
        file_id = int(row["file_id"])
        extracted_path = Path(row["extracted_path"])
        try:
            text = extracted_path.read_text(encoding="utf-8", errors="ignore")
            chunks = chunk_text(text, cfg.document_rules.chunk_size, cfg.document_rules.chunk_overlap)
            if not chunks:
                mark_file_indexed(conn, file_id, indexed=False)
                stats.files_failed += 1
                continue

            file_ok = True
            for chunk_idx, chunk in enumerate(chunks):
                stats.chunks_total += 1
                try:
                    vector = embed_text(session, cfg, chunk, timeout=timeout)
                    stats.embedding_calls += 1
                except Exception:
                    stats.embedding_errors += 1
                    stats.chunks_failed += 1
                    file_ok = False
                    LOGGER.exception("Embedding failed for file_id=%s chunk=%s", file_id, chunk_idx)
                    continue

                obj = build_object_payload(row, chunk, chunk_idx, vector, cfg.weaviate.collection)
                try:
                    push_object_to_weaviate(session, cfg, obj, timeout=timeout)
                    stats.chunks_indexed += 1
                except Exception:
                    stats.weaviate_errors += 1
                    stats.chunks_failed += 1
                    file_ok = False
                    LOGGER.exception("Weaviate indexing failed for file_id=%s chunk=%s", file_id, chunk_idx)

            mark_file_indexed(conn, file_id, indexed=file_ok)
            if file_ok:
                stats.files_indexed += 1
            else:
                stats.files_failed += 1
        except Exception:
            LOGGER.exception("Indexing failed for file_id=%s extracted_path=%s", file_id, extracted_path)
            mark_file_indexed(conn, file_id, indexed=False)
            stats.files_failed += 1
    conn.commit()
    return stats


def ensure_weaviate_class(session: requests.Session, cfg: AppConfig, timeout: int) -> None:
    class_name = cfg.weaviate.collection
    schema_url = f"{cfg.weaviate.url.rstrip('/')}/v1/schema"
    resp = session.get(schema_url, timeout=timeout)
    resp.raise_for_status()
    data = resp.json()
    classes = data.get("classes", []) if isinstance(data, dict) else []
    existing = {item.get("class") for item in classes if isinstance(item, dict)}
    if class_name in existing:
        return

    payload = {
        "class": class_name,
        "description": "OVOS monitoring indexed chunks",
        "vectorizer": "none",
        "properties": [
            {"name": "text", "dataType": ["text"]},
            {"name": "announcement_id", "dataType": ["int"]},
            {"name": "file_id", "dataType": ["int"]},
            {"name": "file_name", "dataType": ["text"]},
            {"name": "file_path", "dataType": ["text"]},
            {"name": "extracted_path", "dataType": ["text"]},
            {"name": "post_url", "dataType": ["text"]},
            {"name": "materials_url", "dataType": ["text"]},
            {"name": "created_at", "dataType": ["text"]},
            {"name": "chunk_index", "dataType": ["int"]},
            {"name": "chunk_hash", "dataType": ["text"]},
        ],
    }
    create_resp = session.post(schema_url, json=payload, timeout=timeout)
    create_resp.raise_for_status()


def chunk_text(text: str, chunk_size: int, chunk_overlap: int) -> list[str]:
    clean = text.strip()
    if not clean:
        return []
    size = max(200, int(chunk_size))
    overlap = max(0, min(size - 50, int(chunk_overlap)))
    step = max(1, size - overlap)
    chunks: list[str] = []
    cursor = 0
    while cursor < len(clean):
        chunk = clean[cursor : cursor + size].strip()
        if chunk:
            chunks.append(chunk)
        cursor += step
    return chunks


def embed_text(session: requests.Session, cfg: AppConfig, text: str, timeout: int) -> list[float]:
    base_url = cfg.ollama.url.rstrip("/")
    payload = {"model": cfg.ollama.embedding_model, "prompt": text}
    resp = session.post(f"{base_url}/api/embeddings", json=payload, timeout=timeout)
    if resp.status_code == 404:
        resp = session.post(f"{base_url}/api/embed", json={"model": cfg.ollama.embedding_model, "input": text}, timeout=timeout)
    resp.raise_for_status()
    data = resp.json()
    embedding = data.get("embedding")
    if embedding is None and isinstance(data.get("embeddings"), list) and data["embeddings"]:
        first = data["embeddings"][0]
        if isinstance(first, list):
            embedding = first
    if not isinstance(embedding, list) or not embedding:
        raise ValueError("Invalid embedding response")
    return [float(v) for v in embedding]


def build_object_payload(
    row: sqlite3.Row,
    chunk: str,
    chunk_idx: int,
    vector: list[float],
    class_name: str,
) -> dict:
    file_id = int(row["file_id"])
    hash_value = hashlib.sha1(chunk.encode("utf-8", errors="ignore")).hexdigest()[:16]
    object_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"ovos:{file_id}:{chunk_idx}:{hash_value}"))
    return {
        "class": class_name,
        "id": object_id,
        "vector": vector,
        "properties": {
            "text": chunk,
            "announcement_id": int(row["announcement_id"]),
            "file_id": file_id,
            "file_name": row["file_name"] or "",
            "file_path": row["file_path"] or "",
            "extracted_path": row["extracted_path"] or "",
            "post_url": row["post_url"] or "",
            "materials_url": row["materials_url"] or "",
            "created_at": row["created_at"] or "",
            "chunk_index": chunk_idx,
            "chunk_hash": hash_value,
        },
    }


def push_object_to_weaviate(session: requests.Session, cfg: AppConfig, payload: dict, timeout: int) -> None:
    url = f"{cfg.weaviate.url.rstrip('/')}/v1/objects"
    resp = session.post(url, json=payload, timeout=timeout)
    if resp.status_code in (409,):
        return
    if resp.status_code >= 400:
        try:
            err = json.dumps(resp.json(), ensure_ascii=False)
        except Exception:
            err = resp.text
        raise RuntimeError(f"Weaviate error {resp.status_code}: {err}")


def mark_file_indexed(conn: sqlite3.Connection, file_id: int, indexed: bool) -> None:
    conn.execute(
        "UPDATE files SET indexed_flag = ? WHERE id = ?",
        (1 if indexed else 0, file_id),
    )
