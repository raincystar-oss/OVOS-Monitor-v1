from __future__ import annotations

import sqlite3
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.indexer import embed_text
from ovos_monitor.pipeline import source_chunk_indexer as sci


class FakeResponse:
    def __init__(self, status_code: int, payload: dict | None = None, text: str = "") -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = text

    def json(self) -> dict:
        if self._payload is None:
            raise ValueError("no json")
        return self._payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeWeaviateSession:
    def __init__(self, post_responses: list[FakeResponse], delete_responses: list[FakeResponse] | None = None) -> None:
        self.post_responses = list(post_responses)
        self.delete_responses = list(delete_responses or [])
        self.calls: list[tuple[str, str]] = []

    def post(self, url, json, timeout):
        self.calls.append(("post", url))
        return self.post_responses.pop(0)

    def delete(self, url, timeout):
        self.calls.append(("delete", url))
        return self.delete_responses.pop(0)


class FakeEmbeddingSession:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    def post(self, url, json, timeout):
        self.calls.append((url, json))
        if url.endswith("/api/embeddings"):
            return FakeResponse(404, {"error": "not found"})
        if url.endswith("/api/embed"):
            return FakeResponse(200, {"embeddings": [[0.4, 0.5, 0.6]]})
        return FakeResponse(500, {})


class SourceChunkIndexerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys = ON")
        initialize_schema(self.conn)
        self.now = "2026-05-12T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "test", "https://example.test/1", "Project", self.now, self.now),
        )
        self.conn.execute(
            """
            INSERT INTO files (
                id, announcement_id, file_name, file_path, file_ext, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (10, 1, "doc.pdf", "data/downloads/anncmnt_1/doc.pdf", "pdf", self.now),
        )
        self.conn.execute(
            """
            INSERT INTO document_texts (
                id, announcement_id, file_id, document_name, document_path,
                parse_status, has_text, is_scanned, is_relevant,
                manual_review_flag, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (20, 1, 10, "doc.pdf", "data/downloads/anncmnt_1/doc.pdf", "parsed", 1, 0, 1, 0, self.now, self.now),
        )
        self.conn.execute(
            """
            INSERT INTO source_chunks (
                source_id, announcement_id, document_text_id, file_id, file_name,
                document_type, document_role_rank, document_set_type, section_path,
                chunk_index, chunk_hash, chunk_kind, extraction_source, topic_hint,
                text_quality_flags_json, text, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "src_1_10_0_hash",
                1,
                20,
                10,
                "doc.pdf",
                "pz",
                "primary",
                "project_documentation",
                "1. Общие сведения",
                0,
                "hash",
                "text_block",
                "parsed_text",
                "customer",
                '["short_chunk"]',
                "Заказчик: ООО Тест.",
                self.now,
                self.now,
            ),
        )
        self.conn.commit()

    def tearDown(self) -> None:
        self.conn.close()

    def test_select_source_chunks_for_indexing_skips_current_collection(self) -> None:
        cfg = AppConfig()
        rows = sci.select_source_chunks_for_indexing(
            self.conn,
            collection=cfg.weaviate.source_chunk_collection,
            announcement_ids=[1],
        )
        self.assertEqual(len(rows), 1)

        sci.mark_source_chunk_indexed(
            self.conn,
            "src_1_10_0_hash",
            collection=cfg.weaviate.source_chunk_collection,
            object_id="object-1",
        )
        rows_after = sci.select_source_chunks_for_indexing(
            self.conn,
            collection=cfg.weaviate.source_chunk_collection,
            announcement_ids=[1],
        )
        self.assertEqual(rows_after, [])

    def test_select_source_chunks_for_indexing_filters_active_chunking_profile(self) -> None:
        self.conn.executemany(
            """
            INSERT INTO source_chunks (
                source_id, announcement_id, document_text_id, file_id, file_name,
                document_type, document_role_rank, document_set_type, section_path,
                chunk_index, chunk_hash, chunk_kind, extraction_source,
                retrieval_scope, indexing_tier, table_role, chunking_profile,
                topic_hint, text_quality_flags_json, text, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "src_local_v2_1_10_100_hash",
                    1,
                    20,
                    10,
                    "doc.pdf",
                    "pz",
                    "primary",
                    "project_documentation",
                    "1. test",
                    100,
                    "hash_v2",
                    "text_block",
                    "parsed_text",
                    "card_core",
                    "card_core",
                    None,
                    "local_v2",
                    "customer",
                    "[]",
                    "Legacy local v2 chunk.",
                    self.now,
                    self.now,
                ),
                (
                    "src_local_v3_controlled_1_10_3000000_hash",
                    1,
                    20,
                    10,
                    "doc.pdf",
                    "pz",
                    "primary",
                    "project_documentation",
                    "1. test",
                    3_000_000,
                    "hash_v3",
                    "text_block",
                    "parsed_text",
                    "card_core",
                    "card_core",
                    None,
                    "local_v3_controlled",
                    "customer",
                    "[]",
                    "Controlled local v3 chunk.",
                    self.now,
                    self.now,
                ),
            ],
        )
        self.conn.commit()
        cfg = AppConfig()
        cfg.m7_source_chunks.chunking_profile = "local_v3_controlled"
        cfg.m7_source_chunks.source_chunk_collection = "OvosSourceChunkLocalV3Controlled"

        rows = sci.select_source_chunks_for_indexing(
            self.conn,
            collection=cfg.m7_source_chunks.source_chunk_collection,
            chunking_profile=cfg.m7_source_chunks.chunking_profile,
            announcement_ids=[1],
        )

        self.assertEqual([row["source_id"] for row in rows], ["src_local_v3_controlled_1_10_3000000_hash"])

        sci.mark_source_chunk_indexed(
            self.conn,
            "src_local_v3_controlled_1_10_3000000_hash",
            collection=cfg.m7_source_chunks.source_chunk_collection,
            object_id="object-v3",
        )
        rows_after_index = sci.select_source_chunks_for_indexing(
            self.conn,
            collection=cfg.m7_source_chunks.source_chunk_collection,
            chunking_profile=cfg.m7_source_chunks.chunking_profile,
            announcement_ids=[1],
        )
        self.assertEqual(rows_after_index, [])

        forced_rows = sci.select_source_chunks_for_indexing(
            self.conn,
            collection=cfg.m7_source_chunks.source_chunk_collection,
            chunking_profile=cfg.m7_source_chunks.chunking_profile,
            announcement_ids=[1],
            force=True,
        )
        self.assertEqual([row["source_id"] for row in forced_rows], ["src_local_v3_controlled_1_10_3000000_hash"])

    def test_build_source_chunk_object_payload_preserves_retrieval_metadata(self) -> None:
        row = self.conn.execute("SELECT * FROM source_chunks WHERE source_id = ?", ("src_1_10_0_hash",)).fetchone()
        payload = sci.build_source_chunk_object_payload(row, [0.1, 0.2], "OvosSourceChunk")

        self.assertEqual(payload["class"], "OvosSourceChunk")
        self.assertEqual(payload["properties"]["source_id"], "src_1_10_0_hash")
        self.assertEqual(payload["properties"]["announcement_id"], 1)
        self.assertEqual(payload["properties"]["document_type"], "pz")
        self.assertEqual(payload["properties"]["document_role_rank"], "primary")
        self.assertEqual(payload["properties"]["topic_hint"], "customer")
        self.assertEqual(payload["vector"], [0.1, 0.2])

    def test_embed_text_falls_back_to_new_ollama_embed_endpoint(self) -> None:
        cfg = AppConfig()
        session = FakeEmbeddingSession()

        vector = embed_text(session, cfg, "текст", timeout=10)

        self.assertEqual(vector, [0.4, 0.5, 0.6])
        self.assertTrue(session.calls[0][0].endswith("/api/embeddings"))
        self.assertTrue(session.calls[1][0].endswith("/api/embed"))
        self.assertEqual(session.calls[1][1]["input"], "текст")

    def test_run_source_chunk_indexing_marks_success_without_real_network(self) -> None:
        cfg = AppConfig()
        original_ensure = sci.ensure_source_chunk_weaviate_class
        original_embed = sci.embed_text
        original_upsert = sci.upsert_object_to_weaviate
        try:
            sci.ensure_source_chunk_weaviate_class = lambda session, cfg, timeout: None
            sci.embed_text = lambda session, cfg, text, timeout: [0.1, 0.2, 0.3]
            sci.upsert_object_to_weaviate = lambda session, cfg, payload, timeout: None

            stats = sci.run_source_chunk_indexing(
                self.conn,
                cfg,
                announcement_ids=[1],
                limit=10,
            )
        finally:
            sci.ensure_source_chunk_weaviate_class = original_ensure
            sci.embed_text = original_embed
            sci.upsert_object_to_weaviate = original_upsert

        self.assertEqual(stats.source_chunks_selected, 1)
        self.assertEqual(stats.source_chunks_indexed, 1)
        row = self.conn.execute(
            "SELECT weaviate_collection, weaviate_object_id, weaviate_indexed_at FROM source_chunks WHERE source_id = ?",
            ("src_1_10_0_hash",),
        ).fetchone()
        self.assertEqual(row["weaviate_collection"], cfg.weaviate.source_chunk_collection)
        self.assertTrue(row["weaviate_object_id"])
        self.assertTrue(row["weaviate_indexed_at"])

    def test_upsert_creates_object_with_post(self) -> None:
        cfg = AppConfig()
        session = FakeWeaviateSession([FakeResponse(201)])
        payload = {
            "class": "OvosSourceChunk",
            "id": "object-1",
            "vector": [0.1],
            "properties": {"text": "test"},
        }

        sci.upsert_object_to_weaviate(session, cfg, payload, timeout=10)

        self.assertEqual(session.calls, [("post", "http://localhost:8080/v1/objects")])

    def test_upsert_replaces_existing_object(self) -> None:
        cfg = AppConfig()
        session = FakeWeaviateSession(
            [
                FakeResponse(422, {"error": [{"message": "object already exists"}]}),
                FakeResponse(201),
            ],
            [FakeResponse(204)],
        )
        payload = {
            "class": "OvosSourceChunk",
            "id": "object-1",
            "vector": [0.1],
            "properties": {"text": "test"},
        }

        sci.upsert_object_to_weaviate(session, cfg, payload, timeout=10)

        self.assertEqual(
            session.calls,
            [
                ("post", "http://localhost:8080/v1/objects"),
                ("delete", "http://localhost:8080/v1/objects/OvosSourceChunk/object-1"),
                ("post", "http://localhost:8080/v1/objects"),
            ],
        )


if __name__ == "__main__":
    unittest.main()
