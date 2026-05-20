from __future__ import annotations

import sqlite3
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig, load_app_config
from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline import m7_weaviate_retrieval as wr
from ovos_monitor.pipeline.m7_retrieval_queries import RetrievalQuery


class FakeResponse:
    def __init__(self, status_code: int, payload: dict) -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = ""

    def json(self) -> dict:
        return self._payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    def __init__(self) -> None:
        self.headers: dict[str, str] = {}
        self.posts: list[tuple[str, dict]] = []

    def post(self, url: str, json: dict, timeout: int) -> FakeResponse:
        self.posts.append((url, json))
        if url.endswith("/api/embeddings"):
            return FakeResponse(200, {"embedding": [0.1, 0.2, 0.3]})
        return FakeResponse(
            200,
            {
                "data": {
                    "Get": {
                        "OvosSourceChunk": [
                            {
                                "text": "Заказчик: ООО Тест.",
                                "source_id": "src_customer",
                                "announcement_id": 1,
                                "document_text_id": 20,
                                "file_id": 10,
                                "file_name": "doc.pdf",
                                "document_type": "pz",
                                "document_role_rank": "primary",
                                "document_set_type": "project_documentation",
                                "section_path": "1. Сведения о заказчике",
                                "chunk_index": 3,
                                "chunk_hash": "hash",
                                "chunk_kind": "text_block",
                                "extraction_source": "parsed_text",
                                "topic_hint": "customer",
                                "text_quality_flags_json": "[]",
                                "_additional": {"distance": 0.25},
                            }
                        ]
                    }
                }
            },
        )


class M7WeaviateRetrievalTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)

    def tearDown(self) -> None:
        self.conn.close()

    def test_query_uses_near_vector_and_announcement_filter(self) -> None:
        cfg = AppConfig()
        session = FakeSession()

        rows = wr.query_source_chunks_near_vector(
            session,
            cfg,
            announcement_id=1,
            vector=[0.1, 0.2],
            limit=5,
            timeout=10,
        )

        self.assertEqual(len(rows), 1)
        url, payload = session.posts[0]
        self.assertEqual(url, "http://localhost:8080/v1/graphql")
        self.assertIn("nearVector", payload["query"])
        self.assertNotIn("variables", payload)
        self.assertIn("vector: [0.1, 0.2]", payload["query"])
        self.assertIn("valueInt: 1", payload["query"])
        self.assertIn("limit: 5", payload["query"])

    def test_strict_query_filters_by_retrieval_scope(self) -> None:
        card_query = wr.build_source_chunk_graphql_query(
            "OvosSourceChunkLocalV3Controlled",
            vector=[0.1],
            announcement_id=1,
            limit=5,
            retrieval_kind="card_field",
            strict_scope_filter=True,
        )
        answer_query = wr.build_source_chunk_graphql_query(
            "OvosSourceChunkLocalV3Controlled",
            vector=[0.1],
            announcement_id=1,
            limit=5,
            retrieval_kind="answer_topic",
            strict_scope_filter=True,
        )

        self.assertIn('valueText: "card_core"', card_query)
        self.assertNotIn('valueText: "answer_core"', card_query)
        self.assertIn('valueText: "answer_core"', answer_query)
        self.assertIn('valueText: "card_core"', answer_query)
        self.assertIn('valueText: "noise_or_low_value"', card_query)
        self.assertIn('valueText: "table_noise"', card_query)

    def test_retrieval_candidates_include_query_and_vector_score(self) -> None:
        cfg = AppConfig()
        original_session = wr.requests.Session
        try:
            wr.requests.Session = lambda: FakeSession()
            candidates = wr.retrieve_weaviate_candidates_for_queries(
                self.conn,
                cfg,
                1,
                field_or_topic="customer",
                retrieval_kind="card_field",
                query_items=(RetrievalQuery(id="customer_owner", text="кто заказчик"),),
                top_k=3,
            )
        finally:
            wr.requests.Session = original_session

        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0].source_id, "src_customer")
        self.assertEqual(candidates[0].score_details["query_id"], "customer_owner")
        self.assertGreater(candidates[0].score_details["vector_score"], 0)
        self.assertGreater(candidates[0].score_details["rerank_score"], 0)
        self.assertGreater(candidates[0].score, candidates[0].score_details["vector_score"])

    def test_m7_retrieval_config_loads_from_yaml(self) -> None:
        cfg = load_app_config(ROOT / "config" / "config.m7_v2_llm.yaml")

        self.assertIn(cfg.m7_retrieval.backend, {"sqlite", "weaviate"})
        self.assertTrue(cfg.m7_retrieval.query_config_path)
        self.assertEqual(cfg.m7_source_chunks.chunking_profile, "local_v3_controlled")
        self.assertTrue(cfg.m7_source_chunks.controlled_mode)
        self.assertEqual(cfg.m7_source_chunks.source_chunk_collection, "OvosSourceChunkLocalV3Controlled")


if __name__ == "__main__":
    unittest.main()
