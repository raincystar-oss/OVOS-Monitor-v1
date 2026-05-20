from __future__ import annotations

import sqlite3
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.document_pipeline import reset_m7_state_for_announcements


class M7NewSchemaTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.execute("PRAGMA foreign_keys = ON")
        initialize_schema(self.conn)

    def tearDown(self) -> None:
        self.conn.close()

    def test_new_m7_tables_exist_and_schema_initialization_is_idempotent(self) -> None:
        initialize_schema(self.conn)
        tables = {
            row[0]
            for row in self.conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }

        for table in {
            "source_chunks",
            "evidence_items",
            "project_cards_v2",
            "answer_evidence_packs",
            "answer_evidence_pack_topics",
            "llm_extraction_cache",
            "validation_errors",
            "review_issues",
        }:
            self.assertIn(table, tables)

    def test_insert_read_and_reset_new_m7_entities(self) -> None:
        now = "2026-05-12T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "test", "https://example.test/1", "Project", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO files (
                id, announcement_id, file_name, file_path, file_ext, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (10, 1, "doc.pdf", "data/downloads/anncmnt_1/doc.pdf", "pdf", now),
        )
        self.conn.execute(
            """
            INSERT INTO document_texts (
                id, announcement_id, file_id, document_name, document_path,
                parse_status, has_text, is_scanned, is_relevant,
                manual_review_flag, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (20, 1, 10, "doc.pdf", "data/downloads/anncmnt_1/doc.pdf", "parsed", 1, 0, 1, 0, now, now),
        )
        self.conn.execute(
            """
            INSERT INTO source_chunks (
                source_id, announcement_id, document_text_id, file_id, file_name,
                document_type, document_role_rank, document_set_type, section_path,
                chunk_index, chunk_hash, chunk_kind, extraction_source, text,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "src_1",
                1,
                20,
                10,
                "doc.pdf",
                "pz",
                "primary",
                "project_documentation",
                "1 / Общие сведения",
                0,
                "hash1",
                "text_block",
                "parsed_text",
                "Заказчик: ООО Тест.",
                now,
                now,
            ),
        )
        self.conn.execute(
            """
            INSERT INTO evidence_items (
                evidence_id, announcement_id, source_id, file_id, document_type,
                document_role_rank, document_set_type, evidence_type, field, quote,
                extracted_value_json, confidence, importance, extraction_method,
                model_name, validation_status, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "ev_1",
                1,
                "src_1",
                10,
                "pz",
                "primary",
                "project_documentation",
                "card_evidence",
                "customer",
                "Заказчик: ООО Тест.",
                '{"value":"ООО Тест"}',
                "high",
                "high",
                "llm",
                "test-model",
                "valid",
                now,
                now,
            ),
        )
        self.conn.execute(
            """
            INSERT INTO project_cards_v2 (
                announcement_id, customer_json, document_set_type, status,
                evidence_refs_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (1, '{"value":"ООО Тест"}', "project_documentation", "partial", '["ev_1"]', now, now),
        )
        cursor = self.conn.execute(
            """
            INSERT INTO answer_evidence_packs (
                announcement_id, status, evidence_refs_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (1, "partial", '["ev_1"]', now, now),
        )
        pack_id = int(cursor.lastrowid)
        self.conn.execute(
            """
            INSERT INTO answer_evidence_pack_topics (
                pack_id, announcement_id, topic, coverage_status, evidence_refs_json,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (pack_id, 1, "project_composition", "partial", '["ev_1"]', now, now),
        )
        self.conn.execute(
            """
            INSERT INTO llm_extraction_cache (
                request_hash, announcement_id, cache_scope, provider, model_name,
                request_json, response_json, response_status, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("req_1", 1, "card_field", "test", "test-model", "{}", "{}", "ok", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO validation_errors (
                announcement_id, evidence_id, source_id, field, error_type,
                error_message, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (1, "ev_1", "src_1", "customer", "test_error", "message", now),
        )
        self.conn.execute(
            """
            INSERT INTO review_issues (
                announcement_id, issue_type, severity, field, evidence_id,
                source_id, message, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (1, "weak_candidate_pool", "low", "customer", "ev_1", "src_1", "message", now),
        )
        self.conn.commit()

        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM source_chunks").fetchone()[0], 1)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM evidence_items").fetchone()[0], 1)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM project_cards_v2").fetchone()[0], 1)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM answer_evidence_pack_topics").fetchone()[0], 1)

        reset_m7_state_for_announcements(self.conn, [1])
        self.conn.commit()

        for table in {
            "source_chunks",
            "evidence_items",
            "project_cards_v2",
            "answer_evidence_packs",
            "answer_evidence_pack_topics",
            "llm_extraction_cache",
            "validation_errors",
            "review_issues",
            "document_texts",
        }:
            with self.subTest(table=table):
                self.assertEqual(self.conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
