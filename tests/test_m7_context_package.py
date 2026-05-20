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
from ovos_monitor.pipeline.m7_assembly import replace_answer_evidence_pack, replace_card_evidence_and_project_card
from ovos_monitor.pipeline.m7_context_package import build_m7_context_package
from ovos_monitor.pipeline.m7_validation import ValidatedExtractionValue


class M7ContextPackageTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)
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
                chunk_index, chunk_hash, chunk_kind, extraction_source, topic_hint,
                text_quality_flags_json, text, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                "1.1 Сведения о заказчике",
                0,
                "hash",
                "text_block",
                "parsed_text",
                "customer",
                "[]",
                "Заказчик: ООО «РПК НОРД». Длина причала составляет 230 м.",
                now,
                now,
            ),
        )
        self.conn.commit()

    def tearDown(self) -> None:
        self.conn.close()

    def test_context_package_links_card_evidence_answer_topics_and_source_chunks(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "customer": [
                    ValidatedExtractionValue(
                        field_or_topic="customer",
                        source_id="src_1",
                        quote="Заказчик: ООО «РПК НОРД».",
                        raw_value="ООО «РПК НОРД»",
                        normalized_value="ООО «РПК НОРД»",
                        confidence="high",
                        validation_status="valid",
                        validation_errors=[],
                    )
                ]
            },
        )
        replace_answer_evidence_pack(
            self.conn,
            announcement_id=1,
            values_by_topic={
                "berths": [
                    ValidatedExtractionValue(
                        field_or_topic="berths",
                        source_id="src_1",
                        quote="Длина причала составляет 230 м.",
                        raw_value="Длина причала составляет 230 м.",
                        normalized_value="Длина причала составляет 230 м.",
                        confidence="high",
                        validation_status="valid",
                        validation_errors=[],
                    )
                ]
            },
        )

        package = build_m7_context_package(self.conn, 1, topics=["berths"])

        self.assertEqual(package["announcement_id"], 1)
        self.assertEqual(package["project_card"]["fields"]["customer"]["value"], "ООО «РПК НОРД»")
        self.assertEqual(package["answer_topics"][0]["topic"], "berths")
        self.assertEqual(len(package["evidence_items"]), 2)
        self.assertEqual(package["source_chunks"][0]["source_id"], "src_1")


if __name__ == "__main__":
    unittest.main()
