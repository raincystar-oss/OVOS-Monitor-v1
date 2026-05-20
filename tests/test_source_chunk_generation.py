from __future__ import annotations

import sqlite3
import sys
import tempfile
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.source_chunk_generation import run_source_chunk_generation


class SourceChunkGenerationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys = ON")
        initialize_schema(self.conn)
        self.now = "2026-05-13T00:00:00+00:00"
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
            INSERT INTO project_cards (
                announcement_id, project_title, project_title_source,
                document_set_type, project_profile_type, project_profile_confidence,
                card_confidence, last_updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                1,
                "Project",
                "test",
                "project_documentation",
                "terminal",
                "high",
                "medium",
                self.now,
            ),
        )

    def tearDown(self) -> None:
        self.conn.close()
        self.tmp.cleanup()

    def insert_document_text(self, *, document_text_id: int, clean_text_path: str, is_relevant: int, role: str) -> None:
        self.conn.execute(
            """
            INSERT INTO document_texts (
                id, announcement_id, file_id, document_name, document_path,
                clean_text_path, parse_status, has_text, is_scanned, is_relevant,
                document_type, document_role_rank, manual_review_flag, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                document_text_id,
                1,
                10,
                "doc.pdf",
                "data/downloads/anncmnt_1/doc.pdf",
                clean_text_path,
                "parsed",
                1,
                0,
                is_relevant,
                "pz",
                role,
                0,
                self.now,
                self.now,
            ),
        )

    def test_generates_source_chunks_from_existing_document_texts(self) -> None:
        text_path = self.tmp_path / "clean.txt"
        text_path.write_text(
            "1 Project data\n"
            + ("The project document describes a berth reconstruction and cargo handling capacity. " * 20),
            encoding="utf-8",
        )
        self.insert_document_text(document_text_id=20, clean_text_path=str(text_path), is_relevant=1, role="primary")

        stats = run_source_chunk_generation(self.conn, AppConfig(), announcement_ids=[1])

        self.assertEqual(stats.announcements_selected, 1)
        self.assertEqual(stats.document_texts_processed, 1)
        self.assertGreater(stats.chunks_written, 0)
        row = self.conn.execute("SELECT * FROM source_chunks WHERE document_text_id = ?", (20,)).fetchone()
        self.assertIsNotNone(row)
        self.assertEqual(row["announcement_id"], 1)
        self.assertEqual(row["document_set_type"], "project_documentation")
        self.assertEqual(row["document_role_rank"], "primary")

    def test_skips_excluded_document_texts_and_clears_old_chunks(self) -> None:
        text_path = self.tmp_path / "excluded.txt"
        text_path.write_text("Excluded text " * 30, encoding="utf-8")
        self.insert_document_text(
            document_text_id=20,
            clean_text_path=str(text_path),
            is_relevant=1,
            role="exclude_from_primary_profile",
        )

        stats = run_source_chunk_generation(self.conn, AppConfig(), announcement_ids=[1])

        self.assertEqual(stats.document_texts_skipped, 1)
        count = self.conn.execute("SELECT COUNT(*) FROM source_chunks WHERE document_text_id = ?", (20,)).fetchone()[0]
        self.assertEqual(count, 0)


if __name__ == "__main__":
    unittest.main()
