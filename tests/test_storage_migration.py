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

from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.storage_migration import migrate_storage_paths


class StorageMigrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.project_root = Path(self.tempdir.name)
        self.downloads_root = self.project_root / "data" / "downloads"
        self.extracted_root = self.project_root / "data" / "extracted"
        self.downloads_root.mkdir(parents=True)
        self.extracted_root.mkdir(parents=True)
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)

    def tearDown(self) -> None:
        self.conn.close()
        self.tempdir.cleanup()

    def test_migrate_storage_paths_dry_run_then_apply(self) -> None:
        legacy_dir = self.downloads_root / "announcement_42"
        legacy_dir.mkdir()
        legacy_file = legacy_dir / (
            "Обоснование планир. хозяйственной и иной деят-ти АО _ННК-Гаваньбункер_ "
            "во внутр. морских водах, тер. море РФ (вкл. морпорт Советская Гавань).zip"
        )
        legacy_file.write_bytes(b"PK\x03\x04test")

        raw_dir = self.extracted_root / "announcement_42" / "m7_texts"
        raw_dir.mkdir(parents=True)
        raw_text = raw_dir / "very_long_material_name_42_raw.txt"
        clean_text = raw_dir / "very_long_material_name_42_clean.txt"
        raw_text.write_text("raw", encoding="utf-8")
        clean_text.write_text("clean", encoding="utf-8")

        self.conn.execute(
            """
            INSERT INTO files (
                id, announcement_id, download_id, file_name, file_path, file_ext, file_hash,
                extracted_path, indexed_flag, created_at
            ) VALUES (?, ?, NULL, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                1,
                42,
                legacy_file.name,
                str(legacy_file.relative_to(self.project_root)),
                "zip",
                "hash-1",
                str(raw_text.relative_to(self.project_root)),
                1,
                "2026-04-11T10:00:00+00:00",
            ),
        )
        self.conn.execute(
            """
            INSERT INTO downloads (
                id, announcement_id, materials_url, attempt_at, status, saved_path
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                10,
                42,
                "https://example.org/materials.zip",
                "2026-04-11T10:00:00+00:00",
                "success",
                str(legacy_file.relative_to(self.project_root)),
            ),
        )
        self.conn.execute(
            """
            INSERT INTO document_texts (
                id, announcement_id, file_id, document_name, document_path, source_archive_path,
                path_inside_archive, raw_text_path, clean_text_path, page_count, parse_status,
                has_text, is_scanned, is_relevant, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                20,
                42,
                1,
                legacy_file.name,
                str(legacy_file.relative_to(self.project_root)),
                str(legacy_file.relative_to(self.project_root)),
                None,
                str(raw_text.relative_to(self.project_root)),
                str(clean_text.relative_to(self.project_root)),
                1,
                "ok",
                1,
                0,
                1,
                "2026-04-11T10:00:00+00:00",
                "2026-04-11T10:00:00+00:00",
            ),
        )
        self.conn.commit()

        dry_run = migrate_storage_paths(
            self.conn,
            project_root=self.project_root,
            download_root="data/downloads",
            extracted_root="data/extracted",
            apply=False,
        )
        self.assertEqual(dry_run.file_moves_planned, 1)
        self.assertEqual(dry_run.extracted_artifact_moves_planned, 2)
        self.assertTrue(legacy_file.exists())

        applied = migrate_storage_paths(
            self.conn,
            project_root=self.project_root,
            download_root="data/downloads",
            extracted_root="data/extracted",
            apply=True,
        )
        self.assertEqual(applied.file_moves_applied, 1)
        self.assertEqual(applied.extracted_artifact_moves_applied, 2)

        files_row = self.conn.execute(
            "SELECT file_name, file_path, extracted_path, indexed_flag FROM files WHERE id = 1"
        ).fetchone()
        self.assertTrue(files_row["file_path"].startswith("data\\downloads\\anncmnt_42\\"))
        self.assertLessEqual(len(Path(files_row["file_name"]).stem), 48)
        self.assertTrue(files_row["extracted_path"].startswith("data\\extracted\\anncmnt_42\\"))
        self.assertEqual(files_row["indexed_flag"], 0)

        doc_row = self.conn.execute(
            """
            SELECT document_name, document_path, source_archive_path, raw_text_path, clean_text_path
            FROM document_texts
            WHERE id = 20
            """
        ).fetchone()
        self.assertEqual(doc_row["document_name"], files_row["file_name"])
        self.assertEqual(doc_row["document_path"], files_row["file_path"])
        self.assertEqual(doc_row["source_archive_path"], files_row["file_path"])
        self.assertTrue(doc_row["raw_text_path"].startswith("data\\extracted\\anncmnt_42\\"))
        self.assertTrue(doc_row["clean_text_path"].startswith("data\\extracted\\anncmnt_42\\"))

        download_row = self.conn.execute(
            "SELECT saved_path FROM downloads WHERE id = 10"
        ).fetchone()
        self.assertEqual(download_row["saved_path"], files_row["file_path"])

        new_download_path = self.project_root / files_row["file_path"]
        self.assertTrue(new_download_path.exists())
        self.assertFalse(legacy_file.exists())
        self.assertTrue((self.project_root / doc_row["raw_text_path"]).exists())
        self.assertTrue((self.project_root / doc_row["clean_text_path"]).exists())


if __name__ == "__main__":
    unittest.main()
