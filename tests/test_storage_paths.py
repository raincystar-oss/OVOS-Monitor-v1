from __future__ import annotations

import sys
import tempfile
import zipfile
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.downloader import extract_if_zip
from ovos_monitor.pipeline.storage_paths import (
    build_announcement_dir_name,
    parse_announcement_id_from_path,
    resolve_announcement_dir,
    sanitize_download_filename,
)


class StoragePathsTests(unittest.TestCase):
    def test_parse_announcement_id_accepts_primary_and_legacy_prefixes(self) -> None:
        self.assertEqual(parse_announcement_id_from_path(Path("data/downloads/anncmnt_42/file.pdf")), 42)
        self.assertEqual(parse_announcement_id_from_path(Path("data/downloads/announcement_42/file.pdf")), 42)

    def test_resolve_announcement_dir_prefers_existing_legacy_directory(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            root = Path(tempdir)
            legacy_dir = root / "announcement_77"
            legacy_dir.mkdir()
            resolved = resolve_announcement_dir(root, 77)
            self.assertEqual(resolved, legacy_dir)

    def test_resolve_announcement_dir_uses_short_primary_name_for_new_data(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            root = Path(tempdir)
            resolved = resolve_announcement_dir(root, 77)
            self.assertEqual(resolved.name, build_announcement_dir_name(77))
            self.assertEqual(resolved.name, "anncmnt_77")

    def test_sanitize_download_filename_shortens_long_name_and_keeps_extension(self) -> None:
        name = (
            "Обоснование планир. хозяйственной и иной деят-ти АО ННК-Гаваньбункер "
            "во внутренних морских водах и территориальном море Российской Федерации.zip"
        )
        sanitized = sanitize_download_filename(name)
        self.assertTrue(sanitized.endswith(".zip"))
        self.assertLessEqual(len(Path(sanitized).stem), 48)
        self.assertLessEqual(len(sanitized), 60)

    def test_extract_if_zip_writes_new_data_into_short_directory(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            root = Path(tempdir)
            archive_path = root / "materials.zip"
            with zipfile.ZipFile(archive_path, "w") as archive:
                archive.writestr("nested/very_long_document_name_about_materials.pdf", b"%PDF-1.4\n%%EOF")

            extract_if_zip(archive_path, str(root / "extracted"), 123, {"url": "https://example.org/materials.zip"})

            extracted_root = root / "extracted" / "anncmnt_123"
            self.assertTrue(extracted_root.exists())
            self.assertTrue(any(path.is_file() for path in extracted_root.rglob("*")))

    def test_extract_if_zip_reuses_existing_legacy_directory(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            root = Path(tempdir)
            legacy_root = root / "extracted" / "announcement_123"
            legacy_root.mkdir(parents=True)
            archive_path = root / "materials.zip"
            with zipfile.ZipFile(archive_path, "w") as archive:
                archive.writestr("doc.txt", "body")

            extract_if_zip(archive_path, str(root / "extracted"), 123, {"url": "https://example.org/materials.zip"})

            self.assertTrue(any(path.is_file() for path in legacy_root.rglob("*")))


if __name__ == "__main__":
    unittest.main()
