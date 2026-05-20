from __future__ import annotations

import sys
import tempfile
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.archive_sync import sync_missing_files


class ArchiveSyncTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tempdir.name)
        self.source = self.root / "archive"
        self.target = self.root / "current"
        self.source.mkdir()
        self.target.mkdir()

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_dry_run_copies_only_missing_files(self) -> None:
        source_only = self.source / "data" / "downloads" / "announcement_1" / "one.txt"
        source_only.parent.mkdir(parents=True)
        source_only.write_text("source-one", encoding="utf-8")

        same_rel_source = self.source / "src" / "module.py"
        same_rel_source.parent.mkdir(parents=True)
        same_rel_source.write_text("archive-version", encoding="utf-8")

        same_rel_target = self.target / "src" / "module.py"
        same_rel_target.parent.mkdir(parents=True)
        same_rel_target.write_text("current-version", encoding="utf-8")

        stats = sync_missing_files(self.source, self.target, apply=False)

        self.assertEqual(stats.source_files_considered, 2)
        self.assertEqual(stats.existing_in_target, 1)
        self.assertEqual(stats.missing_in_target, 1)
        self.assertEqual(stats.copied_files, 0)
        self.assertTrue(any(sample["relative_path"] == "data/downloads/announcement_1/one.txt" for sample in stats.samples))
        self.assertEqual(same_rel_target.read_text(encoding="utf-8"), "current-version")

    def test_apply_copies_missing_files_and_respects_top_filter(self) -> None:
        data_file = self.source / "data" / "downloads" / "announcement_2" / "two.txt"
        data_file.parent.mkdir(parents=True)
        data_file.write_text("data-two", encoding="utf-8")

        src_file = self.source / "src" / "keep.py"
        src_file.parent.mkdir(parents=True)
        src_file.write_text("src-file", encoding="utf-8")

        stats = sync_missing_files(self.source, self.target, apply=True, top_level_filters=["data"])

        copied_path = self.target / "data" / "downloads" / "announcement_2" / "two.txt"
        skipped_path = self.target / "src" / "keep.py"
        self.assertEqual(stats.source_files_considered, 1)
        self.assertEqual(stats.skipped_by_filter, 1)
        self.assertEqual(stats.missing_in_target, 1)
        self.assertEqual(stats.copied_files, 1)
        self.assertTrue(copied_path.exists())
        self.assertFalse(skipped_path.exists())
        self.assertEqual(copied_path.read_text(encoding="utf-8"), "data-two")


if __name__ == "__main__":
    unittest.main()
