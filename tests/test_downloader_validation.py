from __future__ import annotations

import sqlite3
import sys
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.downloader import (
    DownloadCandidate,
    DownloadValidationError,
    mark_goal_saved_files,
    process_candidate,
    save_streamed_response_file,
)


class _FakeResponse:
    def __init__(self, body: bytes, *, headers: dict[str, str] | None = None, url: str = "") -> None:
        self._body = body
        self.headers = headers or {}
        self.url = url
        self.status_code = 200

    def iter_content(self, chunk_size: int = 1024):
        for index in range(0, len(self._body), chunk_size):
            yield self._body[index : index + chunk_size]


class DownloaderValidationTests(unittest.TestCase):
    def test_mark_goal_saved_files_still_marks_valid_goal_file(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            path = Path(tempdir) / "ovos_materials.pdf"
            path.write_bytes(b"%PDF-1.4\nbody\n%%EOF")

            output = mark_goal_saved_files(
                [str(path)],
                {"is_goal": True, "material_type": "ovos", "title": "Материалы ОВОС"},
            )

            self.assertEqual(len(output), 1)
            self.assertTrue(output[0].endswith("_goal.pdf"))
            self.assertFalse(path.exists())
            self.assertTrue(Path(output[0]).exists())

    def test_save_streamed_response_file_rejects_content_length_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            response = _FakeResponse(
                b"12345",
                headers={
                    "Content-Type": "application/pdf",
                    "Content-Length": "10",
                },
                url="https://example.org/file.pdf",
            )

            with self.assertRaises(DownloadValidationError):
                save_streamed_response_file(
                    response,
                    Path(tempdir),
                    "https://example.org/file.pdf",
                    max_file_mb=1,
                )

            self.assertEqual(list(Path(tempdir).iterdir()), [])

    def test_process_candidate_does_not_create_goal_file_when_validation_keeps_failing(self) -> None:
        cfg = AppConfig()
        cfg.download.integrity_retry_attempts = 1
        candidate = DownloadCandidate(
            announcement_id=1421,
            post_url="https://o-v-o-s.ru/23/38527",
            materials_url="https://example.org/files/materials.pdf",
            asset_records=[{"url": "https://example.org/files/materials.pdf", "is_goal": True, "material_type": "ovos"}],
            materials_published_at=None,
        )

        with tempfile.TemporaryDirectory() as tempdir:
            conn = sqlite3.connect(":memory:")
            conn.row_factory = sqlite3.Row
            try:
                with patch(
                    "ovos_monitor.pipeline.downloader.get_latest_attempt",
                    return_value=None,
                ), patch(
                    "ovos_monitor.pipeline.downloader.refresh_ephemeral_asset_url",
                    side_effect=lambda **kwargs: kwargs["source_url"],
                ), patch(
                    "ovos_monitor.pipeline.downloader.download_materials",
                    side_effect=[
                        DownloadValidationError("bad_pdf", "Bad PDF"),
                        DownloadValidationError("bad_pdf", "Bad PDF"),
                    ],
                ):
                    outcome, retry_count, next_retry_at = process_candidate(
                        conn,
                        session=object(),
                        cfg=cfg,
                        candidate=candidate,
                        now=__import__("datetime").datetime.now(__import__("datetime").UTC),
                    )

                self.assertEqual(outcome.status, "pending")
                self.assertEqual(outcome.saved_paths, [])
                self.assertEqual(outcome.validation_error_codes, ["bad_pdf", "bad_pdf"])
                self.assertEqual(retry_count, 1)
                self.assertIsNotNone(next_retry_at)
                self.assertEqual(list(Path(tempdir).glob("*_goal*")), [])
            finally:
                conn.close()

    def test_save_streamed_response_file_rejects_html_error_page(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            response = _FakeResponse(
                b"<html><body>Access denied</body></html>",
                headers={"Content-Type": "application/pdf"},
                url="https://example.org/report.pdf",
            )

            with self.assertRaises(DownloadValidationError):
                save_streamed_response_file(
                    response,
                    Path(tempdir),
                    "https://example.org/report.pdf",
                    max_file_mb=1,
                )

            self.assertEqual(list(Path(tempdir).iterdir()), [])

    def test_save_streamed_response_file_shortens_long_filename(self) -> None:
        with tempfile.TemporaryDirectory() as tempdir:
            response = _FakeResponse(
                b"%PDF-1.4\nbody\n%%EOF",
                headers={
                    "Content-Type": "application/pdf",
                    "Content-Disposition": (
                        'attachment; filename="Обоснование планир. хозяйственной и иной деят-ти '
                        'АО ННК-Гаваньбункер во внутренних морских водах и территориальном море '
                        'Российской Федерации.pdf"'
                    ),
                },
                url="https://example.org/report.pdf",
            )

            saved_path, _ = save_streamed_response_file(
                response,
                Path(tempdir),
                "https://example.org/report.pdf",
                max_file_mb=1,
            )

            self.assertTrue(saved_path.exists())
            self.assertTrue(saved_path.name.endswith(".pdf"))
            self.assertLessEqual(len(saved_path.stem), 48)
            self.assertLessEqual(len(saved_path.name), 60)

    def test_process_candidate_retries_validation_failures_and_succeeds(self) -> None:
        cfg = AppConfig()
        cfg.download.integrity_retry_attempts = 1
        candidate = DownloadCandidate(
            announcement_id=1421,
            post_url="https://o-v-o-s.ru/23/38527",
            materials_url="https://example.org/files/materials.pdf",
            asset_records=[{"url": "https://example.org/files/materials.pdf", "is_goal": False}],
            materials_published_at=None,
        )

        with tempfile.TemporaryDirectory() as tempdir:
            saved_path = Path(tempdir) / "materials.pdf"
            saved_path.write_bytes(b"%PDF-1.4\nbody\n%%EOF")

            conn = sqlite3.connect(":memory:")
            conn.row_factory = sqlite3.Row
            try:
                with patch(
                    "ovos_monitor.pipeline.downloader.get_latest_attempt",
                    return_value=None,
                ), patch(
                    "ovos_monitor.pipeline.downloader.refresh_ephemeral_asset_url",
                    side_effect=lambda **kwargs: kwargs["source_url"],
                ), patch(
                    "ovos_monitor.pipeline.downloader.download_materials",
                    side_effect=[
                        DownloadValidationError("content_length_mismatch", "Incomplete download"),
                        ([str(saved_path)], saved_path.stat().st_size, 200),
                    ],
                ) as download_mock:
                    outcome, retry_count, next_retry_at = process_candidate(
                        conn,
                        session=object(),
                        cfg=cfg,
                        candidate=candidate,
                        now=__import__("datetime").datetime.now(__import__("datetime").UTC),
                    )

                self.assertEqual(download_mock.call_count, 2)
                self.assertEqual(outcome.status, "success")
                self.assertEqual(outcome.saved_paths, [str(saved_path)])
                self.assertEqual(outcome.http_status, 200)
                self.assertEqual(outcome.validation_error_codes, ["content_length_mismatch"])
                self.assertEqual(retry_count, 0)
                self.assertIsNone(next_retry_at)
            finally:
                conn.close()


if __name__ == "__main__":
    unittest.main()
