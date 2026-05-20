from __future__ import annotations

import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.chromium_runtime import find_matching_chromedriver_path
from ovos_monitor.pipeline.stages import _collect_yandex_download_worker_subprocess
from ovos_monitor.pipeline.yandex_agent import (
    YandexAgentAsset,
    YandexAgentCandidate,
    _download_asset,
    should_retry_yandex_ui_failure,
)
from ovos_monitor.pipeline.yandex_selenium import YandexBrowserResult


class FakeProcess:
    def __init__(self, *, returncode: int, stdout: str = "", stderr: str = "") -> None:
        self.returncode = returncode
        self._stdout = stdout
        self._stderr = stderr

    def communicate(self) -> tuple[str, str]:
        return self._stdout, self._stderr


class ChromiumRuntimeTests(unittest.TestCase):
    def test_find_matching_chromedriver_path_prefers_latest_matching_cached_version(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cache_root = Path(tmp)
            for version in ("144.0.0.0", "146.0.7680.153", "146.0.7680.165"):
                version_dir = cache_root / version
                version_dir.mkdir(parents=True, exist_ok=True)
                (version_dir / "chromedriver.exe").write_text("stub", encoding="utf-8")

            driver_path, driver_major = find_matching_chromedriver_path(146, cache_root=cache_root)

            self.assertIsNotNone(driver_path)
            self.assertTrue(str(driver_path).endswith(r"146.0.7680.165\chromedriver.exe"))
            self.assertEqual(driver_major, 146)


class YandexAgentRetryTests(unittest.TestCase):
    def test_retryable_yandex_ui_errors_are_flagged(self) -> None:
        self.assertTrue(
            should_retry_yandex_ui_failure(
                YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message="Download did not start: https://disk.360.yandex.ru/d/test",
                    captcha_detected=False,
                )
            )
        )
        self.assertTrue(
            should_retry_yandex_ui_failure(
                YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message="Download control not found on page: https://disk.yandex.ru/d/test",
                    captcha_detected=False,
                )
            )
        )
        self.assertTrue(
            should_retry_yandex_ui_failure(
                YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message="Downloaded file validation failed: Invalid PDF header",
                    captcha_detected=False,
                )
            )
        )
        self.assertFalse(
            should_retry_yandex_ui_failure(
                YandexBrowserResult(
                    success=False,
                    saved_paths=[],
                    error_message="Yandex link is blocked or unavailable: https://disk.yandex.ru/d/test",
                    captcha_detected=False,
                )
            )
        )

    def test_download_asset_retries_after_validation_failure_and_succeeds(self) -> None:
        cfg = AppConfig()
        cfg.download.yandex_ui_retry_attempts = 1
        with tempfile.TemporaryDirectory() as tempdir:
            temp_root = Path(tempdir)
            cfg.paths.root_download_dir = str(temp_root / "downloads")
            cfg.paths.extracted_dir = str(temp_root / "extracted")

            bad_pdf = temp_root / "downloads" / "bad.pdf"
            bad_pdf.parent.mkdir(parents=True, exist_ok=True)
            bad_pdf.write_bytes(b"not-a-pdf")

            good_pdf = temp_root / "downloads" / "good.pdf"
            good_pdf.write_bytes(b"%PDF-1.4\nbody\n%%EOF")

            candidate = YandexAgentCandidate(
                announcement_id=42,
                post_url="https://o-v-o-s.ru/test/42",
                yandex_assets=[
                    YandexAgentAsset(
                        url="https://disk.yandex.ru/d/test",
                        is_goal=False,
                        title="Материалы",
                        material_type="ovos",
                        source=None,
                        source_page_url=None,
                    )
                ],
            )

            class FakeSession:
                def __init__(self) -> None:
                    self.calls = 0

                def download_share(self, share_url: str, download_dir: Path) -> YandexBrowserResult:
                    self.calls += 1
                    if self.calls == 1:
                        return YandexBrowserResult(success=True, saved_paths=[str(bad_pdf)])
                    return YandexBrowserResult(success=True, saved_paths=[str(good_pdf)])

            conn = sqlite3.connect(":memory:")
            conn.row_factory = sqlite3.Row
            try:
                result = _download_asset(conn, candidate, candidate.yandex_assets[0], FakeSession(), cfg)
            finally:
                conn.close()

            expected_path = str(good_pdf.with_name("good_goal.pdf"))
            self.assertEqual(result.status, "success")
            self.assertEqual(result.saved_paths, [expected_path])
            self.assertGreater(result.bytes_downloaded, 0)
            self.assertFalse(bad_pdf.exists())
            self.assertTrue(Path(expected_path).exists())

    def test_download_asset_fails_when_browser_file_is_invalid_after_retries(self) -> None:
        cfg = AppConfig()
        cfg.download.yandex_ui_retry_attempts = 0
        with tempfile.TemporaryDirectory() as tempdir:
            temp_root = Path(tempdir)
            cfg.paths.root_download_dir = str(temp_root / "downloads")
            cfg.paths.extracted_dir = str(temp_root / "extracted")

            bad_pdf = temp_root / "downloads" / "bad.pdf"
            bad_pdf.parent.mkdir(parents=True, exist_ok=True)
            bad_pdf.write_bytes(b"not-a-pdf")

            candidate = YandexAgentCandidate(
                announcement_id=43,
                post_url="https://o-v-o-s.ru/test/43",
                yandex_assets=[
                    YandexAgentAsset(
                        url="https://disk.360.yandex.ru/d/test",
                        is_goal=False,
                        title="Материалы",
                        material_type="ovos",
                        source=None,
                        source_page_url=None,
                    )
                ],
            )

            class FakeSession:
                def download_share(self, share_url: str, download_dir: Path) -> YandexBrowserResult:
                    return YandexBrowserResult(success=True, saved_paths=[str(bad_pdf)])

            conn = sqlite3.connect(":memory:")
            conn.row_factory = sqlite3.Row
            try:
                result = _download_asset(conn, candidate, candidate.yandex_assets[0], FakeSession(), cfg)
            finally:
                conn.close()

            self.assertEqual(result.status, "failed")
            self.assertEqual(result.saved_paths, [])
            self.assertIn("Downloaded file validation failed", result.error_message or "")
            self.assertFalse(bad_pdf.exists())


class YandexWorkerFailureTests(unittest.TestCase):
    def test_collect_yandex_worker_raises_when_pending_candidates_exist(self) -> None:
        process = FakeProcess(returncode=1, stderr="driver mismatch")

        with self.assertRaises(RuntimeError):
            _collect_yandex_download_worker_subprocess(
                process,
                expected_candidates=3,
                fail_on_error=True,
            )

    def test_collect_yandex_worker_allows_empty_queue_failure(self) -> None:
        process = FakeProcess(returncode=1, stderr="driver mismatch")

        stats = _collect_yandex_download_worker_subprocess(
            process,
            expected_candidates=0,
            fail_on_error=True,
        )

        self.assertEqual(stats.candidates_total, 0)
        self.assertEqual(stats.success, 0)


if __name__ == "__main__":
    unittest.main()
