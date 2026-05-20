from __future__ import annotations

import sqlite3
import sys
import unittest
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.downloader import (
    DownloadRunStats,
    clear_refresh_state_for_materials_url,
    insert_download_attempt,
    select_candidates,
)
from ovos_monitor.pipeline.yandex_agent import select_yandex_candidates


class DownloadQueuePriorityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)
        self.cfg = AppConfig()
        self.cfg.download.batch_size = 2
        self.cfg.download.yandex_max_candidates_per_run = 2
        self.conn.execute(
            """
            INSERT INTO pipeline_runs (run_id, started_at, finished_at, status, metrics_json)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                "crawl-run",
                "2026-04-11T08:00:00+00:00",
                "2026-04-11T08:02:00+00:00",
                "success",
                '{"crawl_mode_incremental": 1, "crawl_pages_scanned": 3}',
            ),
        )
        self.conn.commit()

    def tearDown(self) -> None:
        self.conn.close()

    def _insert_candidate(
        self,
        announcement_id: int,
        materials_url: str,
        *,
        needs_refresh: int = 0,
        refresh_reason: str | None = None,
        last_seen_at: str,
        last_changed_at: str | None = None,
        parsed_at: str,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, published_at, region, customer,
                include_flag, needs_refresh, refresh_reason, first_seen_at, last_changed_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                announcement_id,
                "ovos",
                f"https://o-v-o-s.ru/test/{announcement_id}",
                f"Announcement {announcement_id}",
                "2026-04-11",
                "Test Region",
                "Test Customer",
                1,
                needs_refresh,
                refresh_reason,
                last_seen_at,
                last_changed_at,
                last_seen_at,
            ),
        )
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, materials_url, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (
                announcement_id,
                f"https://o-v-o-s.ru/test/{announcement_id}",
                materials_url,
                parsed_at,
            ),
        )
        self.conn.commit()

    def test_select_candidates_prioritizes_fresh_download_pending_rows(self) -> None:
        self._insert_candidate(
            100,
            "https://cloud.mail.ru/public/old/backlog",
            needs_refresh=0,
            refresh_reason=None,
            last_seen_at="2026-03-01T10:00:00+00:00",
            last_changed_at="2026-03-01T10:00:00+00:00",
            parsed_at="2026-03-01T10:00:00+00:00",
        )
        self._insert_candidate(
            200,
            "https://cloud.mail.ru/public/newer/pending-a",
            needs_refresh=1,
            refresh_reason="download_pending",
            last_seen_at="2026-04-11T08:03:00+00:00",
            last_changed_at="2026-04-11T08:03:00+00:00",
            parsed_at="2026-04-11T08:03:00+00:00",
        )
        self._insert_candidate(
            300,
            "https://cloud.mail.ru/public/newest/pending-b",
            needs_refresh=1,
            refresh_reason="download_pending",
            last_seen_at="2026-04-11T08:04:00+00:00",
            last_changed_at="2026-04-11T08:04:00+00:00",
            parsed_at="2026-04-11T08:04:00+00:00",
        )

        stats = DownloadRunStats()
        candidates = select_candidates(
            self.conn,
            self.cfg,
            datetime(2026, 4, 11, 12, 0, tzinfo=UTC),
            stats,
            include_yandex=False,
        )

        self.assertEqual([candidate.announcement_id for candidate in candidates], [300, 200])

    def test_select_yandex_candidates_prioritizes_fresh_download_pending_rows(self) -> None:
        self._insert_candidate(
            100,
            "https://disk.yandex.ru/d/old-backlog",
            needs_refresh=0,
            refresh_reason=None,
            last_seen_at="2026-03-01T10:00:00+00:00",
            last_changed_at="2026-03-01T10:00:00+00:00",
            parsed_at="2026-03-01T10:00:00+00:00",
        )
        self._insert_candidate(
            200,
            "https://disk.yandex.ru/d/newer-pending-a",
            needs_refresh=1,
            refresh_reason="download_pending",
            last_seen_at="2026-04-11T08:03:00+00:00",
            last_changed_at="2026-04-11T08:03:00+00:00",
            parsed_at="2026-04-11T08:03:00+00:00",
        )
        self._insert_candidate(
            300,
            "https://disk.yandex.ru/d/newest-pending-b",
            needs_refresh=1,
            refresh_reason="download_pending",
            last_seen_at="2026-04-11T08:04:00+00:00",
            last_changed_at="2026-04-11T08:04:00+00:00",
            parsed_at="2026-04-11T08:04:00+00:00",
        )

        candidates = select_yandex_candidates(self.conn, self.cfg, limit=2)

        self.assertEqual([candidate.announcement_id for candidate in candidates], [300, 200])

    def test_select_candidates_skips_duplicate_url_when_other_announcement_already_succeeded(self) -> None:
        shared_url = "https://disk.yandex.ru/d/shared-materials"
        self._insert_candidate(
            100,
            shared_url,
            needs_refresh=0,
            refresh_reason=None,
            last_seen_at="2026-04-10T10:00:00+00:00",
            last_changed_at="2026-04-10T10:00:00+00:00",
            parsed_at="2026-04-10T10:00:00+00:00",
        )
        self._insert_candidate(
            200,
            shared_url,
            needs_refresh=1,
            refresh_reason="download_pending",
            last_seen_at="2026-04-11T08:04:00+00:00",
            last_changed_at="2026-04-11T08:04:00+00:00",
            parsed_at="2026-04-11T08:04:00+00:00",
        )
        insert_download_attempt(
            self.conn,
            announcement_id=100,
            materials_url=shared_url,
            attempt_at="2026-04-11T09:00:00+00:00",
            status="success",
            http_status=None,
            error_message=None,
            saved_path="data/downloads/announcement_100/shared.zip",
            retry_count=0,
            next_retry_at=None,
            bytes_downloaded=1024,
            duration_ms=1000,
        )
        clear_refresh_state_for_materials_url(self.conn, shared_url)
        self.conn.commit()

        stats = DownloadRunStats()
        candidates = select_candidates(
            self.conn,
            self.cfg,
            datetime(2026, 4, 11, 12, 0, tzinfo=UTC),
            stats,
            include_yandex=True,
        )

        self.assertEqual([candidate.announcement_id for candidate in candidates], [])
        duplicate_row = self.conn.execute(
            "SELECT needs_refresh, refresh_reason FROM announcements WHERE id = ?",
            (200,),
        ).fetchone()
        self.assertEqual(int(duplicate_row["needs_refresh"]), 0)
        self.assertIsNone(duplicate_row["refresh_reason"])

    def test_select_candidates_skips_source_unavailable_terminal_attempt(self) -> None:
        self.cfg.download.strategy = "periodic"
        materials_url = "https://disk.360.yandex.ru/d/inactive-materials"
        self._insert_candidate(
            100,
            materials_url,
            needs_refresh=0,
            refresh_reason=None,
            last_seen_at="2026-04-10T10:00:00+00:00",
            last_changed_at="2026-04-10T10:00:00+00:00",
            parsed_at="2026-04-10T10:00:00+00:00",
        )
        insert_download_attempt(
            self.conn,
            announcement_id=100,
            materials_url=materials_url,
            attempt_at="2026-04-11T09:00:00+00:00",
            status="source_unavailable",
            http_status=None,
            error_message="manual inactive URL",
            saved_path=None,
            retry_count=0,
            next_retry_at=None,
            bytes_downloaded=0,
            duration_ms=0,
        )
        self.conn.commit()

        stats = DownloadRunStats()
        candidates = select_candidates(
            self.conn,
            self.cfg,
            datetime(2026, 4, 11, 12, 0, tzinfo=UTC),
            stats,
            include_yandex=True,
        )

        self.assertEqual(candidates, [])

    def test_select_yandex_candidates_skips_duplicate_url_when_other_announcement_already_succeeded(self) -> None:
        shared_url = "https://disk.360.yandex.ru/d/shared-materials"
        self._insert_candidate(
            100,
            shared_url,
            needs_refresh=0,
            refresh_reason=None,
            last_seen_at="2026-04-10T10:00:00+00:00",
            last_changed_at="2026-04-10T10:00:00+00:00",
            parsed_at="2026-04-10T10:00:00+00:00",
        )
        self._insert_candidate(
            200,
            shared_url,
            needs_refresh=1,
            refresh_reason="download_pending",
            last_seen_at="2026-04-11T08:04:00+00:00",
            last_changed_at="2026-04-11T08:04:00+00:00",
            parsed_at="2026-04-11T08:04:00+00:00",
        )
        insert_download_attempt(
            self.conn,
            announcement_id=100,
            materials_url=shared_url,
            attempt_at="2026-04-11T09:00:00+00:00",
            status="success",
            http_status=None,
            error_message=None,
            saved_path="data/downloads/announcement_100/shared.zip",
            retry_count=0,
            next_retry_at=None,
            bytes_downloaded=1024,
            duration_ms=1000,
        )
        clear_refresh_state_for_materials_url(self.conn, shared_url)
        self.conn.commit()

        candidates = select_yandex_candidates(self.conn, self.cfg, limit=5)

        self.assertEqual([candidate.announcement_id for candidate in candidates], [])

    def test_select_candidates_uses_last_changed_at_not_last_seen_at_for_fresh_priority(self) -> None:
        self._insert_candidate(
            100,
            "https://cloud.mail.ru/public/recent/unchanged",
            needs_refresh=1,
            refresh_reason="download_pending",
            last_seen_at="2026-04-11T08:05:00+00:00",
            last_changed_at="2026-03-01T10:00:00+00:00",
            parsed_at="2026-04-11T08:05:00+00:00",
        )
        self._insert_candidate(
            200,
            "https://cloud.mail.ru/public/fresh/changed",
            needs_refresh=1,
            refresh_reason="download_pending",
            last_seen_at="2026-04-11T08:04:00+00:00",
            last_changed_at="2026-04-11T08:04:00+00:00",
            parsed_at="2026-04-11T08:04:00+00:00",
        )

        stats = DownloadRunStats()
        candidates = select_candidates(
            self.conn,
            self.cfg,
            datetime(2026, 4, 11, 12, 0, tzinfo=UTC),
            stats,
            include_yandex=False,
        )

        self.assertEqual([candidate.announcement_id for candidate in candidates], [200, 100])


if __name__ == "__main__":
    unittest.main()
