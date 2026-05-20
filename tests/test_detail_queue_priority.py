from __future__ import annotations

import sqlite3
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.detail_parser import fetch_dynamic_detail_rows


class DetailQueuePriorityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)
        self.cfg = AppConfig()
        self.cfg.schedule.detail_batch_size = 2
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

    def _insert_announcement(
        self,
        announcement_id: int,
        *,
        last_seen_at: str,
        last_changed_at: str | None,
        needs_refresh: int = 0,
        refresh_reason: str | None = None,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, published_at, region, customer, include_flag,
                needs_refresh, refresh_reason, first_seen_at, last_changed_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                announcement_id,
                "ovos",
                f"https://o-v-o-s.ru/test/{announcement_id}",
                f"Project {announcement_id}",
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
        self.conn.commit()

    def test_fetch_dynamic_detail_rows_prefers_last_changed_at_from_latest_crawl(self) -> None:
        self._insert_announcement(
            100,
            last_seen_at="2026-04-11T08:05:00+00:00",
            last_changed_at="2026-03-01T10:00:00+00:00",
            needs_refresh=1,
            refresh_reason="manual_reparse",
        )
        self._insert_announcement(
            200,
            last_seen_at="2026-04-11T08:04:00+00:00",
            last_changed_at="2026-04-11T08:04:00+00:00",
            needs_refresh=1,
            refresh_reason="manual_reparse",
        )

        rows = fetch_dynamic_detail_rows(self.conn, self.cfg)

        self.assertEqual([int(row["id"]) for row in rows], [200, 100])


if __name__ == "__main__":
    unittest.main()
