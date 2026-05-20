from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.db import initialize_schema
from ovos_monitor.ui.service import (
    get_dashboard_status,
    get_manual_url_needed,
    mark_manual_materials_not_found,
    save_manual_materials_url,
)


class UiStatusTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)

    def tearDown(self) -> None:
        self.conn.close()

    def test_status_exposes_latest_crawl_summary_from_latest_run_with_crawl_metrics(self) -> None:
        self.conn.execute(
            """
            INSERT INTO pipeline_runs (run_id, started_at, finished_at, status, metrics_json)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                "crawl-run",
                "2026-04-11T09:00:00+00:00",
                "2026-04-11T09:03:00+00:00",
                "success",
                json.dumps(
                    {
                        "crawl_mode_incremental": 1,
                        "crawl_pages_scanned": 4,
                        "crawl_new": 3,
                        "crawl_updated": 1,
                        "crawl_unchanged": 18,
                        "crawl_known_only_pages": 2,
                        "crawl_early_stop_triggered": 1,
                    }
                ),
            ),
        )
        self.conn.execute(
            """
            INSERT INTO pipeline_runs (run_id, started_at, finished_at, status, metrics_json)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                "export-run",
                "2026-04-11T10:00:00+00:00",
                "2026-04-11T10:01:00+00:00",
                "success",
                json.dumps({"export_excel_success": 1}),
            ),
        )
        self.conn.commit()

        status = get_dashboard_status(self.conn)

        summary = status["latest_crawl_summary"]
        self.assertIsNotNone(summary)
        self.assertEqual(summary["run_id"], "crawl-run")
        self.assertEqual(summary["crawl_mode"], "incremental")
        self.assertEqual(summary["new"], 3)
        self.assertEqual(summary["updated"], 1)
        self.assertEqual(summary["unchanged"], 18)
        self.assertEqual(summary["pages_scanned"], 4)
        self.assertTrue(summary["early_stop_triggered"])
        self.assertIn("stopped on known-only pages", summary["comment"])

    def test_status_exposes_latest_download_summary_with_duplicate_counter(self) -> None:
        self.conn.execute(
            """
            INSERT INTO pipeline_runs (run_id, started_at, finished_at, status, metrics_json)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                "download-run",
                "2026-04-11T11:00:00+00:00",
                "2026-04-11T11:04:00+00:00",
                "success",
                json.dumps(
                    {
                        "download_candidates_total": 10,
                        "download_attempts": 9,
                        "download_success": 7,
                        "download_pending": 1,
                        "download_source_unavailable": 1,
                        "download_failed": 0,
                        "download_files_saved": 8,
                        "download_duplicate_announcements_closed": 2,
                    }
                ),
            ),
        )
        self.conn.commit()

        status = get_dashboard_status(self.conn)

        summary = status["latest_download_summary"]
        self.assertIsNotNone(summary)
        self.assertEqual(summary["run_id"], "download-run")
        self.assertEqual(summary["success"], 7)
        self.assertEqual(summary["pending"], 1)
        self.assertEqual(summary["source_unavailable"], 1)
        self.assertEqual(summary["files_saved"], 8)
        self.assertEqual(summary["duplicates_closed"], 2)
        self.assertIn("duplicates_closed=2", summary["comment"])

    def test_manual_url_needed_reports_latest_changed_rows_without_materials(self) -> None:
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
                json.dumps({"crawl_mode_incremental": 1, "crawl_pages_scanned": 4}),
            ),
        )
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, published_at, region, customer,
                include_flag, first_seen_at, last_changed_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                101,
                "ovos",
                "https://o-v-o-s.ru/test/101",
                "Fresh project",
                "2026-04-11",
                "Test Region",
                "Test Customer",
                1,
                "2026-04-11T08:01:00+00:00",
                "2026-04-11T08:01:00+00:00",
                "2026-04-11T08:01:00+00:00",
            ),
        )
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, materials_discovery_status, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (
                101,
                "https://o-v-o-s.ru/test/101",
                "none",
                "2026-04-11T08:05:00+00:00",
            ),
        )
        self.conn.commit()

        queue = get_manual_url_needed(self.conn, limit=20)
        status = get_dashboard_status(self.conn)

        self.assertEqual(queue["fresh_count"], 1)
        self.assertEqual(queue["recent_count"], 0)
        self.assertEqual(queue["fresh_rows"][0]["announcement_id"], 101)
        self.assertEqual(status["counts"]["manual_url_needed"], 1)

    def test_save_manual_materials_url_sets_confirmed_url_and_download_pending(self) -> None:
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, published_at, region, customer,
                include_flag, first_seen_at, last_changed_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                202,
                "ovos",
                "https://o-v-o-s.ru/test/202",
                "Manual URL project",
                "2026-04-11",
                "Test Region",
                "Test Customer",
                1,
                "2026-04-11T08:01:00+00:00",
                "2026-04-11T08:01:00+00:00",
                "2026-04-11T08:01:00+00:00",
            ),
        )
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, materials_discovery_status, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (
                202,
                "https://o-v-o-s.ru/test/202",
                "none",
                "2026-04-11T08:05:00+00:00",
            ),
        )
        self.conn.commit()

        result = save_manual_materials_url(self.conn, 202, "https://disk.yandex.ru/d/manual-materials")
        row = self.conn.execute(
            """
            SELECT a.needs_refresh, a.refresh_reason, d.materials_url, d.materials_discovery_status
            FROM announcements a
            JOIN monitoring_details d ON d.announcement_id = a.id
            WHERE a.id = ?
            """,
            (202,),
        ).fetchone()

        self.assertEqual(result["status"], "queued_for_download")
        self.assertEqual(int(row["needs_refresh"]), 1)
        self.assertEqual(row["refresh_reason"], "download_pending")
        self.assertEqual(row["materials_url"], "https://disk.yandex.ru/d/manual-materials")
        self.assertEqual(row["materials_discovery_status"], "confirmed")

    def test_manual_url_needed_reports_recent_unresolved_rows_inside_deadline_grace(self) -> None:
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, published_at, region, customer,
                include_flag, first_seen_at, last_changed_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                303,
                "ovos",
                "https://o-v-o-s.ru/test/303",
                "Recent unresolved project",
                "2026-03-20",
                "Test Region",
                "Test Customer",
                1,
                "2026-03-20T08:01:00+00:00",
                "2026-03-20T08:01:00+00:00",
                "2026-03-20T08:01:00+00:00",
            ),
        )
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, access_deadline, materials_discovery_status, parsed_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (
                303,
                "https://o-v-o-s.ru/test/303",
                "2026-04-20",
                "project_page_only",
                "2026-03-20T08:05:00+00:00",
            ),
        )
        self.conn.commit()

        queue = get_manual_url_needed(self.conn, limit=20)

        self.assertEqual(queue["fresh_count"], 0)
        self.assertEqual(queue["recent_count"], 1)
        self.assertEqual(queue["recent_rows"][0]["announcement_id"], 303)
        self.assertEqual(queue["recent_rows"][0]["action_required"], "manual_url_needed")

    def test_mark_manual_materials_not_found_hides_row_from_active_queue(self) -> None:
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, published_at, region, customer,
                include_flag, first_seen_at, last_changed_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                404,
                "ovos",
                "https://o-v-o-s.ru/test/404",
                "Manual not found project",
                "2026-04-11",
                "Test Region",
                "Test Customer",
                1,
                "2026-04-11T08:01:00+00:00",
                "2026-04-11T08:01:00+00:00",
                "2026-04-11T08:01:00+00:00",
            ),
        )
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, materials_discovery_status, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (
                404,
                "https://o-v-o-s.ru/test/404",
                "none",
                "2026-04-11T08:05:00+00:00",
            ),
        )
        self.conn.commit()

        result = mark_manual_materials_not_found(self.conn, 404, "Проверено вручную, ссылка не найдена")
        queue = get_manual_url_needed(self.conn, limit=20)
        row = self.conn.execute(
            """
            SELECT manual_review_status, manual_review_comment
            FROM monitoring_details
            WHERE announcement_id = ?
            """,
            (404,),
        ).fetchone()

        self.assertEqual(result["status"], "manual_review_saved")
        self.assertEqual(row["manual_review_status"], "not_found")
        self.assertEqual(row["manual_review_comment"], "Проверено вручную, ссылка не найдена")
        self.assertEqual(queue["fresh_count"], 0)
        self.assertEqual(queue["recent_count"], 0)


if __name__ == "__main__":
    unittest.main()
