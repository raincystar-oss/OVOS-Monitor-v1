from __future__ import annotations

from datetime import UTC, datetime, timedelta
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
from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.detail_parser import (
    ParsedDetails,
    fetch_dynamic_detail_rows,
    parse_details_for_included,
)
from ovos_monitor.pipeline.llm_materials_assist import LlmAssistUnavailable
from ovos_monitor.pipeline.regional_discovery.models import DiscoveryResult


class ParseDetailsForIncludedIntegrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)
        self.tempdir = tempfile.TemporaryDirectory()
        self.cfg = AppConfig()
        self.cfg.paths.logs_dir = self.tempdir.name
        self.cfg.http.page_sleep_sec = 0
        self.cfg.fallback.generic_discovery_enabled = False
        self.cfg.m4_llm_fallback.enabled = False
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, published_at, region, customer,
                include_flag, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                1421,
                "ovos",
                "https://o-v-o-s.ru/23/38527",
                "Материалы общественных обсуждений по объекту перевалочного комплекса",
                "2025-10-16",
                "Краснодарский край",
                'ООО "ЮБС-Кавказ"',
                1,
                "2025-10-16T10:00:00Z",
                "2025-10-16T10:00:00Z",
            ),
        )
        self.conn.commit()

    def tearDown(self) -> None:
        self.conn.close()
        self.tempdir.cleanup()

    def test_parse_details_for_included_persists_regional_direct_result(self) -> None:
        parsed = ParsedDetails(
            source_url="https://o-v-o-s.ru/23/38527",
            customer_details='ООО "ЮБС-Кавказ"',
            activity_name="Строительство перевалочного комплекса",
        )
        regional_result = DiscoveryResult(
            status="direct",
            confidence=0.92,
            source_url="https://mpr.krasnodar.ru/entry/506924",
            direct_materials_url="https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
            matched_title="Правильная карточка реестра",
            reason="regional_match",
        )

        with patch(
            "ovos_monitor.pipeline.detail_parser.build_session",
            return_value=object(),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.fetch_page",
            return_value="<html></html>",
        ), patch(
            "ovos_monitor.pipeline.detail_parser.parse_detail_page",
            return_value=parsed,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.resolve_materials_via_region",
            return_value=regional_result,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.export_m4_selected_batch",
            return_value=None,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.write_m4_diagnostic",
            return_value=None,
        ):
            stats = parse_details_for_included(self.conn, self.cfg)

        row = self.conn.execute(
            """
            SELECT materials_url, materials_discovery_status, materials_discovery_type,
                   materials_discovery_source_url, materials_match_title
            FROM monitoring_details
            WHERE announcement_id = ?
            """,
            (1421,),
        ).fetchone()

        self.assertEqual(stats.total_selected, 1)
        self.assertEqual(stats.success, 1)
        self.assertEqual(stats.failed, 0)
        self.assertEqual(stats.inserted, 1)
        self.assertEqual(stats.materials_url_found, 1)
        self.assertIsNotNone(row)
        self.assertEqual(row["materials_url"], "https://disk.yandex.ru/i/P-KVZTHbh0KDCA")
        self.assertEqual(row["materials_discovery_status"], "confirmed")
        self.assertEqual(row["materials_discovery_type"], "direct")
        self.assertEqual(row["materials_discovery_source_url"], "https://mpr.krasnodar.ru/entry/506924")
        self.assertEqual(row["materials_match_title"], "Правильная карточка реестра")

    def test_parse_details_for_included_marks_row_failed_when_fetch_raises(self) -> None:
        with patch(
            "ovos_monitor.pipeline.detail_parser.build_session",
            return_value=object(),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.fetch_page",
            side_effect=RuntimeError("boom"),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.export_m4_selected_batch",
            return_value=None,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.write_m4_diagnostic",
            return_value=None,
        ):
            stats = parse_details_for_included(self.conn, self.cfg)

        row = self.conn.execute(
            "SELECT 1 FROM monitoring_details WHERE announcement_id = ?",
            (1421,),
        ).fetchone()

        self.assertEqual(stats.total_selected, 1)
        self.assertEqual(stats.success, 0)
        self.assertEqual(stats.failed, 1)
        self.assertEqual(stats.inserted, 0)
        self.assertEqual(stats.materials_url_found, 0)
        self.assertIsNone(row)

    def test_parse_details_for_included_skips_existing_row_with_confirmed_materials_url_without_refresh(self) -> None:
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, materials_url, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (
                1421,
                "https://o-v-o-s.ru/23/38527",
                "https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
                "2025-10-15T10:00:00Z",
            ),
        )
        self.conn.execute(
            "UPDATE announcements SET last_seen_at = ?, needs_refresh = 0, refresh_reason = NULL WHERE id = ?",
            ("2025-10-16T11:00:00Z", 1421),
        )
        self.conn.commit()

        with patch(
            "ovos_monitor.pipeline.detail_parser.export_m4_selected_batch",
            return_value=None,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.write_m4_diagnostic",
            return_value=None,
        ):
            stats = parse_details_for_included(self.conn, self.cfg)

        detail_row = self.conn.execute(
            """
            SELECT materials_url, materials_discovery_status, materials_discovery_type
            FROM monitoring_details
            WHERE announcement_id = ?
            """,
            (1421,),
        ).fetchone()
        announcement_row = self.conn.execute(
            "SELECT needs_refresh, refresh_reason FROM announcements WHERE id = ?",
            (1421,),
        ).fetchone()

        self.assertEqual(stats.total_selected, 0)
        self.assertEqual(stats.success, 0)
        self.assertEqual(stats.inserted, 0)
        self.assertEqual(stats.updated, 0)
        self.assertEqual(detail_row["materials_url"], "https://disk.yandex.ru/i/P-KVZTHbh0KDCA")
        self.assertEqual(announcement_row["needs_refresh"], 0)
        self.assertIsNone(announcement_row["refresh_reason"])

    def test_parse_details_for_included_marks_download_pending_when_materials_url_changes(self) -> None:
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, materials_url, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (
                1421,
                "https://o-v-o-s.ru/23/38527",
                "https://disk.yandex.ru/i/old-materials",
                "2025-10-15T10:00:00Z",
            ),
        )
        self.conn.execute(
            "UPDATE announcements SET last_seen_at = ?, needs_refresh = 1, refresh_reason = ? WHERE id = ?",
            ("2025-10-16T11:00:00Z", "manual_recheck", 1421),
        )
        self.conn.commit()

        parsed = ParsedDetails(
            source_url="https://o-v-o-s.ru/23/38527",
            customer_details='ООО "ЮБС-Кавказ"',
            activity_name="Строительство перевалочного комплекса",
        )
        regional_result = DiscoveryResult(
            status="direct",
            confidence=0.92,
            source_url="https://mpr.krasnodar.ru/entry/506924",
            direct_materials_url="https://disk.yandex.ru/i/new-materials",
            matched_title="Правильная карточка реестра",
            reason="regional_match",
        )

        with patch(
            "ovos_monitor.pipeline.detail_parser.build_session",
            return_value=object(),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.fetch_page",
            return_value="<html></html>",
        ), patch(
            "ovos_monitor.pipeline.detail_parser.parse_detail_page",
            return_value=parsed,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.resolve_materials_via_region",
            return_value=regional_result,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.export_m4_selected_batch",
            return_value=None,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.write_m4_diagnostic",
            return_value=None,
        ):
            stats = parse_details_for_included(self.conn, self.cfg)

        detail_row = self.conn.execute(
            "SELECT materials_url FROM monitoring_details WHERE announcement_id = ?",
            (1421,),
        ).fetchone()
        announcement_row = self.conn.execute(
            "SELECT needs_refresh, refresh_reason FROM announcements WHERE id = ?",
            (1421,),
        ).fetchone()

        self.assertEqual(stats.success, 1)
        self.assertEqual(stats.updated, 1)
        self.assertEqual(detail_row["materials_url"], "https://disk.yandex.ru/i/new-materials")
        self.assertEqual(announcement_row["needs_refresh"], 1)
        self.assertEqual(announcement_row["refresh_reason"], "download_pending")

    def test_fetch_dynamic_detail_rows_rechecks_recent_unresolved_row_when_interval_elapsed(self) -> None:
        now = datetime(2026, 4, 11, 12, 0, tzinfo=UTC)
        recent_seen_at = (now - timedelta(days=10)).isoformat()
        old_parsed_at = (now - timedelta(hours=96)).isoformat()
        self.conn.execute(
            "UPDATE announcements SET published_at = ?, first_seen_at = ?, last_seen_at = ? WHERE id = ?",
            (recent_seen_at, recent_seen_at, recent_seen_at, 1421),
        )
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, materials_url, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (1421, "https://o-v-o-s.ru/23/38527", None, old_parsed_at),
        )
        self.conn.commit()

        rows = fetch_dynamic_detail_rows(self.conn, self.cfg, now=now)

        self.assertEqual([int(row["id"]) for row in rows], [1421])

    def test_fetch_dynamic_detail_rows_skips_recent_unresolved_row_before_retry_interval(self) -> None:
        now = datetime(2026, 4, 11, 12, 0, tzinfo=UTC)
        recent_seen_at = (now - timedelta(days=10)).isoformat()
        recent_parsed_at = (now - timedelta(hours=12)).isoformat()
        self.conn.execute(
            "UPDATE announcements SET published_at = ?, first_seen_at = ?, last_seen_at = ? WHERE id = ?",
            (recent_seen_at, recent_seen_at, recent_seen_at, 1421),
        )
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, materials_url, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (1421, "https://o-v-o-s.ru/23/38527", None, recent_parsed_at),
        )
        self.conn.commit()

        rows = fetch_dynamic_detail_rows(self.conn, self.cfg, now=now)

        self.assertEqual(rows, [])

    def test_fetch_dynamic_detail_rows_keeps_manual_refresh_row_even_with_confirmed_materials(self) -> None:
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, materials_url, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (
                1421,
                "https://o-v-o-s.ru/23/38527",
                "https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
                "2025-10-15T10:00:00Z",
            ),
        )
        self.conn.execute(
            "UPDATE announcements SET needs_refresh = 1, refresh_reason = ? WHERE id = ?",
            ("manual_recheck", 1421),
        )
        self.conn.commit()

        rows = fetch_dynamic_detail_rows(self.conn, self.cfg, now=datetime(2026, 4, 11, 12, 0, tzinfo=UTC))

        self.assertEqual([int(row["id"]) for row in rows], [1421])

    def test_fetch_dynamic_detail_rows_skips_download_pending_row_with_confirmed_materials(self) -> None:
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, source_url, materials_url, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (
                1421,
                "https://o-v-o-s.ru/23/38527",
                "https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
                "2025-10-15T10:00:00Z",
            ),
        )
        self.conn.execute(
            "UPDATE announcements SET needs_refresh = 1, refresh_reason = ? WHERE id = ?",
            ("download_pending", 1421),
        )
        self.conn.commit()

        rows = fetch_dynamic_detail_rows(self.conn, self.cfg, now=datetime(2026, 4, 11, 12, 0, tzinfo=UTC))

        self.assertEqual(rows, [])

    def test_parse_details_for_included_counts_llm_unavailable_once(self) -> None:
        self.cfg.m4_llm_fallback.enabled = True
        parsed = ParsedDetails(source_url="https://o-v-o-s.ru/23/38527")

        with patch(
            "ovos_monitor.pipeline.detail_parser.build_session",
            return_value=object(),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.fetch_page",
            return_value="<html></html>",
        ), patch(
            "ovos_monitor.pipeline.detail_parser.parse_detail_page",
            return_value=parsed,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.resolve_materials_via_region",
            return_value=DiscoveryResult(status="none"),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.resolve_materials_with_llm",
            side_effect=LlmAssistUnavailable("llm offline"),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.export_m4_selected_batch",
            return_value=None,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.write_m4_diagnostic",
            return_value=None,
        ):
            stats = parse_details_for_included(self.conn, self.cfg)

        row = self.conn.execute(
            "SELECT materials_url, materials_discovery_status FROM monitoring_details WHERE announcement_id = ?",
            (1421,),
        ).fetchone()

        self.assertEqual(stats.success, 1)
        self.assertEqual(stats.llm_fallback_attempted, 1)
        self.assertEqual(stats.llm_fallback_errors, 1)
        self.assertEqual(stats.llm_fallback_applied, 0)
        self.assertIsNone(row["materials_url"])
        self.assertEqual(row["materials_discovery_status"], "none")

    def test_parse_details_for_included_counts_llm_error_without_applying_result(self) -> None:
        self.cfg.m4_llm_fallback.enabled = True
        parsed = ParsedDetails(source_url="https://o-v-o-s.ru/23/38527")

        with patch(
            "ovos_monitor.pipeline.detail_parser.build_session",
            return_value=object(),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.fetch_page",
            return_value="<html></html>",
        ), patch(
            "ovos_monitor.pipeline.detail_parser.parse_detail_page",
            return_value=parsed,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.resolve_materials_via_region",
            return_value=DiscoveryResult(status="none"),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.resolve_materials_with_llm",
            side_effect=RuntimeError("llm boom"),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.export_m4_selected_batch",
            return_value=None,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.write_m4_diagnostic",
            return_value=None,
        ):
            stats = parse_details_for_included(self.conn, self.cfg)

        row = self.conn.execute(
            "SELECT materials_url, materials_discovery_status FROM monitoring_details WHERE announcement_id = ?",
            (1421,),
        ).fetchone()

        self.assertEqual(stats.success, 1)
        self.assertEqual(stats.llm_fallback_attempted, 1)
        self.assertEqual(stats.llm_fallback_errors, 1)
        self.assertEqual(stats.llm_fallback_applied, 0)
        self.assertIsNone(row["materials_url"])
        self.assertEqual(row["materials_discovery_status"], "none")

    def test_parse_details_for_included_applies_llm_suggestion(self) -> None:
        self.cfg.m4_llm_fallback.enabled = True
        parsed = ParsedDetails(source_url="https://o-v-o-s.ru/23/38527")
        suggestion = type(
            "Suggestion",
            (),
            {
                "best_materials_url": "https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
                "confidence": 0.84,
                "reason": "llm-best-candidate",
            },
        )()

        with patch(
            "ovos_monitor.pipeline.detail_parser.build_session",
            return_value=object(),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.fetch_page",
            return_value="<html></html>",
        ), patch(
            "ovos_monitor.pipeline.detail_parser.parse_detail_page",
            return_value=parsed,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.resolve_materials_via_region",
            return_value=DiscoveryResult(status="none"),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.resolve_materials_with_llm",
            return_value=suggestion,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.apply_llm_materials_suggestion",
            return_value=True,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.export_m4_selected_batch",
            return_value=None,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.write_m4_diagnostic",
            return_value=None,
        ):
            stats = parse_details_for_included(self.conn, self.cfg)

        self.assertEqual(stats.success, 1)
        self.assertEqual(stats.llm_fallback_attempted, 1)
        self.assertEqual(stats.llm_fallback_errors, 0)
        self.assertEqual(stats.llm_fallback_applied, 1)

    def test_parse_details_for_included_handles_multiple_announcements_in_one_run(self) -> None:
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, published_at, region, customer,
                include_flag, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                1500,
                "ovos",
                "https://o-v-o-s.ru/51/37953",
                "Материалы общественных обсуждений по объекту в Мурманской области",
                "2025-10-18",
                "Мурманская область",
                'ООО "Мурманский порт"',
                1,
                "2025-10-18T10:00:00Z",
                "2025-10-18T10:00:00Z",
            ),
        )
        self.conn.commit()

        parsed_by_url = {
            "https://o-v-o-s.ru/23/38527": ParsedDetails(
                source_url="https://o-v-o-s.ru/23/38527",
                customer_details='ООО "ЮБС-Кавказ"',
                activity_name="Строительство перевалочного комплекса",
            ),
            "https://o-v-o-s.ru/51/37953": ParsedDetails(
                source_url="https://o-v-o-s.ru/51/37953",
                customer_details='ООО "Мурманский порт"',
                activity_name="Материалы обсуждений в Мурманской области",
            ),
        }
        result_by_url = {
            "https://o-v-o-s.ru/23/38527": DiscoveryResult(
                status="direct",
                confidence=0.92,
                source_url="https://mpr.krasnodar.ru/entry/506924",
                direct_materials_url="https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
                matched_title="Карточка Краснодарского реестра",
                reason="regional_match",
            ),
            "https://o-v-o-s.ru/51/37953": DiscoveryResult(
                status="project_page",
                confidence=0.58,
                source_url="https://mpr.gov-murman.ru/entry/200",
                project_page_url="https://mpr.gov-murman.ru/projects/200",
                matched_title="Карточка Мурманского реестра",
                reason="project_page_extracted_from_notice_file",
            ),
        }

        def fake_fetch_page(session, url, timeout_sec):
            return f"<html><body>{url}</body></html>"

        def fake_parse_detail_page(html, page_url):
            return parsed_by_url[page_url]

        def fake_resolve_materials_via_region(session, cfg, project):
            return result_by_url[project.post_url]

        with patch(
            "ovos_monitor.pipeline.detail_parser.build_session",
            return_value=object(),
        ), patch(
            "ovos_monitor.pipeline.detail_parser.fetch_page",
            side_effect=fake_fetch_page,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.parse_detail_page",
            side_effect=fake_parse_detail_page,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.resolve_materials_via_region",
            side_effect=fake_resolve_materials_via_region,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.export_m4_selected_batch",
            return_value=None,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.write_m4_diagnostic",
            return_value=None,
        ):
            stats = parse_details_for_included(self.conn, self.cfg)

        rows = self.conn.execute(
            """
            SELECT announcement_id, materials_url, materials_discovery_status, materials_discovery_type
            FROM monitoring_details
            ORDER BY announcement_id
            """
        ).fetchall()

        self.assertEqual(stats.total_selected, 2)
        self.assertEqual(stats.success, 2)
        self.assertEqual(stats.failed, 0)
        self.assertEqual(stats.inserted, 2)
        self.assertEqual(stats.updated, 0)
        self.assertEqual(stats.materials_url_found, 1)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["announcement_id"], 1421)
        self.assertEqual(rows[0]["materials_url"], "https://disk.yandex.ru/i/P-KVZTHbh0KDCA")
        self.assertEqual(rows[0]["materials_discovery_status"], "confirmed")
        self.assertEqual(rows[0]["materials_discovery_type"], "direct")
        self.assertEqual(rows[1]["announcement_id"], 1500)
        self.assertIsNone(rows[1]["materials_url"])
        self.assertEqual(rows[1]["materials_discovery_status"], "project_page_only")
        self.assertEqual(rows[1]["materials_discovery_type"], "project_page")


if __name__ == "__main__":
    unittest.main()
