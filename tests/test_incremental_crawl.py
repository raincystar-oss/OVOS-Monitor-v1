from __future__ import annotations

import sys
from pathlib import Path
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig, SourceConfig
from ovos_monitor.pipeline.list_crawler import CrawledAnnouncement, crawl_announcements


def _item(post_url: str) -> CrawledAnnouncement:
    return CrawledAnnouncement(
        source_name="ovos",
        post_url=post_url,
        title=f"title:{post_url}",
        published_at="2026-04-10",
        region="Краснодарский край",
        customer='ООО "Тест"',
    )


class IncrementalCrawlTests(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = AppConfig(
            sources=[
                SourceConfig(
                    name="ovos",
                    base_url="https://example.org",
                    list_path="/",
                    pagination_path="/page/{page}/",
                    max_pages=10,
                )
            ]
        )
        self.cfg.http.page_sleep_sec = 0
        self.cfg.http.stop_after_empty_pages = 2

    def test_incremental_crawl_stops_after_consecutive_known_only_pages(self) -> None:
        parsed_pages = [
            ([_item("https://example.org/new-1")], 0, 10),
            ([_item("https://example.org/old-2")], 0, None),
            ([_item("https://example.org/old-3")], 0, None),
            ([_item("https://example.org/old-4")], 0, None),
        ]
        states = {
            "https://example.org/new-1": "new",
            "https://example.org/old-2": "unchanged",
            "https://example.org/old-3": "unchanged",
            "https://example.org/old-4": "unchanged",
        }

        with patch("ovos_monitor.pipeline.list_crawler.build_session", return_value=object()), patch(
            "ovos_monitor.pipeline.list_crawler.fetch_page",
            return_value="<html></html>",
        ) as fetch_mock, patch(
            "ovos_monitor.pipeline.list_crawler.parse_list_page",
            side_effect=parsed_pages,
        ):
            items, stats = crawl_announcements(
                self.cfg,
                crawl_mode="incremental",
                always_scan_pages=1,
                stop_after_known_pages=2,
                classify_item=lambda item: states[item.post_url],
            )

        self.assertEqual(fetch_mock.call_count, 3)
        self.assertEqual(len(items), 3)
        self.assertEqual(stats["pages_scanned"], 3)
        self.assertEqual(stats["known_only_pages"], 2)
        self.assertEqual(stats["early_stop_triggered"], 1)

    def test_incremental_crawl_keeps_going_when_new_page_breaks_known_only_streak(self) -> None:
        parsed_pages = [
            ([_item("https://example.org/old-1")], 0, 10),
            ([_item("https://example.org/old-2")], 0, None),
            ([_item("https://example.org/new-3")], 0, None),
            ([_item("https://example.org/old-4")], 0, None),
            ([_item("https://example.org/old-5")], 0, None),
            ([_item("https://example.org/old-6")], 0, None),
        ]
        states = {
            "https://example.org/old-1": "unchanged",
            "https://example.org/old-2": "unchanged",
            "https://example.org/new-3": "new",
            "https://example.org/old-4": "unchanged",
            "https://example.org/old-5": "unchanged",
            "https://example.org/old-6": "unchanged",
        }

        with patch("ovos_monitor.pipeline.list_crawler.build_session", return_value=object()), patch(
            "ovos_monitor.pipeline.list_crawler.fetch_page",
            return_value="<html></html>",
        ) as fetch_mock, patch(
            "ovos_monitor.pipeline.list_crawler.parse_list_page",
            side_effect=parsed_pages,
        ):
            items, stats = crawl_announcements(
                self.cfg,
                crawl_mode="incremental",
                always_scan_pages=1,
                stop_after_known_pages=2,
                classify_item=lambda item: states[item.post_url],
            )

        self.assertEqual(fetch_mock.call_count, 5)
        self.assertEqual(len(items), 5)
        self.assertEqual(stats["pages_scanned"], 5)
        self.assertEqual(stats["early_stop_triggered"], 1)

    def test_full_crawl_ignores_known_only_early_stop(self) -> None:
        parsed_pages = [
            ([_item("https://example.org/old-1")], 0, 4),
            ([_item("https://example.org/old-2")], 0, None),
            ([_item("https://example.org/old-3")], 0, None),
            ([_item("https://example.org/old-4")], 0, None),
        ]

        with patch("ovos_monitor.pipeline.list_crawler.build_session", return_value=object()), patch(
            "ovos_monitor.pipeline.list_crawler.fetch_page",
            return_value="<html></html>",
        ) as fetch_mock, patch(
            "ovos_monitor.pipeline.list_crawler.parse_list_page",
            side_effect=parsed_pages,
        ):
            items, stats = crawl_announcements(
                self.cfg,
                crawl_mode="full",
                always_scan_pages=1,
                stop_after_known_pages=1,
                classify_item=lambda item: "unchanged",
            )

        self.assertEqual(fetch_mock.call_count, 4)
        self.assertEqual(len(items), 4)
        self.assertEqual(stats["pages_scanned"], 4)
        self.assertEqual(stats["early_stop_triggered"], 0)


if __name__ == "__main__":
    unittest.main()
