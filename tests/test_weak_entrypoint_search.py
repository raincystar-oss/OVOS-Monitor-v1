from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.detail_parser import (
    build_weak_entrypoint_search_queries,
    find_candidates_via_weak_entrypoint_site_search,
    get_site_search_seed_url,
)
from ovos_monitor.pipeline.regional_discovery.models import DiscoveryResult


class WeakEntrypointSearchTests(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = AppConfig()
        self.cfg.fallback.max_candidates = 5
        self.cfg.fallback.score_threshold = 0.2

    def test_build_queries_limits_and_deduplicates(self) -> None:
        queries = build_weak_entrypoint_search_queries(
            query_title="Обоснование деятельности АО Нарьян-Марский морской торговый порт по перегрузке угля в порту Нарьян-Мар",
            customer="АО Нарьян-Марский морской торговый порт",
        )

        self.assertLessEqual(len(queries), 3)
        self.assertEqual(len(queries), len({item.lower() for item in queries}))
        self.assertTrue(any("Нарьян" in item for item in queries))

    def test_get_site_search_seed_url_uses_weak_entrypoint_or_notice_source(self) -> None:
        weak_entrypoint = DiscoveryResult(
            status="project_page",
            project_page_url="https://nmmtp.ru/",
            reason="entrypoint_from_source",
        )
        notice_result = DiscoveryResult(
            status="notice_file",
            source_url="https://mpr.gov-murman.ru/discussions/entry",
            notice_file_url="https://mpr.gov-murman.ru/files/notice.docx",
        )

        self.assertEqual(get_site_search_seed_url(weak_entrypoint, None), "https://nmmtp.ru/")
        self.assertEqual(get_site_search_seed_url(None, notice_result), "https://mpr.gov-murman.ru/discussions/entry")

    def test_find_candidates_respects_search_budget(self) -> None:
        observed: list[tuple[str, str]] = []

        def fake_iter(session, cfg, search_url, query, max_request_urls=None, max_result_pages=None):
            observed.append((search_url, query))
            soup = BeautifulSoup('<html><body><a href="/novosti/entry-1">Entry</a></body></html>', "html.parser")
            yield f"{search_url}?q={query}", soup

        with patch(
            "ovos_monitor.pipeline.detail_parser.build_site_search_urls",
            return_value=[
                "https://example.org/",
                "https://example.org/search/",
                "https://example.org/search/index.php",
                "https://example.org/ignored",
            ],
        ), patch(
            "ovos_monitor.pipeline.detail_parser.iter_site_search_pages",
            side_effect=fake_iter,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.expand_material_candidates_from_pages",
            return_value=([], 0),
        ):
            candidates, _, domain = find_candidates_via_weak_entrypoint_site_search(
                session=object(),
                cfg=self.cfg,
                project_page_url="https://example.org/root",
                query_title="Очень длинное название проекта по строительству морского терминала",
                customer='ООО "ЮБС-Кавказ"',
                page_text="Материалы общественных обсуждений",
            )

        self.assertEqual(domain, "example.org")
        self.assertLessEqual(len(observed), 9)
        self.assertEqual(len({url for url, _ in observed}), 3)
        self.assertLessEqual(len({query for _, query in observed}), 3)
        self.assertTrue(candidates)

    def test_followup_promotes_strong_share_candidate(self) -> None:
        search_soup = BeautifulSoup(
            '<html><body><a href="/materials-proekta/">Материалы проекта</a></body></html>',
            "html.parser",
        )
        followup_response = SimpleNamespace(
            status_code=200,
            text='<html><body><a href="https://disk.yandex.ru/i/P-KVZTHbh0KDCA">Материалы</a></body></html>',
            url="https://example.org/materials-proekta/",
        )

        with patch(
            "ovos_monitor.pipeline.detail_parser.build_site_search_urls",
            return_value=["https://example.org/search/"],
        ), patch(
            "ovos_monitor.pipeline.detail_parser.iter_site_search_pages",
            return_value=[("https://example.org/search/?q=project", search_soup)],
        ), patch(
            "ovos_monitor.pipeline.detail_parser.fetch_discovery_page",
            return_value=followup_response,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.score_candidate_url",
            side_effect=lambda url, query_title, page_text: 0.45 if "materials-proekta" in url else 0.95,
        ):
            candidates, links_found, _ = find_candidates_via_weak_entrypoint_site_search(
                session=object(),
                cfg=self.cfg,
                project_page_url="https://example.org/root",
                query_title="Материалы проекта перевалочного комплекса",
                customer='ООО "ЮБС-Кавказ"',
                page_text="Материалы общественных обсуждений",
            )

        self.assertEqual(links_found, 2)
        self.assertEqual(candidates[0].url, "https://disk.yandex.ru/i/P-KVZTHbh0KDCA")
        self.assertEqual(candidates[0].source, "weak_entrypoint_page_followup")
        self.assertTrue(any(item.url == "https://example.org/materials-proekta/" for item in candidates))

    def test_followup_skips_external_page_without_query_overlap(self) -> None:
        search_soup = BeautifulSoup(
            '<html><body><a href="/materials-proekta/">Материалы проекта</a></body></html>',
            "html.parser",
        )
        followup_response = SimpleNamespace(
            status_code=200,
            text='<html><body><a href="https://external.example.org/public-hearings">Раздел</a></body></html>',
            url="https://example.org/materials-proekta/",
        )

        with patch(
            "ovos_monitor.pipeline.detail_parser.build_site_search_urls",
            return_value=["https://example.org/search/"],
        ), patch(
            "ovos_monitor.pipeline.detail_parser.iter_site_search_pages",
            return_value=[("https://example.org/search/?q=project", search_soup)],
        ), patch(
            "ovos_monitor.pipeline.detail_parser.fetch_discovery_page",
            return_value=followup_response,
        ), patch(
            "ovos_monitor.pipeline.detail_parser.score_candidate_url",
            side_effect=lambda url, query_title, page_text: 0.45 if "materials-proekta" in url else 0.95,
        ):
            candidates, _, _ = find_candidates_via_weak_entrypoint_site_search(
                session=object(),
                cfg=self.cfg,
                project_page_url="https://example.org/root",
                query_title="Материалы проекта перевалочного комплекса",
                customer='ООО "ЮБС-Кавказ"',
                page_text="Материалы общественных обсуждений",
            )

        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0].url, "https://example.org/materials-proekta/")


if __name__ == "__main__":
    unittest.main()
