from __future__ import annotations

import sys
from pathlib import Path
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.detail_parser import MaterialsCandidate, discover_materials_candidates


class GenericDiscoveryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = AppConfig()
        self.cfg.fallback.enable_admin_search = True
        self.cfg.fallback.enable_executor_search = True
        self.cfg.fallback.enable_customer_search = True
        self.cfg.fallback.score_threshold = 0.2

    def test_discover_materials_candidates_aggregates_admin_executor_customer_sources(self) -> None:
        admin_candidate = MaterialsCandidate(
            url="https://adm.example.org/files/materials.pdf",
            confidence=0.81,
            source="admin",
            reason="file_link; matched_by_domain_scan; title_hint=test",
        )
        executor_candidate = MaterialsCandidate(
            url="https://executor.example.org/sharing/abc",
            confidence=0.9,
            source="executor",
            reason="share_link; matched_by_domain_scan; title_hint=test",
        )
        customer_candidate = MaterialsCandidate(
            url="https://customer.example.org/project",
            confidence=0.42,
            source="customer",
            reason="page_link; matched_by_domain_scan; title_hint=test",
        )

        def fake_find(session, cfg, domain, source, query_title, page_text):
            mapping = {
                ("adm.example.org", "admin"): ([admin_candidate], 3),
                ("executor.example.org", "executor"): ([executor_candidate], 2),
                ("customer.example.org", "customer"): ([customer_candidate], 1),
            }
            return mapping.get((domain, source), ([], 0))

        with patch(
            "ovos_monitor.pipeline.detail_parser.get_admin_domains_for_region",
            return_value=["adm.example.org"],
        ), patch(
            "ovos_monitor.pipeline.detail_parser.find_candidates_on_domain",
            side_effect=fake_find,
        ):
            candidates, scanned_domains, links_found = discover_materials_candidates(
                session=object(),
                cfg=self.cfg,
                html="<html><body><p>Материалы общественных обсуждений</p></body></html>",
                page_url="https://o-v-o-s.ru/23/38527",
                title="Материалы общественных обсуждений по объекту перевалочного комплекса",
                region="Краснодарский край",
                customer='ООО "ЮБС-Кавказ"',
                executor_name="ООО ЭкоЦентр",
                executor_domain="executor.example.org",
                customer_domain="customer.example.org",
            )

        self.assertEqual(scanned_domains, 3)
        self.assertEqual(links_found, 6)
        self.assertEqual([candidate.source for candidate in candidates], ["executor", "admin", "customer"])
        self.assertEqual(candidates[0].url, "https://executor.example.org/sharing/abc")

    def test_discover_materials_candidates_uses_customer_name_fallback_when_domain_missing(self) -> None:
        fallback_candidate = MaterialsCandidate(
            url="https://yubs-kavkaz.example.org/materials.pdf",
            confidence=0.74,
            source="customer",
            reason="file_link; matched_by_domain_scan; title_hint=test",
        )

        with patch(
            "ovos_monitor.pipeline.detail_parser.get_admin_domains_for_region",
            return_value=[],
        ), patch(
            "ovos_monitor.pipeline.detail_parser.find_candidates_on_domain",
            return_value=([fallback_candidate], 2),
        ) as find_mock:
            candidates, scanned_domains, links_found = discover_materials_candidates(
                session=object(),
                cfg=self.cfg,
                html="<html><body><p>Материалы общественных обсуждений</p></body></html>",
                page_url="https://o-v-o-s.ru/23/38527",
                title="Материалы общественных обсуждений по объекту перевалочного комплекса",
                region="Краснодарский край",
                customer='ООО "ЮБС-Кавказ"',
                executor_name=None,
                executor_domain=None,
                customer_domain=None,
            )

        self.assertEqual(scanned_domains, 1)
        self.assertEqual(links_found, 2)
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0].url, "https://yubs-kavkaz.example.org/materials.pdf")
        self.assertEqual(find_mock.call_args.kwargs["source"], "customer")
        self.assertIn("юбс", find_mock.call_args.kwargs["domain"])

    def test_discover_materials_candidates_returns_empty_when_all_sources_disabled(self) -> None:
        self.cfg.fallback.enable_admin_search = False
        self.cfg.fallback.enable_executor_search = False
        self.cfg.fallback.enable_customer_search = False

        candidates, scanned_domains, links_found = discover_materials_candidates(
            session=object(),
            cfg=self.cfg,
            html="<html><body><p>Материалы общественных обсуждений</p></body></html>",
            page_url="https://o-v-o-s.ru/23/38527",
            title="Материалы общественных обсуждений по объекту перевалочного комплекса",
            region="Краснодарский край",
            customer='ООО "ЮБС-Кавказ"',
            executor_name="ООО ЭкоЦентр",
            executor_domain="executor.example.org",
            customer_domain="customer.example.org",
        )

        self.assertEqual(candidates, [])
        self.assertEqual(scanned_domains, 0)
        self.assertEqual(links_found, 0)


if __name__ == "__main__":
    unittest.main()
