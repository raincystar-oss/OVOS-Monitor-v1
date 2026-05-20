from __future__ import annotations

import sys
from pathlib import Path
import unittest
from unittest.mock import patch

from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.regional_discovery.models import ProjectContext, RegionProfile
from ovos_monitor.pipeline.regional_discovery.resolvers import NoticeFileListResolver


class NoticeFileListResolverTests(unittest.TestCase):
    def setUp(self) -> None:
        self.resolver = NoticeFileListResolver()
        self.profile = RegionProfile(
            region_name="мурманская область",
            resolver="notice_file_list",
            start_urls=["https://example.org/registry"],
            raw={
                "file_extensions": [".pdf", ".doc", ".docx"],
                "entry_filters": {
                    "include_title_any": ["общественных обсуждений"],
                    "exclude_title_any": ["памятка"],
                },
            },
        )
        self.project = ProjectContext(
            announcement_id=1623,
            title="Материалы общественных обсуждений по объекту перегрузочного терминала в морском порту",
            region="Мурманская область",
            customer='ООО "ЮБС-Кавказ"',
            post_url="https://o-v-o-s.ru/51/37953",
            published_at="2025-10-16",
        )

    def test_prefers_notice_file_with_matching_project_terms_and_date(self) -> None:
        registry_html = """
        <html><body>
          <div class="entry">
            <a href="/files/2025/10/16/verp_notice.pdf">Уведомление о проведении общественных обсуждений ООО «ВЕРП» от 16.10.2025 по реконструкции причала</a>
          </div>
          <div class="entry">
            <a href="/files/2025/10/16/ybs_notice.pdf">Уведомление о проведении общественных обсуждений ООО «ЮгБункерСервис-Кавказ» от 16.10.2025 по объекту перегрузочного терминала</a>
          </div>
          <div class="entry">
            <a href="/files/2025/10/16/pamyatka.pdf">Памятка участникам</a>
          </div>
        </body></html>
        """

        with patch(
            "ovos_monitor.pipeline.regional_discovery.resolvers.iterate_registry_pages",
            return_value=[
                ("https://example.org/registry", BeautifulSoup(registry_html, "html.parser")),
            ],
        ):
            result = self.resolver.resolve(
                session=object(),
                cfg=object(),
                profile=self.profile,
                project=self.project,
            )

        self.assertEqual(result.status, "notice_file")
        self.assertEqual(result.notice_file_url, "https://example.org/files/2025/10/16/ybs_notice.pdf")
        self.assertIn("перегрузочного терминала", result.matched_title)

    def test_returns_none_when_no_notice_file_matches(self) -> None:
        registry_html = """
        <html><body>
          <div class="entry">
            <a href="/files/memo.pdf">Памятка участникам</a>
          </div>
          <div class="entry">
            <a href="/files/other_contract.pdf">Договор и коммерческие условия</a>
          </div>
        </body></html>
        """

        with patch(
            "ovos_monitor.pipeline.regional_discovery.resolvers.iterate_registry_pages",
            return_value=[
                ("https://example.org/registry", BeautifulSoup(registry_html, "html.parser")),
            ],
        ):
            result = self.resolver.resolve(
                session=object(),
                cfg=object(),
                profile=self.profile,
                project=self.project,
            )

        self.assertEqual(result.status, "none")
        self.assertEqual(result.reason, "no_matching_notice_file")


if __name__ == "__main__":
    unittest.main()
