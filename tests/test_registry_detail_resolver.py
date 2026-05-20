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
from ovos_monitor.pipeline.regional_discovery.resolvers import RegistryDetailPagesResolver


class _FakeResponse:
    def __init__(self, text: str) -> None:
        self.text = text

    def raise_for_status(self) -> None:
        return None


class RegistryDetailPagesResolverTests(unittest.TestCase):
    def setUp(self) -> None:
        self.resolver = RegistryDetailPagesResolver()
        self.profile = RegionProfile(
            region_name="краснодарский край",
            resolver="registry_detail_pages",
            start_urls=["https://mpr.krasnodar.ru/department/public_service"],
            raw={
                "entry_filters": {
                    "include_title_any": ["общественных обсуждений"],
                    "exclude_title_any": [],
                },
                "detail_page": {
                    "materials_text_any": ["материалы общественных обсуждений", "материалы"],
                },
            },
        )
        self.project = ProjectContext(
            announcement_id=1340,
            title="Материалы общественных обсуждений по объекту перевалочного комплекса в морском порту Кавказ",
            region="Краснодарский край",
            customer='ООО "ЮБС-Кавказ"',
            post_url="https://o-v-o-s.ru/23/38527",
            published_at="2025-10-16",
        )

    def test_prefers_detail_page_with_customer_alias_match(self) -> None:
        registry_html = """
        <html><body>
          <div class="registry">
            <div class="entry">
              <div class="entry-text">
                Уведомление о проведении общественных обсуждений.
                ООО «ВЕРП». Морской порт Кавказ. Реконструкция причала.
              </div>
              <a href="/activity/.../214894">16 октября 2025 ООО «ВЕРП» Материалы общественных обсуждений в морском порту Кавказ</a>
            </div>
            <div class="entry">
              <div class="entry-text">
                Уведомление о проведении общественных обсуждений.
                ООО «ЮгБункерСервис-Кавказ». Объект перевалочного комплекса в морском порту Кавказ.
                Материалы оценки воздействия на окружающую среду.
              </div>
              <a href="/activity/.../506924">16 октября 2025 ООО «ЮгБункерСервис-Кавказ» Материалы общественных обсуждений по объекту перевалочного комплекса в морском порту Кавказ</a>
            </div>
          </div>
        </body></html>
        """
        detail_html = """
        <html><body>
          <a href="https://disk.360.yandex.ru/d/correct-materials">Материалы общественных обсуждений</a>
        </body></html>
        """

        session = object()
        cfg = object()

        with patch(
            "ovos_monitor.pipeline.regional_discovery.resolvers.iterate_registry_pages",
            return_value=[
                (
                    "https://mpr.krasnodar.ru/department/public_service",
                    BeautifulSoup(registry_html, "html.parser"),
                )
            ],
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.resolvers.fetch_url",
            return_value=_FakeResponse(detail_html),
        ) as fetch_mock:
            result = self.resolver.resolve(
                session=session,
                cfg=cfg,
                profile=self.profile,
                project=self.project,
            )

        self.assertEqual(result.status, "direct")
        self.assertEqual(result.direct_materials_url, "https://disk.360.yandex.ru/d/correct-materials")
        self.assertEqual(
            result.source_url,
            "https://mpr.krasnodar.ru/activity/.../506924",
        )
        fetch_mock.assert_called_once_with(
            session,
            cfg,
            "https://mpr.krasnodar.ru/activity/.../506924",
        )

    def test_returns_project_page_when_detail_page_has_no_materials_link(self) -> None:
        registry_html = """
        <html><body>
          <div class="entry">
            <div class="entry-text">
              Уведомление о проведении общественных обсуждений.
              ООО «ЮгБункерСервис-Кавказ». Объект перевалочного комплекса в морском порту Кавказ.
            </div>
            <a href="/activity/.../506924">16 октября 2025 ООО «ЮгБункерСервис-Кавказ» Материалы общественных обсуждений по объекту перевалочного комплекса в морском порту Кавказ</a>
          </div>
        </body></html>
        """
        detail_html = """
        <html><body>
          <p>На странице есть только описание общественных обсуждений без прямых ссылок.</p>
        </body></html>
        """

        with patch(
            "ovos_monitor.pipeline.regional_discovery.resolvers.iterate_registry_pages",
            return_value=[
                (
                    "https://mpr.krasnodar.ru/department/public_service",
                    BeautifulSoup(registry_html, "html.parser"),
                )
            ],
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.resolvers.fetch_url",
            return_value=_FakeResponse(detail_html),
        ):
            result = self.resolver.resolve(
                session=object(),
                cfg=object(),
                profile=self.profile,
                project=self.project,
            )

        self.assertEqual(result.status, "project_page")
        self.assertEqual(
            result.project_page_url,
            "https://mpr.krasnodar.ru/activity/.../506924",
        )
        self.assertEqual(result.reason, "detail_page_without_materials_link")


if __name__ == "__main__":
    unittest.main()
