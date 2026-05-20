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

from ovos_monitor.pipeline.regional_discovery.resolvers import (
    build_registry_pagination_urls,
    extract_bitrix_ajax_pagination_urls,
    iterate_registry_pages,
)


class _FakeResponse:
    def __init__(self, text: str, url: str) -> None:
        self.text = text
        self.url = url
        self.status_code = 200
        self.encoding = "utf-8"
        self.apparent_encoding = "utf-8"

    def raise_for_status(self) -> None:
        return None


class RegistryPaginationTests(unittest.TestCase):
    def test_extract_bitrix_ajax_pagination_urls_orders_by_page_number(self) -> None:
        soup = BeautifulSoup(
            """
            <div class="pagination">
              <a onclick="BX.ajax.insertToNode('/registry/?PAGEN_1=10&amp;bxajaxid=abc', 'comp_abc');">10</a>
              <a onclick="BX.ajax.insertToNode('/registry/?PAGEN_1=2&amp;bxajaxid=abc', 'comp_abc');">2</a>
              <a onclick="BX.ajax.insertToNode('/registry/?PAGEN_1=3&amp;bxajaxid=abc', 'comp_abc');">3</a>
            </div>
            """,
            "html.parser",
        )

        urls = extract_bitrix_ajax_pagination_urls(
            soup,
            "https://mpr.krasnodar.ru/department/public_service",
            max_page=10,
        )

        self.assertEqual(
            urls,
            [
                "https://mpr.krasnodar.ru/registry/?PAGEN_1=2&bxajaxid=abc",
                "https://mpr.krasnodar.ru/registry/?PAGEN_1=3&bxajaxid=abc",
                "https://mpr.krasnodar.ru/registry/?PAGEN_1=10&bxajaxid=abc",
            ],
        )

    def test_build_registry_pagination_urls_prefers_bitrix_urls(self) -> None:
        soup = BeautifulSoup(
            """
            <div class="pagination">
              <a onclick="BX.ajax.insertToNode('/registry/?PAGEN_1=2&amp;bxajaxid=abc', 'comp_abc');">2</a>
            </div>
            <a href="https://example.org/next-page">Следующая</a>
            """,
            "html.parser",
        )

        with patch(
            "ovos_monitor.pipeline.regional_discovery.resolvers.find_search_next_page_urls",
            return_value=["https://example.org/next-page"],
        ):
            urls = build_registry_pagination_urls(
                soup,
                "https://mpr.krasnodar.ru/department/public_service",
                max_page=5,
            )

        self.assertEqual(
            urls,
            ["https://mpr.krasnodar.ru/registry/?PAGEN_1=2&bxajaxid=abc"],
        )

    def test_iterate_registry_pages_fetches_unique_pages_in_order(self) -> None:
        start_url = "https://mpr.krasnodar.ru/department/public_service"
        page_1_html = """
        <html><body>
          <div class="pagination">
            <a onclick="BX.ajax.insertToNode('/registry/?PAGEN_1=2&amp;bxajaxid=abc', 'comp_abc');">2</a>
          </div>
          <div>page1</div>
        </body></html>
        """
        page_2_html = "<html><body><div>page2</div></body></html>"

        fetch_calls: list[str] = []

        def fake_fetch_url(session, cfg, url):
            fetch_calls.append(url)
            if url == start_url:
                return _FakeResponse(page_1_html, start_url)
            if url == "https://mpr.krasnodar.ru/registry/?PAGEN_1=2&bxajaxid=abc":
                return _FakeResponse(page_2_html, url)
            raise AssertionError(f"unexpected url: {url}")

        with patch(
            "ovos_monitor.pipeline.regional_discovery.resolvers.fetch_url",
            side_effect=fake_fetch_url,
        ):
            pages = list(iterate_registry_pages(session=object(), cfg=object(), start_url=start_url, max_pages=4))

        self.assertEqual(
            [page_url for page_url, _ in pages],
            [
                start_url,
                "https://mpr.krasnodar.ru/registry/?PAGEN_1=2&bxajaxid=abc",
            ],
        )
        self.assertEqual(
            fetch_calls,
            [
                start_url,
                "https://mpr.krasnodar.ru/registry/?PAGEN_1=2&bxajaxid=abc",
            ],
        )


if __name__ == "__main__":
    unittest.main()
