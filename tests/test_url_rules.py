from __future__ import annotations

import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.regional_discovery.url_rules import (
    is_generic_llm_target,
    is_weak_project_page_path,
    looks_like_irrelevant_document_url,
    looks_like_public_share_url,
    looks_like_technical_asset_url,
    looks_like_trusted_share_url,
)


class UrlRulesTests(unittest.TestCase):
    def test_trusted_share_url_detected(self) -> None:
        self.assertTrue(looks_like_trusted_share_url("https://disk.yandex.ru/i/P-KVZTHbh0KDCA"))
        self.assertTrue(looks_like_public_share_url("https://server.ecosky.org/sharing/abc123"))

    def test_weak_project_page_path_detected(self) -> None:
        self.assertTrue(is_weak_project_page_path("information/public-hearings"))
        self.assertTrue(is_weak_project_page_path("public-discussions"))
        self.assertFalse(is_weak_project_page_path("docs/pub/materials"))

    def test_generic_llm_target_detected(self) -> None:
        self.assertTrue(
            is_generic_llm_target(
                "https://o-v-o-s.ru/region/51",
                "https://o-v-o-s.ru/51/38565",
            )
        )
        self.assertTrue(
            is_generic_llm_target(
                "https://example.org/news",
                "https://example.org/ovos/project",
            )
        )
        self.assertFalse(
            is_generic_llm_target(
                "https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
                "https://ecopromcentr.ru/company/",
            )
        )

    def test_technical_and_irrelevant_documents_filtered(self) -> None:
        self.assertTrue(looks_like_technical_asset_url("https://ecopromcentr.ru/image/serts/ico.pdf"))
        self.assertTrue(
            looks_like_irrelevant_document_url(
                "https://zakupki.gov.ru/epz/main/public/download/downloadDocument.html?id=33257"
            )
        )
        self.assertTrue(
            looks_like_irrelevant_document_url(
                "https://minfin.gov-murman.ru/open-budget/public_budget/budzhet_dlya_grazhdan.pdf"
            )
        )
        self.assertFalse(looks_like_irrelevant_document_url("https://disk.360.yandex.ru/d/XbjXzjQEyBQ9Lw"))


if __name__ == "__main__":
    unittest.main()
