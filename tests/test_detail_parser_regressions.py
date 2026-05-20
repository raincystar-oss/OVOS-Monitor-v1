from __future__ import annotations

import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.detail_parser import (
    MaterialsCandidate,
    is_strong_entrypoint_result,
    is_weak_entrypoint_project_page_result,
    looks_like_strong_material_candidate,
    merge_materials_candidates,
)
from ovos_monitor.pipeline.regional_discovery.models import DiscoveryResult


class DetailParserRegressionTests(unittest.TestCase):
    def test_strong_entrypoint_accepts_share_link(self) -> None:
        result = DiscoveryResult(
            status="project_page",
            project_page_url="https://server.ecosky.org/sharing/abc123",
            reason="entrypoint_from_source",
        )

        self.assertTrue(is_strong_entrypoint_result(result))

    def test_strong_entrypoint_rejects_generic_project_page(self) -> None:
        result = DiscoveryResult(
            status="project_page",
            project_page_url="http://nmmtp.ru",
            reason="entrypoint_from_source",
        )

        self.assertTrue(is_weak_entrypoint_project_page_result(result))
        self.assertFalse(is_strong_entrypoint_result(result))

    def test_strong_material_candidate_keeps_share_but_not_generic_page(self) -> None:
        self.assertTrue(looks_like_strong_material_candidate("https://disk.yandex.ru/i/P-KVZTHbh0KDCA"))
        self.assertFalse(looks_like_strong_material_candidate("https://sev.gov.ru/docs/"))

    def test_merge_materials_candidates_prefers_higher_confidence_duplicate(self) -> None:
        merged = merge_materials_candidates(
            [
                MaterialsCandidate(
                    url="https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
                    confidence=0.75,
                    source="generic",
                    reason="weak_entrypoint_search",
                )
            ],
            [
                MaterialsCandidate(
                    url="https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
                    confidence=0.95,
                    source="followup",
                    reason="weak_entrypoint_page_followup",
                )
            ],
        )

        self.assertEqual(len(merged), 1)
        self.assertEqual(merged[0].confidence, 0.95)
        self.assertEqual(merged[0].source, "followup")


if __name__ == "__main__":
    unittest.main()
