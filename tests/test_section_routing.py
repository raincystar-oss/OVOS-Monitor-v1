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
from ovos_monitor.pipeline.regional_discovery.models import DiscoveryResult
from ovos_monitor.pipeline.regional_discovery.service import (
    build_section_candidates,
    infer_section_hint,
    infer_section_hint_from_url,
    resolve_section_handoff_url,
)


class SectionRoutingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = AppConfig()

    def test_infer_section_hint_from_text(self) -> None:
        section_type, hint = infer_section_hint(
            'Материалы размещены в разделе "Новости" на официальном сайте.'
        )

        self.assertEqual(section_type, "news")
        self.assertEqual(hint, "новости")

    def test_infer_section_hint_from_url(self) -> None:
        section_type, hint = infer_section_hint_from_url(
            "https://example.org/obshchestvennye-obsuzhdeniya/"
        )

        self.assertEqual(section_type, "public_discussions")
        self.assertEqual(hint, "public_discussions")

    def test_build_section_candidates_for_news(self) -> None:
        candidates = build_section_candidates("https://example.org", "news")

        self.assertIn("https://example.org/news/", candidates)
        self.assertIn("https://example.org/novosti/", candidates)
        self.assertIn("https://example.org/press/news/", candidates)

    def test_resolve_section_handoff_url_keeps_seed_when_score_is_high(self) -> None:
        result = DiscoveryResult(
            status="project_page",
            confidence=0.6,
            source_url="https://example.org/source",
            project_page_url="https://example.org/news/project",
            section_type="news",
            section_hint="news",
            matched_title="Материалы общественных обсуждений",
            matched_snippet="Описание проекта",
        )

        with patch(
            "ovos_monitor.pipeline.regional_discovery.service.evaluate_route_candidate_page",
            return_value=(0.72, object()),
        ):
            handoff = resolve_section_handoff_url(session=object(), cfg=self.cfg, result=result)

        self.assertEqual(handoff, "https://example.org/news/project")

    def test_resolve_section_handoff_url_prefers_better_candidate(self) -> None:
        result = DiscoveryResult(
            status="project_page",
            confidence=0.6,
            source_url="https://example.org/source",
            project_page_url="https://example.org/news/project",
            section_type="news",
            section_hint="news",
            matched_title="Материалы общественных обсуждений",
            matched_snippet="Описание проекта",
        )

        def fake_score(*, candidate_url, **kwargs):
            if candidate_url == "https://example.org/news/project":
                return 0.2, None
            if candidate_url == "https://example.org/news/best-article":
                return 0.82, None
            return 0.3, None

        with patch(
            "ovos_monitor.pipeline.regional_discovery.service.evaluate_route_candidate_page",
            side_effect=fake_score,
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.service.extract_section_candidates_from_page",
            return_value=["https://example.org/news/best-article"],
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.service.prefer_snapshot_known_urls",
            side_effect=lambda cfg, urls: urls,
        ):
            handoff = resolve_section_handoff_url(session=object(), cfg=self.cfg, result=result)

        self.assertEqual(handoff, "https://example.org/news/best-article")


if __name__ == "__main__":
    unittest.main()
