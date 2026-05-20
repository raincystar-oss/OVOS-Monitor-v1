from __future__ import annotations

import sys
from pathlib import Path
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.regional_discovery.models import DiscoveryResult
from ovos_monitor.pipeline.regional_discovery.service import promote_project_page_to_direct


class _FakeResponse:
    def __init__(self, text: str = "<html><body></body></html>", url: str | None = None) -> None:
        self.text = text
        self.url = url or ""
        self.status_code = 200
        self.encoding = "utf-8"
        self.apparent_encoding = "utf-8"

    def raise_for_status(self) -> None:
        return None


class ProjectPagePromotionTests(unittest.TestCase):
    def test_promotes_file_like_project_page_directly(self) -> None:
        result = DiscoveryResult(
            status="project_page",
            confidence=0.4,
            source_type="region_registry",
            source_url="https://example.org/registry/entry",
            project_page_url="https://example.org/files/materials_ovos.pdf",
            matched_title="Материалы ОВОС",
            matched_snippet="Прямой PDF-файл",
        )

        promoted = promote_project_page_to_direct(
            session=object(),
            cfg=object(),
            result=result,
        )

        self.assertEqual(promoted.status, "direct_single")
        self.assertEqual(promoted.direct_materials_url, "https://example.org/files/materials_ovos.pdf")
        self.assertEqual(promoted.reason, "file_like_project_page_url_promoted_to_direct")

    def test_promotes_public_share_page_when_archive_is_found(self) -> None:
        result = DiscoveryResult(
            status="project_page",
            confidence=0.4,
            source_type="region_registry",
            source_url="https://example.org/registry/entry",
            project_page_url="https://server.ecosky.org/sharing/abc123",
            matched_title="Материалы общественных обсуждений",
            matched_snippet="Папка с материалами",
        )

        with patch(
            "ovos_monitor.pipeline.regional_discovery.service.resolve_section_handoff_url",
            return_value="https://server.ecosky.org/sharing/abc123",
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.service.fetch_url",
            return_value=_FakeResponse(
                text="<html><body><input id='initial-state-files_sharing-sharingToken' value='IjEyMyI=' /></body></html>",
                url="https://server.ecosky.org/sharing/abc123",
            ),
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.service.extract_public_share_archive_url",
            return_value="https://server.ecosky.org/public.php/dav/files/123/?accept=zip",
        ):
            promoted = promote_project_page_to_direct(
                session=object(),
                cfg=object(),
                result=result,
            )

        self.assertEqual(promoted.status, "direct_single")
        self.assertEqual(
            promoted.direct_materials_url,
            "https://server.ecosky.org/public.php/dav/files/123/?accept=zip",
        )

    def test_keeps_project_page_when_only_weak_file_candidate_exists(self) -> None:
        result = DiscoveryResult(
            status="project_page",
            confidence=0.4,
            source_type="region_registry",
            source_url="https://example.org/files/source.xls",
            project_page_url="https://example.org/files/chain.xls",
            matched_title="Материалы общественных обсуждений",
            matched_snippet="Слабый file-like candidate",
        )

        promoted = promote_project_page_to_direct(
            session=object(),
            cfg=object(),
            result=result,
        )

        self.assertEqual(promoted.status, "project_page")
        self.assertIsNone(promoted.direct_materials_url)
        self.assertEqual(promoted.reason, "weak_file_candidate_kept_search_stopped")


if __name__ == "__main__":
    unittest.main()
