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
from ovos_monitor.pipeline.regional_discovery.service import promote_notice_file_to_direct


class _FakeResponse:
    def raise_for_status(self) -> None:
        return None


class NoticePromotionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.base_result = DiscoveryResult(
            status="notice_file",
            confidence=0.4,
            source_type="region_registry",
            source_url="https://example.org/registry/entry",
            notice_file_url="https://example.org/files/notice.docx",
            matched_title="Материалы общественных обсуждений по объекту перевалочного терминала",
            matched_snippet="Материалы доступны по ссылке",
        )

    def test_promotes_notice_to_direct_materials_url(self) -> None:
        with patch(
            "ovos_monitor.pipeline.regional_discovery.service.fetch_url",
            return_value=_FakeResponse(),
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.service.extract_notice_text_from_response",
            return_value=(
                "Материалы доступны по ссылке https://disk.yandex.ru/i/P-KVZTHbh0KDCA"
            ),
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.service.extract_notice_hyperlinks_from_response",
            return_value=[],
        ):
            result = promote_notice_file_to_direct(
                session=object(),
                cfg=object(),
                result=self.base_result,
            )

        self.assertEqual(result.status, "direct")
        self.assertEqual(result.direct_materials_url, "https://disk.yandex.ru/i/P-KVZTHbh0KDCA")
        self.assertEqual(result.reason, "materials_url_extracted_from_notice_file")

    def test_promotes_notice_to_project_page_from_domain_like_url(self) -> None:
        result = DiscoveryResult(**self.base_result.__dict__)

        with patch(
            "ovos_monitor.pipeline.regional_discovery.service.fetch_url",
            return_value=_FakeResponse(),
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.service.extract_notice_text_from_response",
            return_value=(
                "Ознакомиться с объектом обсуждений можно по ссылке "
                "mpr.krasnodar.ru/department/public_service"
            ),
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.service.extract_notice_hyperlinks_from_response",
            return_value=[],
        ):
            promoted = promote_notice_file_to_direct(
                session=object(),
                cfg=object(),
                result=result,
            )

        self.assertEqual(promoted.status, "project_page")
        self.assertEqual(promoted.project_page_url, "https://mpr.krasnodar.ru/department/public_service")
        self.assertEqual(promoted.reason, "project_page_extracted_from_notice_file")

    def test_keeps_notice_file_when_no_urls_found(self) -> None:
        result = DiscoveryResult(**self.base_result.__dict__)

        with patch(
            "ovos_monitor.pipeline.regional_discovery.service.fetch_url",
            return_value=_FakeResponse(),
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.service.extract_notice_text_from_response",
            return_value="Уведомление без ссылок на материалы",
        ), patch(
            "ovos_monitor.pipeline.regional_discovery.service.extract_notice_hyperlinks_from_response",
            return_value=[],
        ):
            promoted = promote_notice_file_to_direct(
                session=object(),
                cfg=object(),
                result=result,
            )

        self.assertEqual(promoted.status, "notice_file")
        self.assertEqual(promoted.notice_file_url, "https://example.org/files/notice.docx")
        self.assertIsNone(promoted.direct_materials_url)
        self.assertIsNone(promoted.project_page_url)


if __name__ == "__main__":
    unittest.main()
