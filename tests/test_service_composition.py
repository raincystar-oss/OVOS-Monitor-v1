from __future__ import annotations

import sys
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import requests

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.regional_discovery.models import DiscoveryResult, ProjectContext, RegionProfile
from ovos_monitor.pipeline.regional_discovery.service import (
    resolve_materials_entrypoint,
    resolve_materials_via_region,
)


class _StubResolver:
    def __init__(self, result: DiscoveryResult | None = None, exc: Exception | None = None) -> None:
        self.result = result
        self.exc = exc

    def resolve(self, session, cfg, profile, project):
        if self.exc is not None:
            raise self.exc
        return self.result


class ServiceCompositionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = AppConfig()
        self.project = ProjectContext(
            announcement_id=1421,
            title="Материалы общественных обсуждений по объекту перевалочного комплекса",
            region="Краснодарский край",
            customer='ООО "ЮБС-Кавказ"',
            post_url="https://o-v-o-s.ru/23/38527",
            published_at="2025-10-16",
        )

    def test_resolve_materials_via_region_promotes_notice_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            profiles_path = Path(tmpdir) / "region_profiles.yaml"
            profiles_path.write_text("regions: {}\n", encoding="utf-8")
            profile = RegionProfile(
                region_name="краснодарский край",
                resolver="notice_file_list",
                start_urls=["https://example.org/registry"],
                raw={},
            )
            initial_result = DiscoveryResult(
                status="notice_file",
                confidence=0.5,
                source_url="https://example.org/registry/entry",
                notice_file_url="https://example.org/files/notice.docx",
                matched_title="Уведомление",
            )
            promoted_result = DiscoveryResult(
                status="direct",
                confidence=0.9,
                source_url="https://example.org/registry/entry",
                direct_materials_url="https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
                matched_title="Уведомление",
            )

            with patch(
                "ovos_monitor.pipeline.regional_discovery.service.resolve_profiles_path",
                return_value=profiles_path,
            ), patch(
                "ovos_monitor.pipeline.regional_discovery.service.load_region_profiles",
                return_value={"краснодарский край": profile},
            ), patch.dict(
                "ovos_monitor.pipeline.regional_discovery.service.RESOLVERS",
                {"notice_file_list": _StubResolver(result=initial_result)},
                clear=False,
            ), patch(
                "ovos_monitor.pipeline.regional_discovery.service.promote_notice_file_to_direct",
                return_value=promoted_result,
            ):
                result = resolve_materials_via_region(session=object(), cfg=self.cfg, project=self.project)

        self.assertEqual(result.status, "direct")
        self.assertEqual(result.direct_materials_url, "https://disk.yandex.ru/i/P-KVZTHbh0KDCA")

    def test_resolve_materials_via_region_classifies_resolver_exception(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            profiles_path = Path(tmpdir) / "region_profiles.yaml"
            profiles_path.write_text("regions: {}\n", encoding="utf-8")
            profile = RegionProfile(
                region_name="краснодарский край",
                resolver="registry_detail_pages",
                start_urls=["https://example.org/registry"],
                raw={},
            )

            with patch(
                "ovos_monitor.pipeline.regional_discovery.service.resolve_profiles_path",
                return_value=profiles_path,
            ), patch(
                "ovos_monitor.pipeline.regional_discovery.service.load_region_profiles",
                return_value={"краснодарский край": profile},
            ), patch.dict(
                "ovos_monitor.pipeline.regional_discovery.service.RESOLVERS",
                {"registry_detail_pages": _StubResolver(exc=requests.exceptions.ConnectTimeout("timeout"))},
                clear=False,
            ):
                result = resolve_materials_via_region(session=object(), cfg=self.cfg, project=self.project)

        self.assertEqual(result.status, "none")
        self.assertEqual(result.reason, "resolver_error:timeout:registry_detail_pages")

    def test_resolve_materials_entrypoint_keeps_direct_file(self) -> None:
        result = resolve_materials_entrypoint(
            session=object(),
            cfg=self.cfg,
            project=self.project,
            entrypoint_url="https://example.org/files/materials_ovos.pdf",
        )

        self.assertEqual(result.status, "direct_single")
        self.assertEqual(result.direct_materials_url, "https://example.org/files/materials_ovos.pdf")

    def test_resolve_materials_entrypoint_promotes_notice_artifact(self) -> None:
        promoted_result = DiscoveryResult(
            status="project_page",
            confidence=0.8,
            source_url="https://example.org/files/uvedomlenie.docx",
            project_page_url="https://mpr.krasnodar.ru/department/public_service",
            reason="project_page_extracted_from_notice_file",
        )

        with patch(
            "ovos_monitor.pipeline.regional_discovery.service.promote_notice_file_to_direct",
            return_value=promoted_result,
        ):
            result = resolve_materials_entrypoint(
                session=object(),
                cfg=self.cfg,
                project=self.project,
                entrypoint_url="https://example.org/files/uvedomlenie.docx",
            )

        self.assertEqual(result.status, "project_page")
        self.assertEqual(result.project_page_url, "https://mpr.krasnodar.ru/department/public_service")

    def test_resolve_materials_entrypoint_promotes_project_page(self) -> None:
        promoted_result = DiscoveryResult(
            status="direct_single",
            confidence=0.85,
            source_url="https://example.org/news/project",
            direct_materials_url="https://disk.360.yandex.ru/d/correct-materials",
            reason="file_like_project_page_url_promoted_to_direct",
        )

        with patch(
            "ovos_monitor.pipeline.regional_discovery.service.promote_project_page_to_direct",
            return_value=promoted_result,
        ):
            result = resolve_materials_entrypoint(
                session=object(),
                cfg=self.cfg,
                project=self.project,
                entrypoint_url="https://example.org/news/project",
            )

        self.assertEqual(result.status, "direct_single")
        self.assertEqual(result.direct_materials_url, "https://disk.360.yandex.ru/d/correct-materials")


if __name__ == "__main__":
    unittest.main()
