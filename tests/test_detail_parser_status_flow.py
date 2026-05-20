from __future__ import annotations

import sys
from pathlib import Path
import unittest
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.detail_parser import (
    MaterialsCandidate,
    ParsedDetails,
    apply_llm_materials_suggestion,
    apply_materials_candidates,
    parse_detail_page,
    promote_strong_materials_candidate,
    reconcile_materials_discovery_status,
)
from ovos_monitor.pipeline.regional_discovery.models import DiscoveryResult


class _FakeSessionResponse:
    def __init__(self, status_code: int) -> None:
        self.status_code = status_code

    def close(self) -> None:
        return None


class _FakeSession:
    def __init__(self, status_code: int = 200, exc: Exception | None = None) -> None:
        self._status_code = status_code
        self._exc = exc

    def get(self, url, timeout=None, allow_redirects=True, stream=True):
        if self._exc is not None:
            raise self._exc
        return _FakeSessionResponse(self._status_code)


class DetailParserStatusFlowTests(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = AppConfig()

    def test_apply_materials_candidates_fills_slots_and_sets_found_candidates(self) -> None:
        parsed = ParsedDetails()
        candidates = [
            MaterialsCandidate(
                url="https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
                confidence=0.91,
                source="weak_entrypoint_page_followup",
                reason="candidate-1",
            ),
            MaterialsCandidate(
                url="https://disk.360.yandex.ru/d/XbjXzjQEyBQ9Lw",
                confidence=0.83,
                source="regional",
                reason="candidate-2",
            ),
        ]

        apply_materials_candidates(parsed, candidates, max_candidates=3)

        self.assertEqual(parsed.materials_url_candidate_1, "https://disk.yandex.ru/i/P-KVZTHbh0KDCA")
        self.assertEqual(parsed.materials_url_candidate_2, "https://disk.360.yandex.ru/d/XbjXzjQEyBQ9Lw")
        self.assertEqual(parsed.materials_candidate_source_1, "weak_entrypoint_page_followup")
        self.assertEqual(parsed.materials_discovery_status, "found_candidates")

    def test_promote_strong_materials_candidate_confirms_only_high_confidence_delivery(self) -> None:
        parsed = ParsedDetails()
        candidates = [
            MaterialsCandidate(
                url="https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
                confidence=0.88,
                source="weak_entrypoint_page_followup",
                reason="strong",
            )
        ]

        promote_strong_materials_candidate(parsed, candidates)

        self.assertEqual(parsed.materials_url, "https://disk.yandex.ru/i/P-KVZTHbh0KDCA")
        self.assertEqual(parsed.materials_discovery_status, "confirmed")

    def test_apply_llm_materials_suggestion_accepts_valid_share_url(self) -> None:
        parsed = ParsedDetails()
        suggestion = SimpleNamespace(
            best_materials_url="https://disk.yandex.ru/i/P-KVZTHbh0KDCA",
            confidence=0.84,
            reason="llm-best-candidate",
        )

        applied = apply_llm_materials_suggestion(
            parsed,
            suggestion,
            page_url="https://o-v-o-s.ru/23/38527",
            session=_FakeSession(status_code=200),
            cfg=self.cfg,
        )

        self.assertTrue(applied)
        self.assertEqual(parsed.materials_url, "https://disk.yandex.ru/i/P-KVZTHbh0KDCA")
        self.assertEqual(parsed.materials_discovery_status, "llm_confirmed")
        self.assertEqual(parsed.materials_candidate_source_1, "llm_fallback")

    def test_apply_llm_materials_suggestion_rejects_generic_page(self) -> None:
        parsed = ParsedDetails()
        suggestion = SimpleNamespace(
            best_materials_url="https://o-v-o-s.ru/region/51",
            confidence=0.95,
            reason="bad-llm-candidate",
        )

        applied = apply_llm_materials_suggestion(
            parsed,
            suggestion,
            page_url="https://o-v-o-s.ru/51/37953",
            session=_FakeSession(status_code=200),
            cfg=self.cfg,
        )

        self.assertFalse(applied)
        self.assertIsNone(parsed.materials_url)

    def test_reconcile_materials_discovery_status_demotes_stale_confirmed_to_project_page_only(self) -> None:
        parsed = ParsedDetails()
        parsed.materials_discovery_status = "confirmed"

        reconcile_materials_discovery_status(
            parsed=parsed,
            materials_result=DiscoveryResult(status="project_page", project_page_url="https://example.org/news/project"),
            candidates=[],
        )

        self.assertEqual(parsed.materials_discovery_status, "project_page_only")

    def test_reconcile_materials_discovery_status_keeps_notice_file_only(self) -> None:
        parsed = ParsedDetails()

        reconcile_materials_discovery_status(
            parsed=parsed,
            materials_result=DiscoveryResult(status="notice_file", notice_file_url="https://example.org/files/notice.docx"),
            candidates=[],
        )

        self.assertEqual(parsed.materials_discovery_status, "notice_file_only")

    def test_parse_detail_page_extracts_core_fields_from_simple_html(self) -> None:
        html = """
        <html><body>
          <table>
            <tr>
              <td>Заказчик:</td>
              <td>ООО «ЮгБункерСервис-Кавказ»</td>
            </tr>
            <tr>
              <td>Наименование деятельности:</td>
              <td>Строительство перевалочного комплекса в морском порту</td>
            </tr>
            <tr>
              <td>Дата открытия доступа:</td>
              <td>16.10.2025</td>
            </tr>
          </table>
          <p>Материалы доступны по ссылке https://disk.yandex.ru/i/P-KVZTHbh0KDCA</p>
        </body></html>
        """

        parsed = parse_detail_page(html, "https://o-v-o-s.ru/23/38527")

        self.assertEqual(parsed.customer_details, "ООО «ЮгБункерСервис-Кавказ»")
        self.assertEqual(parsed.activity_name, "Строительство перевалочного комплекса в морском порту")
        self.assertEqual(parsed.materials_url, "https://disk.yandex.ru/i/P-KVZTHbh0KDCA")
        self.assertEqual(parsed.materials_discovery_status, "confirmed")


if __name__ == "__main__":
    unittest.main()
