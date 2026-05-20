from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from tests.test_m7_v2_pipeline import M7V2PipelineTests
from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.m7_quality_gate import build_m7_v2_quality_report, export_m7_v2_quality_report
from ovos_monitor.pipeline.m7_v2_pipeline import run_m7_v2_pipeline


class M7QualityGateTests(M7V2PipelineTests):
    def test_quality_report_marks_structural_pass_after_v2_build(self) -> None:
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = True

        def fake_caller(cfg, messages, timeout):
            field = messages[-1]["content"].split("Поле или тема: ", 1)[1].split("\n", 1)[0]
            if field == "customer":
                values = [{"value": "ООО «РПК НОРД»", "source_id": "src_1", "quote": "Заказчик: ООО «РПК НОРД».", "confidence": "high"}]
            else:
                values = []
            return json.dumps({"field": field, "values": values}, ensure_ascii=False)

        run_m7_v2_pipeline(self.conn, cfg, announcement_ids=[1], model_caller=fake_caller)
        report = build_m7_v2_quality_report(self.conn, announcement_ids=[1])

        self.assertEqual(report["cases_total"], 1)
        self.assertEqual(report["project_cards_v2_total"], 1)
        self.assertEqual(report["answer_evidence_packs_total"], 1)
        self.assertIn(report["structural_gate_status"], {"structural_pass", "needs_build_no_answer_packs"})

    def test_exports_quality_report_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "quality.json"
            export_m7_v2_quality_report(self.conn, output, announcement_ids=[1])
            payload = json.loads(output.read_text(encoding="utf-8"))

        self.assertEqual(payload["cases_total"], 1)
        self.assertIn("structural_gate_status", payload)

    def test_rejected_llm_candidate_does_not_fail_structural_gate(self) -> None:
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = True

        def fake_caller(cfg, messages, timeout):
            content = messages[-1]["content"]
            if "РџРѕР»Рµ РєР°СЂС‚РѕС‡РєРё: " in content:
                field = content.split("РџРѕР»Рµ РєР°СЂС‚РѕС‡РєРё: ", 1)[1].split("\n", 1)[0]
            else:
                field = content.split("РўРµРјР° evidence pack: ", 1)[1].split("\n", 1)[0]
            values = []
            if field == "customer":
                values = [
                    {
                        "value": "РћРћРћ В«Р РџРљ РќРћР Р”В»",
                        "source_id": "src_1",
                        "quote": "Р—Р°РєР°Р·С‡РёРє: РћРћРћ В«Р РџРљ РќРћР Р”В».",
                        "confidence": "high",
                    }
                ]
            return json.dumps({"field": field, "values": values}, ensure_ascii=False)

        run_m7_v2_pipeline(self.conn, cfg, announcement_ids=[1], model_caller=fake_caller)
        self.conn.execute(
            """
            INSERT INTO validation_errors (
                announcement_id, source_id, field, error_type, error_message,
                payload_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                1,
                "src_1",
                "technology",
                "quote_not_found_in_source",
                "quote_not_found_in_source",
                json.dumps({"quote": "quote that is not in source"}, ensure_ascii=False),
                "2026-05-12T00:00:00+00:00",
            ),
        )
        report = build_m7_v2_quality_report(self.conn, announcement_ids=[1])

        self.assertGreater(report["validation_rejections_total"], 0)
        self.assertGreater(report["validation_rejection_fatal_like_total"], 0)
        self.assertEqual(report["fatal_validation_errors_total"], 0)
        self.assertEqual(report["structural_gate_status"], "structural_pass")


if __name__ == "__main__":
    unittest.main()
