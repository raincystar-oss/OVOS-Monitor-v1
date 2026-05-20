from __future__ import annotations

import importlib.util
from pathlib import Path
import unittest


MODULE_PATH = Path(__file__).resolve().parents[1] / "tools" / "compare_m7_table_gold_sample.py"
SPEC = importlib.util.spec_from_file_location("compare_m7_table_gold_sample", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
compare_module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(compare_module)


class M7TableGoldCompareTests(unittest.TestCase):
    def test_compare_gold_sample_detects_rule_errors_and_accepts_matches(self) -> None:
        manual_rows = [
            {
                "announcement_id": 1,
                "fragment_id": 10,
                "table_topic_rule": "equipment_table",
                "table_use_mode_rule": "table_as_evidence",
                "manual_table_topic": "noise_table",
                "manual_table_use_mode": "table_noise",
                "manual_evidence_value": "noise",
            },
            {
                "announcement_id": 1,
                "fragment_id": 11,
                "table_topic_rule": "capacity_table",
                "table_use_mode_rule": "table_as_evidence",
                "manual_table_topic": "capacity_table",
                "manual_table_use_mode": "table_fact_extractable",
                "manual_evidence_value": "high",
                "manual_expected_facts": "Контейнеры 150 тыс. TEU/год",
            },
            {
                "announcement_id": 1,
                "fragment_id": 12,
                "table_topic_rule": "environmental_table",
                "table_use_mode_rule": "table_noise",
                "manual_table_topic": "environmental_table",
                "manual_table_use_mode": "table_noise",
                "manual_evidence_value": "noise",
            },
        ]
        rule_rows = [
            {"announcement_id": 1, "fragment_id": 10, "table_topic_rule": "equipment_table", "table_use_mode_rule": "table_as_evidence"},
            {"announcement_id": 1, "fragment_id": 11, "table_topic_rule": "capacity_table", "table_use_mode_rule": "table_as_evidence"},
            {"announcement_id": 1, "fragment_id": 12, "table_topic_rule": "environmental_table", "table_use_mode_rule": "table_noise"},
        ]
        summary, diffs, registry, accepted = compare_module.compare_gold_sample(manual_rows, rule_rows, [])

        self.assertEqual(summary[0]["reviewed_rows"], 3)
        issue_types = {row["issue_type"] for row in diffs}
        self.assertIn("rule_false_positive", issue_types)
        self.assertIn("missed_rule_fact", issue_types)
        self.assertIn("missed_fact_candidate", issue_types)
        self.assertEqual(len(accepted), 1)
        self.assertEqual(accepted[0]["fragment_id"], "12")
        self.assertTrue(registry)


if __name__ == "__main__":
    unittest.main()
