from __future__ import annotations

import importlib.util
from pathlib import Path
import unittest

import pandas as pd


MODULE_PATH = Path(__file__).resolve().parents[1] / "tools" / "export_m7_evidence_pack_review.py"
SPEC = importlib.util.spec_from_file_location("export_m7_evidence_pack_review", MODULE_PATH)
export_review = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
SPEC.loader.exec_module(export_review)


class EvidencePackEditorialReviewTests(unittest.TestCase):
    def review(self, topic: str, text: str) -> dict:
        row = pd.Series(
            {
                "topic_primary": topic,
                "fragment_role": "core_evidence",
                "document_role_rank": "primary",
                "fragment_chars": len(text),
                "fragment_text_preview": text,
                "fragment_text_full": text,
            }
        )
        return export_review.evaluate_evidence_row(row).to_dict()

    def test_excludes_auxiliary_capacity(self):
        result = self.review(
            "capacity",
            "Производительность компрессорной станции Q=4 м3/мин; рабочее давление в сети 0,6 МПа.",
        )
        self.assertEqual(result["review_action"], "exclude")

    def test_excludes_lrn_cargo_noise(self):
        result = self.review(
            "cargo",
            "План ЛРН содержит расчет достаточности сил для ликвидации максимального расчетного объема разлива нефти.",
        )
        self.assertEqual(result["review_action"], "exclude")

    def test_keeps_berth_characteristics(self):
        result = self.review(
            "berths",
            "Причал №30. Конструктивный тип сооружения - вертикальная стенка. Длина 230 м, ширина 20 м, отметка дна минус 5,60 м.",
        )
        self.assertEqual(result["review_action"], "keep")
        self.assertEqual(result["evidence_value"], "high")

    def test_keeps_terminal_equipment(self):
        result = self.review(
            "equipment",
            "Зерно нориями подается на ленточный конвейер и далее на судопогрузочную машину для отгрузки на судно.",
        )
        self.assertEqual(result["review_action"], "keep")


if __name__ == "__main__":
    unittest.main()
