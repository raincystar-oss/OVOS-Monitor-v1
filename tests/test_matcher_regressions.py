from __future__ import annotations

import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.regional_discovery.matcher import (
    MatchCandidate,
    build_customer_aliases,
    count_customer_alias_overlap,
    score_candidate,
)


class MatcherRegressionTests(unittest.TestCase):
    def test_build_customer_aliases_handles_short_and_full_company_forms(self) -> None:
        aliases = build_customer_aliases('ООО "ЮгБункерСервис-Кавказ"')

        self.assertIn("югбункерсервис-кавказ", aliases)
        self.assertIn("югбункерсервискавказ", aliases)
        self.assertIn("юбс", aliases)
        self.assertIn("юбс кавказ", aliases)
        self.assertIn("юбс-кавказ", aliases)

    def test_customer_alias_overlap_detects_abbreviation_match(self) -> None:
        overlap = count_customer_alias_overlap(
            'ООО "ЮгБункерСервис-Кавказ"',
            "Материалы общественных обсуждений по объекту ЮБС-Кавказ в порту Кавказ",
        )

        self.assertGreater(overlap, 0)

    def test_score_candidate_prefers_correct_customer_alias_over_foreign_company(self) -> None:
        project_title = (
            "Материалы общественных обсуждений по объекту перевалочного комплекса в морском порту Кавказ"
        )
        customer = 'ООО "ЮБС-Кавказ"'

        correct_candidate = MatchCandidate(
            title="ООО «ЮгБункерСервис-Кавказ». Материалы общественных обсуждений в порту Кавказ",
            url="https://example.org/correct",
            snippet="Морской порт Кавказ, объект общественных обсуждений, материалы проекта",
        )
        foreign_candidate = MatchCandidate(
            title="ООО «ВЕРП». Материалы общественных обсуждений в морском порту Кавказ",
            url="https://example.org/foreign",
            snippet="Похожие морские работы, общественные обсуждения, порт Кавказ",
        )

        correct_score = score_candidate(project_title, customer, correct_candidate)
        foreign_score = score_candidate(project_title, customer, foreign_candidate)

        self.assertGreater(correct_score, foreign_score)


if __name__ == "__main__":
    unittest.main()
