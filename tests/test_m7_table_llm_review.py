from __future__ import annotations

import json
import unittest

from ovos_monitor.pipeline.m7_table_llm_review import (
    TableLlmReviewConfig,
    parse_llm_json_object,
    review_table_rows_with_llm,
    should_send_table_to_llm,
    validate_table_llm_payload,
)


class M7TableLlmReviewTests(unittest.TestCase):
    def test_should_skip_obvious_environmental_table(self) -> None:
        row = {
            "table_topic_rule": "environmental_table",
            "table_use_mode_rule": "table_noise",
            "table_topic_confidence": "high",
            "fragment_text_full": "Код ФККО Класс опасности Количество отходов т/год",
        }
        selected, reason = should_send_table_to_llm(row)
        self.assertFalse(selected)
        self.assertEqual(reason, "obvious_noise_or_low_value")

    def test_should_skip_engineering_normative_table(self) -> None:
        row = {
            "table_topic_rule": "berth_characteristics_table",
            "table_use_mode_rule": "table_as_evidence",
            "table_topic_confidence": "medium",
            "current_evidence_action": "exclude",
            "section_heading": "Основные проектные решения",
            "fragment_text_full": "Нормативная сейсмичность площадки 8 баллов. Ветровые нагрузки. Снеговые нагрузки.",
        }
        selected, reason = should_send_table_to_llm(row)
        self.assertFalse(selected)
        self.assertIn(reason, {"current_review_excludes_low_value_table", "engineering_normative_table_skipped"})

    def test_should_skip_auxiliary_consumption_table(self) -> None:
        row = {
            "table_topic_rule": "equipment_table",
            "table_use_mode_rule": "table_noise",
            "table_topic_confidence": "medium",
            "fragment_text_full": "Максимальный расход топлива технологическим оборудованием 5640 литров в сутки. Заправка оборудования.",
        }
        selected, reason = should_send_table_to_llm(row)
        self.assertFalse(selected)
        self.assertEqual(reason, "auxiliary_consumption_table_skipped")

    def test_should_skip_excluded_review_rows_before_llm(self) -> None:
        row = {
            "table_topic_rule": "noise_table",
            "table_use_mode_rule": "table_noise",
            "table_topic_confidence": "high",
            "current_evidence_action": "exclude",
            "fragment_text_full": "Причал упоминается в общих правилах стоянки судов.",
        }
        selected, reason = should_send_table_to_llm(row)
        self.assertFalse(selected)
        self.assertEqual(reason, "current_review_excludes_low_value_table")

    def test_should_send_unknown_table_to_llm(self) -> None:
        row = {
            "table_topic_rule": "unknown_table",
            "table_use_mode_rule": "table_as_evidence",
            "table_topic_confidence": "low",
            "fragment_text_full": "Показатель Значение 1 2 3",
        }
        selected, reason = should_send_table_to_llm(row)
        self.assertTrue(selected)
        self.assertEqual(reason, "low_confidence_or_unknown_topic")

    def test_validate_payload_drops_facts_without_source_text_or_allowed_type(self) -> None:
        payload = {
            "table_topic_llm": "capacity_table",
            "table_use_mode_llm": "table_fact_extractable",
            "evidence_value_llm": "high",
            "brief_extractive": "Грузооборот контейнеров 150 тыс. TEU/год.",
            "candidate_facts": [
                {
                    "fact_type": "container_capacity",
                    "object": "терминал",
                    "parameter": "грузооборот",
                    "value": "150",
                    "unit": "тыс. TEU/год",
                    "cargo": "контейнеры",
                    "confidence": "high",
                    "source_text": "Контейнеры - 150 тыс. TEU/год",
                },
                {
                    "fact_type": "invented_type",
                    "value": "10",
                    "unit": "т",
                    "source_text": "10 т",
                },
                {
                    "fact_type": "cargo_capacity",
                    "value": "10",
                    "unit": "т",
                },
            ],
        }
        result = validate_table_llm_payload(payload)
        facts = json.loads(result["candidate_facts_json"])
        self.assertEqual(result["candidate_fact_count"], 1)
        self.assertEqual(facts[0]["fact_type"], "container_capacity")

    def test_parse_json_finds_object_inside_non_json_text(self) -> None:
        payload = parse_llm_json_object('thinking...\n{"table_topic_llm":"unknown_table"}\n')
        self.assertEqual(payload["table_topic_llm"], "unknown_table")

    def test_review_rows_uses_generator_and_logs_result(self) -> None:
        row = {
            "announcement_id": 670,
            "fragment_id": 56701,
            "table_topic_rule": "unknown_table",
            "table_use_mode_rule": "table_as_evidence",
            "table_topic_confidence": "low",
            "fragment_text_full": "Грузооборот: Контейнеры - 150 тыс. TEU/год",
        }

        def fake_generate(_cfg: TableLlmReviewConfig, _prompt: str) -> str:
            return json.dumps(
                {
                    "table_topic_llm": "capacity_table",
                    "table_use_mode_llm": "table_fact_extractable",
                    "evidence_value_llm": "high",
                    "brief_extractive": "Контейнеры - 150 тыс. TEU/год",
                    "candidate_facts": [
                        {
                            "fact_type": "container_capacity",
                            "value": "150",
                            "unit": "тыс. TEU/год",
                            "source_text": "Контейнеры - 150 тыс. TEU/год",
                        }
                    ],
                    "uncertainty_reason": "",
                    "llm_disagrees_with_rules": True,
                },
                ensure_ascii=False,
            )

        results, logs = review_table_rows_with_llm(
            [row],
            TableLlmReviewConfig(max_calls=1),
            generate=fake_generate,
        )
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["table_topic_llm"], "capacity_table")
        self.assertEqual(results[0]["candidate_fact_count"], 0)
        self.assertEqual(logs[0]["llm_status"], "ok")

    def test_review_rows_keeps_facts_only_in_fact_mode(self) -> None:
        row = {
            "announcement_id": 670,
            "fragment_id": 56701,
            "table_topic_rule": "capacity_table",
            "table_use_mode_rule": "table_fact_extractable",
            "table_topic_confidence": "medium",
            "fragment_text_full": "Грузооборот: Контейнеры - 150 тыс. TEU/год",
        }

        def fake_generate(_cfg: TableLlmReviewConfig, _prompt: str) -> str:
            return json.dumps(
                {
                    "table_topic_llm": "capacity_table",
                    "table_use_mode_llm": "table_fact_extractable",
                    "evidence_value_llm": "high",
                    "brief_extractive": "Контейнеры - 150 тыс. TEU/год",
                    "candidate_facts": [
                        {
                            "fact_type": "container_capacity",
                            "value": "150",
                            "unit": "тыс. TEU/год",
                            "source_text": "Контейнеры - 150 тыс. TEU/год",
                        }
                    ],
                },
                ensure_ascii=False,
            )

        results, _logs = review_table_rows_with_llm(
            [row],
            TableLlmReviewConfig(max_calls=1, mode="facts"),
            generate=fake_generate,
        )
        self.assertEqual(results[0]["candidate_fact_count"], 1)


if __name__ == "__main__":
    unittest.main()
