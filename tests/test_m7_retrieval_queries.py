from __future__ import annotations

import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.m7_retrieval import ANSWER_TOPICS, CARD_FIELDS
from ovos_monitor.pipeline.m7_retrieval_queries import load_retrieval_query_config


class M7RetrievalQueryConfigTests(unittest.TestCase):
    def test_default_query_config_covers_card_fields_and_answer_topics(self) -> None:
        cfg = load_retrieval_query_config(ROOT / "config" / "m7_v2_retrieval_queries.yaml")

        self.assertEqual(cfg.version, "m7_v2_retrieval_queries_v1")
        for field_name in CARD_FIELDS:
            self.assertIn(field_name, cfg.card_fields)
            self.assertGreaterEqual(len(cfg.card_fields[field_name].queries), 1)

        for topic_name in ANSWER_TOPICS:
            self.assertIn(topic_name, cfg.answer_topics)
            self.assertGreaterEqual(len(cfg.answer_topics[topic_name].queries), 1)

    def test_query_ids_are_unique_inside_each_spec(self) -> None:
        cfg = load_retrieval_query_config(ROOT / "config" / "m7_v2_retrieval_queries.yaml")

        for spec in [*cfg.card_fields.values(), *cfg.answer_topics.values()]:
            ids = [query.id for query in spec.queries]
            self.assertEqual(len(ids), len(set(ids)), spec.name)
            for query in spec.queries:
                self.assertTrue(query.text.strip(), query.id)

    def test_enums_include_agreed_values(self) -> None:
        cfg = load_retrieval_query_config(ROOT / "config" / "m7_v2_retrieval_queries.yaml")

        object_types = {item["value"] for item in cfg.card_fields["object_type"].enum_values}
        self.assertIn("terminal_complex", object_types)
        self.assertIn("berth", object_types)
        self.assertIn("port_wide_infrastructure", object_types)
        self.assertIn("bunkering_or_ship_supply", object_types)
        self.assertNotIn("emergency_response_system", object_types)

        work_types = {item["value"] for item in cfg.card_fields["work_type"].enum_values}
        self.assertIn("current_activity", work_types)
        self.assertIn("capacity_expansion", work_types)


if __name__ == "__main__":
    unittest.main()
