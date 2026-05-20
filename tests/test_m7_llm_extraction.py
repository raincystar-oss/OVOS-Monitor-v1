from __future__ import annotations

import json
import os
import sqlite3
import sys
from pathlib import Path
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.m7_llm_extraction import (
    build_extraction_request,
    build_prompt_messages,
    call_ollama_json,
    call_openai_compatible_json,
    cfg_for_extraction_scope,
    extract_with_llm,
    warmup_llm_extraction,
)
from ovos_monitor.pipeline.m7_retrieval import RetrievalCandidate


class M7LlmExtractionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "test", "https://example.test/1", "Project", "now", "now"),
        )
        self.conn.commit()
        self.cfg = AppConfig()
        self.candidates = [
            RetrievalCandidate(
                announcement_id=1,
                source_id="src_1",
                field_or_topic="customer",
                retrieval_kind="card_field",
                score=2.0,
                score_details={"query_id": "customer_owner", "query_text": "кто заказчик", "vector_score": 0.8, "rerank_score": 1.2},
                document_text_id=20,
                file_id=10,
                file_name="doc.pdf",
                document_type="pz",
                document_role_rank="primary",
                document_set_type="project_documentation",
                section_path="1.1 Сведения о заказчике",
                chunk_index=0,
                chunk_kind="text_block",
                topic_hint="customer",
                text_quality_flags=[],
                text="Заказчик: ООО «РПК НОРД».",
            )
        ]

    def tearDown(self) -> None:
        self.conn.close()

    def test_disabled_extraction_is_not_cached(self) -> None:
        first = extract_with_llm(
            self.conn,
            self.cfg,
            announcement_id=1,
            cache_scope="card_field",
            field_or_topic="customer",
            candidates=self.candidates,
        )
        second = extract_with_llm(
            self.conn,
            self.cfg,
            announcement_id=1,
            cache_scope="card_field",
            field_or_topic="customer",
            candidates=self.candidates,
        )

        self.assertEqual(first.response_status, "disabled")
        self.assertEqual(second.response_status, "disabled")
        self.assertFalse(second.from_cache)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM llm_extraction_cache").fetchone()[0], 0)

    def test_disabled_result_does_not_block_later_enabled_extraction(self) -> None:
        disabled = extract_with_llm(
            self.conn,
            self.cfg,
            announcement_id=1,
            cache_scope="card_field",
            field_or_topic="customer",
            candidates=self.candidates,
        )
        self.assertEqual(disabled.response_status, "disabled")

        self.cfg.m7_llm_extraction.enabled = True

        def fake_caller(cfg, messages, timeout):
            return json.dumps(
                {
                    "field": "customer",
                    "values": [
                        {
                            "value": "РћРћРћ В«Р РџРљ РќРћР Р”В»",
                            "source_id": "src_1",
                            "quote": "Р—Р°РєР°Р·С‡РёРє: РћРћРћ В«Р РџРљ РќРћР Р”В».",
                            "confidence": "high",
                        }
                    ],
                },
                ensure_ascii=False,
            )

        enabled = extract_with_llm(
            self.conn,
            self.cfg,
            announcement_id=1,
            cache_scope="card_field",
            field_or_topic="customer",
            candidates=self.candidates,
            model_caller=fake_caller,
        )

        self.assertEqual(enabled.response_status, "ok")
        self.assertFalse(enabled.from_cache)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM llm_extraction_cache").fetchone()[0], 1)

    def test_invalid_json_retries_and_stores_valid_response(self) -> None:
        self.cfg.m7_llm_extraction.enabled = True
        calls = {"count": 0}

        def fake_caller(cfg, messages, timeout):
            calls["count"] += 1
            if calls["count"] == 1:
                return "not json"
            return json.dumps(
                {
                    "field": "customer",
                    "values": [
                        {
                            "value": "ООО «РПК НОРД»",
                            "source_id": "src_1",
                            "quote": "Заказчик: ООО «РПК НОРД».",
                            "confidence": "high",
                        }
                    ],
                },
                ensure_ascii=False,
            )

        result = extract_with_llm(
            self.conn,
            self.cfg,
            announcement_id=1,
            cache_scope="card_field",
            field_or_topic="customer",
            candidates=self.candidates,
            model_caller=fake_caller,
        )

        self.assertEqual(result.response_status, "ok")
        self.assertEqual(calls["count"], 2)
        self.assertEqual(result.response_json["values"][0]["value"], "ООО «РПК НОРД»")

    def test_retry_prompt_adds_strict_json_instruction(self) -> None:
        self.cfg.m7_llm_extraction.enabled = True
        self.cfg.m7_llm_extraction.max_retries = 1
        calls: list[str] = []

        def fake_caller(cfg, messages, timeout):
            calls.append(messages[-1]["content"])
            if len(calls) == 1:
                return "not json"
            return json.dumps({"field": "customer", "values": []}, ensure_ascii=False)

        result = extract_with_llm(
            self.conn,
            self.cfg,
            announcement_id=1,
            cache_scope="card_field",
            field_or_topic="customer",
            candidates=self.candidates,
            model_caller=fake_caller,
        )

        self.assertEqual(result.response_status, "ok")
        self.assertEqual(len(calls), 2)
        self.assertIn("Return only valid JSON", calls[1])

    def test_scope_specific_output_tokens_are_passed_to_model_and_cache_hash(self) -> None:
        self.cfg.m7_llm_extraction.enabled = True
        self.cfg.m7_llm_extraction.card_max_output_tokens = 333
        self.cfg.m7_llm_extraction.answer_max_output_tokens = 777
        seen: list[int] = []

        def fake_caller(cfg, messages, timeout):
            seen.append(cfg.m7_llm_extraction.max_output_tokens)
            return json.dumps({"field": "technology", "values": []}, ensure_ascii=False)

        result = extract_with_llm(
            self.conn,
            self.cfg,
            announcement_id=1,
            cache_scope="answer_topic",
            field_or_topic="technology",
            candidates=self.candidates,
            model_caller=fake_caller,
        )

        self.assertEqual(result.response_status, "ok")
        self.assertEqual(seen, [777])
        request_json = json.loads(
            self.conn.execute("SELECT request_json FROM llm_extraction_cache").fetchone()["request_json"]
        )
        self.assertEqual(request_json["llm_options"]["max_output_tokens"], 777)

    def test_cfg_for_extraction_scope_uses_card_limit(self) -> None:
        self.cfg.m7_llm_extraction.max_output_tokens = 512
        self.cfg.m7_llm_extraction.card_max_output_tokens = 384
        scoped = cfg_for_extraction_scope(self.cfg, "card_field")
        self.assertEqual(scoped.m7_llm_extraction.max_output_tokens, 384)
        self.assertEqual(self.cfg.m7_llm_extraction.max_output_tokens, 512)

    def test_warmup_uses_small_json_probe(self) -> None:
        self.cfg.m7_llm_extraction.enabled = True
        seen = {"called": False}

        def fake_caller(cfg, messages, timeout):
            seen["called"] = True
            self.assertLessEqual(timeout, self.cfg.m7_llm_extraction.warmup_timeout_sec)
            self.assertIn('"ok"', messages[-1]["content"])
            return '{"ok": true}'

        result = warmup_llm_extraction(self.cfg, model_caller=fake_caller)

        self.assertTrue(result.ok)
        self.assertEqual(result.status, "ok")
        self.assertTrue(seen["called"])

    def test_answer_topic_accepts_and_normalizes_field_alias(self) -> None:
        self.cfg.m7_llm_extraction.enabled = True

        def fake_caller(cfg, messages, timeout):
            return json.dumps(
                {
                    "field": "wrong_topic_label",
                    "values": [
                        {
                            "value": "rail evidence",
                            "source_id": "src_1",
                            "quote": "Р—Р°РєР°Р·С‡РёРє: РћРћРћ В«Р РџРљ РќРћР Р”В».",
                            "confidence": "high",
                        }
                    ],
                },
                ensure_ascii=False,
            )

        result = extract_with_llm(
            self.conn,
            self.cfg,
            announcement_id=1,
            cache_scope="answer_topic",
            field_or_topic="rail",
            candidates=self.candidates,
            model_caller=fake_caller,
        )

        self.assertEqual(result.response_status, "ok")
        self.assertEqual(result.response_json["field"], "rail")

    def test_basic_validation_accepts_context_source_ids(self) -> None:
        self.cfg.m7_llm_extraction.enabled = True
        candidate = self.candidates[0]
        candidate.context_source_ids = ["src_1", "src_neighbor"]

        def fake_caller(cfg, messages, timeout):
            return json.dumps(
                {
                    "field": "technology",
                    "values": [
                        {
                            "value": "описание технологии",
                            "source_id": "src_neighbor",
                            "quote": "описание технологии",
                            "confidence": "medium",
                        }
                    ],
                },
                ensure_ascii=False,
            )

        result = extract_with_llm(
            self.conn,
            self.cfg,
            announcement_id=1,
            cache_scope="answer_topic",
            field_or_topic="technology",
            candidates=[candidate],
            model_caller=fake_caller,
        )

        self.assertEqual(result.response_status, "ok")

    def test_basic_validation_recovers_unique_truncated_source_id(self) -> None:
        self.cfg.m7_llm_extraction.enabled = True
        candidate = self.candidates[0]
        candidate.source_id = "src_local_v3_controlled_190_1389_3000010_3512dbfcefcc"
        candidate.context_source_ids = [candidate.source_id]

        def fake_caller(cfg, messages, timeout):
            return json.dumps(
                {
                    "field": "cargo_type",
                    "values": [
                        {
                            "value": "зерно",
                            "source_id": "src_local_v3_controlled_1389_3000010_3512dbfcefcc",
                            "quote": "зерно",
                            "confidence": "high",
                        }
                    ],
                },
                ensure_ascii=False,
            )

        result = extract_with_llm(
            self.conn,
            self.cfg,
            announcement_id=1,
            cache_scope="card_field",
            field_or_topic="cargo_type",
            candidates=[candidate],
            model_caller=fake_caller,
        )

        self.assertEqual(result.response_status, "ok")
        self.assertEqual(result.response_json["values"][0]["source_id"], candidate.source_id)

    def test_cache_only_miss_records_diagnostic(self) -> None:
        result = extract_with_llm(
            self.conn,
            self.cfg,
            announcement_id=1,
            cache_scope="card_field",
            field_or_topic="customer",
            candidates=[],
            cache_only=True,
        )

        self.assertEqual(result.response_status, "cache_miss")
        self.assertEqual(result.empty_diagnostic, "retrieval_empty")
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM llm_extraction_cache").fetchone()[0], 0)

    def test_card_and_answer_prompts_use_different_instructions(self) -> None:
        card_messages = build_prompt_messages(
            {
                "cache_scope": "card_field",
                "field_or_topic": "customer",
                "candidate_chunks": [{"source_id": "src_1", "text": "Заказчик ООО «Тест»"}],
            }
        )
        answer_messages = build_prompt_messages(
            {
                "cache_scope": "answer_topic",
                "field_or_topic": "technology",
                "candidate_chunks": [{"source_id": "src_1", "text": "Прием и отгрузка зерна."}],
            }
        )

        self.assertIn("Не возвращай проектировщика", card_messages[1]["content"])
        self.assertIn("evidence pack", answer_messages[1]["content"])
        self.assertIn("quote должна быть непустой", answer_messages[1]["content"])


    def test_extraction_request_contains_structured_candidate_pack(self) -> None:
        request = build_extraction_request(
            announcement_id=1,
            cache_scope="card_field",
            field_or_topic="customer",
            candidates=self.candidates,
            prompt_version="test",
            provider="ollama",
            model="test-model",
        )

        self.assertIn("candidate_pack", request)
        groups = request["candidate_pack"]["groups"]
        self.assertIn("customer_candidates", groups)
        first = groups["customer_candidates"][0]
        self.assertEqual(first["source_id"], "src_1")
        self.assertEqual(first["query_id"], "customer_owner")

        messages = build_prompt_messages(request)
        self.assertIn("candidate_group: customer_candidates", messages[1]["content"])
        self.assertIn("query_id: customer_owner", messages[1]["content"])

    def test_ollama_call_limits_json_generation(self) -> None:
        self.cfg.m7_llm_extraction.max_output_tokens = 321
        self.cfg.m7_llm_extraction.context_tokens = 2048

        class Response:
            def raise_for_status(self) -> None:
                return None

            def json(self):
                return {"message": {"content": '{"field":"customer","values":[]}'}}

        with patch("ovos_monitor.pipeline.m7_llm_extraction.requests.post", return_value=Response()) as post:
            content = call_ollama_json(self.cfg, [{"role": "user", "content": "test"}], 30)

        payload = post.call_args.kwargs["json"]
        self.assertEqual(payload["options"]["num_predict"], 321)
        self.assertEqual(payload["options"]["num_ctx"], 2048)
        self.assertEqual(payload["options"]["temperature"], 0.0)
        self.assertEqual(content, '{"field":"customer","values":[]}')

    def test_openai_compatible_call_limits_json_generation(self) -> None:
        self.cfg.m7_llm_extraction.max_output_tokens = 222
        self.cfg.m7_llm_extraction.openai_api_key_env = "TEST_M7_API_KEY"

        class Response:
            def raise_for_status(self) -> None:
                return None

            def json(self):
                return {"choices": [{"message": {"content": '{"field":"customer","values":[]}'}}]}

        with patch.dict(os.environ, {"TEST_M7_API_KEY": "key"}), patch(
            "ovos_monitor.pipeline.m7_llm_extraction.requests.post",
            return_value=Response(),
        ) as post:
            content = call_openai_compatible_json(self.cfg, [{"role": "user", "content": "test"}], 30)

        payload = post.call_args.kwargs["json"]
        self.assertEqual(payload["max_tokens"], 222)
        self.assertEqual(payload["temperature"], 0.0)
        self.assertEqual(content, '{"field":"customer","values":[]}')


if __name__ == "__main__":
    unittest.main()
