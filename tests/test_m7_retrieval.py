from __future__ import annotations

import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest

from openpyxl import load_workbook

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.db import initialize_schema
from ovos_monitor.export import export_m7_v2_queue_report, export_m7_v2_retrieval_review
from ovos_monitor.pipeline.m7_retrieval import (
    RetrievalCandidate,
    augment_card_candidates_with_cargo_capacity_supplements,
    build_answer_windows,
    build_card_windows,
    get_retrieval_profile,
    retrieve_table_list_cargo_capacity_supplement_candidates,
    retrieve_structured_cargo_capacity_candidates,
    retrieve_answer_candidates,
    retrieve_card_candidates,
    score_file_name_penalty,
)
from ovos_monitor.pipeline.m7_cargo_capacity_blocks import detect_cargo_capacity_blocks, rerank_cargo_capacity_blocks
from ovos_monitor.pipeline.m7_cargo_capacity_blocks import extract_cargo_capacity_rows
from ovos_monitor.pipeline.m7_v2_pipeline import append_capacity_table_hints, extract_cargo_values_from_text
from tools.trace_m7_v2_cargo_capacity_errors import GoldItem, source_match_score, significant_terms, normalize_text


class M7RetrievalTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys = ON")
        initialize_schema(self.conn)
        self.now = "2026-05-12T00:00:00+00:00"
        self._insert_base_rows()

    def tearDown(self) -> None:
        self.conn.close()

    def test_default_profile_is_architecture_profile(self) -> None:
        self.assertEqual(get_retrieval_profile(None).name, "local_extended")

    def test_retrieval_profiles_match_architecture_defaults(self) -> None:
        expected = {
            "local_economy": {
                "card_top_k": 3,
                "answer_top_k": 4,
                "max_card_chunks_to_llm": 3,
                "max_answer_windows_to_llm": 3,
                "max_window_chars": 3000,
                "neighbor_chunks_before": 1,
                "neighbor_chunks_after": 1,
            },
            "local_extended": {
                "card_top_k": 5,
                "answer_top_k": 6,
                "max_card_chunks_to_llm": 5,
                "max_answer_windows_to_llm": 4,
                "max_window_chars": 4000,
                "neighbor_chunks_before": 1,
                "neighbor_chunks_after": 1,
            },
            "cloud": {
                "card_top_k": 8,
                "answer_top_k": 12,
                "max_card_chunks_to_llm": 8,
                "max_answer_windows_to_llm": 8,
                "max_window_chars": 8000,
                "neighbor_chunks_before": 1,
                "neighbor_chunks_after": 1,
            },
        }

        for profile_name, profile_values in expected.items():
            with self.subTest(profile=profile_name):
                profile = get_retrieval_profile(profile_name)
                self.assertEqual(profile.name, profile_name)
                for attr_name, expected_value in profile_values.items():
                    self.assertEqual(getattr(profile, attr_name), expected_value)

    def _insert_base_rows(self) -> None:
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "test", "https://example.test/1", "Project", self.now, self.now),
        )
        self.conn.execute(
            """
            INSERT INTO files (
                id, announcement_id, file_name, file_path, file_ext, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (10, 1, "doc.pdf", "data/downloads/anncmnt_1/doc.pdf", "pdf", self.now),
        )
        self.conn.execute(
            """
            INSERT INTO document_texts (
                id, announcement_id, file_id, document_name, document_path,
                parse_status, has_text, is_scanned, is_relevant,
                manual_review_flag, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (20, 1, 10, "doc.pdf", "data/downloads/anncmnt_1/doc.pdf", "parsed", 1, 0, 1, 0, self.now, self.now),
        )
        self._insert_chunk(
            source_id="src_customer",
            chunk_index=0,
            topic_hint="customer",
            chunk_kind="text_block",
            text="1.1 Сведения о заказчике\nЗаказчик: ООО «РПК НОРД».",
        )
        self._insert_chunk(
            source_id="src_capacity",
            chunk_index=1,
            topic_hint="capacity",
            chunk_kind="table",
            text="Проектная мощность комплекса составляет 12 млн тонн в год.",
        )
        self._insert_chunk(
            source_id="src_berth",
            chunk_index=2,
            topic_hint="berths",
            chunk_kind="text_block",
            text="Характеристика причала: длина причала 230 м, проектная глубина минус 5,60 м.",
        )
        self._insert_chunk(
            source_id="src_toc",
            chunk_index=3,
            topic_hint="customer",
            chunk_kind="toc",
            text="1.1 Сведения о заказчике ..... 15\n1.2 Проектная мощность ..... 20",
        )
        self.conn.commit()

    def _insert_chunk(
        self,
        *,
        source_id: str,
        chunk_index: int,
        topic_hint: str,
        chunk_kind: str,
        text: str,
        retrieval_scope: str | None = None,
        indexing_tier: str | None = None,
        table_role: str | None = None,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO source_chunks (
                source_id, announcement_id, document_text_id, file_id, file_name,
                document_type, document_role_rank, document_set_type, section_path,
                chunk_index, chunk_hash, chunk_kind, extraction_source, topic_hint,
                retrieval_scope, indexing_tier, table_role,
                text_quality_flags_json, text, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                source_id,
                1,
                20,
                10,
                "doc.pdf",
                "pz",
                "primary",
                "project_documentation",
                "1.1 Сведения о заказчике" if topic_hint == "customer" else "",
                chunk_index,
                source_id + "_hash",
                chunk_kind,
                "parsed_text",
                topic_hint,
                retrieval_scope,
                indexing_tier,
                table_role,
                '["toc_like"]' if chunk_kind == "toc" else "[]",
                text,
                self.now,
                self.now,
            ),
        )

    def test_retrieves_card_candidates_with_toc_penalty(self) -> None:
        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["customer"][0].source_id, "src_customer")
        self.assertEqual(candidates["total_capacity"][0].source_id, "src_capacity")
        self.assertNotEqual(candidates["customer"][0].source_id, "src_toc")

    def test_structured_cargo_capacity_retrieval_builds_list_window(self) -> None:
        self._insert_chunk(
            source_id="src_structured_heading",
            chunk_index=30,
            topic_hint="capacity",
            chunk_kind="text_block",
            text="Производственная программа. Грузооборот по видам грузов:",
        )
        self._insert_chunk(
            source_id="src_structured_rows",
            chunk_index=31,
            topic_hint="capacity",
            chunk_kind="table",
            table_role="table_fact_extractable",
            text="зерно - 800 тыс. тонн в год; подсолнечник - 200 тыс. тонн в год.",
        )
        self._insert_chunk(
            source_id="src_structured_next",
            chunk_index=32,
            topic_hint="capacity",
            chunk_kind="text_block",
            text="Итого общий годовой грузооборот комплекса составляет 1 000 тыс. тонн в год.",
        )
        self.conn.commit()

        candidates = retrieve_structured_cargo_capacity_candidates(
            self.conn,
            1,
            field_or_topic="cargo_capacities",
            top_k=3,
        )

        self.assertTrue(candidates)
        self.assertEqual(candidates[0].source_id, "src_structured_rows")
        self.assertIn("src_structured_heading", candidates[0].context_source_ids)
        self.assertIn("src_structured_rows", candidates[0].context_source_ids)
        self.assertIn("зерно - 800 тыс. тонн в год", candidates[0].text)

    def test_structured_cargo_capacity_retrieval_is_diagnostic_not_auto_merged(self) -> None:
        self._insert_chunk(
            source_id="src_structured_rows",
            chunk_index=31,
            topic_hint="capacity",
            chunk_kind="table",
            table_role="table_fact_extractable",
            text="Производственная программа: зерно - 800 тыс. тонн в год; подсолнечник - 200 тыс. тонн в год.",
        )
        self.conn.commit()

        candidates = retrieve_structured_cargo_capacity_candidates(
            self.conn,
            1,
            field_or_topic="cargo_capacities",
            top_k=3,
        )
        cargo_capacity_ids = {candidate.source_id for candidate in candidates}

        self.assertIn("src_structured_rows", cargo_capacity_ids)

    def test_augments_card_candidates_with_structured_cargo_capacity_before_llm(self) -> None:
        self._insert_chunk(
            source_id="src_vector_cargo_generic",
            chunk_index=28,
            topic_hint="cargo",
            chunk_kind="text_block",
            text="РљРѕРјРїР»РµРєСЃ РїСЂРµРґРЅР°Р·РЅР°С‡РµРЅ РґР»СЏ РїРµСЂРµРІР°Р»РєРё РіСЂСѓР·РѕРІ.",
        )
        self._insert_chunk(
            source_id="src_structured_rows_for_merge",
            chunk_index=31,
            topic_hint="capacity",
            chunk_kind="table",
            table_role="table_fact_extractable",
            text="РџСЂРѕРёР·РІРѕРґСЃС‚РІРµРЅРЅР°СЏ РїСЂРѕРіСЂР°РјРјР°: Р·РµСЂРЅРѕ - 800 С‚С‹СЃ. С‚РѕРЅРЅ РІ РіРѕРґ; РїРѕРґСЃРѕР»РЅРµС‡РЅРёРє - 200 С‚С‹СЃ. С‚РѕРЅРЅ РІ РіРѕРґ.",
        )
        self.conn.commit()
        base = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        augmented = augment_card_candidates_with_cargo_capacity_supplements(
            self.conn,
            1,
            base,
            profile_name="local_economy",
        )

        cargo_capacity_ids = [candidate.source_id for candidate in augmented["cargo_capacities"]]
        self.assertIn("src_structured_rows_for_merge", cargo_capacity_ids)
        structured = next(candidate for candidate in augmented["cargo_capacities"] if candidate.source_id == "src_structured_rows_for_merge")
        self.assertIn("candidate_source", structured.score_details)
        self.assertTrue(
            structured.context_source_ids is None
            or "src_structured_rows_for_merge" in structured.context_source_ids
        )

    def test_direct_table_list_scan_promotes_answer_core_capacity_rows_before_llm(self) -> None:
        self._insert_chunk(
            source_id="src_direct_answer_table",
            chunk_index=40,
            topic_hint="capacity",
            chunk_kind="table",
            retrieval_scope="answer_core",
            table_role="table_fact_extractable",
            text=(
                "Грузооборот по видам грузов: зерно - 800 тыс. тонн в год; "
                "подсолнечник - 200 тыс. тонн в год."
            ),
        )
        self.conn.commit()

        direct = retrieve_table_list_cargo_capacity_supplement_candidates(
            self.conn,
            1,
            field_or_topic="cargo_capacities",
            top_k=3,
        )
        self.assertEqual(direct[0].source_id, "src_direct_answer_table")
        self.assertEqual(direct[0].score_details["query_id"], "table_list_direct_scan")

        augmented = augment_card_candidates_with_cargo_capacity_supplements(
            self.conn,
            1,
            {"cargo_capacities": []},
            profile_name="local_economy",
        )
        self.assertEqual(augmented["cargo_capacities"][0].source_id, "src_direct_answer_table")
        self.assertIn("table_list_direct_scan", augmented["cargo_capacities"][0].score_details["candidate_source"])

    def test_direct_table_list_scan_excludes_noise_and_deep_fallback_rows(self) -> None:
        self._insert_chunk(
            source_id="src_direct_noise",
            chunk_index=41,
            topic_hint="capacity",
            chunk_kind="table",
            retrieval_scope="noise_or_low_value",
            table_role="table_fact_extractable",
            text="Зерно - 800 тыс. тонн в год; подсолнечник - 200 тыс. тонн в год.",
        )
        self._insert_chunk(
            source_id="src_direct_deep_fallback",
            chunk_index=42,
            topic_hint="capacity",
            chunk_kind="table",
            retrieval_scope="deep_fallback",
            table_role="table_fact_extractable",
            text="Зерно - 900 тыс. тонн в год; подсолнечник - 100 тыс. тонн в год.",
        )
        self.conn.commit()

        direct = retrieve_table_list_cargo_capacity_supplement_candidates(
            self.conn,
            1,
            field_or_topic="cargo_capacities",
            top_k=5,
        )
        source_ids = {candidate.source_id for candidate in direct}
        self.assertNotIn("src_direct_noise", source_ids)
        self.assertNotIn("src_direct_deep_fallback", source_ids)

    def test_card_windows_group_cargo_capacity_neighbors(self) -> None:
        self._insert_chunk(
            source_id="src_card_capacity_heading",
            chunk_index=35,
            topic_hint="capacity",
            chunk_kind="text_block",
            text="Производственная программа. Грузооборот по видам грузов:",
        )
        self._insert_chunk(
            source_id="src_card_capacity_rows",
            chunk_index=36,
            topic_hint="capacity",
            chunk_kind="table",
            table_role="table_fact_extractable",
            text="зерно - 800 тыс. тонн в год; подсолнечник - 200 тыс. тонн в год.",
        )
        self._insert_chunk(
            source_id="src_card_capacity_total",
            chunk_index=37,
            topic_hint="capacity",
            chunk_kind="text_block",
            text="Итого общий годовой грузооборот комплекса составляет 1 000 тыс. тонн в год.",
        )
        self._insert_chunk(
            source_id="src_card_capacity_noise",
            chunk_index=38,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="noise_or_low_value",
            indexing_tier="noise_or_low_value",
            text="Таблица выбросов загрязняющих веществ содержит расчетные значения.",
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")
        windows = build_card_windows(self.conn, candidates, profile_name="local_economy")

        self.assertNotIn("project_name", windows)
        cargo_windows = windows["cargo_capacities"]
        target = next(window for window in cargo_windows if window.anchor_source_id == "src_card_capacity_rows")
        self.assertEqual(target.retrieval_kind, "card_field")
        self.assertIn("src_card_capacity_heading", target.context_source_ids)
        self.assertIn("src_card_capacity_rows", target.context_source_ids)
        self.assertIn("src_card_capacity_total", target.context_source_ids)
        self.assertNotIn("src_card_capacity_noise", target.context_source_ids)
        self.assertIn("зерно - 800 тыс. тонн в год", target.window_text)

    def test_cargo_capacity_block_detector_groups_heading_and_rows(self) -> None:
        self._insert_chunk(
            source_id="src_block_heading",
            chunk_index=40,
            topic_hint="capacity",
            chunk_kind="text_block",
            text="Производственная программа. Грузооборот по видам грузов:",
        )
        self._insert_chunk(
            source_id="src_block_rows",
            chunk_index=41,
            topic_hint="capacity",
            chunk_kind="table",
            table_role="table_fact_extractable",
            text="зерно - 800 тыс. тонн в год; подсолнечник - 200 тыс. тонн в год.",
        )
        self._insert_chunk(
            source_id="src_block_total",
            chunk_index=42,
            topic_hint="capacity",
            chunk_kind="text_block",
            text="Итого общий годовой грузооборот комплекса составляет 1 000 тыс. тонн в год.",
        )
        self.conn.commit()

        blocks = detect_cargo_capacity_blocks(self.conn, 1, max_blocks=5)

        self.assertTrue(blocks)
        row_blocks = [block for block in blocks if "src_block_rows" in block.source_ids]
        self.assertTrue(row_blocks)
        self.assertTrue(
            any(block.block_kind in {"mixed_cargo_capacity", "per_cargo_capacity", "total_capacity"} for block in row_blocks)
        )
        self.assertTrue(any("зерно - 800 тыс. тонн в год" in block.text for block in row_blocks))
        self.assertGreaterEqual(len(row_blocks[0].detection_signals), 3)

    def test_cargo_capacity_block_detector_excludes_environmental_noise(self) -> None:
        self._insert_chunk(
            source_id="src_env_noise_capacity",
            chunk_index=50,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="noise_or_low_value",
            indexing_tier="noise_or_low_value",
            text="Расчет выбросов: производительность компрессора 4 м3/мин, мощность двигателя 15 кВт.",
        )
        self.conn.commit()

        blocks = detect_cargo_capacity_blocks(self.conn, 1, max_blocks=10)
        source_ids = {source_id for block in blocks for source_id in block.source_ids}

        self.assertNotIn("src_env_noise_capacity", source_ids)

    def test_cargo_capacity_block_detector_accepts_repeated_rows_without_capacity_heading(self) -> None:
        self._insert_chunk(
            source_id="src_repeated_cargo_rows",
            chunk_index=55,
            topic_hint="cargo",
            chunk_kind="text_block",
            text="зерно - 800 тыс. тонн в год; подсолнечник - 200 тыс. тонн в год.",
        )
        self.conn.commit()

        ranked = rerank_cargo_capacity_blocks(detect_cargo_capacity_blocks(self.conn, 1, max_blocks=10))
        rows = extract_cargo_capacity_rows(ranked)
        valid_rows = [row for row in rows if row.validation_status == "valid"]
        cargo_labels = {row.cargo_normalized_candidate for row in valid_rows if row.row_kind == "per_cargo_capacity"}

        self.assertTrue(any("src_repeated_cargo_rows" in item.block.source_ids for item in ranked))
        self.assertIn("зерно", cargo_labels)
        self.assertIn("подсолнечник", cargo_labels)

    def test_cargo_capacity_block_detector_groups_split_row_across_chunks(self) -> None:
        self._insert_chunk(
            source_id="src_split_heading",
            chunk_index=56,
            topic_hint="capacity",
            chunk_kind="text_block",
            text="Номенклатура грузов:",
        )
        self._insert_chunk(
            source_id="src_split_label",
            chunk_index=57,
            topic_hint="capacity",
            chunk_kind="text_block",
            text="зерно -",
        )
        self._insert_chunk(
            source_id="src_split_value",
            chunk_index=58,
            topic_hint="capacity",
            chunk_kind="text_block",
            text="800 тыс. тонн в год; подсолнечник - 200 тыс. тонн в год.",
        )
        self.conn.commit()

        blocks = detect_cargo_capacity_blocks(self.conn, 1, max_blocks=10)
        grouped = [block for block in blocks if "src_split_label" in block.source_ids]
        rows = extract_cargo_capacity_rows(rerank_cargo_capacity_blocks(blocks))
        valid_rows = [row for row in rows if row.validation_status == "valid"]
        cargo_labels = {row.cargo_normalized_candidate for row in valid_rows if row.row_kind == "per_cargo_capacity"}

        self.assertTrue(grouped)
        self.assertIn("src_split_value", grouped[0].source_ids)
        self.assertIn("зерно", cargo_labels)
        self.assertIn("подсолнечник", cargo_labels)

    def test_cargo_capacity_block_reranker_promotes_row_extraction_candidates(self) -> None:
        self._insert_chunk(
            source_id="src_rerank_noise",
            chunk_index=50,
            topic_hint="capacity",
            chunk_kind="text_block",
            text="Конвейер имеет производительность до 700 т/ч, мощность двигателя 15 кВт.",
        )
        self._insert_chunk(
            source_id="src_rerank_good",
            chunk_index=61,
            topic_hint="capacity",
            chunk_kind="table",
            table_role="table_fact_extractable",
            text=(
                "Производственная программа. Общий грузооборот 1 000 тыс. тонн в год, "
                "в том числе зерно - 800 тыс. тонн в год; подсолнечник - 200 тыс. тонн в год."
            ),
        )
        self.conn.commit()

        ranked = rerank_cargo_capacity_blocks(detect_cargo_capacity_blocks(self.conn, 1, max_blocks=10))

        self.assertTrue(ranked)
        top_sources = set(ranked[0].block.source_ids)
        self.assertIn("src_rerank_good", top_sources)
        self.assertEqual(ranked[0].expected_use, "row_extraction_candidate")
        noise_ranked = [item for item in ranked if "src_rerank_noise" in item.block.source_ids]
        if noise_ranked:
            self.assertNotEqual(noise_ranked[0].expected_use, "row_extraction_candidate")

    def test_cargo_capacity_row_extractor_reads_semicolon_rows(self) -> None:
        self._insert_chunk(
            source_id="src_extract_rows",
            chunk_index=70,
            topic_hint="capacity",
            chunk_kind="table",
            table_role="table_fact_extractable",
            text=(
                "Производственная программа. Общий грузооборот 1 000 тыс. тонн в год, "
                "в том числе зерно - 800 тыс. тонн в год; подсолнечник - 200 тыс. тонн в год."
            ),
        )
        self.conn.commit()

        rows = extract_cargo_capacity_rows(rerank_cargo_capacity_blocks(detect_cargo_capacity_blocks(self.conn, 1)))
        valid_rows = [row for row in rows if row.validation_status == "valid"]
        cargo_labels = {row.cargo_normalized_candidate for row in valid_rows if row.row_kind == "per_cargo_capacity"}

        self.assertTrue(any(row.row_kind == "total_capacity" and row.value_number == 1_000_000 for row in valid_rows))
        self.assertIn("зерно", cargo_labels)
        self.assertIn("подсолнечник", cargo_labels)

    def test_cargo_capacity_row_extractor_reads_aggregate_breakdown(self) -> None:
        self._insert_chunk(
            source_id="src_extract_breakdown",
            chunk_index=80,
            topic_hint="capacity",
            chunk_kind="table",
            table_role="table_fact_extractable",
            text=(
                "Общий расчетный грузооборот, принятый в проекте - до 400 тыс. т/год, из них: "
                "шлак - 63 950 т/год; гипс - 82 000 т/год; песок - до 254 050 т/год."
            ),
        )
        self.conn.commit()

        rows = extract_cargo_capacity_rows(rerank_cargo_capacity_blocks(detect_cargo_capacity_blocks(self.conn, 1)))
        valid_rows = [row for row in rows if row.validation_status == "valid"]
        cargo_labels = {row.cargo_normalized_candidate for row in valid_rows if row.row_kind == "per_cargo_capacity"}

        self.assertTrue(any(row.row_kind == "total_capacity" and row.value_number == 400_000 for row in valid_rows))
        self.assertIn("шлак", cargo_labels)
        self.assertIn("гипс", cargo_labels)
        self.assertIn("песок", cargo_labels)

    def test_cargo_capacity_row_extractor_rejects_equipment_capacity(self) -> None:
        self._insert_chunk(
            source_id="src_extract_equipment_noise",
            chunk_index=90,
            topic_hint="capacity",
            chunk_kind="text_block",
            text="Производительность компрессора - 4 м3/мин, мощность двигателя - 15 кВт.",
        )
        self.conn.commit()

        rows = extract_cargo_capacity_rows(rerank_cargo_capacity_blocks(detect_cargo_capacity_blocks(self.conn, 1)))
        valid_quotes = [row.quote for row in rows if row.validation_status == "valid"]

        self.assertFalse(any("компрессор" in quote.lower() for quote in valid_quotes))

    def test_cargo_values_include_broad_cargo_labels(self) -> None:
        text = "Номенклатура грузов: генеральные грузы, насыпные грузы, наливные грузы и сухие грузы."

        cargos = extract_cargo_values_from_text(text)

        self.assertIn("генеральные грузы", cargos)
        self.assertIn("насыпные грузы", cargos)
        self.assertIn("наливные грузы", cargos)
        self.assertIn("сухие грузы", cargos)

    def test_capacity_table_hints_derive_cargo_type_from_valid_capacity_row(self) -> None:
        values_by_field = {"cargo_type": [], "cargo_capacities": []}
        candidate = SimpleNamespace(
            source_id="src_capacity_row",
            text=(
                "Годовой грузооборот составляет 1 944 000 т/год, "
                "из которых насыпные грузы - 1 444 000 т/год, "
                "наливные грузы - 500 000 т/год."
            ),
        )

        append_capacity_table_hints(values_by_field, [candidate])

        cargo_values = {
            item
            for value in values_by_field["cargo_type"]
            for item in (value.normalized_value if isinstance(value.normalized_value, list) else [value.normalized_value])
        }
        self.assertIn("насыпные грузы", cargo_values)
        self.assertIn("наливные грузы", cargo_values)

    def test_capacity_source_match_requires_annual_unit_for_capacity_fields(self) -> None:
        item = GoldItem(
            announcement_id=467,
            field="cargo_capacities",
            expected_index=1,
            expected_value="нефть и нефтепродукты: до 12 млн т/год",
            gold_value_full="нефть и нефтепродукты: до 12 млн т/год",
            gold_source_file="manual.xlsx",
            gold_notes="",
        )
        noise_text = "Собранная нефть передается на утилизацию. Расчетное время вывоза отходов 12 часов."
        good_text = "Нефть и нефтепродукты - до 12 млн т/год."

        self.assertEqual(source_match_score(item, noise_text), 0.0)
        self.assertGreaterEqual(source_match_score(item, good_text), 45.0)

    def test_cargo_source_match_ignores_short_suffix_false_positive(self) -> None:
        item = GoldItem(
            announcement_id=69,
            field="cargo_type",
            expected_index=5,
            expected_value="генеральные грузы",
            gold_value_full="генеральные грузы",
            gold_source_file="manual.xlsx",
            gold_notes="",
        )
        noise_text = "Универсальная однопостовая судовая электроколонка ООО «ТПФ Линейные Сети»."

        self.assertNotIn("ные", significant_terms(normalize_text(noise_text)))
        self.assertEqual(source_match_score(item, noise_text), 0.0)

    def test_card_retrieval_uses_only_card_core_when_scoped_rows_exist(self) -> None:
        self._insert_chunk(
            source_id="src_scoped_card_customer",
            chunk_index=10,
            topic_hint="customer",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text="Customer: card core organization.",
        )
        self._insert_chunk(
            source_id="src_scoped_answer_customer",
            chunk_index=11,
            topic_hint="customer",
            chunk_kind="text_block",
            retrieval_scope="answer_core",
            indexing_tier="answer_core",
            text="Customer: answer core organization.",
        )
        self._insert_chunk(
            source_id="src_scoped_noise_customer",
            chunk_index=12,
            topic_hint="customer",
            chunk_kind="text_block",
            retrieval_scope="noise_or_low_value",
            indexing_tier="noise_or_low_value",
            text="Customer: noise organization.",
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")
        customer_ids = {candidate.source_id for candidate in candidates["customer"]}

        self.assertIn("src_scoped_card_customer", customer_ids)
        self.assertNotIn("src_scoped_answer_customer", customer_ids)
        self.assertNotIn("src_scoped_noise_customer", customer_ids)
        self.assertNotIn("src_customer", customer_ids)

    def test_answer_retrieval_excludes_deep_fallback_and_noise_in_scoped_rows(self) -> None:
        self._insert_chunk(
            source_id="src_scoped_answer_rail",
            chunk_index=10,
            topic_hint="rail",
            chunk_kind="text_block",
            retrieval_scope="answer_core",
            indexing_tier="answer_core",
            text="Project railway access is included.",
        )
        self._insert_chunk(
            source_id="src_scoped_fallback_rail",
            chunk_index=11,
            topic_hint="rail",
            chunk_kind="text_block",
            retrieval_scope="deep_fallback",
            indexing_tier="deep_fallback",
            text="Railway background context.",
        )
        self._insert_chunk(
            source_id="src_scoped_noise_rail",
            chunk_index=12,
            topic_hint="rail",
            chunk_kind="text_block",
            retrieval_scope="noise_or_low_value",
            indexing_tier="noise_or_low_value",
            text="Railway noise context.",
        )
        self.conn.commit()

        candidates = retrieve_answer_candidates(self.conn, 1, profile_name="local_economy")
        rail_ids = {candidate.source_id for candidate in candidates["rail"]}

        self.assertIn("src_scoped_answer_rail", rail_ids)
        self.assertNotIn("src_scoped_fallback_rail", rail_ids)
        self.assertNotIn("src_scoped_noise_rail", rail_ids)

    def test_customer_retrieval_penalizes_designer_as_customer_noise(self) -> None:
        self._insert_chunk(
            source_id="src_designer_customer_noise",
            chunk_index=4,
            topic_hint="customer",
            chunk_kind="table",
            text=(
                "1.12. Идентификационные сведения о заказчике "
                "Общество с ограниченной ответственностью "
                "Проектно-изыскательский институт морского транспорта"
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["customer"][0].source_id, "src_customer")

    def test_object_type_retrieval_penalizes_title_page_over_object_section(self) -> None:
        self._insert_chunk(
            source_id="src_object_type_title_page",
            chunk_index=20,
            topic_hint="project_composition",
            chunk_kind="title_page",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text=(
                "Проектно-изыскательский институт морского транспорта. Член СРО. "
                "ООО «Ростовский КХП». «Реконструкция причала №30 и линий отгрузки на воду»."
            ),
        )
        self._insert_chunk(
            source_id="src_object_type_clean_section",
            chunk_index=21,
            topic_hint="project_composition",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text=(
                "Раздел: Сведения об объекте. Причальное сооружение и линии отгрузки "
                "являются проектируемыми сооружениями перегрузочного комплекса."
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["object_type"][0].source_id, "src_object_type_clean_section")

    def test_capacity_retrieval_penalizes_vehicle_turnover_over_annual_cargo_turnover(self) -> None:
        self._insert_chunk(
            source_id="src_capacity_vehicle_turnover",
            chunk_index=20,
            topic_hint="capacity",
            chunk_kind="table",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text=(
                "Автоцистерна грузоподъемностью 40 м3 составит 3173 машин/год, "
                "264 машин/месяц, 9 машин/сут."
            ),
        )
        self._insert_chunk(
            source_id="src_capacity_clean_annual",
            chunk_index=21,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text=(
                "Годовой грузооборот нефтепродуктов подразделения составляет 240 000 т/год. "
                "Мазут - 120 000 т/год; топливо судовое маловязкое - 120 000 т/год."
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["total_capacity"][0].source_id, "src_capacity_clean_annual")
        self.assertEqual(candidates["cargo_capacities"][0].source_id, "src_capacity_clean_annual")

    def test_capacity_retrieval_prefers_project_section_over_environmental_quote(self) -> None:
        self._insert_chunk(
            source_id="src_capacity_environmental_quote",
            chunk_index=20,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text=(
                "Раздел: Оценка воздействия объекта на атмосферный воздух. "
                "Согласно разделу ТХ2 максимальный грузооборот проектируемого здания "
                "составляет 200 т в сутки."
            ),
        )
        self._insert_chunk(
            source_id="src_capacity_project_section",
            chunk_index=21,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text=(
                "Раздел: Краткие сведения об объекте проектирования. "
                "Планируемый максимальный грузооборот в сутки низкотемпературных камер "
                "хранения краба составляет 200 т."
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["total_capacity"][0].source_id, "src_capacity_project_section")

    def test_capacity_retrieval_penalizes_vehicle_turnover_even_with_cargo_volume(self) -> None:
        self._insert_chunk(
            source_id="src_capacity_vehicle_turnover_with_volume",
            chunk_index=20,
            topic_hint="cargo",
            chunk_kind="table",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text=(
                "Грузоподъемностью 40 м3 составит: 3173 машин/год, 264 машин/месяц. "
                "Оборот автоцистерн слива топлива при годовом объеме слива 120 000 т."
            ),
        )
        self._insert_chunk(
            source_id="src_capacity_clean_cargo_turnover",
            chunk_index=21,
            topic_hint="cargo",
            chunk_kind="table",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text=(
                "Мазут - 120 000 т/год; топливо судовое маловязкое - 120 000 т/год. "
                "Годовой грузооборот нефтепродуктов составляет 240 000 т/год."
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["total_capacity"][0].source_id, "src_capacity_clean_cargo_turnover")
        self.assertEqual(candidates["cargo_capacities"][0].source_id, "src_capacity_clean_cargo_turnover")

    def test_cargo_type_retrieval_penalizes_vehicle_turnover_table(self) -> None:
        self._insert_chunk(
            source_id="src_cargo_vehicle_turnover_table",
            chunk_index=20,
            topic_hint="cargo",
            chunk_kind="table",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text=(
                "Грузоподъемностью 40 м3 составит: 3173 машин/год. "
                "Оборот автоцистерн слива топлива судового маловязкого."
            ),
        )
        self._insert_chunk(
            source_id="src_cargo_activity_description",
            chunk_index=21,
            topic_hint="cargo",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text=(
                "Описание планируемой хозяйственной деятельности: перегрузка нефтепродуктов "
                "в границах акватории морских портов. Номенклатура грузов включает мазут "
                "и топливо судовое маловязкое."
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["cargo_type"][0].source_id, "src_cargo_activity_description")

    def test_cargo_type_retrieval_prefers_nomenclature_over_construction_materials(self) -> None:
        self._insert_chunk(
            source_id="src_cargo_construction_materials_noise",
            chunk_index=20,
            topic_hint="cargo",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text=(
                "На период строительства предусмотрена доставка строительных материалов, "
                "щебня, песка и оборудования автомобильным транспортом."
            ),
        )
        self._insert_chunk(
            source_id="src_cargo_nomenclature_project",
            chunk_index=21,
            topic_hint="cargo",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text=(
                "Раздел 2.2 Основные проектные решения. Номенклатура перегружаемых грузов: "
                "минеральные удобрения, контейнеры и генеральные грузы."
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["cargo_type"][0].source_id, "src_cargo_nomenclature_project")

    def test_cargo_type_retrieval_prefers_handled_cargo_list_markers(self) -> None:
        self._insert_chunk(
            source_id="src_cargo_generic_operation",
            chunk_index=20,
            topic_hint="cargo",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text="Технология перегрузки предусматривает прием и хранение грузов на территории комплекса.",
        )
        self._insert_chunk(
            source_id="src_cargo_handled_list",
            chunk_index=21,
            topic_hint="cargo",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text=(
                "Номенклатура грузов. Принимаемые грузы: металлопродукция, железобетонные изделия, "
                "стандартизированные контейнеры, инертные грузы, генеральные грузы."
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["cargo_type"][0].source_id, "src_cargo_handled_list")

    def test_capacity_retrieval_penalizes_auxiliary_compressor_performance(self) -> None:
        self._insert_chunk(
            source_id="src_capacity_compressor_noise",
            chunk_index=20,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text=(
                "Компрессорная станция снабжена двумя винтовыми компрессорами. "
                "Производительность компрессорной станции Q=4 м3/мин; рабочее давление 0,6 МПа."
            ),
        )
        self._insert_chunk(
            source_id="src_capacity_project_throughput",
            chunk_index=21,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text="Проектная мощность комплекса составляет 12 млн тонн в год.",
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["total_capacity"][0].source_id, "src_capacity_project_throughput")

    def test_capacity_retrieval_penalizes_structure_dimensions_and_storage_volume(self) -> None:
        self._insert_chunk(
            source_id="src_capacity_structure_dimensions_noise",
            chunk_index=20,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text=(
                "Характеристика причала: длина причала 230,0 м, ширина 20,0 м, "
                "отметка дна минус 5,60 м. Емкость склада составляет 4500 м3."
            ),
        )
        self._insert_chunk(
            source_id="src_capacity_project_program",
            chunk_index=21,
            topic_hint="capacity",
            chunk_kind="table",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text=(
                "Производственная программа. Планируемый годовой грузооборот объекта "
                "составляет 850 тыс. тонн в год."
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["total_capacity"][0].source_id, "src_capacity_project_program")

    def test_capacity_retrieval_penalizes_general_port_throughput(self) -> None:
        self._insert_chunk(
            source_id="src_capacity_general_port_noise",
            chunk_index=20,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text="Грузооборот морского порта за отчетный год составил 38 млн тонн.",
        )
        self._insert_chunk(
            source_id="src_capacity_local_project",
            chunk_index=21,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text=(
                "Основные проектные решения. Грузооборот объекта с учетом реализации проекта "
                "составит 1,2 млн тонн в год."
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["total_capacity"][0].source_id, "src_capacity_local_project")

    def test_total_capacity_retrieval_prefers_project_total_over_per_berth_capacity(self) -> None:
        self._insert_chunk(
            source_id="src_capacity_per_berth",
            chunk_index=20,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text="Расчетная пропускная способность на один причал составляет 542 тыс. т/год.",
        )
        self._insert_chunk(
            source_id="src_capacity_project_total",
            chunk_index=21,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text="Плановый годовой грузооборот после реализации проекта составляет 443 тыс. т/год.",
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["total_capacity"][0].source_id, "src_capacity_project_total")

    def test_cargo_capacities_retrieval_prefers_per_cargo_table(self) -> None:
        self._insert_chunk(
            source_id="src_capacity_total_only",
            chunk_index=20,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text="Проектная мощность комплекса составляет 1 млн тонн в год.",
        )
        self._insert_chunk(
            source_id="src_capacity_per_cargo_table",
            chunk_index=21,
            topic_hint="capacity",
            chunk_kind="table",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            table_role="table_fact_extractable",
            text=(
                "Производственная программа. Грузооборот, тонн/год: "
                "зерно - 800 000; подсолнечник - 200 000."
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["cargo_capacities"][0].source_id, "src_capacity_per_cargo_table")

    def test_work_type_retrieval_penalizes_generic_construction_context(self) -> None:
        self._insert_chunk(
            source_id="src_work_type_generic_construction_context",
            chunk_index=20,
            topic_hint="object_location",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text=(
                "На последующих стадиях проектирования необходимо уточнить состав материалов "
                "на стадии строительства и эксплуатации объекта."
            ),
        )
        self._insert_chunk(
            source_id="src_work_type_strong_activity",
            chunk_index=21,
            topic_hint="customer",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text=(
                "Цель и необходимость реализации намечаемой деятельности. "
                "Намечаемая деятельность - это строительство логистического комплекса."
            ),
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["work_type"][0].source_id, "src_work_type_strong_activity")

    def test_capacity_retrieval_penalizes_legal_requirement_boilerplate(self) -> None:
        self._insert_chunk(
            source_id="src_capacity_legal_boilerplate",
            chunk_index=20,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text=(
                "Анализ требований российского законодательства: материалы оценки воздействия "
                "должны содержать сведения об основных технологических операциях, протяженность, "
                "проектную мощность, пропускную способность, грузонапряженность."
            ),
        )
        self._insert_chunk(
            source_id="src_capacity_real_value",
            chunk_index=21,
            topic_hint="capacity",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text="Объем производимой продукции (грузооборот) составляет 1 000 000 тонн в год.",
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["total_capacity"][0].source_id, "src_capacity_real_value")

    def test_object_type_retrieval_penalizes_navigation_rules_over_object_identity(self) -> None:
        self._insert_chunk(
            source_id="src_object_type_navigation_noise",
            chunk_index=20,
            topic_hint="object_location",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text=(
                "Скорость, угол подхода судов к причалам, число и мощность буксиров, участвующих "
                "в маневрировании. Система управления движением судов (СУДС)."
            ),
        )
        self._insert_chunk(
            source_id="src_object_type_identity",
            chunk_index=21,
            topic_hint="project_composition",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text="Идентификационные сведения об объекте: назначение - перевалка зерновых грузов.",
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["object_type"][0].source_id, "src_object_type_identity")

    def test_object_location_retrieval_penalizes_monitoring_control_point(self) -> None:
        self._insert_chunk(
            source_id="src_location_control_point_noise",
            chunk_index=20,
            topic_hint="object_location",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text="Место расположения контрольной точки экологического мониторинга принимается на границе санитарно-защитной зоны.",
        )
        self._insert_chunk(
            source_id="src_location_project_address",
            chunk_index=21,
            topic_hint="object_location",
            chunk_kind="text_block",
            retrieval_scope="card_core",
            indexing_tier="card_core",
            text="Проектируемый объект расположен в границах морского порта Архангельск на земельном участке с кадастровым номером 29:22:012102:418.",
        )
        self.conn.commit()

        candidates = retrieve_card_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["object_location"][0].source_id, "src_location_project_address")

    def test_berth_retrieval_prefers_characteristics_over_winter_mooring_noise(self) -> None:
        self._insert_chunk(
            source_id="src_berth_winter_noise",
            chunk_index=4,
            topic_hint="berths",
            chunk_kind="text_block",
            text="В зимний период подготовка причалов к швартовке судов включает освобождение прикордонной линии причала ото льда.",
        )
        self._insert_chunk(
            source_id="src_berth_characteristics",
            chunk_index=5,
            topic_hint="cargo",
            chunk_kind="table",
            text="Причал №30. Конструктивный тип сооружения - вертикальная стенка. Длина - 230,0 м, отметка дна проектная - минус 5,60 м.",
        )
        self.conn.commit()

        candidates = retrieve_answer_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["berths"][0].source_id, "src_berth_characteristics")

    def test_conveyor_retrieval_penalizes_numeric_drawing_noise(self) -> None:
        self._insert_chunk(
            source_id="src_conveyor_drawing_noise",
            chunk_index=4,
            topic_hint="conveyor",
            chunk_kind="text_block",
            text="пвх250 0.4кВ 3.543.383.373.16 3.523.363.523.38 4.624.474.624.45 "
            "4.474.284.464.32 4.424.164.404.22 4.403.93 4.403.99 4.223.934.463.94 "
            "4.393.944.423.98 3.413.97 4.514.34 4.634.45 транспортер галерея",
        )
        self._insert_chunk(
            source_id="src_conveyor_useful",
            chunk_index=5,
            topic_hint="technology",
            chunk_kind="text_block",
            text="Линия отгрузки включает конвейер и галерею для подачи зерна на водный транспорт.",
        )
        self.conn.commit()

        candidates = retrieve_answer_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["conveyor"][0].source_id, "src_conveyor_useful")

    def test_emergency_response_document_file_name_is_low_priority_for_equipment(self) -> None:
        self.assertGreaterEqual(score_file_name_penalty("Том_13_2_МЛНР_Инв_106897.pdf", "equipment"), 1.0)
        self.assertLess(score_file_name_penalty("Том_13_2_МЛНР_Инв_106897.pdf", "service_activity"), 0.5)

    def test_answer_retrieval_does_not_use_document_priority_without_topic_match(self) -> None:
        self._insert_chunk(
            source_id="src_unrelated_primary_text",
            chunk_index=4,
            topic_hint="object_location",
            chunk_kind="table",
            text="Климатическая характеристика теплого периода года. Давление, температура воздуха, влажность.",
        )
        self.conn.commit()

        candidates = retrieve_answer_candidates(self.conn, 1, profile_name="local_economy")

        rail_ids = {candidate.source_id for candidate in candidates["rail"]}
        self.assertNotIn("src_unrelated_primary_text", rail_ids)

    def test_rail_retrieval_prefers_project_rail_over_regional_transport_background(self) -> None:
        self._insert_chunk(
            source_id="src_regional_transport_background",
            chunk_index=4,
            topic_hint="object_location",
            chunk_kind="text_block",
            text="Характеристика социально-экономической ситуации: пассажирских и товарных перевозок железнодорожным транспортом.",
        )
        self._insert_chunk(
            source_id="src_project_rail",
            chunk_index=5,
            topic_hint="rail",
            chunk_kind="text_block",
            text="Проектом предусматривается строительство подъездного железнодорожного пути необщего пользования для подачи вагонов.",
        )
        self.conn.commit()

        candidates = retrieve_answer_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["rail"][0].source_id, "src_project_rail")

    def test_warehouse_retrieval_penalizes_environmental_and_safety_storage_noise(self) -> None:
        self._insert_chunk(
            source_id="src_warehouse_safety_noise",
            chunk_index=4,
            topic_hint="warehouses",
            chunk_kind="text_block",
            text="Коррозионная активность слабая. Меры предосторожности: помещения для хранения должны иметь вентиляцию.",
        )
        self._insert_chunk(
            source_id="src_project_warehouse",
            chunk_index=5,
            topic_hint="warehouses",
            chunk_kind="text_block",
            text="В составе комплекса предусмотрен склад хранения груза вместимостью 20 тыс. тонн.",
        )
        self.conn.commit()

        candidates = retrieve_answer_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["warehouses"][0].source_id, "src_project_warehouse")

    def test_operational_limits_retrieval_prefers_real_constraints_over_environmental_sections(self) -> None:
        self._insert_chunk(
            source_id="src_operation_environment_noise",
            chunk_index=4,
            topic_hint="environmental_context",
            chunk_kind="text_block",
            text="Система водоотведения в период эксплуатации предусматривает сбор сточных вод и обращение с отходами.",
        )
        self._insert_chunk(
            source_id="src_operation_real_limits",
            chunk_index=5,
            topic_hint="technology",
            chunk_kind="text_block",
            text="Портовые операции запрещается осуществлять при скорости ветра 17 м/с и волнении более 5 баллов.",
        )
        self.conn.commit()

        candidates = retrieve_answer_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["operational_limits"][0].source_id, "src_operation_real_limits")

    def test_dredging_retrieval_prefers_project_scope_over_regulatory_references(self) -> None:
        self._insert_chunk(
            source_id="src_dredging_reference_noise",
            chunk_index=4,
            topic_hint="dredging",
            chunk_kind="text_block",
            text=(
                "Проектирование выполняется в соответствии с нормативно-технической документацией, "
                "в том числе РД 31.74.08-94 «Техническая инструкция по производству дноуглубительных работ»."
            ),
        )
        self._insert_chunk(
            source_id="src_dredging_project_scope",
            chunk_index=5,
            topic_hint="project_composition",
            chunk_kind="text_block",
            text=(
                "Проектом предусматривается выполнение работ в течение 11 лет. "
                "Общая площадь акваторий подлежащих дноуглублению с целью поддержания проектных отметок "
                "составляет 852,71 га."
            ),
        )
        self.conn.commit()

        candidates = retrieve_answer_candidates(self.conn, 1, profile_name="local_economy")

        self.assertEqual(candidates["dredging"][0].source_id, "src_dredging_project_scope")

    def test_builds_answer_windows_with_neighbor_context(self) -> None:
        candidates = retrieve_answer_candidates(self.conn, 1, profile_name="local_extended")
        windows = build_answer_windows(self.conn, candidates, profile_name="local_extended")

        berth_windows = windows["berths"]
        self.assertGreaterEqual(len(berth_windows), 1)
        self.assertIn("src_berth", berth_windows[0].context_source_ids)
        self.assertIn("src_capacity", berth_windows[0].context_source_ids)

    def test_answer_windows_do_not_cross_section_boundaries(self) -> None:
        self._insert_chunk(
            source_id="src_section_before",
            chunk_index=20,
            topic_hint="technology",
            chunk_kind="text_block",
            retrieval_scope="answer_core",
            indexing_tier="answer_core",
            text="Neighbor from another section.",
        )
        self._insert_chunk(
            source_id="src_section_anchor",
            chunk_index=21,
            topic_hint="technology",
            chunk_kind="text_block",
            retrieval_scope="answer_core",
            indexing_tier="answer_core",
            text="Technology section anchor chunk.",
        )
        self._insert_chunk(
            source_id="src_section_after",
            chunk_index=22,
            topic_hint="technology",
            chunk_kind="text_block",
            retrieval_scope="answer_core",
            indexing_tier="answer_core",
            text="Technology section continuation.",
        )
        self.conn.execute("UPDATE source_chunks SET section_path = ? WHERE source_id = ?", ("1. Other section", "src_section_before"))
        self.conn.execute("UPDATE source_chunks SET section_path = ? WHERE source_id = ?", ("2. Technology", "src_section_anchor"))
        self.conn.execute("UPDATE source_chunks SET section_path = ? WHERE source_id = ?", ("2. Technology", "src_section_after"))
        self.conn.commit()
        candidate = RetrievalCandidate(
            announcement_id=1,
            source_id="src_section_anchor",
            field_or_topic="technology",
            retrieval_kind="answer_topic",
            score=2.0,
            score_details={},
            document_text_id=20,
            file_id=10,
            file_name="doc.pdf",
            document_type="pz",
            document_role_rank="primary",
            document_set_type="project_documentation",
            section_path="2. Technology",
            chunk_index=21,
            chunk_kind="text_block",
            retrieval_scope="answer_core",
            indexing_tier="answer_core",
            text="Technology section anchor chunk.",
        )

        windows = build_answer_windows(self.conn, {"technology": [candidate]}, profile_name="local_extended")

        context_ids = windows["technology"][0].context_source_ids
        self.assertNotIn("src_section_before", context_ids)
        self.assertIn("src_section_anchor", context_ids)
        self.assertIn("src_section_after", context_ids)

    def test_exports_retrieval_review_workbook(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "review.xlsx"
            export_m7_v2_retrieval_review(self.conn, output, announcement_ids=[1])
            workbook = load_workbook(output, read_only=True)
            sheetnames = workbook.sheetnames
            workbook.close()

        self.assertIn("summary", sheetnames)
        self.assertIn("card_candidates", sheetnames)
        self.assertIn("answer_candidates", sheetnames)
        self.assertIn("answer_windows", sheetnames)
        self.assertIn("card_field_trace", sheetnames)
        self.assertIn("project_cards_v2", sheetnames)
        self.assertIn("evidence_items", sheetnames)
        self.assertIn("source_chunks_sample", sheetnames)

    def test_exports_m7_v2_queue_report_workbook(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "queue.xlsx"
            export_m7_v2_queue_report(self.conn, output, announcement_ids=[1])
            workbook = load_workbook(output, read_only=True)
            sheetnames = workbook.sheetnames
            rows = list(workbook["m7_v2_queue"].iter_rows(values_only=True))
            workbook.close()

        self.assertIn("m7_v2_queue", sheetnames)
        self.assertIn("status_counts", sheetnames)
        headers = list(rows[0])
        data = dict(zip(headers, rows[1]))
        self.assertEqual(data["announcement_id"], 1)
        self.assertEqual(data["m7_queue_status"], "pending_build")
        self.assertEqual(data["m7_next_action"], "build_pending")


if __name__ == "__main__":
    unittest.main()
