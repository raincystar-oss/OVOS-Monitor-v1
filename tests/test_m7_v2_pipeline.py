from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig
from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.m7_v2_pipeline import (
    M7V2LargeRunProtectionError,
    append_capacity_table_hints,
    apply_structured_cargo_capacity_fallbacks,
    append_port_metadata_fallbacks,
    append_project_name_object_type_hint,
    append_service_object_type_hints,
    append_single_cargo_capacity_from_total,
    append_cargo_type_source_chunk_hints,
    fallback_cargo_type,
    fallback_capacity_expansion_work_type_from_project_name,
    fallback_customer_from_site_metadata,
    fallback_current_activity_work_type_from_site_metadata,
    fallback_current_activity_work_type_from_project_name,
    fallback_customer_from_source_chunks,
    fallback_object_location_from_site_metadata,
    fallback_port_from_source_chunks,
    fallback_project_name_from_site_metadata,
    fallback_work_type_from_source_chunks,
    find_answer_topic_quote,
    extract_total_capacity_quote,
    load_site_project_title,
    cargo_capacity_dedupe_key,
    prune_duplicate_cargo_capacity_values,
    prune_aggregate_cargo_capacity_values,
    run_m7_v2_pipeline,
)
from ovos_monitor.pipeline.m7_v2_preflight import (
    M7_QUEUE_BLOCKED_INDEXING_FAILED,
    M7_QUEUE_BLOCKED_MATERIAL_MISMATCH,
    M7_QUEUE_BLOCKED_NO_CHUNKS,
    M7_QUEUE_BLOCKED_PROFILE_GAP,
    M7_QUEUE_PENDING_BUILD,
    M7_QUEUE_PENDING_RETRY,
    M7_QUEUE_READY_SKIP,
    PROFILE_GAP,
    PROFILE_NEEDS_INDEXING,
    PROFILE_SOURCE_MATERIAL_MISSING,
    classify_m7_v2_build_readiness,
    classify_source_profile_status,
    ensure_m7_v2_source_profile,
    inspect_source_profile,
    select_announcement_ids_for_m7_v2_build,
)
from ovos_monitor.pipeline.m7_validation import ValidatedExtractionValue


class M7V2PipelineTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)
        now = "2026-05-12T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "test", "https://example.test/1", "Project", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO files (
                id, announcement_id, file_name, file_path, file_ext, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (10, 1, "doc.pdf", "data/downloads/anncmnt_1/doc.pdf", "pdf", now),
        )
        self.conn.execute(
            """
            INSERT INTO document_texts (
                id, announcement_id, file_id, document_name, document_path,
                parse_status, has_text, is_scanned, is_relevant,
                manual_review_flag, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (20, 1, 10, "doc.pdf", "data/downloads/anncmnt_1/doc.pdf", "parsed", 1, 0, 1, 0, now, now),
        )
        self.conn.execute(
            """
            INSERT INTO source_chunks (
                source_id, announcement_id, document_text_id, file_id, file_name,
                document_type, document_role_rank, document_set_type, section_path,
                chunk_index, chunk_hash, chunk_kind, extraction_source, topic_hint,
                text_quality_flags_json, text, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "src_1",
                1,
                20,
                10,
                "doc.pdf",
                "pz",
                "primary",
                "project_documentation",
                "1.1 Основные проектные решения",
                0,
                "hash",
                "text_block",
                "parsed_text",
                "customer",
                "[]",
                (
                    "Заказчик: ООО «РПК НОРД». Объект расположен в морском порту Ростов-на-Дону. "
                    "Проектная мощность комплекса составляет 12 млн тонн в год. "
                    "Предусматривается реконструкция причала."
                ),
                now,
                now,
            ),
        )
        self.conn.commit()

    def tearDown(self) -> None:
        self.conn.close()

    def test_pipeline_builds_card_and_answer_pack_from_fake_llm(self) -> None:
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = True

        def fake_caller(cfg, messages, timeout):
            content = messages[-1]["content"]
            if "Поле карточки: " in content:
                field = content.split("Поле карточки: ", 1)[1].split("\n", 1)[0]
            else:
                field = content.split("Тема evidence pack: ", 1)[1].split("\n", 1)[0]
            values = []
            if field == "customer":
                values = [{"value": "ООО «РПК НОРД»", "source_id": "src_1", "quote": "Заказчик: ООО «РПК НОРД».", "confidence": "high"}]
            elif field == "object_location":
                values = [{"value": "морской порт Ростов-на-Дону", "source_id": "src_1", "quote": "Объект расположен в морском порту Ростов-на-Дону.", "confidence": "high"}]
            elif field == "total_capacity":
                values = [{"value": "12 млн тонн в год", "source_id": "src_1", "quote": "Проектная мощность комплекса составляет 12 млн тонн в год.", "confidence": "high"}]
            elif field == "work_type":
                values = [{"value": "reconstruction", "source_id": "src_1", "quote": "Предусматривается реконструкция причала.", "confidence": "high"}]
            elif field == "berths":
                values = [{"value": "реконструкция причала", "source_id": "src_1", "quote": "Предусматривается реконструкция причала.", "confidence": "high"}]
            return json.dumps({"field": field, "values": values}, ensure_ascii=False)

        stats = run_m7_v2_pipeline(
            self.conn,
            cfg,
            announcement_ids=[1],
            model_caller=fake_caller,
        )

        self.assertEqual(stats.announcements_processed, 1)
        self.assertGreaterEqual(stats.valid_values, 5)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM project_cards_v2").fetchone()[0], 1)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM answer_evidence_packs").fetchone()[0], 1)
        self.assertGreaterEqual(self.conn.execute("SELECT COUNT(*) FROM evidence_items").fetchone()[0], 5)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM m7_v2_card_field_trace").fetchone()[0], 9)
        trace = self.conn.execute(
            """
            SELECT llm_status, validated_value_count, final_status, evidence_refs_json
            FROM m7_v2_card_field_trace
            WHERE announcement_id = 1 AND field = 'total_capacity'
            """
        ).fetchone()
        self.assertEqual(trace["llm_status"], "ok")
        self.assertEqual(trace["validated_value_count"], 1)
        self.assertEqual(trace["final_status"], "valid")
        self.assertTrue(json.loads(trace["evidence_refs_json"]))

    def test_single_cargo_capacity_derives_from_total_capacity(self) -> None:
        values_by_field = {
            "cargo_type": [
                ValidatedExtractionValue(
                    field_or_topic="cargo_type",
                    source_id="src_1",
                    quote="Номенклатура перегружаемых грузов: нефть.",
                    raw_value="нефть",
                    normalized_value=["нефть"],
                    confidence="high",
                    validation_status="valid",
                    validation_errors=[],
                )
            ],
            "total_capacity": [
                ValidatedExtractionValue(
                    field_or_topic="total_capacity",
                    source_id="src_2",
                    quote="Проектный грузооборот комплекса составляет 12 000 тыс. тонн в год.",
                    raw_value="12 000 тыс. тонн в год",
                    normalized_value={
                        "raw": "12 000 тыс. тонн в год",
                        "value": 12000.0,
                        "unit": "thousand_tons_per_year",
                        "source_text": "Проектный грузооборот комплекса составляет 12 000 тыс. тонн в год",
                    },
                    confidence="high",
                    validation_status="valid",
                    validation_errors=[],
                )
            ],
            "cargo_capacities": [],
        }

        append_single_cargo_capacity_from_total(values_by_field)

        derived = values_by_field["cargo_capacities"][0]
        self.assertEqual(derived.validation_status, "valid")
        self.assertEqual(derived.normalized_value["value"], 12000.0)
        self.assertEqual(derived.normalized_value["unit"], "thousand_tons_per_year")
        self.assertIn("нефть", derived.normalized_value["raw"])

    def test_source_chunk_cargo_type_hints_use_strong_cargo_fragments(self) -> None:
        self.conn.execute(
            """
            INSERT INTO source_chunks (
                source_id, announcement_id, document_text_id, file_id, file_name,
                document_type, document_role_rank, document_set_type, section_path,
                chunk_index, chunk_hash, chunk_kind, extraction_source, topic_hint,
                text_quality_flags_json, text, created_at, updated_at, chunking_profile
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "src_cargo_extra",
                1,
                20,
                10,
                "doc.pdf",
                "pz",
                "primary",
                "project_documentation",
                "cargo / section_primary:cargo;section_first",
                2,
                "hash_cargo_extra",
                "text_block",
                "parsed_text",
                "cargo",
                "[]",
                "Объект строительства расположен на территории терминального комплекса по перегрузке зерновых и масличных культур.",
                "2026-05-12T00:00:00+00:00",
                "2026-05-12T00:00:00+00:00",
                "local_v3_controlled",
            ),
        )
        values_by_field = {"cargo_type": []}

        append_cargo_type_source_chunk_hints(
            self.conn,
            1,
            values_by_field,
            chunking_profile="local_v3_controlled",
        )

        cargos = values_by_field["cargo_type"][0].normalized_value
        self.assertIn("зерновые грузы", cargos)
        self.assertIn("масличные культуры", cargos)

    def test_source_chunk_cargo_type_hints_ignore_storage_capacity_tables(self) -> None:
        self.conn.execute(
            """
            INSERT INTO source_chunks (
                source_id, announcement_id, document_text_id, file_id, file_name,
                document_type, document_role_rank, document_set_type, section_path,
                chunk_index, chunk_hash, chunk_kind, extraction_source, topic_hint,
                text_quality_flags_json, text, created_at, updated_at, chunking_profile
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "src_storage_capacity",
                190,
                20,
                10,
                "appendix.pdf",
                "business_justification",
                "primary",
                "project_documentation",
                "cargo / section_primary:cargo;section_first",
                2,
                "hash_storage_capacity",
                "table",
                "parsed_text",
                "cargo",
                "[]",
                "5.10. Емкости резервуаров для хранения: нефти, нефтепродуктов (тыс. тонн): 60",
                "2026-05-12T00:00:00+00:00",
                "2026-05-12T00:00:00+00:00",
                "local_v3_controlled",
            ),
        )
        values_by_field = {"cargo_type": []}

        append_cargo_type_source_chunk_hints(
            self.conn,
            190,
            values_by_field,
            chunking_profile="local_v3_controlled",
        )

        self.assertEqual(values_by_field["cargo_type"], [])

    def test_preflight_detects_profile_gap_when_only_legacy_chunks_exist(self) -> None:
        self.conn.execute("UPDATE document_texts SET clean_text_path = 'data/extracted/test.txt' WHERE id = 20")
        self.conn.commit()
        summary = inspect_source_profile(
            self.conn,
            1,
            "local_v3_controlled",
            backend="sqlite",
        )

        self.assertEqual(summary.status, PROFILE_GAP)
        self.assertEqual(summary.active_profile_chunks, 0)
        self.assertGreater(summary.legacy_chunks, 0)
        self.assertGreater(summary.document_texts_available, 0)

    def test_preflight_requires_minimum_indexed_chunk_ratio_for_weaviate(self) -> None:
        low_ratio = classify_source_profile_status(
            active_profile_chunks=10,
            indexed_active_profile_chunks=7,
            legacy_chunks=0,
            document_texts_available=1,
            backend="weaviate",
        )
        acceptable_ratio = classify_source_profile_status(
            active_profile_chunks=10,
            indexed_active_profile_chunks=8,
            legacy_chunks=0,
            document_texts_available=1,
            backend="weaviate",
        )

        self.assertEqual(low_ratio, PROFILE_NEEDS_INDEXING)
        self.assertEqual(acceptable_ratio, "ready")

    def test_preflight_reports_partial_indexing_warning_when_ratio_is_acceptable(self) -> None:
        self.conn.execute("UPDATE source_chunks SET chunking_profile = 'local_v3_controlled' WHERE source_id = 'src_1'")
        for idx in range(2, 6):
            indexed_at = "2026-05-12T00:00:00+00:00" if idx < 5 else None
            self.conn.execute(
                """
                INSERT INTO source_chunks (
                    source_id, announcement_id, document_text_id, file_id, file_name,
                    document_type, document_role_rank, document_set_type, section_path,
                    chunk_index, chunk_hash, chunk_kind, extraction_source, topic_hint,
                    text_quality_flags_json, text, created_at, updated_at, chunking_profile,
                    weaviate_indexed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"src_{idx}",
                    1,
                    20,
                    10,
                    "doc.pdf",
                    "pz",
                    "primary",
                    "project_documentation",
                    "1",
                    idx,
                    f"hash{idx}",
                    "text_block",
                    "parsed_text",
                    "customer",
                    "[]",
                    "additional chunk",
                    "2026-05-12T00:00:00+00:00",
                    "2026-05-12T00:00:00+00:00",
                    "local_v3_controlled",
                    indexed_at,
                ),
            )
        self.conn.execute(
            "UPDATE source_chunks SET weaviate_indexed_at = ? WHERE source_id = 'src_1'",
            ("2026-05-12T00:00:00+00:00",),
        )
        self.conn.commit()

        summary = inspect_source_profile(
            self.conn,
            1,
            "local_v3_controlled",
            backend="weaviate",
        )

        self.assertEqual(summary.status, "ready")
        self.assertEqual(summary.indexed_active_profile_ratio, 0.8)
        self.assertEqual(summary.indexing_warning, "partial_indexing_allowed")

    def test_m7_v2_build_selection_skips_ready_outputs_by_default(self) -> None:
        now = "2026-05-12T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO project_cards_v2 (
                announcement_id, project_name_json, status, review_reasons_json,
                evidence_refs_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (1, "{}", "partial", "[]", "[]", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO answer_evidence_packs (
                announcement_id, status, global_notes_json, evidence_refs_json,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "partial", "[]", "[]", now, now),
        )
        self.conn.commit()

        selected = select_announcement_ids_for_m7_v2_build(self.conn)

        self.assertEqual(selected, [])

    def test_m7_v2_build_selection_can_include_ready_outputs_for_rebuild_mode(self) -> None:
        now = "2026-05-12T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO project_cards_v2 (
                announcement_id, project_name_json, status, review_reasons_json,
                evidence_refs_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (1, "{}", "partial", "[]", "[]", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO answer_evidence_packs (
                announcement_id, status, global_notes_json, evidence_refs_json,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "partial", "[]", "[]", now, now),
        )
        self.conn.commit()

        selected = select_announcement_ids_for_m7_v2_build(self.conn, pending_only=False)

        self.assertEqual(selected, [1])

    def test_m7_v2_build_selection_reprocesses_ready_output_after_material_mismatch(self) -> None:
        now = "2026-05-12T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO project_cards_v2 (
                announcement_id, project_name_json, status, review_reasons_json,
                evidence_refs_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (1, "{}", "partial", "[]", "[]", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO answer_evidence_packs (
                announcement_id, status, global_notes_json, evidence_refs_json,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "partial", "[]", "[]", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, material_identity_status, parsed_at
            ) VALUES (?, ?, ?)
            """,
            (1, "mismatch", now),
        )
        self.conn.commit()

        selected = select_announcement_ids_for_m7_v2_build(self.conn)
        readiness = classify_m7_v2_build_readiness(self.conn, 1)

        self.assertEqual(selected, [1])
        self.assertEqual(readiness.status, M7_QUEUE_BLOCKED_MATERIAL_MISMATCH)

    def test_m7_v2_build_selection_skips_existing_failed_material_mismatch_output(self) -> None:
        now = "2026-05-12T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO project_cards_v2 (
                announcement_id, project_name_json, status, review_reasons_json,
                evidence_refs_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (1, "{}", "failed_material_mismatch", "[]", "[]", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO answer_evidence_packs (
                announcement_id, status, global_notes_json, evidence_refs_json,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "failed_material_mismatch", "[]", "[]", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, material_identity_status, parsed_at
            ) VALUES (?, ?, ?)
            """,
            (1, "mismatch", now),
        )
        self.conn.commit()

        selected = select_announcement_ids_for_m7_v2_build(self.conn)
        readiness = classify_m7_v2_build_readiness(self.conn, 1)

        self.assertEqual(selected, [])
        self.assertEqual(readiness.status, M7_QUEUE_READY_SKIP)

    def test_pipeline_skips_explicit_ready_id_without_force_rebuild(self) -> None:
        now = "2026-05-12T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO project_cards_v2 (
                announcement_id, project_name_json, status, review_reasons_json,
                evidence_refs_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (1, "{}", "partial", "[]", "[]", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO answer_evidence_packs (
                announcement_id, status, global_notes_json, evidence_refs_json,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "partial", "[]", "[]", now, now),
        )
        self.conn.commit()
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = False

        stats = run_m7_v2_pipeline(self.conn, cfg, announcement_ids=[1])

        self.assertEqual(stats.announcements_selected, 0)
        self.assertEqual(stats.announcements_processed, 0)
        self.assertEqual(stats.announcements_skipped_ready, 1)

    def test_pipeline_rebuilds_explicit_ready_id_with_force_rebuild(self) -> None:
        now = "2026-05-12T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO project_cards_v2 (
                announcement_id, project_name_json, status, review_reasons_json,
                evidence_refs_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (1, "{}", "partial", "[]", "[]", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO answer_evidence_packs (
                announcement_id, status, global_notes_json, evidence_refs_json,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "partial", "[]", "[]", now, now),
        )
        self.conn.commit()
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = False

        stats = run_m7_v2_pipeline(self.conn, cfg, announcement_ids=[1], force_rebuild=True)

        self.assertEqual(stats.announcements_selected, 1)
        self.assertEqual(stats.announcements_processed, 1)

    def test_pipeline_blocks_large_local_llm_run_without_confirmation(self) -> None:
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = True

        with self.assertRaises(M7V2LargeRunProtectionError):
            run_m7_v2_pipeline(
                self.conn,
                cfg,
                announcement_ids=[1],
                profile_name="local_economy",
                large_run_threshold=0,
            )

    def test_pipeline_allows_large_local_llm_run_with_confirmation(self) -> None:
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = False

        stats = run_m7_v2_pipeline(
            self.conn,
            cfg,
            announcement_ids=[1],
            profile_name="local_economy",
            confirm_large_run=True,
            large_run_threshold=0,
        )

        self.assertEqual(stats.announcements_selected, 1)
        self.assertEqual(stats.announcements_processed, 1)

    def test_pipeline_allows_cache_only_large_run_without_confirmation(self) -> None:
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = True

        stats = run_m7_v2_pipeline(
            self.conn,
            cfg,
            announcement_ids=[1],
            profile_name="local_economy",
            cache_only=True,
            large_run_threshold=0,
        )

        self.assertEqual(stats.announcements_selected, 1)

    def test_m7_v2_readiness_classifies_pending_and_ready_outputs(self) -> None:
        pending = classify_m7_v2_build_readiness(self.conn, 1)
        self.assertEqual(pending.status, M7_QUEUE_PENDING_BUILD)
        self.assertTrue(pending.needs_m7_output)

        now = "2026-05-12T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO project_cards_v2 (
                announcement_id, project_name_json, status, review_reasons_json,
                evidence_refs_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (1, "{}", "partial", "[]", "[]", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO answer_evidence_packs (
                announcement_id, status, global_notes_json, evidence_refs_json,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "partial", "[]", "[]", now, now),
        )
        self.conn.commit()

        ready = classify_m7_v2_build_readiness(self.conn, 1)
        self.assertEqual(ready.status, M7_QUEUE_READY_SKIP)
        self.assertFalse(ready.needs_m7_output)

    def test_m7_v2_readiness_classifies_retryable_output(self) -> None:
        now = "2026-05-12T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO project_cards_v2 (
                announcement_id, project_name_json, status, review_reasons_json,
                evidence_refs_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (1, "{}", "failed_source_profile_gap", "[]", "[]", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO answer_evidence_packs (
                announcement_id, status, global_notes_json, evidence_refs_json,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "failed_source_profile_gap", "[]", "[]", now, now),
        )
        self.conn.commit()

        readiness = classify_m7_v2_build_readiness(self.conn, 1)

        self.assertEqual(readiness.status, M7_QUEUE_PENDING_RETRY)
        self.assertTrue(readiness.needs_m7_output)

    def test_m7_v2_readiness_classifies_blocking_statuses(self) -> None:
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, material_identity_status, parsed_at
            ) VALUES (?, ?, ?)
            """,
            (1, "mismatch", "2026-05-12T00:00:00+00:00"),
        )
        self.conn.commit()

        self.assertEqual(
            classify_m7_v2_build_readiness(self.conn, 1).status,
            M7_QUEUE_BLOCKED_MATERIAL_MISMATCH,
        )
        self.assertEqual(
            classify_m7_v2_build_readiness(
                self.conn,
                1,
                source_profile_status=PROFILE_NEEDS_INDEXING,
            ).status,
            M7_QUEUE_BLOCKED_MATERIAL_MISMATCH,
        )
        self.conn.execute("DELETE FROM monitoring_details WHERE announcement_id = 1")
        self.conn.commit()
        self.assertEqual(
            classify_m7_v2_build_readiness(
                self.conn,
                1,
                source_profile_status=PROFILE_NEEDS_INDEXING,
            ).status,
            M7_QUEUE_BLOCKED_INDEXING_FAILED,
        )
        self.assertEqual(
            classify_m7_v2_build_readiness(
                self.conn,
                1,
                source_profile_status=PROFILE_SOURCE_MATERIAL_MISSING,
            ).status,
            M7_QUEUE_BLOCKED_NO_CHUNKS,
        )
        self.assertEqual(
            classify_m7_v2_build_readiness(
                self.conn,
                1,
                source_profile_status=PROFILE_GAP,
            ).status,
            M7_QUEUE_BLOCKED_PROFILE_GAP,
        )

    def test_preflight_generates_missing_active_profile_chunks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            text_path = Path(tmp) / "doc.txt"
            text_path.write_text(
                (
                    "РўРёС‚СѓР»СЊРЅС‹Р№ Р»РёСЃС‚\n"
                    "РџСЂРѕРµРєС‚ РїРµСЂРµРіСЂСѓР·РѕС‡РЅРѕРіРѕ РєРѕРјРїР»РµРєСЃР°.\n\n"
                    "1. РћСЃРЅРѕРІРЅС‹Рµ СЂРµС€РµРЅРёСЏ\n"
                    "РџСЂРѕРµРєС‚РЅР°СЏ РјРѕС‰РЅРѕСЃС‚СЊ СЃРѕСЃС‚Р°РІР»СЏРµС‚ 12 РјР»РЅ С‚/РіРѕРґ."
                ),
                encoding="utf-8",
            )
            self.conn.execute(
                "UPDATE document_texts SET clean_text_path = ?, document_role_rank = 'primary', document_type = 'pz' WHERE id = 20",
                (str(text_path),),
            )
            self.conn.execute(
                """
                INSERT INTO document_fragments (
                    document_text_id, announcement_id, file_id, fragment_index,
                    fragment_text, fragment_kind, fragment_format, topic_primary,
                    fragment_role, evidence_priority, is_duplicate, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    20,
                    1,
                    10,
                    1,
                    "РџСЂРѕРµРєС‚РЅР°СЏ РјРѕС‰РЅРѕСЃС‚СЊ СЃРѕСЃС‚Р°РІР»СЏРµС‚ 12 РјР»РЅ С‚/РіРѕРґ.",
                    "section",
                    "paragraph",
                    "capacity",
                    "core_evidence",
                    "high",
                    0,
                    "2026-05-12T00:00:00+00:00",
                ),
            )
            self.conn.commit()
            cfg = AppConfig()
            cfg.m7_source_chunks.chunking_profile = "local_v3_controlled"
            cfg.m7_source_chunks.controlled_mode = True
            cfg.m7_retrieval.backend = "sqlite"

            result = ensure_m7_v2_source_profile(self.conn, cfg, [1])

            summary = result.summaries[1]
            self.assertGreater(summary.active_profile_chunks, 0)
            self.assertIn(summary.status, {"ready", "generated_missing_chunks"})
            self.assertEqual(
                self.conn.execute(
                    """
                    SELECT COUNT(*)
                    FROM source_chunks
                    WHERE announcement_id = 1
                      AND chunking_profile = 'local_v3_controlled'
                    """
                ).fetchone()[0]
                > 0,
                True,
            )

    def test_weaviate_build_marks_unindexed_active_profile_as_needs_indexing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            text_path = Path(tmp) / "doc.txt"
            text_path.write_text(
                "РџСЂРѕРµРєС‚ РїРµСЂРµРіСЂСѓР·РѕС‡РЅРѕРіРѕ РєРѕРјРїР»РµРєСЃР°. Р—Р°РєР°Р·С‡РёРє: РћРћРћ В«РўРµСЃС‚В».",
                encoding="utf-8",
            )
            self.conn.execute(
                "UPDATE document_texts SET clean_text_path = ?, document_role_rank = 'primary', document_type = 'pz' WHERE id = 20",
                (str(text_path),),
            )
            self.conn.execute(
                """
                INSERT INTO document_fragments (
                    document_text_id, announcement_id, file_id, fragment_index,
                    fragment_text, fragment_kind, fragment_format, topic_primary,
                    fragment_role, evidence_priority, is_duplicate, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    20,
                    1,
                    10,
                    1,
                    "Р—Р°РєР°Р·С‡РёРє: РћРћРћ В«РўРµСЃС‚В». РџСЂРѕРµРєС‚ РїРµСЂРµРіСЂСѓР·РѕС‡РЅРѕРіРѕ РєРѕРјРїР»РµРєСЃР°.",
                    "section",
                    "paragraph",
                    "customer",
                    "core_evidence",
                    "high",
                    0,
                    "2026-05-12T00:00:00+00:00",
                ),
            )
            self.conn.commit()
            cfg = AppConfig()
            cfg.m7_source_chunks.chunking_profile = "local_v3_controlled"
            cfg.m7_source_chunks.controlled_mode = True
            cfg.m7_retrieval.backend = "weaviate"
            cfg.m7_llm_extraction.enabled = True

            def fake_caller(cfg, messages, timeout):
                raise AssertionError("LLM must not be called before active profile chunks are indexed")

            stats = run_m7_v2_pipeline(
                self.conn,
                cfg,
                announcement_ids=[1],
                model_caller=fake_caller,
            )

            self.assertEqual(stats.source_profile_needs_indexing, 1)
            row = self.conn.execute("SELECT status, review_reasons_json FROM project_cards_v2").fetchone()
            self.assertEqual(row["status"], "failed_source_profile_gap")
            self.assertIn(PROFILE_NEEDS_INDEXING, row["review_reasons_json"])

    def test_project_name_uses_site_title_before_llm_when_source_confirms_it(self) -> None:
        site_title = "Реконструкция причала № 30 и линий отгрузки на воду на территории ООО «Ростовский КХП»"
        self.conn.execute("UPDATE announcements SET title = ? WHERE id = 1", (site_title,))
        self.conn.execute(
            """
            UPDATE source_chunks
            SET chunk_kind = 'title_page',
                section_path = 'Титульный лист',
                text = ?
            WHERE source_id = 'src_1'
            """,
            (f"Проектная документация. {site_title}. Заказчик: ООО «Ростовский КХП».",),
        )
        self.conn.commit()
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = True

        def fake_caller(cfg, messages, timeout):
            content = messages[-1]["content"]
            if "project_name" in content:
                raise AssertionError("project_name must be code-first when site title is source-confirmed")
            field = "unknown"
            for candidate in (
                "customer",
                "port",
                "object_location",
                "object_type",
                "work_type",
                "cargo_type",
                "total_capacity",
                "cargo_capacities",
                "project_composition",
                "technology",
                "berths",
                "warehouses",
                "rail",
                "conveyor",
                "equipment",
                "vessels",
                "operational_limits",
                "existing_infrastructure",
                "service_activity",
                "dredging",
                "environmental_context",
            ):
                if candidate in content:
                    field = candidate
                    break
            return json.dumps({"field": field, "values": []}, ensure_ascii=False)

        stats = run_m7_v2_pipeline(
            self.conn,
            cfg,
            announcement_ids=[1],
            model_caller=fake_caller,
        )

        self.assertEqual(stats.announcements_processed, 1)
        row = self.conn.execute("SELECT project_name_json FROM project_cards_v2").fetchone()
        project_name = json.loads(row["project_name_json"])
        self.assertEqual(project_name["value"], site_title)

    def test_project_name_uses_site_title_even_without_source_confirmation(self) -> None:
        site_title = "Экологическое обоснование хозяйственной деятельности ООО «Тестовый терминал»"
        self.conn.execute("UPDATE announcements SET title = ? WHERE id = 1", (site_title,))
        self.conn.execute(
            """
            UPDATE source_chunks
            SET chunk_kind = 'text_block',
                section_path = '1.1 Общие сведения',
                text = 'Этот фрагмент не содержит название проекта.'
            WHERE source_id = 'src_1'
            """
        )
        self.conn.commit()
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = True

        def fake_caller(cfg, messages, timeout):
            content = messages[-1]["content"]
            if "project_name" in content:
                raise AssertionError("project_name must be code-first even when source confirmation is missing")
            field = "unknown"
            for candidate in (
                "customer",
                "port",
                "object_location",
                "object_type",
                "work_type",
                "cargo_type",
                "total_capacity",
                "cargo_capacities",
                "project_composition",
                "technology",
                "berths",
                "warehouses",
                "rail",
                "conveyor",
                "equipment",
                "vessels",
                "operational_limits",
                "existing_infrastructure",
                "service_activity",
                "dredging",
                "environmental_context",
            ):
                if candidate in content:
                    field = candidate
                    break
            return json.dumps({"field": field, "values": []}, ensure_ascii=False)

        run_m7_v2_pipeline(
            self.conn,
            cfg,
            announcement_ids=[1],
            model_caller=fake_caller,
        )

        row = self.conn.execute("SELECT project_name_json, status FROM project_cards_v2").fetchone()
        project_name = json.loads(row["project_name_json"])
        self.assertEqual(project_name["value"], site_title)
        self.assertEqual(project_name["status"], "needs_review")
        self.assertEqual(project_name["resolution_note"], "site_title_not_confirmed_in_source")
        self.assertEqual(row["status"], "needs_review")

    def test_project_name_prefers_full_site_title_over_short_activity_name(self) -> None:
        full_title = "Реконструкция причала № 30 и линий отгрузки на воду на территории ООО «Ростовский КХП»"
        short_title = "Реконструкция причала №30 и линий отгрузки на воду."
        self.conn.execute("UPDATE announcements SET title = ? WHERE id = 1", (full_title,))
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, activity_name, materials_match_title, material_identity_expected_title, parsed_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (1, short_title, full_title, short_title, "2026-05-12T00:00:00+00:00"),
        )
        self.conn.commit()

        self.assertEqual(load_site_project_title(self.conn, 1), full_title)

    def test_project_name_prefers_specific_activity_over_generic_justification_title(self) -> None:
        generic_title = (
            "Обоснование хозяйственной деятельности ООО «СФП» во внутренних морских водах "
            "и территориальном море"
        )
        activity_title = (
            "Деятельность по оказанию услуг по буксирному обеспечению швартовых операций "
            "в границах морских портов Приморск, Усть-Луга, Высоцк, Выборг, Калининград"
        )
        self.conn.execute("UPDATE announcements SET title = ? WHERE id = 1", (generic_title,))
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, activity_name, materials_match_title, material_identity_expected_title, parsed_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (1, activity_title, generic_title, generic_title, "2026-05-12T00:00:00+00:00"),
        )
        self.conn.commit()

        self.assertEqual(load_site_project_title(self.conn, 1), activity_title)

    def test_project_name_keeps_environmental_justification_title_over_activity_name(self) -> None:
        environmental_title = (
            "Экологическое обоснование хозяйственной деятельности перевалочного терминала "
            "АО «Юг Руси» на реке Дон в Ростовской промзоне «Заречная»"
        )
        activity_title = (
            "прием с автомобильного, железнодорожного и водного транспорта семян зерновых "
            "и масличных культур; хранение зерна; отгрузка на водный транспорт"
        )
        self.conn.execute("UPDATE announcements SET title = ? WHERE id = 1", (environmental_title,))
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, activity_name, materials_match_title, material_identity_expected_title, parsed_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (1, activity_title, environmental_title, environmental_title, "2026-05-12T00:00:00+00:00"),
        )
        self.conn.commit()

        self.assertEqual(load_site_project_title(self.conn, 1), environmental_title)

    def test_project_name_keeps_regular_project_title_over_activity_name(self) -> None:
        project_title = "Реконструкция причала №34 в морском порту Архангельск"
        activity_title = "перевалка генеральных грузов"
        self.conn.execute("UPDATE announcements SET title = ? WHERE id = 1", (project_title,))
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, activity_name, materials_match_title, material_identity_expected_title, parsed_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (1, activity_title, project_title, project_title, "2026-05-12T00:00:00+00:00"),
        )
        self.conn.commit()

        self.assertEqual(load_site_project_title(self.conn, 1), project_title)

    def test_project_name_site_metadata_can_use_legacy_anchor_when_active_profile_missing(self) -> None:
        site_title = "Р РµР№РґРѕРІС‹Р№ РїРµСЂРµРіСЂСѓР·РѕС‡РЅС‹Р№ РєРѕРјРїР»РµРєСЃ РЅР° Р°РєРІР°С‚РѕСЂРёРё РјРѕСЂСЃРєРѕРіРѕ РїРѕСЂС‚Р° РњСѓСЂРјР°РЅСЃРє"
        self.conn.execute("UPDATE announcements SET title = ? WHERE id = 1", (site_title,))
        self.conn.execute(
            """
            UPDATE source_chunks
            SET chunking_profile = NULL,
                text = 'Р Р°Р·РґРµР» РЅРµ СЃРѕРґРµСЂР¶РёС‚ С‚РѕС‡РЅРѕРµ РЅР°Р·РІР°РЅРёРµ.'
            WHERE source_id = 'src_1'
            """
        )
        self.conn.commit()

        fallback = fallback_project_name_from_site_metadata(
            self.conn,
            1,
            chunking_profile="local_v3_controlled",
        )

        self.assertIsNotNone(fallback)
        self.assertEqual(fallback.normalized_value.replace("\xa0", " "), site_title.replace("\xa0", " "))
        self.assertEqual(fallback.source_id, "src_1")
        self.assertIn("site_title_not_confirmed_in_active_profile", fallback.validation_errors)

    def test_work_type_current_activity_uses_site_title_fallback(self) -> None:
        site_title = (
            "Экологическое обоснование хозяйственной деятельности Общества с ограниченной ответственностью "
            "«Стивидорно-судоходная компания» во внутренних морских водах Российской Федерации"
        )
        self.conn.execute("UPDATE announcements SET title = ? WHERE id = 1", (site_title,))
        self.conn.execute(
            """
            UPDATE source_chunks
            SET chunk_kind = 'title_page',
                section_path = 'Титульный лист',
                text = ?
            WHERE source_id = 'src_1'
            """,
            (f"Материалы оценки воздействия. {site_title}.",),
        )
        self.conn.commit()

        fallback = fallback_current_activity_work_type_from_site_metadata(
            self.conn,
            1,
            chunking_profile="legacy_v1",
        )

        self.assertIsNotNone(fallback)
        self.assertEqual(fallback.normalized_value, "current_activity")
        self.assertEqual(fallback.source_id, "src_1")

    def test_work_type_current_activity_uses_project_name_value_fallback(self) -> None:
        project_name = ValidatedExtractionValue(
            field_or_topic="project_name",
            source_id="src_1",
            quote="Экологическое обоснование хозяйственной деятельности ООО «ССК» во внутренних морских водах Российской Федерации.",
            raw_value="Экологическое обоснование хозяйственной деятельности ООО «ССК»",
            normalized_value="Экологическое обоснование хозяйственной деятельности ООО «ССК»",
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )

        fallback = fallback_current_activity_work_type_from_project_name([project_name])

        self.assertIsNotNone(fallback)
        self.assertEqual(fallback.normalized_value, "current_activity")
        self.assertEqual(fallback.source_id, "src_1")

    def test_work_type_capacity_expansion_uses_project_name_value_fallback(self) -> None:
        project_name = ValidatedExtractionValue(
            field_or_topic="project_name",
            source_id="src_1",
            quote="3-я очередь расширения Новороссийского зернового терминала с железнодорожной составляющей.",
            raw_value="3-я очередь расширения Новороссийского зернового терминала",
            normalized_value="3-я очередь расширения Новороссийского зернового терминала",
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )

        fallback = fallback_capacity_expansion_work_type_from_project_name([project_name])

        self.assertIsNotNone(fallback)
        self.assertEqual(fallback.normalized_value, "capacity_expansion")
        self.assertEqual(fallback.source_id, "src_1")

    def test_project_name_object_type_hint_adds_berth_over_component(self) -> None:
        values_by_field = {
            "project_name": [
                ValidatedExtractionValue(
                    field_or_topic="project_name",
                    source_id="src_title",
                    quote="Строительство причального сооружения предприятия. Причал инертных грузов.",
                    raw_value="Строительство причального сооружения предприятия. Причал инертных грузов.",
                    normalized_value="Строительство причального сооружения предприятия. Причал инертных грузов.",
                    confidence="high",
                    validation_status="valid",
                    validation_errors=[],
                )
            ],
            "object_type": [
                ValidatedExtractionValue(
                    field_or_topic="object_type",
                    source_id="src_warehouse",
                    quote="В составе проекта предусмотрен склад инертных грузов.",
                    raw_value="warehouse_or_storage",
                    normalized_value="warehouse_or_storage",
                    confidence="medium",
                    validation_status="valid",
                    validation_errors=[],
                )
            ],
        }

        append_project_name_object_type_hint(values_by_field)

        self.assertEqual(
            [value.normalized_value for value in values_by_field["object_type"]],
            ["warehouse_or_storage", "berth"],
        )

    def test_project_name_object_type_hint_adds_logistics_center_over_component(self) -> None:
        values_by_field = {
            "project_name": [
                ValidatedExtractionValue(
                    field_or_topic="project_name",
                    source_id="src_title",
                    quote="Строительство логистического терминала для сухопутного хранения и распределения грузов.",
                    raw_value="Строительство логистического терминала для сухопутного хранения и распределения грузов.",
                    normalized_value="Строительство логистического терминала для сухопутного хранения и распределения грузов.",
                    confidence="high",
                    validation_status="valid",
                    validation_errors=[],
                )
            ],
            "object_type": [
                ValidatedExtractionValue(
                    field_or_topic="object_type",
                    source_id="src_warehouse",
                    quote="В составе проекта предусмотрен складской корпус.",
                    raw_value="warehouse_or_storage",
                    normalized_value="warehouse_or_storage",
                    confidence="medium",
                    validation_status="valid",
                    validation_errors=[],
                )
            ],
        }

        append_project_name_object_type_hint(values_by_field)

        self.assertEqual(
            [value.normalized_value for value in values_by_field["object_type"]],
            ["warehouse_or_storage", "logistics_center"],
        )

    def test_object_location_uses_site_title_address_fallback(self) -> None:
        site_title = (
            "Крупный логистический комплекс в границах морского порта Архангельск в г. Архангельск "
            "на земельном участке с кадастровым номером 29:22:012102:418"
        )
        self.conn.execute("UPDATE announcements SET title = ? WHERE id = 1", (site_title,))
        self.conn.execute(
            """
            UPDATE source_chunks
            SET chunk_kind = 'title_page',
                section_path = 'Титульный лист',
                text = ?
            WHERE source_id = 'src_1'
            """,
            (f"Материалы ОВОС. {site_title}. Заказчик: ООО «Багаж».",),
        )
        self.conn.commit()

        fallback = fallback_object_location_from_site_metadata(self.conn, 1, chunking_profile="legacy_v1")

        self.assertIsNotNone(fallback)
        self.assertIn("морского порта Архангельск", fallback.normalized_value)
        self.assertEqual(fallback.source_id, "src_1")

    def test_cargo_type_fallback_extracts_cargo_from_operation_phrase(self) -> None:
        candidate = type(
            "Candidate",
            (),
            {
                "source_id": "src_1",
                "text": "Проектом предусмотрено строительство ленточных конвейеров по перевалке зерна для подачи на Пристань №3.",
            },
        )()

        fallback = fallback_cargo_type([candidate])

        self.assertIsNotNone(fallback)
        self.assertIn("зерновые грузы", fallback.normalized_value)

    def test_cargo_type_fallback_extracts_full_cargo_list(self) -> None:
        candidate = type(
            "Candidate",
            (),
            {
                "source_id": "src_1",
                "text": (
                    "Раздел 2.2 Основные проектные решения. Номенклатура перегружаемых грузов: "
                    "металлопродукция, железобетонные изделия, стандартизированные контейнеры, "
                    "инертные грузы и генеральные грузы."
                ),
            },
        )()

        fallback = fallback_cargo_type([candidate])

        self.assertIsNotNone(fallback)
        self.assertEqual(
            fallback.normalized_value,
            [
                "стандартизированные контейнеры",
                "металлопродукция",
                "железобетонные изделия",
                "генеральные грузы",
                "инертные грузы",
            ],
        )

    def test_cargo_type_fallback_keeps_specific_oil_and_agro_cargoes(self) -> None:
        candidate = type(
            "Candidate",
            (),
            {
                "source_id": "src_1",
                "text": (
                    "Производственная программа предусматривает прием, хранение и отгрузку грузов: "
                    "зерно, семена масличных культур, подсолнечник, мазут и топливо судовое маловязкое."
                ),
            },
        )()

        fallback = fallback_cargo_type([candidate])

        self.assertIsNotNone(fallback)
        self.assertIn("зерновые грузы", fallback.normalized_value)
        self.assertIn("семена масличных культур", fallback.normalized_value)
        self.assertIn("подсолнечник", fallback.normalized_value)
        self.assertIn("мазут", fallback.normalized_value)
        self.assertIn("топливо судовое маловязкое (MGO)", fallback.normalized_value)

    def test_capacity_table_hints_extract_per_cargo_rows(self) -> None:
        candidate = type(
            "Candidate",
            (),
            {
                "source_id": "src_1",
                "text": (
                    "Производственная программа. Грузооборот по видам грузов: "
                    "зерно - 800 тыс. тонн в год; подсолнечник - 200 тыс. тонн в год; "
                    "мазут - 120000 т/год; топливо судовое маловязкое - 120000 т/год."
                ),
            },
        )()
        values_by_field: dict[str, list[ValidatedExtractionValue]] = {}

        append_capacity_table_hints(values_by_field, [candidate])

        values = values_by_field.get("cargo_capacities", [])
        self.assertGreaterEqual(len(values), 4)
        raw_values = [str(value.raw_value) for value in values]
        self.assertTrue(any("зерновые грузы" in item for item in raw_values))
        self.assertTrue(any("подсолнечник" in item for item in raw_values))
        self.assertTrue(any("мазут" in item for item in raw_values))
        self.assertTrue(any("топливо судовое маловязкое" in item for item in raw_values))
        self.assertTrue(all(value.validation_status == "valid" for value in values))

    def test_capacity_table_hints_extract_total_capacity(self) -> None:
        candidate = type(
            "Candidate",
            (),
            {
                "source_id": "src_1",
                "text": "Общий годовой грузооборот проектируемого комплекса составляет 12 млн тонн в год.",
            },
        )()
        values_by_field: dict[str, list[ValidatedExtractionValue]] = {}

        append_capacity_table_hints(values_by_field, [candidate])

        values = values_by_field.get("total_capacity", [])
        self.assertEqual(len(values), 1)
        self.assertEqual(values[0].normalized_value["value"], 12000.0)
        self.assertEqual(values[0].normalized_value["unit"], "thousand_tons_per_year")

    def test_extract_total_capacity_quote_prefers_project_total_over_component_capacity(self) -> None:
        quote = extract_total_capacity_quote(
            "Расчетная пропускная способность на один причал составляет 542 тыс. т/год. "
            "Плановый годовой грузооборот после реализации проекта составляет 443 тыс. т/год."
        )

        self.assertIsNotNone(quote)
        self.assertIn("443 тыс. т/год", quote)
        self.assertNotIn("542 тыс. т/год", quote[:80])

    def test_structured_cargo_capacity_fallbacks_add_valid_rows(self) -> None:
        self.conn.execute(
            """
            UPDATE source_chunks
            SET topic_hint = 'capacity',
                chunk_kind = 'table',
                table_role = 'table_fact_extractable',
                retrieval_scope = 'card_core',
                indexing_tier = 'card_core',
                text = ?
            WHERE source_id = 'src_1'
            """,
            (
                "Производственная программа. Общий расчетный грузооборот - до 400 тыс. т/год, "
                "из них: шлак - 63 950 т/год; гипс - 82 000 т/год; песок - до 254 050 т/год.",
            ),
        )
        self.conn.commit()
        values_by_field: dict[str, list[ValidatedExtractionValue]] = {}

        apply_structured_cargo_capacity_fallbacks(
            self.conn,
            1,
            values_by_field,
            chunking_profile=None,
        )

        total_values = values_by_field.get("total_capacity", [])
        cargo_values = values_by_field.get("cargo_capacities", [])
        cargo_types = {
            item
            for value in values_by_field.get("cargo_type", [])
            for item in (value.normalized_value if isinstance(value.normalized_value, list) else [value.normalized_value])
        }
        self.assertEqual(len(total_values), 1)
        self.assertGreaterEqual(len(cargo_values), 3)
        self.assertIn("шлак", cargo_types)
        self.assertIn("гипс", cargo_types)
        self.assertIn("песок", cargo_types)

    def test_structured_cargo_capacity_fallbacks_read_header_unit_table_from_source_chunk(self) -> None:
        self.conn.execute(
            """
            UPDATE source_chunks
            SET topic_hint = 'cargo',
                chunk_kind = 'text_block',
                table_role = NULL,
                retrieval_scope = 'card_core',
                indexing_tier = 'card_core',
                text = ?
            WHERE source_id = 'src_1'
            """,
            (
                "\u0422\u0430\u0431\u043b\u0438\u0446\u0430 1.3.1\n"
                "\u2116 \u043f/\u043f \u041d\u0430\u0438\u043c\u0435\u043d\u043e\u0432\u0430\u043d\u0438\u0435 "
                "\u0433\u0440\u0443\u0437\u0430 \u041a\u043e\u043b\u0438\u0447\u0435\u0441\u0442\u0432\u043e, \u0442/\u0433\u043e\u0434\n"
                "1 \u041f\u0448\u0435\u043d\u0438\u0446\u0430 500000\n"
                "2 \u042f\u0447\u043c\u0435\u043d\u044c 100000\n"
                "3 \u041b\u0435\u043d 100000\n"
                "4 \u0428\u0440\u043e\u0442 \u043f\u043e\u0434\u0441\u043e\u043b\u043d\u0435\u0447\u043d\u044b\u0439 600000\n"
                "5 \u041c\u0430\u0441\u043b\u043e \u0440\u0430\u0441\u0442\u0438\u0442\u0435\u043b\u044c\u043d\u043e\u0435 "
                "(\u043f\u043e\u0434\u0441\u043e\u043b\u043d\u0435\u0447\u043d\u043e\u0435) 500000"
            ,),
        )
        self.conn.commit()
        values_by_field: dict[str, list[ValidatedExtractionValue]] = {}

        apply_structured_cargo_capacity_fallbacks(
            self.conn,
            1,
            values_by_field,
            chunking_profile=None,
        )

        cargo_values = values_by_field.get("cargo_capacities", [])
        raw_values = [str(value.raw_value) for value in cargo_values]
        self.assertGreaterEqual(len(cargo_values), 5)
        raw_values_text = "\n".join(raw_values).casefold()
        self.assertIn("\u043f\u0448\u0435\u043d\u0438\u0446\u0430", raw_values_text)
        self.assertIn("\u044f\u0447\u043c\u0435\u043d\u044c", raw_values_text)
        self.assertIn("\u043c\u0430\u0441\u043b\u043e \u0440\u0430\u0441\u0442\u0438\u0442\u0435\u043b\u044c\u043d\u043e\u0435", raw_values_text)
        self.assertIn("500000", raw_values_text)

    def test_structured_cargo_capacity_fallbacks_read_implicit_thousand_ton_rows(self) -> None:
        self.conn.execute(
            """
            UPDATE source_chunks
            SET topic_hint = 'capacity',
                chunk_kind = 'table',
                table_role = 'table_fact_extractable',
                retrieval_scope = 'card_core',
                indexing_tier = 'card_core',
                text = ?
            WHERE source_id = 'src_1'
            """,
            (
                "\u0413\u0440\u0443\u0437\u043e\u043e\u0431\u043e\u0440\u043e\u0442 "
                "\u043f\u043e \u0432\u0430\u0440\u0438\u0430\u043d\u0442\u0443 "
                "\u00ab\u043f\u0440\u0438\u0447\u0430\u043b-\u0441\u0443\u0434\u043d\u043e\u00bb "
                "\u041c\u0435\u0442\u0430\u043b\u043b\u043e\u043f\u0440\u043e\u0434\u0443\u043a\u0446\u0438\u044f "
                "\u041c\u041c-\u0414-14 110 0,99 "
                "\u0416\u0435\u043b\u0435\u0437\u043e\u0431\u0435\u0442\u043e\u043d\u043d\u044b\u0435 "
                "\u0438\u0437\u0434\u0435\u043b\u0438\u044f \u0422-\u0416\u0411-3 100 3,99 "
                "\u0421\u0442\u0430\u043d\u0434\u0430\u0440\u0442\u0438\u0437\u0438\u0440\u043e\u0432\u0430\u043d\u043d\u044b\u0435 "
                "\u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435\u0440\u044b \u041a-24 158 0,50 "
                "\u0418\u0442\u043e\u0433\u043e \u0433\u043e\u0434\u043e\u0432\u043e\u0439 "
                "\u0433\u0440\u0443\u0437\u043e\u043e\u0431\u043e\u0440\u043e\u0442 408 "
                "\u0413\u0440\u0443\u0437\u043e\u043e\u0431\u043e\u0440\u043e\u0442 "
                "\u043f\u043e \u0432\u0430\u0440\u0438\u0430\u043d\u0442\u0443 "
                "\u00ab\u0441\u0443\u0434\u043d\u043e-\u043f\u0440\u0438\u0447\u0430\u043b\u00bb "
                "\u0421\u0442\u0430\u043d\u0434\u0430\u0440\u0442\u0438\u0437\u0438\u0440\u043e\u0432\u0430\u043d\u043d\u044b\u0435 "
                "\u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435\u0440\u044b \u041a-24 35 0,50 "
                "\u0418\u0442\u043e\u0433\u043e \u0433\u043e\u0434\u043e\u0432\u043e\u0439 "
                "\u0433\u0440\u0443\u0437\u043e\u043e\u0431\u043e\u0440\u043e\u0442 443 "
                "\u0442\u044b\u0441. \u0442/\u0433\u043e\u0434"
            ,),
        )
        self.conn.commit()
        values_by_field: dict[str, list[ValidatedExtractionValue]] = {}

        apply_structured_cargo_capacity_fallbacks(
            self.conn,
            1,
            values_by_field,
            chunking_profile=None,
        )

        cargo_values = values_by_field.get("cargo_capacities", [])
        raw_values_text = "\n".join(str(value.raw_value) for value in cargo_values).casefold()
        self.assertIn("\u043c\u0435\u0442\u0430\u043b\u043b\u043e\u043f\u0440\u043e\u0434\u0443\u043a\u0446", raw_values_text)
        self.assertIn("\u0436\u0435\u043b\u0435\u0437\u043e\u0431\u0435\u0442\u043e\u043d\u043d", raw_values_text)
        self.assertIn("\u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435\u0440", raw_values_text)
        self.assertTrue(all(value.normalized_value.get("unit") == "thousand_tons_per_year" for value in cargo_values))
        self.assertTrue(any(value.normalized_value.get("value") == 110.0 for value in cargo_values))
        self.assertTrue(any("193" in str(value.raw_value) for value in cargo_values if "\u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435\u0440" in str(value.raw_value).casefold()))

    def test_cargo_capacity_dedupe_key_uses_cargo_and_value(self) -> None:
        first = ValidatedExtractionValue(
            field_or_topic="cargo_capacities",
            source_id="src_1",
            quote="шлак - 63 950 т/год",
            raw_value="шлак - 63950 т/год",
            normalized_value={"raw": "шлак - 63950 т/год", "value": 63.95, "unit": "thousand_tons_per_year", "source_text": "шлак - 63 950 т/год"},
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )
        duplicate = ValidatedExtractionValue(
            field_or_topic="cargo_capacities",
            source_id="src_2",
            quote="− шлак – 63 950 т/год",
            raw_value="шлак - 63 950 т/год",
            normalized_value={"raw": "шлак - 63 950 т/год", "value": 63.95, "unit": "thousand_tons_per_year", "source_text": "− шлак – 63 950 т/год"},
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )
        other_cargo_same_value = ValidatedExtractionValue(
            field_or_topic="cargo_capacities",
            source_id="src_3",
            quote="гипс - 63 950 т/год",
            raw_value="гипс - 63 950 т/год",
            normalized_value={"raw": "гипс - 63 950 т/год", "value": 63.95, "unit": "thousand_tons_per_year", "source_text": "гипс - 63 950 т/год"},
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )

        self.assertEqual(cargo_capacity_dedupe_key(first), cargo_capacity_dedupe_key(duplicate))
        self.assertNotEqual(cargo_capacity_dedupe_key(first), cargo_capacity_dedupe_key(other_cargo_same_value))

    def test_prune_duplicate_cargo_capacity_values_keeps_distinct_same_amount_cargoes(self) -> None:
        mazut = ValidatedExtractionValue(
            field_or_topic="cargo_capacities",
            source_id="src_1",
            quote="Мазут - 120 000 т/год",
            raw_value="120 000",
            normalized_value={"raw": "120 000", "value": 120.0, "unit": "thousand_tons_per_year", "source_text": "Мазут - 120 000 т/год"},
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )
        fuel = ValidatedExtractionValue(
            field_or_topic="cargo_capacities",
            source_id="src_2",
            quote="Топливо судовое маловязкое - 120 000 т/год",
            raw_value="120 000",
            normalized_value={"raw": "120 000", "value": 120.0, "unit": "thousand_tons_per_year", "source_text": "Топливо судовое маловязкое - 120 000 т/год"},
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )
        duplicate_fuel = ValidatedExtractionValue(
            field_or_topic="cargo_capacities",
            source_id="src_3",
            quote="Топливо судовое маловязкое (ТСМ) - 120 000 т/год",
            raw_value="топливо судовое маловязкое (MGO) - 120 000 т/год",
            normalized_value={"raw": "топливо судовое маловязкое (MGO) - 120 000 т/год", "value": 120.0, "unit": "thousand_tons_per_year", "source_text": "Топливо судовое маловязкое (ТСМ) - 120 000 т/год"},
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )
        values_by_field = {"cargo_capacities": [mazut, fuel, duplicate_fuel]}

        prune_duplicate_cargo_capacity_values(values_by_field)

        self.assertEqual(values_by_field["cargo_capacities"], [mazut, fuel])

    def test_prune_aggregate_cargo_capacity_when_per_cargo_rows_exist(self) -> None:
        aggregate = ValidatedExtractionValue(
            field_or_topic="total_capacity",
            source_id="src_total",
            quote="Годовой грузооборот нефтепродуктов составляет 240 000 т/год",
            raw_value="240 000 т/год",
            normalized_value={"value": 240.0, "unit": "thousand_tons_per_year"},
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )
        cargo_1 = ValidatedExtractionValue(
            field_or_topic="cargo_capacities",
            source_id="src_1",
            quote="Мазут - 120 000 т/год",
            raw_value="Мазут - 120 000 т/год",
            normalized_value={"value": 120.0, "unit": "thousand_tons_per_year"},
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )
        cargo_2 = ValidatedExtractionValue(
            field_or_topic="cargo_capacities",
            source_id="src_2",
            quote="Топливо судовое маловязкое - 120 000 т/год",
            raw_value="Топливо судовое маловязкое - 120 000 т/год",
            normalized_value={"value": 120.0, "unit": "thousand_tons_per_year"},
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )
        duplicate_total = ValidatedExtractionValue(
            field_or_topic="cargo_capacities",
            source_id="src_total",
            quote="Годовой грузооборот нефтепродуктов составляет 240 000 т/год",
            raw_value="240 000 т/год",
            normalized_value={"value": 240.0, "unit": "thousand_tons_per_year"},
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )
        values_by_field = {
            "total_capacity": [aggregate],
            "cargo_capacities": [cargo_1, cargo_2, duplicate_total],
        }

        prune_aggregate_cargo_capacity_values(values_by_field)

        self.assertEqual(values_by_field["cargo_capacities"], [cargo_1, cargo_2])

    def test_customer_site_metadata_uses_source_confirmed_org_quote(self) -> None:
        self.conn.execute("UPDATE announcements SET customer = ? WHERE id = 1", ("АО «АСТОН»",))
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, customer_details, parsed_at
            ) VALUES (?, ?, ?)
            """,
            (1, "АО «АСТОН»", "2026-05-12T00:00:00+00:00"),
        )
        self.conn.execute(
            """
            UPDATE source_chunks
            SET section_path = 'Сведения о заказчике',
                text = ?
            WHERE source_id = 'src_1'
            """,
            (
                'Полное наименование: АКЦИОНЕРНОЕ ОБЩЕСТВО "АСТОН ПРОДУКТЫ ПИТАНИЯ '
                'И ПИЩЕВЫЕ ИНГРЕДИЕНТЫ". Сокращенное наименование: АО "АСТОН".',
            ),
        )
        self.conn.commit()

        fallback = fallback_customer_from_site_metadata(self.conn, 1, chunking_profile="local_v3_controlled")

        self.assertIsNotNone(fallback)
        self.assertEqual(fallback.normalized_value, "АО «АСТОН»")
        self.assertEqual(fallback.source_id, "src_1")
        self.assertIn("АСТОН", fallback.quote)

    def test_customer_site_metadata_prefers_role_customer_over_designer(self) -> None:
        self.conn.execute("UPDATE announcements SET customer = ? WHERE id = 1", ("ДКСиИ ЯНАО",))
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, customer_details, customer_details_candidate, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (
                1,
                "ООО «ЭкологияРазвитияБизнеса»",
                "ДКСиИ ЯНАО Заказчик: Государственное казенное учреждение «Дирекция капитального строительства и инвестиций Ямало-Ненецкого автономного округа»",
                "2026-05-12T00:00:00+00:00",
            ),
        )
        self.conn.execute(
            """
            UPDATE source_chunks
            SET chunk_kind = 'title_page',
                section_path = 'Титульный лист',
                text = ?
            WHERE source_id = 'src_1'
            """,
            (
                "ООО «ЭкологияРазвитияБизнеса». "
                "Заказчик: Государственное казенное учреждение «Дирекция капитального строительства "
                "и инвестиций Ямало-Ненецкого автономного округа». Проектная документация."
            ,),
        )
        self.conn.commit()

        fallback = fallback_customer_from_site_metadata(self.conn, 1, chunking_profile="local_v3_controlled")

        self.assertIsNotNone(fallback)
        self.assertEqual(
            fallback.normalized_value,
            "Государственное казенное учреждение «Дирекция капитального строительства и инвестиций Ямало-Ненецкого автономного округа»",
        )
        self.assertNotEqual(fallback.normalized_value, "ООО «ЭкологияРазвитияБизнеса»")

    def test_port_fallback_can_use_source_chunk_outside_active_profile(self) -> None:
        self.conn.execute(
            """
            UPDATE source_chunks
            SET text = ?,
                chunk_kind = 'text_block',
                section_path = 'Сведения о категории земель'
            WHERE source_id = 'src_1'
            """,
            (
                "Объект капитального строительства размещен в акватории р. Дон "
                "в границах Морского порта Ростов-на-Дону площадью 0,0002016 км2.",
            ),
        )
        self.conn.commit()

        fallback = fallback_port_from_source_chunks(self.conn, 1, chunking_profile="local_v3_controlled")

        self.assertIsNotNone(fallback)
        self.assertEqual(fallback.normalized_value, "Ростов-на-Дону")

    def test_port_fallback_rejects_org_marker_after_port_phrase(self) -> None:
        self.conn.execute(
            """
            UPDATE source_chunks
            SET text = ?,
                chunk_kind = 'text_block',
                section_path = 'Сведения о категории земель'
            WHERE source_id = 'src_1'
            """,
            ('Земли промышленности для размещения морского порта ООО "Портовый терминал".',),
        )
        self.conn.commit()

        fallback = fallback_port_from_source_chunks(self.conn, 1)

        self.assertIsNone(fallback)

    def test_work_type_fallback_extracts_new_construction_from_project_context(self) -> None:
        self.conn.execute(
            """
            UPDATE source_chunks
            SET text = ?,
                chunk_kind = 'text_block',
                section_path = 'Данные о проектной мощности объекта'
            WHERE source_id = 'src_1'
            """,
            (
                "Проектной документацией согласно заданию на проектирование предусмотрено "
                "строительство Причал для маломерных судов, состоящего из двух частей.",
            ),
        )
        self.conn.commit()

        fallback = fallback_work_type_from_source_chunks(self.conn, 1, chunking_profile="local_v3_controlled")

        self.assertIsNotNone(fallback)
        self.assertEqual(fallback.normalized_value, "new_construction")

    def test_service_object_type_hint_uses_bunkering_project_context(self) -> None:
        values_by_field = {
            "cargo_type": [
                ValidatedExtractionValue(
                    field_or_topic="cargo_type",
                    source_id="src_1",
                    quote=(
                        "Основной целью деятельности является перегрузка нефтепродуктов "
                        "и бункеровка судов топливом с использованием танкеров-бункеровщиков."
                    ),
                    raw_value=["нефтепродукты"],
                    normalized_value=["нефтепродукты"],
                    confidence="high",
                    validation_status="valid",
                    validation_errors=[],
                )
            ],
            "object_type": [
                ValidatedExtractionValue(
                    field_or_topic="object_type",
                    source_id="src_2",
                    quote="В границах территории морского порта расположены терминалы.",
                    raw_value="terminal_complex",
                    normalized_value="terminal_complex",
                    confidence="medium",
                    validation_status="valid",
                    validation_errors=[],
                )
            ],
        }

        append_service_object_type_hints(values_by_field)

        self.assertIn(
            "bunkering_or_ship_supply",
            [value.normalized_value for value in values_by_field["object_type"]],
        )

    def test_port_metadata_fallback_adds_multi_port_values(self) -> None:
        activity_name = (
            "Деятельность ООО «ССК», осуществляемая во внутренних морских водах Российской Федерации, "
            "по перегрузке нефтепродуктов в границах акватории морских портов "
            "«Большой порт Санкт-Петербург», «Пассажирский порт Санкт-Петербург», «Усть-Луга», "
            "«Приморск», «Высоцк» и «Выборг»"
        )
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, activity_name, material_identity_expected_title, parsed_at
            ) VALUES (?, ?, ?, ?)
            """,
            (1, activity_name, activity_name, "2026-05-12T00:00:00+00:00"),
        )
        values_by_field = {
            "port": [
                ValidatedExtractionValue(
                    field_or_topic="port",
                    source_id="src_1",
                    quote="Морской порт «Высоцк»",
                    raw_value="Высоцк",
                    normalized_value="Высоцк",
                    confidence="high",
                    validation_status="valid",
                    validation_errors=[],
                )
            ]
        }

        append_port_metadata_fallbacks(self.conn, 1, values_by_field)

        ports = {item.normalized_value for item in values_by_field["port"]}
        self.assertIn("Высоцк", ports)
        self.assertIn("Большой порт Санкт-Петербург", ports)
        self.assertIn("Пассажирский порт Санкт-Петербург", ports)
        self.assertIn("Усть-Луга", ports)
        self.assertIn("Приморск", ports)
        self.assertIn("Выборг", ports)

    def test_customer_uses_explicit_title_customer_before_project_company(self) -> None:
        self.conn.execute(
            """
            UPDATE source_chunks
            SET chunk_kind = 'title_page',
                section_path = 'Титульный лист',
                text = ?
            WHERE source_id = 'src_1'
            """,
            (
                "ПРОЕКТНАЯ КОМПАНИЯ - 1 (ООО «ПК-1»). "
                "Заказчик: ООО «Багаж». Крупный логистический комплекс в порту Архангельск.",
            ),
        )
        self.conn.commit()

        fallback = fallback_customer_from_source_chunks(self.conn, 1, chunking_profile="legacy_v1")

        self.assertIsNotNone(fallback)
        self.assertEqual(fallback.normalized_value, "ООО «Багаж»")
        self.assertEqual(fallback.source_id, "src_1")
        self.assertEqual(fallback.confidence, "high")

    def test_customer_uses_role_heading_section_when_title_has_no_customer_marker(self) -> None:
        self.conn.execute(
            """
            UPDATE source_chunks
            SET chunk_kind = 'text_block',
                section_path = '3.1. Сведения о заказчике и проектировщике',
                text = ?
            WHERE source_id = 'src_1'
            """,
            (
                "3.1. Сведения о заказчике и проектировщике\n"
                "Заказчик\n"
                "Наименование предприятия ООО «Ростовский КХП»\n"
                "Генеральный проектировщик\n"
                "Наименование предприятия ООО «НовоморНИИпроект»",
            ),
        )
        self.conn.commit()

        fallback = fallback_customer_from_source_chunks(self.conn, 1, chunking_profile="legacy_v1")

        self.assertIsNotNone(fallback)
        self.assertEqual(fallback.normalized_value, "ООО «Ростовский КХП»")
        self.assertEqual(fallback.source_id, "src_1")

    def test_customer_section_beats_ambiguous_title_dash_customer(self) -> None:
        self.conn.execute(
            """
            UPDATE source_chunks
            SET chunk_kind = 'title_page',
                section_path = 'Титульный лист',
                text = ?
            WHERE source_id = 'src_1'
            """,
            ("Проектная документация. Заказчик – ООО «НовоморНИИпроект». Генеральный проектировщик.",),
        )
        self.conn.execute(
            """
            INSERT INTO source_chunks (
                source_id, announcement_id, document_text_id, file_id, file_name,
                document_type, document_role_rank, document_set_type, section_path,
                chunk_index, chunk_hash, chunk_kind, extraction_source, topic_hint,
                text_quality_flags_json, text, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "src_2",
                1,
                20,
                10,
                "doc.pdf",
                "pz",
                "primary",
                "project_documentation",
                "3.1. Сведения о заказчике и проектировщике",
                1,
                "hash_2",
                "text_block",
                "parsed_text",
                "customer",
                "[]",
                (
                    "Заказчик\n"
                    "Наименование предприятия ООО «Ростовский КХП»\n"
                    "Генеральный проектировщик\n"
                    "Наименование предприятия ООО «НовоморНИИпроект»"
                ),
                "2026-05-12T00:00:00+00:00",
                "2026-05-12T00:00:00+00:00",
            ),
        )
        self.conn.commit()

        fallback = fallback_customer_from_source_chunks(self.conn, 1, chunking_profile="legacy_v1")

        self.assertIsNotNone(fallback)
        self.assertEqual(fallback.normalized_value, "ООО «Ростовский КХП»")
        self.assertEqual(fallback.source_id, "src_2")

    def test_pipeline_writes_failed_status_for_material_mismatch(self) -> None:
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, activity_name, material_identity_status,
                material_identity_score, material_identity_expected_title,
                material_identity_detected_title, material_identity_reason, parsed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                1,
                "Expected project",
                "mismatch",
                0.0,
                "Expected project",
                "Other project",
                "expected_title_not_found_in_downloaded_materials",
                "2026-05-12T00:00:00+00:00",
            ),
        )
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = True

        def fake_caller(cfg, messages, timeout):
            raise AssertionError("LLM must not be called for material mismatch")

        stats = run_m7_v2_pipeline(
            self.conn,
            cfg,
            announcement_ids=[1],
            model_caller=fake_caller,
        )

        self.assertEqual(stats.announcements_processed, 1)
        row = self.conn.execute(
            "SELECT status, project_name_json, customer_json, review_reasons_json FROM project_cards_v2"
        ).fetchone()
        self.assertEqual(row["status"], "failed_material_mismatch")
        self.assertIn("material_identity:mismatch", row["review_reasons_json"])
        self.assertIn("site_metadata_only", row["review_reasons_json"])
        project_name = json.loads(row["project_name_json"])
        self.assertEqual(project_name["value"], "Expected project")
        self.assertEqual(project_name["status"], "needs_review")
        self.assertEqual(project_name["source"], "site_metadata")
        self.assertIn("material_mismatch_not_confirmed_in_source_documents", project_name["validation_errors"])
        customer = json.loads(row["customer_json"])
        self.assertEqual(customer["confidence"], "missing")
        pack = self.conn.execute("SELECT status FROM answer_evidence_packs").fetchone()
        self.assertEqual(pack["status"], "failed_material_mismatch")
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM evidence_items").fetchone()[0], 0)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM m7_v2_card_field_trace").fetchone()[0], 9)
        trace = self.conn.execute(
            "SELECT final_status, llm_status, decision_note FROM m7_v2_card_field_trace WHERE field = 'project_name'"
        ).fetchone()
        self.assertEqual(trace["final_status"], "failed_material_mismatch")
        self.assertEqual(trace["llm_status"], "skipped_failed_case")
        self.assertIn("material_identity:mismatch", trace["decision_note"])

    def test_pipeline_material_mismatch_beats_source_profile_gap(self) -> None:
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, activity_name, material_identity_status,
                material_identity_score, material_identity_expected_title,
                material_identity_detected_title, material_identity_reason, parsed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                1,
                "Expected project",
                "mismatch",
                0.0,
                "Expected project",
                "Other project",
                "expected_title_not_found_in_downloaded_materials",
                "2026-05-12T00:00:00+00:00",
            ),
        )
        self.conn.commit()
        cfg = AppConfig()
        cfg.m7_source_chunks.chunking_profile = "local_v3_controlled"
        cfg.m7_retrieval.backend = "weaviate"
        cfg.m7_llm_extraction.enabled = True

        def fake_caller(cfg, messages, timeout):
            raise AssertionError("LLM must not be called for material mismatch")

        stats = run_m7_v2_pipeline(
            self.conn,
            cfg,
            announcement_ids=[1],
            model_caller=fake_caller,
        )

        self.assertEqual(stats.announcements_processed, 1)
        row = self.conn.execute("SELECT status, review_reasons_json FROM project_cards_v2").fetchone()
        self.assertEqual(row["status"], "failed_material_mismatch")
        self.assertIn("material_identity:mismatch", row["review_reasons_json"])
        self.assertNotIn("source_profile:", row["review_reasons_json"])

    def test_pipeline_records_llm_failure_diagnostics_without_failing_case(self) -> None:
        cfg = AppConfig()
        cfg.m7_llm_extraction.enabled = True
        cfg.m7_llm_extraction.max_retries = 0

        def fake_caller(cfg, messages, timeout):
            raise RuntimeError("simulated local LLM failure")

        stats = run_m7_v2_pipeline(
            self.conn,
            cfg,
            announcement_ids=[1],
            model_caller=fake_caller,
        )

        self.assertEqual(stats.announcements_processed, 1)
        self.assertGreater(stats.llm_invalid_or_error, 0)
        row = self.conn.execute(
            """
            SELECT error_type, error_message, payload_json
            FROM validation_errors
            WHERE error_type = 'llm_error'
            LIMIT 1
            """
        ).fetchone()
        self.assertIsNotNone(row)
        self.assertIn("simulated local LLM failure", row["error_message"])

    def test_dredging_fallback_skips_bare_related_title_fragment(self) -> None:
        quote = "проведение дноуглубительных работ акваторий причалов и водных подходов» в морском порту"

        self.assertIsNone(find_answer_topic_quote("dredging", quote))
        self.assertEqual(
            find_answer_topic_quote("dredging", "Дноуглубительные работы не предусмотрены."),
            "Дноуглубительные работы не предусмотрены.",
        )
        self.assertEqual(
            find_answer_topic_quote(
                "dredging",
                "Общая площадь акваторий подлежащих дноуглублению с целью поддержания проектных\n"
                "отметок, составляет – 852,71 га.",
            ),
            "Общая площадь акваторий подлежащих дноуглублению с целью поддержания проектных отметок, составляет – 852,71 га.",
        )


if __name__ == "__main__":
    unittest.main()
