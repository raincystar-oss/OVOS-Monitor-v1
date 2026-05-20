from __future__ import annotations

import sqlite3
import sys
import tempfile
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.document_pipeline import (
    align_card_scope_with_project_profile,
    build_additional_findings_field,
    build_port_area_fallback_field,
    build_profile_cargo_types_field,
    build_secondary_cargo_types_field,
    build_secondary_evidence_field,
    build_single_value_field,
    build_customer_card_field,
    detect_project_profile_hint,
    extract_cargo_types,
    extract_customer_name,
    extract_document_text_for_m7,
    extract_object_location,
    extract_port_names,
    extract_warehouse_facts,
    filter_fallback_profile_facts,
    filter_primary_profile_facts,
    filter_secondary_evidence_facts,
    format_total_capacity_display,
    build_card_confidence,
    infer_cargo_types_from_title,
    infer_customer_from_title,
    infer_port_from_title,
    infer_service_operation_from_title,
    is_card_fact_global_noise,
    is_card_cargo_value_noise,
    is_capacity_fact_card_worthy,
    classify_preparse_technical_filename,
    load_cached_document_text,
    make_utf8_writable_text,
    mark_internal_m7_artifact_rows,
    normalize_port_name,
    reset_m7_state_for_announcements,
    should_reuse_cached_text,
    sync_files_from_disk,
    AnalysisResult,
)


class DocumentPipelineSyncTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.project_root = Path(self.tempdir.name)
        self.extracted_root = self.project_root / "data" / "extracted"
        self.extracted_root.mkdir(parents=True)
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, published_at, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                320,
                "test",
                "https://example.org/320",
                "Announcement 320",
                "2026-05-05T00:00:00+00:00",
                "2026-05-05T00:00:00+00:00",
                "2026-05-05T00:00:00+00:00",
            ),
        )
        self.conn.commit()

    def tearDown(self) -> None:
        self.conn.close()
        self.tempdir.cleanup()

    def test_cargo_noise_ignores_cargo_word_inside_supplier_org_name(self) -> None:
        row = {
            "fragment_text": (
                "РџРѕРґР°С‡Р° РІР°РіРѕРЅРѕРІ РѕСЃСѓС‰РµСЃС‚РІР»СЏРµС‚СЃСЏ С‚РµРїР»РѕРІРѕР·РѕРј, "
                "РєРѕС‚РѕСЂС‹Р№ РїСЂРµРґРїСЂРёСЏС‚РёРµ Р°СЂРµРЅРґСѓРµС‚ Сѓ РћРћРћ "
                "В«РљСѓСЂРіР°РЅРЅРµС„С‚РµРїСЂРѕРґСѓРєС‚В». "
                "Р”Р»СЏ РѕС‚РіСЂСѓР·РєРё Р·РµСЂРЅР° РЅР° РІРѕРґРЅС‹Р№ С‚СЂР°РЅСЃРїРѕСЂС‚ "
                "СѓСЃС‚Р°РЅРѕРІР»РµРЅС‹ РІРµСЃС‹ Рё Р»РµРЅС‚РѕС‡РЅС‹Рµ РєРѕРЅРІРµР№РµСЂС‹."
            )
        }

        self.assertTrue(is_card_cargo_value_noise(row, "РЅРµС„С‚РµРїСЂРѕРґСѓРєС‚С‹"))
        self.assertFalse(is_card_cargo_value_noise(row, "Р·РµСЂРЅРѕРІС‹Рµ РіСЂСѓР·С‹"))

    def test_cargo_noise_ignores_grain_from_grain_wagon_type(self) -> None:
        row = {"fragment_text": "Р”Р»СЏ РІС‹РіСЂСѓР·РєРё СѓРґРѕР±СЂРµРЅРёР№ РїСЂРёРјРµРЅСЏСЋС‚СЃСЏ РІР°РіРѕРЅС‹-Р·РµСЂРЅРѕРІРѕР·С‹."}

        self.assertTrue(is_card_cargo_value_noise(row, "Р·РµСЂРЅРѕРІС‹Рµ РіСЂСѓР·С‹"))

    def test_port_normalization_rejects_service_area_and_acronym_ports(self) -> None:
        self.assertIsNone(normalize_port_name("РЈС‡Р°СЃС‚РѕРє в„–3 РјРѕСЂСЃРєРѕРіРѕ РїРѕСЂС‚Р° РљР°РІРєР°Р·"))
        self.assertIsNone(normalize_port_name("РљР•Рљ"))

    def test_sync_files_from_extracted_skips_only_internal_m7_artifacts(self) -> None:
        announcement_dir = self.extracted_root / "anncmnt_320"
        archive_dir = announcement_dir / "materials_volume_1"
        archive_dir.mkdir(parents=True)
        (archive_dir / "source.txt").write_text("source body", encoding="utf-8")
        (archive_dir / "source.pdf").write_bytes(b"%PDF-1.4\n%%EOF")
        (announcement_dir / "source_relevant.txt").write_text("service body", encoding="utf-8")
        (announcement_dir / "EXCLUDE_selection_preview_320.txt").write_text("preview", encoding="utf-8")
        m7_texts_dir = announcement_dir / "m7_texts"
        m7_texts_dir.mkdir()
        (m7_texts_dir / "source_11_raw.txt").write_text("raw", encoding="utf-8")
        (m7_texts_dir / "source_11_clean.txt").write_text("clean", encoding="utf-8")

        discovered = sync_files_from_disk(
            self.conn,
            str(self.extracted_root),
            ignore_internal_m7_artifacts=True,
        )

        self.assertEqual(discovered, 2)
        rows = self.conn.execute(
            "SELECT file_name FROM files WHERE announcement_id = 320 ORDER BY file_name ASC"
        ).fetchall()
        self.assertEqual([row["file_name"] for row in rows], ["source.pdf", "source.txt"])

    def test_mark_internal_m7_artifact_rows_excludes_existing_records(self) -> None:
        announcement_dir = self.extracted_root / "anncmnt_320"
        announcement_dir.mkdir(parents=True)
        internal_path = announcement_dir / "source_relevant.txt"
        internal_path.write_text("service body", encoding="utf-8")
        preview_path = announcement_dir / "EXCLUDE_selection_preview_320.txt"
        preview_path.write_text("preview", encoding="utf-8")
        normal_path = announcement_dir / "source.txt"
        normal_path.write_text("source body", encoding="utf-8")

        self.conn.executemany(
            """
            INSERT INTO files (
                id, announcement_id, download_id, file_name, file_path, file_ext, file_hash, score,
                exclude_flag, exclude_reason, extracted_path, indexed_flag, created_at
            ) VALUES (?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    1,
                    320,
                    internal_path.name,
                    str(internal_path),
                    "txt",
                    None,
                    None,
                    0,
                    None,
                    "data\\extracted\\anncmnt_320\\source_relevant.txt",
                    0,
                    "2026-05-05T00:00:00+00:00",
                ),
                (
                    2,
                    320,
                    preview_path.name,
                    str(preview_path),
                    "txt",
                    None,
                    None,
                    0,
                    None,
                    "data\\extracted\\anncmnt_320\\EXCLUDE_selection_preview_320.txt",
                    0,
                    "2026-05-05T00:00:00+00:00",
                ),
                (
                    3,
                    320,
                    normal_path.name,
                    str(normal_path),
                    "txt",
                    None,
                    None,
                    0,
                    None,
                    None,
                    0,
                    "2026-05-05T00:00:00+00:00",
                ),
            ],
        )
        self.conn.commit()

        updated = mark_internal_m7_artifact_rows(self.conn, self.extracted_root)

        self.assertEqual(updated, 2)
        rows = self.conn.execute(
            "SELECT id, score, exclude_flag, exclude_reason, extracted_path FROM files ORDER BY id ASC"
        ).fetchall()
        self.assertEqual(rows[0]["score"], 0.0)
        self.assertEqual(rows[0]["exclude_flag"], 1)
        self.assertEqual(rows[0]["exclude_reason"], "internal_m7_artifact")
        self.assertIsNone(rows[0]["extracted_path"])
        self.assertEqual(rows[1]["score"], 0.0)
        self.assertEqual(rows[1]["exclude_flag"], 1)
        self.assertEqual(rows[1]["exclude_reason"], "internal_m7_artifact")
        self.assertIsNone(rows[1]["extracted_path"])
        self.assertIsNone(rows[2]["score"])
        self.assertEqual(rows[2]["exclude_flag"], 0)
        self.assertIsNone(rows[2]["exclude_reason"])

    def test_reset_m7_state_for_announcements_keeps_internal_artifacts_excluded(self) -> None:
        self.conn.executemany(
            """
            INSERT INTO files (
                id, announcement_id, download_id, file_name, file_path, file_ext, file_hash, score,
                exclude_flag, exclude_reason, extracted_path, indexed_flag, created_at
            ) VALUES (?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    1,
                    320,
                    "source.pdf",
                    "data\\downloads\\announcement_320\\source.pdf",
                    "pdf",
                    None,
                    0.8,
                    0,
                    None,
                    "data\\extracted\\anncmnt_320\\source_relevant.txt",
                    0,
                    "2026-05-05T00:00:00+00:00",
                ),
                (
                    2,
                    320,
                    "source_relevant.txt",
                    "data\\extracted\\anncmnt_320\\source_relevant.txt",
                    "txt",
                    None,
                    0.0,
                    1,
                    "internal_m7_artifact",
                    None,
                    0,
                    "2026-05-05T00:00:00+00:00",
                ),
            ],
        )
        self.conn.execute(
            """
            INSERT INTO document_texts (
                id, announcement_id, file_id, document_name, document_path, parse_status, has_text, is_relevant,
                created_at, updated_at
            ) VALUES (
                10, 320, 1, 'source.pdf', 'data\\downloads\\announcement_320\\source.pdf', 'parsed', 1, 1,
                '2026-05-05T00:00:00+00:00', '2026-05-05T00:00:00+00:00'
            )
            """
        )
        self.conn.execute(
            """
            INSERT INTO document_fragments (
                id, document_text_id, announcement_id, file_id, fragment_index, fragment_text, created_at
            ) VALUES (20, 10, 320, 1, 0, 'fragment', '2026-05-05T00:00:00+00:00')
            """
        )
        self.conn.execute(
            """
            INSERT INTO document_facts (
                id, document_text_id, fragment_id, announcement_id, fact_type, raw_text, display_value,
                time_scope, confidence, is_project_total, created_at
            ) VALUES (
                30, 10, 20, 320, 'cargo_type', 'зерновые грузы', 'зерновые грузы',
                'unknown', 'medium', 0,
                '2026-05-05T00:00:00+00:00'
            )
            """
        )
        self.conn.execute(
            """
            INSERT INTO project_cards (
                announcement_id, project_title, project_title_source, project_profile_type,
                project_profile_confidence, card_confidence, last_updated_at
            ) VALUES (
                320, 'Project', 'announcement_title', 'terminal_project',
                'medium', 'medium', '2026-05-05T00:00:00+00:00'
            )
            """
        )
        self.conn.commit()

        reset_m7_state_for_announcements(self.conn, [320])

        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM document_texts").fetchone()[0], 0)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM document_fragments").fetchone()[0], 0)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM document_facts").fetchone()[0], 0)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM project_cards").fetchone()[0], 0)
        rows = self.conn.execute(
            "SELECT id, score, exclude_flag, exclude_reason, extracted_path FROM files ORDER BY id ASC"
        ).fetchall()
        self.assertIsNone(rows[0]["score"])
        self.assertEqual(rows[0]["exclude_flag"], 0)
        self.assertIsNone(rows[0]["exclude_reason"])
        self.assertIsNone(rows[0]["extracted_path"])
        self.assertEqual(rows[1]["score"], 0.0)
        self.assertEqual(rows[1]["exclude_flag"], 1)
        self.assertEqual(rows[1]["exclude_reason"], "internal_m7_artifact")

    def test_load_cached_document_text_reuses_existing_m7_texts(self) -> None:
        target_dir = self.extracted_root / "anncmnt_320" / "m7_texts"
        target_dir.mkdir(parents=True)
        raw_path = target_dir / "source_11_raw.txt"
        clean_path = target_dir / "source_11_clean.txt"
        raw_path.write_text("raw body\ncontent", encoding="utf-8")
        clean_path.write_text("clean body\ncontent", encoding="utf-8")

        cached = load_cached_document_text(
            extracted_dir=str(self.extracted_root),
            announcement_id=320,
            file_id=11,
            file_stem="source",
            page_count=25,
        )

        self.assertIsNotNone(cached)
        assert cached is not None
        self.assertEqual(cached.parse_status, "parsed_cached")
        self.assertEqual(cached.page_count, 25)
        self.assertEqual(cached.raw_text, "raw body\ncontent")
        self.assertEqual(cached.clean_text, "clean body\ncontent")
        self.assertTrue(should_reuse_cached_text(cached, ".pdf"))

    def test_cached_pdf_text_without_page_count_is_reusable(self) -> None:
        target_dir = self.extracted_root / "anncmnt_320" / "m7_texts"
        target_dir.mkdir(parents=True)
        (target_dir / "source_12_raw.txt").write_text("raw body", encoding="utf-8")
        (target_dir / "source_12_clean.txt").write_text("clean body", encoding="utf-8")

        cached = load_cached_document_text(
            extracted_dir=str(self.extracted_root),
            announcement_id=320,
            file_id=12,
            file_stem="source",
            page_count=None,
        )

        self.assertIsNotNone(cached)
        assert cached is not None
        self.assertIsNone(cached.page_count)
        self.assertTrue(should_reuse_cached_text(cached, ".pdf"))

    def test_make_utf8_writable_text_replaces_pdf_surrogates(self) -> None:
        self.assertEqual(make_utf8_writable_text("abc\ud835xyz"), "abc?xyz")

    def test_preparse_filename_classifies_heavy_technical_volumes(self) -> None:
        result = classify_preparse_technical_filename("том 3.ДП-RU03-01123-2022-КР.pdf")

        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(result.document_type, "constructive_solutions")
        self.assertEqual(result.document_role_rank, "exclude_from_primary_profile")

    def test_large_pdf_uses_relevant_text_without_full_extraction(self) -> None:
        missing_pdf = self.project_root / "missing" / "large.pdf"
        result = AnalysisResult(
            pages=200,
            score=3.0,
            exclude_flag=0,
            exclude_reason=None,
            relevant_text="[PAGE 1]\nГрузооборот 100 тыс. тонн в год.",
            cheap_text="preview",
        )

        extracted = extract_document_text_for_m7(missing_pdf, ".pdf", result)

        self.assertEqual(extracted.parse_status, "parsed_relevant_pages")
        self.assertEqual(extracted.page_count, 200)
        self.assertIn("Грузооборот", extracted.clean_text or "")

    def test_fact_extractors_skip_broad_false_positive_terms(self) -> None:
        self.assertNotIn("генеральн", extract_cargo_types("генеральный директор подписал документ"))
        facts = extract_warehouse_facts(
            "складирование отходов в специализированных объектах сроком более одиннадцати месяцев",
            fragment_id=1,
            announcement_id=320,
            time_scope="unknown",
            created_at="2026-05-05T00:00:00+00:00",
        )
        self.assertEqual(facts, [])

    def test_project_card_fact_filters_keep_ovos_as_secondary_evidence(self) -> None:
        rows = [
            {
                "id": 1,
                "fragment_id": 10,
                "fact_type": "cargo_type",
                "fact_subtype": None,
                "raw_text": "зерн",
                "normalized_value_json": {"value": "зерн"},
                "display_value": "зерн",
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "document_type": "tx",
                "document_role_rank": "primary",
            },
            {
                "id": 2,
                "fragment_id": 20,
                "fact_type": "cargo_type",
                "fact_subtype": None,
                "raw_text": "нефтепродукт",
                "normalized_value_json": {"value": "нефтепродукт"},
                "display_value": "нефтепродукт",
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "document_type": "ovos",
                "document_role_rank": "primary",
            },
        ]

        primary = filter_primary_profile_facts(rows)
        secondary = filter_secondary_evidence_facts(rows)

        self.assertEqual([row["display_value"] for row in primary], ["зерн"])
        self.assertEqual([row["display_value"] for row in secondary], ["нефтепродукт"])

    def test_fallback_profile_facts_use_primary_ovos_when_project_docs_are_absent(self) -> None:
        rows = [
            {
                "id": 1,
                "fact_type": "customer",
                "display_value": "ООО «ПК-1»",
                "document_type": "ovos",
                "document_role_rank": "primary",
            },
            {
                "id": 2,
                "fact_type": "cargo_type",
                "display_value": "краб",
                "document_type": "ovos",
                "document_role_rank": "primary",
            },
        ]

        fallback = filter_fallback_profile_facts(rows, "terminal_project")

        self.assertEqual([row["display_value"] for row in fallback], ["ООО «ПК-1»", "краб"])

    def test_card_confidence_allows_reliable_ovos_fallback(self) -> None:
        facts = [
            {"fact_type": "customer"},
            {"fact_type": "port"},
            {"fact_type": "cargo_type"},
        ]

        self.assertEqual(build_card_confidence([], facts, "terminal_project"), "medium")

    def test_profile_hint_routes_known_non_terminal_profiles(self) -> None:
        self.assertEqual(
            detect_project_profile_hint("Бункеровка судов", [], "service_project", "terminal")["profile_type"],
            "service_company",
        )
        self.assertEqual(
            detect_project_profile_hint("Поддержание проектных глубин", [], "dredging", "infra_support")["profile_type"],
            "dredging_maintenance",
        )
        self.assertEqual(
            detect_project_profile_hint("Общепортовая инфраструктура", [], "port_common_infra", "infra_support")["profile_type"],
            "port_wide_project",
        )

    def test_dredging_profile_overrides_rosmorport_owner_hint(self) -> None:
        profile = detect_project_profile_hint(
            "\u041f\u043e\u0434\u0434\u0435\u0440\u0436\u0430\u043d\u0438\u0435 "
            "\u043f\u0440\u043e\u0435\u043a\u0442\u043d\u044b\u0445 "
            "\u0433\u043b\u0443\u0431\u0438\u043d "
            "\u0424\u0413\u0423\u041f \u00ab\u0420\u043e\u0441\u043c\u043e\u0440\u043f\u043e\u0440\u0442\u00bb",
            [
                {
                    "fact_type": "customer",
                    "display_value": (
                        "\u0421\u0435\u0432\u0435\u0440\u043e-\u0417\u0430\u043f\u0430\u0434\u043d\u044b\u0439 "
                        "\u0431\u0430\u0441\u0441\u0435\u0439\u043d\u043e\u0432\u044b\u0439 "
                        "\u0444\u0438\u043b\u0438\u0430\u043b "
                        "\u0424\u0413\u0423\u041f \u00ab\u0420\u043e\u0441\u043c\u043e\u0440\u043f\u043e\u0440\u0442\u00bb"
                    ),
                }
            ],
            "dredging",
            "infra_support",
        )

        self.assertEqual(profile["profile_type"], "dredging_maintenance")

    def test_profile_hint_terminal_title_overrides_plarn_appendix_evidence(self) -> None:
        facts = [
            {
                "fact_type": "project_summary",
                "display_value": "Мероприятия для плана предупреждения и ликвидации разливов нефти",
                "raw_text": "МЛРН, ЛАРН, разливов нефти",
            }
        ]

        profile = detect_project_profile_hint(
            "Рейдовый перегрузочный комплекс на акватории морского порта Мурманск",
            facts,
            "environmental_safety",
            "infra_support",
        )

        self.assertEqual(profile["profile_type"], "terminal_project")

    def test_port_area_fallback_uses_water_area_or_ports(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "water_area",
                "display_value": "акватории морского порта Приморск",
                "raw_text": "акватории морского порта Приморск",
                "normalized_value_json": {"value": "акватории морского порта Приморск"},
                "fact_subtype": None,
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "document_type": "pz",
                "document_role_rank": "primary",
            }
        ]

        field = build_port_area_fallback_field(facts)

        self.assertEqual(field["summary"], "акватории морского порта Приморск")
        self.assertEqual(field["status"], "derived_from_location_fact")

    def test_port_card_prefers_port_from_location_fragment(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "port",
                "display_value": "Бугорки",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "fragment_text": "К дополнительным фарватерам относятся фарватеры, ведущие в устье реки.",
            },
            {
                "id": 2,
                "fact_type": "port",
                "display_value": "Ростов-на-Дону",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 20,
                "fragment_text": "Район проектирования расположен в акватории морского порта Ростов-на-Дону.",
            },
        ]

        field = build_single_value_field(facts, "port")

        self.assertEqual(field["value"], "Ростов-на-Дону")

    def test_port_normalization_strips_known_port_descriptive_tail(self) -> None:
        self.assertEqual(normalize_port_name("Мурманск осуществляется круглогодично"), "Мурманск")

    def test_port_area_fallback_prefers_named_port_water_area(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "water_area",
                "display_value": "акватории морского порта",
                "raw_text": "акватории морского порта",
                "normalized_value_json": {"value": "акватории морского порта"},
                "fact_subtype": None,
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "document_type": "pz",
                "document_role_rank": "primary",
            },
            {
                "id": 2,
                "fact_type": "water_area",
                "display_value": "акватории в границах морского порта Приморск",
                "raw_text": "акватории в границах морского порта Приморск",
                "normalized_value_json": {"value": "акватории в границах морского порта Приморск"},
                "fact_subtype": None,
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 20,
                "document_type": "pz",
                "document_role_rank": "primary",
            },
            {
                "id": 3,
                "fact_type": "water_area",
                "display_value": "акватории кормить рыбу следует 2 раза в неделю",
                "raw_text": "акватории кормить рыбу следует 2 раза в неделю",
                "normalized_value_json": {"value": "акватории кормить рыбу следует 2 раза в неделю"},
                "fact_subtype": None,
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 30,
                "document_type": "pz",
                "document_role_rank": "primary",
            },
        ]

        field = build_port_area_fallback_field(facts)

        self.assertEqual(field["summary"], "акватории в границах морского порта Приморск")

    def test_profile_hint_keeps_berth_reconstruction_as_terminal_project(self) -> None:
        result = detect_project_profile_hint(
            "Реконструкция причала №34 в морском порту Архангельск",
            [],
            "dredging",
            "infra_support",
        )

        self.assertEqual(result["profile_type"], "terminal_project")

    def test_card_scope_aligns_terminal_profile_over_dredging_component(self) -> None:
        aligned = align_card_scope_with_project_profile(
            "dredging",
            "infra_support",
            "terminal_project",
        )

        self.assertEqual(aligned["project_scope_type"], "terminal_core")
        self.assertEqual(aligned["profile_type"], "terminal")

    def test_primary_profile_facts_exclude_environmental_capacity_noise(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "annual_capacity",
                "display_value": "12 млн т/год",
                "unit": "тыс. т/год",
                "confidence": "high",
                "is_project_total": 1,
                "document_role_rank": "primary",
                "document_type": "pz",
                "fragment_text": "Грузооборот объекта - 12,0 млн тонн/год. Назначение - перевалка нефти.",
                "topic_primary": "capacity",
            },
            {
                "id": 2,
                "fact_type": "annual_capacity",
                "display_value": "120 т/год",
                "unit": "тыс. т/год",
                "confidence": "medium",
                "is_project_total": 1,
                "document_role_rank": "primary",
                "document_type": "pz",
                "fragment_text": "Годовой расход загрязняющих веществ по источникам выбросов составляет 120 т/год.",
                "topic_primary": "capacity",
            },
        ]

        filtered = filter_primary_profile_facts(facts, "terminal_project")

        self.assertEqual([row["id"] for row in filtered], [1])

    def test_object_location_card_prefers_address_like_value(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "object_location",
                "display_value": "расположен на восточном берегу реки Маймакса в границах участка № 10",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
            },
            {
                "id": 2,
                "fact_type": "object_location",
                "display_value": "Расположение: г. Архангельск, ул. Александра Петрова, 3, корпус 2",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 20,
            },
        ]

        field = build_single_value_field(facts, "object_location")

        self.assertEqual(
            field["value"],
            "Расположение: г. Архангельск, ул. Александра Петрова, 3, корпус 2",
        )

    def test_object_location_card_prefers_shorter_clean_marine_value(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "object_location",
                "display_value": "расположен на акватории Кольского залива. Для обеспечения функционирования рейдового перегрузочного комплекса не требуется отведения земельных участков",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
            },
            {
                "id": 2,
                "fact_type": "object_location",
                "display_value": "расположен на акватории Кольского залива",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 20,
            },
        ]

        field = build_single_value_field(facts, "object_location")

        self.assertEqual(field["value"], "расположен на акватории Кольского залива")

    def test_total_capacity_display_uses_million_tons_for_large_values(self) -> None:
        self.assertEqual(format_total_capacity_display(7500.0, "тыс. т/год"), "7.5 млн т/год")
        self.assertEqual(format_total_capacity_display(12000.0, "тыс. т/год"), "12 млн т/год")
        self.assertEqual(format_total_capacity_display(240.0, "тыс. т/год"), "240 тыс. т/год")

    def test_service_profile_primary_facts_keep_annual_capacity(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "annual_capacity",
                "display_value": "69.0",
                "unit": "тыс. т/год",
                "confidence": "high",
                "is_project_total": 1,
                "fragment_id": 10,
                "document_type": "tx",
                "document_role_rank": "primary",
                "fragment_text": "Общий грузооборот составит 69 тыс. т/год.",
                "topic_primary": "capacity",
            }
        ]

        filtered = filter_primary_profile_facts(facts, "service_company")

        self.assertEqual([row["id"] for row in filtered], [1])

    def test_global_noise_does_not_drop_fishery_capacity_with_turnover_context(self) -> None:
        text_low = (
            "общий грузооборот млц составит 2,04 млн. т. "
            "в составе переваливаемых грузов – водные биологические ресурсы, контейнеры, генеральные грузы."
        )

        self.assertFalse(is_card_fact_global_noise(text_low))

    def test_title_fallback_extracts_missing_card_fields(self) -> None:
        title = (
            "Экологическое обоснование хозяйственной деятельности АО «Астон» "
            "по перевалке насыпных и наливных грузов в границах акватории "
            "морского порта Ростов-на-Дону"
        )

        self.assertEqual(infer_customer_from_title(title), "АО «Астон»")
        self.assertEqual(infer_port_from_title(title), "Ростов-на-Дону")
        self.assertIn("насыпные грузы", infer_cargo_types_from_title(title))
        self.assertIn("наливные грузы", infer_cargo_types_from_title(title))

        novorossiysk_title = "3-я очередь расширения Новороссийского зернового терминала"

        self.assertEqual(infer_port_from_title(novorossiysk_title), "Новороссийск")
        self.assertEqual(infer_cargo_types_from_title(novorossiysk_title), ["зерновые грузы"])

    def test_service_title_fallback_extracts_operation_and_real_port(self) -> None:
        title = "Обоснование деятельности ООО «Порт Логистик» по перегрузке угля в порту Выборг"

        self.assertEqual(infer_port_from_title(title), "Выборг")
        self.assertEqual(infer_service_operation_from_title(title), "по перегрузке угля в порту Выборг")

    def test_service_profile_cargo_prefers_title_over_noisy_primary_cargo(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "cargo_type",
                "display_value": "удобрения",
                "raw_text": "удобрения",
                "normalized_value_json": {"value": "удобрения"},
                "fact_subtype": None,
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "document_type": "ovos",
                "document_role_rank": "primary",
            }
        ]

        field = build_profile_cargo_types_field(
            facts,
            "Обоснование деятельности ООО «Порт Логистик» по перегрузке угля в порту Выборг",
            "service_company",
        )

        self.assertEqual(field["values"], ["уголь"])

    def test_profile_cargo_removes_container_when_fishery_cargo_is_present(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "cargo_type",
                "display_value": "контейнер",
                "raw_text": "контейнер",
                "normalized_value_json": {"value": "контейнер"},
                "fact_subtype": None,
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "document_type": "ovos",
                "document_role_rank": "primary",
            },
            {
                "id": 2,
                "fact_type": "cargo_type",
                "display_value": "краб",
                "raw_text": "краб",
                "normalized_value_json": {"value": "краб"},
                "fact_subtype": None,
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 20,
                "document_type": "ovos",
                "document_role_rank": "primary",
            },
        ]

        field = build_profile_cargo_types_field(facts, "", "terminal_project")

        self.assertEqual(field["values"], ["краб"])

    def test_profile_cargo_keeps_container_with_strong_container_context(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "cargo_type",
                "display_value": "контейнер",
                "raw_text": "контейнер",
                "normalized_value_json": {"value": "контейнер"},
                "fact_subtype": None,
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "document_type": "ovos",
                "document_role_rank": "primary",
                "fragment_text": "Грузооборот контейнеров составляет 200 тыс. TEU в год.",
            },
            {
                "id": 2,
                "fact_type": "cargo_type",
                "display_value": "водные биоресурсы",
                "raw_text": "водные биоресурсы",
                "normalized_value_json": {"value": "водные биоресурсы"},
                "fact_subtype": None,
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 20,
                "document_type": "ovos",
                "document_role_rank": "primary",
                "fragment_text": "Комплекс предназначен для обработки водных биологических ресурсов.",
            },
        ]

        field = build_profile_cargo_types_field(facts, "", "terminal_project")

        self.assertEqual(field["values"], ["контейнер", "водные биоресурсы"])

    def test_profile_cargo_skips_service_and_pollutant_noise(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "cargo_type",
                "display_value": "нефть",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "fragment_text": "Номенклатура грузов - нефть.",
            },
            {
                "id": 2,
                "fact_type": "cargo_type",
                "display_value": "контейнер",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 20,
                "fragment_text": "снятие твердых отходов и пищевые отходы в контейнерах",
            },
            {
                "id": 3,
                "fact_type": "cargo_type",
                "display_value": "сера",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 30,
                "fragment_text": "выбросы: диоксид серы",
            },
        ]

        field = build_profile_cargo_types_field(facts, "", "terminal_project")

        self.assertEqual(field["values"], ["нефть"])

    def test_profile_cargo_skips_concrete_anchor_construction_noise(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "cargo_type",
                "display_value": "железобетонные изделия",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "fragment_text": "Устанавливается якорь железобетонный массой 200 т; конструкция причала опирается на сваи.",
            }
        ]

        field = build_profile_cargo_types_field(facts, "", "terminal_project")

        self.assertIsNone(field)

    def test_profile_cargo_skips_generic_oil_products_when_nomenclature_is_oil(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "cargo_type",
                "display_value": "нефть",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "fragment_text": "Номенклатура перегружаемых грузов: нефть. Проектный грузооборот составляет 12 млн тонн в год.",
            },
            {
                "id": 2,
                "fact_type": "cargo_type",
                "display_value": "нефтепродукты",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "fragment_text": "Номенклатура перегружаемых грузов: нефть. Объект относится к комплексу перевалки нефтепродуктов.",
            },
        ]

        field = build_profile_cargo_types_field(facts, "", "terminal_project")

        self.assertEqual(field["values"], ["нефть"])

    def test_secondary_cargo_fallback_uses_explicit_nomenclature_fragment(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "cargo_type",
                "display_value": "нефть",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "fragment_text": "Номенклатура перегружаемых грузов - нефть.",
            },
            {
                "id": 2,
                "fact_type": "cargo_type",
                "display_value": "нефтепродукты",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 20,
                "fragment_text": "ликвидация разливов нефти и нефтепродуктов",
            },
        ]

        field = build_secondary_cargo_types_field(facts)

        self.assertEqual(field["values"], ["нефть"])

    def test_customer_ranking_prefers_customer_fragment_over_designer(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "customer",
                "display_value": "ООО «Бюро экологического проектирования»",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "fragment_text": "Материалы разработаны ООО «Бюро экологического проектирования»",
            },
            {
                "id": 2,
                "fact_type": "customer",
                "display_value": "ООО «ПК-1»",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 20,
                "fragment_text": "Сведения о заказчике: Наименование юридического лица ООО «ПК-1»",
            },
        ]

        field = build_single_value_field(facts, "customer")

        self.assertEqual(field["value"], "ООО «ПК-1»")

    def test_customer_card_field_prefers_notice_when_extracted_customer_is_weak_designer_context(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "customer",
                "display_value": "ООО «НовоморНИИпроект»",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "fragment_text": (
                    "Задание на проектирование, утвержденное Заказчиком. "
                    "Программа изысканий утвержденная ООО «НовоморНИИпроект»."
                ),
            }
        ]

        field = build_customer_card_field(
            facts,
            "",
            "Зерновой Терминальный комплекс Тамань",
        )

        self.assertEqual(
            field["value"],
            "Зерновой Терминальный комплекс Тамань",
        )

    def test_customer_card_field_does_not_prefer_short_weak_notice_customer(self) -> None:
        facts = [
            {
                "id": 1,
                "fact_type": "customer",
                "display_value": "АО «ГТ Морстрой»",
                "confidence": "medium",
                "is_project_total": 0,
                "fragment_id": 10,
                "fragment_text": (
                    "Основные проектные решения разработаны Генеральной проектной "
                    "организацией – Заказчиком, АО «ГТ Морстрой»."
                ),
            }
        ]

        field = build_customer_card_field(facts, "", "лтта")

        self.assertEqual(field["value"], "АО «ГТ Морстрой»")

    def test_port_normalization_strips_city_tail_from_title_capture(self) -> None:
        self.assertEqual(normalize_port_name("Архангельск в г"), "Архангельск")
        self.assertEqual(normalize_port_name("Архангельск в"), "Архангельск")

    def test_port_normalization_handles_trailing_parenthesis_and_adjectival_port(self) -> None:
        self.assertEqual(normalize_port_name("Советская Гавань)"), "Советская Гавань")
        self.assertEqual(normalize_port_name("Анадырского морского порта"), "Анадырь")
        self.assertEqual(normalize_port_name("Певекского морского порта"), "Певек")

    def test_extract_port_names_keeps_multi_port_service_area(self) -> None:
        ports = extract_port_names(
            "Месторасположение намечаемой деятельности: Акватория морских портов Кавказ, Темрюк, Тамань, Керчь."
        )

        self.assertEqual(ports, ["Кавказ", "Темрюк", "Тамань", "Керчь"])

        bullet_ports = extract_port_names(
            "Месторасположение намечаемой деятельности:\n"
            "– Акватория морского порта Приморск,\n"
            "– Акватория морского порта Усть-Луга,\n"
            "– Акватория морского порта Высоцк,\n"
            "– Акватория морского порта Выборг,\n"
            "– Акватория морского порта Калининград."
        )

        self.assertEqual(bullet_ports, ["Приморск", "Усть-Луга", "Высоцк", "Выборг", "Калининград"])

    def test_extract_object_location_accepts_activity_label(self) -> None:
        location = extract_object_location(
            "Место реализации деятельности: 682848, Россия, Хабаровский край, г. Советская Гавань, "
            "Набережная, 31а - Советско-Гаванская нефтебаза."
        )

        self.assertIn("Советская Гавань", location or "")
        self.assertIn("Советско-Гаванская нефтебаза", location or "")

    def test_multiline_customer_name_is_not_truncated_at_line_break(self) -> None:
        customer = extract_customer_name(
            "Заказчик: Государственное бюджетное учреждение «Дирекция по выполнению\n"
            "природоохранных программ и экологического образования».\nПочтовый адрес: г. Владикавказ"
        )

        self.assertEqual(
            customer,
            "Государственное бюджетное учреждение «Дирекция по выполнению природоохранных программ и экологического образования»",
        )

    def test_service_profile_filters_out_terminal_berth_summary(self) -> None:
        rows = [
            {
                "id": 1,
                "fragment_id": 10,
                "fact_type": "berths_summary",
                "display_value": "Причал 1",
                "raw_text": "Причал 1",
                "confidence": "medium",
                "is_project_total": 0,
                "document_type": "pz",
                "document_role_rank": "primary",
            },
            {
                "id": 2,
                "fragment_id": 20,
                "fact_type": "service_area_summary",
                "display_value": "У всех причалов порта",
                "raw_text": "У всех причалов порта",
                "confidence": "medium",
                "is_project_total": 0,
                "document_type": "pz",
                "document_role_rank": "primary",
            },
        ]

        primary = filter_primary_profile_facts(rows, "service_company")

        self.assertEqual([row["fact_type"] for row in primary], ["service_area_summary"])

    def test_additional_findings_contains_profile_card_for_service_project(self) -> None:
        rows = [
            {
                "id": 1,
                "fragment_id": 10,
                "fact_type": "service_operation_summary",
                "display_value": "Перегрузка нефтепродуктов и бункеровка судов",
                "raw_text": "Перегрузка нефтепродуктов и бункеровка судов",
                "confidence": "medium",
                "is_project_total": 0,
                "document_type": "pz",
                "document_role_rank": "primary",
            },
            {
                "id": 2,
                "fragment_id": 20,
                "fact_type": "service_area_summary",
                "display_value": "В границах морских портов Санкт-Петербург, Усть-Луга",
                "raw_text": "В границах морских портов Санкт-Петербург, Усть-Луга",
                "confidence": "medium",
                "is_project_total": 0,
                "document_type": "pz",
                "document_role_rank": "primary",
            },
        ]

        field = build_additional_findings_field(rows, [], "service_company")

        self.assertEqual(field["profile_card"]["profile_type"], "service_company")
        self.assertIn("service_operation_summary", field["profile_card"]["fields"])
        self.assertIn("service_area_summary", field["profile_card"]["fields"])

    def test_secondary_evidence_field_excludes_noisy_summary_facts(self) -> None:
        rows = [
            {
                "id": 1,
                "fragment_id": 10,
                "fact_type": "cargo_type",
                "fact_subtype": None,
                "raw_text": "зерн",
                "normalized_value_json": {"value": "зерн"},
                "display_value": "зерн",
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "document_type": "ovos",
                "document_role_rank": "primary",
            },
            {
                "id": 2,
                "fragment_id": 20,
                "fact_type": "equipment_summary",
                "fact_subtype": None,
                "raw_text": "длинный аварийный регламент",
                "normalized_value_json": {"summary": "длинный аварийный регламент"},
                "display_value": "длинный аварийный регламент",
                "unit": None,
                "confidence": "medium",
                "is_project_total": 0,
                "document_type": "ovos",
                "document_role_rank": "primary",
            },
        ]

        field = build_secondary_evidence_field(rows)

        self.assertIsNotNone(field)
        assert field is not None
        self.assertEqual(len(field["values"]), 1)
        self.assertEqual(field["values"][0]["fact_type"], "cargo_type")

    def test_non_typical_profile_is_marked_generically(self) -> None:
        result = detect_project_profile_hint(
            "Обоснование хозяйственной деятельности при эксплуатации рейдов приплава и причалов",
            [],
            "terminal_core",
            "terminal",
        )

        self.assertEqual(result["profile_type"], "unknown_other")
        self.assertEqual(result["reason"], "Non_typical")
        self.assertEqual(result["requires_custom_schema"], 1)

    def test_cargo_extraction_skips_waste_container_noise(self) -> None:
        cargos = extract_cargo_types(
            "снятие твердых отходов (твердый мусор и пищевые отходы в контейнерах).",
            section_type="cargo",
        )

        self.assertNotIn("контейнер", cargos)

    def test_period_exploitation_capacity_can_be_card_worthy(self) -> None:
        row = {
            "fact_type": "annual_capacity",
            "unit": "тыс. т/год",
            "is_project_total": 1,
        }
        text = (
            "2.2.1 Период эксплуатации. Проектный грузооборот комплекса составляет "
            "12 000 тыс. тонн в год. Номенклатура перегружаемых грузов - нефть."
        ).lower()

        self.assertTrue(is_capacity_fact_card_worthy(row, text))

    def test_cargo_card_gate_skips_oil_spill_safety_context(self) -> None:
        from ovos_monitor.pipeline.document_pipeline import is_cargo_fact_card_worthy

        text = (
            "при выполнении грузовых операций с нефтью и нефтепродуктами должны "
            "выставляться боновые заграждения для локализации возможных зон разлива"
        ).lower()

        self.assertFalse(is_cargo_fact_card_worthy(text, "cargo"))

    def test_capacity_fragment_with_explicit_cargo_nomenclature_allows_cargo_fact(self) -> None:
        from ovos_monitor.pipeline.fragment_classifier import classify_project_fragment

        annotation = classify_project_fragment(
            fragment_text=(
                "2.2.1.1 Грузооборот. Проектный грузооборот комплекса составляет "
                "12 000 тыс. тонн в год. Номенклатура перегружаемых грузов - нефть."
            ),
            selection_reason="section_primary:capacity",
            parse_quality="descriptive",
            section_heading="2.2.1.1 Грузооборот",
            section_type="capacity",
            document_role_rank="primary",
        )

        self.assertEqual(annotation.topic_primary, "capacity")
        self.assertIn("cargo_type", annotation.fact_candidate_types)


if __name__ == "__main__":
    unittest.main()
