from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
from pathlib import Path
import unittest

from openpyxl import load_workbook

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.db import initialize_schema
from ovos_monitor.export.m7_excel_export import (
    PROJECTS_COLUMNS,
    build_document_review_rows,
    build_evidence_pack_rows,
    build_project_rows,
    build_quality_summary_rows,
    build_quality_report_rows,
    classify_evidence_tier,
    classify_table_candidate,
    evaluate_export_evidence_row,
    export_m7_classification_review,
    recommend_table_review_action,
)


class M7EvidencePackTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)
        self._insert_base_project()

    def tearDown(self) -> None:
        self.conn.close()
        self.tempdir.cleanup()

    def test_classifies_evidence_tiers(self) -> None:
        self.assertEqual(
            classify_evidence_tier(
                document_type="tx",
                document_role_rank="primary",
                evidence_use="card_fact",
                fact_type="cargo_type",
                has_fact=True,
                is_duplicate=False,
            ),
            "primary_fact",
        )
        self.assertEqual(
            classify_evidence_tier(
                document_type="ovos",
                document_role_rank="primary",
                evidence_use="card_fact",
                fact_type="cargo_type",
                has_fact=True,
                is_duplicate=False,
            ),
            "secondary_evidence",
        )

    def test_stale_exclude_filename_does_not_hide_current_primary_evidence(self) -> None:
        row = {
            "document_name": "EXCLUDE_primary_tx.pdf",
            "document_type": "tx",
            "document_role_rank": "primary",
            "evidence_tier": "primary_fact",
            "fragment_role": "core_evidence",
            "evidence_priority": "must_include",
            "topic_primary": "cargo",
            "fact_type": "cargo_type",
            "fragment_text_full": (
                "РџСЂРѕРµРєС‚РѕРј РїСЂРµРґСѓСЃРјРѕС‚СЂРµРЅРѕ "
                "СЃС‚СЂРѕРёС‚РµР»СЊСЃС‚РІРѕ Р»РµРЅС‚РѕС‡РЅС‹С… "
                "РєРѕРЅРІРµР№РµСЂРѕРІ РїРѕ РїРµСЂРµРІР°Р»РєРµ Р·РµСЂРЅР° "
                "РґР»СЏ РѕС‚РіСЂСѓР·РєРё РЅР° РјРѕСЂСЃРєРѕР№ С‚СЂР°РЅСЃРїРѕСЂС‚."
            ),
        }

        review = evaluate_export_evidence_row(row)

        self.assertEqual(review["review_action"], "keep")

    def test_exclude_filename_still_excludes_non_primary_noise(self) -> None:
        row = {
            "document_name": "EXCLUDE_noise.pdf",
            "document_type": "other",
            "document_role_rank": "exclude_from_primary_profile",
            "evidence_tier": "excluded_debug",
            "fragment_role": "noise",
            "evidence_priority": "exclude",
            "topic_primary": "location",
            "fact_type": "",
            "fragment_text_full": "РЎР»СѓС‡Р°Р№РЅС‹Р№ РЅРµСЂРµР»РµРІР°РЅС‚РЅС‹Р№ С„СЂР°РіРјРµРЅС‚.",
        }

        review = evaluate_export_evidence_row(row)

        self.assertEqual(review["review_action"], "exclude")
        self.assertEqual(
            classify_evidence_tier(
                document_type="tx",
                document_role_rank="primary",
                evidence_use="answer_context",
                fact_type=None,
                has_fact=False,
                is_duplicate=False,
            ),
            "answer_context",
        )
        self.assertEqual(
            classify_evidence_tier(
                document_type="ovos",
                document_role_rank="primary",
                evidence_use="card_fact",
                fact_type="equipment_summary",
                has_fact=True,
                is_duplicate=False,
            ),
            "excluded_debug",
        )
        self.assertEqual(
            classify_evidence_tier(
                document_type="ovos",
                document_role_rank="primary",
                evidence_use="card_fact",
                fact_type="line_capacity",
                has_fact=True,
                is_duplicate=False,
            ),
            "secondary_evidence",
        )

    def test_builds_evidence_pack_rows_and_exports_sheet(self) -> None:
        tx_fragment = self._insert_document_with_fragment(
            file_id=101,
            document_type="tx",
            document_role_rank="primary",
            fragment_text="Производственной программой является отгрузка зерна.",
            section_type="cargo",
        )
        ovos_fragment = self._insert_document_with_fragment(
            file_id=102,
            document_type="ovos",
            document_role_rank="primary",
            fragment_text="Прием зерновых грузов с автотранспорта и отгрузка на суда.",
            section_type="cargo",
        )
        context_fragment = self._insert_document_with_fragment(
            file_id=103,
            document_type="tx",
            document_role_rank="primary",
            fragment_text=(
                "Технологическая схема предусматривает прием зерна, подачу груза на конвейер "
                "и последующую отгрузку на судно через судопогрузочную машину."
            ),
            section_type="technology",
        )
        line_capacity_fragment = self._insert_document_with_fragment(
            file_id=104,
            document_type="tx",
            document_role_rank="primary",
            fragment_text="Производительность линии отгрузки составляет 1000 т/час.",
            section_type="capacity",
        )
        self._insert_fact(tx_fragment, "cargo_type", "зерн")
        self._insert_fact(ovos_fragment, "cargo_type", "зерн")
        self._insert_fact(
            line_capacity_fragment,
            "line_capacity",
            "1.0",
            fact_subtype="line_capacity",
            unit="тыс. т/час",
        )

        rows = build_evidence_pack_rows(self.conn, announcement_ids=[320])
        document_rows = build_document_review_rows(self.conn, announcement_ids=[320])
        tiers = [row["evidence_tier"] for row in rows]

        self.assertIn("primary_fact", tiers)
        self.assertIn("secondary_evidence", tiers)
        self.assertIn("answer_context", tiers)
        self.assertEqual(rows[0]["evidence_tier"], "primary_fact")
        self.assertEqual(rows[0]["llm_include"], 1)
        self.assertIn(rows[0]["llm_use"], {"project_card_fact", "answer_context", "secondary_context"})
        self.assertIn("fragment_text_full", rows[0])
        self.assertIn("line_capacity", [row["fact_type"] for row in rows])
        self.assertEqual(len(document_rows), 4)
        self.assertIn(
            {"document_type": "tx", "document_role_rank": "primary", "fragment_count": 1},
            [
                {
                    "document_type": row["document_type"],
                    "document_role_rank": row["document_role_rank"],
                    "fragment_count": row["fragment_count"],
                }
                for row in document_rows
            ],
        )

        output_path = Path(self.tempdir.name) / "m7_review.xlsx"
        export_m7_classification_review(self.conn, output_path, announcement_ids=[320])
        workbook = load_workbook(output_path, read_only=True)

        self.assertIn("evidence_pack", workbook.sheetnames)
        self.assertIn("review_evidence_pack", workbook.sheetnames)
        self.assertIn("rejected_fragments", workbook.sheetnames)
        self.assertIn("table_candidates", workbook.sheetnames)
        self.assertIn("project_cards", workbook.sheetnames)
        self.assertIn("quality_summary", workbook.sheetnames)
        self.assertIn("quality_report", workbook.sheetnames)
        self.assertIn("documents", workbook.sheetnames)
        workbook.close()

    def test_table_candidate_rules_classify_capacity_table(self) -> None:
        result = classify_table_candidate(
            """
            Наименование груза    Ед. изм.    Количество
            Зерновые грузы        тыс. т/год  1200
            Контейнеры            TEU         200000
            """
        )

        self.assertTrue(result["is_table_like"])
        self.assertEqual(result["table_topic_rule"], "capacity_table")
        self.assertEqual(result["table_use_mode_rule"], "table_fact_extractable")

    def test_table_candidate_rules_classify_environmental_noise(self) -> None:
        result = classify_table_candidate(
            """
            Код ФККО      Класс опасности      Количество отходов, т/год
            7 33 100 01   IV                   2,3
            7 33 200 01   V                    0,7
            """
        )

        self.assertTrue(result["is_table_like"])
        self.assertEqual(result["table_topic_rule"], "environmental_table")
        self.assertEqual(result["table_use_mode_rule"], "table_noise")

    def test_table_candidate_rules_classify_engineering_loads_as_noise(self) -> None:
        result = classify_table_candidate(
            """
            Показатель                         Значение
            Нормативная сейсмичность площадки  8 баллов
            Ветровые нагрузки                  II район
            Снеговые нагрузки                  III район
            Класс опасности здания             не категорируется
            """
        )

        self.assertTrue(result["is_table_like"])
        self.assertEqual(result["table_topic_rule"], "noise_table")
        self.assertEqual(result["table_use_mode_rule"], "table_noise")

    def test_table_candidate_rules_classify_navigation_rules_as_noise(self) -> None:
        result = classify_table_candidate(
            """
            №  Участок                         Значение
            1  Районы обязательной лоцманской проводки судов  3151 км - 3125,1 км
            2  Место приема лоцмана            47°02,60 северной широты
            3  Общие правила плавания и стоянки судов  Приказ Минтранса России от 12 ноября 2021 г.
            """
        )

        self.assertTrue(result["is_table_like"])
        self.assertEqual(result["table_topic_rule"], "noise_table")
        self.assertEqual(result["table_use_mode_rule"], "table_noise")

    def test_table_candidate_rules_classify_construction_setup_as_noise(self) -> None:
        result = classify_table_candidate(
            """
            1 Перед началом СМР необходимо
            2 Организовать строительный городок
            3 Выделить монтажные площадки
            4 Обеспечить подвод электроэнергии
            5 Оформить акт о приемке геодезической разбивочной основы
            """
        )

        self.assertTrue(result["is_table_like"])
        self.assertEqual(result["table_topic_rule"], "noise_table")
        self.assertEqual(result["table_use_mode_rule"], "table_noise")

    def test_table_candidate_rules_classify_geodetic_support_as_noise(self) -> None:
        result = classify_table_candidate(
            """
            1  Информация об обеспеченности территории инженерных изысканий  есть
            2  Топографические карты масштаба                         1:200 000
            3  Инженерно-топографические планы масштаба               1:500
            4  Государственная геодезическая сеть                     4 пункта
            """
        )

        self.assertTrue(result["is_table_like"])
        self.assertEqual(result["table_topic_rule"], "noise_table")
        self.assertEqual(result["table_use_mode_rule"], "table_noise")

    def test_table_candidate_rules_classify_electrical_reliability_as_noise(self) -> None:
        result = classify_table_candidate(
            """
            1  Требования к надежности электроснабжения       II категория
            2  Качество электроэнергии по ГОСТ 32144-2013     контроль
            3  Приборы учета электрической энергии            2 шт
            4  Наружное освещение причала                     20 лк
            """
        )

        self.assertTrue(result["is_table_like"])
        self.assertEqual(result["table_topic_rule"], "noise_table")
        self.assertEqual(result["table_use_mode_rule"], "table_noise")

    def test_table_candidate_rules_classify_identity_class_block_as_noise(self) -> None:
        result = classify_table_candidate(
            """
            1  Идентификационные сведения об объекте                         раздел 1.9
            2  Принадлежность к опасным производственным объектам             определяется проектом
            3  Пожарная и взрывопожарная опасность                           определяется проектом
            4  Уровень ответственности зданий и сооружений                    повышенный
            """
        )

        self.assertTrue(result["is_table_like"])
        self.assertEqual(result["table_topic_rule"], "noise_table")
        self.assertEqual(result["table_use_mode_rule"], "table_noise")

    def test_table_review_recommendation_keeps_production_safe(self) -> None:
        self.assertEqual(
            recommend_table_review_action(
                table_use_mode="table_noise",
                current_evidence_action="keep",
                document_role_rank="primary",
            )[0],
            "exclude_table",
        )
        self.assertEqual(
            recommend_table_review_action(
                table_use_mode="table_fact_extractable",
                current_evidence_action="keep",
                document_role_rank="primary",
            )[0],
            "candidate_fact_review",
        )
        self.assertEqual(
            recommend_table_review_action(
                table_use_mode="table_as_evidence",
                current_evidence_action="keep",
                document_role_rank="primary",
            )[0],
            "keep_as_evidence_context",
        )

    def test_production_evidence_pack_excludes_environmental_noise(self) -> None:
        noisy_fragment = self._insert_document_with_fragment(
            file_id=105,
            document_type="tx",
            document_role_rank="primary",
            fragment_text="Годовой расход загрязняющих веществ по источникам выбросов составляет 120 т/год.",
            section_type="capacity",
        )
        self._insert_fact(noisy_fragment, "annual_capacity", "120", unit="тыс. т/год")

        production_rows = build_evidence_pack_rows(self.conn, announcement_ids=[320])
        review_rows = build_evidence_pack_rows(self.conn, announcement_ids=[320], include_rejected=True)

        self.assertEqual(production_rows, [])
        self.assertIn("exclude", [row["review_action"] for row in review_rows])

    def test_production_evidence_pack_excludes_electrical_utility_noise(self) -> None:
        noisy_fragment = self._insert_document_with_fragment(
            file_id=132,
            document_type="tx",
            document_role_rank="primary",
            fragment_text=(
                "Требования к надежности электроснабжения II категория. "
                "Качество электроэнергии по ГОСТ 32144-2013. "
                "Приборы учета электрической энергии и наружное освещение причала "
                "описаны в подразделе инженерных сетей."
            ),
            section_type="berths",
        )

        production_rows = build_evidence_pack_rows(self.conn, announcement_ids=[320])
        review_rows = build_evidence_pack_rows(self.conn, announcement_ids=[320], include_rejected=True)

        self.assertFalse(any(row["fragment_id"] == noisy_fragment for row in production_rows))
        self.assertTrue(any(row["fragment_id"] == noisy_fragment for row in review_rows))

    def test_production_evidence_pack_excludes_stamp_and_legal_appeal_noise(self) -> None:
        stamp_fragment = self._insert_document_with_fragment(
            file_id=133,
            document_type="tx",
            document_role_rank="primary",
            fragment_text=(
                "Утверждаю Заместитель руководителя Федеральной службы. "
                "Подпись, фамилия, инициалы руководителя. Главный инженер проекта. "
                "Данный титульный блок не содержит сведений о терминале."
            ),
            section_type="technology",
        )
        legal_fragment = self._insert_document_with_fragment(
            file_id=134,
            document_type="tx",
            document_role_rank="primary",
            fragment_text=(
                "Судебное обжалование решений контрольного (надзорного) органа, "
                "действий его должностных лиц возможно только после досудебного "
                "обжалования. Основание: Федеральный закон от 31.07.2020 № 248-ФЗ."
            ),
            section_type="vessels",
        )

        production_rows = build_evidence_pack_rows(self.conn, announcement_ids=[320])
        review_rows = build_evidence_pack_rows(self.conn, announcement_ids=[320], include_rejected=True)

        self.assertFalse(any(row["fragment_id"] == stamp_fragment for row in production_rows))
        self.assertFalse(any(row["fragment_id"] == legal_fragment for row in production_rows))
        self.assertTrue(any(row["fragment_id"] == stamp_fragment for row in review_rows))
        self.assertTrue(any(row["fragment_id"] == legal_fragment for row in review_rows))

    def test_production_evidence_pack_excludes_property_rights_and_utility_water_noise(self) -> None:
        rights_fragment = self._insert_document_with_fragment(
            file_id=135,
            document_type="tx",
            document_role_rank="primary",
            fragment_text=(
                "Правопритязания и сведения о наличии поступивших заявлений "
                "о проведении государственной регистрации права, ограничения "
                "права или обременения объекта недвижимости приведены в выписке."
            ),
            section_type="vessels",
        )
        water_fragment = self._insert_document_with_fragment(
            file_id=136,
            document_type="tx",
            document_role_rank="primary",
            fragment_text=(
                "На период строительных работ вода потребуется на производственные "
                "нужды, хозяйственно-бытовые нужды и противопожарные нужды. "
                "Расходы воды на хозяйственно-бытовые потребности рассчитаны отдельно."
            ),
            section_type="equipment",
        )

        production_rows = build_evidence_pack_rows(self.conn, announcement_ids=[320])
        review_rows = build_evidence_pack_rows(self.conn, announcement_ids=[320], include_rejected=True)

        self.assertFalse(any(row["fragment_id"] == rights_fragment for row in production_rows))
        self.assertFalse(any(row["fragment_id"] == water_fragment for row in production_rows))
        self.assertTrue(any(row["fragment_id"] == rights_fragment for row in review_rows))
        self.assertTrue(any(row["fragment_id"] == water_fragment for row in review_rows))

    def test_quality_report_flags_missing_project_card(self) -> None:
        rows = build_quality_report_rows(self.conn, announcement_ids=[320])

        self.assertIn("project_card is missing", [row["issue"] for row in rows])

    def test_quality_report_flags_pending_files_before_card_judgement(self) -> None:
        self.conn.execute(
            """
            INSERT INTO files (id, announcement_id, file_name, file_path, file_ext, score, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (901, 320, "pending.pdf", "pending.pdf", ".pdf", None, "2026-05-05T00:00:00+00:00"),
        )

        rows = build_quality_report_rows(self.conn, announcement_ids=[320])

        self.assertIn("Some files are not processed by M7 yet", [row["issue"] for row in rows])
        counts = [row for row in rows if row["check_name"] == "pipeline_counts"]
        self.assertIn("pending_files=1", counts[0]["metric_value"])

    def test_quality_report_allows_short_numeric_fact_values(self) -> None:
        self._insert_project_card()
        fragment_id = self._insert_document_with_fragment(
            file_id=902,
            document_type="pz",
            document_role_rank="primary",
            fragment_text="Причал №3 используется для обработки судов.",
            section_type="berths",
        )
        self._insert_fact(fragment_id, "berth_number", "3")

        rows = build_quality_report_rows(self.conn, announcement_ids=[320])

        self.assertNotIn("short_fact_value", [row["check_name"] for row in rows])

    def test_quality_report_does_not_require_port_for_inland_river_terminal(self) -> None:
        self._insert_project_card(
            title="РЎС‚СЂРѕРёС‚РµР»СЊСЃС‚РІРѕ С‚РµСЂРјРёРЅР°Р»Р° РЅР° СЂРµРєРµ Р”РѕРЅ",
            object_location={
                "display_value": "\u0423\u0447\u0430\u0441\u0442\u043e\u043a \u043d\u0430 \u0440\u0435\u043a\u0435 \u0414\u043e\u043d, \u0433. \u0420\u043e\u0441\u0442\u043e\u0432-\u043d\u0430-\u0414\u043e\u043d\u0443",
                "source": "object_location",
            },
        )

        rows = build_quality_report_rows(self.conn, announcement_ids=[320])

        port_warnings = [
            row
            for row in rows
            if row["check_name"] == "expected_field_present" and row["expected"] == "port"
        ]
        self.assertEqual(port_warnings, [])

    def test_quality_summary_aggregates_report_and_evidence_rows(self) -> None:
        quality_rows = [
            {
                "announcement_id": 320,
                "project_title": "Test project",
                "project_profile_type": "terminal_project",
                "severity": "info",
                "check_name": "pipeline_counts",
                "metric_value": "documents=2; primary_documents=1; fragments=3; facts=4",
            },
            {
                "announcement_id": 320,
                "project_title": "Test project",
                "project_profile_type": "terminal_project",
                "severity": "warning",
                "check_name": "expected_field_present",
                "metric_value": "",
                "expected": "cargo_types",
            },
        ]
        evidence_rows = [
            {"announcement_id": 320, "project_title": "Test project", "evidence_tier": "primary_fact"},
            {"announcement_id": 320, "project_title": "Test project", "evidence_tier": "answer_context"},
        ]

        rows = build_quality_summary_rows(quality_rows, evidence_rows)

        self.assertEqual(rows[0]["quality_status"], "warning")
        self.assertEqual(rows[0]["primary_documents"], 1)
        self.assertEqual(rows[0]["primary_fact_rows"], 1)
        self.assertEqual(rows[0]["answer_context_rows"], 1)
        self.assertEqual(rows[0]["missing_expected_fields"], "cargo_types")

    def test_project_card_export_uses_compact_schema(self) -> None:
        legacy_columns = {
            "timeline_summary",
            "operating_mode_summary",
            "staff_count_summary",
            "berths_summary",
            "warehouses_summary",
            "rail_summary",
            "vessels_summary",
            "equipment_summary",
            "additional_findings",
        }

        self.assertTrue(legacy_columns.isdisjoint(PROJECTS_COLUMNS))
        self.assertIn("service_ports", PROJECTS_COLUMNS)
        self.assertIn("profile_note", PROJECTS_COLUMNS)

    def test_service_project_export_separates_service_ports_from_terminal_port(self) -> None:
        now = "2026-05-05T00:00:00+00:00"
        profile_card = {
            "fields": {
                "service_operation_summary": {"summary": "бункеровка судов"},
                "service_area_summary": {"summary": "акватории портов и рейды"},
                "ports": {
                    "values": ["Большой порт Санкт-Петербург", "Усть-Луга"],
                    "display": "Большой порт Санкт-Петербург; Усть-Луга",
                },
            }
        }
        self.conn.execute(
            """
            INSERT INTO project_cards (
                announcement_id, project_title, project_title_source, port_json,
                additional_findings_json, project_profile_type, project_profile_confidence,
                card_confidence, last_updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                320,
                "Бункеровка судов",
                "announcement",
                json.dumps(
                    {
                        "values": ["Большой порт Санкт-Петербург", "Усть-Луга"],
                        "display": "Большой порт Санкт-Петербург; Усть-Луга",
                    },
                    ensure_ascii=False,
                ),
                json.dumps({"profile_card": profile_card}, ensure_ascii=False),
                "service_company",
                "medium",
                "medium",
                now,
            ),
        )

        rows = build_project_rows(self.conn, announcement_id=320)

        self.assertEqual(rows[0]["port"], "Большой порт Санкт-Петербург; Усть-Луга")
        self.assertEqual(rows[0]["service_ports"], "Большой порт Санкт-Петербург; Усть-Луга")
        self.assertEqual(rows[0]["service_operation_type"], "бункеровка судов")
        self.assertEqual(rows[0]["service_area"], "акватории портов и рейды")

    def test_service_project_export_prefers_profile_customer_and_derives_service_area(self) -> None:
        now = "2026-05-05T00:00:00+00:00"
        profile_card = {
            "fields": {
                "customer": {
                    "value": "ООО «СФП»",
                    "display": "ООО «СФП»",
                },
                "ports": {
                    "values": ["Приморск", "Усть-Луга"],
                    "display": "Приморск; Усть-Луга",
                },
            }
        }
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, customer, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                321,
                "test",
                "https://example.test/321",
                "Обоснование хозяйственной деятельности ООО «СФП»",
                "СоюзФлот Порт",
                now,
                now,
            ),
        )
        self.conn.execute(
            """
            INSERT INTO project_cards (
                announcement_id, project_title, project_title_source, customer_json, port_json,
                additional_findings_json, project_profile_type, project_profile_confidence,
                card_confidence, last_updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                321,
                "Обоснование хозяйственной деятельности ООО «СФП»",
                "announcement",
                json.dumps({"value": "СоюзФлот Порт"}, ensure_ascii=False),
                json.dumps({"values": ["Приморск", "Усть-Луга"], "display": "Приморск; Усть-Луга"}, ensure_ascii=False),
                json.dumps({"profile_card": profile_card}, ensure_ascii=False),
                "service_company",
                "medium",
                "medium",
                now,
            ),
        )

        rows = build_project_rows(self.conn, announcement_id=321)

        self.assertEqual(rows[0]["customer"], "ООО «СФП»")
        self.assertEqual(rows[0]["port"], "Приморск; Усть-Луга")
        self.assertEqual(rows[0]["object_location"], "Акватории морских портов Приморск, Усть-Луга.")
        self.assertEqual(rows[0]["service_area"], "Акватории морских портов Приморск, Усть-Луга.")

    def test_project_card_export_prefers_legal_customer_from_title(self) -> None:
        now = "2026-05-05T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, customer, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                322,
                "test",
                "https://example.test/322",
                "Реконструкция причала ООО «Ростовский КХП»",
                "Ростовский КХП",
                now,
                now,
            ),
        )
        self.conn.execute(
            """
            INSERT INTO project_cards (
                announcement_id, project_title, project_title_source, customer_json,
                project_profile_type, project_profile_confidence, card_confidence, last_updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                322,
                "Реконструкция причала ООО «Ростовский КХП»",
                "announcement",
                json.dumps({"value": "Ростовский КХП"}, ensure_ascii=False),
                "terminal_project",
                "medium",
                "medium",
                now,
            ),
        )

        rows = build_project_rows(self.conn, announcement_id=322)

        self.assertEqual(rows[0]["customer"], "ООО «Ростовский КХП»")

    def test_project_card_export_uses_title_ports_for_dredging_profile(self) -> None:
        now = "2026-05-05T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, customer, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                323,
                "test",
                "https://example.test/323",
                "Экологическое обоснование деятельности по поддержанию проектных глубин на акваториях морских портов Большой порт Санкт-Петербург, Пассажирский порт Санкт-Петербург, Усть-Луга, Выборг и Высоцк",
                "ФГУП «Росморпорт»",
                now,
                now,
            ),
        )
        self.conn.execute(
            """
            INSERT INTO project_cards (
                announcement_id, project_title, project_title_source, port_json,
                project_profile_type, project_profile_confidence, card_confidence, last_updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                323,
                "Экологическое обоснование деятельности по поддержанию проектных глубин на акваториях морских портов Большой порт Санкт-Петербург, Пассажирский порт Санкт-Петербург, Усть-Луга, Выборг и Высоцк",
                "announcement",
                json.dumps({"value": "Выборг"}, ensure_ascii=False),
                "dredging_maintenance",
                "medium",
                "medium",
                now,
            ),
        )

        rows = build_project_rows(self.conn, announcement_id=323)

        self.assertEqual(
            rows[0]["port"],
            "Большой порт Санкт-Петербург; Пассажирский порт Санкт-Петербург; Усть-Луга; Высоцк; Выборг",
        )
        self.assertEqual(
            rows[0]["object_location"],
            "Акватории морских портов Большой порт Санкт-Петербург, Пассажирский порт Санкт-Петербург, Усть-Луга, Высоцк, Выборг.",
        )

    def test_project_card_export_formats_numeric_capacity_with_unit(self) -> None:
        now = "2026-05-05T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, customer, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                324,
                "test",
                "https://example.test/324",
                "Терминал с мощностью 240 тыс. т/год",
                "ООО «Тест»",
                now,
                now,
            ),
        )
        self.conn.execute(
            """
            INSERT INTO project_cards (
                announcement_id, project_title, project_title_source, annual_capacity_total_json,
                project_profile_type, project_profile_confidence, card_confidence, last_updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                324,
                "Терминал с мощностью 240 тыс. т/год",
                "announcement",
                json.dumps({"value": 240.0, "unit": "тыс. т/год", "raw": 240.0, "confidence": "high"}, ensure_ascii=False),
                "terminal_project",
                "medium",
                "medium",
                now,
            ),
        )

        rows = build_project_rows(self.conn, announcement_id=324)

        self.assertEqual(rows[0]["annual_capacity_raw"], "240 тыс. т/год")

    def test_service_project_export_prefers_title_multiport_over_weak_profile_port(self) -> None:
        now = "2026-05-05T00:00:00+00:00"
        profile_card = {
            "fields": {
                "ports": {
                    "values": ["Кавказ"],
                    "display": "Кавказ",
                }
            }
        }
        title = "Экологическое обоснование хозяйственной деятельности ООО «Экосистема Крыма» в границах морских портов Кавказ, Темрюк, Тамань и Керчь"
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, customer, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (325, "test", "https://example.test/325", title, "ООО «Экосистема Крыма»", now, now),
        )
        self.conn.execute(
            """
            INSERT INTO project_cards (
                announcement_id, project_title, project_title_source, port_json, additional_findings_json,
                project_profile_type, project_profile_confidence, card_confidence, last_updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                325,
                title,
                "announcement",
                json.dumps({"values": ["Кавказ", "Темрюк", "Тамань", "Керчь"], "display": "Кавказ; Темрюк; Тамань; Керчь"}, ensure_ascii=False),
                json.dumps({"profile_card": profile_card}, ensure_ascii=False),
                "service_company",
                "medium",
                "medium",
                now,
            ),
        )

        rows = build_project_rows(self.conn, announcement_id=325)

        self.assertEqual(rows[0]["port"], "Тамань; Кавказ; Темрюк; Керчь")
        self.assertEqual(rows[0]["service_ports"], "Тамань; Кавказ; Темрюк; Керчь")
        self.assertEqual(rows[0]["object_location"], "Акватории морских портов Тамань, Кавказ, Темрюк, Керчь.")

    def test_service_project_keeps_cargo_volume_capacity_evidence(self) -> None:
        row = {
            "document_name": "service_pz.pdf",
            "document_type": "pz",
            "document_role_rank": "primary",
            "evidence_tier": "answer_context",
            "fragment_role": "core_evidence",
            "evidence_priority": "must_include",
            "project_profile_type": "service_company",
            "topic_primary": "capacity",
            "fact_type": "",
            "fact_unit": "",
            "fragment_text_full": (
                "1.4.3 Данные о планируемой мощности планируемой деятельности, составе и "
                "характеристике производства, номенклатуре выпускаемой продукции (работ, услуг). "
                "Таблица - Номенклатура обрабатываемых грузов. "
                "Планируемый объем перевалки нефтепродуктов составляет 12000 т/год."
            ),
        }

        review = evaluate_export_evidence_row(row)

        self.assertEqual(review["review_action"], "keep")

    def test_service_project_still_excludes_auxiliary_capacity_noise(self) -> None:
        row = {
            "document_name": "service_pz.pdf",
            "document_type": "pz",
            "document_role_rank": "primary",
            "evidence_tier": "answer_context",
            "fragment_role": "core_evidence",
            "evidence_priority": "must_include",
            "project_profile_type": "service_company",
            "topic_primary": "capacity",
            "fact_type": "",
            "fact_unit": "",
            "fragment_text_full": (
                "В проекте предусмотрена подача сжатого воздуха от компрессорной станции. "
                "Производительность компрессорной станции Q=4 м3/мин, рабочее давление 0,6 МПа."
            ),
        }

        review = evaluate_export_evidence_row(row)

        self.assertEqual(review["review_action"], "exclude")

    def test_service_project_keeps_cargo_operation_and_short_table_rows(self) -> None:
        operation_row = {
            "document_name": "service_pz.pdf",
            "document_type": "pz",
            "document_role_rank": "primary",
            "evidence_tier": "answer_context",
            "fragment_role": "core_evidence",
            "evidence_priority": "must_include",
            "project_profile_type": "service_company",
            "topic_primary": "cargo",
            "fact_type": "",
            "fact_unit": "",
            "fragment_text_full": (
                "Основной целью является перевозка светлых нефтепродуктов морским грузовым "
                "транспортом с последующей выгрузкой на нефтебазу, судно или необорудованный берег."
            ),
        }
        table_row = {
            **operation_row,
            "fragment_text_full": (
                "7 Топливо судовое маловязкое, вид 1 - - - - - - Наливной "
                "ИТОГО топлива в целом: 1000 Морской порт Находка"
            ),
        }

        operation_review = evaluate_export_evidence_row(operation_row)
        table_review = evaluate_export_evidence_row(table_row)

        self.assertEqual(operation_review["review_action"], "keep")
        self.assertEqual(table_review["review_action"], "keep")

    def _insert_base_project(self) -> None:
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
                "Test project",
                "2026-05-05T00:00:00+00:00",
                "2026-05-05T00:00:00+00:00",
                "2026-05-05T00:00:00+00:00",
            ),
        )

    def _insert_project_card(
        self,
        *,
        title: str = "Test project",
        object_location: dict[str, str] | None = None,
    ) -> None:
        now = "2026-05-05T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO project_cards (
                announcement_id, project_title, project_title_source,
                project_profile_type, project_profile_confidence,
                card_confidence, object_location_json, last_updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                320,
                title,
                "announcement",
                "terminal_project",
                "medium",
                "medium",
                json.dumps(object_location, ensure_ascii=False) if object_location else None,
                now,
            ),
        )

    def _insert_document_with_fragment(
        self,
        *,
        file_id: int,
        document_type: str,
        document_role_rank: str,
        fragment_text: str,
        section_type: str,
    ) -> int:
        now = "2026-05-05T00:00:00+00:00"
        self.conn.execute(
            """
            INSERT INTO files (id, announcement_id, file_name, file_path, file_ext, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (file_id, 320, f"doc_{file_id}.pdf", f"doc_{file_id}.pdf", ".pdf", now),
        )
        cursor = self.conn.execute(
            """
            INSERT INTO document_texts (
                announcement_id, file_id, document_name, document_path, parse_status,
                has_text, is_relevant, document_type, document_role_rank, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                320,
                file_id,
                f"doc_{file_id}.pdf",
                f"doc_{file_id}.pdf",
                "parsed",
                1,
                1,
                document_type,
                document_role_rank,
                now,
                now,
            ),
        )
        document_text_id = int(cursor.lastrowid)
        cursor = self.conn.execute(
            """
            INSERT INTO document_fragments (
                document_text_id, announcement_id, file_id, fragment_index, fragment_text,
                selection_reason, parse_quality, inline_blocks_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                document_text_id,
                320,
                file_id,
                0,
                fragment_text,
                "section_first",
                "text",
                json.dumps({"section_type": section_type, "section_heading": section_type}),
                now,
            ),
        )
        return int(cursor.lastrowid)

    def _insert_fact(
        self,
        fragment_id: int,
        fact_type: str,
        value: str,
        *,
        fact_subtype: str | None = None,
        unit: str | None = None,
    ) -> None:
        now = "2026-05-05T00:00:00+00:00"
        row = self.conn.execute(
            "SELECT document_text_id FROM document_fragments WHERE id = ?",
            (fragment_id,),
        ).fetchone()
        self.conn.execute(
            """
            INSERT INTO document_facts (
                document_text_id, fragment_id, announcement_id, fact_type, fact_subtype,
                raw_text, normalized_value_json, display_value, unit, time_scope, confidence,
                is_project_total, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                int(row["document_text_id"]),
                fragment_id,
                320,
                fact_type,
                fact_subtype,
                value,
                json.dumps({"value": value}),
                value,
                unit,
                "unknown",
                "medium",
                0,
                now,
            ),
        )


if __name__ == "__main__":
    unittest.main()
