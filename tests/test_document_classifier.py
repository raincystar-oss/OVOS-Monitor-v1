from __future__ import annotations

import sqlite3
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.document_classifier import (
    DocumentClassificationInput,
    classify_document,
    summarize_announcement_classification,
)


class DocumentClassifierTests(unittest.TestCase):
    def test_classifies_primary_pz_document(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="Tom_1_PZ.pdf",
                announcement_title="Реконструкция зернового терминала",
                metadata_text="Пояснительная записка. Терминал. Грузооборот.",
                preview_text="Пояснительная записка\nОбщие сведения\nЗаказчик\nМесто расположения\nМощность терминала",
                clean_text="1 Общие сведения\nЗаказчик\nМесто расположения\nОписание технологического процесса\nГрузооборот",
            )
        )
        self.assertEqual(result.document_type, "pz")
        self.assertEqual(result.document_role_rank, "primary")
        self.assertEqual(result.project_scope_hint, "terminal_core")
        self.assertEqual(result.profile_hint, "terminal")

    def test_classifier_normalizes_common_ocr_splits_before_scoring(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="Tom_1_PZ.pdf",
                announcement_title=(
                    "\u0420\u0435\u043a\u043e\u043d\u0441\u0442\u0440\u0443 "
                    "\u043a\u0446\u0438\u044f \u043f\u0440\u0438\u0447\u0430\u043b\u0430"
                ),
                metadata_text=(
                    "\u041f\u043e\u044f\u0441\u043d\u0438 "
                    "\u0442\u0435\u043b\u044c\u043d\u0430\u044f "
                    "\u0437\u0430\u043f\u0438\u0441\u043a\u0430. "
                    "\u041f\u0440\u043e\u0435\u043a "
                    "\u0442\u043d\u0430\u044f \u0434\u043e\u043a\u0443\u043c\u0435\u043d\u0442\u0430\u0446\u0438\u044f. "
                    "\u0413\u0440\u0443\u0437\u043e \u043e\u0431\u043e\u0440\u043e\u0442."
                ),
                preview_text=(
                    "\u0413\u0438\u0434\u0440\u043e "
                    "\u0442\u0435\u0445\u043d\u0438\u0447\u0435\u0441\u043a\u043e\u0435 "
                    "\u0441\u043e\u043e\u0440\u0443\u0436\u0435\u043d\u0438\u0435. "
                    "\u041f\u0440\u0438\u0447\u0430\u043b\u044c "
                    "\u043d\u044b\u0439 \u0444\u0440\u043e\u043d\u0442."
                ),
                clean_text=(
                    "\u041e\u043f\u0438\u0441\u0430\u043d\u0438\u0435 "
                    "\u0442\u0435\u0440\u043c\u0438\u043d\u0430\u043b\u0430. "
                    "\u0413\u043e\u0434\u043e\u0432\u043e\u0439 "
                    "\u0433\u0440\u0443\u0437\u043e \u043e\u0431\u043e\u0440\u043e\u0442."
                ),
            )
        )

        self.assertEqual(result.document_type, "pz")
        self.assertEqual(result.project_scope_hint, "berth_or_hydrotechnical")
        self.assertEqual(result.profile_hint, "terminal")

    def test_classifies_plrn_as_low_priority(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="PLRN_plan.pdf",
                announcement_title="План предупреждения и ликвидации разливов нефти",
                metadata_text="ПЛРН, силы и средства ЛАРН",
                preview_text="План предупреждения и ликвидации разливов нефти. Боновые заграждения.",
                clean_text="Сценарии разлива нефти. Нефтесборное оборудование. Силы и средства ЛАРН.",
            )
        )
        self.assertEqual(result.document_type, "plrn")
        self.assertEqual(result.document_role_rank, "exclude_from_primary_profile")
        self.assertEqual(result.project_scope_hint, "environmental_safety")
        self.assertEqual(result.profile_hint, "infra_support")

    def test_mlrn_filename_overrides_internal_pz_markers(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="Том_13_2_МЛРН_Инв_106843.pdf",
                announcement_title="Рейдовый перегрузочный комплекс на акватории морского порта Мурманск",
                metadata_text="",
                preview_text="Пояснительная записка. Мероприятия для плана предупреждения и ликвидации разливов нефти.",
                clean_text="Пояснительная записка. Сценарии разлива нефти. Силы и средства ЛАРН.",
            )
        )

        self.assertEqual(result.document_type, "plrn")
        self.assertEqual(result.document_role_rank, "exclude_from_primary_profile")

    def test_service_volume_filenames_override_internal_pz_markers(self) -> None:
        cases = [
            ("Том_13_1_ГОЧС_Инв_106842.pdf", "gchs"),
            ("Том_13_3_ПБ_Инв_106844.pdf", "pb"),
            ("Том_10_ТБЭ_Инв_106838.pdf", "tbe"),
        ]
        for file_name, expected_type in cases:
            with self.subTest(file_name=file_name):
                result = classify_document(
                    DocumentClassificationInput(
                        file_name=file_name,
                        announcement_title="Рейдовый перегрузочный комплекс",
                        metadata_text="",
                        preview_text="Пояснительная записка. Общие сведения.",
                        clean_text="Пояснительная записка. Общие сведения о проекте.",
                    )
                )

                self.assertEqual(result.document_type, expected_type)
                self.assertEqual(result.document_role_rank, "exclude_from_primary_profile")

    def test_moos_filename_overrides_internal_pz_markers(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="Том_8_1_МООС-ПЗ_Инв_106845_goal.pdf",
                announcement_title="Рейдовый перегрузочный комплекс",
                metadata_text="",
                preview_text="Пояснительная записка. Мероприятия по охране окружающей среды.",
                clean_text="Пояснительная записка. Охрана окружающей среды.",
            )
        )

        self.assertEqual(result.document_type, "oos")
        self.assertEqual(result.document_role_rank, "secondary")

    def test_ovos_text_part_is_not_false_pos(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="3-25-П-ОВОС Том 2.1 Текстовая часть_goal.pdf",
                announcement_title="Поддержание проектных глубин в морском порту",
                metadata_text="ОВОС. Оценка воздействия на окружающую среду. Текстовая часть.",
                preview_text="Оценка воздействия на окружающую среду\nОписание намечаемой деятельности\nПоддержание глубин",
                clean_text="После реализации работ выполняется эксплуатационное дноуглубление. Описание намечаемой деятельности.",
            )
        )
        self.assertNotEqual(result.document_type, "pos")
        self.assertEqual(result.document_type, "ovos")
        self.assertEqual(result.document_role_rank, "primary")
        self.assertEqual(result.project_scope_hint, "dredging")

    def test_tkr_filename_is_technology_not_false_pos(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="908-23-2.1-pd-tkr1.1_goal.pdf",
                announcement_title="Реконструкция зернового терминала",
                metadata_text="Технологические решения. Терминал. Грузооборот.",
                preview_text="Описание технологического процесса\nСостав объекта\nОборудование",
                clean_text="Технологические решения предусматривают перегрузку зерна через судопогрузчик.",
            )
        )
        self.assertEqual(result.document_type, "tx")
        self.assertEqual(result.document_role_rank, "primary")

    def test_engineering_survey_subvolume_is_not_business_justification(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="Раздел ПД No4 Подраздел 1 300.ПД,69.24-К.pdf",
                announcement_title="Реконструкция причала №34 в морском порту Архангельск",
                metadata_text="Проектная документация. Инженерно-геологические изыскания.",
                preview_text="ИГЭ. Скважины. Глина. Слой мощностью 0,2-0,8 м.",
                clean_text=(
                    "Инженерно-геологические условия. ИГЭ № 3 представлен глиной. "
                    "Скважины вскрыли слой мощностью 0,2-0,8 м. Морской порт Архангельск."
                ),
            )
        )

        self.assertNotEqual(result.document_type, "business_justification")

    def test_technical_part_is_not_plrn_from_generic_spill_word(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="Раздел ПД No6 300.ПД.69.24-ТР.pdf",
                announcement_title="Реконструкция причала №34 в морском порту Архангельск",
                metadata_text="Технологические решения. Причал. Морской порт.",
                preview_text="Технические решения. Причальное сооружение. Отвод поверхностных вод.",
                clean_text="Раздел содержит технические решения реконструкции причала и инженерных сетей.",
            )
        )

        self.assertNotEqual(result.document_type, "plrn")

    def test_narrow_tkr_subvolume_is_secondary(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="908-23-2.1-pd-tkr4.2.pdf",
                announcement_title="Усиление подходной эстакады и устройство дополнительной линии отгрузки",
                metadata_text="Технологические решения. Подраздел инженерных решений.",
                preview_text="Технологические решения сооружений перегрузки зерна",
                clean_text="Раздел содержит частные технологические решения и оборудование.",
            )
        )
        self.assertEqual(result.document_type, "tx")
        self.assertEqual(result.document_role_rank, "secondary")

    def test_real_pos_marker_still_excluded(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="908-23-2.1-pd-pos1.pdf",
                announcement_title="Реконструкция зернового терминала",
                metadata_text="Раздел ПОС. Проект организации строительства.",
                preview_text="Проект организации строительства",
                clean_text="Проект организации строительства. Календарный план строительства.",
            )
        )
        self.assertEqual(result.document_type, "pos")
        self.assertEqual(result.document_role_rank, "exclude_from_primary_profile")

    def test_notice_document_is_excluded_from_primary_profile(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="EXCLUDE_Уведомление_Ленинградская_область_ООО_ССК.docx",
                announcement_title="Экологическое обоснование хозяйственной деятельности ООО ССК",
                metadata_text="Уведомление о проведении общественных обсуждений",
                preview_text="Уведомление. Общественные обсуждения. Заказчик ООО ССК.",
                clean_text="Уведомление о проведении общественных обсуждений объекта экологической экспертизы.",
            )
        )
        self.assertEqual(result.document_type, "notice")
        self.assertEqual(result.document_role_rank, "exclude_from_primary_profile")

    def test_ovos_with_public_discussion_words_is_not_notice(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="hashed_material_goal.pdf",
                announcement_title="3-я очередь расширения Новороссийского зернового терминала",
                metadata_text="",
                preview_text=(
                    "Проектная документация. Подраздел 1. Оценка воздействия на окружающую среду. "
                    "Сведения о заказчике. Общественные обсуждения."
                ),
                clean_text=(
                    "Раздел 10. Оценка воздействия на окружающую среду. "
                    "1.1 Сведения о заказчике. Место размещения объекта. "
                    "Терминальный комплекс по перегрузке зерновых грузов. "
                    "Общественные обсуждения проводятся в установленном порядке."
                ),
            )
        )

        self.assertNotEqual(result.document_type, "notice")
        self.assertEqual(result.document_role_rank, "primary")

    def test_ovos_with_spill_words_is_not_plrn(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="hashed_ovos_goal.pdf",
                announcement_title="Терминальный комплекс по перегрузке зерновых грузов",
                metadata_text="",
                preview_text="Оценка воздействия на окружающую среду. Сведения о заказчике.",
                clean_text=(
                    "Проектная документация. Оценка воздействия на окружающую среду. "
                    "1.1 Сведения о заказчике. Место размещения объекта. "
                    "В разделе также приведены мероприятия по ликвидации возможных разливов нефти "
                    "и нефтепродуктов."
                ),
            )
        )

        self.assertNotEqual(result.document_type, "plrn")
        self.assertEqual(result.document_role_rank, "primary")

    def test_ovos_appendix_is_secondary_not_primary(self) -> None:
        result = classify_document(
            DocumentClassificationInput(
                file_name="3-25-П-ОВОС Оценка воздействия на окружающую среду (ОВОС). Приложения_goal.pdf",
                announcement_title="Поддержание проектных глубин на акватории причалов",
                metadata_text="ОВОС. Приложения.",
                preview_text="Оценка воздействия на окружающую среду. Приложения. Письма и согласования.",
                clean_text="Оценка воздействия на окружающую среду. Приложения. Расчеты загрязнения атмосферы. Письма согласующих органов.",
            )
        )
        self.assertEqual(result.document_type, "ovos")
        self.assertEqual(result.document_role_rank, "secondary")

    def test_summarizes_document_set_and_scope(self) -> None:
        summary = summarize_announcement_classification(
            [
                {
                    "document_type": "business_justification",
                    "document_role_rank": "primary",
                    "project_scope_hint": "service_project",
                    "profile_hint": "terminal",
                },
                {
                    "document_type": "ovos",
                    "document_role_rank": "primary",
                    "project_scope_hint": "service_project",
                    "profile_hint": "terminal",
                },
            ],
            announcement_title="Бункеровка судов в морском порту",
        )
        self.assertEqual(summary.document_set_type, "business_justification")
        self.assertEqual(summary.project_scope_type, "service_project")
        self.assertEqual(summary.profile_type, "terminal")

    def test_summarizes_project_docs_to_normalized_document_set(self) -> None:
        summary = summarize_announcement_classification(
            [
                {
                    "document_type": "pz",
                    "document_role_rank": "primary",
                    "project_scope_hint": "terminal_core",
                    "profile_hint": "terminal",
                },
                {
                    "document_type": "ovos",
                    "document_role_rank": "primary",
                    "project_scope_hint": "terminal_core",
                    "profile_hint": "terminal",
                },
            ],
            announcement_title="Р РµРєРѕРЅСЃС‚СЂСѓРєС†РёСЏ С‚РµСЂРјРёРЅР°Р»Р°",
        )
        self.assertEqual(summary.document_set_type, "project_documentation")

    def test_summarizes_environmental_source_to_normalized_document_set(self) -> None:
        summary = summarize_announcement_classification(
            [
                {
                    "document_type": "ovos",
                    "document_role_rank": "primary",
                    "project_scope_hint": "terminal_core",
                    "profile_hint": "terminal",
                },
                {
                    "document_type": "oos",
                    "document_role_rank": "secondary",
                    "project_scope_hint": "terminal_core",
                    "profile_hint": "terminal",
                },
            ],
            announcement_title="РћР±РѕСЃРЅРѕРІР°РЅРёРµ С…РѕР·СЏР№СЃС‚РІРµРЅРЅРѕР№ РґРµСЏС‚РµР»СЊРЅРѕСЃС‚Рё",
        )
        self.assertEqual(summary.document_set_type, "environmental_justification")

    def test_summarizes_larn_to_normalized_document_set(self) -> None:
        summary = summarize_announcement_classification(
            [
                {
                    "document_type": "plrn",
                    "document_role_rank": "exclude_from_primary_profile",
                    "project_scope_hint": "environmental_safety",
                    "profile_hint": "infra_support",
                }
            ],
            announcement_title="РџР»Р°РЅ Р›РђР Рќ",
        )
        self.assertEqual(summary.document_set_type, "plarn_larn")

    def test_summarizes_dredging_scope_over_berth_mentions(self) -> None:
        summary = summarize_announcement_classification(
            [
                {
                    "document_type": "pz",
                    "document_role_rank": "primary",
                    "project_scope_hint": "dredging",
                    "profile_hint": "infra_support",
                },
                {
                    "document_type": "oos",
                    "document_role_rank": "secondary",
                    "project_scope_hint": "berth_or_hydrotechnical",
                    "profile_hint": "terminal",
                },
            ],
            announcement_title="Эксплуатационное дноуглубление и поддержание глубин у причалов",
        )
        self.assertEqual(summary.project_scope_type, "dredging")

    def test_summary_ignores_non_relevant_scope_rows(self) -> None:
        summary = summarize_announcement_classification(
            [
                {
                    "document_type": "business_justification",
                    "document_role_rank": "primary",
                    "project_scope_hint": "berth_or_hydrotechnical",
                    "profile_hint": "terminal",
                    "is_relevant": 0,
                },
                {
                    "document_type": "pz",
                    "document_role_rank": "primary",
                    "project_scope_hint": "dredging",
                    "profile_hint": "infra_support",
                    "is_relevant": 1,
                },
                {
                    "document_type": "ovos",
                    "document_role_rank": "secondary",
                    "project_scope_hint": "dredging",
                    "profile_hint": "infra_support",
                    "is_relevant": 1,
                },
            ],
            announcement_title="Поддержанию проектных глубин на акватории причалов",
        )
        self.assertEqual(summary.project_scope_type, "dredging")
        self.assertEqual(summary.profile_type, "infra_support")


class SchemaClassificationColumnsTests(unittest.TestCase):
    def test_schema_contains_new_classification_columns(self) -> None:
        conn = sqlite3.connect(":memory:")
        try:
            initialize_schema(conn)
            document_text_columns = {row[1] for row in conn.execute("PRAGMA table_info(document_texts)").fetchall()}
            project_card_columns = {row[1] for row in conn.execute("PRAGMA table_info(project_cards)").fetchall()}
            fragment_columns = {row[1] for row in conn.execute("PRAGMA table_info(document_fragments)").fetchall()}
        finally:
            conn.close()

        for column in {
            "document_type",
            "document_role_rank",
            "project_scope_hint",
            "profile_hint",
            "classification_confidence",
            "classification_reason",
            "classification_signals_json",
        }:
            self.assertIn(column, document_text_columns)

        for column in {"document_set_type", "project_scope_type", "profile_type"}:
            self.assertIn(column, project_card_columns)

        for column in {
            "fragment_kind",
            "fragment_format",
            "topic_primary",
            "topic_secondary_json",
            "fragment_role",
            "source_scope",
            "fact_candidate_types_json",
            "fact_extraction_mode",
            "brief_extractive",
            "brief_status",
            "evidence_priority",
            "evidence_reason",
            "llm_action",
            "fragment_confidence",
        }:
            self.assertIn(column, fragment_columns)

    def test_schema_normalizes_legacy_document_set_type_values(self) -> None:
        conn = sqlite3.connect(":memory:")
        try:
            initialize_schema(conn)
            conn.execute(
                """
                INSERT INTO project_cards (
                    announcement_id, project_title, project_title_source,
                    document_set_type, project_profile_type, project_profile_confidence,
                    card_confidence, last_updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    1,
                    "project",
                    "test",
                    "business_justification_plus_ovos",
                    "terminal_project",
                    "high",
                    "medium",
                    "2026-05-12T00:00:00+00:00",
                ),
            )
            conn.execute(
                """
                INSERT INTO project_cards (
                    announcement_id, project_title, project_title_source,
                    document_set_type, project_profile_type, project_profile_confidence,
                    card_confidence, last_updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    2,
                    "project",
                    "test",
                    "larn_plan",
                    "plarn_project",
                    "high",
                    "medium",
                    "2026-05-12T00:00:00+00:00",
                ),
            )
            initialize_schema(conn)
            rows = {
                int(row[0]): row[1]
                for row in conn.execute(
                    "SELECT announcement_id, document_set_type FROM project_cards ORDER BY announcement_id"
                ).fetchall()
            }
        finally:
            conn.close()

        self.assertEqual(rows[1], "business_justification")
        self.assertEqual(rows[2], "plarn_larn")


if __name__ == "__main__":
    unittest.main()
