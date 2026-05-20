from __future__ import annotations

import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.document_pipeline import (
    CandidateFragment,
    PersistedFragment,
    detect_summary_fact_type,
    extract_annual_capacities,
    extract_cargo_types,
    extract_facts_from_fragment,
    extract_location_role_facts,
    extract_customer_name,
    clean_object_location_value,
    normalize_location_value,
    extract_organization_role_facts,
    extract_port_names,
    normalize_extracted_text_for_rules,
    select_target_fragments,
    summarize_fragment,
)
from ovos_monitor.pipeline.document_structure import (
    evidence_use_for_section,
    extract_document_sections,
    fact_gate_for_section,
    should_select_section,
)


class DocumentStructureTests(unittest.TestCase):
    def test_common_ocr_normalization_is_reused_across_rule_extractors(self) -> None:
        text = (
            "\u0420\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d\u0438\u0435: "
            "\u0432 \u043c\u043e\u0440\u0441\u043a \u043e\u0433\u043e "
            "\u043f\u043e\u0440\u0442\u0430, "
            "\u0433. \u0410\u0440\u0445\u0430\u043d\u0433\u0435\u043b\u044c\u0441\u043a, "
            "\u0421\u043e\u043b\u043e\u043c\u0431\u0430\u043b\u044c\u0441\u043a\u0438\u0439 "
            "\u0442\u0435\u0440\u0440\u0438\u0442\u043e \u0440\u0438\u0430\u043b\u044c\u043d\u044b\u0439 "
            "\u043e\u043a\u0440\u0443\u0433. "
            "\u041e\u0441\u043d\u043e\u0432\u043d\u044b\u0435 "
            "\u0432\u0438\u0434\u044b \u0433\u0440\u0443\u0437\u043e\u0432: "
            "\u043a\u043e\u043d \u0442\u0435\u0439 \u043d\u0435\u0440\u044b, "
            "\u043c\u0435\u0442\u0430\u043b\u043b\u043e \u043f\u0440\u043e\u0434\u0443\u043a\u0446\u0438\u044f. "
            "\u0413\u043e\u0434\u043e\u0432\u043e\u0439 \u0433\u0440\u0443\u0437\u043e "
            "\u043e\u0431\u043e\u0440\u043e\u0442: 443 \u0442\u044b\u0441. "
            "\u0442\u043e\u043d\u043d."
        )

        normalized = normalize_extracted_text_for_rules(text)

        self.assertIn("\u0442\u0435\u0440\u0440\u0438\u0442\u043e\u0440\u0438\u0430\u043b\u044c\u043d\u044b\u0439", normalized)
        self.assertIn("\u043c\u043e\u0440\u0441\u043a\u043e\u0433\u043e \u043f\u043e\u0440\u0442\u0430", normalized)
        self.assertIn("\u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435\u0440\u044b", normalized)
        self.assertIn("\u043c\u0435\u0442\u0430\u043b\u043b\u043e\u043f\u0440\u043e\u0434\u0443\u043a\u0446\u0438\u044f", normalized)
        self.assertIn("\u0433\u0440\u0443\u0437\u043e\u043e\u0431\u043e\u0440\u043e\u0442", normalized)
        self.assertIn("\u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435\u0440", extract_cargo_types(text.lower(), section_type="capacity"))
        self.assertEqual(extract_annual_capacities(text)[0]["value"], 443.0)
        self.assertEqual(
            normalize_extracted_text_for_rules(
                "\u0434\u043d\u043e \u0443\u0433\u043b\u0443\u0431\u043b\u0435\u043d\u0438\u044f, "
                "\u0433\u0438\u0434\u0440\u043e \u0442\u0435\u0445\u043d\u0438\u0447\u0435\u0441\u043a\u043e\u0433\u043e "
                "\u0441\u043e\u043e\u0440\u0443 \u0436\u0435\u043d\u0438\u044f, "
                "\u043f\u0440\u0438 \u0447\u0430\u043b\u044c \u043d\u044b\u0439 "
                "\u0444\u0440\u043e\u043d\u0442"
            ),
            "\u0434\u043d\u043e\u0443\u0433\u043b\u0443\u0431\u043b\u0435\u043d\u0438\u044f, "
            "\u0433\u0438\u0434\u0440\u043e\u0442\u0435\u0445\u043d\u0438\u0447\u0435\u0441\u043a\u043e\u0433\u043e "
            "\u0441\u043e\u043e\u0440\u0443\u0436\u0435\u043d\u0438\u044f, "
            "\u043f\u0440\u0438\u0447\u0430\u043b\u044c\u043d\u044b\u0439 "
            "\u0444\u0440\u043e\u043d\u0442",
        )

    def test_extracts_and_classifies_target_sections(self) -> None:
        text = """1 Общие сведения
Проектируемый объект расположен в морском порту Тамань.

5 Сведения о проектной мощности линейного объекта
Реализация проекта обеспечивает перевалку зерновых грузов в объеме не менее 7,5 млн. тонн в год.
Производительность дополнительной линии отгрузки составляет 1000 тонн/час.

8 Общественные обсуждения
Уведомление о проведении общественных обсуждений.
"""
        sections = extract_document_sections(text)

        self.assertGreaterEqual(len(sections), 3)
        self.assertIn("location", {section.section_type for section in sections})
        self.assertIn("capacity", {section.section_type for section in sections})
        self.assertIn("public_discussion", {section.section_type for section in sections})

    def test_section_selection_keeps_primary_capacity_and_skips_public_discussion(self) -> None:
        sections = extract_document_sections(
            """5 Сведения о проектной мощности
Грузооборот нефтепродуктов составляет 240 000 т/год.

9 Общественные обсуждения
Уведомление о проведении общественных обсуждений.
"""
        )

        decisions = {
            section.section_type: should_select_section(
                section,
                document_type="pz",
                document_role_rank="primary",
            )[0]
            for section in sections
        }
        self.assertTrue(decisions["capacity"])
        self.assertFalse(decisions["public_discussion"])

    def test_section_first_fragment_selection_keeps_metadata(self) -> None:
        fragments = select_target_fragments(
            """5 Сведения о проектной мощности линейного объекта
Реконструируемый терминал предназначен для перевалки зерновых грузов.
Объем перевалки составляет не менее 7,5 млн. тонн в год.
Производительность дополнительной линии отгрузки 1000 тонн/час.

10 Список использованных источников
СП 1.1.1. ГОСТ 2.2.2.
""",
            document_type="pz",
            document_role_rank="primary",
        )

        self.assertEqual(len(fragments), 1)
        self.assertEqual(fragments[0].section_type, "capacity")
        self.assertIn("section_first", fragments[0].selection_reason)

    def test_secondary_ovos_does_not_select_appendix_letters_as_project_evidence(self) -> None:
        fragments = select_target_fragments(
            """Государственное унитарное предприятие «Водоканал Ленинградской области»
188800, Ленинградская область, г. Выборг. Телефон 8(812)403-00-53.

В ответ на Ваше письмо сообщаем сведения о водоохранных зонах.
Объект: экологическое обоснование хозяйственной деятельности по поддержанию проектных глубин.
""",
            document_type="ovos",
            document_role_rank="secondary",
        )

        self.assertEqual(fragments, [])

    def test_toc_rows_are_not_selected(self) -> None:
        fragments = select_target_fragments(
            """5. Сведения о проектной мощности линейного объекта .............................................................. 4

6. Показатели и характеристики технологического оборудования ..................................................... 5
""",
            document_type="tx",
            document_role_rank="secondary",
        )

        self.assertEqual(fragments, [])

    def test_fact_gate_allows_only_primary_target_sections(self) -> None:
        self.assertEqual(
            fact_gate_for_section(document_role_rank="primary", section_type="capacity"),
            (True, "allowed_primary_section"),
        )
        allowed, reason = fact_gate_for_section(document_role_rank="secondary", section_type="capacity")
        self.assertFalse(allowed)
        self.assertEqual(reason, "document_role_not_primary")
        self.assertEqual(
            evidence_use_for_section(document_role_rank="secondary", section_type="capacity"),
            "secondary_context",
        )

    def test_cargo_fact_extraction_is_blocked_outside_cargo_sections(self) -> None:
        text_low = "\u043d\u0435\u0444\u0442\u0435\u043f\u0440\u043e\u0434\u0443\u043a\u0442 \u0443\u0433\u043e\u043b\u044c \u0446\u0435\u043c\u0435\u043d\u0442"

        self.assertEqual(extract_cargo_types(text_low, section_type="location"), [])
        self.assertEqual(extract_cargo_types(text_low, section_type="cargo"), [])

        cargo_context = "\u043f\u0435\u0440\u0435\u0432\u0430\u043b\u043a\u0430 \u043d\u0435\u0444\u0442\u0435\u043f\u0440\u043e\u0434\u0443\u043a\u0442\u043e\u0432 \u043d\u0430 \u0442\u0435\u0440\u043c\u0438\u043d\u0430\u043b\u0435"
        self.assertIn(
            "\u043d\u0435\u0444\u0442\u0435\u043f\u0440\u043e\u0434\u0443\u043a\u0442\u044b",
            extract_cargo_types(cargo_context, section_type="cargo"),
        )

    def test_cargo_fact_extraction_accepts_capacity_list_context(self) -> None:
        text_low = (
            "\u043c\u043e\u0449\u043d\u043e\u0441\u0442\u044c - 1 \u043c\u043b\u043d \u0442, "
            "\u0432 \u0442.\u0447. \u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435\u0440\u044b - 200 \u0442\u044b\u0441. \u0442"
        )

        self.assertIn("\u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435\u0440", extract_cargo_types(text_low, section_type="capacity"))

    def test_cargo_fact_extraction_accepts_named_cargo_list_with_ocr_split(self) -> None:
        text_low = (
            "\u0433\u043e\u0434\u043e\u0432\u043e\u0439 \u0433\u0440\u0443\u0437\u043e\u043e\u0431\u043e\u0440\u043e\u0442: 443 \u0442\u044b\u0441. \u0442\u043e\u043d\u043d "
            "\u043e\u0441\u043d\u043e\u0432\u043d\u044b\u0435 \u0432\u0438\u0434\u044b \u0433\u0440\u0443\u0437\u043e\u0432: "
            "\u043c\u0435\u0442\u0430\u043b\u043b\u043e\u043f\u0440\u043e\u0434\u0443\u043a\u0446\u0438\u044f, "
            "\u0436\u0435\u043b\u0435\u0437\u043e\u0431\u0435\u0442\u043e\u043d\u043d\u044b\u0435 \u0438\u0437\u0434\u0435\u043b\u0438\u044f, "
            "\u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435 \u0440\u044b, "
            "\u0438\u043d\u0435\u0440\u0442\u043d\u044b\u0435 \u043c\u0430\u0442\u0435\u0440\u0438\u0430\u043b\u044b"
        )

        cargo_types = extract_cargo_types(text_low, section_type="capacity")

        self.assertIn("\u043c\u0435\u0442\u0430\u043b\u043b\u043e\u043f\u0440\u043e\u0434\u0443\u043a\u0446\u0438\u044f", cargo_types)
        self.assertIn("\u0436\u0435\u043b\u0435\u0437\u043e\u0431\u0435\u0442\u043e\u043d\u043d\u044b\u0435 \u0438\u0437\u0434\u0435\u043b\u0438\u044f", cargo_types)
        self.assertIn("\u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435\u0440", cargo_types)
        self.assertIn("\u0438\u043d\u0435\u0440\u0442\u043d\u044b\u0435 \u043c\u0430\u0442\u0435\u0440\u0438\u0430\u043b\u044b", cargo_types)

    def test_cargo_fact_extraction_accepts_generic_cargo_classes(self) -> None:
        text_low = "комплекс предназначен для перевалки насыпных и наливных грузов мощностью 2 млн тонн в год"

        cargo_types = extract_cargo_types(text_low, section_type="cargo")

        self.assertIn("насыпные грузы", cargo_types)
        self.assertIn("наливные грузы", cargo_types)

    def test_cargo_fact_extraction_accepts_general_cargo_operation(self) -> None:
        text_low = "результатом деятельности проектируемого причала является погрузка на суда генеральных грузов"

        self.assertIn("генеральные грузы", extract_cargo_types(text_low, section_type="technology"))

    def test_cargo_fact_extraction_accepts_inert_cargo_operation(self) -> None:
        text_low = "причал инертных грузов предназначен для перевалки инертных грузов с водного транспорта"

        self.assertIn("инертные материалы", extract_cargo_types(text_low, section_type="project_description"))

    def test_cargo_fact_extraction_accepts_fishery_storage_context(self) -> None:
        text_low = (
            "комплекс включает холодильное помещение вместимостью 25 тыс. т продукции из водных "
            "биологических ресурсов и перегрузку живого краба в рефрижераторные контейнеры"
        )

        cargo_types = extract_cargo_types(text_low, section_type="project_description")

        self.assertIn("водные биоресурсы", cargo_types)
        self.assertIn("краб", cargo_types)

    def test_cargo_fact_extraction_skips_geology_layers(self) -> None:
        text_low = (
            "игэ 3 глина мягкопластичная вскрыта в районе скважин 2, 3, 4 "
            "и залегает в виде слоя мощностью 1,1 - 4,6 м"
        )

        self.assertEqual(extract_cargo_types(text_low, section_type="cargo"), [])

    def test_annual_capacity_extracts_tons_and_container_units(self) -> None:
        text = (
            "\u041e\u0431\u0449\u0438\u0439 \u0433\u043e\u0434\u043e\u0432\u043e\u0439 \u0433\u0440\u0443\u0437\u043e\u043e\u0431\u043e\u0440\u043e\u0442 "
            "\u0441\u043e\u0441\u0442\u0430\u0432\u043b\u044f\u0435\u0442 1,5 \u043c\u043b\u043d \u0442\u043e\u043d\u043d \u0432 \u0433\u043e\u0434, "
            "\u0432 \u0442.\u0447. \u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435\u0440\u044b - 200 \u0442\u044b\u0441. TEU."
        )

        capacities = extract_annual_capacities(text)

        self.assertIn(
            {"value": 1500.0, "unit": "\u0442\u044b\u0441. \u0442/\u0433\u043e\u0434", "role": "project_total"},
            [{key: item[key] for key in ("value", "unit", "role")} for item in capacities],
        )
        self.assertIn(
            {"value": 200000.0, "unit": "TEU/year", "role": "cargo_specific"},
            [{key: item[key] for key in ("value", "unit", "role")} for item in capacities],
        )

    def test_annual_capacity_normalizes_million_tons_to_thousand_tons(self) -> None:
        capacities = extract_annual_capacities(
            "\u0413\u0440\u0443\u0437\u043e\u043e\u0431\u043e\u0440\u043e\u0442 \u043e\u0431\u044a\u0435\u043a\u0442\u0430 - 12,0 \u043c\u043b\u043d \u0442\u043e\u043d\u043d/\u0433\u043e\u0434."
        )

        self.assertIn(
            {"value": 12000.0, "unit": "\u0442\u044b\u0441. \u0442/\u0433\u043e\u0434", "role": "project_total"},
            [{key: item[key] for key in ("value", "unit", "role")} for item in capacities],
        )

    def test_annual_capacity_skips_static_container_yard_count(self) -> None:
        text = "Контейнерная площадка на 400 рефрижераторных контейнеров для хранения продукции"

        capacities = extract_annual_capacities(text)

        self.assertEqual([item for item in capacities if item["unit"] == "containers/year"], [])

    def test_annual_capacity_distinguishes_line_capacity(self) -> None:
        capacities = extract_annual_capacities(
            "\u041f\u0440\u043e\u0438\u0437\u0432\u043e\u0434\u0438\u0442\u0435\u043b\u044c\u043d\u043e\u0441\u0442\u044c "
            "\u043b\u0438\u043d\u0438\u0438 \u043e\u0442\u0433\u0440\u0443\u0437\u043a\u0438 1000 \u0442/\u0447\u0430\u0441."
        )

        self.assertEqual(capacities[0]["role"], "line_capacity")
        self.assertEqual(capacities[0]["unit"], "\u0442\u044b\u0441. \u0442/\u0447\u0430\u0441")

    def test_line_capacity_is_stored_as_separate_fact_type(self) -> None:
        item = PersistedFragment(
            fragment_id=1,
            fragment=CandidateFragment(
                fragment_text=(
                    "\u041f\u0440\u043e\u0438\u0437\u0432\u043e\u0434\u0438\u0442\u0435\u043b\u044c\u043d\u043e\u0441\u0442\u044c "
                    "\u043b\u0438\u043d\u0438\u0438 \u043e\u0442\u0433\u0440\u0443\u0437\u043a\u0438 1000 \u0442/\u0447\u0430\u0441."
                ),
                char_start=0,
                char_end=None,
                selection_reason="section_first",
                parse_quality="text",
                section_type="capacity",
            ),
        )

        facts = extract_facts_from_fragment(item, announcement_id=320)

        self.assertIn("line_capacity", [fact.fact_type for fact in facts])
        self.assertNotIn("annual_capacity", [fact.fact_type for fact in facts])

    def test_summary_fact_display_is_compact_but_raw_text_is_preserved(self) -> None:
        long_fragment = (
            "\u041f\u0440\u043e\u0435\u043a\u0442\u043e\u043c "
            "\u043f\u0440\u0435\u0434\u0443\u0441\u043c\u043e\u0442\u0440\u0435\u043d\u043e "
            "\u0441\u0442\u0440\u043e\u0438\u0442\u0435\u043b\u044c\u0441\u0442\u0432\u043e "
            "\u043c\u043e\u0440\u0441\u043a\u043e\u0433\u043e "
            "\u0442\u0435\u0440\u043c\u0438\u043d\u0430\u043b\u0430 "
            "\u0434\u043b\u044f "
            "\u043f\u0435\u0440\u0435\u0433\u0440\u0443\u0437\u043a\u0438 "
            "\u0437\u0435\u0440\u043d\u043e\u0432\u044b\u0445 "
            "\u0433\u0440\u0443\u0437\u043e\u0432. "
            + "\u0414\u043e\u043f\u043e\u043b\u043d\u0438\u0442\u0435\u043b\u044c\u043d\u043e "
            "\u043e\u043f\u0438\u0441\u0430\u043d\u044b "
            "\u0442\u0435\u0445\u043d\u043e\u043b\u043e\u0433\u0438\u0447\u0435\u0441\u043a\u0438\u0435 "
            "\u043e\u043f\u0435\u0440\u0430\u0446\u0438\u0438 "
            * 12
        )
        item = PersistedFragment(
            fragment_id=10,
            fragment=CandidateFragment(
                fragment_text=long_fragment,
                char_start=0,
                char_end=None,
                selection_reason="section_first",
                parse_quality="text",
                section_type="project_description",
            ),
        )

        facts = extract_facts_from_fragment(item, announcement_id=320)
        summaries = [fact for fact in facts if fact.fact_type.endswith("_summary")]

        self.assertTrue(summaries)
        self.assertLessEqual(len(summarize_fragment(long_fragment)), 240)
        self.assertLessEqual(len(summaries[0].display_value or ""), 240)
        self.assertEqual(summaries[0].raw_text, long_fragment)

    def test_annual_capacity_skips_table_stamp_single_t_noise(self) -> None:
        capacities = extract_annual_capacities(
            "\u041f\u0440\u043e\u0442\u044f\u0436\u0435\u043d\u043d\u043e\u0441\u0442\u044c 2230,65 \u0422\u0440\u0430\u043d\u0441\u043f\u043e\u0440\u0442. "
            "1134707001120 \u0422"
        )

        self.assertEqual(capacities, [])

    def test_annual_capacity_skips_small_unscaled_tons(self) -> None:
        self.assertEqual(extract_annual_capacities("24,49 \u0442"), [])

    def test_annual_capacity_skips_reservoir_count_units(self) -> None:
        self.assertEqual(
            extract_annual_capacities("предусматриваются накопительные резервуары в количестве 2 штук"),
            [],
        )

    def test_annual_capacity_detects_daily_capacity(self) -> None:
        capacities = extract_annual_capacities(
            "\u041c\u0430\u043a\u0441\u0438\u043c\u0430\u043b\u044c\u043d\u0430\u044f "
            "\u0441\u0443\u0442\u043e\u0447\u043d\u0430\u044f "
            "\u043f\u0440\u043e\u0438\u0437\u0432\u043e\u0434\u0438\u0442\u0435\u043b\u044c\u043d\u043e\u0441\u0442\u044c "
            "14000 \u0442\u043e\u043d\u043d."
        )

        self.assertEqual(capacities[0]["unit"], "\u0442\u044b\u0441. \u0442/\u0441\u0443\u0442\u043a\u0438")

    def test_annual_capacity_annual_period_overrides_nearby_daily_words(self) -> None:
        capacities = extract_annual_capacities(
            "Суточная производительность указана отдельно. Грузооборот составляет 12 000 тыс. тонн в год."
        )

        self.assertIn(
            {"value": 12000.0, "unit": "тыс. т/год"},
            [{key: item[key] for key in ("value", "unit")} for item in capacities],
        )

    def test_annual_capacity_skips_vessel_deadweight_values(self) -> None:
        text = (
            "На рейдовом комплексе используются танкеры: танкер-челнок дедвейтом до 70 тыс. тонн, "
            "танкер-отвозчик дедвейтом до 200 тыс. тонн, танкер-накопитель дедвейтом до 340 тыс. тонн. "
            "Грузооборот комплекса - 12 000 тыс. тонн в год."
        )

        capacities = extract_annual_capacities(text)

        self.assertEqual(
            [{key: item[key] for key in ("value", "unit", "role")} for item in capacities],
            [{"value": 12000.0, "unit": "тыс. т/год", "role": "project_total"}],
        )

    def test_annual_capacity_skips_environmental_monthly_and_storage_noise(self) -> None:
        self.assertEqual(
            extract_annual_capacities(
                "В атмосферу выделяется суммарное количество загрязняющих веществ 9530,035 т/год."
            ),
            [],
        )
        self.assertEqual(
            extract_annual_capacities(
                "Количество грузов, перевозимое в среднем за месяц: Qср.мес = 60976 тонн/месяц."
            ),
            [],
        )
        storage_case = extract_annual_capacities(
            "Техническая база позволяет принимать до 12000 т в сутки, вместимость элеватора составляет 190 тыс. тонн зерна."
        )
        self.assertEqual(
            [{key: item[key] for key in ("value", "unit", "role", "cargo_hint")} for item in storage_case],
            [{"value": 12.0, "unit": "тыс. т/сутки", "role": "line_capacity", "cargo_hint": "зерновые грузы"}],
        )

    def test_annual_capacity_skips_vessel_table_tons_without_annual_period(self) -> None:
        capacities = extract_annual_capacities(
            "12500 т 1 Несамоходное. В таблице приведены типы судов необходимой мощности и грузоподъемности."
        )

        self.assertEqual(capacities, [])

    def test_annual_capacity_marks_general_calculated_turnover_as_project_total(self) -> None:
        capacities = extract_annual_capacities(
            "Общий расчетный грузооборот, принятый в проекте - до 400 тыс. т./год, из них шлак - 63 950 т/год."
        )

        self.assertEqual(capacities[0]["role"], "project_total")
        self.assertEqual(capacities[0]["value"], 400.0)
        self.assertEqual(capacities[1]["role"], "cargo_specific")
        self.assertEqual(capacities[1]["cargo_hint"], "инертные материалы")

    def test_summary_detection_skips_environmental_and_electrical_noise(self) -> None:
        from ovos_monitor.pipeline.document_pipeline import detect_summary_fact_type

        environmental = (
            "\u041e\u0431\u0440\u0430\u0431\u043e\u0442\u043a\u0443 \u043f\u0440\u043e\u0431 "
            "\u0444\u0438\u0442\u043e\u043f\u043b\u0430\u043d\u043a\u0442\u043e\u043d\u0430 "
            "\u043f\u0440\u043e\u0432\u043e\u0434\u0438\u043b\u0438 \u043f\u043e "
            "\u043c\u0435\u0442\u043e\u0434\u0430\u043c \u0433\u0438\u0434\u0440\u043e\u0431\u0438\u043e\u043b\u043e\u0433\u0438\u0447\u0435\u0441\u043a\u0438\u0445 "
            "\u0438 \u0440\u044b\u0431\u043e\u0445\u043e\u0437\u044f\u0439\u0441\u0442\u0432\u0435\u043d\u043d\u044b\u0445 "
            "\u0438\u0441\u0441\u043b\u0435\u0434\u043e\u0432\u0430\u043d\u0438\u0439."
        )
        electrical = (
            "\u041f\u0440\u0438\u0431\u043e\u0440\u044b \u0443\u0447\u0435\u0442\u0430 "
            "\u044d\u043b\u0435\u043a\u0442\u0440\u0438\u0447\u0435\u0441\u043a\u043e\u0439 "
            "\u044d\u043d\u0435\u0440\u0433\u0438\u0438, \u0437\u0430\u0437\u0435\u043c\u043b\u0435\u043d\u0438\u0435 "
            "\u0438 \u043c\u043e\u043b\u043d\u0438\u0435\u0437\u0430\u0449\u0438\u0442\u0430."
        )

        self.assertIsNone(detect_summary_fact_type(environmental.lower(), "text"))
        self.assertIsNone(detect_summary_fact_type(electrical.lower(), "text"))

    def test_summary_detection_skips_normative_and_ecology_tables(self) -> None:
        from ovos_monitor.pipeline.document_pipeline import detect_summary_fact_type

        normative = (
            "\u041f\u0440\u0438\u043a\u0430\u0437 \u041c\u0438\u043d\u0442\u0440\u0430\u043d\u0441\u0430 "
            "\u0420\u043e\u0441\u0441\u0438\u0438 \u043e\u0431 \u0443\u0442\u0432\u0435\u0440\u0436\u0434\u0435\u043d\u0438\u0438 "
            "\u043e\u0431\u044f\u0437\u0430\u0442\u0435\u043b\u044c\u043d\u044b\u0445 \u043f\u043e\u0441\u0442\u0430\u043d\u043e\u0432\u043b\u0435\u043d\u0438\u0439 "
            "\u0432 \u043c\u043e\u0440\u0441\u043a\u043e\u043c \u043f\u043e\u0440\u0442\u0443. "
            "\u0420\u0430\u0441\u043f\u043e\u0440\u044f\u0436\u0435\u043d\u0438\u0435 \u043e \u0433\u0440\u0430\u043d\u0438\u0446\u0430\u0445 "
            "\u043f\u043e\u0440\u0442\u0430 \u0438 \u043f\u0440\u0438\u0447\u0430\u043b\u0430\u0445."
        )
        ecology_table = (
            "\u0421\u0442\u0440\u0443\u043a\u0442\u0443\u0440\u043d\u043e\u0435 "
            "\u043f\u043e\u0434\u0440\u0430\u0437\u0434\u0435\u043b\u0435\u043d\u0438\u0435. "
            "\u041d\u043e\u0440\u043c\u0430\u0442\u0438\u0432 \u043e\u0431\u0440\u0430\u0437\u043e\u0432\u0430\u043d\u0438\u044f "
            "\u043e\u0442\u0445\u043e\u0434\u0430, \u0442/\u0447\u0435\u043b. "
            "\u0413\u043e\u0434\u043e\u0432\u043e\u0435 \u043a\u043e\u043b\u0438\u0447\u0435\u0441\u0442\u0432\u043e "
            "\u043e\u0431\u0440\u0430\u0437\u043e\u0432\u0430\u043d\u0438\u044f \u043e\u0442\u0445\u043e\u0434\u0430."
        )

        self.assertIsNone(detect_summary_fact_type(normative.lower(), "text"))
        self.assertIsNone(detect_summary_fact_type(ecology_table.lower(), "text"))

    def test_summary_detection_routes_service_and_dredging_profiles(self) -> None:
        service_area = (
            "1. У всех причалов морского порта Большой порт Санкт-Петербург "
            "за исключением причалов не проходящих по осадке судов. "
            "В границах морского порта Усть-Луга, Приморск, Высоцк."
        )
        service_operation = (
            "ООО планирует осуществлять деятельность по перегрузке нефтепродуктов "
            "и бункеровке судов танкерами-бункеровщиками."
        )
        dredging = (
            "Документация разработана для поддержания проектных глубин "
            "в операционной акватории причалов."
        )

        self.assertEqual(detect_summary_fact_type(service_area.lower(), "text"), "service_area_summary")
        self.assertEqual(detect_summary_fact_type(service_operation.lower(), "text"), "service_operation_summary")
        self.assertEqual(detect_summary_fact_type(dredging.lower(), "text"), "dredging_summary")

    def test_summary_detection_does_not_route_terminal_capacity_to_dredging(self) -> None:
        text_low = (
            "реконструкция причалов терминала предусматривает увеличение проектной мощности "
            "и размещение грузового фронта в операционной акватории"
        )

        self.assertNotEqual(detect_summary_fact_type(text_low, "text"), "dredging_summary")

    def test_port_extraction_cleans_period_tails(self) -> None:
        ports = extract_port_names(
            "\u041f\u0440\u043e\u0433\u043d\u043e\u0437 \u0440\u0430\u0437\u0432\u0438\u0442\u0438\u044f "
            "\u043c\u043e\u0440\u0441\u043a\u043e\u0433\u043e \u043f\u043e\u0440\u0442\u0430: "
            "\u0411\u043e\u043b\u044c\u0448\u043e\u0439 \u043f\u043e\u0440\u0442 "
            "\u0421\u0430\u043d\u043a\u0442 -\u041f\u0435\u0442\u0435\u0440\u0431\u0443\u0440\u0433 "
            "\u0432 \u043f\u0435\u0440\u0438\u043e\u0434 2026-2036 \u0433\u0433."
        )

        self.assertEqual(ports, ["\u0411\u043e\u043b\u044c\u0448\u043e\u0439 \u043f\u043e\u0440\u0442 \u0421\u0430\u043d\u043a\u0442-\u041f\u0435\u0442\u0435\u0440\u0431\u0443\u0440\u0433"])

    def test_port_extraction_cleans_project_assignment_tail(self) -> None:
        ports = extract_port_names(
            "Реконструкция причала № 34 в морском порту Архангельск» "
            "на основании Задания на разработку проектной документации."
        )

        self.assertEqual(ports, ["Архангельск"])

    def test_port_extraction_cleans_administrative_tail(self) -> None:
        ports = extract_port_names(
            "Объект расположен на территории порта Тамань и административно входит "
            "в Темрюкский район Краснодарского края Российской Федерации."
        )

        self.assertEqual(ports, ["Тамань"])

    def test_port_extraction_skips_portal_cranes_and_electrical_rules(self) -> None:
        text = (
            "портальные краны (крановые колонки) имеют один ввод электроснабжения. "
            "ГОСТ «Правила устройства электроустановок»."
        )

        self.assertEqual(extract_port_names(text), [])

    def test_port_extraction_keeps_quoted_service_ports(self) -> None:
        ports = extract_port_names(
            "\u041e\u043a\u0430\u0437\u0430\u043d\u0438\u0435 \u0443\u0441\u043b\u0443\u0433 \u0432 "
            "\u043c\u043e\u0440\u0441\u043a\u0438\u0445 \u043f\u043e\u0440\u0442\u0430\u0445 "
            "\u00ab\u0411\u043e\u043b\u044c\u0448\u043e\u0439 \u043f\u043e\u0440\u0442 \u0421\u0430\u043d\u043a\u0442-\u041f\u0435\u0442\u0435\u0440\u0431\u0443\u0440\u0433\u00bb, "
            "\u00ab\u0423\u0441\u0442\u044c-\u041b\u0443\u0433\u0430\u00bb, "
            "\u00ab\u041f\u0440\u0438\u043c\u043e\u0440\u0441\u043a\u00bb."
        )

        self.assertEqual(
            ports,
            [
                "\u0411\u043e\u043b\u044c\u0448\u043e\u0439 \u043f\u043e\u0440\u0442 \u0421\u0430\u043d\u043a\u0442-\u041f\u0435\u0442\u0435\u0440\u0431\u0443\u0440\u0433",
                "\u0423\u0441\u0442\u044c-\u041b\u0443\u0433\u0430",
                "\u041f\u0440\u0438\u043c\u043e\u0440\u0441\u043a",
            ],
        )

    def test_port_extraction_skips_norms_and_icebreaking_tails(self) -> None:
        self.assertEqual(
            extract_port_names(
                "\u0440\u0435\u0447\u043d\u043e\u0433\u043e \u043f\u043e\u0440\u0442\u0430 "
                "\u0441\u043e\u0433\u043b\u0430\u0441\u043d\u043e \u00ab\u041d\u043e\u0440\u043c "
                "\u0442\u0435\u0445\u043d\u043e\u043b\u043e\u0433\u0438\u0447\u0435\u0441\u043a\u043e\u0433\u043e "
                "\u043f\u0440\u043e\u0435\u043a\u0442\u0438\u0440\u043e\u0432\u0430\u043d\u0438\u044f "
                "\u043f\u043e\u0440\u0442\u043e\u0432 \u043d\u0430 \u0432\u043d\u0443\u0442\u0440\u0435\u043d\u043d\u0438\u0445 "
                "\u0432\u043e\u0434\u043d\u044b\u0445 \u043f\u0443\u0442\u044f\u0445\u00bb"
            ),
            [],
        )
        self.assertEqual(
            extract_port_names(
                "\u0432 \u043f\u043e\u0440\u0442\u0443 \u0410\u0440\u0445\u0430\u043d\u0433\u0435\u043b\u044c\u0441\u043a "
                "\u0435\u0436\u0435\u0433\u043e\u0434\u043d\u043e \u043f\u0440\u043e\u0432\u043e\u0434\u044f\u0442\u0441\u044f "
                "\u043b\u0435\u0434\u043e\u043a\u043e\u043b\u044c\u043d\u044b\u0435 \u0440\u0430\u0431\u043e\u0442\u044b"
            ),
            [],
        )

    def test_port_extraction_skips_transport_and_organization_quotes(self) -> None:
        ports = extract_port_names(
            "\u041e\u0442\u0445\u043e\u0434\u044b \u043f\u0435\u0440\u0435\u0432\u043e\u0437\u044f\u0442\u0441\u044f "
            "\u043c\u043e\u0440\u0441\u043a\u0438\u043c \u0442\u0440\u0430\u043d\u0441\u043f\u043e\u0440\u0442\u043e\u043c. "
            "\u0414\u043e\u0433\u043e\u0432\u043e\u0440 \u043c\u0435\u0436\u0434\u0443 "
            "\u041e\u041e\u041e \u00ab\u0420\u044b\u0431\u043d\u044b\u0439 \u041f\u043e\u0440\u0442\u00bb "
            "\u0438 \u041e\u041e\u041e \u041d\u041f\u0418 \u00ab\u0413\u0438\u0434\u0440\u043e\u0442\u0435\u0445\u043d\u0438\u043a\u0430\u00bb."
        )

        self.assertEqual(ports, [])

    def test_port_extraction_skips_regional_generalization(self) -> None:
        ports = extract_port_names(
            "\u0411\u0443\u043d\u043a\u0435\u0440\u043e\u0432\u043a\u0430 "
            "\u0432 \u0433\u0440\u0430\u043d\u0438\u0446\u0430\u0445 "
            "\u0430\u043a\u0432\u0430\u0442\u043e\u0440\u0438\u0438 "
            "\u043c\u043e\u0440\u0441\u043a\u0438\u0445 \u043f\u043e\u0440\u0442\u043e\u0432 "
            "\u0421\u0435\u0432\u0435\u0440\u043e-\u0417\u0430\u043f\u0430\u0434\u043d\u043e\u0433\u043e "
            "\u0440\u0435\u0433\u0438\u043e\u043d\u0430: "
            "\u0432 \u0433\u0440\u0430\u043d\u0438\u0446\u0430\u0445 "
            "\u043c\u043e\u0440\u0441\u043a\u043e\u0433\u043e \u043f\u043e\u0440\u0442\u0430 "
            "\u00ab\u0423\u0441\u0442\u044c-\u041b\u0443\u0433\u0430\u00bb."
        )

        self.assertEqual(ports, ["\u0423\u0441\u0442\u044c-\u041b\u0443\u0433\u0430"])

    def test_organization_roles_are_separated(self) -> None:
        facts = extract_organization_role_facts(
            "\u0417\u0430\u043a\u0430\u0437\u0447\u0438\u043a \u043f\u0440\u043e\u0435\u043a\u0442\u043d\u044b\u0445 \u0440\u0430\u0431\u043e\u0442: "
            "\u041e\u041e\u041e \u00ab\u0420\u044b\u0431\u043d\u044b\u0439 \u043f\u043e\u0440\u0442\u00bb. "
            "\u0413\u0435\u043d\u0435\u0440\u0430\u043b\u044c\u043d\u044b\u0439 \u043f\u0440\u043e\u0435\u043a\u0442\u0438\u0440\u043e\u0432\u0449\u0438\u043a: "
            "\u041e\u041e\u041e \u041d\u041f\u0418 \u00ab\u0413\u0438\u0434\u0440\u043e\u0442\u0435\u0445\u043d\u0438\u043a\u0430\u00bb. "
            "\u0414\u0435\u044f\u0442\u0435\u043b\u044c\u043d\u043e\u0441\u0442\u044c \u041e\u041e\u041e \u00ab\u0421\u0421\u041a\u00bb "
            "\u043e\u0441\u0443\u0449\u0435\u0441\u0442\u0432\u043b\u044f\u0435\u0442\u0441\u044f \u0432 \u043f\u043e\u0440\u0442\u0430\u0445."
        )

        self.assertIn(("customer", "\u041e\u041e\u041e \u00ab\u0420\u044b\u0431\u043d\u044b\u0439 \u043f\u043e\u0440\u0442\u00bb"), facts)
        self.assertIn(("designer", "\u041e\u041e\u041e \u041d\u041f\u0418 \u00ab\u0413\u0438\u0434\u0440\u043e\u0442\u0435\u0445\u043d\u0438\u043a\u0430\u00bb"), facts)
        self.assertIn(("operator", "\u041e\u041e\u041e \u00ab\u0421\u0421\u041a\u00bb"), facts)

    def test_customer_extraction_keeps_rosmorport_branch(self) -> None:
        text = (
            "\u0417\u0430\u043a\u0430\u0437\u0447\u0438\u043a: "
            "\u0421\u0435\u0432\u0435\u0440\u043e-\u0417\u0430\u043f\u0430\u0434\u043d\u044b\u0439 "
            "\u0431\u0430\u0441\u0441\u0435\u0439\u043d\u043e\u0432\u044b\u0439 "
            "\u0444\u0438\u043b\u0438\u0430\u043b "
            "\u0424\u0413\u0423\u041f \u00ab\u0420\u043e\u0441\u043c\u043e\u0440\u043f\u043e\u0440\u0442\u00bb"
        )

        self.assertEqual(
            extract_customer_name(text),
            "\u0421\u0435\u0432\u0435\u0440\u043e-\u0417\u0430\u043f\u0430\u0434\u043d\u044b\u0439 "
            "\u0431\u0430\u0441\u0441\u0435\u0439\u043d\u043e\u0432\u044b\u0439 "
            "\u0444\u0438\u043b\u0438\u0430\u043b "
            "\u0424\u0413\u0423\u041f \u00ab\u0420\u043e\u0441\u043c\u043e\u0440\u043f\u043e\u0440\u0442\u00bb",
        )
        self.assertIn(
            (
                "customer",
                "\u0421\u0435\u0432\u0435\u0440\u043e-\u0417\u0430\u043f\u0430\u0434\u043d\u044b\u0439 "
                "\u0431\u0430\u0441\u0441\u0435\u0439\u043d\u043e\u0432\u044b\u0439 "
                "\u0444\u0438\u043b\u0438\u0430\u043b "
                "\u0424\u0413\u0423\u041f \u00ab\u0420\u043e\u0441\u043c\u043e\u0440\u043f\u043e\u0440\u0442\u00bb",
            ),
            extract_organization_role_facts(text),
        )

    def test_short_customer_section_is_selected(self) -> None:
        text = (
            "[PAGE 1]\n"
            "\u0417\u0430\u043a\u0430\u0437\u0447\u0438\u043a: "
            "\u0421\u0435\u0432\u0435\u0440\u043e-\u0417\u0430\u043f\u0430\u0434\u043d\u044b\u0439 "
            "\u0431\u0430\u0441\u0441\u0435\u0439\u043d\u043e\u0432\u044b\u0439 "
            "\u0444\u0438\u043b\u0438\u0430\u043b "
            "\u0424\u0413\u0423\u041f \u00ab\u0420\u043e\u0441\u043c\u043e\u0440\u043f\u043e\u0440\u0442\u00bb\n\n"
            "\u0421\u043e\u0434\u0435\u0440\u0436\u0430\u043d\u0438\u0435"
        )

        fragments = select_target_fragments(
            text,
            document_type="oos",
            document_role_rank="secondary",
        )

        self.assertTrue(any("\u0420\u043e\u0441\u043c\u043e\u0440\u043f\u043e\u0440\u0442" in item.fragment_text for item in fragments))

    def test_location_roles_are_separated(self) -> None:
        facts = extract_location_role_facts(
            "\u041f\u0440\u0438\u0447\u0430\u043b\u044b \u2116\u21161-6 \u0440\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d\u044b "
            "\u043d\u0430 \u0437\u0435\u043c\u0435\u043b\u044c\u043d\u043e\u043c \u0443\u0447\u0430\u0441\u0442\u043a\u0435 "
            "\u0441 \u043a\u0430\u0434\u0430\u0441\u0442\u0440\u043e\u0432\u044b\u043c \u043d\u043e\u043c\u0435\u0440\u043e\u043c: "
            "78:15:0008244:47. "
            "\u041c\u0435\u0441\u0442\u043e\u043f\u043e\u043b\u043e\u0436\u0435\u043d\u0438\u0435 "
            "\u0437\u0435\u043c\u0435\u043b\u044c\u043d\u043e\u0433\u043e \u0443\u0447\u0430\u0441\u0442\u043a\u0430: "
            "\u0433. \u0421\u0430\u043d\u043a\u0442-\u041f\u0435\u0442\u0435\u0440\u0431\u0443\u0440\u0433, "
            "\u0423\u0433\u043e\u043b\u044c\u043d\u0430\u044f \u0433\u0430\u0432\u0430\u043d\u044c. "
            "\u0412\u044b\u043f\u043e\u043b\u043d\u044f\u044e\u0442\u0441\u044f \u0440\u0430\u0431\u043e\u0442\u044b "
            "\u0432 \u043e\u043f\u0435\u0440\u0430\u0446\u0438\u043e\u043d\u043d\u043e\u0439 "
            "\u0430\u043a\u0432\u0430\u0442\u043e\u0440\u0438\u0438 \u041f\u0440\u0438\u0447\u0430\u043b\u043e\u0432 \u2116\u21161-6."
        )
        fact_types = {fact_type for fact_type, _ in facts}

        self.assertIn("land_plot", fact_types)
        self.assertIn("site_address", fact_types)
        self.assertIn("water_area", fact_types)

    def test_location_roles_skip_generic_water_area_regulation(self) -> None:
        facts = extract_location_role_facts(
            "Акваторий морских портов Российской Федерации регулируются обязательными "
            "постановлениями и федеральными правилами."
        )

        self.assertNotIn("water_area", {fact_type for fact_type, _ in facts})

    def test_object_location_skips_security_and_picket_noise(self) -> None:
        from ovos_monitor.pipeline.document_pipeline import extract_object_location, is_valid_object_location_value

        self.assertIsNone(extract_object_location("Объект расположено в зоне транспортной безопасности и защищено."))
        self.assertIsNone(extract_object_location("Опоры расположены на отметке 2,0 м в районе пикетов Y21,5."))
        self.assertFalse(
            is_valid_object_location_value(
                "\u0440\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d "
                "\u0432 \u0433\u0440\u0430\u043d\u0438\u0446\u0430\u0445 "
                "\u0437\u043e\u043d\u044b \u0441 "
                "\u043e\u0441\u043e\u0431\u044b\u043c\u0438 "
                "\u0443\u0441\u043b\u043e\u0432\u0438\u044f\u043c\u0438 "
                "\u0438\u0441\u043f\u043e\u043b\u044c\u0437\u043e\u0432\u0430\u043d\u0438\u044f "
                "\u0442\u0435\u0440\u0440\u0438\u0442\u043e\u0440\u0438\u0438"
            )
        )
        self.assertFalse(
            is_valid_object_location_value(
                "\u0440\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d\u0430 "
                "\u043d\u0430 \u0440\u0430\u0441\u0441\u0442\u043e\u044f\u043d\u0438\u0438 "
                "\u043f\u0440\u0438\u043c\u0435\u0440\u043d\u043e 1,0 "
                "\u043a\u043c \u043e\u0442 \u0443\u0447\u0430\u0441\u0442\u043a\u0430 "
                "\u0441\u0442\u0440\u043e\u0438\u0442\u0435\u043b\u044c\u0441\u0442\u0432\u0430"
            )
        )
        self.assertFalse(
            is_valid_object_location_value(
                "\u0440\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d "
                "\u0432 \u0433\u0440\u0430\u043d\u0438\u0446\u0430\u0445 "
                "\u043f\u0440\u0438\u0431\u0440\u0435\u0436\u043d\u043e\u0439 "
                "\u0437\u0430\u0449\u0438\u0442\u043d\u043e\u0439 "
                "\u043f\u043e\u043b\u043e\u0441\u044b "
                "\u0440\u0435\u043a\u0438 \u0414\u043e\u043d, "
                "\u043f\u043b\u043e\u0449\u0430\u0434\u044c "
                "\u0437\u0435\u043c\u0435\u043b\u044c\u043d\u043e\u0433\u043e "
                "\u0443\u0447\u0430\u0441\u0442\u043a\u0430, "
                "\u043f\u043e\u043a\u0440\u044b\u0432\u0430\u0435\u043c\u0430\u044f "
                "\u0437\u043e\u043d\u043e\u0439 \u0441 "
                "\u043e\u0441\u043e\u0431\u044b\u043c\u0438 "
                "\u0443\u0441\u043b\u043e\u0432\u0438\u044f\u043c\u0438 "
                "\u0438\u0441\u043f\u043e\u043b\u044c\u0437\u043e\u0432\u0430\u043d\u0438\u044f "
                "\u0442\u0435\u0440\u0440\u0438\u0442\u043e\u0440\u0438\u0438"
            )
        )
        self.assertFalse(
            is_valid_object_location_value(
                "\u0440\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d "
                "\u043d\u0430 \u0442\u0435\u0440\u0440\u0438\u0442\u043e\u0440\u0438\u0438 "
                "\u043f\u0435\u0440\u0435\u0433\u0440\u0443\u0437\u043e\u0447\u043d\u043e\u0433\u043e "
                "\u043a\u043e\u043c\u043f\u043b\u0435\u043a\u0441\u0430 "
                "\u041e\u041e\u041e \u00ab\u0417\u0422\u041a\u0422\u00bb "
                "(\u0434\u0430\u043b\u0435\u0435 \u043f\u043e "
                "\u0442\u0435\u043a\u0441\u0442\u0443"
            )
        )

    def test_object_location_prefers_specific_location_line(self) -> None:
        from ovos_monitor.pipeline.document_pipeline import extract_object_location

        self.assertIsNone(
            extract_object_location(
                "\u041e\u0431\u044a\u0435\u043a\u0442 "
                "\u0440\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d "
                "\u0432 \u0433\u0440\u0430\u043d\u0438\u0446\u0430\u0445 "
                "\u0437\u0435\u043c\u0435\u043b\u044c\u043d\u043e\u0433\u043e "
                "\u0443\u0447\u0430\u0441\u0442\u043a\u0430."
            )
        )
        self.assertEqual(
            extract_object_location(
                "\u0420\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d\u0438\u0435: "
                "\u0433. \u0410\u0440\u0445\u0430\u043d\u0433\u0435\u043b\u044c\u0441\u043a, "
                "\u0421\u043e\u043b\u043e\u043c\u0431\u0430\u043b\u044c\u0441\u043a\u0438\u0439 "
                "\u0442\u0435\u0440\u0440\u0438\u0442\u043e \u0440\u0438\u0430\u043b\u044c\u043d\u044b\u0439 "
                "\u043e\u043a\u0440\u0443\u0433, \u0443\u043b. "
                "\u0410\u043b\u0435\u043a\u0441\u0430\u043d\u0434\u0440\u0430 "
                "\n"
                "\u041f\u0435\u0442\u0440\u043e\u0432\u0430, 3, \u043a\u043e\u0440\u043f\u0443\u0441 2"
            ),
            "\u0420\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d\u0438\u0435: "
            "\u0433. \u0410\u0440\u0445\u0430\u043d\u0433\u0435\u043b\u044c\u0441\u043a, "
            "\u0421\u043e\u043b\u043e\u043c\u0431\u0430\u043b\u044c\u0441\u043a\u0438\u0439 "
            "\u0442\u0435\u0440\u0440\u0438\u0442\u043e\u0440\u0438\u0430\u043b\u044c\u043d\u044b\u0439 "
            "\u043e\u043a\u0440\u0443\u0433, \u0443\u043b. "
            "\u0410\u043b\u0435\u043a\u0441\u0430\u043d\u0434\u0440\u0430 "
            "\u041f\u0435\u0442\u0440\u043e\u0432\u0430, 3, \u043a\u043e\u0440\u043f\u0443\u0441 2",
        )

    def test_object_location_extracts_land_plot_address_table(self) -> None:
        from ovos_monitor.pipeline.document_pipeline import extract_object_location

        location = extract_object_location(
            "Характеристика земельного участка. Предприятие расположено на земельных участках. "
            "Адрес земельного участка Кадастровый номер земельного участка "
            "г. Ростов-на-Дону, ул. 1-я Луговая, 5 61:44:0062405:49 "
            "г. Ростов-на-Дону, ул. 1-я Луговая, 7 61:44:0060101:21"
        )

        self.assertIn("адреса земельных участков", location)
        self.assertIn("г. Ростов-на-Дону, ул. 1-я Луговая, 5", location)

    def test_object_location_compacts_administrative_port_area_tail(self) -> None:
        value = clean_object_location_value(
            "\u0440\u0430\u0441\u043f\u043e\u043b\u043e\u0436\u0435\u043d "
            "\u043d\u0430 \u044e\u0433\u043e-\u0437\u0430\u043f\u0430\u0434\u043d\u043e\u0439 "
            "\u0447\u0430\u0441\u0442\u0438 "
            "\u0422\u0430\u043c\u0430\u043d\u0441\u043a\u043e\u0433\u043e "
            "\u043f\u043e\u043b\u0443\u043e\u0441\u0442\u0440\u043e\u0432\u0430, "
            "\u043d\u0430 \u043f\u043e\u0431\u0435\u0440\u0435\u0436\u044c\u0435 "
            "\u0427\u0451\u0440\u043d\u043e\u0433\u043e \u043c\u043e\u0440\u044f, "
            "\u043d\u0430 \u0442\u0435\u0440\u0440\u0438\u0442\u043e\u0440\u0438\u0438 "
            "\u043f\u043e\u0440\u0442\u0430 \u0422\u0430\u043c\u0430\u043d\u044c "
            "\u0438 \u0430\u0434\u043c\u0438\u043d\u0438\u0441\u0442\u0440\u0430\u0442\u0438\u0432\u043d\u043e "
            "\u0432\u0445\u043e\u0434\u0438\u0442 \u0432 "
            "\u0422\u0435\u043c\u0440\u044e\u043a\u0441\u043a\u0438\u0439 "
            "\u0440\u0430\u0439\u043e\u043d "
            "\u041a\u0440\u0430\u0441\u043d\u043e\u0434\u0430\u0440\u0441\u043a\u043e\u0433\u043e "
            "\u043a\u0440\u0430\u044f "
            "\u0420\u043e\u0441\u0441\u0438\u0439\u0441\u043a\u043e\u0439 "
            "\u0424\u0435\u0434\u0435\u0440\u0430\u0446\u0438\u0438"
        )

        self.assertEqual(
            value,
            "\u043d\u0430 \u0442\u0435\u0440\u0440\u0438\u0442\u043e\u0440\u0438\u0438 "
            "\u043f\u043e\u0440\u0442\u0430 \u0422\u0430\u043c\u0430\u043d\u044c",
        )

    def test_object_location_trims_irrelevant_reason_tail(self) -> None:
        self.assertEqual(
            clean_object_location_value(
                "расположен на акватории Кольского залива, в связи с чем рекультивация земель не проводится"
            ),
            "расположен на акватории Кольского залива",
        )

    def test_object_location_trims_map_and_passport_tails(self) -> None:
        self.assertEqual(
            clean_object_location_value(
                "Причал №50 расположен на территории морского порта Ростов-на-Дону. Ситуационная схема представлена в введении данного отчета. Согласно паспорту, причал построен в 2010 г."
            ),
            "Причал №50 расположен на территории морского порта Ростов-на-Дону",
        )
        self.assertEqual(
            clean_object_location_value(
                "Участок проектирования расположен в акватории морского порта Тамань и находится непосредственно на территории существующей подходной эстакады. Трасса попадает в границы земельных участков."
            ),
            "Участок проектирования расположен в акватории морского порта Тамань",
        )

    def test_water_area_location_strips_unclosed_administrative_parenthesis(self) -> None:
        value = normalize_location_value(
            "\u0430\u043a\u0432\u0430\u0442\u043e\u0440\u0438\u0438 "
            "\u043c\u043e\u0440\u0441\u043a\u043e\u0433\u043e "
            "\u043f\u043e\u0440\u0442\u0430 "
            "\u0420\u043e\u0441\u0442\u043e\u0432-\u043d\u0430-\u0414\u043e\u043d\u0443\u00bb "
            "(\u0420\u043e\u0441\u0441\u0438\u0439\u0441\u043a\u0430\u044f "
            "\u0424\u0435\u0434\u0435\u0440\u0430\u0446\u0438\u044f, "
            "\u0420\u043e\u0441\u0442\u043e\u0432\u0441\u043a\u0430\u044f "
            "\u043e\u0431\u043b\u0430\u0441\u0442\u044c, \u0433",
            "water_area",
        )

        self.assertEqual(
            value,
            "\u0430\u043a\u0432\u0430\u0442\u043e\u0440\u0438\u0438 "
            "\u043c\u043e\u0440\u0441\u043a\u043e\u0433\u043e "
            "\u043f\u043e\u0440\u0442\u0430 "
            "\u0420\u043e\u0441\u0442\u043e\u0432-\u043d\u0430-\u0414\u043e\u043d\u0443",
        )

    def test_berth_number_normalizes_spaced_digits(self) -> None:
        from ovos_monitor.pipeline.document_pipeline import extract_berth_facts

        facts = extract_berth_facts(
            "\u041f\u0440\u0438\u0447\u0430\u043b \u2116 3 0. "
            "\u041d\u0430\u0437\u043d\u0430\u0447\u0435\u043d\u0438\u0435 - "
            "\u043f\u0435\u0440\u0435\u0432\u0430\u043b\u043a\u0430 "
            "\u0437\u0435\u0440\u043d\u043e\u0432\u044b\u0445 \u0433\u0440\u0443\u0437\u043e\u0432. "
            "\u0414\u043b\u0438\u043d\u0430 \u043f\u0440\u0438\u0447\u0430\u043b\u0430 230 \u043c.",
            fragment_id=1,
            announcement_id=320,
            time_scope="unknown",
            created_at="2026-05-05T00:00:00+00:00",
            parse_quality="text",
        )

        self.assertEqual(facts[0].display_value, "30")

    def test_cargo_fact_extraction_skips_common_contextual_noise(self) -> None:
        container_noise = "\u0441\u0430\u043d\u0438\u0442\u0430\u0440\u043d\u044b\u0439 \u0431\u043b\u043e\u043a-\u043a\u043e\u043d\u0442\u0435\u0439\u043d\u0435\u0440 \u043d\u0430 \u0442\u0435\u0440\u0440\u0438\u0442\u043e\u0440\u0438\u0438"
        convention_noise = "\u043a\u043e\u043d\u0432\u0435\u043d\u0446\u0438\u044f \u043d\u0430 \u0441\u043b\u0443\u0447\u0430\u0439 \u0437\u0430\u0433\u0440\u044f\u0437\u043d\u0435\u043d\u0438\u044f \u043d\u0435\u0444\u0442\u044c\u044e"
        land_table_noise = "\u0432\u0435\u0434\u043e\u043c\u043e\u0441\u0442\u044c \u0437\u0435\u043c\u0435\u043b\u044c\u043d\u044b\u0445 \u0443\u0447\u0430\u0441\u0442\u043a\u043e\u0432 \u043e\u043e\u043e \u0437\u0435\u0440\u043d\u043e\u0432\u043e\u0439 \u0442\u0435\u0440\u043c\u0438\u043d\u0430\u043b\u044c\u043d\u044b\u0439 \u043a\u043e\u043c\u043f\u043b\u0435\u043a\u0441"
        neighboring_terminal_noise = "\u043d\u0435\u0444\u0442\u0435\u043f\u0440\u043e\u0434\u0443\u043a\u0442\u043e\u0432 \u043e\u043f\u0435\u0440\u0430\u0442\u043e\u0440 \u0430\u043e \u0442\u0430\u043c\u0430\u043d\u044c\u043d\u0435\u0444\u0442\u0435\u0433\u0430\u0437 \u0441 \u0437\u0430\u043f\u0430\u0434\u0430"
        emissions_table_noise = (
            "\u0438\u0441\u0442\u043e\u0447\u043d\u0438\u043a \u0432\u044b\u0434\u0435\u043b\u0435\u043d\u0438\u044f "
            "\u0437\u0430\u0433\u0440\u044f\u0437\u043d\u044f\u044e\u0449\u0438\u0445 \u0432\u0435\u0449\u0435\u0441\u0442\u0432 "
            "\u0430\u0437\u043e\u0442\u0430 \u0434\u0438\u043e\u043a\u0441\u0438\u0434 \u0434\u0438\u043e\u043a\u0441\u0438\u0434 "
            "\u0441\u0435\u0440\u044b \u0437\u0435\u0440\u043d\u043e"
        )

        self.assertEqual(extract_cargo_types(container_noise, section_type="cargo"), [])
        self.assertEqual(extract_cargo_types(convention_noise, section_type="cargo"), [])
        self.assertEqual(extract_cargo_types(land_table_noise, section_type="cargo"), [])
        self.assertEqual(extract_cargo_types(neighboring_terminal_noise, section_type="cargo"), [])
        self.assertEqual(extract_cargo_types(emissions_table_noise, section_type="cargo"), [])


if __name__ == "__main__":
    unittest.main()
