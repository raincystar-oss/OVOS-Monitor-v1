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
from ovos_monitor.pipeline.m7_llm_extraction import LlmExtractionResult
from ovos_monitor.pipeline.m7_retrieval import RetrievalCandidate
from ovos_monitor.pipeline.m7_validation import (
    cleanup_project_title_candidate,
    extract_preferred_project_customer,
    extract_project_title,
    normalize_capacity_value,
    normalize_cargo_type_value,
    normalize_object_type,
    normalize_port_value,
    normalize_work_type,
    quote_is_contained,
    validate_extraction_result,
    write_validation_errors,
)


class M7ValidationTests(unittest.TestCase):
    def make_candidate(self, text: str) -> RetrievalCandidate:
        return RetrievalCandidate(
            announcement_id=1,
            source_id="src_1",
            field_or_topic="customer",
            retrieval_kind="card_field",
            score=2.0,
            score_details={},
            document_text_id=20,
            file_id=10,
            file_name="doc.pdf",
            document_type="pz",
            document_role_rank="primary",
            document_set_type="project_documentation",
            section_path=None,
            chunk_index=0,
            chunk_kind="text_block",
            topic_hint="customer",
            text_quality_flags=[],
            text=text,
        )

    def test_quote_validation_handles_hyphenation(self) -> None:
        self.assertTrue(
            quote_is_contained(
                "Проектная мощность комплекса составляет 12 млн тонн в год",
                "Проектная мощ-\nность комплекса составляет 12 млн тонн в год.",
            )
        )

    def test_capacity_normalizes_million_tons_and_teu(self) -> None:
        tons = normalize_capacity_value("12 млн т в год")
        teu = normalize_capacity_value("200000 TEU/год")

        self.assertEqual(tons["value"], 12000)
        self.assertEqual(tons["unit"], "thousand_tons_per_year")
        self.assertEqual(teu["value"], 200000)
        self.assertEqual(teu["unit"], "teu_per_year")

    def test_capacity_ignores_table_number_before_capacity_value(self) -> None:
        value = normalize_capacity_value(
            "Результаты расчета приведены в таблице 9. "
            "Пропускная способность причального фронта составит 542 тыс. тонн в год."
        )

        self.assertEqual(value["value"], 542)
        self.assertEqual(value["unit"], "thousand_tons_per_year")

    def test_capacity_handles_unit_before_table_value(self) -> None:
        value = normalize_capacity_value(
            "5.5. Пропускная способность грузовых терминалов всего (тыс. тонн в год): 23 286,6"
        )

        self.assertEqual(value["value"], 23286.6)
        self.assertEqual(value["unit"], "thousand_tons_per_year")

    def test_capacity_rejects_auxiliary_power_kw(self) -> None:
        self.assertIsNone(normalize_capacity_value("Эксплуатационная мощность дизельной установки (кВт): 220.00"))

    def test_enum_normalization_maps_russian_values(self) -> None:
        self.assertEqual(normalize_object_type("реконструкция причала"), "berth")
        self.assertEqual(
            normalize_object_type("строительство причального сооружения со складом инертных грузов"),
            "berth",
        )
        self.assertEqual(
            normalize_object_type("расширение зернового терминала со складом и железнодорожной инфраструктурой"),
            "terminal_complex",
        )
        self.assertEqual(normalize_work_type("реконструкция причала"), "reconstruction")
        self.assertEqual(normalize_work_type("увеличение мощности комплекса"), "capacity_expansion")

    def test_object_type_normalizes_service_and_non_typical_projects(self) -> None:
        self.assertEqual(
            normalize_object_type("деятельность по оказанию услуг по буксирному обеспечению швартовых операций"),
            "port_service_activity",
        )
        self.assertEqual(
            normalize_object_type("эксплуатация полигона аквакультуры и экологический мониторинг"),
            "non_typical",
        )
        self.assertEqual(normalize_object_type("в складках дели не оставалось рыбы"), "unknown")

    def test_object_type_distinguishes_land_logistics_from_port_terminal(self) -> None:
        self.assertEqual(
            normalize_object_type("строительство логистического центра для хранения и распределения продукции"),
            "logistics_center",
        )
        self.assertEqual(
            normalize_object_type("строительство логистического терминала без причалов и судовых операций"),
            "logistics_center",
        )
        self.assertEqual(
            normalize_object_type("строительство складского терминала для сухопутного распределения грузов"),
            "logistics_center",
        )
        self.assertEqual(
            normalize_object_type("перегрузочный комплекс с причалом и отгрузкой грузов на суда"),
            "terminal_complex",
        )

    def test_work_type_normalizes_current_activity_from_operation_title(self) -> None:
        self.assertEqual(
            normalize_work_type(
                None,
                "Деятельность по эксплуатации и техническому обслуживанию полигона аквакультуры",
            ),
            "current_activity",
        )

    def test_dredging_maintenance_beats_generic_business_justification(self) -> None:
        title = "Экологическое обоснование хозяйственной деятельности по поддержанию проектных глубин"
        self.assertEqual(normalize_work_type(None, title), "dredging_maintenance")
        self.assertEqual(normalize_object_type(title), "dredging_area")

    def test_priplav_normalizes_as_non_typical_before_berth_mentions(self) -> None:
        title = "Обоснование хозяйственной деятельности при эксплуатации рейдов приплава и причалов"
        self.assertEqual(normalize_object_type(title), "non_typical")

    def test_project_title_component_object_types_and_izu_work_type(self) -> None:
        self.assertEqual(
            normalize_object_type("Усиление подходной эстакады и устройство дополнительной линии отгрузки на суда"),
            "conveyor_infrastructure",
        )
        izu_title = "Создание искусственного земельного участка для строительства объекта"
        self.assertEqual(normalize_object_type(izu_title), "non_typical")
        self.assertEqual(normalize_work_type(None, izu_title), "new_construction")

    def test_port_normalization_uses_canonical_port_list(self) -> None:
        self.assertEqual(
            normalize_port_value(
                "морской порт Ростов-на-Дону",
                "Объект расположен в акватории морского порта Ростов-на-Дону.",
            ),
            "Ростов-на-Дону",
        )
        self.assertEqual(
            normalize_port_value(
                "морской порт Тамань",
                "Район расположен в границах морского порта Тамань.",
            ),
            "Тамань",
        )

    def test_port_normalization_maps_morport_spb_alias_to_big_port(self) -> None:
        self.assertEqual(
            normalize_port_value(
                "Санкт-Петербург Обоснование хозяйственной деятельности АО",
                'Обоснование хозяйственной деятельности АО "Морской порт Санкт-Петербург"',
            ),
            "Большой порт Санкт-Петербург",
        )

    def test_validate_port_accepts_known_port_city_with_water_terminal_context(self) -> None:
        candidate = self.make_candidate(
            "Экологическое обоснование хозяйственной деятельности перевалочного терминала "
            "АО «Юг Руси» на реке Дон в Ростовской промзоне «Заречная». "
            "Место осуществления намечаемой деятельности: г. Ростов-на-Дону, ул. 1-я Луговая."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="port",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "port",
                "values": [
                    {
                        "value": "Ростов-на-Дону",
                        "source_id": "src_1",
                        "quote": "Место осуществления намечаемой деятельности: г. Ростов-на-Дону, ул. 1-я Луговая.",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [candidate])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value, "Ростов-на-Дону")

    def test_validate_extraction_rejects_generic_cargo_type(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="cargo_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "cargo_type",
                "values": [
                    {
                        "value": "грузы",
                        "source_id": "src_1",
                        "quote": "Номенклатура грузов определяется технологической схемой.",
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Номенклатура грузов определяется технологической схемой.")],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("cargo_type_generic_or_empty", values[0].validation_errors)

    def test_validate_extraction_rejects_waste_as_cargo_type(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="cargo_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "cargo_type",
                "values": [
                    {
                        "value": "мусор",
                        "source_id": "src_1",
                        "quote": "Вместимость устройств для сбора мусора м3 0,42",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Вместимость устройств для сбора мусора м3 0,42")],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("cargo_type_generic_or_empty", values[0].validation_errors)

    def test_validate_extraction_rejects_aquaculture_fish_as_cargo_type(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="cargo_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "cargo_type",
                "values": [
                    {
                        "value": "рыба",
                        "source_id": "src_1",
                        "quote": "Рыба должна находиться в центральной части делевого кармана, напротив окна;",
                        "confidence": "high",
                    }
                ],
            },
        )
        source = (
            "Деятельность по эксплуатации полигона аквакультуры. "
            "Рыба должна находиться в центральной части делевого кармана, напротив окна;"
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("cargo_type_not_supported", values[0].validation_errors)

    def test_validate_extraction_normalizes_cargo_synonyms_conservatively(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="cargo_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "cargo_type",
                "values": [
                    {
                        "value": [
                            "зерно",
                            "семена масличных культур",
                            "стандартизированные контейнеры",
                            "инертные материалы",
                            "минеральные удобрения",
                            "топливо судовое маловязкое (ТСМ) (MGO)",
                        ],
                        "source_id": "src_1",
                        "quote": (
                            "Номенклатура грузов: зерно, семена масличных культур, "
                            "стандартизированные контейнеры, инертные материалы, минеральные удобрения, "
                            "топливо судовое маловязкое (ТСМ) (MGO)."
                        ),
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [
                self.make_candidate(
                    "Номенклатура грузов: зерно, семена масличных культур, "
                    "стандартизированные контейнеры, инертные материалы, минеральные удобрения, "
                    "топливо судовое маловязкое (ТСМ) (MGO)."
                )
            ],
        )

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(
            values[0].normalized_value,
            [
                "зерновые грузы",
                "семена масличных культур",
                "стандартизированные контейнеры",
                "инертные грузы",
                "минеральные удобрения",
                "топливо судовое маловязкое (MGO)",
            ],
        )

    def test_validate_extraction_drops_generic_cargo_words_from_list(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="cargo_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "cargo_type",
                "values": [
                    {
                        "value": ["грузооборот", "продукция (грузов)", "металлопродукция"],
                        "source_id": "src_1",
                        "quote": "Номенклатура грузов: металлопродукция.",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate("Номенклатура грузов: металлопродукция.")])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value, ["металлопродукция"])

    def test_cargo_type_normalization_expands_compound_cargo_labels(self) -> None:
        self.assertEqual(
            normalize_cargo_type_value("нефть и нефтепродукты"),
            ["нефть", "нефтепродукты"],
        )
        self.assertEqual(
            normalize_cargo_type_value("зерновые и масличные культуры"),
            ["зерновые грузы", "масличные культуры"],
        )

    def test_port_validation_rejects_non_port_phrase_near_port_context(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="port",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "port",
                "values": [
                    {
                        "value": "дополнительные фарватеры",
                        "source_id": "src_1",
                        "quote": "В акватории морского порта расположены основной и дополнительные фарватеры.",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("В акватории морского порта расположены основной и дополнительные фарватеры.")],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("port_not_supported", values[0].validation_errors)

    def test_port_validation_rejects_generic_port_quote_without_port_name(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="port",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "port",
                "values": [
                    {
                        "value": "Тамань",
                        "source_id": "src_1",
                        "quote": "Морской порт имеет возможности для пополнения запасов судов продовольствием.",
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Морской порт имеет возможности для пополнения запасов судов продовольствием.")],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("port_not_supported", values[0].validation_errors)

    def test_port_validation_rejects_navigation_mode_as_port_name(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="port",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "port",
                "values": [
                    {
                        "value": "морской порт",
                        "source_id": "src_1",
                        "quote": "Морской порт открыт для навигации круглый год.",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Морской порт открыт для навигации круглый год.")],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("port_not_supported", values[0].validation_errors)

    def test_validate_extraction_rejects_missing_quote(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="customer",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "customer",
                "values": [
                    {
                        "value": "ООО «Другая компания»",
                        "source_id": "src_1",
                        "quote": "Заказчик: ООО «Другая компания».",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate("Заказчик: ООО «РПК НОРД».")])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("quote_not_found_in_source", values[0].validation_errors)

    def test_window_context_quote_must_belong_to_returned_source_block(self) -> None:
        candidate = self.make_candidate(
            "[src_anchor]\nР—Р°РєР°Р·С‡РёРє: РћРћРћ В«РЇРєРѕСЂСЊВ».\n\n"
            "[src_neighbor]\nР—Р°РєР°Р·С‡РёРє: РћРћРћ В«РЎРѕСЃРµРґВ»."
        )
        candidate.source_id = "src_anchor"
        candidate.context_source_ids = ["src_anchor", "src_neighbor"]
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="customer",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "customer",
                "values": [
                    {
                        "value": "РћРћРћ В«РЇРєРѕСЂСЊВ»",
                        "source_id": "src_neighbor",
                        "quote": "Р—Р°РєР°Р·С‡РёРє: РћРћРћ В«РЇРєРѕСЂСЊВ».",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [candidate])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("quote_not_found_in_source", values[0].validation_errors)

    def test_customer_validation_keeps_only_customer_role(self) -> None:
        source_text = (
            "3.1. Сведения о Заказчике и проектировщике\n"
            "Заказчик\n"
            "Наименование предприятия ООО «Ростовский КХП»\n"
            "Генеральный проектировщик\n"
            "Наименование предприятия ООО «НовоморНИИпроект»\n"
            "Разработчик материалов ОВОС\n"
            "Наименование предприятия ООО «Чистая планета»"
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="customer",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "customer",
                "values": [
                    {
                        "value": "ООО «Ростовский КХП»",
                        "source_id": "src_1",
                        "quote": "Наименование предприятия ООО «Ростовский КХП»",
                        "confidence": "high",
                    },
                    {
                        "value": "ООО «НовоморНИИпроект»",
                        "source_id": "src_1",
                        "quote": "Наименование предприятия ООО «НовоморНИИпроект»",
                        "confidence": "high",
                    },
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source_text)])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[1].validation_status, "invalid")
        self.assertIn("customer_not_project_customer", values[1].validation_errors)

    def test_capacity_validation_rejects_daily_or_hourly_capacity(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="cargo_capacities",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "cargo_capacities",
                "values": [
                    {
                        "value": "14000 тонн",
                        "source_id": "src_1",
                        "quote": "Максимальная суточная производительность линий отгрузки – 14000 тонн (2 судна).",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Максимальная суточная производительность линий отгрузки – 14000 тонн (2 судна).")],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("capacity_number_or_unit_missing", values[0].validation_errors)

    def test_total_capacity_rejects_general_port_turnover_background(self) -> None:
        quote = "Грузооборот морского порта за отчетный год составил 38 млн тонн."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="total_capacity",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "total_capacity",
                "values": [
                    {
                        "value": "38 млн тонн",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(quote)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("total_capacity_not_project_capacity", values[0].validation_errors)

    def test_total_capacity_accepts_project_turnover_with_annual_context(self) -> None:
        quote = "Грузооборот объекта с учетом реализации проекта составит 1,2 млн тонн в год."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="total_capacity",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "total_capacity",
                "values": [
                    {
                        "value": "1,2 млн тонн в год",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(quote)])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value["value"], 1200)
        self.assertEqual(values[0].normalized_value["unit"], "thousand_tons_per_year")

    def test_total_capacity_accepts_current_activity_enterprise_capacity(self) -> None:
        quote = (
            "Фактическая мощность предприятия на существующее положение и перспективу "
            "составляет 2510,335 тыс. тонн/год по зерну и семенам масличных культур."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="total_capacity",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "total_capacity",
                "values": [
                    {
                        "value": "2510,335 тыс. тонн/год",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(quote)])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value["unit"], "thousand_tons_per_year")

    def test_total_capacity_rejects_single_per_cargo_row(self) -> None:
        quote = "шлак - 63 950 т/год"
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="total_capacity",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "total_capacity",
                "values": [
                    {
                        "value": "63 950 т/год",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Общий грузооборот 400 тыс. т/год, из них: шлак - 63 950 т/год.")],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("total_capacity_not_project_capacity", values[0].validation_errors)

    def test_total_capacity_rejects_per_berth_throughput(self) -> None:
        quote = "Годовой грузооборот на один причал составляет 542 тыс. т/год."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="total_capacity",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "total_capacity",
                "values": [
                    {
                        "value": "542 тыс. т/год",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(quote)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("total_capacity_not_project_capacity", values[0].validation_errors)

    def test_total_capacity_accepts_planned_project_turnover_with_berth_context(self) -> None:
        quote = "Плановый годовой грузооборот после увеличения длины причального фронта - 443 тыс. т/год."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="total_capacity",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "total_capacity",
                "values": [
                    {
                        "value": "443 тыс. т/год",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(quote)])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value["value"], 443.0)

    def test_cargo_capacities_accepts_per_cargo_annual_rows(self) -> None:
        quote = (
            "Производственная программа: в том числе зерно - 800 тыс. тонн/год, "
            "подсолнечник - 200 тыс. тонн/год."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="cargo_capacities",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "cargo_capacities",
                "values": [
                    {
                        "value": "зерно - 800 тыс. тонн/год",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "high",
                    },
                    {
                        "value": "подсолнечник - 200 тыс. тонн/год",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "high",
                    },
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(quote)])

        self.assertEqual([value.validation_status for value in values], ["valid", "valid"])
        self.assertEqual(values[0].normalized_value["value"], 800)
        self.assertEqual(values[1].normalized_value["value"], 200)

    def test_cargo_capacities_accepts_iz_kotoryh_group_rows(self) -> None:
        quote = (
            "Планируемый грузооборот перевалки составляет до 1944000 т/год, "
            "из которых насыпных грузов - до 1444000 т/год, наливных грузов - до 500000 т/год."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="cargo_capacities",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "cargo_capacities",
                "values": [
                    {
                        "value": "насыпных грузов - до 1444000 т/год",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "high",
                    },
                    {
                        "value": "наливных грузов - до 500000 т/год",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "high",
                    },
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(quote)])

        self.assertEqual([value.validation_status for value in values], ["valid", "valid"])

    def test_answer_evidence_rejects_unrelated_service_quote(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="service_activity",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "service_activity",
                "values": [
                    {
                        "value": "заправка плавсредств на договорной основе в порту г. Ростов-на-Дону",
                        "source_id": "src_1",
                        "quote": "Питьевое водоснабжение площадки производства работ будет осуществляться бутилированной водой.",
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Питьевое водоснабжение площадки производства работ будет осуществляться бутилированной водой.")],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_service_activity_rejects_electrical_supply_fragment(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="service_activity",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "service_activity",
                "values": [
                    {
                        "value": "электроснабжение электроприемников",
                        "source_id": "src_1",
                        "quote": "Задание на электроснабжение. Предусмотреть электроснабжение следующих электроприемников.",
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [
                self.make_candidate(
                    "Задание на электроснабжение. Предусмотреть электроснабжение следующих электроприемников."
                )
            ],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_existing_infrastructure_rejects_transport_security_fragment(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="existing_infrastructure",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "existing_infrastructure",
                "values": [
                    {
                        "value": "размещение подразделения транспортной безопасности",
                        "source_id": "src_1",
                        "quote": "Для функционирования подразделений транспортной безопасности подрядчик обязан обеспечить места для размещения подразделения.",
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [
                self.make_candidate(
                    "Для функционирования подразделений транспортной безопасности подрядчик обязан обеспечить места для размещения подразделения."
                )
            ],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_environmental_context_rejects_generic_public_discussion_fragment(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="environmental_context",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "environmental_context",
                "values": [
                    {
                        "value": "общественные обсуждения ОВОС",
                        "source_id": "src_1",
                        "quote": "Обсуждение с общественностью проектных решений является неотъемлемой частью процесса ОВОС.",
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [
                self.make_candidate(
                    "Обсуждение с общественностью проектных решений является неотъемлемой частью процесса ОВОС."
                )
            ],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_rail_rejects_alternative_transport_fragment(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="rail",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "rail",
                "values": [
                    {
                        "value": "железнодорожный транспорт как альтернатива",
                        "source_id": "src_1",
                        "quote": "Альтернативные методы включают перевозку автомобильным или железнодорожным транспортом. Указанные альтернативные методы не рассматриваются.",
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [
                self.make_candidate(
                    "Альтернативные методы включают перевозку автомобильным или железнодорожным транспортом. Указанные альтернативные методы не рассматриваются."
                )
            ],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_operational_limits_rejects_environmental_category_fragment(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="operational_limits",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "operational_limits",
                "values": [
                    {
                        "value": "II категория НВОС",
                        "source_id": "src_1",
                        "quote": "Категория негативного воздействия на окружающую среду – II.",
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Категория негативного воздействия на окружающую среду – II.")],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_dredging_rejects_related_project_reference(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="dredging",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "dredging",
                "values": [
                    {
                        "value": "проведение дноуглубительных работ по связанному проекту",
                        "source_id": "src_1",
                        "quote": "Объекты по проекту «Реконструкция причалов №3 и №4» и проведение дноуглубительных работ акваторий причалов.",
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [
                self.make_candidate(
                    "Объекты по проекту «Реконструкция причалов №3 и №4» и проведение дноуглубительных работ акваторий причалов."
                )
            ],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_dredging_rejects_bare_related_dredging_title_fragment(self) -> None:
        quote = "проведение дноуглубительных работ акваторий причалов и водных подходов» в морском порту"
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="dredging",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "dredging",
                "values": [
                    {
                        "value": quote,
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(quote)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_berths_rejects_source_materials_list_without_berth_details(self) -> None:
        quote = (
            "1) технические отчеты по результатам инженерных изысканий, выполненные в 2021 году "
            "ООО «Фонд «Экология Дона»:1. Причал № 30. Назначение – перевалка зерновых грузов."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="berths",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "berths",
                "values": [
                    {
                        "value": "Назначение – перевалка зерновых грузов.",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(quote)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_project_name_falls_back_to_value_when_llm_quote_is_malformed(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="project_name",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "project_name",
                "values": [
                    {
                        "value": "Реконструкция причала №30",
                        "source_id": "src_1",
                        "quote": "\"Реконструкция причала №30\",\"confidence\":\"high",
                        "confidence": "low",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Проектная документация. Реконструкция причала №30.")],
        )

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].quote, "Реконструкция причала №30")

    def test_object_type_derives_supporting_quote_when_enum_quote_is_empty(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="object_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "object_type",
                "values": [
                    {
                        "value": "terminal_complex",
                        "source_id": "src_1",
                        "quote": "",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [
                self.make_candidate(
                    "ООО «Ростовский КХП» «Реконструкция причала №30 и линий отгрузки на воду на территории ООО «Ростовский КХП»"
                )
            ],
        )

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value, "berth")
        self.assertIn("причала", values[0].quote)

    def test_object_type_rejects_local_auxiliary_equipment_as_project_type(self) -> None:
        source = "В проекте предусмотрена подача сжатого воздуха от существующей компрессорной станции."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="object_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "object_type",
                "values": [
                    {
                        "value": "terminal_complex",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])
        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("object_type_not_project_level", values[0].validation_errors)

    def test_work_type_current_activity_for_larn_and_activity_justification(self) -> None:
        self.assertEqual(normalize_work_type("План ЛАРН"), "current_activity")
        self.assertEqual(normalize_work_type(None, "Обоснование хозяйственной деятельности терминала"), "current_activity")
        self.assertEqual(
            normalize_work_type(None, "Намечаемая деятельность – это строительство логистического комплекса."),
            "new_construction",
        )
        self.assertEqual(
            normalize_work_type(None, "3-я очередь расширения Новороссийского зернового терминала (II этап строительства)."),
            "capacity_expansion",
        )

    def test_project_name_rejects_designer_and_accepts_title_without_quote(self) -> None:
        source = (
            "Проектно-изыскательский и научно-исследовательский институт морского транспорта ООО «НовоморНИИпроект» "
            "«Реконструкция причала №30 и линий отгрузки на воду на территории ООО «Ростовский КХП»"
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="project_name",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "project_name",
                "values": [
                    {
                        "value": "Проектно-изыскательский и научно-исследовательский институт морского транспорта ООО «НовоморНИИпроект»",
                        "source_id": "src_1",
                        "quote": "Проектно-изыскательский и научно-исследовательский институт морского транспорта ООО «НовоморНИИпроект»",
                        "confidence": "high",
                    },
                    {
                        "value": "Реконструкция причала №30 и линий отгрузки на воду на территории ООО «Ростовский КХП»",
                        "source_id": "src_1",
                        "quote": "",
                        "confidence": "low",
                    },
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertIn("Реконструкция причала", values[0].normalized_value)
        self.assertEqual(values[1].validation_status, "valid")
        self.assertIn("Реконструкция причала", values[1].quote)

    def test_project_title_preserves_nested_organization_quote(self) -> None:
        source = (
            "ООО «Ростовский КХП»\n"
            "«Реконструкция причала №30 и линий отгрузки на воду на территории\n"
            "ООО «Ростовский КХП»\n"
            "Проектная документация\n"
        )

        title = extract_project_title(source)

        self.assertIsNotNone(title)
        self.assertEqual(
            title[0],
            "Реконструкция причала №30 и линий отгрузки на воду на территории ООО «Ростовский КХП»",
        )

    def test_project_title_cleans_mixed_latin_ocr_in_location_word(self) -> None:
        self.assertEqual(
            cleanup_project_title_candidate("Рейдовый перегрузочный комплекс в среднем колене Кольского зали(va, в районе мыса Шестакова"),
            "Рейдовый перегрузочный комплекс в среднем колене Кольского залива, в районе мыса Шестакова",
        )

    def test_port_normalizes_city_to_marine_port_when_quote_supports_it(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="port",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "port",
                "values": [
                    {
                        "value": "Ростов-на-Дону",
                        "source_id": "src_1",
                        "quote": "Правила плавания судов на акватории морского порта Ростов-на-Дону",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Правила плавания судов на акватории морского порта Ростов-на-Дону")],
        )

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value, "Ростов-на-Дону")

    def test_port_validation_keeps_unknown_port_for_review(self) -> None:
        quote = "Объект расположен в акватории морского порта Тестовый Залив."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="port",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "port",
                "values": [
                    {
                        "value": "морской порт Тестовый Залив",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(quote)])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value, "Тестовый Залив")
        self.assertIn("unknown_port_name", values[0].validation_errors)

    def test_quote_validation_ignores_spaces_inside_numbers(self) -> None:
        self.assertTrue(
            quote_is_contained(
                "Длина ж/д пути составляет 5088м.",
                "Длина ж/д пути составляет 5 088м.",
            )
        )

    def test_cargo_capacity_rejects_total_capacity_without_per_cargo_context(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="cargo_capacities",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "cargo_capacities",
                "values": [
                    {
                        "value": "1000000",
                        "source_id": "src_1",
                        "quote": "Планируемый годовой объем, отгружаемого зерна – 1 000000 тонн.",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Планируемый годовой объем, отгружаемого зерна – 1 000000 тонн.")],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("cargo_capacity_not_separately_supported", values[0].validation_errors)

    def test_customer_prefers_technical_customer_over_project_designer_customer_label(self) -> None:
        source = (
            "1.2 Заказчик и исполнители "
            "Застройщик (технический заказчик): ООО «Зерновой Терминальный комплекс Тамань» (ООО «ЗТКТ»). "
            "Заказчик: ООО «НовоморНИИпроект». Подрядчик: ЗАО «ПМЦ «Авангард»."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="customer",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "customer",
                "values": [
                    {
                        "value": "ООО «НовоморНИИпроект»",
                        "source_id": "src_1",
                        "quote": "Заказчик: ООО «НовоморНИИпроект».",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value, "ООО «Зерновой Терминальный комплекс Тамань»")
        self.assertIn("Застройщик", values[0].quote)

    def test_quote_validation_tolerates_ocr_word_splits_in_long_quote(self) -> None:
        self.assertTrue(
            quote_is_contained(
                "Общий годовой грузооборот: не менее 7,5 млн. тонн/год с учетом реализации проекта.",
                "Общий годовой грузооборот: не менее 7,5 млн. тонн/г од с учетом реализации проекта.",
            )
        )

    def test_dredging_rejects_generic_geology_without_dredging_work(self) -> None:
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="dredging",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "dredging",
                "values": [
                    {
                        "value": "акватория Черного моря",
                        "source_id": "src_1",
                        "quote": "Участок работ находится в акватории Черного моря, в связи с этим грунтовые воды отсутствуют.",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(
            result,
            [self.make_candidate("Участок работ находится в акватории Черного моря, в связи с этим грунтовые воды отсутствуют.")],
        )

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_quote_not_relevant", values[0].validation_errors)

    def test_capacity_normalizes_spaced_integer(self) -> None:
        value = normalize_capacity_value("1 000 000 тонн", "Планируемый годовой объем - 1 000000 тонн")

        self.assertEqual(value["value"], 1000.0)
        self.assertEqual(value["unit"], "thousand_tons_per_year")

    def test_capacity_prefers_number_with_unit_in_quote_over_llm_raw_number(self) -> None:
        value = normalize_capacity_value("12000", "Грузооборот объекта - 12,0 млн тонн/год")

        self.assertEqual(value["value"], 12000)
        self.assertEqual(value["unit"], "thousand_tons_per_year")

    def test_project_name_rejects_scientific_center_name(self) -> None:
        source = (
            "Общество с ограниченной ответственностью «Научно-технический центр «Технологии и безопасности» "
            "Рейдовый перегрузочный комплекс в среднем колене Кольского залива"
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="project_name",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "project_name",
                "values": [
                    {
                        "value": "Научно-технический центр «Технологии и безопасности»",
                        "source_id": "src_1",
                        "quote": "«Научно-технический центр «Технологии и безопасности»",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("project_name_not_project_title", values[0].validation_errors)

    def test_customer_rejects_project_organization_as_customer(self) -> None:
        source = (
            "Основные проектные решения разработаны Генеральной проектной организацией – "
            "Заказчиком, АО «ГТ Морстрой» и представлены в качестве исходных данных."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="customer",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "customer",
                "values": [
                    {
                        "value": "АО «ГТ Морстрой»",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("customer_not_project_customer", values[0].validation_errors)

    def test_customer_recovers_org_before_project_customer_parenthesis(self) -> None:
        source = "ООО «РПК Норд» (заказчик проектной документации) не предусматривает применение собственных судов."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="customer",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "customer",
                "values": [
                    {
                        "value": ") не предусматривает применение собственных судов",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value, "ООО «РПК Норд»")

    def test_customer_accepts_public_institution_customer(self) -> None:
        source = (
            "2.1 Сведения о заказчике планируемой деятельности. "
            "Заказчик: Государственное бюджетное учреждение «Дирекция по выполнению "
            "природоохранных программ и экологического образования»."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="customer",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "customer",
                "values": [
                    {
                        "value": "Государственное бюджетное учреждение «Дирекция по выполнению природоохранных программ и экологического образования»",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "valid")

    def test_customer_extracts_branch_of_rosmorport(self) -> None:
        source = (
            "Заказчик: Северо-Западный бассейновый филиал ФГУП «Росморпорт». "
            "Экологическое обоснование хозяйственной деятельности."
        )

        extracted = extract_preferred_project_customer(source)

        self.assertIsNotNone(extracted)
        self.assertEqual(extracted[0], "Северо-Западный бассейновый филиал ФГУП «Росморпорт»")

    def test_work_type_rejects_generic_activity_list(self) -> None:
        source = "Планируемая деятельность включает создание, реконструкцию и эксплуатацию объектов и сооружений."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="work_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "work_type",
                "values": [
                    {
                        "value": "reconstruction",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("work_type_not_supported", values[0].validation_errors)

    def test_work_type_rejects_value_not_supported_by_quote(self) -> None:
        source = "Периодичность исследований уровня грунтовых вод составляет 1 раз в месяц."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="work_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "work_type",
                "values": [
                    {
                        "value": "new_construction",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("work_type_not_supported", values[0].validation_errors)

    def test_technology_rejects_auxiliary_wastewater_fragment(self) -> None:
        source = (
            "Водоотведение бытовых и нефтесодержащих сточных вод от танкера-транспортировщика "
            "предусмотрено с использованием судов портового флота морского порта."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="technology",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "technology",
                "values": [
                    {
                        "value": "водоотведение сточных вод",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_warehouses_rejects_ship_garbage_storage_fragment(self) -> None:
        source = (
            "Для каждого судна рассчитывается суммарная вместимость устройств для сбора "
            "и хранения мусора в зависимости от условий эксплуатации судна."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="warehouses",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "warehouses",
                "values": [
                    {
                        "value": "устройства для сбора и хранения мусора",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_equipment_rejects_construction_emissions_equipment_table(self) -> None:
        source = (
            "Таблица - Характеристика источников выбросов загрязняющих веществ. "
            "Наименование механизмов Потребность на строительство: "
            "Морской самоходный плавкран г/п 500 т шт 1."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="equipment",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "equipment",
                "values": [
                    {
                        "value": "Морской самоходный плавкран г/п 500 т",
                        "source_id": "src_1",
                        "quote": "Морской самоходный плавкран г/п 500 т шт 1",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_dredging_rejects_need_to_determine_without_result(self) -> None:
        source = "Целью работы является определение необходимости проведения дноуглубительных работ по образованию судоходной акватории."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="dredging",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "dredging",
                "values": [
                    {
                        "value": "определение необходимости дноуглубительных работ",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_customer_rejects_developer_when_explicit_customer_is_other_org(self) -> None:
        source = "Общество с ограниченной ответственностью «Эко-Экспресс-Сервис». Заказчик - АО «ГТ Морстрой»."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="customer",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "customer",
                "values": [
                    {
                        "value": "Общество с ограниченной ответственностью «Эко-Экспресс-Сервис»",
                        "source_id": "src_1",
                        "quote": "Общество с ограниченной ответственностью «Эко-Экспресс-Сервис»",
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("customer_not_project_customer", values[0].validation_errors)

    def test_rail_rejects_construction_delivery_fragment(self) -> None:
        source = "Транспортной схемой строительства предусматривается доставку конструкций и оборудования железнодорожным транспортом к месту строительства."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="rail",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "rail",
                "values": [
                    {
                        "value": "доставка конструкций железнодорожным транспортом",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_rail_rejects_environmental_vibration_source_fragment(self) -> None:
        source = "Основными источниками вибрационного воздействия является насосное оборудование, транспортные средства, в том числе железнодорожный транспорт."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="rail",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "rail",
                "values": [
                    {
                        "value": "железнодорожный транспорт",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_equipment_rejects_environmental_vibration_source_fragment(self) -> None:
        source = "Основными источниками вибрационного воздействия является насосное оборудование и транспортные средства."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="equipment",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "equipment",
                "values": [
                    {
                        "value": "насосное оборудование",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("answer_topic_noise", values[0].validation_errors)

    def test_dredging_accepts_not_provided_negative_result(self) -> None:
        source = "Дноуглубительные работы не предусмотрены."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="dredging",
            cache_scope="answer_topic",
            response_status="ok",
            response_json={
                "field": "dredging",
                "values": [
                    {
                        "value": "не предусмотрено",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "valid")

    def test_object_type_rejects_generic_complex_as_terminal_complex(self) -> None:
        source = (
            "Поставка продукции осуществляется на паллетах размером 1200х1000х1500 мм "
            "для продукции в имущественный комплекс."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="object_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "object_type",
                "values": [
                    {
                        "value": "terminal_complex",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("object_type_not_project_level", values[0].validation_errors)

    def test_object_type_accepts_land_side_logistics_center(self) -> None:
        source = (
            "Крупный логистический комплекс представляет собой комплекс объединенных единым назначением "
            "объектов складского хранения и распределения продукции."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="object_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "object_type",
                "values": [
                    {
                        "value": "logistics_center",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value, "logistics_center")

    def test_object_type_accepts_terminal_complex_with_ship_operations(self) -> None:
        source = (
            "Перегрузочный комплекс предназначен для приема груза и отгрузки на суда "
            "в границах морского порта."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="object_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "object_type",
                "values": [
                    {
                        "value": "terminal_complex",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "valid")
        self.assertEqual(values[0].normalized_value, "terminal_complex")

    def test_object_type_rejects_background_port_terminal_listing(self) -> None:
        source = (
            "В границах территории и акватории морского порта расположены: "
            "угольный терминал, нефтеналивной терминал и распределительно-перевалочный комплекс."
        )
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="object_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "object_type",
                "values": [
                    {
                        "value": "terminal_complex",
                        "source_id": "src_1",
                        "quote": source,
                        "confidence": "high",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("object_type_not_project_level", values[0].validation_errors)

    def test_object_type_rejects_warehouse_component_when_project_is_berth(self) -> None:
        source = (
            "Наименование объекта: строительство причального сооружения предприятия. "
            "В составе проекта предусмотрен склад инертных грузов."
        )
        quote = "В составе проекта предусмотрен склад инертных грузов."
        result = LlmExtractionResult(
            request_hash="hash",
            field_or_topic="object_type",
            cache_scope="card_field",
            response_status="ok",
            response_json={
                "field": "object_type",
                "values": [
                    {
                        "value": "warehouse_or_storage",
                        "source_id": "src_1",
                        "quote": quote,
                        "confidence": "medium",
                    }
                ],
            },
        )

        values = validate_extraction_result(result, [self.make_candidate(source)])

        self.assertEqual(values[0].validation_status, "invalid")
        self.assertIn("object_type_not_project_level", values[0].validation_errors)

    def test_write_validation_errors(self) -> None:
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        initialize_schema(conn)
        conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (1, "test", "https://example.test/1", "Project", "now", "now"),
        )
        try:
            result = LlmExtractionResult(
                request_hash="hash",
                field_or_topic="total_capacity",
                cache_scope="card_field",
                response_status="ok",
                response_json={
                    "field": "total_capacity",
                    "values": [{"value": "много", "source_id": "src_1", "quote": "много", "confidence": "low"}],
                },
            )
            values = validate_extraction_result(result, [self.make_candidate("много")])
            write_validation_errors(conn, announcement_id=1, values=values)

            self.assertEqual(conn.execute("SELECT COUNT(*) FROM validation_errors").fetchone()[0], 1)
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
