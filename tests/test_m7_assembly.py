from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.m7_assembly import replace_answer_evidence_pack, replace_card_evidence_and_project_card
from ovos_monitor.pipeline.m7_validation import ValidatedExtractionValue


class M7AssemblyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)
        self.now = "2026-05-12T00:00:00+00:00"
        self._insert_base_rows()

    def tearDown(self) -> None:
        self.conn.close()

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
                "1.1 Сведения о заказчике",
                0,
                "hash",
                "text_block",
                "parsed_text",
                "customer",
                "[]",
                "Заказчик: ООО «РПК НОРД».",
                self.now,
                self.now,
            ),
        )
        self.conn.commit()

    def value(self, field: str, normalized_value, raw_value=None) -> ValidatedExtractionValue:
        return ValidatedExtractionValue(
            field_or_topic=field,
            source_id="src_1",
            quote="Заказчик: ООО «РПК НОРД».",
            raw_value=raw_value if raw_value is not None else normalized_value,
            normalized_value=normalized_value,
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )

    def valid_value(self, field: str, normalized_value, quote: str, confidence: str = "high") -> ValidatedExtractionValue:
        return ValidatedExtractionValue(
            field_or_topic=field,
            source_id="src_1",
            quote=quote,
            raw_value=normalized_value,
            normalized_value=normalized_value,
            confidence=confidence,
            validation_status="valid",
            validation_errors=[],
        )

    def test_assembles_project_card_from_valid_evidence(self) -> None:
        refs = replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "customer": [self.value("customer", "ООО «РПК НОРД»")],
                "object_type": [self.value("object_type", "terminal_complex")],
                "work_type": [self.value("work_type", "new_construction")],
                "cargo_type": [self.value("cargo_type", ["зерно"])],
            },
            model_name="test-model",
        )

        self.assertEqual(len(refs), 4)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM evidence_items").fetchone()[0], 4)
        row = self.conn.execute("SELECT customer_json, cargo_type_json, status FROM project_cards_v2").fetchone()
        self.assertEqual(json.loads(row["customer_json"])["value"], "ООО «РПК НОРД»")
        self.assertEqual(json.loads(row["cargo_type_json"])["value"], ["зерно"])
        self.assertEqual(row["status"], "partial")

    def test_verified_status_requires_core_card_fields(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "project_name": [self.value("project_name", "Проект")],
                "port": [self.value("port", "морской порт Ростов-на-Дону")],
                "object_location": [self.value("object_location", "акватория порта")],
                "object_type": [self.value("object_type", "berth")],
                "work_type": [self.value("work_type", "reconstruction")],
                "cargo_type": [self.value("cargo_type", ["зерно"])],
                "total_capacity": [
                    self.value(
                        "total_capacity",
                        {"value": 1000, "unit": "thousand_tons_per_year"},
                    )
                ],
            },
        )

        row = self.conn.execute("SELECT status FROM project_cards_v2").fetchone()
        self.assertEqual(row["status"], "partial")

        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "project_name": [self.value("project_name", "Проект")],
                "customer": [self.value("customer", "ООО «РПК НОРД»")],
                "port": [self.value("port", "морской порт Ростов-на-Дону")],
                "object_location": [self.value("object_location", "акватория порта")],
                "object_type": [self.value("object_type", "berth")],
                "work_type": [self.value("work_type", "reconstruction")],
                "cargo_type": [self.value("cargo_type", ["зерно"])],
                "total_capacity": [
                    self.value(
                        "total_capacity",
                        {"value": 1000, "unit": "thousand_tons_per_year"},
                    )
                ],
            },
        )

        row = self.conn.execute("SELECT status FROM project_cards_v2").fetchone()
        self.assertEqual(row["status"], "verified")

    def test_terminal_missing_core_cargo_fields_stays_partial(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "project_name": [self.value("project_name", "Проект")],
                "customer": [self.value("customer", "ООО «РПК НОРД»")],
                "port": [self.value("port", "морской порт Ростов-на-Дону")],
                "object_type": [self.value("object_type", "terminal_complex")],
                "work_type": [self.value("work_type", "reconstruction")],
            },
        )

        row = self.conn.execute("SELECT status, review_reasons_json, cargo_type_json, total_capacity_json FROM project_cards_v2").fetchone()
        self.assertEqual(row["status"], "partial")
        review_reasons = json.loads(row["review_reasons_json"])
        self.assertIn("cargo_type:missing", review_reasons)
        self.assertIn("total_capacity:missing", review_reasons)
        self.assertNotIn("cargo_capacities:missing", review_reasons)
        self.assertEqual(json.loads(row["cargo_type_json"])["applicability"], "core")
        self.assertEqual(json.loads(row["total_capacity_json"])["applicability"], "core")

    def test_non_typical_missing_cargo_and_capacity_are_optional(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "project_name": [self.value("project_name", "Проект")],
                "customer": [self.value("customer", "ООО «РПК НОРД»")],
                "port": [self.value("port", "морской порт Ростов-на-Дону")],
                "object_type": [self.value("object_type", "non_typical")],
                "work_type": [self.value("work_type", "current_activity")],
            },
        )

        row = self.conn.execute("SELECT status, review_reasons_json, cargo_type_json, total_capacity_json FROM project_cards_v2").fetchone()
        self.assertEqual(row["status"], "verified")
        self.assertNotIn("cargo_type:missing", json.loads(row["review_reasons_json"]))
        cargo_type = json.loads(row["cargo_type_json"])
        capacity = json.loads(row["total_capacity_json"])
        self.assertEqual(cargo_type["status"], "optional_missing")
        self.assertEqual(cargo_type["applicability"], "optional")
        self.assertEqual(capacity["status"], "optional_missing")
        self.assertEqual(capacity["applicability"], "optional")

    def test_not_applicable_fields_are_cleared_for_dredging_area(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "project_name": [self.value("project_name", "Проект")],
                "customer": [self.value("customer", "ООО «РПК НОРД»")],
                "port": [self.value("port", "морской порт Ростов-на-Дону")],
                "object_type": [self.value("object_type", "dredging_area")],
                "work_type": [self.value("work_type", "dredging_maintenance")],
                "cargo_type": [self.value("cargo_type", ["грунт"])],
                "total_capacity": [self.value("total_capacity", {"value": 1.0, "unit": "thousand_tons_per_year"})],
            },
        )

        row = self.conn.execute("SELECT status, cargo_type_json, total_capacity_json, cargo_capacities_json FROM project_cards_v2").fetchone()
        self.assertEqual(row["status"], "verified")
        cargo_type = json.loads(row["cargo_type_json"])
        capacity = json.loads(row["total_capacity_json"])
        cargo_capacities = json.loads(row["cargo_capacities_json"])
        self.assertEqual(cargo_type["status"], "not_applicable")
        self.assertEqual(cargo_type["value"], [])
        self.assertEqual(capacity["status"], "not_applicable")
        self.assertIsNone(capacity["value"])
        self.assertEqual(cargo_capacities["status"], "not_applicable")
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM evidence_items WHERE field IN ('cargo_type', 'total_capacity', 'cargo_capacities')").fetchone()[0], 0)

    def test_conflicting_single_field_marks_card_needs_review(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "customer": [
                    self.value("customer", "ООО «РПК НОРД»"),
                    self.value("customer", "ООО «Другая компания»"),
                ]
            },
        )

        row = self.conn.execute("SELECT customer_json, status FROM project_cards_v2").fetchone()
        customer = json.loads(row["customer_json"])
        self.assertEqual(customer["status"], "needs_review")
        self.assertEqual(row["status"], "needs_review")

    def test_object_location_conflict_does_not_block_card_when_port_is_present(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "project_name": [self.value("project_name", "Проект")],
                "customer": [self.value("customer", "ООО «РПК НОРД»")],
                "port": [self.value("port", "морской порт Новороссийск")],
                "object_location": [
                    self.value("object_location", "Участок, отведенный под строительство объектов"),
                    self.value("object_location", "территория терминального комплекса в Краснодарском крае"),
                ],
                "object_type": [self.value("object_type", "non_typical")],
                "work_type": [self.value("work_type", "current_activity")],
            },
        )

        row = self.conn.execute("SELECT object_location_json, status, review_reasons_json FROM project_cards_v2").fetchone()
        location = json.loads(row["object_location_json"])
        self.assertEqual(location["status"], "needs_review")
        self.assertNotIn("object_location:conflict", json.loads(row["review_reasons_json"]))
        self.assertEqual(row["status"], "verified")

    def test_customer_compatible_short_and_full_names_are_merged(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "customer": [
                    self.value("customer", "ООО «Зерновой Терминальный комплекс»"),
                    self.value("customer", "ООО «Зерновой Терминальный комплекс Тамань»"),
                ]
            },
        )

        row = self.conn.execute("SELECT customer_json, status FROM project_cards_v2").fetchone()
        customer = json.loads(row["customer_json"])
        self.assertEqual(customer["status"], "valid")
        self.assertEqual(customer["value"], "ООО «Зерновой Терминальный комплекс Тамань»")
        self.assertEqual(customer["resolution_note"], "merged_compatible_customer_names")

    def test_object_location_merges_project_location_details(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "object_location": [
                    self.valid_value(
                        "object_location",
                        "залив Ковш",
                        "Участок проектирования расположен на левом берегу реки Дон в заливе Ковш.",
                    ),
                    self.valid_value(
                        "object_location",
                        "порт Ростов-на-Дону",
                        "Территория проектирования представляет собой территорию порта.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT object_location_json, status FROM project_cards_v2").fetchone()
        location = json.loads(row["object_location_json"])
        self.assertEqual(location["status"], "valid")
        self.assertIn("залив Ковш", location["value"])
        self.assertIn("порт Ростов-на-Дону", location["value"])

    def test_canonical_ports_are_merged_without_port_prefix(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "port": [
                    self.valid_value(
                        "port",
                        "Ростов-на-Дону",
                        "Объект расположен в акватории морского порта Ростов-на-Дону.",
                    ),
                    self.valid_value(
                        "port",
                        "Тамань",
                        "Объект расположен в границах морского порта Тамань.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT port_json FROM project_cards_v2").fetchone()
        port = json.loads(row["port_json"])
        self.assertEqual(port["status"], "valid")
        self.assertEqual(port["value"], "Ростов-на-Дону; Тамань")
        self.assertEqual(port["resolution_note"], "merged_multi_port_project")

    def test_unknown_port_is_kept_and_marks_card_for_review(self) -> None:
        value = self.valid_value(
            "port",
            "Тестовый Залив",
            "Объект расположен в акватории морского порта Тестовый Залив.",
            confidence="medium",
        )
        value.validation_errors.append("unknown_port_name")

        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={"port": [value]},
        )

        row = self.conn.execute("SELECT port_json, status, review_reasons_json FROM project_cards_v2").fetchone()
        port = json.loads(row["port_json"])
        self.assertEqual(port["value"], "Тестовый Залив")
        self.assertEqual(port["status"], "needs_review")
        self.assertEqual(port["normalization_status"], "unknown_port_name")
        self.assertEqual(row["status"], "needs_review")
        self.assertIn("port:conflict", json.loads(row["review_reasons_json"]))

    def test_object_location_merges_compatible_marine_location_details(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "object_location": [
                    self.valid_value(
                        "object_location",
                        "Кольский залив",
                        "Проектируемый объект расположен на акватории Кольского залива.",
                    ),
                    self.valid_value(
                        "object_location",
                        "Среднее колено Кольского залива",
                        "Баренцевом море, на акватории среднего колена Кольского залива в районе мыса Шестакова.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT object_location_json FROM project_cards_v2").fetchone()
        location = json.loads(row["object_location_json"])
        self.assertEqual(location["status"], "valid")
        self.assertIn("Кольский залив", location["value"])
        self.assertIn("Среднее колено", location["value"])

    def test_object_location_merges_coordinates_with_marine_location(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "object_location": [
                    self.valid_value("object_location", "Акватория морского порта Мурманск", "Объект расположен в акватории морского порта Мурманск."),
                    self.valid_value("object_location", "69°03'13\" СШ, 033°07'25\" ВД", "Координаты: 69°03'13\" СШ, 033°07'25\" ВД."),
                    self.valid_value("object_location", "Мурманская область, город Мурманск", "Мурманская область, город Мурманск."),
                ]
            },
        )

        row = self.conn.execute("SELECT object_location_json FROM project_cards_v2").fetchone()
        location = json.loads(row["object_location_json"])
        self.assertEqual(location["status"], "valid")
        self.assertIn("Акватория морского порта Мурманск", location["value"])
        self.assertIn("69°03", location["value"])

    def test_object_type_terminal_complex_merges_component_type(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "object_type": [
                    self.value("object_type", "terminal_complex"),
                    self.value("object_type", "berth"),
                ]
            },
        )

        row = self.conn.execute("SELECT object_type_json FROM project_cards_v2").fetchone()
        object_type = json.loads(row["object_type_json"])
        self.assertEqual(object_type["status"], "valid")
        self.assertEqual(object_type["value"], "terminal_complex")

    def test_object_type_berth_beats_component_storage(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "object_type": [
                    self.valid_value(
                        "object_type",
                        "warehouse_or_storage",
                        "В составе проекта предусмотрен склад инертных грузов.",
                    ),
                    self.valid_value(
                        "object_type",
                        "berth",
                        "Наименование объекта: строительство причального сооружения. Причал инертных грузов.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT object_type_json FROM project_cards_v2").fetchone()
        object_type = json.loads(row["object_type_json"])
        self.assertEqual(object_type["status"], "valid")
        self.assertEqual(object_type["value"], "berth")
        self.assertEqual(object_type["resolution_note"], "selected_berth_over_component_object_types")

    def test_object_type_service_beats_background_terminal_context(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "object_type": [
                    self.valid_value(
                        "object_type",
                        "terminal_complex",
                        "В границах территории морского порта расположены угольный терминал и нефтеналивной терминал.",
                    ),
                    self.valid_value(
                        "object_type",
                        "port_service_activity",
                        "Деятельность по оказанию услуг по буксирному обеспечению швартовых операций.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT object_type_json, cargo_type_json, total_capacity_json FROM project_cards_v2").fetchone()
        object_type = json.loads(row["object_type_json"])
        cargo_type = json.loads(row["cargo_type_json"])
        total_capacity = json.loads(row["total_capacity_json"])
        self.assertEqual(object_type["status"], "valid")
        self.assertEqual(object_type["value"], "port_service_activity")
        self.assertEqual(cargo_type["applicability"], "optional")
        self.assertEqual(total_capacity["applicability"], "optional")

    def test_object_type_non_typical_beats_component_context(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "object_type": [
                    self.valid_value(
                        "object_type",
                        "warehouse_or_storage",
                        "В складках дели не оставалось рыбы.",
                    ),
                    self.valid_value(
                        "object_type",
                        "non_typical",
                        "Деятельность по эксплуатации полигона аквакультуры.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT object_type_json, cargo_type_json FROM project_cards_v2").fetchone()
        object_type = json.loads(row["object_type_json"])
        cargo_type = json.loads(row["cargo_type_json"])
        self.assertEqual(object_type["value"], "non_typical")
        self.assertEqual(cargo_type["applicability"], "optional")

    def test_object_type_project_berth_beats_terminal_context(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "object_type": [
                    self.valid_value(
                        "object_type",
                        "terminal_complex",
                        "Развитие причальной линии ограничено границами земельного участка терминала.",
                    ),
                    self.valid_value(
                        "object_type",
                        "berth",
                        "Наименование объекта: реконструкция причала N34 в морском порту.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT object_type_json, cargo_type_json, total_capacity_json FROM project_cards_v2").fetchone()
        object_type = json.loads(row["object_type_json"])
        cargo_type = json.loads(row["cargo_type_json"])
        total_capacity = json.loads(row["total_capacity_json"])
        self.assertEqual(object_type["value"], "berth")
        self.assertEqual(object_type["resolution_note"], "selected_project_berth_over_terminal_context")
        self.assertEqual(cargo_type["applicability"], "optional")
        self.assertEqual(total_capacity["applicability"], "optional")

    def test_object_type_voting_dredging_beats_berth_background(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "object_type": [
                    self.valid_value(
                        "object_type",
                        "berth",
                        "Экологическое обоснование хозяйственной деятельности по поддержанию проектных глубин на акватории Причалов №№1-6.",
                    ),
                    self.valid_value(
                        "object_type",
                        "dredging_area",
                        "При проведении дноуглубительных работ выполняется поддержание проектных глубин.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT object_type_json, cargo_type_json FROM project_cards_v2").fetchone()
        object_type = json.loads(row["object_type_json"])
        cargo_type = json.loads(row["cargo_type_json"])
        self.assertEqual(object_type["value"], "dredging_area")
        self.assertEqual(object_type["resolution_note"], "selected_by_object_type_voting")
        self.assertEqual(cargo_type["applicability"], "not_applicable")

    def test_object_type_voting_conveyor_project_beats_terminal_background(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "object_type": [
                    self.valid_value(
                        "object_type",
                        "terminal_complex",
                        "Технологические схемы грузовых работ на объекте соответствуют назначению перегрузочного комплекса.",
                    ),
                    self.valid_value(
                        "object_type",
                        "conveyor_infrastructure",
                        "Усиление подходной эстакады и устройство дополнительной линии отгрузки на суда.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT object_type_json, cargo_type_json FROM project_cards_v2").fetchone()
        object_type = json.loads(row["object_type_json"])
        cargo_type = json.loads(row["cargo_type_json"])
        self.assertEqual(object_type["value"], "conveyor_infrastructure")
        self.assertEqual(object_type["resolution_note"], "selected_by_object_type_voting")
        self.assertEqual(cargo_type["applicability"], "optional")

    def test_work_type_voting_dredging_maintenance_beats_current_activity_label(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "work_type": [
                    self.valid_value(
                        "work_type",
                        "current_activity",
                        "Экологическое обоснование хозяйственной деятельности по поддержанию проектных глубин.",
                    ),
                    self.valid_value(
                        "work_type",
                        "dredging_maintenance",
                        "Работы выполняются для поддержания проектных глубин на акватории порта.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT work_type_json FROM project_cards_v2").fetchone()
        work_type = json.loads(row["work_type_json"])
        self.assertEqual(work_type["value"], "dredging_maintenance")
        self.assertEqual(work_type["resolution_note"], "selected_by_work_type_voting")

    def test_work_type_voting_current_activity_beats_unrelated_reconstruction(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "work_type": [
                    self.valid_value(
                        "work_type",
                        "reconstruction",
                        "Перечень документов по строительству, капитальному ремонту и реконструкции автомобильных дорог.",
                    ),
                    self.valid_value(
                        "work_type",
                        "current_activity",
                        "Обоснование хозяйственной деятельности при эксплуатации рейдов приплава и причалов.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT work_type_json FROM project_cards_v2").fetchone()
        work_type = json.loads(row["work_type_json"])
        self.assertEqual(work_type["value"], "current_activity")
        self.assertEqual(work_type["resolution_note"], "selected_by_work_type_voting")

    def test_multi_port_known_values_are_merged(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "port": [
                    self.valid_value("port", "Петропавловск-Камчатский", "Морской порт Петропавловск-Камчатский"),
                    self.valid_value("port", "Владивосток", "Морской порт Владивосток"),
                    self.valid_value("port", "Находка", "Морской порт Находка"),
                    self.valid_value("port", "Восточный", "Морской порт Восточный"),
                    self.valid_value("port", "Посьет", "Морской порт Посьет"),
                    self.valid_value("port", "Зарубино", "Морской порт Зарубино"),
                    self.valid_value("port", "Ольга", "Морской порт Ольга"),
                    self.valid_value("port", "Усть-Луга", "Морской порт Усть-Луга"),
                    self.valid_value("port", "Приморск", "Морской порт Приморск"),
                ]
            },
        )

        row = self.conn.execute("SELECT port_json, status, review_reasons_json FROM project_cards_v2").fetchone()
        port = json.loads(row["port_json"])
        self.assertEqual(port["status"], "valid")
        self.assertEqual(port["resolution_note"], "merged_multi_port_project")
        self.assertNotIn("port:conflict", json.loads(row["review_reasons_json"]))

    def test_capacity_merges_same_numeric_value_with_different_source_text(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "total_capacity": [
                    self.value("total_capacity", {"value": 12000.0, "unit": "thousand_tons_per_year", "source_text": "Грузооборот комплекса составляет 12 000 тыс. тонн в год"}),
                    self.value("total_capacity", {"value": 12000.0, "unit": "thousand_tons_per_year", "source_text": "Грузооборот проектируемого РПК - 12 000 тыс. тонн в год"}),
                ]
            },
        )

        row = self.conn.execute("SELECT total_capacity_json FROM project_cards_v2").fetchone()
        capacity = json.loads(row["total_capacity_json"])
        self.assertEqual(capacity["status"], "valid")
        self.assertEqual(capacity["value"]["value"], 12000.0)

    def test_total_capacity_prefers_project_turnover_over_component_capacity(self) -> None:
        replace_card_evidence_and_project_card(
            self.conn,
            announcement_id=1,
            values_by_field={
                "total_capacity": [
                    self.valid_value(
                        "total_capacity",
                        {"value": 542.0, "unit": "thousand_tons_per_year", "source_text": "542 тыс. т/год"},
                        "Расчетная пропускная способность на один причал составляет 542 тыс. т/год.",
                    ),
                    self.valid_value(
                        "total_capacity",
                        {"value": 443.0, "unit": "thousand_tons_per_year", "source_text": "443 тыс. т/год"},
                        "Плановый годовой грузооборот после реализации проекта составляет 443 тыс. т/год.",
                    ),
                ]
            },
        )

        row = self.conn.execute("SELECT total_capacity_json FROM project_cards_v2").fetchone()
        capacity = json.loads(row["total_capacity_json"])
        self.assertEqual(capacity["status"], "valid")
        self.assertEqual(capacity["value"]["value"], 443.0)
        self.assertEqual(capacity["resolution_note"], "selected_total_capacity_over_component_values")

    def test_assembles_answer_evidence_pack_by_topic(self) -> None:
        refs = replace_answer_evidence_pack(
            self.conn,
            announcement_id=1,
            values_by_topic={
                "berths": [
                    ValidatedExtractionValue(
                        field_or_topic="berths",
                        source_id="src_1",
                        quote="Длина причала составляет 230 м.",
                        raw_value="Длина причала составляет 230 м.",
                        normalized_value="Длина причала составляет 230 м.",
                        confidence="high",
                        validation_status="valid",
                        validation_errors=[],
                    )
                ]
            },
            model_name="test-model",
        )

        self.assertEqual(len(refs), 1)
        self.assertEqual(
            self.conn.execute("SELECT COUNT(*) FROM evidence_items WHERE evidence_type = 'answer_evidence'").fetchone()[0],
            1,
        )
        row = self.conn.execute(
            "SELECT coverage_status, evidence_refs_json FROM answer_evidence_pack_topics WHERE topic = 'berths'"
        ).fetchone()
        self.assertEqual(row["coverage_status"], "present")
        self.assertEqual(json.loads(row["evidence_refs_json"]), refs)

    def test_answer_evidence_pack_replacement_removes_stale_topic_rows(self) -> None:
        value = ValidatedExtractionValue(
            field_or_topic="dredging",
            source_id="src_1",
            quote="Дноуглубительные работы не предусмотрены.",
            raw_value="Дноуглубительные работы не предусмотрены.",
            normalized_value="Дноуглубительные работы не предусмотрены.",
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )
        replace_answer_evidence_pack(
            self.conn,
            announcement_id=1,
            values_by_topic={"dredging": [value]},
            model_name="test-model",
        )
        replace_answer_evidence_pack(
            self.conn,
            announcement_id=1,
            values_by_topic={},
            model_name="test-model",
        )

        rows = self.conn.execute(
            "SELECT coverage_status FROM answer_evidence_pack_topics WHERE announcement_id = ? AND topic = ?",
            (1, "dredging"),
        ).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["coverage_status"], "missing")

    def test_answer_evidence_pack_dedupes_repeated_quotes(self) -> None:
        value = ValidatedExtractionValue(
            field_or_topic="technology",
            source_id="src_1",
            quote="Прием зерна осуществляется круглогодично.",
            raw_value="Прием зерна осуществляется круглогодично.",
            normalized_value="Прием зерна осуществляется круглогодично.",
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )

        refs = replace_answer_evidence_pack(
            self.conn,
            announcement_id=1,
            values_by_topic={"technology": [value, value]},
            model_name="test-model",
        )

        self.assertEqual(len(refs), 1)
        self.assertEqual(
            self.conn.execute("SELECT COUNT(*) FROM evidence_items WHERE evidence_type = 'answer_evidence'").fetchone()[0],
            1,
        )

    def test_answer_evidence_pack_dedupes_contained_quotes(self) -> None:
        short = ValidatedExtractionValue(
            field_or_topic="conveyor",
            source_id="src_1",
            quote="Конвейер поставляется комплектным, укомплектованной датчиками скорости.",
            raw_value="Конвейер поставляется комплектным, укомплектованной датчиками скорости.",
            normalized_value="Конвейер поставляется комплектным, укомплектованной датчиками скорости.",
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )
        long = ValidatedExtractionValue(
            field_or_topic="conveyor",
            source_id="src_1",
            quote="Конвейер ленточный. Конвейер поставляется комплектным, укомплектованной датчиками скорости.",
            raw_value="Конвейер ленточный. Конвейер поставляется комплектным, укомплектованной датчиками скорости.",
            normalized_value="Конвейер ленточный. Конвейер поставляется комплектным, укомплектованной датчиками скорости.",
            confidence="high",
            validation_status="valid",
            validation_errors=[],
        )

        refs = replace_answer_evidence_pack(
            self.conn,
            announcement_id=1,
            values_by_topic={"conveyor": [short, long]},
            model_name="test-model",
        )

        self.assertEqual(len(refs), 1)
        row = self.conn.execute("SELECT quote FROM evidence_items WHERE evidence_type = 'answer_evidence'").fetchone()
        self.assertEqual(row["quote"], long.quote)


if __name__ == "__main__":
    unittest.main()
