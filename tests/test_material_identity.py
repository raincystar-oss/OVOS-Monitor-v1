from __future__ import annotations

import sqlite3
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.db import initialize_schema
from ovos_monitor.pipeline.material_identity import evaluate_and_store_material_identity


class MaterialIdentityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        initialize_schema(self.conn)
        self.now = "2026-05-14T00:00:00+00:00"

    def tearDown(self) -> None:
        self.conn.close()

    def insert_case(self, announcement_id: int, expected_title: str, chunk_text: str) -> None:
        self.conn.execute(
            """
            INSERT INTO announcements (
                id, source_name, post_url, title, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (announcement_id, "test", f"https://example.test/{announcement_id}", expected_title, self.now, self.now),
        )
        self.conn.execute(
            """
            INSERT INTO monitoring_details (
                announcement_id, activity_name, parsed_at
            ) VALUES (?, ?, ?)
            """,
            (announcement_id, expected_title, self.now),
        )
        self.conn.execute(
            """
            INSERT INTO files (
                id, announcement_id, file_name, file_path, file_ext, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (announcement_id * 10, announcement_id, "doc.pdf", "doc.pdf", "pdf", self.now),
        )
        self.conn.execute(
            """
            INSERT INTO document_texts (
                id, announcement_id, file_id, document_name, document_path,
                parse_status, has_text, is_scanned, is_relevant,
                manual_review_flag, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                announcement_id * 100,
                announcement_id,
                announcement_id * 10,
                "doc.pdf",
                "doc.pdf",
                "parsed",
                1,
                0,
                1,
                0,
                self.now,
                self.now,
            ),
        )
        self.conn.execute(
            """
            INSERT INTO source_chunks (
                source_id, announcement_id, document_text_id, file_id, file_name,
                document_role_rank, section_path, chunk_index, chunk_hash, chunk_kind,
                extraction_source, text, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                f"src_{announcement_id}",
                announcement_id,
                announcement_id * 100,
                announcement_id * 10,
                "doc.pdf",
                "primary",
                None,
                0,
                f"hash_{announcement_id}",
                "title_page",
                "parsed_text",
                chunk_text,
                self.now,
                self.now,
            ),
        )
        self.conn.commit()

    def test_detects_material_identity_match(self) -> None:
        self.insert_case(
            582,
            "3-я очередь расширения Новороссийского зернового терминала с железнодорожной составляющей",
            "ООО «НЗТ» «3-я очередь расширения Новороссийского зернового терминала с железнодорожной составляющей» Проектная документация",
        )

        result = evaluate_and_store_material_identity(self.conn, 582)

        self.assertEqual(result.status, "matched")
        row = self.conn.execute(
            "SELECT material_identity_status FROM monitoring_details WHERE announcement_id = ?",
            (582,),
        ).fetchone()
        self.assertEqual(row["material_identity_status"], "matched")

    def test_project_title_detection_does_not_treat_transport_as_port(self) -> None:
        self.insert_case(
            16,
            "Реконструкция причала №30 и линий отгрузки на воду.",
            (
                "Проектно-изыскательский и научно-исследовательский институт\n"
                "морского транспорта ООО «НовоморНИИпроект»\n"
                "ООО «Ростовский КХП»\n"
                "«Реконструкция причала №30 и линий отгрузки на воду на территории ООО «Ростовский КХП»\n"
                "Проектная документация"
            ),
        )

        result = evaluate_and_store_material_identity(self.conn, 16)

        self.assertEqual(result.status, "matched")
        self.assertIn("Реконструкция причала", result.detected_title or "")

    def test_detects_material_identity_mismatch_and_marks_manual_review(self) -> None:
        self.insert_case(
            602,
            "Терминальный комплекс по перегрузке зерновых и масличных культур АВТО-1500",
            "ООО «НЗТ» «3-я очередь расширения Новороссийского зернового терминала с железнодорожной составляющей» Проектная документация",
        )

        result = evaluate_and_store_material_identity(self.conn, 602)

        self.assertEqual(result.status, "mismatch")
        row = self.conn.execute(
            """
            SELECT material_identity_status, manual_review_status, material_identity_reason
            FROM monitoring_details
            WHERE announcement_id = ?
            """,
            (602,),
        ).fetchone()
        self.assertEqual(row["material_identity_status"], "mismatch")
        self.assertEqual(row["manual_review_status"], "material_mismatch")
        self.assertEqual(row["material_identity_reason"], "expected_title_not_found_in_downloaded_materials")

    def test_full_announcement_title_can_match_when_activity_name_is_generic(self) -> None:
        full_title = (
            "Комплекс проектно-изыскательских работ и подготовка комплекта проектной и рабочей "
            "документации на строительство причального сооружения предприятия ООО «Холсим (РУС)». "
            "Причал инертных грузов"
        )
        self.insert_case(
            10273,
            full_title,
            "Проектная документация «Комплекс проектно-изыскательских работ и подготовка комплекта "
            "проектной и рабочей документации на строительство причального сооружения предприятия "
            "ООО «Холсим (РУС)»",
        )
        self.conn.execute(
            """
            UPDATE monitoring_details
            SET activity_name = ?
            WHERE announcement_id = ?
            """,
            ("перевалка инертных грузов.", 10273),
        )
        self.conn.commit()

        result = evaluate_and_store_material_identity(self.conn, 10273)

        self.assertEqual(result.status, "matched")
        self.assertIn("Комплекс проектно-изыскательских работ", result.expected_title or "")


if __name__ == "__main__":
    unittest.main()
