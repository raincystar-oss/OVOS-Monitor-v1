from __future__ import annotations

import sqlite3
import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.db import initialize_schema, replace_source_chunks
from ovos_monitor.pipeline.source_chunks import build_source_chunk_records


class SourceChunkBuilderTests(unittest.TestCase):
    def test_builds_section_aware_chunks_from_parsed_text(self) -> None:
        text = """
1 Общие сведения
Заказчик: ООО "РПК НОРД". Объект расположен в акватории морского порта Ростов-на-Дону.

1.1 Основные проектные решения
Проектом предусматривается реконструкция причала и организация перегрузки зерновых грузов.
Проектная мощность комплекса составляет 12 млн тонн в год.
"""

        chunks = build_source_chunk_records(
            announcement_id=467,
            document_text_id=1,
            file_id=10,
            file_name="tom_1_pz.pdf",
            text=text,
            document_type="pz",
            document_role_rank="primary",
            document_set_type="project_documentation",
            created_at="2026-05-12T00:00:00+00:00",
        )

        self.assertGreaterEqual(len(chunks), 1)
        self.assertTrue(all(chunk.source_id.startswith("src_467_10_") for chunk in chunks))
        self.assertEqual(chunks[0].document_set_type, "project_documentation")
        self.assertIn(chunks[0].chunk_kind, {"title_page", "text_block"})
        self.assertIn(chunks[0].topic_hint, {"customer", "object_location", "cargo", "capacity", "project_composition"})
        self.assertTrue(any(chunk.section_path for chunk in chunks))

    def test_detects_table_like_chunk(self) -> None:
        text = """
2.1 Проектная мощность
Наименование груза | Единица | Значение
Зерно | тыс. тонн в год | 12000
Контейнеры | TEU в год | 200000
Генеральные грузы | тыс. тонн в год | 300
"""

        chunks = build_source_chunk_records(
            announcement_id=320,
            document_text_id=2,
            file_id=20,
            file_name="capacity.pdf",
            text=text,
            document_type="tx",
            document_role_rank="primary",
            document_set_type="project_documentation",
            created_at="2026-05-12T00:00:00+00:00",
        )

        self.assertEqual(chunks[0].chunk_kind, "table")
        self.assertEqual(chunks[0].topic_hint, "capacity")
        self.assertIn("table_like", chunks[0].text_quality_flags_json)

    def test_profiled_chunks_keep_version_metadata_and_section_prefix(self) -> None:
        text = """
1.4 Описание планируемой деятельности
Объект расположен в акватории морского порта Ростов-на-Дону.
Проектом предусматривается реконструкция причала.
"""

        chunks = build_source_chunk_records(
            announcement_id=16,
            document_text_id=6,
            file_id=60,
            file_name="profiled.pdf",
            text=text,
            document_type="ovos",
            document_role_rank="primary",
            chunking_profile="local_v2",
            embedding_version="nomic-embed-text",
            include_section_path_in_text=True,
            created_at="2026-05-12T00:00:00+00:00",
        )

        self.assertTrue(chunks[0].source_id.startswith("src_local_v2_16_60_"))
        self.assertEqual(chunks[0].chunking_profile, "local_v2")
        self.assertEqual(chunks[0].embedding_version, "nomic-embed-text")
        self.assertIn("Раздел: 1.4 Описание планируемой деятельности", chunks[0].text)

    def test_creates_explicit_title_page_chunk_before_body_sections(self) -> None:
        text = """
Проектная документация
Реконструкция причала N 30 на территории ООО "Ростовский КХП"
Заказчик: ООО "Ростовский КХП"

1 Общие сведения
Объект расположен в акватории морского порта Ростов-на-Дону.
"""

        chunks = build_source_chunk_records(
            announcement_id=16,
            document_text_id=7,
            file_id=70,
            file_name="title.pdf",
            text=text,
            document_type="pz",
            document_role_rank="primary",
            created_at="2026-05-12T00:00:00+00:00",
        )

        self.assertGreaterEqual(len(chunks), 2)
        self.assertEqual(chunks[0].chunk_kind, "title_page")
        self.assertEqual(chunks[0].section_path, "Титульный лист")
        self.assertEqual(chunks[1].section_path, "1 Общие сведения")

    def test_splits_large_table_and_repeats_header(self) -> None:
        rows = "\n".join(f"Груз {idx} | тыс. тонн в год | {idx * 100}" for idx in range(1, 18))
        text = f"""
2.2 Номенклатура грузов
Таблица 1 - Грузооборот по видам грузов
Наименование груза | Единица измерения | Значение
{rows}
"""

        chunks = build_source_chunk_records(
            announcement_id=69,
            document_text_id=8,
            file_id=80,
            file_name="large_table.pdf",
            text=text,
            document_type="tx",
            document_role_rank="primary",
            table_max_chars=500,
            table_row_group_chars=450,
            include_section_path_in_text=True,
            chunking_profile="local_v2",
            created_at="2026-05-12T00:00:00+00:00",
        )

        table_chunks = [chunk for chunk in chunks if chunk.chunk_kind == "table"]
        self.assertGreater(len(table_chunks), 1)
        for chunk in table_chunks:
            self.assertIn("Раздел: 2.2 Номенклатура грузов", chunk.text)
            self.assertIn("Наименование груза | Единица измерения | Значение", chunk.text)

    def test_marks_toc_cluster_without_toc_heading_as_toc(self) -> None:
        text = """
7. ОПРЕДЕЛЕНИЕ МЕРОПРИЯТИЙ, ПРЕДОТВРАЩАЮЩИХ ВОЗДЕЙСТВИЯ ..... 229
8. ПРОГРАММА ПРОИЗВОДСТВЕННОГО ЭКОЛОГИЧЕСКОГО КОНТРОЛЯ ..... 255
9. ПЕРЕЧЕНЬ КОМПЕНСАЦИОННЫХ ВЫПЛАТ ..... 270
10. ЗАКЛЮЧЕНИЕ ..... 275
"""

        chunks = build_source_chunk_records(
            announcement_id=16,
            document_text_id=3,
            file_id=30,
            file_name="toc.pdf",
            text=text,
            document_type="ovos",
            document_role_rank="primary",
            document_set_type="project_documentation",
            created_at="2026-05-12T00:00:00+00:00",
        )

        self.assertEqual(len(chunks), 1)
        self.assertEqual(chunks[0].chunk_kind, "toc")

    def test_filters_stamp_only_and_isolated_table_row_noise(self) -> None:
        text = """
7574-ЭЭС-Э-060825-МООС-ПЗ
Лист

10 Электромеханик 1 2
11 Боцман 1 2
"""

        chunks = build_source_chunk_records(
            announcement_id=928,
            document_text_id=4,
            file_id=40,
            file_name="noise.pdf",
            text=text,
            document_type="moos",
            document_role_rank="secondary",
            document_set_type="environmental_justification",
            created_at="2026-05-12T00:00:00+00:00",
        )

        self.assertEqual(chunks, [])

    def test_filters_tiny_untagged_fragments(self) -> None:
        chunks = build_source_chunk_records(
            announcement_id=16,
            document_text_id=5,
            file_id=50,
            file_name="short.pdf",
            text="Выводы",
            document_type="ovos",
            document_role_rank="primary",
            document_set_type="project_documentation",
            created_at="2026-05-12T00:00:00+00:00",
        )

        self.assertEqual(chunks, [])

    def test_replace_source_chunks_is_idempotent_for_document_text(self) -> None:
        conn = sqlite3.connect(":memory:")
        conn.execute("PRAGMA foreign_keys = ON")
        try:
            initialize_schema(conn)
            now = "2026-05-12T00:00:00+00:00"
            conn.execute(
                """
                INSERT INTO announcements (
                    id, source_name, post_url, title, first_seen_at, last_seen_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (1, "test", "https://example.test/1", "Project", now, now),
            )
            conn.execute(
                """
                INSERT INTO files (
                    id, announcement_id, file_name, file_path, file_ext, created_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (10, 1, "doc.pdf", "data/downloads/anncmnt_1/doc.pdf", "pdf", now),
            )
            conn.execute(
                """
                INSERT INTO document_texts (
                    id, announcement_id, file_id, document_name, document_path,
                    parse_status, has_text, is_scanned, is_relevant,
                    manual_review_flag, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (20, 1, 10, "doc.pdf", "data/downloads/anncmnt_1/doc.pdf", "parsed", 1, 0, 1, 0, now, now),
            )
            first = build_source_chunk_records(
                announcement_id=1,
                document_text_id=20,
                file_id=10,
                file_name="doc.pdf",
                text="1 Общие сведения\nЗаказчик: ООО Тест.",
                document_type="pz",
                document_role_rank="primary",
                created_at=now,
            )
            second = build_source_chunk_records(
                announcement_id=1,
                document_text_id=20,
                file_id=10,
                file_name="doc.pdf",
                text="1 Общие сведения\nЗаказчик: ООО Тест. Место расположения: морской порт Азов.",
                document_type="pz",
                document_role_rank="primary",
                created_at=now,
            )

            replace_source_chunks(conn, 20, first)
            replace_source_chunks(conn, 20, second)
            count = conn.execute("SELECT COUNT(*) FROM source_chunks WHERE document_text_id = 20").fetchone()[0]
        finally:
            conn.close()

        self.assertEqual(count, len(second))


if __name__ == "__main__":
    unittest.main()
