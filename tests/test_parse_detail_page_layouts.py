from __future__ import annotations

import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.detail_parser import parse_detail_page


class ParseDetailPageLayoutsTests(unittest.TestCase):
    def test_parse_detail_page_extracts_fields_from_paragraph_layout(self) -> None:
        html = """
        <html><body>
          <p>Заказчик: ООО «ЮгБункерСервис-Кавказ»</p>
          <p>Наименование планируемой хозяйственной и иной деятельности: Строительство перевалочного комплекса в морском порту Кавказ</p>
          <p>Цель деятельности: Создание морского терминала перевалки нефтепродуктов</p>
          <p>Дата открытия доступа: 16.10.2025</p>
          <p>Материалы размещены по ссылке: https://disk.yandex.ru/i/P-KVZTHbh0KDCA</p>
        </body></html>
        """

        parsed = parse_detail_page(html, "https://o-v-o-s.ru/23/38527")

        self.assertEqual(parsed.customer_details, "ООО «ЮгБункерСервис-Кавказ»")
        self.assertEqual(parsed.activity_name, "Строительство перевалочного комплекса в морском порту Кавказ")
        self.assertEqual(parsed.activity_goal, "Создание морского терминала перевалки нефтепродуктов")
        self.assertEqual(parsed.access_open_date, "2025-10-16")
        self.assertEqual(parsed.materials_url, "https://disk.yandex.ru/i/P-KVZTHbh0KDCA")
        self.assertEqual(parsed.materials_discovery_status, "confirmed")

    def test_parse_detail_page_extracts_fields_from_mixed_list_layout(self) -> None:
        html = """
        <html><body>
          <ul class="summary">
            <li>Сведения о заказчике: АО «Нарьян-Марский морской торговый порт»</li>
            <li>Вид деятельности: Обоснование деятельности по перегрузке угля в порту Нарьян-Мар</li>
            <li>Дата открытия доступа: 01.11.2025</li>
            <li>Дата окончания доступа: 15.11.2025</li>
          </ul>
          <div class="links">
            <a href="/files/materials_ovos.pdf">Материалы общественных обсуждений</a>
          </div>
        </body></html>
        """

        parsed = parse_detail_page(html, "https://o-v-o-s.ru/83/39139")

        self.assertEqual(parsed.customer_details, "АО «Нарьян-Марский морской торговый порт»")
        self.assertEqual(parsed.activity_name, "Обоснование деятельности по перегрузке угля в порту Нарьян-Мар")
        self.assertEqual(parsed.access_open_date, "2025-11-01")
        self.assertEqual(parsed.access_deadline, "2025-11-15")
        self.assertEqual(parsed.materials_url, "https://o-v-o-s.ru/files/materials_ovos.pdf")
        self.assertEqual(parsed.materials_discovery_status, "confirmed")


if __name__ == "__main__":
    unittest.main()
