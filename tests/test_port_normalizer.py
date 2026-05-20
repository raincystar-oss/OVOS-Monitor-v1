from __future__ import annotations

import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.port_normalizer import (
    extract_canonical_ports,
    extract_unknown_port_phrase,
    normalize_known_port,
)


class PortNormalizerTests(unittest.TestCase):
    def test_normalizes_port_from_location_phrase(self) -> None:
        value = normalize_known_port(
            "морской порт Ростов-на-Дону",
            "Объект расположен в акватории морского порта Ростов-на-Дону.",
        )

        self.assertEqual(value, "Ростов-на-Дону")

    def test_normalizes_big_port_with_spacing_noise(self) -> None:
        value = normalize_known_port(
            "Большой порт Санкт- Петербург",
            "В границах морского порта Большой порт Санкт- Петербург.",
        )

        self.assertEqual(value, "Большой порт Санкт-Петербург")

    def test_extracts_multiple_ports_from_title(self) -> None:
        ports = [
            item.canonical
            for item in extract_canonical_ports(
                "Ремонтное дноуглубление акваторий морских портов: Кавказ, Темрюк, Тамань, Керчь"
            )
        ]

        self.assertEqual(ports, ["Кавказ", "Темрюк", "Тамань", "Керчь"])

    def test_does_not_accept_bare_preposition_as_unknown_port(self) -> None:
        self.assertIsNone(extract_unknown_port_phrase("морской порт в"))

    def test_does_not_match_port_name_inside_other_words_or_non_port_context(self) -> None:
        ports = [
            item.canonical
            for item in extract_canonical_ports(
                "Оля",
                "Место расположения контрольной точки приведено на карте-схеме.",
            )
        ]
        self.assertEqual(ports, [])

    def test_uses_port_name_from_port_phrase_not_neighboring_district(self) -> None:
        ports = [
            item.canonical
            for item in extract_canonical_ports(
                "Темрюк",
                "Российская Федерация, Краснодарский край, Темрюкский р-н, морской порт Тамань.",
            )
        ]
        self.assertEqual(ports, ["Тамань"])

    def test_does_not_turn_fairway_description_into_unknown_port(self) -> None:
        self.assertIsNone(
            extract_unknown_port_phrase(
                "дополнительные фарватеры",
                "В акватории морского порта расположены основной и дополнительные фарватеры.",
            )
        )


if __name__ == "__main__":
    unittest.main()
