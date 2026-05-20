from __future__ import annotations

import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.regional_discovery.asset_classifier import detect_material_type
from ovos_monitor.pipeline.regional_discovery.material_policy import DEFAULT_MATERIALS_POLICY, is_target_material_type


class MaterialTypeTargetsTests(unittest.TestCase):
    def test_detects_new_target_material_codes(self) -> None:
        self.assertEqual(detect_material_type("том оос", ""), "oos")
        self.assertEqual(detect_material_type("раздел охд", ""), "ohd")
        self.assertEqual(detect_material_type("раздел эохд", ""), "eohd")
        self.assertEqual(detect_material_type("план лрн", ""), "plrn")

    def test_detects_new_target_material_phrases(self) -> None:
        self.assertEqual(detect_material_type("", "охрана окружающей среды"), "oos")
        self.assertEqual(detect_material_type("", "отходы деятельности"), "ohd")
        self.assertEqual(detect_material_type("", "экологические отходы деятельности"), "eohd")

    def test_new_material_codes_are_target_types(self) -> None:
        for material_type in ("oos", "ohd", "eohd", "plrn"):
            self.assertTrue(is_target_material_type(material_type, DEFAULT_MATERIALS_POLICY))


if __name__ == "__main__":
    unittest.main()
