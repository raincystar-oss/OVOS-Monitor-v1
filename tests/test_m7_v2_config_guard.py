from __future__ import annotations

import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import AppConfig, load_app_config
from ovos_monitor.pipeline.m7_v2_config_guard import (
    M7V2ArchitectureConfigError,
    assert_m7_v2_architecture_config,
    validate_m7_v2_architecture_config,
)


class M7V2ConfigGuardTests(unittest.TestCase):
    def test_default_config_fails_architecture_guard_for_m7_v2_stage(self) -> None:
        cfg = AppConfig()

        issues = validate_m7_v2_architecture_config(cfg, "m7-v2-build")

        self.assertTrue(any("m7_source_chunks.chunking_profile" in issue for issue in issues))
        self.assertTrue(any("effective_source_chunk_collection" in issue for issue in issues))
        with self.assertRaises(M7V2ArchitectureConfigError):
            assert_m7_v2_architecture_config(cfg, "m7-v2-build")

    def test_architecture_config_passes_guard(self) -> None:
        cfg = load_app_config(ROOT / "config" / "config.m7_v2_llm.yaml")

        self.assertEqual(validate_m7_v2_architecture_config(cfg, "m7-v2-build"), [])
        assert_m7_v2_architecture_config(cfg, "m7-v2-build")

    def test_debug_override_allows_non_architecture_config(self) -> None:
        cfg = AppConfig()

        assert_m7_v2_architecture_config(
            cfg,
            "m7-v2-build",
            allow_non_architecture_config=True,
        )

    def test_guard_is_not_applied_to_legacy_m7_stage(self) -> None:
        cfg = AppConfig()

        self.assertEqual(validate_m7_v2_architecture_config(cfg, "m7"), [])
        assert_m7_v2_architecture_config(cfg, "m7")

    def test_guard_rejects_sqlite_fallback_in_architecture_config(self) -> None:
        cfg = load_app_config(ROOT / "config" / "config.m7_v2_llm.yaml")
        cfg.m7_retrieval.backend = "sqlite"
        cfg.m7_retrieval.allow_sqlite_fallback = True

        issues = validate_m7_v2_architecture_config(cfg, "m7-v2-retrieval-review")

        self.assertTrue(any("m7_retrieval.backend" in issue for issue in issues))
        self.assertTrue(any("m7_retrieval.allow_sqlite_fallback" in issue for issue in issues))


if __name__ == "__main__":
    unittest.main()
