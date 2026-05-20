from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.core.config import load_app_config


class ConfigEnvOverridesTests(unittest.TestCase):
    def test_env_overrides_weaviate_and_m7_llm_extraction(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "config.yaml"
            config_path.write_text(
                """
weaviate:
  url: "http://localhost:8080"
m7_llm_extraction:
  enabled: false
  provider: "ollama"
  model: "qwen2.5:7b"
  timeout_sec: 180
  max_output_tokens: 512
  card_max_output_tokens: 512
  answer_max_output_tokens: 768
  context_tokens: 4096
  warmup_enabled: true
  warmup_timeout_sec: 60
  ollama_url: "http://localhost:11434"
""",
                encoding="utf-8",
            )
            with patch.dict(
                os.environ,
                {
                    "OVOS_WEAVIATE_URL": "https://weaviate.example.test",
                    "OVOS_OLLAMA_EMBEDDING_MODEL": "nomic-embed-text",
                    "OVOS_M7_LLM_ENABLED": "true",
                    "OVOS_M7_LLM_MODEL": "llama3.1:8b",
                    "OVOS_M7_LLM_TIMEOUT_SEC": "240",
                    "OVOS_M7_LLM_MAX_OUTPUT_TOKENS": "256",
                    "OVOS_M7_LLM_CARD_MAX_OUTPUT_TOKENS": "384",
                    "OVOS_M7_LLM_ANSWER_MAX_OUTPUT_TOKENS": "1024",
                    "OVOS_M7_LLM_CONTEXT_TOKENS": "2048",
                    "OVOS_M7_LLM_WARMUP_ENABLED": "false",
                    "OVOS_M7_LLM_WARMUP_TIMEOUT_SEC": "30",
                },
            ):
                cfg = load_app_config(config_path)

        self.assertEqual(cfg.weaviate.url, "https://weaviate.example.test")
        self.assertEqual(cfg.ollama.embedding_model, "nomic-embed-text")
        self.assertTrue(cfg.m7_llm_extraction.enabled)
        self.assertEqual(cfg.m7_llm_extraction.model, "llama3.1:8b")
        self.assertEqual(cfg.m7_llm_extraction.timeout_sec, 240)
        self.assertEqual(cfg.m7_llm_extraction.max_output_tokens, 256)
        self.assertEqual(cfg.m7_llm_extraction.card_max_output_tokens, 384)
        self.assertEqual(cfg.m7_llm_extraction.answer_max_output_tokens, 1024)
        self.assertEqual(cfg.m7_llm_extraction.context_tokens, 2048)
        self.assertFalse(cfg.m7_llm_extraction.warmup_enabled)
        self.assertEqual(cfg.m7_llm_extraction.warmup_timeout_sec, 30)


if __name__ == "__main__":
    unittest.main()
