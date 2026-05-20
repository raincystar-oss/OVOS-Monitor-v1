from __future__ import annotations

import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.regional_discovery.files import (
    extract_domain_like_urls_from_text,
    extract_notice_text_from_response,
)
from ovos_monitor.pipeline.regional_discovery.snapshot_sources import SnapshotResponse


class SnapshotAndFilesTests(unittest.TestCase):
    def test_snapshot_response_exposes_headers_for_text_extraction(self) -> None:
        response = SnapshotResponse(
            url="https://example.org/notice.doc",
            status_code=200,
            content="Текст уведомления о материалах".encode("cp1251"),
            headers={"Content-Type": "application/msword"},
        )

        text = extract_notice_text_from_response(response)

        self.assertIn("Текст уведомления", text)

    def test_domain_like_url_extraction_skips_pseudo_hosts(self) -> None:
        text = """
        Служебное имя Word.Document не должно считаться ссылкой.
        Корректная ссылка: docs.example.org/materials
        """

        urls = extract_domain_like_urls_from_text(text)

        self.assertEqual(urls, ["https://docs.example.org/materials"])


if __name__ == "__main__":
    unittest.main()
