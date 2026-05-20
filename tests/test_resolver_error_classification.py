from __future__ import annotations

import sys
from pathlib import Path
import unittest

import requests

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.pipeline.regional_discovery.service import classify_resolver_exception


class ResolverErrorClassificationTests(unittest.TestCase):
    def test_classifies_ssl_timeout_http_network_and_bug(self) -> None:
        self.assertEqual(
            classify_resolver_exception(requests.exceptions.SSLError("ssl"), "registry_detail_pages"),
            "resolver_error:ssl:registry_detail_pages",
        )
        self.assertEqual(
            classify_resolver_exception(requests.exceptions.ConnectTimeout("timeout"), "notice_file_list"),
            "resolver_error:timeout:notice_file_list",
        )

        response = requests.Response()
        response.status_code = 404
        http_error = requests.exceptions.HTTPError(response=response)
        self.assertEqual(
            classify_resolver_exception(http_error, "registry_detail_pages"),
            "resolver_error:http_404:registry_detail_pages",
        )
        self.assertEqual(
            classify_resolver_exception(requests.exceptions.ConnectionError("network"), "registry_detail_pages"),
            "resolver_error:network:registry_detail_pages",
        )
        self.assertEqual(
            classify_resolver_exception(RuntimeError("bug"), "registry_detail_pages"),
            "resolver_error:bug:registry_detail_pages",
        )


if __name__ == "__main__":
    unittest.main()
