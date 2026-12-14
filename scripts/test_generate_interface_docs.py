"""Static checks for standalone route extraction. No server is needed."""

import unittest
from unittest.mock import patch

import generate_interface_docs as docs


class RouteIndexTests(unittest.TestCase):
    def test_dispatch_matches_reference(self):
        page = (docs.ROOT / "docs/interfaces/http-rest-api.md").read_text()
        table = page.split("<!-- routes:start -->")[1].split("<!-- routes:end -->")[0]
        self.assertEqual(table.strip(), docs.routes())
        # No handler returns 501 (the coordinator forwards or gathers instead), so the
        # status table must not list it.
        self.assertEqual(page.count("| `501` | Not Implemented |"), 0)

    def test_dynamic_and_literal_routes(self):
        table = docs.routes().splitlines()
        self.assertIn("| `DELETE` | `/api/v1/traces/{id}` | Write |", table)
        self.assertIn("| `GET` | `/api/v1/traces/{id}` | Admin |", table)
        self.assertIn("| `GET` | `/api/v1/internal/shard/export` | Admin |", table)
        self.assertIn("| `POST` | `/api/v1/internal/shard/import` | Admin |", table)
        self.assertIn("| `GET` | `/api/v1/system/capabilities` | Admin |", table)


if __name__ == "__main__":
    unittest.main()
