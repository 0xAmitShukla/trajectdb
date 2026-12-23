#!/usr/bin/env python3
"""ClickHouse source clients must send one credential scheme, never X-ClickHouse-* and Basic together.

ClickHouse refuses a request that carries `X-ClickHouse-User` / `X-ClickHouse-Key` and an
`Authorization` header at once (Code 516, "not allowed to use X-ClickHouse HTTP headers and
Authorization HTTP header simultaneously"). Both the migrator (`clickhouse_to_trajectdb.py`) and
the shadow cutover verifier (`../sandbox/shadow_cutover_verifier.py`) talk to a password-protected
ClickHouse source, so each must authenticate with the X-ClickHouse headers alone.

The live test runs only when `CLICKHOUSE_LIVE_URL` is set, for example against
`clickhouse/clickhouse-server:25.8` started with `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD`:

    CLICKHOUSE_LIVE_URL=http://127.0.0.1:8123 CLICKHOUSE_LIVE_USER=migrator \
    CLICKHOUSE_LIVE_PASSWORD=... python3 -m unittest discover -s deploy/migration \
    -p 'test_clickhouse_auth_headers.py' -v
"""

import base64
import http.server
import importlib.util
import json
import os
import sys
import threading
import unittest
import urllib.parse
from pathlib import Path
from typing import Dict, List, Optional

HERE = Path(__file__).resolve().parent
MIGRATE_PY = HERE / "clickhouse_to_trajectdb.py"
VERIFIER_PY = HERE.parent / "sandbox" / "shadow_cutover_verifier.py"

USER = "migrator"
PASSWORD = "s3cret-pw"


def load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    # Registered before exec so dataclasses with postponed annotations can resolve the module.
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


mig = load("clickhouse_to_trajectdb_auth_headers", MIGRATE_PY)
verifier = load("shadow_cutover_verifier_auth_headers", VERIFIER_PY)


def lower_keys(headers: Dict[str, str]) -> Dict[str, str]:
    return {k.lower(): v for k, v in headers.items()}


def assert_single_scheme(test: unittest.TestCase, headers: Dict[str, str]) -> None:
    keys = lower_keys(headers)
    clickhouse = sorted(k for k in keys if k.startswith("x-clickhouse-"))
    test.assertFalse(
        "authorization" in keys and clickhouse,
        f"Authorization sent together with {clickhouse}",
    )


class MockClickHouseHandler(http.server.BaseHTTPRequestHandler):
    """Accepts either credential scheme alone and refuses both together, as ClickHouse does."""

    seen: List[Dict[str, str]] = []

    def log_message(self, *args) -> None:  # keep unittest output clean
        pass

    def _reply(self, code: int, body: str) -> None:
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        self.rfile.read(length)
        headers = {k.lower(): v for k, v in self.headers.items()}
        type(self).seen.append(headers)
        has_x = any(k.startswith("x-clickhouse-") for k in headers)
        auth = headers.get("authorization")
        if has_x and auth is not None:
            self._reply(
                403,
                "Code: 516. DB::Exception: migrator: Authentication failed: it is not allowed "
                "to use X-ClickHouse HTTP headers and Authorization HTTP header simultaneously.",
            )
            return
        if has_x:
            user = headers.get("x-clickhouse-user", "default")
            key = headers.get("x-clickhouse-key", "")
        elif auth is not None and auth.startswith("Basic "):
            user, _, key = base64.b64decode(auth[6:]).decode("utf-8").partition(":")
        else:
            user, key = "default", ""
        if (user, key) != (USER, PASSWORD):
            self._reply(401, "Code: 516. DB::Exception: Authentication failed.")
            return
        params = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        if params.get("default_format") == ["JSONCompact"]:
            body = json.dumps(
                {"meta": [{"name": "x", "type": "UInt8"}], "data": [[1]], "rows": 1}
            )
        else:
            body = '{"x":1}\n'
        self._reply(200, body)


class MockClickHouse:
    def __enter__(self) -> "MockClickHouse":
        MockClickHouseHandler.seen = []
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), MockClickHouseHandler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        return self

    def __exit__(self, *exc) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    @property
    def seen(self) -> List[Dict[str, str]]:
        return MockClickHouseHandler.seen


class TestMigratorClickHouseHeaders(unittest.TestCase):
    def test_user_and_password_use_x_clickhouse_headers_only(self):
        client = mig.ClickHouseClient("http://127.0.0.1:8123", user=USER, password=PASSWORD)
        headers = lower_keys(client._headers())
        self.assertEqual(headers.get("x-clickhouse-user"), USER)
        self.assertEqual(headers.get("x-clickhouse-key"), PASSWORD)
        self.assertNotIn("authorization", headers)

    def test_no_credential_combination_mixes_schemes(self):
        for user, password in [(USER, PASSWORD), (USER, ""), ("", PASSWORD), ("", "")]:
            with self.subTest(user=user, password=password):
                client = mig.ClickHouseClient(
                    "http://127.0.0.1:8123", user=user, password=password
                )
                headers = client._headers()
                assert_single_scheme(self, headers)
                self.assertNotIn("authorization", lower_keys(headers))

    def test_password_protected_source_accepts_the_query(self):
        with MockClickHouse() as ch:
            client = mig.ClickHouseClient(
                ch.url, user=USER, password=PASSWORD, max_retries=1, timeout_secs=5.0
            )
            rows = client.query_json_each_row("SELECT 1 AS x")
            self.assertEqual(rows, [{"x": 1}])
            self.assertTrue(ch.seen)
            for headers in ch.seen:
                assert_single_scheme(self, headers)


class TestVerifierClickHouseHeaders(unittest.TestCase):
    def test_user_and_password_use_x_clickhouse_headers_only(self):
        client = verifier.ClickHouseHttpClient(
            "http://127.0.0.1:8123", user=USER, password=PASSWORD
        )
        headers = lower_keys(client.headers)
        self.assertEqual(headers.get("x-clickhouse-user"), USER)
        self.assertEqual(headers.get("x-clickhouse-key"), PASSWORD)
        self.assertNotIn("authorization", headers)

    def test_no_credential_combination_mixes_schemes(self):
        cases: List[tuple] = [
            (USER, PASSWORD),
            (USER, ""),
            (USER, None),
            (None, PASSWORD),
            (None, None),
        ]
        for user, password in cases:
            with self.subTest(user=user, password=password):
                client = verifier.ClickHouseHttpClient(
                    "http://127.0.0.1:8123", user=user, password=password
                )
                assert_single_scheme(self, client.headers)
                self.assertNotIn("authorization", lower_keys(client.headers))

    def test_password_protected_source_accepts_the_query(self):
        with MockClickHouse() as ch:
            client = verifier.ClickHouseHttpClient(
                ch.url, user=USER, password=PASSWORD, timeout=5.0
            )
            result = client.execute("SELECT 1 AS x")
            self.assertTrue(result.ok, result.error)
            self.assertEqual(result.rows, [[1]])
            self.assertTrue(ch.seen)
            for headers in ch.seen:
                assert_single_scheme(self, headers)


LIVE_URL: Optional[str] = os.environ.get("CLICKHOUSE_LIVE_URL")


@unittest.skipUnless(LIVE_URL, "set CLICKHOUSE_LIVE_URL to run against a live ClickHouse server")
class TestLivePasswordProtectedClickHouse(unittest.TestCase):
    """Against a real password-protected ClickHouse, such as clickhouse/clickhouse-server:25.8."""

    def setUp(self) -> None:
        self.url = LIVE_URL or ""
        self.user = os.environ.get("CLICKHOUSE_LIVE_USER", "")
        self.password = os.environ.get("CLICKHOUSE_LIVE_PASSWORD", "")
        if not self.user or not self.password:
            self.fail(
                "CLICKHOUSE_LIVE_USER and CLICKHOUSE_LIVE_PASSWORD must name a password user"
            )

    def test_wrong_password_is_refused(self):
        # Shows the server checks the password, so the passing tests below mean something.
        client = mig.ClickHouseClient(
            self.url, user=self.user, password=self.password + "-wrong", max_retries=1
        )
        with self.assertRaises(RuntimeError):
            client.query_json_each_row("SELECT 1 AS x")

    def test_migrator_client_queries_the_source(self):
        client = mig.ClickHouseClient(
            self.url, user=self.user, password=self.password, max_retries=1
        )
        self.assertEqual(client.query_json_each_row("SELECT 1 AS x"), [{"x": 1}])

    def test_verifier_client_queries_the_source(self):
        client = verifier.ClickHouseHttpClient(self.url, user=self.user, password=self.password)
        result = client.execute("SELECT 1 AS x")
        self.assertTrue(result.ok, result.error)
        self.assertEqual(result.rows, [[1]])


if __name__ == "__main__":
    unittest.main()
