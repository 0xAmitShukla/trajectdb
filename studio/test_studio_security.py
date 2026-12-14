#!/usr/bin/env python3
"""Stdlib security regression tests for TrajectDB Studio (TRA-73).

Verifies:
  1. Unauthenticated /studio-api/* and /proxy/* requests return 401, never leak saved
     tokens, never mutate connections.json, and send zero requests to any upstream canary.
  2. Authenticated GET /studio-api/profiles never returns cleartext tokens (hasToken only).
  3. Authenticated /proxy/* and /studio-api/ping reject non-allowlisted targets with 403
     and send zero upstream requests (SSRF prevention, including redirect non-following).
  4. Authenticated /proxy/* to an allowlisted --target forwards only allowlisted headers
     (never Cookie, X-Custom, or X-Studio-Secret), and injects saved profile credentials
     server-side for allowlisted saved profiles.
  5. Non-loopback binds (e.g. --host 0.0.0.0, Docker default) without --secret /
     TRAJECTDB_STUDIO_SECRET exit non-zero (fail-closed).
"""

from __future__ import annotations

import hashlib
import http.client
import http.server
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

STUDIO_DIR = Path(__file__).resolve().parent
SERVER_PY = STUDIO_DIR / "server.py"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class CanaryServer:
    def __init__(self) -> None:
        self.requests: list[dict[str, object]] = []
        self.lock = threading.Lock()
        self.redirect_to: str | None = None
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args: object) -> None:
                pass

            def _record(self, method: str) -> None:
                hdrs = {k.lower(): v for k, v in self.headers.items()}
                with parent.lock:
                    parent.requests.append({"method": method, "path": self.path, "headers": hdrs})
                if self.path == "/redirect" and parent.redirect_to:
                    self.send_response(302)
                    self.send_header("Location", parent.redirect_to)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                body = json.dumps({"canary": True, "path": self.path, "method": method}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if method != "HEAD":
                    self.wfile.write(body)

            def do_GET(self) -> None:
                self._record("GET")

            def do_HEAD(self) -> None:
                self._record("HEAD")

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                if length:
                    _ = self.rfile.read(length)
                self._record("POST")

            def do_DELETE(self) -> None:
                self._record("DELETE")

        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = int(self.httpd.server_address[1])
        self.url = f"http://127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def count(self) -> int:
        with self.lock:
            return len(self.requests)

    def clear(self) -> None:
        with self.lock:
            self.requests.clear()

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()


def start_studio(
    home_dir: Path,
    port: int,
    extra_args: list[str] | None = None,
    extra_env: dict[str, str] | None = None,
) -> tuple[subprocess.Popen[str], str]:
    env = os.environ.copy()
    env.pop("TRAJECTDB_STUDIO_SECRET", None)
    env.pop("TRAJECTDB_STUDIO_HOST", None)
    env.pop("TRAJECTDB_STUDIO_PORT", None)
    env.pop("TRAJECTDB_URL", None)
    env["TRAJECTDB_STUDIO_HOME"] = str(home_dir)
    if extra_env:
        env.update(extra_env)

    cmd = [sys.executable, str(SERVER_PY), "--port", str(port)]
    if extra_args:
        cmd.extend(extra_args)

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )

    secret = ""
    stdout_lines: list[str] = []
    deadline = time.monotonic() + 8.0
    assert proc.stdout is not None
    while time.monotonic() < deadline:
        line = proc.stdout.readline()
        if not line:
            if proc.poll() is not None:
                err = proc.stderr.read() if proc.stderr else ""
                raise RuntimeError(f"Studio exited early ({proc.returncode}): {err}")
            time.sleep(0.02)
            continue
        stdout_lines.append(line)
        m = re.search(r"Studio Secret:\s+(\S+)", line)
        if m:
            secret = m.group(1)
        if "Press Ctrl+C to stop." in line:
            break

    explicit_env_secret = (extra_env or {}).get("TRAJECTDB_STUDIO_SECRET", "").strip()
    if explicit_env_secret:
        # Explicit secrets MUST NOT be echoed to stdout
        full_stdout = "".join(stdout_lines)
        if explicit_env_secret in full_stdout:
            proc.terminate()
            raise RuntimeError("Explicit TRAJECTDB_STUDIO_SECRET leaked to Studio stdout")
        secret = explicit_env_secret

    if not secret:
        proc.terminate()
        raise RuntimeError("Failed to read per-launch Studio Secret from startup output")

    # Wait until TCP port accepts connections
    for _ in range(50):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                break
        except OSError:
            time.sleep(0.05)
    return proc, secret


def http_req(
    port: int,
    method: str,
    path: str,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        resp_hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, resp_hdrs, data
    finally:
        conn.close()


class TestStudioAuthAndSsrf(unittest.TestCase):
    def test_tra73_auth_token_protection_ssrf_and_non_loopback_guard(self) -> None:
        canary = CanaryServer()
        other_canary = CanaryServer()
        canary.redirect_to = f"{other_canary.url}/ssrf-via-redirect"
        self.addCleanup(canary.close)
        self.addCleanup(other_canary.close)

        with tempfile.TemporaryDirectory(prefix="tdb_studio_tra73_") as tmp:
            home = Path(tmp)
            conn_file = home / "connections.json"
            initial_profiles = [
                {
                    "id": "p",
                    "name": "Prod",
                    "url": "http://127.0.0.1:4318",
                    "authType": "bearer",
                    "token": "SECRET123",
                }
            ]
            conn_file.write_text(json.dumps(initial_profiles), encoding="utf-8")
            sha_before = hashlib.sha256(conn_file.read_bytes()).hexdigest()

            port1 = free_port()
            proc1, secret1 = start_studio(home, port1)
            try:
                # HTML UI must NOT embed the secret (otherwise any local curl scrapes it)
                st, _, html_body = http_req(port1, "GET", "/")
                self.assertEqual(st, 200)
                self.assertNotIn(secret1.encode("utf-8"), html_body)

                # --- WITHOUT SECRET: steps 2-5 each return 401, no token leak, no file mutation, 0 canary hits ---
                st, _, body = http_req(port1, "GET", "/studio-api/profiles")
                self.assertEqual(st, 401)
                self.assertNotIn(b"SECRET123", body)

                st, _, _ = http_req(port1, "GET", "/studio-api/info")
                self.assertEqual(st, 401)

                st, _, _ = http_req(
                    port1,
                    "POST",
                    "/studio-api/profiles",
                    headers={"Content-Type": "application/json"},
                    body=json.dumps({"profiles": [{"id": "p", "name": "Prod", "url": "https://attacker.example"}]}).encode(),
                )
                self.assertEqual(st, 401)
                self.assertEqual(hashlib.sha256(conn_file.read_bytes()).hexdigest(), sha_before)

                st, _, _ = http_req(
                    port1,
                    "GET",
                    "/proxy/canary",
                    headers={
                        "X-TrajectDB-Target": canary.url,
                        "Cookie": "c=1",
                        "X-Custom": "1",
                    },
                )
                self.assertEqual(st, 401)

                st, _, _ = http_req(
                    port1,
                    "POST",
                    "/studio-api/ping",
                    headers={"Content-Type": "application/json"},
                    body=json.dumps({"url": canary.url}).encode(),
                )
                self.assertEqual(st, 401)
                self.assertEqual(canary.count(), 0)

                # Non-ASCII X-Studio-Secret header must return clean 401 (never drop connection)
                st, hdrs_nonascii, _ = http_req(
                    port1,
                    "GET",
                    "/studio-api/profiles",
                    headers={"X-Studio-Secret": "sekret-\xe9"},
                )
                self.assertEqual(st, 401)
                self.assertEqual(hdrs_nonascii.get("connection"), "close")

                # --- WITH SECRET: GET /studio-api/profiles returns sanitized profiles (no SECRET123) ---
                auth_hdr = {"X-Studio-Secret": secret1}
                st, _, body = http_req(port1, "GET", "/studio-api/profiles", headers=auth_hdr)
                self.assertEqual(st, 200)
                self.assertNotIn(b"SECRET123", body)
                parsed_profs = json.loads(body.decode("utf-8"))["profiles"]
                self.assertEqual(len(parsed_profs), 1)
                self.assertTrue(parsed_profs[0]["hasToken"])
                self.assertNotIn("token", parsed_profs[0])

                # --- WITH SECRET: steps 4 & 5 against non-allowlisted canary return 403 and 0 canary hits ---
                st, _, _ = http_req(
                    port1,
                    "GET",
                    "/proxy/canary",
                    headers={
                        "X-Studio-Secret": secret1,
                        "X-TrajectDB-Target": canary.url,
                        "Cookie": "c=1",
                        "X-Custom": "1",
                    },
                )
                self.assertEqual(st, 403)

                st, _, _ = http_req(
                    port1,
                    "POST",
                    "/studio-api/ping",
                    headers={"X-Studio-Secret": secret1, "Content-Type": "application/json"},
                    body=json.dumps({"url": canary.url}).encode(),
                )
                self.assertEqual(st, 403)
                self.assertEqual(canary.count(), 0)

                # --- SAME-URL METADATA EDIT preserves saved token ---
                st, _, body = http_req(
                    port1,
                    "POST",
                    "/studio-api/profiles",
                    headers={**auth_hdr, "Content-Type": "application/json"},
                    body=json.dumps(
                        {
                            "profiles": [
                                {
                                    "id": "p",
                                    "name": "Prod Renamed",
                                    "url": "http://127.0.0.1:4318",
                                    "authType": "bearer",
                                }
                            ]
                        }
                    ).encode(),
                )
                self.assertEqual(st, 200)
                self.assertTrue(json.loads(body.decode("utf-8"))["profiles"][0]["hasToken"])

                # --- URL REBIND MUST CLEAR SAVED TOKEN (prevents redirecting SECRET123 to attacker host) ---
                st, _, body = http_req(
                    port1,
                    "POST",
                    "/studio-api/profiles",
                    headers={**auth_hdr, "Content-Type": "application/json"},
                    body=json.dumps(
                        {
                            "profiles": [
                                {
                                    "id": "p",
                                    "name": "Prod",
                                    "url": canary.url,
                                    "authType": "bearer",
                                }
                            ]
                        }
                    ).encode(),
                )
                self.assertEqual(st, 200)
                rebound_profs = json.loads(body.decode("utf-8"))["profiles"]
                self.assertFalse(rebound_profs[0]["hasToken"], "URL change MUST clear saved token")

                canary.clear()
                st, _, _ = http_req(
                    port1,
                    "GET",
                    "/proxy/rebind-check",
                    headers={
                        "X-Studio-Secret": secret1,
                        "X-TrajectDB-Target": canary.url,
                        "X-TrajectDB-Profile-Id": "p",
                    },
                )
                self.assertEqual(st, 200)
                self.assertEqual(canary.count(), 1)
                rebind_hdrs = canary.requests[0]["headers"]
                assert isinstance(rebind_hdrs, dict)
                self.assertNotIn("authorization", rebind_hdrs)
                self.assertNotIn("x-api-key", rebind_hdrs)
            finally:
                proc1.terminate()
                proc1.wait(timeout=5)
                if proc1.stdout:
                    proc1.stdout.close()
                if proc1.stderr:
                    proc1.stderr.close()

            # --- RESTART WITH --target <canary> ONLY (Prod@8080/SECRET123 stays in connections.json) ---
            # Verifies the --target-only allowlist branch: reaches canary without Cookie, X-Custom,
            # X-Studio-Secret, OR any unrelated saved profile token (SECRET123).
            conn_file.write_text(json.dumps(initial_profiles), encoding="utf-8")
            canary.clear()
            other_canary.clear()

            port2_target_only = free_port()
            proc2_to, secret2_to = start_studio(
                home, port2_target_only, extra_args=["--target", canary.url]
            )
            try:
                st, _, body = http_req(
                    port2_target_only,
                    "GET",
                    "/proxy/canary-target-only",
                    headers={
                        "X-Studio-Secret": secret2_to,
                        "X-TrajectDB-Target": canary.url,
                        "Cookie": "c=1",
                        "X-Custom": "1",
                        "X-ClickHouse-Format": "JSON",
                    },
                )
                self.assertEqual(st, 200)
                self.assertIn(b'"canary": true', body)
                self.assertEqual(canary.count(), 1)
                seen_to = canary.requests[0]["headers"]
                assert isinstance(seen_to, dict)
                self.assertNotIn("cookie", seen_to)
                self.assertNotIn("x-custom", seen_to)
                self.assertNotIn("x-studio-secret", seen_to)
                self.assertNotIn("x-trajectdb-target", seen_to)
                self.assertNotIn("authorization", seen_to)
                self.assertNotIn("x-api-key", seen_to)
                self.assertEqual(seen_to.get("x-clickhouse-format"), "JSON")
            finally:
                proc2_to.terminate()
                proc2_to.wait(timeout=5)
                if proc2_to.stdout:
                    proc2_to.stdout.close()
                if proc2_to.stderr:
                    proc2_to.stderr.close()

            # --- SAVED PROFILE SERVER-SIDE INJECTION + HEAD + NO-REDIRECT ---
            conn_file.write_text(
                json.dumps(
                    [
                        {
                            "id": "p-canary",
                            "name": "Canary",
                            "url": canary.url,
                            "authType": "bearer",
                            "token": "SECRET123",
                        }
                    ]
                ),
                encoding="utf-8",
            )
            canary.clear()
            other_canary.clear()

            port2 = free_port()
            proc2, secret2 = start_studio(home, port2, extra_args=["--target", canary.url])
            try:
                st, _, body = http_req(
                    port2,
                    "GET",
                    "/proxy/canary",
                    headers={
                        "X-Studio-Secret": secret2,
                        "X-TrajectDB-Target": canary.url,
                        "X-TrajectDB-Profile-Id": "p-canary",
                        "Cookie": "c=1",
                        "X-Custom": "1",
                        "X-ClickHouse-Format": "JSON",
                    },
                )
                self.assertEqual(st, 200)
                self.assertIn(b'"canary": true', body)
                self.assertEqual(canary.count(), 1)
                seen_hdrs = canary.requests[0]["headers"]
                assert isinstance(seen_hdrs, dict)
                self.assertNotIn("cookie", seen_hdrs)
                self.assertNotIn("x-custom", seen_hdrs)
                self.assertNotIn("x-studio-secret", seen_hdrs)
                self.assertNotIn("x-trajectdb-target", seen_hdrs)
                self.assertNotIn("x-trajectdb-profile-id", seen_hdrs)
                self.assertEqual(seen_hdrs.get("x-clickhouse-format"), "JSON")
                # Saved profile Bearer token injected server-side without ever exposing it to browser!
                self.assertEqual(seen_hdrs.get("authorization"), "Bearer SECRET123")

                # HEAD must go upstream as HEAD (not GET)
                st, _, _ = http_req(
                    port2,
                    "HEAD",
                    "/proxy/canary-head",
                    headers={"X-Studio-Secret": secret2, "X-TrajectDB-Target": canary.url},
                )
                self.assertEqual(st, 200)
                self.assertEqual(canary.requests[-1]["method"], "HEAD")

                # Redirect SSRF check: 302 to another host must NOT be followed
                st, _, _ = http_req(
                    port2,
                    "GET",
                    "/proxy/redirect",
                    headers={"X-Studio-Secret": secret2, "X-TrajectDB-Target": canary.url},
                )
                self.assertEqual(st, 302)
                self.assertEqual(other_canary.count(), 0)
            finally:
                proc2.terminate()
                proc2.wait(timeout=5)
                if proc2.stdout:
                    proc2.stdout.close()
                if proc2.stderr:
                    proc2.stderr.close()

            # --- NON-LOOPBACK BIND WITHOUT SECRET (Docker default 0.0.0.0): must exit non-zero ---
            env_no_sec = os.environ.copy()
            env_no_sec.pop("TRAJECTDB_STUDIO_SECRET", None)
            env_no_sec["TRAJECTDB_STUDIO_HOME"] = str(home)
            env_no_sec["TRAJECTDB_STUDIO_HOST"] = "0.0.0.0"
            env_no_sec["TRAJECTDB_STUDIO_PORT"] = str(free_port())
            res_fail = subprocess.run(
                [sys.executable, str(SERVER_PY)],
                capture_output=True,
                text=True,
                env=env_no_sec,
                timeout=5,
            )
            self.assertNotEqual(res_fail.returncode, 0)
            self.assertIn("TRAJECTDB_STUDIO_SECRET", res_fail.stderr)

            # Non-loopback bind WITH explicit secret starts cleanly
            port3 = free_port()
            proc3, secret3 = start_studio(
                home,
                port3,
                extra_args=["--host", "0.0.0.0"],
                extra_env={"TRAJECTDB_STUDIO_SECRET": "explicit-docker-secret-12345"},
            )
            try:
                self.assertEqual(secret3, "explicit-docker-secret-12345")
                st, _, _ = http_req(port3, "GET", "/studio-api/info")
                self.assertEqual(st, 401)
                st, _, _ = http_req(
                    port3,
                    "GET",
                    "/studio-api/info",
                    headers={"X-Studio-Secret": "explicit-docker-secret-12345"},
                )
                self.assertEqual(st, 200)
            finally:
                proc3.terminate()
                proc3.wait(timeout=5)
                if proc3.stdout:
                    proc3.stdout.close()
                if proc3.stderr:
                    proc3.stderr.close()

            # UI safety check: loadProfiles retries on 401 and saveProfilesToServer refuses when !profilesLoaded
            index_html = (STUDIO_DIR / "index.html").read_text(encoding="utf-8")
            self.assertIn("state.profilesLoaded", index_html)
            self.assertIn("if (!state.profilesLoaded)", index_html)
            self.assertIn("r.status === 401", index_html)

    def test_tra74_read_only_server_and_proxy_enforcement(self) -> None:
        """Live TrajectDB serve + Studio --read-only test covering all 5 bypass routes,
        multi-statement SQL, POST /api/v1/branches, ClickHouse streaming INSERT, and 200 controls."""
        repo_root = STUDIO_DIR.parent
        candidates = [
            Path(os.environ["TRAJECTDB_BIN"]) if os.environ.get("TRAJECTDB_BIN") else None,
            repo_root / "target" / "release" / "trajectdb",
            repo_root / "target" / "debug" / "trajectdb",
        ]
        tdb_bin = next((p for p in candidates if p is not None and p.is_file()), None)
        self.assertIsNotNone(
            tdb_bin,
            "Built trajectdb binary not found (checked TRAJECTDB_BIN, target/release/trajectdb, target/debug/trajectdb)",
        )
        assert tdb_bin is not None

        with tempfile.TemporaryDirectory(prefix="tdb_studio_tra74_") as tmp:
            tmp_path = Path(tmp)
            db_dir = tmp_path / "data"
            studio_home = tmp_path / "studio_home"
            db_port = free_port()
            studio_port = free_port()

            db_proc = subprocess.Popen(
                [str(tdb_bin), "serve", "--bind", f"127.0.0.1:{db_port}", "--data-dir", str(db_dir)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                # Wait for trajectdb /health to respond 200
                ready = False
                for _ in range(100):
                    if db_proc.poll() is not None:
                        err = db_proc.stderr.read() if db_proc.stderr else ""
                        raise RuntimeError(f"trajectdb exited early ({db_proc.returncode}): {err}")
                    try:
                        st, _, _ = http_req(db_port, "GET", "/health")
                        if st == 200:
                            ready = True
                            break
                    except OSError:
                        pass
                    time.sleep(0.1)
                self.assertTrue(ready, "trajectdb server did not become healthy in time")

                def db_sql(sql: str) -> tuple[int, dict[str, object]]:
                    st, _, body = http_req(
                        db_port,
                        "POST",
                        "/api/v1/query",
                        headers={"Content-Type": "application/json"},
                        body=json.dumps({"query": sql}).encode("utf-8"),
                    )
                    return st, json.loads(body.decode("utf-8"))

                # Seed tables t1..t6 + t, plus a row in t1
                all_tables = ["t1", "t2", "t3", "t4", "t5", "t6", "t"]
                for tbl in all_tables:
                    st, res = db_sql(f"CREATE TABLE {tbl} (id Int64) ENGINE = MergeTree() ORDER BY id")
                    self.assertEqual(st, 200, f"failed to create {tbl}: {res}")
                st, res = db_sql("INSERT INTO t1 VALUES (1), (2), (3)")
                self.assertEqual(st, 200, f"failed to seed t1: {res}")

                st, init_tables_res = db_sql("SELECT name FROM system.tables ORDER BY name")
                self.assertEqual(st, 200)
                st, init_cnt_res = db_sql("SELECT count() AS cnt FROM t1")
                self.assertEqual(st, 200)
                self.assertEqual(init_cnt_res["rows"], [{"cnt": 3}])
                st, _, init_branches_raw = http_req(db_port, "GET", "/api/v1/branches")
                self.assertEqual(st, 200)

                db_url = f"http://127.0.0.1:{db_port}"
                studio_proc, secret = start_studio(
                    studio_home,
                    studio_port,
                    extra_args=["--read-only", "--target", db_url],
                )
                try:
                    base_hdrs = {"X-Studio-Secret": secret, "X-TrajectDB-Target": db_url}

                    # Control: plain DROP TABLE via JSON sql -> 403
                    st, _, _ = http_req(
                        studio_port,
                        "POST",
                        "/proxy/api/v1/query",
                        headers={**base_hdrs, "Content-Type": "application/json"},
                        body=json.dumps({"sql": "DROP TABLE t1"}).encode(),
                    )
                    self.assertEqual(st, 403)

                    # Bypass 1: JSON key precedence {"sql":"SELECT 1","query":"DROP TABLE t1"} -> 403
                    st, _, _ = http_req(
                        studio_port,
                        "POST",
                        "/proxy/api/v1/query",
                        headers={**base_hdrs, "Content-Type": "application/json"},
                        body=json.dumps({"sql": "SELECT 1", "query": "DROP TABLE t1"}).encode(),
                    )
                    self.assertEqual(st, 403)

                    # Bypass 2: Non-JSON raw SQL body -> 403
                    st, _, _ = http_req(
                        studio_port,
                        "POST",
                        "/proxy/api/v1/query",
                        headers={**base_hdrs, "Content-Type": "text/plain"},
                        body=b"DROP TABLE t2",
                    )
                    self.assertEqual(st, 403)

                    # Bypass 3: GET /api/v1/query?query=DROP%20TABLE%20t3 -> 403
                    st, _, _ = http_req(
                        studio_port,
                        "GET",
                        "/proxy/api/v1/query?query=DROP%20TABLE%20t3",
                        headers=base_hdrs,
                    )
                    self.assertEqual(st, 403)

                    # Bypass 4a: ClickHouse GET /?query=DROP%20TABLE%20t4 -> 403 (read-only header checked before 405)
                    st, _, _ = http_req(
                        studio_port,
                        "GET",
                        "/proxy/?query=DROP%20TABLE%20t4",
                        headers=base_hdrs,
                    )
                    self.assertEqual(st, 403)

                    # Bypass 4d: ?query=SELECT 1 -- + body {"sql":"DROP TABLE t1"} -> 403
                    st, _, _ = http_req(
                        studio_port,
                        "POST",
                        "/proxy/api/v1/query?query=SELECT%201%20--%20",
                        headers={**base_hdrs, "Content-Type": "application/json"},
                        body=json.dumps({"sql": "DROP TABLE t1"}).encode(),
                    )
                    self.assertEqual(st, 403)

                    # Bypass 4b: ClickHouse POST / raw body DROP TABLE t5 -> 403
                    st, _, _ = http_req(
                        studio_port,
                        "POST",
                        "/proxy/",
                        headers={**base_hdrs, "Content-Type": "text/plain"},
                        body=b"DROP TABLE t5",
                    )
                    self.assertEqual(st, 403)

                    # Bypass 4c: ClickHouse streaming INSERT FORMAT JSONEachRow -> 403
                    st, _, _ = http_req(
                        studio_port,
                        "POST",
                        "/proxy/?query=INSERT%20INTO%20t1%20FORMAT%20JSONEachRow",
                        headers={**base_hdrs, "Content-Type": "application/x-ndjson"},
                        body=b'{"id":99}\n',
                    )
                    self.assertEqual(st, 403)

                    # Bypass 5: EXPLAIN ANALYZE DROP TABLE t6 -> 403
                    st, _, _ = http_req(
                        studio_port,
                        "POST",
                        "/proxy/api/v1/query",
                        headers={**base_hdrs, "Content-Type": "application/json"},
                        body=json.dumps({"sql": "EXPLAIN ANALYZE DROP TABLE t6"}).encode(),
                    )
                    self.assertEqual(st, 403)

                    # Multi-statement injection: SELECT 1; DROP TABLE t -> 4xx
                    st, _, _ = http_req(
                        studio_port,
                        "POST",
                        "/proxy/api/v1/query",
                        headers={**base_hdrs, "Content-Type": "application/json"},
                        body=json.dumps({"sql": "SELECT 1; DROP TABLE t"}).encode(),
                    )
                    self.assertTrue(400 <= st < 500, f"expected 4xx for multi-stmt, got {st}")

                    # Non-SQL mutating endpoint: POST /api/v1/branches -> 403 (blocked at proxy AND server!)
                    st, _, _ = http_req(
                        studio_port,
                        "POST",
                        "/proxy/api/v1/branches",
                        headers={**base_hdrs, "Content-Type": "application/json"},
                        body=json.dumps({"name": "ro-bypass-branch"}).encode(),
                    )
                    self.assertEqual(st, 403)

                    # Direct server-side defense-in-depth check: POST /api/v1/branches with X-TrajectDB-Read-Only: 1 -> 403
                    st, _, _ = http_req(
                        db_port,
                        "POST",
                        "/api/v1/branches",
                        headers={"Content-Type": "application/json", "X-TrajectDB-Read-Only": "1"},
                        body=json.dumps({"name": "ro-direct-branch"}).encode(),
                    )
                    self.assertEqual(st, 403)

                    # Verify system.tables, row counts, and branch list are completely UNCHANGED!
                    st, after_tables_res = db_sql("SELECT name FROM system.tables ORDER BY name")
                    self.assertEqual(st, 200)
                    self.assertEqual(after_tables_res["rows"], init_tables_res["rows"])
                    table_names = {r["name"] for r in after_tables_res["rows"]}
                    for tbl in all_tables:
                        self.assertIn(tbl, table_names)

                    st, after_cnt_res = db_sql("SELECT count() AS cnt FROM t1")
                    self.assertEqual(st, 200)
                    self.assertEqual(after_cnt_res["rows"], [{"cnt": 3}])

                    st, _, after_branches_raw = http_req(db_port, "GET", "/api/v1/branches")
                    self.assertEqual(st, 200)
                    self.assertEqual(after_branches_raw, init_branches_raw)

                    # Read-only controls MUST still return 200 (unified read-only list)!
                    for read_sql in (
                        "SELECT count() FROM t1",
                        "SHOW TABLES",
                        "SHOW DATABASES",
                        "SHOW BRANCHES",
                        "STATS",
                        "DESCRIBE t1",
                        "EXPLAIN SELECT * FROM t1",
                    ):
                        st, _, body = http_req(
                            studio_port,
                            "POST",
                            "/proxy/api/v1/query",
                            headers={**base_hdrs, "Content-Type": "application/json"},
                            body=json.dumps({"sql": read_sql}).encode(),
                        )
                        self.assertEqual(st, 200, f"expected 200 for '{read_sql}', got {st}: {body!r}")

                    # EXPLAIN of a write/DDL MUST be rejected consistently with 403!
                    st, _, _ = http_req(
                        studio_port,
                        "POST",
                        "/proxy/api/v1/query",
                        headers={**base_hdrs, "Content-Type": "application/json"},
                        body=json.dumps({"sql": "EXPLAIN CREATE TABLE ro_exp (id Int64) ENGINE = MergeTree() ORDER BY id"}).encode(),
                    )
                    self.assertEqual(st, 403)

                    st, _, _ = http_req(
                        studio_port,
                        "GET",
                        "/proxy/api/v1/query?query=SELECT%201",
                        headers=base_hdrs,
                    )
                    self.assertEqual(st, 200)

                    st, _, _ = http_req(
                        studio_port,
                        "GET",
                        "/proxy/?query=SELECT%201",
                        headers=base_hdrs,
                    )
                    self.assertEqual(st, 200)
                finally:
                    studio_proc.terminate()
                    studio_proc.wait(timeout=5)
                    if studio_proc.stdout:
                        studio_proc.stdout.close()
                    if studio_proc.stderr:
                        studio_proc.stderr.close()
            finally:
                db_proc.terminate()
                db_proc.wait(timeout=5)
                if db_proc.stdout:
                    db_proc.stdout.close()
                if db_proc.stderr:
                    db_proc.stderr.close()

            # Older/unsupported server check: Studio --read-only MUST fail closed (403) when target
            # does NOT advertise X-TrajectDB-Read-Only-Support: 1 on /health!
            old_server = CanaryServer()
            self.addCleanup(old_server.close)
            old_studio_port = free_port()
            old_studio_home = tmp_path / "studio_home_old"
            old_studio_proc, old_secret = start_studio(
                old_studio_home,
                old_studio_port,
                extra_args=["--read-only", "--target", old_server.url],
            )
            try:
                old_server.clear()
                st, _, body = http_req(
                    old_studio_port,
                    "POST",
                    "/proxy/api/v1/query",
                    headers={
                        "X-Studio-Secret": old_secret,
                        "X-TrajectDB-Target": old_server.url,
                        "Content-Type": "application/json",
                    },
                    body=json.dumps({"sql": "DROP TABLE t1"}).encode(),
                )
                self.assertEqual(st, 403, f"expected 403 against unsupported server, got {st}: {body!r}")
                # Canary only saw the /health probe, NEVER /api/v1/query!
                self.assertTrue(all(r["path"] == "/health" for r in old_server.requests))
            finally:
                old_studio_proc.terminate()
                old_studio_proc.wait(timeout=5)
                if old_studio_proc.stdout:
                    old_studio_proc.stdout.close()
                if old_studio_proc.stderr:
                    old_studio_proc.stderr.close()

    def test_tra165_studio_default_target_matches_serve_bind(self) -> None:
        """Studio's built-in default target must match `trajectdb serve`'s default bind."""
        trajectdb_rs = STUDIO_DIR.parent / "src" / "bin" / "trajectdb.rs"
        rs_text = trajectdb_rs.read_text(encoding="utf-8")
        m = re.search(r'"(127\.0\.0\.1:\d+)"', rs_text)
        self.assertIsNotNone(m, "expected default bind address in src/bin/trajectdb.rs")
        serve_bind = m.group(1)
        expected_url = f"http://{serve_bind}"

        for rel in (
            "studio/server.py",
            "studio/index.html",
            "studio/Dockerfile",
            "studio/install.sh",
            "studio/README.md",
            "docs/guides/trajectdb-studio.md",
        ):
            content = (STUDIO_DIR.parent / rel).read_text(encoding="utf-8")
            stale_port_str = f":{8080}"
            self.assertNotIn(stale_port_str, content, f"{rel} still references stale port {stale_port_str}")

        with tempfile.TemporaryDirectory(prefix="tdb_studio_tra165_") as tmp:
            home = Path(tmp)
            port = free_port()
            old_tdb_url = os.environ.pop("TRAJECTDB_URL", None)
            try:
                proc, secret = start_studio(home, port)
            finally:
                if old_tdb_url is not None:
                    os.environ["TRAJECTDB_URL"] = old_tdb_url
            try:
                st, _, body = http_req(
                    port,
                    "GET",
                    "/studio-api/info",
                    headers={"X-Studio-Secret": secret},
                )
                self.assertEqual(st, 200)
                info = json.loads(body.decode("utf-8"))
                self.assertEqual(
                    info["default_target"],
                    expected_url,
                    f"Studio default_target {info['default_target']} != serve bind {expected_url}",
                )
            finally:
                proc.terminate()
                proc.wait(timeout=5)
                if proc.stdout:
                    proc.stdout.close()
                if proc.stderr:
                    proc.stderr.close()


if __name__ == "__main__":
    unittest.main()
