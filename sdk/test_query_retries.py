"""SQL retry tests using an isolated CLI, the actual SDKs and a lost reply."""
import contextlib
from concurrent.futures import ThreadPoolExecutor
import http.client
import http.server
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

SDK = Path(__file__).resolve().parent
BIN = Path(os.environ.get("TRAJECTDB_BIN", SDK.parent / "target/debug/trajectdb")).resolve()


def send(port, sql, key=None, path="/api/v1/query", field="query"):
    if path == "/api/v1/query" and field:
        sql = json.dumps({field: sql})
    headers = {"Content-Type": "application/json"}
    if key is not None:
        headers["Idempotency-Key"] = key
    with contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=30)) as conn:
        conn.request("POST", path, body=sql.encode(), headers=headers)
        res = conn.getresponse()
        return res.status, {k.lower(): v for k, v in res.getheaders()}, res.read()


class QueryRetryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            cls.port = sock.getsockname()[1]
        proc = subprocess.Popen(
            [str(BIN), "serve", "--bind", f"127.0.0.1:{cls.port}", "--data", tmp.name, "--workers", "6"],
            stdout=subprocess.DEVNULL,
        )

        def stop():
            proc.terminate()
            try:
                proc.wait(6)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

        cls.addClassCleanup(stop)
        for _ in range(600):
            if proc.poll() is not None:
                raise RuntimeError("server exited during startup")
            try:
                status, _, body = send(cls.port, "CREATE TABLE delivery_log (id UInt64) ENGINE = MergeTree ORDER BY id")
                if status != 200:
                    raise RuntimeError(body)
                return
            except ConnectionRefusedError:
                time.sleep(.05)
        raise TimeoutError("server did not start")

    def count(self, value):
        status, _, body = send(self.port, f"SELECT count(*) AS n FROM delivery_log WHERE id = {value}")
        self.assertEqual(status, 200, body)
        return json.loads(body)["rows"][0]["n"]

    def test_direct_replay(self):
        for i, (path, field) in enumerate([
            ("/api/v1/query", "query"), ("/api/v1/query", "sql"), ("/api/v1/query", None), ("/", None)
        ], start=10):
            with self.subTest(path=path, field=field):
                def insert():
                    return send(self.port, f"INSERT INTO delivery_log VALUES ({i})", f"k{i}", path, field)
                s1, h1, b1 = insert()
                s2, h2, b2 = insert()
                self.assertEqual((s1, s2), (200, 200), (b1, b2))
                self.assertEqual(self.count(i), 1)
                self.assertNotIn("x-idempotency-replayed", h1)
                self.assertEqual(h2.get("x-idempotency-replayed"), "true")
                self.assertEqual((b1, h1["content-type"]), (b2, h2["content-type"]))

    def test_failed_insert_can_retry(self):
        write = "INSERT INTO later VALUES (7)"
        self.assertGreaterEqual(send(self.port, write, "later")[0], 400)
        self.assertEqual(send(self.port, "CREATE TABLE later (id UInt64) ENGINE = MergeTree ORDER BY id")[0], 200)
        for _ in range(2):
            self.assertEqual(send(self.port, write, "later")[0], 200)
        self.assertEqual(json.loads(send(self.port, "SELECT count(*) AS n FROM later")[2])["rows"][0]["n"], 1)

    def test_uncached_reads_and_distinct_keys(self):
        for n in range(3):
            status, hdrs, body = send(self.port, "SELECT count(*) AS n FROM delivery_log WHERE id=23", "read")
            self.assertEqual(status, 200)
            self.assertNotIn("x-idempotency-replayed", hdrs)
            self.assertEqual(json.loads(body)["rows"][0]["n"], n)
            if n < 2:
                self.assertEqual(send(self.port, "INSERT INTO delivery_log VALUES (23)", f"distinct-{n}")[0], 200)

    def test_concurrent_insert(self):
        start = threading.Barrier(4)
        sql = "INSERT INTO delivery_log VALUES " + ",".join(["(29)"] * 20000)

        def insert():
            start.wait(timeout=10)
            return send(self.port, sql, "concurrent")

        with ThreadPoolExecutor(max_workers=4) as pool:
            attempts = [pool.submit(insert) for _ in range(4)]
            results = [attempt.result() for attempt in attempts]
        conflicts = [headers for status, headers, _ in results if status == 409]
        self.assertTrue(conflicts, [(s, h) for s, h, _ in results])
        self.assertTrue(all(h.get("retry-after") == "1" for h in conflicts))
        self.assertEqual(sum(s == 200 and "x-idempotency-replayed" not in h for s, h, _ in results), 1)
        status, headers, _ = send(self.port, sql, "concurrent")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("x-idempotency-replayed"), "true")
        self.assertEqual(self.count(29), 20000)

    def test_transport_retries(self):
        upstream = self.port

        class Proxy(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                key = self.headers.get("Idempotency-Key")
                self.server.keys.append(key)
                data = self.rfile.read(int(self.headers["Content-Length"]))
                code, headers, body = send(upstream, data.decode(), key, self.path, None)
                self.server.responses.append((code, headers))
                if len(self.server.keys) == 1:
                    self.close_connection = True
                    return
                self.send_response(code)
                self.send_header("Content-Type", headers["content-type"])
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        with tempfile.TemporaryDirectory() as tmp:
            go = Path(tmp) / "main.go"
            go.write_text('''package main
import (
    "os"
    "context"
    db "github.com/future-agi/trajectdb/sdk/go"
)
func main() {
    c, err := db.NewClient(db.ClientConfig{BaseURL:os.Args[1], MaxRetries:1})
    if err != nil { panic(err) }
    if _, err = c.Query(context.Background(), os.Args[2]); err != nil { panic(err) }
}
''')
            scripts = {
                "python": [sys.executable, "-c", "from trajectdb import TrajectClient; import sys; TrajectClient(sys.argv[1]).query(sys.argv[2])"],
                "typescript": ["node", "--experimental-strip-types", "--input-type=module", "-e",
                               'import {TrajectClient} from "./trajectdb.ts"; await new TrajectClient({baseUrl:process.argv[1]}).query(process.argv[2])'],
                "go": ["go", "run", str(go)],
            }
            for i, (language, cmd) in enumerate(scripts.items(), start=31):
                with self.subTest(language=language), http.server.HTTPServer(("127.0.0.1", 0), Proxy) as proxy:
                    proxy.keys, proxy.responses = [], []
                    t = threading.Thread(target=proxy.serve_forever, kwargs={"poll_interval": .05}, daemon=True)
                    t.start()
                    try:
                        url = f"http://127.0.0.1:{proxy.server_port}"
                        subprocess.run([*cmd, url, f"INSERT INTO delivery_log VALUES ({i})"], cwd=SDK / language, check=True, timeout=90)
                    finally:
                        proxy.shutdown()
                        t.join()
                    self.assertEqual(len(proxy.keys), 2)
                    self.assertTrue(proxy.keys[0])
                    self.assertEqual(proxy.keys[0], proxy.keys[1])
                    self.assertEqual(self.count(i), 1)
                    self.assertEqual(proxy.responses[1][1].get("x-idempotency-replayed"), "true")


if __name__ == "__main__":
    unittest.main()
