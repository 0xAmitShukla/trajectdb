"""Start an isolated loopback server for real client regression tests."""

from contextlib import contextmanager
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


class Node:
    def __init__(self):
        ports = set()
        while len(ports) < 4:
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                ports.add(s.getsockname()[1])
        self.http, self.pg, self.grpc, self.ch = ports

    def request(self, path, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.http, timeout=60)
        try:
            if body is None:
                conn.request("GET", path)
            elif isinstance(body, str):
                conn.request("POST", path, body)
            else:
                conn.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def ingest(self, first, count, text="example"):
        for start in range(first, first + count, 1000):
            spans = []
            for idx in range(start, min(start + 1000, first + count)):
                ts = 1_790_000_000_000_000_000 + idx * 1000
                spans.append(dict(trace_id=f"{idx:032x}", span_id=f"{idx:016x}",
                                  name="sample", input_text=text, start_ns=ts, end_ns=ts + 100))
            code, body = self.request("/api/v1/spans/batch", {"spans": spans})
            assert code in (200, 201), (code, body[:200])


@contextmanager
def serve(*flags):
    node = Node()
    binary = Path(os.environ.get("TRAJECTDB_BIN", "target/debug/trajectdb")).resolve()
    env = {k: v for k, v in os.environ.items() if not k.startswith("TRAJECTDB_")}
    env.update(TRAJECTDB_MAX_CONCURRENT_QUERIES="2", TRAJECTDB_MAX_HEAVY_CONCURRENT_QUERIES="1")
    with tempfile.TemporaryDirectory() as data, tempfile.TemporaryFile() as log:
        server = subprocess.Popen([
            binary, "serve", "--data", data, "--bind", f"127.0.0.1:{node.http}",
            "--pg-bind", f"127.0.0.1:{node.pg}", "--grpc-bind", f"127.0.0.1:{node.grpc}",
            "--clickhouse-tcp-port", str(node.ch), "--workers", "6", *flags,
        ], env=env, stdout=log, stderr=log)
        try:
            # HTTP may begin accepting before the Native TCP listener binds.
            waiting = {node.http, node.ch}
            for _ in range(600):
                if server.poll() is not None:
                    break
                try:
                    for port in tuple(waiting):
                        with socket.create_connection(("127.0.0.1", port), timeout=.1):
                            waiting.remove(port)
                except ConnectionRefusedError:
                    time.sleep(.05)
                    continue
                yield node
                return
            log.seek(0)
            raise RuntimeError(log.read()[-2000:])
        finally:
            server.kill()
            server.wait()
