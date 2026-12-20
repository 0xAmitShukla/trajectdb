"""Exercise architecture and guide examples against an isolated local serve process."""

import argparse
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile
import time
from contextlib import contextmanager

DOCS = Path(__file__).resolve().parents[1] / "docs"
TRACE = "aa112233445566778899aabbccddeeff"
ROBOTICS = "guides/robotics-and-multimodal.md"
SEARCH = "guides/vector-and-hybrid-search.md"
# Keep the server, client and shell snippets independent of ambient DB settings.
ENV = {k: os.environ[k] for k in ("PATH", "DYLD_LIBRARY_PATH", "DYLD_FALLBACK_LIBRARY_PATH")
       if k in os.environ}


def request(url, path, body=None, *, binary=False):
    args = ["curl", "-q", "-fsS", "--max-time", "10", url + path]
    if body is not None:
        args += ["-H", "Content-Type: application/json", "-d", json.dumps(body)]
    output = subprocess.check_output(args, env=ENV, stderr=subprocess.PIPE)
    return output if binary else json.loads(output)


def query(url, sql):
    return request(url, "/api/v1/query", {"query": sql})["rows"]


@contextmanager
def serve(binary, directory, stateless):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = "127.0.0.1:" + str(sock.getsockname()[1])
    url = "http://" + address
    args = [binary, "serve", "--data", directory / "db", "--workers", "2",
            "--bind", address, "--drain-secs", "0"]
    if stateless:
        args += ["--stateless-s3", "--object-store-dir", directory / "bucket"]
    env = dict(ENV, TMPDIR=str(directory), TRAJECTDB_STATELESS_CACHE_DIR=str(directory / "cache"))
    process = subprocess.Popen(args, env=env)
    try:
        deadline = time.monotonic() + 15
        while True:
            if process.poll() is not None:
                raise RuntimeError("serve exited during startup")
            try:
                request(url, "/readyz", binary=True)
                break
            except subprocess.CalledProcessError:
                if time.monotonic() > deadline:
                    raise TimeoutError("serve did not become ready")
                time.sleep(0.05)
        yield url
    finally:
        process.terminate()
        try:
            code = process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise
        if code:
            raise RuntimeError(f"serve exited with status {code}")


def examples(url, page):
    """Run marked fences in order. These examples contain no SQL string with a semicolon."""
    content = (DOCS / page).read_text(encoding="utf-8")
    blocks = re.findall(r"^<!-- test -->\n```(\w+)\n(.*?)\n```$", content, re.M | re.S)
    assert blocks, f"Missing executable examples in {page}"
    results = []
    for language, code in blocks:
        if language == "bash":
            subprocess.run(["bash", "-euc", code], check=True, timeout=15,
                           env=dict(ENV, TRAJECTDB_PORT=url.rsplit(":", 1)[1]), stdout=subprocess.DEVNULL)
        elif language == "sql":
            for statement in code.split(";"):
                if statement.strip():
                    results.append((statement.strip(), query(url, statement.strip())))
        else:
            raise ValueError(f"Unsupported test fence in {page}: {language}")
    print(f"{page} passed {len(blocks)} test block(s) and {len(results)} SQL statements")
    return results


def check_paging(url):
    results = examples(url, "ARCHITECTURE.md")
    pages = [rows for sql, rows in results if sql.startswith("SELECT")]
    assert pages == [[{"event_id": 1, "label": "one"}, {"event_id": 2, "label": "two"}],
                     [{"event_id": 3, "label": "three"}]], pages
    body = {"query": results[-1][0]}
    arrow = request(url, "/api/v1/flight/query", body, binary=True)
    assert arrow.startswith(b"\xff\xff\xff\xff")
    for path in ("/api/v1/export/parquet", "/api/v1/export/parquet?format=v1"):
        parquet = request(url, path, body, binary=True)
        assert parquet.startswith(b"PAR1") and parquet.endswith(b"PAR1"), path


def check_search(url):
    results = examples(url, SEARCH)
    assert len(results) == 7, results
    for _, rows in results[:3]:
        assert [row["span_id"] for row in rows] == ["1122334455667788"], rows
    # results[-2] is the custom-table SELECT, results[-1] the substring query with the ts filter.
    assert results[-2][1] == [{"service": "worker", "error_hits": 1}], results[-2]
    assert results[-1][1] == [{"service": "worker", "error_hits": 1}], results[-1]
    assert "spans" in request(url, "/api/v1/autocomplete?prefix=spa")["tables"]
    response = request(url, "/mcp", {
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "trajectdb_autocomplete", "arguments": {"prefix": "spa", "limit": 2}},
    })
    text = response["result"]["content"][0]["text"]
    assert "spans" in json.loads(text)["tables"]


def check_robotics(url):
    rows = [r for _, r in examples(url, ROBOTICS)]
    assert rows == [
        [{"episode_id": "demo", "embodiment_id": "arm-west", "frames": 1, "max_vla_ms": 7.5}],
        [{"trace_id": TRACE, "embodiment_id": "arm-west", "cost_usd": 0.25, "site": "west"}],
        [{"trace_id": TRACE, "cost_usd": 0.25}],
        [{"conversation_id": "sample", "trace_count": 1, "cost_usd": 0.25}],
        [{"session_id": "dialog", "turns": 1, "max_voice_ms": 216}],
    ], rows
    assert request(url, "/api/v1/robotics/episodes/demo/lerobot")["length"] == 1


def counts(url):
    tables = ["spans", "memories", "sensor_frames", "plans", "voice_turns"]
    return {t: query(url, f"SELECT count(*) AS n FROM {t}")[0]["n"] for t in tables}


def check_restart(binary, stateless):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        with serve(binary, root, stateless) as url:
            check_robotics(url)
            request(url, "/api/v1/memories",
                    {"memory_id": "item", "user_id": "amy", "content": "prefers tea"})
            request(url, "/api/v1/robotics/plans",
                    {"trace_id": TRACE, "plan_id": "prep", "goal": "turn light on"})
            before = counts(url)
            assert set(before.values()) == {1}, before
        with serve(binary, root, stateless) as url:
            after = counts(url)
        print(f"stateless={stateless}, before={before}, after={after}")
        # If support changes, update the durability matrix and the restart expectation together.
        expected = {t: int(t == "spans" or not stateless) for t in before}
        assert after == expected, (after, expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    binary = parser.parse_args().binary.resolve(strict=True)
    with tempfile.TemporaryDirectory() as tmp:
        with serve(binary, Path(tmp), False) as url:
            check_paging(url)
            check_search(url)
    check_restart(binary, False)
    check_restart(binary, True)


if __name__ == "__main__":
    main()
