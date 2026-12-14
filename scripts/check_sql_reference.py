#!/usr/bin/env python3
"""Run SQL reference examples with curl against a disposable loopback TrajectDB."""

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

import generate_sql_reference

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
PAGES = [
    *sorted((DOCS / "sql").glob("*.md")),
    *(DOCS / "reference" / f"{name}.md" for name in (
        "system-tables", "built-in-tables", "data-types", "table-engines",
        "sql-differences", "unsupported-sql",
    )),
    DOCS / "guides/sql-reference.md",
    DOCS / "ATQL_REFERENCE.md",
    DOCS / "POSTGRES_CLICKHOUSE_PARITY.md",
]


def query(url, sql):
    body = subprocess.check_output([
        "curl", "-q", "--noproxy", "*", "--silent", "--show-error",
        "--max-time", "20", "--header", "Content-Type: application/json",
        "--data-binary", "@-", "--write-out", "\n%{http_code}", url + "/api/v1/query",
    ], input=json.dumps({"query": sql}), text=True)
    payload, status = body.rsplit("\n", 1)
    if status != "200":
        raise ValueError(f"HTTP {status} {payload}")
    result = json.loads(payload)
    if "error" in result:
        raise ValueError(result["error"])
    return result


@contextmanager
def serve(binary, work):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = sock.getsockname()
    bind = f"{address[0]}:{address[1]}"
    url = f"http://{bind}"
    env = {"PATH": f"{binary.parent}{os.pathsep}{os.environ['PATH']}",
           "HOME": str(work), "TMPDIR": str(work), "TDB_URL": url, "NO_PROXY": "*"}
    with subprocess.Popen([
        binary, "serve", "--data", "data", "--bind", bind, "--workers", "2",
        "--drain-secs", "1",
    ], env=env, cwd=work) as server:
        try:
            for _ in range(300):
                if server.poll() is not None:
                    raise RuntimeError("trajectdb serve exited early")
                with socket.socket() as sock:
                    sock.settimeout(0.2)
                    if sock.connect_ex(address) == 0:
                        break
                time.sleep(0.1)
            else:
                raise TimeoutError("serve startup timed out")
            yield env
        finally:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()


def examples(page, work, env):
    contents = page.read_text()
    count = 0
    blocks = list(re.finditer(
        r"^<!-- (test|illustrative) -->\n```(\w+)\n(.*?)^```$", contents, re.M | re.S
    ))
    if len(re.findall(r"^\s*```", contents, re.M)) != 2 * len(blocks):
        raise ValueError(f"{page}: untagged or unterminated example")
    for match in blocks:
        tag, lang, code = match.groups()
        location = f"{page.relative_to(ROOT)}:{contents.count(chr(10), 0, match.start()) + 1}"
        if tag == "illustrative" and lang in ("text", "mermaid"):
            continue
        if tag != "test":
            raise ValueError(f"{location}: executable example must use <!-- test -->")
        if lang == "bash":
            subprocess.run(["bash", "-euo", "pipefail", "-c", code], env=env,
                           cwd=work, check=True, timeout=60)
            count += 1
        elif lang == "sql":
            # Statements in the reference each end with a semicolon on their own last line.
            statements = re.split(r"(?m)(?<=;)[ \t]*\n", code)
            for sql in statements:
                sql = sql.strip()
                if not sql:
                    continue
                if not sql.endswith(";"):
                    raise ValueError(f"{location}: unterminated example {sql}")
                try:
                    result = query(env["TDB_URL"], sql)
                    # Optional expectations are SQL comments, sent unchanged to the server.
                    expected = re.search(r"(?m)^-- expect (.+)$", sql)
                    if expected and result["rows"] != json.loads(expected[1]):
                        raise ValueError(f"unexpected rows {result['rows']}")
                except ValueError as exc:
                    raise ValueError(f"{location}: {sql}\n{exc}") from exc
                count += 1
        else:
            raise ValueError(f"{location}: untested language {lang}")
    print(f"{page.relative_to(ROOT)}: {count} examples")
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    generate_sql_reference.generate()
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        with serve(args.binary.resolve(strict=True), work) as env:
            tables = generate_sql_reference.systems()
            for name, columns in tables.items():
                result = query(env["TDB_URL"], f"SELECT * FROM system.{name} LIMIT 0")
                if result["columns"] != columns:
                    raise ValueError(f"system.{name}: expected {columns}, got {result['columns']}")
            print(f"Verified {len(tables)} system-table column lists against the binary")
            total = sum(examples(page, work, env) for page in PAGES)
            print(f"Passed {total} SQL statements and shell examples")


if __name__ == "__main__":
    main()
