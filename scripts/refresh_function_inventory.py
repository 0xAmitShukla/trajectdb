#!/usr/bin/env python3
"""Refresh or check the SQL corpora in tests/fixtures/function_inventory/.

Each corpus file starts with `-- key: value` header lines (corpus, source-url, vendored-from,
upstream-commit, format) followed by one statement per line. --write fetches the upstream query
files at --ref, pins the resolved commit in the header and rewrites the corpora. --check reports
corpora whose statements differ from upstream without writing anything.

The FutureAGI query-builder corpus is produced by a dump script in the FutureAGI repository.
Pass its output with --futureagi-dump (one statement per line, or statements ending in `;`)
together with --futureagi-url and --futureagi-commit to write futureagi_query_builders.sql.
"""

import argparse
import json
from pathlib import Path
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "function_inventory"
FORMAT_LINE = (
    "-- format: one statement per line, in query order; lines starting with -- are header lines"
)
CORPORA = {
    "clickbench": {
        "repo": "ClickHouse/ClickBench",
        "path": "clickhouse/queries.sql",
        "vendored_from": "examples/clickbench_100m.rs CLICKBENCH_QUERIES "
        "(Q00-Q42, the queries the ClickBench harness runs)",
    },
    "jsonbench": {
        "repo": "ClickHouse/JSONBench",
        "path": "clickhouse/queries.sql",
        "vendored_from": "examples/jsonbench_100m.rs JSONBENCH_QUERIES "
        "(Q1-Q5, the queries the JSONBench harness runs)",
    },
}


def fetch(url):
    request = urllib.request.Request(url, headers={"User-Agent": "trajectdb-function-inventory"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read().decode("utf-8")


def resolve_commit(repo, ref):
    return json.loads(fetch(f"https://api.github.com/repos/{repo}/commits/{ref}"))["sha"]


def split_statements(text):
    """Statements in file order, each on one line and ending with a semicolon."""
    statements = []
    current = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        current.append(stripped)
        if stripped.endswith(";"):
            statements.append(" ".join(current))
            current = []
    if current:
        statements.append(" ".join(current) + ";")
    return statements


def fixture_statements(path):
    lines = (line.strip() for line in path.read_text(encoding="utf-8").splitlines())
    return [line for line in lines if line and not line.startswith("--")]


def render(name, url, vendored_from, commit, statements):
    header = [
        f"-- corpus: {name}",
        f"-- source-url: {url}",
        f"-- vendored-from: {vendored_from}",
        f"-- upstream-commit: {commit}",
        FORMAT_LINE,
    ]
    return "\n".join(header + statements) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help="rewrite the corpora from upstream")
    mode.add_argument("--check", action="store_true", help="report corpora that differ from upstream")
    parser.add_argument("--ref", default="main", help="upstream branch, tag or commit (default: main)")
    parser.add_argument("--futureagi-dump", type=Path, help="statements the FutureAGI query builders emit")
    parser.add_argument("--futureagi-url", help="https URL of the dump script in the FutureAGI repository")
    parser.add_argument("--futureagi-commit", help="FutureAGI commit the dump was produced at")
    args = parser.parse_args()

    stale = []
    for name, spec in CORPORA.items():
        commit = resolve_commit(spec["repo"], args.ref)
        url = f"https://github.com/{spec['repo']}/blob/{commit}/{spec['path']}"
        raw = f"https://raw.githubusercontent.com/{spec['repo']}/{commit}/{spec['path']}"
        statements = split_statements(fetch(raw))
        path = FIXTURES / f"{name}.sql"
        if args.write:
            path.write_text(render(name, url, spec["vendored_from"], commit, statements), encoding="utf-8")
            print(f"{path.relative_to(ROOT)}: {len(statements)} statements at {commit}")
        elif fixture_statements(path) != statements:
            stale.append(name)

    if args.futureagi_dump:
        if not (args.futureagi_url and args.futureagi_url.startswith("https://") and args.futureagi_commit):
            sys.exit("--futureagi-dump needs --futureagi-url (https) and --futureagi-commit")
        name = "futureagi_query_builders"
        statements = split_statements(args.futureagi_dump.read_text(encoding="utf-8"))
        path = FIXTURES / f"{name}.sql"
        if args.write:
            content = render(
                name,
                args.futureagi_url,
                "FutureAGI query-builder dump",
                args.futureagi_commit,
                statements,
            )
            path.write_text(content, encoding="utf-8")
            print(f"{path.relative_to(ROOT)}: {len(statements)} statements at {args.futureagi_commit}")
        elif not path.exists() or fixture_statements(path) != statements:
            stale.append(name)

    if stale:
        sys.exit(f"corpora differ from upstream: {', '.join(stale)}; run with --write")


if __name__ == "__main__":
    main()
