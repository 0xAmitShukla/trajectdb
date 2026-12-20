#!/usr/bin/env python3
"""Add the `provenance` block of benchmarks/schema/bench_result_v2.json to a SearchBench report.

`examples/searchbench_1b_gcs.rs bench-gcs` writes an `invocation` block (its argv, the sha256 of
the binary, and the commit and Cargo profile it was built with) and a `benchmark_config` block.
This script adds the rest of the envelope and writes the report with it to `--out-json`, the file
committed as benchmarks/searchbench/results/<YYYYMMDD>/<machine>.json. Run it on the benchmark
host, from the clean checkout the binary was built from, after the run:

    python3 benchmarks/searchbench/record_provenance.py --report ./searchbench_1b.json \\
        --dataset queries=./queries.sql \\
        --out-json benchmarks/searchbench/results/<YYYYMMDD>/<machine>.json

It records only what the report and this host show. A fact it cannot establish is null or empty,
which the schema rejects, so such a run cannot be committed as a result:

- the binary, build profile and argv come from `invocation`, which must name a build commit equal
  to this checkout's commit (`binary_identity_problems` in benchmarks/tpch/check_tpch_parity.py);
- the cold protocol comes from `benchmark_config`: the runner does not restart its process
  between queries and drops the OS page cache only when the report says so
  (`drop_os_caches: true`), and with `cold_mount_per_query` each query's first try runs on a
  newly opened database, whose in-process caches start empty;
- the result-cache hits come from the report's `query_cache_hits` counter; a report without it
  leaves `result_cache_hits` empty;
- no comparator runs on the same machine, so `comparators` is empty: rival figures are published
  references and are not part of this file.

Host facts, the harness commit, argv redaction and file hashing are those of
check_tpch_parity.py.
"""

from __future__ import annotations

import argparse
import datetime as dt
import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[2]
_SPEC = importlib.util.spec_from_file_location(
    "check_tpch_parity", _ROOT / "benchmarks" / "tpch" / "check_tpch_parity.py"
)
cp = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(cp)

RUNNER = "searchbench_1b_gcs"


def searchbench_protocol(report: dict[str, Any]) -> dict[str, Any]:
    """TrajectDB's cold protocol as the report's `benchmark_config` records it; null when the
    report has no such block."""
    config = report.get("benchmark_config")
    if not isinstance(config, dict):
        return {"restart_before_cold": None, "os_cache_drop": None, "internal_caches_cleared": None}
    per_query = config.get("cold_mount_per_query")
    drop = config.get("drop_os_caches", False)
    return {
        "restart_before_cold": False,
        "os_cache_drop": drop if isinstance(drop, bool) else None,
        "internal_caches_cleared": (
            ["database_mount"] if per_query is True else [] if per_query is False else None
        ),
    }


def searchbench_provenance(
    report: dict[str, Any],
    report_path: Path,
    datasets: list[tuple[str, Path]],
    *,
    argv: list[str] | None = None,
    git: tuple[str | None, bool | None] | None = None,
    host: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """The `provenance` block for `report`, read from `report_path`. `datasets` are the other
    input files as `(name, path)`. `argv`, `git` and `host` default to this process's argv, this
    checkout and this host."""
    git_sha, git_dirty = git if git is not None else cp.git_state(_ROOT)
    inv = report.get("invocation") if isinstance(report.get("invocation"), dict) else {}
    argvs: dict[str, list[str]] = {
        "record_provenance": [cp.redact_arg(a) for a in (sys.argv if argv is None else argv)],
    }
    if inv.get("argv"):
        argvs[RUNNER] = [cp.redact_arg(str(a)) for a in inv["argv"]]
    problems = cp.binary_identity_problems([report], git_sha, names=["--report"])
    binaries: list[dict[str, Any]] = []
    build_profile: str | None = None
    if not problems:
        build_profile = inv["build_profile"]
        binaries.append({
            "role": RUNNER,
            "name": inv.get("binary_name") or RUNNER,
            "sha256": inv["binary_sha256"],
            "git_sha": inv["git_sha"],
            "build_profile": build_profile,
            "debug_assertions": inv.get("debug_assertions"),
        })
    hits = report.get("query_cache_hits")
    cache_hits = {"queries": hits} if isinstance(hits, int) and not isinstance(hits, bool) else {}
    files = [("searchbench_report_json", report_path), *datasets]
    return {
        "schema": cp.BENCH_RESULT_SCHEMA,
        "generated_at_utc": dt.datetime.now(tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_sha": git_sha,
        "git_dirty": git_dirty,
        "build_profile": build_profile,
        "binaries": binaries,
        "binary_problems": problems,
        "argv": argvs,
        "host": host if host is not None else cp.host_facts(),
        "comparators": [],
        "protocol": {"trajectdb": searchbench_protocol(report)},
        "result_cache_hits": {"trajectdb": cache_hits},
        "datasets": [{"name": name, "sha256": cp.sha256_file(Path(path))} for name, path in files],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Add the bench_result_v2 provenance block to a SearchBench report.")
    ap.add_argument("--report", type=Path, required=True, help="JSON written by searchbench_1b_gcs bench-gcs")
    ap.add_argument(
        "--dataset",
        action="append",
        default=[],
        metavar="NAME=PATH",
        help="An input file the run read (repeatable); its sha256 is recorded under NAME",
    )
    ap.add_argument("--out-json", type=Path, required=True, help="Where to write the report with its provenance")
    args = ap.parse_args(argv)
    datasets: list[tuple[str, Path]] = []
    for spec in args.dataset:
        name, sep, path = spec.partition("=")
        if not sep or not name or not path:
            ap.error(f"--dataset expects NAME=PATH, got {spec!r}")
        datasets.append((name, Path(path)))
    report = json.loads(args.report.read_text(encoding="utf-8"))
    if not isinstance(report, dict):
        ap.error(f"{args.report}: not a JSON object")
    own_argv = [sys.argv[0], *(sys.argv[1:] if argv is None else argv)]
    report["provenance"] = searchbench_provenance(report, args.report, datasets, argv=own_argv)
    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"[searchbench_provenance] Wrote {args.out_json}", flush=True)
    problems = report["provenance"]["binary_problems"]
    if problems:
        print(
            "[searchbench_provenance] The report does not identify its binary, so this file fails the "
            f"results schema and cannot be committed as a result: {'; '.join(problems)}",
            file=sys.stderr,
            flush=True,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
