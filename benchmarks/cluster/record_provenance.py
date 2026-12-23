#!/usr/bin/env python3
"""Add the `provenance` block of benchmarks/schema/bench_result_v2.json to a cluster benchmark report.

`examples/multinode_cluster_bench.rs` writes a report with an `invocation` block (its argv, the
sha256 of the binary, and the commit and Cargo profile it was built with), the build and
result-cache counters of the coordinator and every shard, and the uncached verdict. This script
adds the rest of the envelope and writes the report with it to `--out-json`, the file committed as
benchmarks/cluster/results/<YYYYMMDD>/<machine>.json. Run it on the client host, from the clean
checkout the binaries were built from, after the run (scripts/bench/cluster_3vm_runbook.sh does):

    python3 benchmarks/cluster/record_provenance.py --report ./report.json \\
        --server-binary ./target/release/trajectdb \\
        --process "coordinator=./target/release/trajectdb coordinator --bind ..." \\
        --out-json benchmarks/cluster/results/<YYYYMMDD>/<machine>.json

It records only what the report and this host show. When the run cannot be published, `binaries`
is empty and `build_profile` is null, which the schema rejects, `problems` says why, and the script
exits 1. That is the case when:

- the report does not identify the client binary, or the client was built from another commit than
  this checkout (`binary_identity_problems` in benchmarks/tpch/check_tpch_parity.py);
- the coordinator and the shards do not report one known build (`same_build_on_every_node`), or
  that build is not this checkout's commit;
- the report does not show the run as uncached (`uncached_verified`): a result cache answered a
  query, a counter could not be read, or queries went to reader pods the client cannot read;
- no `--server-binary` is given.

What each field means here:

- `binaries`: the client, from its `invocation` block, and the `trajectdb` server binary given by
  `--server-binary`, hashed on this host. The report shows that the coordinator and shards were
  built from this checkout's commit; it cannot show that the shard hosts ran a copy of the same
  file.
- `argv`: this script's argv, the client's argv from its report, and each `--process ROLE=COMMAND`
  (the coordinator and shard command lines, as the runbook prints them for each role; the client
  cannot read the command line of a process on another host). Non-loopback hosts, bucket names
  and home directories are hidden.
- `host`: the client host. The shard hosts are not described.
- `protocol`: the soak has no cold phase. The harness restarts no process and drops no page cache,
  so both are false and no internal cache is cleared.
- `result_cache_hits`: the coordinator's and each shard's result-cache hits during the soak, read
  by the client from each process's own counter. A counter the client could not read leaves its
  entry empty, which the schema rejects.
- `comparators`: empty; no other engine runs in this benchmark.
- `datasets`: the client generates its spans, so the inputs are the report itself and any
  `--dataset NAME=PATH` (for example the runbook's commands.txt).

Host facts, the harness commit, file hashing and bucket and home-directory redaction are those of
check_tpch_parity.py.
"""

from __future__ import annotations

import argparse
import datetime as dt
import importlib.util
import json
import re
import shlex
import sys
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[2]
_SPEC = importlib.util.spec_from_file_location(
    "check_tpch_parity", _ROOT / "benchmarks" / "tpch" / "check_tpch_parity.py"
)
cp = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(cp)

RUNNER = "multinode_cluster_bench"
SERVER_ROLE = "trajectdb_server"

# A URL's scheme, optional user info and host (bracketed IPv6 or a name).
_URL = re.compile(r"(?i)\b([a-z][a-z0-9+.-]*)://([^/\s,@]*@)?(\[[^\]\s]*\]|[^/\s,:\]]*)")
# `host:port` standing alone or after `=`, `,` or whitespace, outside a URL.
_HOST_PORT = re.compile(r"(?<![\w.\-/:\[\]<])([A-Za-z0-9][A-Za-z0-9.\-]*|\[[0-9A-Fa-f:.]+\]):(\d{1,5})(?![\w.])")
_IPV4 = re.compile(r"(?<![\w.])(\d{1,3}(?:\.\d{1,3}){3})(?![\w.])")
_KEEP_HOSTS = ("0.0.0.0", "[::]")


def _is_loopback(host: str) -> bool:
    name = host.strip("[]").lower()
    return name in ("localhost", "::1") or name.startswith("127.")


def _keep(host: str) -> bool:
    # `<host-N>` is a placeholder the client already wrote.
    return not host or host.startswith("<") or _is_loopback(host) or host in _KEEP_HOSTS


def redact_hosts(arg: str) -> str:
    """`arg` with every non-loopback host replaced by `<host>` (the port is kept) and any URL user
    info removed. `0.0.0.0` and `[::]` name no host and are kept. Object-store URLs are left to
    check_tpch_parity.redact_arg, which hides their bucket."""

    def url(m: re.Match[str]) -> str:
        scheme, host = m.group(1), m.group(3)
        if scheme.lower() in ("gs", "s3"):
            return m.group(0)
        return f"{scheme}://{host if _keep(host) else '<host>'}"

    arg = _URL.sub(url, arg)
    arg = _HOST_PORT.sub(lambda m: m.group(0) if _keep(m.group(1)) else f"<host>:{m.group(2)}", arg)
    return _IPV4.sub(lambda m: m.group(1) if _keep(m.group(1)) else "<host>", arg)


def redact(arg: str) -> str:
    return redact_hosts(cp.redact_arg(arg))


def _is_count(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def cluster_problems(report: dict[str, Any], harness_git_sha: str | None, server_binary: Path | None) -> list[str]:
    """Reasons the run cannot be committed as a result; empty when it can."""
    problems = cp.binary_identity_problems([report], harness_git_sha, names=["--report"])
    if report.get("same_build_on_every_node") is not True:
        problems.append("the coordinator and the shards do not all report one known build (same_build_on_every_node)")
    coord = report.get("coordinator") if isinstance(report.get("coordinator"), dict) else {}
    node_sha = coord.get("git_sha")
    if node_sha != harness_git_sha:
        problems.append(f"the coordinator was built from commit {node_sha}, harness checkout is at {harness_git_sha}")
    if report.get("uncached_verified") is not True:
        violations = report.get("uncached_violations")
        detail = "; ".join(map(str, violations)) if isinstance(violations, list) and violations else "not recorded"
        problems.append(f"the run is not shown to be uncached: {detail}")
    if server_binary is None:
        problems.append("no --server-binary: the trajectdb binary the coordinator and shards ran is not hashed")
    elif not server_binary.is_file():
        problems.append(f"--server-binary {redact(str(server_binary))} is not a file")
    return problems


def cluster_provenance(
    report: dict[str, Any],
    report_path: Path,
    *,
    server_binary: Path | None,
    processes: list[tuple[str, str]],
    datasets: list[tuple[str, Path]],
    argv: list[str] | None = None,
    git: tuple[str | None, bool | None] | None = None,
    host: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """The `provenance` block for `report`, read from `report_path`. `processes` are the
    `(role, command line)` pairs of the coordinator and shards, and `datasets` the other input files
    as `(name, path)`. `argv`, `git` and `host` default to this process's argv, this checkout and
    this host."""
    git_sha, git_dirty = git if git is not None else cp.git_state(_ROOT)
    inv = report.get("invocation") if isinstance(report.get("invocation"), dict) else {}
    argvs: dict[str, list[str]] = {
        "record_provenance": [redact(a) for a in (sys.argv if argv is None else argv)],
    }
    if inv.get("argv"):
        argvs[RUNNER] = [redact(str(a)) for a in inv["argv"]]
    for role, command in processes:
        argvs[role] = [redact(a) for a in shlex.split(command)]
    problems = cluster_problems(report, git_sha, server_binary)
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
        binaries.append({
            "role": SERVER_ROLE,
            "name": server_binary.name,
            "sha256": cp.sha256_file(server_binary),
            "git_sha": report["coordinator"]["git_sha"],
        })
    coord_hits = report.get("coord_query_cache_hits_delta")
    cache_hits: dict[str, dict[str, int]] = {"coordinator": {"soak": coord_hits} if _is_count(coord_hits) else {}}
    shard_nodes = report.get("shard_nodes") if isinstance(report.get("shard_nodes"), list) else []
    for i, node in enumerate(shard_nodes):
        delta = node.get("query_cache_hits_delta") if isinstance(node, dict) else None
        cache_hits[f"shard_{i}"] = {"soak": delta} if _is_count(delta) else {}
    files = [("cluster_bench_report_json", report_path), *datasets]
    return {
        "schema": cp.BENCH_RESULT_SCHEMA,
        "generated_at_utc": dt.datetime.now(tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_sha": git_sha,
        "git_dirty": git_dirty,
        "build_profile": build_profile,
        "binaries": binaries,
        "problems": problems,
        "argv": argvs,
        "host": host if host is not None else cp.host_facts(),
        "comparators": [],
        "protocol": {
            "trajectdb_cluster": {
                "restart_before_cold": False,
                "os_cache_drop": False,
                "internal_caches_cleared": [],
            },
        },
        "result_cache_hits": cache_hits,
        "datasets": [{"name": name, "sha256": cp.sha256_file(Path(path))} for name, path in files],
    }


def _pairs(specs: list[str], flag: str, ap: argparse.ArgumentParser) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for spec in specs:
        name, sep, value = spec.partition("=")
        if not sep or not name.strip() or not value.strip():
            ap.error(f"{flag} expects NAME=VALUE, got {redact(spec)!r}")
        out.append((name.strip(), value))
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Add the bench_result_v2 provenance block to a multinode_cluster_bench report.",
        allow_abbrev=False,
    )
    ap.add_argument("--report", type=Path, required=True, help="JSON written by multinode_cluster_bench --out-json")
    ap.add_argument("--server-binary", type=Path, default=None, help="The trajectdb binary the coordinator and shards ran")
    ap.add_argument(
        "--process",
        action="append",
        default=[],
        metavar="ROLE=COMMAND",
        help="Command line of the coordinator or a shard (repeatable), recorded with hosts hidden",
    )
    ap.add_argument(
        "--dataset",
        action="append",
        default=[],
        metavar="NAME=PATH",
        help="Another input file of the run (repeatable); its sha256 is recorded under NAME",
    )
    ap.add_argument("--out-json", type=Path, required=True, help="Where to write the report with its provenance")
    args = ap.parse_args(argv)
    processes = _pairs(args.process, "--process", ap)
    datasets = [(name, Path(path)) for name, path in _pairs(args.dataset, "--dataset", ap)]
    report = json.loads(args.report.read_text(encoding="utf-8"))
    if not isinstance(report, dict):
        ap.error(f"{args.report}: not a JSON object")
    own_argv = [sys.argv[0], *(sys.argv[1:] if argv is None else argv)]
    report["provenance"] = cluster_provenance(
        report, args.report, server_binary=args.server_binary, processes=processes, datasets=datasets, argv=own_argv
    )
    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"[cluster_provenance] Wrote {args.out_json}", flush=True)
    problems = report["provenance"]["problems"]
    if problems:
        print(
            "[cluster_provenance] This run cannot be committed as a result; the file fails the results "
            f"schema: {'; '.join(problems)}",
            file=sys.stderr,
            flush=True,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
