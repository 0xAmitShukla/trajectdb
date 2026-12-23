#!/usr/bin/env python3
"""Interleaved TPC-H comparison of `tpch_bench` and DuckDB, with a process restart per trial.

`check_tpch_parity.py` times DuckDB after the `tpch_bench` runs it is given, so the two engines
run one after the other and only the first query of each `tpch_bench` process follows a process
restart. This driver interleaves them instead. For each round and each query it starts one new
`tpch_bench --skip-load --queries <N>` process and one new DuckDB process, and alternates which
engine goes first: TrajectDB in even rounds, DuckDB in odd rounds. With `--drop-os-caches` it drops
the Linux page cache before starting each process, and each process drops it again after opening
its database, before its first try. Every cold sample therefore comes from a process restart and a
page-cache drop, and changes in the machine's state during the run fall on both engines alike.

Per query and engine, the first try of each process is one cold sample (one per round) and the
later tries are hot samples (`--tries - 1` per round). Startup (opening the database or connecting)
is timed separately and recorded as `startup_ms`; it is not added to the cold samples. The verdicts,
the `significance` block, the claims and the `provenance` block come from the functions in
`check_tpch_parity.py`, so they follow the same decision rule as that script and as
`scripts/check_docs_site.py`. Parity compares the first round's results of the two engines; a
query whose row count changes between rounds fails parity. The summary's sums and geometric means
leave out queries that failed parity or ran Q11 at a FRACTION other than 0.0001/SF, as
`scripts/gen_tpch_tables.py` does, and name them in `summary.invalid_queries_excluded`.

Each trial's `tpch_bench` report is written to `--runs-dir` (default `<out-json stem>_runs` next to
the report) and its sha256 is recorded in the provenance block. A trial-report directory under
`benchmarks/<suite>/results/` is refused: only result files and known run inputs may go there.

Results are derived from TPC-H and are not comparable to published TPC-H results; see
docs/benchmarks/tpch.md#deviations.

    sudo python3 benchmarks/tpch/run_interleaved.py \\
      --tpch-bench ./target/release/examples/tpch_bench --data-dir ./tdb_sf10 \\
      --parquet-dir ./tpch_sf10_parquet --sf 10 --rounds 5 --tries 3 --drop-os-caches \\
      --out-json ./tpch_sf10_interleaved.json

Standard library only, plus the `duckdb` package for the DuckDB load and the DuckDB processes.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import math
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable

_SPEC = importlib.util.spec_from_file_location(
    "check_tpch_parity", Path(__file__).resolve().with_name("check_tpch_parity.py")
)
cp = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(cp)

DEFAULT_ROUNDS = 5
DEFAULT_TRIES = 3
TRIAL_TIMEOUT_SECS = 3_600
FIRST_ENGINE_RULE = "TrajectDB first in even rounds (0, 2, ...), DuckDB first in odd rounds"


class TrialError(RuntimeError):
    """A trial process failed or wrote a report that cannot be used."""


def parse_queries(raw: str) -> list[int]:
    """Query numbers from `1,6,14` or `1-22` (ranges and lists may be mixed)."""
    out: set[int] = set()
    for token in raw.split(","):
        t = token.strip().lstrip("Qq")
        if not t:
            continue
        lo, sep, hi = t.partition("-")
        first = int(lo)
        last = int(hi.strip().lstrip("Qq")) if sep else first
        if not 1 <= first <= last <= 22:
            raise ValueError(f"query selection {token!r} is outside 1..22")
        out.update(range(first, last + 1))
    if not out:
        raise ValueError("--queries selects no query")
    return sorted(out)


def first_engine(round_idx: int) -> str:
    return "trajectdb" if round_idx % 2 == 0 else "duckdb"


def tdb_command(args: argparse.Namespace, qnum: int, json_path: Path, save_rows: bool) -> list[str]:
    """The `tpch_bench` command of one TrajectDB trial: a new process for one query."""
    cmd = [
        str(args.tpch_bench),
        "--skip-load",
        "--data-dir", str(args.data_dir),
        "--queries", str(qnum),
        "--tries", str(args.tries),
        "--clear-cache-per-query",
        "--out-json", str(json_path),
    ]
    if args.sf is not None:
        cmd += ["--sf", str(args.sf)]
    if args.drop_os_caches:
        cmd.append("--drop-os-caches")
    if not save_rows:
        cmd.append("--no-rows")
    return cmd


def duck_command(args: argparse.Namespace, sql_file: Path, save_rows: bool) -> list[str]:
    """The command of one DuckDB trial: a new Python process running this file's worker."""
    cmd = [
        str(args.python),
        str(Path(__file__).resolve()),
        "duckdb-worker",
        "--db", str(args.duckdb_db),
        "--sql-file", str(sql_file),
        "--tries", str(args.tries),
    ]
    if args.drop_os_caches:
        cmd.append("--drop-os-caches")
    if save_rows:
        cmd.append("--rows")
    return cmd


def _run(cmd: list[str], what: str) -> subprocess.CompletedProcess:
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=TRIAL_TIMEOUT_SECS, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        raise TrialError(f"{what}: could not run {cmd[0]}: {exc}") from exc
    if res.returncode != 0:
        tail = (res.stderr or res.stdout or "").strip()[-2000:]
        raise TrialError(f"{what}: exit status {res.returncode}: {tail}")
    return res


def read_tdb_report(json_path: Path, qnum: int, tries: int) -> dict[str, Any]:
    """The one-query report a TrajectDB trial wrote, checked before its times are used."""
    try:
        report = json.loads(json_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise TrialError(f"{json_path}: unreadable tpch_bench report: {exc}") from exc
    qid = f"Q{qnum:02d}"
    if report.get("completed") is not True:
        raise TrialError(f"{json_path}: tpch_bench did not complete")
    if report.get("query_cache_hits") != 0:
        raise TrialError(f"{json_path}: query_cache_hits={report.get('query_cache_hits')} (must be 0)")
    queries = report.get("queries") or []
    if len(queries) != 1 or queries[0].get("id") != qid:
        raise TrialError(f"{json_path}: expected exactly {qid}, got {[q.get('id') for q in queries]}")
    q = queries[0]
    if q.get("status") != "OK":
        raise TrialError(f"{json_path}: {qid} failed: {q.get('error')}")
    runs = q.get("runs_ms") or []
    if len(runs) != tries:
        raise TrialError(f"{json_path}: {qid} has {len(runs)} tries, expected {tries}")
    return report


def parse_duck_output(stdout: str, tries: int) -> dict[str, Any]:
    lines = [line for line in (stdout or "").splitlines() if line.strip()]
    if not lines:
        raise TrialError("DuckDB trial printed no result")
    try:
        out = json.loads(lines[-1])
    except ValueError as exc:
        raise TrialError(f"DuckDB trial printed an unreadable result: {exc}") from exc
    if len(out.get("runs_ms") or []) != tries:
        raise TrialError(f"DuckDB trial has {len(out.get('runs_ms') or [])} tries, expected {tries}")
    return out


def run_rounds(
    queries: list[int],
    rounds: int,
    tdb_trial: Callable[[int, int], dict[str, Any]],
    duck_trial: Callable[[int, int, str], dict[str, Any]],
    before_process: Callable[[], None] = lambda: None,
) -> tuple[dict[int, dict[str, Any]], list[tuple[int, int, str]]]:
    """Run every (round, query) pair of trials, alternating the first engine by round.

    `tdb_trial(round, query)` returns the TrajectDB trial's report; its one query's `sql` is the
    statement the DuckDB trials of that query run (`duck_trial(round, query, sql)`). Round 0 starts
    with TrajectDB, so the SQL is known before any DuckDB trial. `before_process` runs before each
    trial process starts (the page-cache drop). Returns, per query, its SQL and the trials of each
    engine in round order, and the order in which trials ran.
    """
    data: dict[int, dict[str, Any]] = {q: {"sql": None, "trajectdb": [], "duckdb": []} for q in queries}
    events: list[tuple[int, int, str]] = []

    def run_tdb(r: int, q: int) -> None:
        before_process()
        report = tdb_trial(r, q)
        sql = report["queries"][0]["sql"]
        if data[q]["sql"] is None:
            data[q]["sql"] = sql
        elif sql != data[q]["sql"]:
            raise ValueError(f"Q{q:02d}: round {r} ran different SQL from round 0")
        data[q]["trajectdb"].append(report)
        events.append((r, q, "trajectdb"))

    def run_duck(r: int, q: int) -> None:
        if data[q]["sql"] is None:
            raise ValueError(f"Q{q:02d}: no TrajectDB trial has run yet, so its SQL is unknown")
        before_process()
        data[q]["duckdb"].append(duck_trial(r, q, data[q]["sql"]))
        events.append((r, q, "duckdb"))

    for r in range(rounds):
        for q in queries:
            if first_engine(r) == "trajectdb":
                run_tdb(r, q)
                run_duck(r, q)
            else:
                run_duck(r, q)
                run_tdb(r, q)
    return data, events


def _median(vals: list[float]) -> float | None:
    return round(statistics.median(vals), 3) if vals else None


def _min(vals: list[float]) -> float | None:
    return round(min(vals), 3) if vals else None


def query_record(
    qnum: int,
    entry: dict[str, Any],
    scale_factor: Any,
    min_samples: int,
) -> tuple[dict[str, Any], dict[str, Any], tuple[str, bool, dict[str, tuple[list[float], list[float]]]]]:
    """Per-query output, its verdict and its `significance` row, from the trials of both engines."""
    qid = f"Q{qnum:02d}"
    tdb_runs = [[float(v) for v in rep["queries"][0]["runs_ms"]] for rep in entry["trajectdb"]]
    duck_runs = [[float(v) for v in out["runs_ms"]] for out in entry["duckdb"]]
    t_cold = [runs[0] for runs in tdb_runs]
    t_hot = [v for runs in tdb_runs for v in runs[1:]]
    d_cold = [runs[0] for runs in duck_runs]
    d_hot = [v for runs in duck_runs for v in runs[1:]]

    first_q = entry["trajectdb"][0]["queries"][0]
    tdb_rows = first_q.get("rows")
    duck_rows = entry["duckdb"][0].get("rows")
    if tdb_rows is None or duck_rows is None:
        ok, max_rel_err, note = False, float("inf"), "first-round result rows missing"
    else:
        ok, max_rel_err, note = cp.compare_rows(tdb_rows, duck_rows, tie_key_col=1 if qid == "Q11" else None)
    # A row count that changes between rounds fails parity. The DuckDB digest is exact to the last
    # bit of every float, and parallel floating-point sums need not be bit-identical from run to
    # run, so a changed digest is recorded (`result_digest_stable`) but does not fail parity.
    tdb_counts = {rep["queries"][0].get("row_count") for rep in entry["trajectdb"]}
    duck_counts = {out.get("row_count") for out in entry["duckdb"]}
    duck_digests = {out.get("result_digest") for out in entry["duckdb"]}
    if ok and len(tdb_counts) > 1:
        ok, note = False, f"TrajectDB row count changed between rounds: {sorted(tdb_counts)}"
    if ok and len(duck_counts) > 1:
        ok, note = False, f"DuckDB row count changed between rounds: {sorted(duck_counts)}"

    q11_ok = cp.q11_fraction_is_valid(first_q, scale_factor)
    samples = {"hot": (t_hot, d_hot), "cold": (t_cold, d_cold)}
    verdict = cp.query_verdicts(qid, ok, q11_ok, samples, min_samples=min_samples)

    t_cold_med, d_cold_med = _median(t_cold), _median(d_cold)
    t_hot_min, d_hot_min = _min(t_hot), _min(d_hot)
    rec: dict[str, Any] = {
        "index": qnum,
        "id": qid,
        "row_count": first_q.get("row_count"),
        "first_engine_by_round": [first_engine(r) for r in range(len(tdb_runs))],
        "duckdb_2_0_1": {
            "runs_ms": duck_runs,
            "cold_trials_ms": d_cold,
            "hot_ms": d_hot,
            "cold_ms": d_cold_med,
            "hot_min_ms": d_hot_min,
            "hot_median_ms": _median(d_hot),
            "startup_ms": [out.get("connect_ms") for out in entry["duckdb"]],
            "result_digest": entry["duckdb"][0].get("result_digest"),
            "result_digest_stable": len(duck_digests) == 1,
        },
        "trajectdb": {
            "runs_ms": tdb_runs,
            "cold_trials_ms": t_cold,
            "hot_ms": t_hot,
            "cold_ms": t_cold_med,
            "hot_min_ms": t_hot_min,
            "hot_median_ms": _median(t_hot),
            "startup_ms": [rep.get("open_ms") for rep in entry["trajectdb"]],
            "parity": "PASS" if ok else "FAIL",
            "max_rel_err": round(max_rel_err, 16) if math.isfinite(max_rel_err) else None,
            "parity_note": note,
            "result_digest": cp.rows_digest(tdb_rows) if tdb_rows is not None else None,
        },
        "speedup_vs_duckdb": {
            "cold": round(d_cold_med / t_cold_med, 3) if t_cold_med else None,
            "hot_min": round(d_hot_min / t_hot_min, 3) if t_hot_min else None,
        },
        "verdict": verdict,
    }
    if "q11_fraction" in first_q:
        rec["q11_fraction"] = first_q["q11_fraction"]
        rec["q11_fraction_valid"] = q11_ok
    return rec, verdict, (qid, ok and q11_ok, samples)


def interleaved_statistics(per_query: list[dict[str, Any]], *, min_samples: int, rounds: int, tries: int) -> dict[str, Any]:
    """check_tpch_parity's verdict summary, with the sampling of this driver recorded."""
    stats = cp.summarize_verdicts(
        per_query, min_samples=min_samples, duckdb_cold_trials=rounds, tdb_cold_runs=rounds
    )
    stats["hot_samples"] = (
        f"each engine's tries after the first in every round: {rounds} x {tries - 1} per query and engine"
    )
    stats["cold_samples"] = (
        "first try of each trial process: per query and round, one new tpch_bench process and one "
        "new DuckDB process, each started after the previous trial process exited"
    )
    stats["engines_interleaved"] = True
    stats["engines_interleaved_note"] = (
        f"per query and round, one trial of each engine; {FIRST_ENGINE_RULE}"
    )
    stats["startup"] = (
        "opening the database (TrajectDB open_ms) and connecting (DuckDB) are timed apart as "
        "startup_ms and are not part of the cold samples"
    )
    return stats


def interleaved_protocol(provenance: dict[str, Any], drop_os_caches: bool) -> dict[str, Any]:
    """Record that every trial of both engines started a new process."""
    protocol = provenance.setdefault("protocol", {})
    tdb = dict(protocol.get("trajectdb") or {})
    tdb["restart_before_cold"] = True
    protocol["trajectdb"] = tdb
    protocol["duckdb"] = {
        "restart_before_cold": True,
        "os_cache_drop": bool(drop_os_caches),
        "internal_caches_cleared": ["buffer_pool"],
    }
    return provenance


def is_valid_record(rec: dict[str, Any]) -> bool:
    """Whether a query's times may enter sums and geometric means: it passed parity and, for Q11,
    used FRACTION = 0.0001/SF. scripts/gen_tpch_tables.py applies the same rule."""
    return rec["trajectdb"]["parity"] == "PASS" and rec.get("q11_fraction_valid") is not False


def invalid_query_ids(records: list[dict[str, Any]]) -> list[str]:
    return [r["id"] for r in records if not is_valid_record(r)]


def summary_of(records: list[dict[str, Any]], side: str) -> dict[str, Any]:
    """Sums and geometric means of one engine's per-query times over the valid queries only.

    The same queries are left out for both engines, so the two summaries compare like with like.
    """
    valid = [r for r in records if is_valid_record(r)]
    cold = [r[side]["cold_ms"] for r in valid if r[side]["cold_ms"] is not None]
    hot = [r[side]["hot_min_ms"] for r in valid if r[side]["hot_min_ms"] is not None]
    return {
        "queries_in_sums": len(valid),
        "cold_median_sum_ms": round(sum(cold), 3),
        "cold_median_geomean_ms": round(cp.geomean(cold), 3),
        "hot_min_sum_ms": round(sum(hot), 3),
        "hot_min_geomean_ms": round(cp.geomean(hot), 3),
    }


def results_tree(path: Path) -> Path | None:
    """The `benchmarks/<suite>/results` directory that `path` lies in, or None."""
    parts = path.resolve().parts
    for i in range(len(parts) - 2):
        if parts[i] == "benchmarks" and parts[i + 2] == "results":
            return Path(*parts[: i + 3])
    return None


def runs_dir_problem(runs_dir: Path) -> str | None:
    """Why the trial reports must not be written to `runs_dir`, or None when they may.

    Under benchmarks/<suite>/results/, scripts/check_docs_site.py accepts only result files and
    the known inputs of a run directory, so per-trial tpch_bench reports there would fail the
    documentation check. They belong with the run's other records, outside that tree.
    """
    tree = results_tree(runs_dir)
    if tree is None:
        return None
    return (
        f"the trial reports would be written to {runs_dir}, inside {tree}, where only result files "
        "and known run inputs may go; pass a --runs-dir outside benchmarks/<suite>/results/ and "
        "keep the trial reports with the run's records (the report records their sha256)"
    )


def duckdb_worker(argv: list[str]) -> int:
    """One DuckDB trial: connect, drop the page cache when asked, run the SQL `--tries` times."""
    ap = argparse.ArgumentParser(prog="run_interleaved.py duckdb-worker")
    ap.add_argument("--db", type=Path, required=True)
    ap.add_argument("--sql-file", type=Path, required=True)
    ap.add_argument("--tries", type=int, required=True)
    ap.add_argument("--drop-os-caches", action="store_true")
    ap.add_argument("--rows", action="store_true")
    a = ap.parse_args(argv)
    import duckdb  # type: ignore

    sql = a.sql_file.read_text(encoding="utf-8")
    read_only = not any(s.strip().upper().startswith("CREATE VIEW") for s in sql.split(";"))
    t0 = time.perf_counter()
    con = duckdb.connect(str(a.db), read_only=read_only)
    connect_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    runs: list[float] = []
    rows: list[list[Any]] = []
    try:
        if a.drop_os_caches:
            cp.require_cache_drop()
        for attempt in range(a.tries):
            t = time.perf_counter()
            res = cp.exec_duckdb_query(con, sql)
            runs.append(round((time.perf_counter() - t) * 1000.0, 3))
            if attempt == 0:
                rows = res
    except cp.CacheDropError as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        return 2
    finally:
        con.close()
    out: dict[str, Any] = {
        "connect_ms": connect_ms,
        "runs_ms": runs,
        "row_count": len(rows),
        "result_digest": cp.rows_digest(rows),
        "duckdb_version": duckdb.__version__,
    }
    if a.rows:
        out["rows"] = rows
    print(json.dumps(out), flush=True)
    return 0


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Interleaved TPC-H comparison of tpch_bench and DuckDB, one process per trial.")
    ap.add_argument("--tpch-bench", type=Path, required=True, help="tpch_bench binary")
    ap.add_argument("--data-dir", type=Path, required=True, help="TrajectDB data directory, loaded beforehand (tpch_bench --load-only)")
    ap.add_argument("--parquet-dir", type=Path, required=True, help="Root TPC-H Parquet directory (DuckDB load and input checksums)")
    ap.add_argument("--out-json", type=Path, required=True, help="Combined report")
    ap.add_argument(
        "--runs-dir",
        type=Path,
        default=None,
        help=(
            "Where each tpch_bench trial writes its report (default: <out-json stem>_runs next to "
            "it); refused when inside benchmarks/<suite>/results/"
        ),
    )
    ap.add_argument("--duckdb-db", type=Path, default=None, help="DuckDB database file to create from --parquet-dir; an existing file is replaced (default: a temporary file)")
    ap.add_argument("--rounds", type=int, default=DEFAULT_ROUNDS, help="Trials per query and engine; each gives one cold sample")
    ap.add_argument("--tries", type=int, default=DEFAULT_TRIES, help="Tries per trial process; all but the first are hot samples")
    ap.add_argument("--queries", type=str, default="1-22", help="Query numbers, e.g. 1,6,14 or 1-22")
    ap.add_argument("--sf", type=float, default=None, help="Scale factor passed to tpch_bench (Q11 FRACTION = 0.0001/SF)")
    ap.add_argument("--drop-os-caches", action="store_true", help="Drop the Linux page cache before each trial process (root)")
    ap.add_argument("--duckdb-decimal-as-double", action="store_true", help="Load DuckDB DECIMAL columns as DOUBLE")
    ap.add_argument("--min-samples", type=int, default=cp.DEFAULT_MIN_SAMPLES, help="Samples per engine and phase needed for a verdict")
    ap.add_argument("--python", type=Path, default=Path(sys.executable), help="Interpreter for the DuckDB trial processes")
    return ap


def main(argv: list[str] | None = None) -> int:
    # This driver's command line, recorded in the provenance block.
    program = sys.argv[0] if argv is None else str(Path(__file__))
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "duckdb-worker":
        return duckdb_worker(argv[1:])
    args = build_parser().parse_args(argv)
    if args.rounds < 1 or args.tries < 2:
        print("ERROR: --rounds must be at least 1 and --tries at least 2", file=sys.stderr)
        return 2
    try:
        queries = parse_queries(args.queries)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    runs_dir = args.runs_dir or args.out_json.with_name(args.out_json.stem + "_runs")
    problem = runs_dir_problem(runs_dir)
    if problem:
        print(f"ERROR: {problem}", file=sys.stderr)
        return 2
    runs_dir.mkdir(parents=True, exist_ok=True)
    tmp_dir = Path(tempfile.mkdtemp(prefix="tdb_tpch_interleaved_"))
    if args.duckdb_db is None:
        args.duckdb_db = tmp_dir / "tpch.duckdb"
    import duckdb  # type: ignore

    # Every TrajectDB trial's report file and contents, in the order the trials ran.
    run_log: list[tuple[Path, dict[str, Any]]] = []
    duck_argv: list[str] | None = None

    def tdb_trial(r: int, q: int) -> dict[str, Any]:
        path = runs_dir / f"round{r:02d}_q{q:02d}.json"
        _run(tdb_command(args, q, path, save_rows=(r == 0)), f"tpch_bench Q{q:02d} round {r}")
        report = read_tdb_report(path, q, args.tries)
        run_log.append((path, report))
        return report

    def duck_trial(r: int, q: int, sql: str) -> dict[str, Any]:
        nonlocal duck_argv
        sql_file = tmp_dir / f"q{q:02d}.sql"
        sql_file.write_text(sql, encoding="utf-8")
        cmd = duck_command(args, sql_file, save_rows=(r == 0))
        if duck_argv is None:
            duck_argv = [cp.redact_arg(a) for a in cmd]
        res = _run(cmd, f"DuckDB Q{q:02d} round {r}")
        return parse_duck_output(res.stdout, args.tries)

    before = cp.require_cache_drop if args.drop_os_caches else (lambda: None)
    try:
        if args.drop_os_caches:
            cp.require_cache_drop()
        d_load_secs, d_disk_bytes = cp.load_duckdb_from_parquet(
            args.parquet_dir, args.duckdb_db, decimal_as_double=args.duckdb_decimal_as_double
        )
        data, _events = run_rounds(queries, args.rounds, tdb_trial, duck_trial, before)

        first_report = data[queries[0]]["trajectdb"][0]
        scale_factor = first_report.get("scale_factor")
        records, verdicts, sig_rows = [], [], []
        for q in queries:
            rec, verdict, row = query_record(q, data[q], scale_factor, args.min_samples)
            records.append(rec)
            verdicts.append(verdict)
            sig_rows.append(row)
        passed = sum(1 for r in records if r["trajectdb"]["parity"] == "PASS")

        facts_con = duckdb.connect(str(args.duckdb_db), read_only=True)
        try:
            comparator = cp.duckdb_facts(facts_con, duckdb.__version__, args.duckdb_decimal_as_double)
        finally:
            facts_con.close()
        all_reports = [rep for _, rep in run_log]
        # check_tpch_parity's provenance block, with the trials in the order they ran: the first
        # trial stands in for its --tdb-json and the others for its --tdb-cold-json reports.
        prov_args = argparse.Namespace(
            tdb_json=run_log[0][0],
            tdb_cold_json=[path for path, _ in run_log[1:]],
            parquet_dir=args.parquet_dir,
            drop_os_caches=args.drop_os_caches,
            bench_duckdb=True,
            tdb_build_profile=None,
        )
        command = [program, *argv]
        provenance = cp.tpch_provenance(
            all_reports[0], prov_args, cold_runs=all_reports[1:], comparator=comparator, argv=command
        )
        # tpch_provenance records its caller's command line under check_tpch_parity; the process
        # that ran here is this driver, so its command line is recorded under its own name.
        provenance["argv"].pop("check_tpch_parity", None)
        provenance["argv"]["run_interleaved"] = [cp.redact_arg(a) for a in command]
        interleaved_protocol(provenance, args.drop_os_caches)
        if duck_argv:
            provenance["argv"]["duckdb_trial"] = duck_argv

        out: dict[str, Any] = {
            "benchmark": f"Derived from TPC-H SF{scale_factor} ({len(queries)} Queries), engines interleaved",
            "scale_factor": scale_factor,
            "q11_fraction": first_report.get("q11_fraction"),
            "duckdb_version": duckdb.__version__,
            "config": {
                "rounds": args.rounds,
                "tries": args.tries,
                "queries": queries,
                "drop_os_caches": bool(args.drop_os_caches),
                "duckdb_decimal_as_double": bool(args.duckdb_decimal_as_double),
                "first_engine": FIRST_ENGINE_RULE,
                "trajectdb": first_report.get("config"),
            },
            "dataset": {
                "total_rows": first_report.get("total_rows"),
                "table_rows": first_report.get("table_rows"),
            },
            "summary": {
                # Queries that failed parity or ran Q11 at a FRACTION other than 0.0001/SF are left
                # out of both engines' sums and geometric means.
                "invalid_queries_excluded": invalid_query_ids(records),
                "trajectdb": {
                    "disk_bytes": first_report.get("disk_bytes"),
                    "queries_passed": passed,
                    "queries_total": len(queries),
                    "query_cache_hits": sum(int(rep.get("query_cache_hits") or 0) for rep in all_reports),
                    **summary_of(records, "trajectdb"),
                },
                "duckdb_2_0_1_same_vm": {
                    "load_secs": round(d_load_secs, 3),
                    "disk_bytes": d_disk_bytes,
                    **summary_of(records, "duckdb_2_0_1"),
                },
            },
            "queries": records,
            "statistics": interleaved_statistics(
                verdicts, min_samples=args.min_samples, rounds=args.rounds, tries=args.tries
            ),
        }
        significance = cp.significance_block(
            sig_rows,
            args.min_samples,
            {
                "hot": (
                    f"tries 2..{args.tries} of {args.rounds} interleaved trial processes per engine "
                    f"and query; {FIRST_ENGINE_RULE}"
                ),
                "cold": (
                    f"first try of {args.rounds} interleaved trial processes per engine and query, "
                    f"each a new process; drop_os_caches={bool(args.drop_os_caches)}"
                ),
            },
        )
        if significance:
            out["significance"] = significance
        out["provenance"] = provenance
        args.out_json.parent.mkdir(parents=True, exist_ok=True)
        args.out_json.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
        print(f"[tpch_interleaved] Wrote {args.out_json}", flush=True)
        return 0 if passed == len(queries) else 1
    except (cp.CacheDropError, TrialError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        return 2
    finally:
        import shutil

        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
