#!/usr/bin/env python3
"""Full-result parity verifier & same-VM DuckDB comparator for `examples/tpch_bench.rs`.

Reads `--tdb-json` produced by `tpch_bench`, executes the identical 22 SQL queries (including Q11
with the exact substituted `FRACTION = 0.0001/SF` and Q15 multi-statement view query) against
DuckDB over `--parquet-dir`, verifies row-by-row parity + `max_rel_err`, optionally benchmarks
DuckDB cold/hot latencies on the same VM (`--bench-duckdb`), and writes a unified JSON report.

Opt-in fair protocol (`--fair-protocol`, see `--fair-protocol --help` and the "Fair protocol"
section of docs/benchmarks/tpch.md): repeated cold samples in fresh engine processes after an OS
page-cache drop, repeated hot samples, engine order alternated per sample, a matched timing scope
(DuckDB: execute + Arrow fetch), an optional DuckDB copy clustered on the TrajectDB sort keys, and
a per-query bootstrap confidence interval for the speedup with a WIN / LOSS / INCONCLUSIVE verdict.
Without `--fair-protocol` the behaviour below is unchanged.

With `--bench-duckdb`, DuckDB is also timed on a second setup with TrajectDB's physical design
(DECIMAL columns as DOUBLE, rows in TrajectDB's sort-key order). The `*_best_setup` win counts
compare TrajectDB with the faster of the two setups for each query, and
`hot_wins_vs_duckdb_best_setup_ci95` counts only best-setup hot wins whose 95% bootstrap interval
of the median-time ratio also lies below 1 (it needs at least `MIN_HOT_RUNS_FOR_CI` hot runs per
engine), so it never exceeds `hot_wins_vs_duckdb_best_setup`.

Without `--fair-protocol`, TrajectDB and DuckDB are timed in separate processes: the `tpch_bench`
run that wrote `--tdb-json` timed every TrajectDB query, and this checker then times DuckDB. The
engines are not interleaved or alternated, and the report records no engine order. ClickHouse is
not a comparator here.
"""

from __future__ import annotations

import argparse
import datetime as dt
import decimal
import hashlib
import http.client
import json
import math
import os
import platform
import random
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import traceback
import warnings
from pathlib import Path
from typing import Any

TPCH_TABLES = (
    "region",
    "nation",
    "supplier",
    "customer",
    "part",
    "partsupp",
    "orders",
    "lineitem",
)

# Sort keys of each table in `build_tpch_table_plans` of examples/tpch_bench.rs. The same-design
# DuckDB setup and the fair protocol's clustered DuckDB copy store their rows in this order, as
# TrajectDB does.
TRAJECTDB_SORT_KEYS: dict[str, tuple[str, ...]] = {
    "region": ("r_regionkey",),
    "nation": ("n_nationkey",),
    "supplier": ("s_suppkey",),
    "customer": ("c_custkey",),
    "part": ("p_partkey",),
    "partsupp": ("ps_partkey", "ps_suppkey"),
    "orders": ("o_orderdate", "o_orderkey"),
    "lineitem": ("l_shipdate", "l_orderkey"),
}
DEFAULT_SETUP = "duckdb_2_0_1"
SAME_DESIGN_SETUP = "duckdb_2_0_1_same_design"
# The confidence rule for a hot win needs at least this many hot runs from each engine.
MIN_HOT_RUNS_FOR_CI = 10
BOOTSTRAP_RESAMPLES = 2000


def geomean(vals: list[float]) -> float:
    return math.exp(sum(math.log(max(v, 0.001)) for v in vals) / len(vals)) if vals else 0.0


def drop_os_caches() -> bool:
    p = Path("/proc/sys/vm/drop_caches")
    if not p.exists():
        return False
    try:
        subprocess.run(["sync"], check=False, timeout=30)
        p.write_text("3\n", encoding="utf-8")
        return True
    except OSError:
        res = subprocess.run(
            ["sudo", "-n", "sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches"],
            capture_output=True,
            check=False,
            timeout=30,
        )
        return res.returncode == 0


class CacheDropError(RuntimeError):
    """A requested Linux page-cache drop did not succeed."""


def require_cache_drop() -> None:
    """Drop the OS page caches or raise `CacheDropError` (fail closed).

    A run that asks for `--drop-os-caches` must not fall back silently to a warm
    page cache. Otherwise the JSON would present warm DuckDB runs as cache-dropped
    cold trials.
    """
    if not drop_os_caches():
        raise CacheDropError(
            "--drop-os-caches was requested but /proc/sys/vm/drop_caches could not be written "
            "(run as root or with passwordless sudo, or omit --drop-os-caches)"
        )


def hardware_spec() -> dict[str, Any]:
    """CPU, memory and OS of the host that ran the checker, read from Linux /proc where present."""
    spec: dict[str, Any] = {
        "machine": platform.machine(),
        "os": platform.platform(),
        "logical_cpus": os.cpu_count(),
        "cpu_model": None,
        "mem_total_kib": None,
    }
    try:
        cpuinfo = Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace")
    except OSError:
        cpuinfo = ""
    fields: dict[str, str] = {}
    for line in cpuinfo.splitlines():
        key, sep, value = line.partition(":")
        if sep and value.strip():
            fields.setdefault(key.strip(), value.strip())
    if "model name" in fields:
        spec["cpu_model"] = fields["model name"]
    elif "CPU implementer" in fields and "CPU part" in fields:
        # ARM kernels name the core by implementer and part number instead of a model string.
        spec["cpu_model"] = f"implementer {fields['CPU implementer']}, part {fields['CPU part']}"
    try:
        meminfo = Path("/proc/meminfo").read_text(encoding="utf-8", errors="replace")
    except OSError:
        meminfo = ""
    for line in meminfo.splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[0] == "MemTotal:" and parts[1].isdigit():
            spec["mem_total_kib"] = int(parts[1])
            break
    return spec


def build_run_config(tdb: dict[str, Any], args: argparse.Namespace, os_cache_drops: int) -> dict[str, Any]:
    """Record the settings that decide whether the cold timings are cache-dropped trials.

    `trajectdb` is `tpch_bench`'s own `config` block (including its `drop_os_caches`
    flag), passed through unchanged. It is null when the input JSON has no such block.
    `hardware_spec` describes the host that ran DuckDB; `instance_type` is recorded as given.
    """
    return {
        "drop_os_caches": bool(args.drop_os_caches),
        "duckdb_os_cache_drops_succeeded": os_cache_drops,
        "bench_duckdb": bool(args.bench_duckdb),
        "duckdb_tries": args.tries if args.bench_duckdb else 1,
        "duckdb_decimal_as_double": bool(getattr(args, "duckdb_decimal_as_double", False)),
        "duckdb_same_design": bool(args.bench_duckdb and getattr(args, "duckdb_same_design", False)),
        "min_hot_runs_for_ci": MIN_HOT_RUNS_FOR_CI,
        "bootstrap_resamples": BOOTSTRAP_RESAMPLES,
        "instance_type": getattr(args, "instance_type", None),
        "hardware_spec": hardware_spec(),
        "trajectdb": tdb.get("config"),
    }


def trajectdb_load_record(tdb: dict[str, Any], load_report: dict[str, Any] | None) -> dict[str, Any]:
    """TrajectDB load time for the summary.

    A query sweep run with `tpch_bench --skip-load` records `load_secs: null`. The report of the
    `tpch_bench --load-only --out-json` run that loaded its data directory records the time of
    the ingest, any OPTIMIZE and the final flush, which includes building every index. That
    report must describe the same tables, row for row.
    """
    if tdb.get("load_secs") is not None:
        return {"load_secs": tdb["load_secs"], "optimize_secs": tdb.get("optimize_secs"),
                "load_secs_source": "query_run"}
    if load_report is None:
        return {"load_secs": None, "optimize_secs": None, "load_secs_source": None}
    if load_report.get("load_secs") is None:
        raise ValueError("--tdb-load-json records no load_secs; pass the report of a "
                         "`tpch_bench --load-only --out-json` run")
    if load_report.get("table_rows") != tdb.get("table_rows"):
        raise ValueError("--tdb-load-json and --tdb-json record different table_rows, so they "
                         "describe different data")
    return {"load_secs": load_report["load_secs"], "optimize_secs": load_report.get("optimize_secs"),
            "load_secs_source": "load_only_report"}


def same_design_create_sql(table: str, columns: list[tuple[str, str]], source: str) -> str:
    """CREATE TABLE statement of the same-design DuckDB setup for one table.

    TrajectDB stores the TPC-H DECIMAL columns as f64 and sorts each table on its keys (see
    `build_tpch_table_plans` in examples/tpch_bench.rs). This setup gives DuckDB the same
    physical design: DECIMAL columns become DOUBLE and rows are stored in sort-key order.
    Integer and DATE columns keep their Parquet types. `source` is an escaped Parquet path.
    """

    def ident(name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    cols = ", ".join(
        f"CAST({ident(name)} AS DOUBLE) AS {ident(name)}"
        if ctype.strip().upper().startswith("DECIMAL")
        else ident(name)
        for name, ctype in columns
    )
    keys = ", ".join(ident(key) for key in TRAJECTDB_SORT_KEYS[table])
    return f"CREATE TABLE {table} AS SELECT {cols} FROM read_parquet('{source}') ORDER BY {keys}"


def cold_and_hot(runs: list[float]) -> tuple[float, float]:
    """Run 0 is the cold run; the hot time is the fastest later run (run 0 when there is none)."""
    cold = runs[0]
    return cold, (min(runs[1:]) if len(runs) >= 2 else cold)


def best_setup_wins(t_cold: float | None, t_hot: float | None,
                    setup_times: list[tuple[float, float]]) -> tuple[bool, bool]:
    """Whether TrajectDB's cold and hot times beat the faster DuckDB setup, given each setup's
    (cold, hot) times for the query."""
    best_cold = min(cold for cold, _ in setup_times)
    best_hot = min(hot for _, hot in setup_times)
    return (t_cold is not None and t_cold < best_cold, t_hot is not None and t_hot < best_hot)


def hot_ratio_ci95(tdb_hot: list[float], duck_hot: list[float],
                   resamples: int = BOOTSTRAP_RESAMPLES) -> tuple[float, float, float] | None:
    """TrajectDB's median hot time over DuckDB's, with a 95% percentile-bootstrap interval.

    Returns (ratio, low, high), or None when either side has fewer than MIN_HOT_RUNS_FOR_CI hot
    runs. A ratio below 1 means TrajectDB was faster. The fixed seed makes the interval
    reproducible from the recorded runs.
    """
    if len(tdb_hot) < MIN_HOT_RUNS_FOR_CI or len(duck_hot) < MIN_HOT_RUNS_FOR_CI:
        return None
    rng = random.Random(0)

    def ratio(ours: list[float], theirs: list[float]) -> float:
        return statistics.median(ours) / max(statistics.median(theirs), 1e-9)

    samples = sorted(
        ratio(rng.choices(tdb_hot, k=len(tdb_hot)), rng.choices(duck_hot, k=len(duck_hot)))
        for _ in range(resamples)
    )
    return ratio(tdb_hot, duck_hot), samples[int(0.025 * resamples)], samples[int(0.975 * resamples) - 1]


# Per-try fields of a `tpch_bench` query record (`queries[].per_try[]`) that are copied into the
# combined report. All are optional: older reports have no `per_try`, and the process counters
# are null off Linux. `attempt` is the 0-based run index within the process.
PER_TRY_NUMBER_FIELDS = (
    "attempt",
    "run_ms",
    "minflt_delta",
    "majflt_delta",
    "read_bytes_delta",
    "rchar_delta",
    "vm_rss_kb_before",
    "vm_rss_kb_after",
)


def per_try_counters(q: dict[str, Any]) -> list[dict[str, Any]] | None:
    """Return the per-try counter fields of one `tpch_bench` query record.

    Returns None when the record has no `per_try` list. Each field in
    `PER_TRY_NUMBER_FIELDS` is optional; when present it must be a number or null. Anything
    else raises `ValueError`, so a malformed report is rejected instead of being copied. Other
    keys of a try (block cache counters, statement times) are not copied.
    """
    tries = q.get("per_try")
    if tries is None:
        return None
    qid = q.get("id", "?")
    if not isinstance(tries, list):
        raise ValueError(f"{qid}: per_try must be a list, got {type(tries).__name__}")
    out: list[dict[str, Any]] = []
    for i, t in enumerate(tries):
        if not isinstance(t, dict):
            raise ValueError(f"{qid}: per_try[{i}] must be an object, got {type(t).__name__}")
        row: dict[str, Any] = {}
        for field in PER_TRY_NUMBER_FIELDS:
            if field not in t:
                continue
            v = t[field]
            if v is not None and (isinstance(v, bool) or not isinstance(v, (int, float))):
                raise ValueError(f"{qid}: per_try[{i}].{field} must be a number or null, got {v!r}")
            row[field] = v
        out.append(row)
    return out


def norm_val(v: Any) -> Any:
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (dt.date, dt.datetime)):
        return v.isoformat()
    return str(v)


def rows_digest(rows: list[list[Any]]) -> str:
    """Order-insensitive sha256 of a result: each row's normalized values as canonical JSON, the
    row strings sorted, joined by newlines. Equal results give equal digests whatever the row
    order; any changed value, including the last digit of a float, changes the digest, so it
    fingerprints one engine's exact result across runs rather than replacing the tolerance-based
    parity check."""
    lines = sorted(
        json.dumps([norm_val(c) for c in row], separators=(",", ":"), ensure_ascii=False)
        for row in rows
    )
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def _normalize_tie_groups(rows: list[list[Any]], key_col: int) -> list[list[Any]]:
    """Sort only consecutive runs of rows that tie on `key_col` (within 1e-6).

    Preserves primary `ORDER BY` order so out-of-order rows still fail parity,
    while making exact ties on under-specified SQL `ORDER BY` clauses (such as
    TPC-H Q11's `ORDER BY value DESC` without a secondary `ps_partkey` key)
    deterministic across engines.
    """
    out: list[list[Any]] = []
    i = 0
    n = len(rows)
    while i < n:
        base = norm_val(rows[i][key_col])
        j = i + 1
        while j < n:
            cur = norm_val(rows[j][key_col])
            if isinstance(base, (int, float)) and isinstance(cur, (int, float)):
                if abs(float(base) - float(cur)) <= 1e-6:
                    j += 1
                    continue
            elif str(base) == str(cur):
                j += 1
                continue
            break
        group = rows[i:j]
        if len(group) > 1:
            group = sorted(group, key=lambda r: tuple(str(norm_val(c)) for c in r))
        out.extend(group)
        i = j
    return out


def compare_rows(
    tdb_rows: list[list[Any]],
    duck_rows: list[list[Any]],
    rel_tol: float = 1e-6,
    tie_key_col: int | None = None,
) -> tuple[bool, float, str]:
    if len(tdb_rows) != len(duck_rows):
        return False, float("inf"), f"row_count mismatch: tdb={len(tdb_rows)} vs duck={len(duck_rows)}"

    def _check(a_rows: list[list[Any]], b_rows: list[list[Any]]) -> tuple[bool, float, str]:
        max_rel_err = 0.0
        for r_idx, (tr, dr) in enumerate(zip(a_rows, b_rows)):
            if len(tr) != len(dr):
                return False, float("inf"), f"row {r_idx} col count mismatch: {len(tr)} vs {len(dr)}"
            for c_idx, (tc, dc) in enumerate(zip(tr, dr)):
                nt, nd = norm_val(tc), norm_val(dc)
                if nt is None and nd is None:
                    continue
                if isinstance(nt, (int, float)) and isinstance(nd, (int, float)) and not isinstance(nt, bool) and not isinstance(nd, bool):
                    ft, fd = float(nt), float(nd)
                    denom = max(abs(fd), 1e-12)
                    abs_err = abs(ft - fd)
                    rel_err = abs_err / denom if abs(fd) > 1e-12 else abs_err
                    if rel_err > max_rel_err:
                        max_rel_err = rel_err
                    if abs_err > max(1e-6, rel_tol * max(abs(ft), abs(fd))):
                        return False, max_rel_err, f"row {r_idx} col {c_idx}: tdb={ft} vs duck={fd} (rel_err={rel_err:.3e})"
                else:
                    st, sd = str(nt).strip(), str(nd).strip()
                    if st != sd:
                        return False, max_rel_err, f"row {r_idx} col {c_idx}: tdb={st!r} vs duck={sd!r}"
        return True, max_rel_err, "exact"

    ok, max_rel_err, note = _check(tdb_rows, duck_rows)
    if ok or tie_key_col is None:
        return ok, max_rel_err, note

    norm_tdb = _normalize_tie_groups(tdb_rows, tie_key_col)
    norm_duck = _normalize_tie_groups(duck_rows, tie_key_col)
    ok2, max_rel_err2, note2 = _check(norm_tdb, norm_duck)
    if ok2:
        return True, max_rel_err2, f"exact (equal-key tie-groups normalized on col {tie_key_col})"
    return False, max_rel_err2, note2


def strip_leading_comments(stmt: str) -> str:
    """`stmt` from its first line that is neither blank nor a `--` comment, or "" when there is none.

    `qgen` output starts with such lines (the seed banner and the template header), so the kind of
    a statement is read after them.
    """
    rest = stmt.lstrip()
    while rest.startswith("--"):
        rest = rest.partition("\n")[2].lstrip()
    return rest


def exec_duckdb_query(con: Any, sql: str) -> list[list[Any]]:
    # A piece that holds only comments is not a statement.
    stmts = [s.strip() for s in sql.split(";") if strip_leading_comments(s)]
    if len(stmts) == 1:
        return [[norm_val(c) for c in r] for r in con.execute(stmts[0]).fetchall()]
    out: list[list[Any]] = []
    for st in stmts:
        head = strip_leading_comments(st).split()[0].upper()
        cur = con.execute(st)
        if head in ("SELECT", "WITH"):
            out = [[norm_val(c) for c in r] for r in cur.fetchall()]
    return out


def duckdb_table_select(escaped_glob: str, columns: list[tuple[str, str]]) -> str:
    """Return the SELECT that loads one TPC-H table into DuckDB from Parquet.

    `columns` holds (name, DuckDB type) pairs. Every DECIMAL column among them is cast to DOUBLE,
    so DuckDB does the same binary floating-point arithmetic as `tpch_bench`, which loads TPC-H
    decimals as f64. With no DECIMAL column listed, DuckDB keeps the Parquet types.
    """
    casts = []
    for name, col_type in columns:
        if col_type.strip().upper().startswith("DECIMAL"):
            ident = '"' + name.replace('"', '""') + '"'
            casts.append(f"CAST({ident} AS DOUBLE) AS {ident}")
    replace = f" REPLACE ({', '.join(casts)})" if casts else ""
    return f"SELECT *{replace} FROM read_parquet('{escaped_glob}')"


def time_duckdb_query(duckdb_mod: Any, db_path: Path, sql: str, tries: int) -> tuple[list[float], list[list[Any]]]:
    """Run one query `tries` times on a fresh connection; return the times (ms) and the rows of run 0."""
    # Q15 creates a view, which a read-only connection refuses.
    read_only = not any(strip_leading_comments(s).upper().split()[:2] == ["CREATE", "VIEW"]
                        for s in sql.split(";"))
    con = duckdb_mod.connect(str(db_path), read_only=read_only)
    runs: list[float] = []
    rows: list[list[Any]] = []
    try:
        for attempt in range(tries):
            t0 = time.perf_counter()
            res_rows = exec_duckdb_query(con, sql)
            runs.append(round((time.perf_counter() - t0) * 1000.0, 3))
            if attempt == 0:
                rows = res_rows
    finally:
        con.close()
    return runs, rows


def load_duckdb_from_parquet(
    parquet_dir: Path, db_path: Path, decimal_as_double: bool = False, same_design: bool = False
) -> tuple[float, int]:
    """Load the TPC-H tables from Parquet into a new DuckDB file at `db_path`.

    With `same_design`, each table gets TrajectDB's physical design (`same_design_create_sql`:
    DECIMAL columns as DOUBLE, rows in sort-key order). Otherwise each table keeps the Parquet
    row order, and `decimal_as_double` casts its DECIMAL columns to DOUBLE
    (`duckdb_table_select`). Returns the load time in seconds and the file size in bytes.
    """
    import duckdb  # type: ignore

    if db_path.exists():
        db_path.unlink()
    t0 = time.perf_counter()
    con = duckdb.connect(str(db_path))
    for tbl in TPCH_TABLES:
        tbl_dir = parquet_dir / tbl
        if tbl_dir.is_dir():
            glob = str(tbl_dir / "*.parquet")
        elif (parquet_dir / f"{tbl}.parquet").is_file():
            glob = str(parquet_dir / f"{tbl}.parquet")
        else:
            raise FileNotFoundError(f"missing parquet data for TPC-H table '{tbl}' in {parquet_dir}")
        esc = glob.replace("'", "''")
        if same_design:
            described = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{esc}')").fetchall()
            con.execute(same_design_create_sql(tbl, [(row[0], row[1]) for row in described], esc))
        else:
            columns: list[tuple[str, str]] = []
            if decimal_as_double:
                described = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{esc}')").fetchall()
                columns = [(str(row[0]), str(row[1])) for row in described]
            con.execute(f"CREATE TABLE {tbl} AS {duckdb_table_select(esc, columns)}")
    con.execute("CHECKPOINT")
    con.close()
    load_secs = time.perf_counter() - t0
    disk_bytes = db_path.stat().st_size if db_path.exists() else 0
    return load_secs, disk_bytes


# --- Per-query win / tie / loss decision -------------------------------------------------
#
# One decision rule serves both this harness and the documentation gate: the per-query verdict
# comes from `significance_verdict` in scripts/check_docs_site.py, which checks published win
# counts against the raw per-try times in an artifact's `significance` block. It is a
# randomization (permutation) test on the ratio of the engines' geometric-mean times, as in the
# decision rule of ClickHouse's performance CI: a difference counts only at the 1% level and when
# it is at least 5%; a 5% difference the test does not confirm is unstable, and so is a smaller
# one when the noise itself exceeds 5%. Hot-min ("best of the warm tries") stays in the report
# for display only; it is not the decision rule.

DEFAULT_MIN_SAMPLES = 5
DECISION_RULE = (
    "Per query and phase, the verdict of significance_verdict in scripts/check_docs_site.py on the "
    "raw per-try times: win or loss when a permutation test on the log ratio of the two engines' "
    "geometric-mean times finds the difference at the 1% level and it is at least 5%; unstable "
    "when the difference is at least 5% but not confirmed, or smaller but the 99th percentile of "
    "the permutation distribution exceeds 5%; tie otherwise. Queries that fail parity or use a "
    "Q11 FRACTION other than 0.0001/SF are invalid. Fewer than min_samples samples per engine is "
    "insufficient_samples. Hot-min is shown for display only."
)
VERDICTS = ("win", "tie", "loss", "unstable", "insufficient_samples", "invalid")

_GATE: Any = None


def _significance_verdict(ours: list[float], theirs: list[float]) -> str:
    """The documentation gate's verdict for one query (lower times are better)."""
    global _GATE
    if _GATE is None:
        import importlib.util

        scripts_dir = Path(__file__).resolve().parents[2] / "scripts"
        if str(scripts_dir) not in sys.path:
            sys.path.insert(0, str(scripts_dir))
        spec = importlib.util.spec_from_file_location(
            "check_docs_site", scripts_dir / "check_docs_site.py"
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _GATE = module
    return _GATE.significance_verdict(ours, theirs)


def classify_samples(
    tdb_ms: list[float],
    duck_ms: list[float],
    *,
    min_samples: int = DEFAULT_MIN_SAMPLES,
) -> dict[str, Any]:
    """Classify one query phase as win, tie, loss, unstable or insufficient_samples."""
    out: dict[str, Any] = {
        "trajectdb_samples": len(tdb_ms),
        "duckdb_samples": len(duck_ms),
    }
    if len(tdb_ms) < min_samples or len(duck_ms) < min_samples:
        out["verdict"] = "insufficient_samples"
        return out
    g_t = geomean(tdb_ms)
    g_d = geomean(duck_ms)
    out.update(
        {
            "verdict": _significance_verdict(tdb_ms, duck_ms),
            "trajectdb_median_ms": round(statistics.median(tdb_ms), 3),
            "duckdb_median_ms": round(statistics.median(duck_ms), 3),
            "speedup_geomean": round(g_d / g_t, 4) if g_t > 0 else None,
        }
    )
    return out


def q11_fraction_is_valid(q: dict[str, Any], scale_factor: Any) -> bool:
    """Q11 must use FRACTION = 0.0001 / SF (TPC-H Clause 2.4.11.3)."""
    if "q11_fraction" not in q:
        return True
    try:
        expected = 0.0001 / float(scale_factor)
        got = float(q["q11_fraction"])
    except (TypeError, ValueError, ZeroDivisionError):
        return False
    return math.isclose(got, expected, rel_tol=1e-9, abs_tol=0.0)


def count_verdicts(verdicts: list[str]) -> dict[str, int]:
    counts = {v: 0 for v in VERDICTS}
    for v in verdicts:
        counts[v] = counts.get(v, 0) + 1
    return counts


def claims_from_counts(counts: dict[str, int], queries_total: int) -> dict[str, Any]:
    """Which headline claims the verdict counts support.

    "Undefeated" means no significant loss, with every query valid, stable and sampled
    enough. A tie is not a defeat. "N/N wins" needs N significant wins.
    """
    blocked = counts.get("loss", 0) + counts.get("unstable", 0) + counts.get(
        "insufficient_samples", 0
    ) + counts.get("invalid", 0)
    return {
        "queries_total": queries_total,
        "significant_wins": counts.get("win", 0),
        "ties": counts.get("tie", 0),
        "significant_losses": counts.get("loss", 0),
        "undefeated_supported": queries_total > 0 and blocked == 0,
        "all_wins_supported": queries_total > 0 and counts.get("win", 0) == queries_total,
    }


def load_extra_cold_runs(paths: list[Path], queries: list[dict[str, Any]]) -> dict[str, list[float]]:
    """Cold first-try times of the same queries from further `tpch_bench` processes.

    Each file must come from a separate `tpch_bench --skip-load` process over the same data,
    so its first try is a cold run after a process restart. Raises `ValueError` when a file
    ran different SQL, recorded query-cache hits, or misses a query.
    """
    by_id: dict[str, list[float]] = {q["id"]: [] for q in queries}
    sql_by_id = {q["id"]: q["sql"] for q in queries}
    for p in paths:
        run = json.loads(p.read_text(encoding="utf-8"))
        if run.get("query_cache_hits", 0) != 0:
            raise ValueError(f"{p}: query_cache_hits={run.get('query_cache_hits')} (must be 0)")
        seen = {rq["id"]: rq for rq in run.get("queries", [])}
        for qid, sql in sql_by_id.items():
            rq = seen.get(qid)
            if rq is None or rq.get("cold_ms") is None:
                raise ValueError(f"{p}: no cold_ms for {qid}")
            if rq.get("sql") != sql:
                raise ValueError(f"{p}: {qid} ran different SQL from --tdb-json")
            by_id[qid].append(float(rq["cold_ms"]))
    return by_id


def query_verdicts(
    qid: str,
    parity_ok: bool,
    q11_ok: bool,
    samples: dict[str, tuple[list[float], list[float]]],
    *,
    min_samples: int,
) -> dict[str, Any]:
    """Hot and cold verdicts for one query. `samples[phase]` is (TrajectDB ms, DuckDB ms)."""
    out: dict[str, Any] = {}
    for phase in ("hot", "cold"):
        if not parity_ok:
            out[phase] = {"verdict": "invalid", "reason": f"{qid} result parity FAIL"}
        elif not q11_ok:
            out[phase] = {"verdict": "invalid", "reason": "Q11 FRACTION is not 0.0001/SF"}
        else:
            tdb_ms, duck_ms = samples[phase]
            out[phase] = classify_samples(tdb_ms, duck_ms, min_samples=min_samples)
    return out


def significance_block(
    rows: list[tuple[str, bool, dict[str, tuple[list[float], list[float]]]]],
    min_samples: int,
    configs: dict[str, str],
) -> dict[str, Any]:
    """Raw per-try times in the `significance` layout of benchmarks/schema/bench_result_v2.json.

    `rows` holds (query id, parity and Q11 fraction valid, samples per phase). A phase is
    included only when every query has at least `min_samples` tries per engine, which the
    schema requires.
    """
    block: dict[str, Any] = {}
    for phase in ("hot", "cold"):
        if not rows or any(
            len(s[phase][0]) < min_samples or len(s[phase][1]) < min_samples for _, _, s in rows
        ):
            continue
        block[phase] = {
            "config": configs[phase],
            "queries": [
                {
                    "id": qid,
                    "parity_ok": ok,
                    "trajectdb_ms": list(s[phase][0]),
                    "comparator_ms": list(s[phase][1]),
                }
                for qid, ok, s in rows
            ],
        }
    return block


def summarize_verdicts(
    per_query: list[dict[str, Any]],
    *,
    min_samples: int,
    duckdb_cold_trials: int,
    tdb_cold_runs: int,
) -> dict[str, Any]:
    """Verdict counts, the claims they support, and the settings that produced them."""
    hot = count_verdicts([v["hot"]["verdict"] for v in per_query])
    cold = count_verdicts([v["cold"]["verdict"] for v in per_query])
    n = len(per_query)
    return {
        "decision_rule": DECISION_RULE,
        "method_source": (
            "Randomization test with a 5% minimum change, as in the decision rule of "
            "ClickHouse's performance CI (tests/performance/scripts/perf.py)"
        ),
        "min_samples": min_samples,
        "hot_samples": "each engine's warm tries after its first try (runs_ms[1:])",
        "cold_samples": (
            "first try of each cold trial: TrajectDB, one per tpch_bench process "
            "(--tdb-json and each --tdb-cold-json); DuckDB, one per new database instance"
        ),
        "trajectdb_cold_trials": tdb_cold_runs,
        "duckdb_cold_trials": duckdb_cold_trials,
        "engines_interleaved": False,
        "engines_interleaved_note": (
            "TrajectDB samples come from tpch_bench runs made before this script runs DuckDB "
            "on the same machine; the two engines' tries are not interleaved"
        ),
        "hot": hot,
        "cold": cold,
        "claims": {
            "hot": claims_from_counts(hot, n),
            "cold": claims_from_counts(cold, n),
        },
    }


# --- Provenance envelope (benchmarks/schema/bench_result_v2.json) ------------------------------
#
# The combined report is the file committed under benchmarks/tpch/results/<YYYYMMDD>/, so it
# carries the provenance block that scripts/check_docs_site.py validates: the harness commit, the
# tpch_bench binary's sha256 and build (from the `invocation` block tpch_bench writes), every
# process's argv, the host, each engine's cold protocol, the TrajectDB result-cache counters and
# the sha256 of every input file. A fact this script cannot establish is written as null, which
# the schema rejects, so such a run cannot be committed as a result. DuckDB has no query result
# cache, so `result_cache_hits` lists TrajectDB only.

BENCH_RESULT_SCHEMA = "bench_result_v2"
_HOME_DIR = re.compile(r"(?:/home|/Users)/[^/\s,]+")
_BUCKET = re.compile(r"(?i)\b(gs|s3)://[^/\s,]+")


def redact_arg(arg: str) -> str:
    """`arg` with object-store bucket names and home directories hidden."""
    return _HOME_DIR.sub("~", _BUCKET.sub(lambda m: f"{m.group(1)}://<bucket>", arg))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def git_state(repo: Path) -> tuple[str | None, bool | None]:
    """`(HEAD sha, tracked files differ from HEAD)` of the harness checkout, or `(None, None)`."""
    try:
        head = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "HEAD"], capture_output=True, text=True, timeout=30, check=False
        )
        status = subprocess.run(
            ["git", "-C", str(repo), "status", "--porcelain", "--untracked-files=no"],
            capture_output=True, text=True, timeout=30, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None, None
    if head.returncode != 0 or status.returncode != 0:
        return None, None
    return head.stdout.strip() or None, bool(status.stdout.strip())


def host_facts() -> dict[str, Any]:
    """CPU model, CPU count, memory, kernel and, on Google Compute Engine only, the machine type and
    zone (last path segment, so no project number). Other hosts are not probed."""
    facts: dict[str, Any] = {
        "cpu_model": None,
        "nproc": os.cpu_count(),
        "mem_total_kib": None,
        "kernel": platform.release() or None,
        "machine_type": None,
        "zone": None,
    }
    try:
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace").splitlines():
            key, _, value = line.partition(":")
            if key.strip() in ("model name", "Model") and value.strip():
                facts["cpu_model"] = value.strip()
                break
    except OSError:
        pass
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemTotal:"):
                facts["mem_total_kib"] = int(line.split()[1])
                break
    except (OSError, ValueError, IndexError):
        pass
    try:
        on_gce = "Google" in Path("/sys/class/dmi/id/product_name").read_text(encoding="utf-8")
    except OSError:
        on_gce = False
    if on_gce:
        for key, path in (("machine_type", "instance/machine-type"), ("zone", "instance/zone")):
            conn = http.client.HTTPConnection("169.254.169.254", 80, timeout=2.0)
            try:
                conn.request("GET", f"/computeMetadata/v1/{path}", headers={"Metadata-Flavor": "Google"})
                resp = conn.getresponse()
                body = resp.read().decode("utf-8", errors="replace").strip()
                if resp.status == 200 and body:
                    facts[key] = body.rsplit("/", 1)[-1]
            except (OSError, http.client.HTTPException):
                pass
            finally:
                conn.close()
    return facts


def tpch_parquet_files(parquet_dir: Path) -> list[Path]:
    """The Parquet files `load_duckdb_from_parquet` reads, in table order."""
    files: list[Path] = []
    for tbl in TPCH_TABLES:
        tbl_dir = parquet_dir / tbl
        if tbl_dir.is_dir():
            files.extend(sorted(tbl_dir.glob("*.parquet")))
        elif (parquet_dir / f"{tbl}.parquet").is_file():
            files.append(parquet_dir / f"{tbl}.parquet")
    return files


def duckdb_facts(con: Any, version: str, decimal_as_double: bool) -> dict[str, Any]:
    """DuckDB version and the settings that bear on the measurement, read from `con`. A setting
    this DuckDB version does not report is null."""
    settings: dict[str, Any] = {}
    for name in ("threads", "memory_limit"):
        try:
            rows = con.execute(f"SELECT current_setting('{name}')").fetchall()
            settings[name] = str(rows[0][0]) if rows else None
        except Exception:  # noqa: BLE001 - any DuckDB error means the setting was not read
            settings[name] = None
    settings["decimal_as_double"] = bool(decimal_as_double)
    return {"name": "duckdb", "version": version, "settings": settings}


def _tdb_protocol(runs: list[dict[str, Any]]) -> dict[str, Any]:
    """TrajectDB's cold protocol, the same in every tpch_bench run or null where runs differ.

    tpch_bench runs all queries in one process, so no query but the first follows a process
    restart: `restart_before_cold` is false. `drop_os_caches` makes tpch_bench drop the page cache
    before each query and stop if the drop fails; `cache_clear_mode: per_query` clears the block
    cache before each query."""
    drops = {(r.get("config") or {}).get("drop_os_caches") for r in runs}
    modes = {(r.get("config") or {}).get("cache_clear_mode") for r in runs}
    drop = drops.pop() if len(drops) == 1 else None
    mode = modes.pop() if len(modes) == 1 else None
    return {
        "restart_before_cold": False,
        "os_cache_drop": drop if isinstance(drop, bool) else None,
        "internal_caches_cleared": (
            ["block_cache"] if mode == "per_query" else [] if mode == "first_run_only" else None
        ),
    }


_SHA256_HEX = re.compile(r"[0-9a-f]{64}")


def binary_identity_problems(
    runs: list[dict[str, Any]],
    harness_git_sha: str | None,
    names: list[str] | None = None,
) -> list[str]:
    """Reasons the benchmark runs are not one identified binary built from the harness commit.

    `runs` are the --tdb-json report followed by the --tdb-cold-json reports (or, with `names`,
    any runner reports with an `invocation` block, named in messages by `names`). Each must record
    in its `invocation` block the binary's sha256, its build profile, its argv and the commit it
    was built from, and that commit must be the harness checkout's commit: build.rs does not record
    uncommitted changes, so a binary built from another commit, or from an edited tree, cannot be
    tied to the source the result names (the schema requires a clean harness tree). All runs must
    record the same binary sha256 and build profile, since their samples are pooled. An empty list
    means the runs are one binary."""
    problems: list[str] = []
    shas: set[str] = set()
    profiles: set[str] = set()
    for i, run in enumerate(runs):
        if names is not None and i < len(names):
            name = names[i]
        else:
            name = "--tdb-json" if i == 0 else f"--tdb-cold-json #{i}"
        inv = run.get("invocation")
        if not isinstance(inv, dict):
            problems.append(f"{name}: no invocation block (a binary that does not record its build)")
            continue
        sha = inv.get("binary_sha256")
        if isinstance(sha, str) and _SHA256_HEX.fullmatch(sha):
            shas.add(sha)
        else:
            problems.append(f"{name}: no binary_sha256")
        profile = inv.get("build_profile")
        if isinstance(profile, str) and profile:
            profiles.add(profile)
        else:
            problems.append(f"{name}: no build_profile")
        run_argv = inv.get("argv")
        if not isinstance(run_argv, list) or not run_argv:
            problems.append(f"{name}: no argv")
        built_from = inv.get("git_sha")
        if not isinstance(built_from, str) or not built_from:
            problems.append(f"{name}: no build commit (git_sha)")
        elif built_from != harness_git_sha:
            problems.append(f"{name}: binary built from commit {built_from}, harness checkout is at {harness_git_sha}")
    if len(shas) > 1:
        problems.append(f"runs used {len(shas)} different binaries (binary_sha256 differs)")
    if len(profiles) > 1:
        problems.append(f"runs recorded different build profiles: {', '.join(sorted(profiles))}")
    return problems


def tpch_provenance(
    tdb: dict[str, Any],
    args: argparse.Namespace,
    *,
    cold_runs: list[dict[str, Any]],
    comparator: dict[str, Any],
    argv: list[str] | None = None,
    git: tuple[str | None, bool | None] | None = None,
    host: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """The `provenance` block of the combined report.

    `tdb` is the --tdb-json report and `cold_runs` the --tdb-cold-json reports, in order. `argv`,
    `git` and `host` default to this process's argv, the harness checkout and this host.

    The binary and build profile are the ones the tpch_bench runs recorded in their `invocation`
    blocks (set by build.rs). All samples are pooled into one verdict per query, so the runs must
    be one identified binary built from the harness commit (`binary_identity_problems`). When they
    are not, `binaries` is empty, `build_profile` is null and `binary_problems` lists the reasons,
    so the schema rejects the report."""
    git_sha, git_dirty = git if git is not None else git_state(Path(__file__).resolve().parent)
    runs = [tdb, *cold_runs]
    argvs: dict[str, list[str]] = {
        "check_tpch_parity": [redact_arg(a) for a in (sys.argv if argv is None else argv)],
    }
    for i, run in enumerate(runs):
        inv = run.get("invocation") if isinstance(run.get("invocation"), dict) else {}
        role = "tpch_bench" if i == 0 else f"tpch_bench_cold_run_{i}"
        if inv.get("argv"):
            argvs[role] = [redact_arg(str(a)) for a in inv["argv"]]
    problems = binary_identity_problems(runs, git_sha)
    binaries: list[dict[str, Any]] = []
    build_profile: str | None = None
    if not problems:
        inv = tdb["invocation"]
        build_profile = inv["build_profile"]
        binaries.append({
            "role": "tpch_bench",
            "name": inv.get("binary_name") or "tpch_bench",
            "sha256": inv["binary_sha256"],
            "git_sha": inv["git_sha"],
            "build_profile": build_profile,
            "debug_assertions": inv.get("debug_assertions"),
        })
    hits: dict[str, int] = {}
    for i, run in enumerate(runs):
        value = run.get("query_cache_hits")
        if isinstance(value, int) and not isinstance(value, bool):
            hits["queries" if i == 0 else f"cold_run_{i}"] = value
    tdb_inputs = [("tpch_bench_json", args.tdb_json)]
    tdb_inputs += [(f"tpch_bench_cold_run_{i}_json", p) for i, p in enumerate(args.tdb_cold_json or [], 1)]
    # The load-only report supplies `summary.trajectdb.load_secs`. Callers that build their own
    # Namespace (run_interleaved.py, tests) have no such attribute.
    if getattr(args, "tdb_load_json", None):
        tdb_inputs.append(("tpch_bench_load_json", args.tdb_load_json))
    datasets = [{"name": name, "sha256": sha256_file(Path(p))} for name, p in tdb_inputs]
    datasets += [
        {"name": f"parquet/{p.relative_to(args.parquet_dir).as_posix()}", "sha256": sha256_file(p)}
        for p in tpch_parquet_files(args.parquet_dir)
    ]
    return {
        "schema": BENCH_RESULT_SCHEMA,
        "generated_at_utc": dt.datetime.now(tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_sha": git_sha,
        "git_dirty": git_dirty,
        "build_profile": build_profile,
        "binaries": binaries,
        "binary_problems": problems,
        "argv": argvs,
        "host": host if host is not None else host_facts(),
        "comparators": [comparator],
        "protocol": {
            "trajectdb": _tdb_protocol(runs),
            "duckdb": {
                # Each query, and each further cold trial, opens a new DuckDB database instance in
                # this process, so the buffer pool starts empty; the process is not restarted.
                "restart_before_cold": False,
                "os_cache_drop": bool(args.drop_os_caches and args.bench_duckdb),
                "internal_caches_cleared": ["buffer_pool"] if args.bench_duckdb else [],
            },
        },
        "result_cache_hits": {"trajectdb": hits},
        "datasets": datasets,
    }


# =============================================================================
# Fair protocol (opt-in)
#
# Everything below runs only when `--fair-protocol` is passed, or the internal child flag the
# fair protocol uses to start one DuckDB sample process. `main()` dispatches on those flags
# before its own argument parser, so the legacy flow and its output are unchanged.
# =============================================================================

FAIR_PROTOCOL_FLAG = "--fair-protocol"
INTERNAL_DUCKDB_SAMPLE_FLAG = "--internal-duckdb-sample"
TPCH_QUERY_COUNT = 22
DEFAULT_FAIR_SAMPLES = 10
# Fewest samples per engine that may produce a WIN or LOSS. With fewer, the bootstrap interval
# shrinks towards one point (with one sample every resample is the same value), so a verdict
# would rest on one or two timings. 0 still means "skip this temperature".
MIN_FAIR_SAMPLES = 10
DEFAULT_HOT_WARMUPS = 1
DEFAULT_BOOTSTRAP_RESAMPLES = 10_000
MIN_BOOTSTRAP_RESAMPLES = 10_000
# Any fixed value works; it is recorded in the output so a run's intervals can be recomputed.
DEFAULT_BOOTSTRAP_SEED = 20_261_215
BOOTSTRAP_CONFIDENCE = 0.95
# Floor for a median used as a divisor, so a zero timing cannot divide by zero.
MIN_MEDIAN_MS = 1e-9
DEFAULT_SAMPLE_TIMEOUT_SECS = 1_800.0

TRAJECTDB_ENGINE = "trajectdb"
DUCKDB_DBGEN_VARIANT = "duckdb_dbgen_order"
DUCKDB_CLUSTERED_VARIANT = "duckdb_clustered"

VERDICT_WIN = "WIN"
VERDICT_LOSS = "LOSS"
VERDICT_INCONCLUSIVE = "INCONCLUSIVE"
# Used only when a DuckDB variant fails result parity for the query: such a query never counts
# as a win, whatever its timings say.
VERDICT_INVALID = "INVALID"

FEW_SAMPLES_NOTE = (
    f"fewer than {MIN_FAIR_SAMPLES} samples per engine, or --allow-few-samples: verdict forced to "
    "INCONCLUSIVE; the timing result is in timing_verdict"
)
FAIR_CACHE_DROP_MESSAGE = (
    "cannot drop the Linux page cache. Cold samples need root or passwordless sudo for: "
    "sh -c 'sync && echo 3 > /proc/sys/vm/drop_caches'. Configure that, or pass "
    "--cold-samples 0 to run hot samples only."
)

# Tables `tpch_bench` range-partitions on the order key, with the same boundaries for both
# (`compute_range_shard` in examples/tpch_bench.rs). `partsupp` is also range-partitioned, on
# `ps_partkey`, but that is its leading sort key, so a shard prefix would not change its order.
ORDERKEY_SHARDED_TABLES: dict[str, str] = {"orders": "o_orderkey", "lineitem": "l_orderkey"}

# `tpch_bench` flags the fair protocol sets itself on every sample process.
FAIR_RESERVED_TDB_FLAGS = frozenset({
    "--data-dir",
    "--parquet-dir",
    "--skip-load",
    "--load-only",
    "--queries",
    "--only-queries",
    "--tries",
    "--out-json",
    "--no-rows",
    "--sf",
    "--drop-os-caches",
    "-h",
    "--help",
})

# Connection methods that return a fully materialised `pyarrow.Table`, in order of preference.
ARROW_FETCH_METHODS = ("fetch_arrow_table", "to_arrow_table")

TIMING_SCOPE_TRAJECTDB = (
    "tpch_bench (examples/tpch_bench.rs, run_query_phase) times execute_tpch_sql(): "
    "TrajectDb::query() for every statement of the query (Q15: CREATE VIEW, SELECT, DROP VIEW). "
    "This covers parsing, planning, execution and materialisation of every result row as "
    "Vec<Vec<JsonValue>> (QueryResult.rows) in process memory. Not timed: process start, hashing "
    "the tpch_bench binary for the invocation block (it reads the whole executable into the page "
    "cache), the data-directory size walk, TrajectDb::open (reported as open_ms), the block-cache "
    "clear, and writing the JSON report. Cold sample: --tries 1, the only run. Hot sample: "
    "--tries hot_warmups+1, the last run."
)
TIMING_SCOPE_DUCKDB = (
    "A child Python process times con.execute() for every statement of the query (Q15: CREATE "
    "VIEW, SELECT, DROP VIEW) plus one Arrow fetch of the SELECT result, which materialises every "
    "result row in a pyarrow.Table in process memory. Not timed: process start, import of duckdb "
    "and pyarrow, duckdb.connect() (reported as open_ms), and freeing the table. No conversion to "
    "Python objects happens in the child. Cold sample: the first run after connect. Hot sample: "
    "the run after hot_warmups untimed runs on the same connection."
)
TIMING_SCOPE_COMPARED = (
    "query_ms only. open_ms is reported for each engine and is not part of the verdict."
)
TIMING_SCOPE_PARITY = (
    "Untimed and separate from the samples: each DuckDB variant runs each query once with "
    "fetchall() + norm_val(), and compare_rows() checks the rows against the rows of the "
    "--tdb-json reference run."
)


class FairSetupError(RuntimeError):
    """The fair protocol cannot start (missing module, binary, directory or reference data)."""


class FairSampleError(RuntimeError):
    """A sample process failed, or returned a result that does not match the reference run."""


def sample_median(vals: list[float]) -> float:
    """Median of a non-empty sample (mean of the two middle values for an even count)."""
    if not vals:
        raise ValueError("median of an empty sample")
    s = sorted(float(v) for v in vals)
    mid = len(s) // 2
    if len(s) % 2:
        return s[mid]
    return (s[mid - 1] + s[mid]) / 2.0


def quantile_sorted(sorted_vals: list[float], q: float) -> float:
    """Quantile `q` of an ascending list, by linear interpolation between order statistics."""
    if not sorted_vals:
        raise ValueError("quantile of an empty list")
    if not 0.0 <= q <= 1.0:
        raise ValueError(f"quantile must be within [0, 1], got {q}")
    pos = (len(sorted_vals) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return float(sorted_vals[lo])
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (pos - lo)


def speedup_ratio(duck_median_ms: float, tdb_median_ms: float) -> float:
    """DuckDB median / TrajectDB median: above 1.0 means TrajectDB took less time."""
    return duck_median_ms / max(tdb_median_ms, MIN_MEDIAN_MS)


def bootstrap_speedup_ci(
    duck_ms: list[float],
    tdb_ms: list[float],
    resamples: int = DEFAULT_BOOTSTRAP_RESAMPLES,
    seed: int = DEFAULT_BOOTSTRAP_SEED,
    confidence: float = BOOTSTRAP_CONFIDENCE,
) -> tuple[float, float]:
    """Percentile bootstrap interval of `median(duck_ms) / median(tdb_ms)`.

    Each engine's samples are resampled independently, with replacement, at their own sample
    size. A private `random.Random(seed)` is used, so the result depends only on the inputs and
    the seed, never on the global random state.
    """
    if not duck_ms or not tdb_ms:
        raise ValueError("bootstrap needs at least one sample per engine")
    if resamples < 1:
        raise ValueError(f"resamples must be >= 1, got {resamples}")
    if not 0.0 < confidence < 1.0:
        raise ValueError(f"confidence must be within (0, 1), got {confidence}")
    rng = random.Random(seed)
    duck = [float(v) for v in duck_ms]
    tdb = [float(v) for v in tdb_ms]
    n_duck = len(duck)
    n_tdb = len(tdb)
    ratios: list[float] = []
    for _ in range(resamples):
        d_med = sample_median(rng.choices(duck, k=n_duck))
        t_med = sample_median(rng.choices(tdb, k=n_tdb))
        ratios.append(speedup_ratio(d_med, t_med))
    ratios.sort()
    alpha = (1.0 - confidence) / 2.0
    return quantile_sorted(ratios, alpha), quantile_sorted(ratios, 1.0 - alpha)


def verdict_from_ci(ci_low: float, ci_high: float) -> str:
    """WIN if the whole interval is above 1.0, LOSS if it is below 1.0, else INCONCLUSIVE.

    There is no tolerance band: a TrajectDB loss of any size whose interval lies below 1.0 is
    a LOSS, and an interval that touches 1.0 is INCONCLUSIVE.
    """
    if ci_low > 1.0:
        return VERDICT_WIN
    if ci_high < 1.0:
        return VERDICT_LOSS
    return VERDICT_INCONCLUSIVE


def select_faster_variant(variant_samples: dict[str, list[float]], variant_order: list[str]) -> str:
    """Name of the DuckDB variant with the lowest median; a tie goes to the earlier name."""
    best_name: str | None = None
    best_median = math.inf
    for name in variant_order:
        samples = variant_samples.get(name)
        if not samples:
            continue
        med = sample_median(samples)
        if best_name is None or med < best_median:
            best_name = name
            best_median = med
    if best_name is None:
        raise ValueError("no DuckDB variant has samples")
    return best_name


def compare_query_samples(
    tdb_ms: list[float],
    duck_variant_ms: dict[str, list[float]],
    variant_order: list[str],
    resamples: int = DEFAULT_BOOTSTRAP_RESAMPLES,
    seed: int = DEFAULT_BOOTSTRAP_SEED,
) -> dict[str, Any]:
    """Medians, speedup, 95% interval and verdict of TrajectDB vs the faster DuckDB variant.

    The verdict uses the unrounded interval; the rounded figures are for the report only.
    """
    chosen = select_faster_variant(duck_variant_ms, variant_order)
    duck_ms = duck_variant_ms[chosen]
    tdb_median = sample_median(tdb_ms)
    duck_median = sample_median(duck_ms)
    ci_low, ci_high = bootstrap_speedup_ci(duck_ms, tdb_ms, resamples=resamples, seed=seed)
    return {
        "verdict": verdict_from_ci(ci_low, ci_high),
        "speedup": round(speedup_ratio(duck_median, tdb_median), 6),
        "ci95_low": round(ci_low, 6),
        "ci95_high": round(ci_high, 6),
        "trajectdb_median_ms": round(tdb_median, 3),
        "duckdb_variant": chosen,
        "duckdb_median_ms": round(duck_median, 3),
        "duckdb_variant_medians_ms": {
            name: round(sample_median(duck_variant_ms[name]), 3)
            for name in variant_order
            if duck_variant_ms.get(name)
        },
        "trajectdb_samples": len(tdb_ms),
        "duckdb_samples": len(duck_ms),
    }


def summarize_fair_verdicts(verdicts: list[str]) -> dict[str, Any]:
    """Count fair-protocol verdicts. `undefeated` is true only when all 22 TPC-H queries are WIN.

    The legacy flow's win / tie / loss counts are `summarize_verdicts` above.
    """
    wins = sum(1 for v in verdicts if v == VERDICT_WIN)
    losses = sum(1 for v in verdicts if v == VERDICT_LOSS)
    inconclusive = sum(1 for v in verdicts if v == VERDICT_INCONCLUSIVE)
    return {
        "queries": len(verdicts),
        "wins": wins,
        "losses": losses,
        "inconclusive": inconclusive,
        "invalid": len(verdicts) - wins - losses - inconclusive,
        "undefeated": wins == TPCH_QUERY_COUNT and len(verdicts) == TPCH_QUERY_COUNT,
    }


def verdict_forced_inconclusive(n_samples: int, allow_few_samples: bool) -> bool:
    """True when a temperature's verdicts must be INCONCLUSIVE whatever the interval says.

    That is the case for every temperature of a `--allow-few-samples` run (a smoke test), and
    for any temperature with fewer than `MIN_FAIR_SAMPLES` samples per engine.
    """
    return bool(allow_few_samples) or n_samples < MIN_FAIR_SAMPLES


def interleaved_order(engines: list[str], sample_idx: int) -> list[str]:
    """Engine run order for one sample: as listed for even samples, reversed for odd ones."""
    return list(engines) if sample_idx % 2 == 0 else list(reversed(engines))


def clustered_order_by_sql(table: str, cluster_shards: int = 0, max_orderkey: int | None = None) -> str:
    """`ORDER BY` list that loads `table` in TrajectDB's physical row order.

    With `cluster_shards < 2` this is the global `tpch_bench` sort key. With `cluster_shards >= 2`
    `orders` and `lineitem` are first grouped by the same order-key range shard `tpch_bench`
    computes (`compute_range_shard`: `min((max(key - 1, 0) * shards) / max_orderkey, shards - 1)`
    with integer division), then sorted by the sort key inside each shard.
    """
    keys = list(TRAJECTDB_SORT_KEYS[table])
    if cluster_shards >= 2 and table in ORDERKEY_SHARDED_TABLES:
        if max_orderkey is None or max_orderkey < 1:
            raise ValueError("max_orderkey >= 1 is required when cluster_shards >= 2")
        key = ORDERKEY_SHARDED_TABLES[table]
        shard = (
            f"LEAST((GREATEST(CAST({key} AS BIGINT) - 1, 0) * {int(cluster_shards)}) "
            f"// {int(max_orderkey)}, {int(cluster_shards) - 1})"
        )
        keys.insert(0, shard)
    return ", ".join(keys)


def sql_creates_view(sql: str) -> bool:
    """Same rule the legacy flow uses to open a writable DuckDB connection (Q15)."""
    return any(strip_leading_comments(s).upper().split()[:2] == ["CREATE", "VIEW"]
               for s in sql.split(";"))


def parquet_glob(parquet_dir: Path, tbl: str) -> str:
    """Parquet path or glob for `tbl`, with the same layout rules as `load_duckdb_from_parquet`."""
    tbl_dir = parquet_dir / tbl
    if tbl_dir.is_dir():
        return str(tbl_dir / "*.parquet")
    if (parquet_dir / f"{tbl}.parquet").is_file():
        return str(parquet_dir / f"{tbl}.parquet")
    raise FileNotFoundError(f"missing parquet data for TPC-H table '{tbl}' in {parquet_dir}")


def remove_duckdb_files(db_path: Path) -> None:
    """Remove a DuckDB database file and its WAL, if present."""
    for p in (db_path, Path(str(db_path) + ".wal")):
        if p.exists():
            p.unlink()


def load_duckdb_clustered_from_parquet(
    parquet_dir: Path, db_path: Path, cluster_shards: int = 0
) -> tuple[float, int, dict[str, str]]:
    """Load all 8 tables into a new DuckDB file in TrajectDB's sort order (see `clustered_order_by_sql`)."""
    import duckdb  # type: ignore

    remove_duckdb_files(db_path)
    globs = {tbl: parquet_glob(parquet_dir, tbl) for tbl in TPCH_TABLES}
    t0 = time.perf_counter()
    con = duckdb.connect(str(db_path))
    order_by: dict[str, str] = {}
    try:
        max_orderkey: int | None = None
        if cluster_shards >= 2:
            esc = globs["orders"].replace("'", "''")
            row = con.execute(f"SELECT max(o_orderkey) FROM read_parquet('{esc}')").fetchone()
            # `compute_table_max_key` in tpch_bench also clamps to >= 1.
            max_orderkey = max(int(row[0] or 0), 1)
        for tbl in TPCH_TABLES:
            esc = globs[tbl].replace("'", "''")
            ob = clustered_order_by_sql(tbl, cluster_shards, max_orderkey)
            order_by[tbl] = ob
            con.execute(f"CREATE TABLE {tbl} AS SELECT * FROM read_parquet('{esc}') ORDER BY {ob}")
        con.execute("CHECKPOINT")
    finally:
        con.close()
    load_secs = time.perf_counter() - t0
    disk_bytes = db_path.stat().st_size if db_path.exists() else 0
    return load_secs, disk_bytes, order_by


def resolve_arrow_fetch_method(con: Any) -> str:
    """First of `ARROW_FETCH_METHODS` the connection offers; resolved before any timer starts."""
    for name in ARROW_FETCH_METHODS:
        if callable(getattr(con, name, None)):
            return name
    raise RuntimeError(
        "this duckdb module has none of " + ", ".join(f"{m}()" for m in ARROW_FETCH_METHODS)
        + " on connections; the matched timing scope needs one of them"
    )


def exec_duckdb_query_arrow(con: Any, sql: str, fetch_method: str) -> Any:
    """Run `sql` and fetch the SELECT result as an Arrow table (statement rules as `exec_duckdb_query`)."""
    # A piece that holds only comments is not a statement.
    stmts = [s.strip() for s in sql.split(";") if strip_leading_comments(s)]
    if len(stmts) == 1:
        return getattr(con.execute(stmts[0]), fetch_method)()
    table = None
    for st in stmts:
        head = strip_leading_comments(st).split()[0].upper()
        cur = con.execute(st)
        if head in ("SELECT", "WITH"):
            table = getattr(cur, fetch_method)()
    return table


def duckdb_sample_child_main(argv: list[str]) -> int:
    """Internal: open DuckDB in this fresh process, run one query, write the timings as JSON."""
    ap = argparse.ArgumentParser(
        prog=f"check_tpch_parity.py {INTERNAL_DUCKDB_SAMPLE_FLAG}",
        description="Internal to --fair-protocol: one DuckDB sample in a fresh process.",
    )
    ap.add_argument("--db-path", type=Path, required=True)
    ap.add_argument("--sql-file", type=Path, required=True)
    ap.add_argument("--warmups", type=int, default=0)
    ap.add_argument("--out-json", type=Path, required=True)
    args = ap.parse_args(argv)
    if args.warmups < 0:
        ap.error("--warmups must be >= 0")

    sql = args.sql_file.read_text(encoding="utf-8")
    read_only = not sql_creates_view(sql)
    # Keep warnings (e.g. a deprecated fetch name) off the timed path.
    warnings.simplefilter("ignore")
    # Both imports happen before any timer starts.
    import duckdb  # type: ignore
    import pyarrow  # type: ignore  # noqa: F401  (the Arrow fetch needs it)

    t0 = time.perf_counter()
    con = duckdb.connect(str(args.db_path), read_only=read_only)
    open_ms = (time.perf_counter() - t0) * 1000.0
    try:
        con.execute("SET enable_progress_bar = false")
        fetch_method = resolve_arrow_fetch_method(con)
        warmup_ms: list[float] = []
        for _ in range(args.warmups):
            t1 = time.perf_counter()
            table = exec_duckdb_query_arrow(con, sql, fetch_method)
            warmup_ms.append(round((time.perf_counter() - t1) * 1000.0, 3))
            del table
        t1 = time.perf_counter()
        table = exec_duckdb_query_arrow(con, sql, fetch_method)
        query_ms = (time.perf_counter() - t1) * 1000.0
        if table is None or not hasattr(table, "num_rows"):
            raise RuntimeError(f"{fetch_method}() did not return a materialised Arrow table")
        row_count = int(table.num_rows)
        del table
    finally:
        con.close()

    report = {
        "open_ms": round(open_ms, 3),
        "query_ms": round(query_ms, 3),
        "warmup_ms": warmup_ms,
        "row_count": row_count,
        "fetch_method": fetch_method,
        "read_only": read_only,
        "duckdb_version": duckdb.__version__,
    }
    args.out_json.write_text(json.dumps(report) + "\n", encoding="utf-8")
    return 0


def _unlink_quiet(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        pass


def _stderr_tail(raw: bytes | None, limit: int = 2000) -> str:
    text = (raw or b"").decode("utf-8", errors="replace").strip()
    return text[-limit:] if text else "(no stderr)"


def tdb_sample_from_report(report: dict[str, Any], expected_sql: str, warmups: int) -> dict[str, Any]:
    """Pick the timed run out of a one-query `tpch_bench --out-json` report and check it."""
    queries = report.get("queries") or []
    if len(queries) != 1:
        raise FairSampleError(f"tpch_bench report holds {len(queries)} queries, expected 1")
    q = queries[0]
    qid = q.get("id")
    if q.get("status") != "OK":
        raise FairSampleError(f"tpch_bench {qid} status {q.get('status')}: {q.get('error')}")
    if q.get("sql") != expected_sql:
        raise FairSampleError(
            f"tpch_bench {qid} ran SQL that differs from the --tdb-json reference run "
            "(check the binary, the data directory and --sf)"
        )
    if report.get("query_cache_hits", 0) != 0:
        raise FairSampleError(f"tpch_bench {qid} reports query_cache_hits={report.get('query_cache_hits')}")
    runs = q.get("runs_ms") or []
    if len(runs) != warmups + 1:
        raise FairSampleError(f"tpch_bench {qid} returned {len(runs)} runs, expected {warmups + 1}")
    return {
        "open_ms": report.get("open_ms"),
        "query_ms": float(runs[-1]),
        "warmup_ms": [float(v) for v in runs[:-1]],
        "row_count": q.get("row_count"),
    }


def duckdb_sample_from_report(report: dict[str, Any], warmups: int) -> dict[str, Any]:
    """Check the JSON one DuckDB sample process wrote."""
    for key in ("open_ms", "query_ms", "warmup_ms", "row_count", "fetch_method"):
        if key not in report:
            raise FairSampleError(f"DuckDB sample report has no '{key}'")
    if len(report["warmup_ms"]) != warmups:
        raise FairSampleError(
            f"DuckDB sample report has {len(report['warmup_ms'])} warm-up runs, expected {warmups}"
        )
    return {
        "open_ms": float(report["open_ms"]),
        "query_ms": float(report["query_ms"]),
        "warmup_ms": [float(v) for v in report["warmup_ms"]],
        "row_count": report["row_count"],
        "fetch_method": report["fetch_method"],
    }


def run_tdb_sample(
    tdb_bin: Path,
    data_dir: Path,
    query_index: int,
    expected_sql: str,
    warmups: int,
    scale_factor: float | None,
    extra_args: list[str],
    out_path: Path,
    timeout_secs: float,
) -> dict[str, Any]:
    """One TrajectDB sample: a fresh `tpch_bench --skip-load` process for one query."""
    cmd = [
        str(tdb_bin),
        "--data-dir", str(data_dir),
        "--skip-load",
        "--queries", str(query_index),
        "--tries", str(warmups + 1),
        "--no-rows",
        "--out-json", str(out_path),
    ]
    if scale_factor is not None:
        # The reference run's resolved scale factor, so Q11's FRACTION literal is identical.
        cmd += ["--sf", repr(float(scale_factor))]
    cmd += list(extra_args)
    _unlink_quiet(out_path)
    t0 = time.perf_counter()
    try:
        res = subprocess.run(
            cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, check=False, timeout=timeout_secs
        )
    except subprocess.TimeoutExpired as exc:
        raise FairSampleError(f"tpch_bench Q{query_index:02d} timed out after {timeout_secs} s") from exc
    wall_ms = (time.perf_counter() - t0) * 1000.0
    if res.returncode != 0 or not out_path.is_file():
        raise FairSampleError(
            f"tpch_bench Q{query_index:02d} exited with status {res.returncode}: {_stderr_tail(res.stderr)}"
        )
    try:
        report = json.loads(out_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise FairSampleError(f"tpch_bench Q{query_index:02d} wrote an unreadable report: {exc}") from exc
    if not isinstance(report, dict):
        raise FairSampleError(f"tpch_bench Q{query_index:02d} report is not a JSON object")
    try:
        sample = tdb_sample_from_report(report, expected_sql, warmups)
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        raise FairSampleError(
            f"tpch_bench Q{query_index:02d} report is malformed: {type(exc).__name__}: {exc}"
        ) from exc
    sample["process_wall_ms"] = round(wall_ms, 3)
    return sample


def run_duckdb_sample(
    db_path: Path, sql_file: Path, warmups: int, out_path: Path, timeout_secs: float
) -> dict[str, Any]:
    """One DuckDB sample: a fresh Python process running this script's internal sample mode."""
    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        INTERNAL_DUCKDB_SAMPLE_FLAG,
        "--db-path", str(db_path),
        "--sql-file", str(sql_file),
        "--warmups", str(warmups),
        "--out-json", str(out_path),
    ]
    _unlink_quiet(out_path)
    t0 = time.perf_counter()
    try:
        res = subprocess.run(
            cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, check=False, timeout=timeout_secs
        )
    except subprocess.TimeoutExpired as exc:
        raise FairSampleError(f"DuckDB sample for {sql_file.stem} timed out after {timeout_secs} s") from exc
    wall_ms = (time.perf_counter() - t0) * 1000.0
    if res.returncode != 0 or not out_path.is_file():
        raise FairSampleError(
            f"DuckDB sample for {sql_file.stem} exited with status {res.returncode}: {_stderr_tail(res.stderr)}"
        )
    try:
        report = json.loads(out_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise FairSampleError(f"DuckDB sample for {sql_file.stem} wrote an unreadable report: {exc}") from exc
    if not isinstance(report, dict):
        raise FairSampleError(f"DuckDB sample for {sql_file.stem} report is not a JSON object")
    try:
        sample = duckdb_sample_from_report(report, warmups)
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        raise FairSampleError(
            f"DuckDB sample for {sql_file.stem} report is malformed: {type(exc).__name__}: {exc}"
        ) from exc
    sample["process_wall_ms"] = round(wall_ms, 3)
    return sample


def duckdb_parity_for_variant(duckdb_mod: Any, db_path: Path, queries: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Untimed parity of one DuckDB variant against the reference rows, as in the legacy flow."""
    out: dict[str, dict[str, Any]] = {}
    for q in queries:
        sql = q["sql"]
        con = duckdb_mod.connect(str(db_path), read_only=not sql_creates_view(sql))
        try:
            duck_rows = exec_duckdb_query(con, sql)
        finally:
            con.close()
        tie_col = 1 if q["id"] == "Q11" else None
        ok, max_rel_err, note = compare_rows(q["rows"], duck_rows, tie_key_col=tie_col)
        out[q["id"]] = {
            "parity": "PASS" if ok else "FAIL",
            "max_rel_err": round(max_rel_err, 16) if math.isfinite(max_rel_err) else None,
            "parity_note": note,
        }
    return out


def read_duckdb_settings(duckdb_mod: Any, db_path: Path) -> dict[str, str]:
    """Settings a fresh DuckDB connection runs with (both sample modes use the defaults)."""
    con = duckdb_mod.connect(str(db_path), read_only=True)
    try:
        out: dict[str, str] = {}
        for name in ("threads", "memory_limit", "preserve_insertion_order"):
            try:
                out[name] = str(con.execute(f"SELECT current_setting('{name}')").fetchone()[0])
            except Exception as exc:  # noqa: BLE001  (record, do not fail the run)
                out[name] = f"unavailable: {exc}"
        return out
    finally:
        con.close()


def summarize_temperature(
    samples: dict[str, list[dict[str, Any]]],
    variants: list[str],
    parity_ok: bool,
    resamples: int,
    seed: int,
    force_inconclusive: bool = False,
) -> dict[str, Any]:
    """Statistics and raw samples for one query at one temperature.

    With `force_inconclusive` the verdict is INCONCLUSIVE and the timing result moves to
    `timing_verdict`. A parity failure still makes the verdict INVALID.
    """
    tdb_ms = [r["query_ms"] for r in samples[TRAJECTDB_ENGINE]]
    duck_ms = {v: [r["query_ms"] for r in samples[v]] for v in variants}
    block = compare_query_samples(tdb_ms, duck_ms, variants, resamples=resamples, seed=seed)
    if not parity_ok or force_inconclusive:
        block["timing_verdict"] = block["verdict"]
    if force_inconclusive:
        block["verdict"] = VERDICT_INCONCLUSIVE
        block["verdict_note"] = FEW_SAMPLES_NOTE
    if not parity_ok:
        block["verdict"] = VERDICT_INVALID
    open_medians: dict[str, float | None] = {}
    raw: dict[str, dict[str, list[Any]]] = {}
    for engine, recs in samples.items():
        opens = [r["open_ms"] for r in recs if r.get("open_ms") is not None]
        open_medians[engine] = round(sample_median(opens), 3) if opens else None
        raw[engine] = {
            "query_ms": [r["query_ms"] for r in recs],
            "open_ms": [r.get("open_ms") for r in recs],
            "process_wall_ms": [r.get("process_wall_ms") for r in recs],
            "warmup_ms": [r.get("warmup_ms", []) for r in recs],
            "position_in_sample": [r.get("position") for r in recs],
        }
    block["open_ms_median"] = open_medians
    block["samples"] = raw
    return block


def fair_summary(results: list[dict[str, Any]], parity_failures: int) -> dict[str, Any]:
    """Per-temperature verdict counts over the queries completed so far."""
    out: dict[str, Any] = {}
    for temp in ("cold", "hot"):
        blocks = [r[temp] for r in results if temp in r]
        if not blocks:
            continue
        s = summarize_fair_verdicts([b["verdict"] for b in blocks])
        chosen: dict[str, int] = {}
        for b in blocks:
            chosen[b["duckdb_variant"]] = chosen.get(b["duckdb_variant"], 0) + 1
        s["duckdb_variant_chosen"] = chosen
        s["trajectdb_median_geomean_ms"] = round(geomean([b["trajectdb_median_ms"] for b in blocks]), 3)
        s["duckdb_median_geomean_ms"] = round(geomean([b["duckdb_median_ms"] for b in blocks]), 3)
        out[temp] = s
    out["parity_failures"] = parity_failures
    out["queries_completed"] = len(results)
    return out


def parse_env_items(items: list[str]) -> dict[str, str]:
    """`KEY=VALUE` strings (from `--env-item`) to a dict; the value may contain `=`."""
    env: dict[str, str] = {}
    for item in items:
        key, sep, value = item.partition("=")
        if not sep or not key.strip():
            raise ValueError(f"--env-item expects KEY=VALUE, got {item!r}")
        env[key.strip()] = value
    return env


def write_json_atomic(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def build_fair_arg_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog=f"check_tpch_parity.py {FAIR_PROTOCOL_FLAG}",
        description=(
            "Fair TPC-H protocol: TrajectDB (tpch_bench) vs DuckDB on one Linux host, with "
            "repeated cold samples in fresh processes after an OS page-cache drop, repeated hot "
            "samples, alternating engine order, a matched timing scope and a bootstrap verdict "
            "per query. Linux only for cold samples (needs root or passwordless sudo for the "
            "page-cache drop)."
        ),
    )
    ap.add_argument(FAIR_PROTOCOL_FLAG, action="store_true", help="Select this mode")
    ap.add_argument("--tdb-json", type=Path, required=True,
                    help="Reference JSON from one tpch_bench run with rows; supplies the exact SQL text and the parity rows")
    ap.add_argument("--parquet-dir", type=Path, required=True, help="Root TPC-H Parquet directory")
    ap.add_argument("--out-json", type=Path, required=True, help="Output JSON path (rewritten after each query)")
    ap.add_argument("--tdb-bin", type=Path, required=True, help="Built tpch_bench binary")
    ap.add_argument("--tdb-data-dir", type=Path, required=True,
                    help="Loaded TrajectDB data directory (the one the --tdb-json run used)")
    ap.add_argument("--duckdb-dir", type=Path, required=True,
                    help="Directory for the DuckDB database files; put it on the same disk as --tdb-data-dir")
    ap.add_argument("--cold-samples", type=int, default=DEFAULT_FAIR_SAMPLES,
                    help=f"Cold samples per query and engine (default {DEFAULT_FAIR_SAMPLES}; 0 skips cold; "
                         f"otherwise at least {MIN_FAIR_SAMPLES} unless --allow-few-samples)")
    ap.add_argument("--hot-samples", type=int, default=DEFAULT_FAIR_SAMPLES,
                    help=f"Hot samples per query and engine (default {DEFAULT_FAIR_SAMPLES}; 0 skips hot; "
                         f"otherwise at least {MIN_FAIR_SAMPLES} unless --allow-few-samples)")
    ap.add_argument("--allow-few-samples", action="store_true",
                    help=f"Smoke tests only: accept 1 to {MIN_FAIR_SAMPLES - 1} samples. Every verdict is then "
                         "INCONCLUSIVE (the timing result moves to timing_verdict) and undefeated is false")
    ap.add_argument("--hot-warmups", type=int, default=DEFAULT_HOT_WARMUPS,
                    help=f"Untimed runs before each hot sample, in the same process (default {DEFAULT_HOT_WARMUPS})")
    ap.add_argument("--duckdb-clustered", action="store_true",
                    help="Also load a DuckDB copy sorted on the tpch_bench sort keys and compare with the faster variant")
    ap.add_argument("--duckdb-cluster-shards", type=int, default=0,
                    help="With --duckdb-clustered: group orders/lineitem by the tpch_bench order-key range shard first (0 = global sort)")
    ap.add_argument("--bootstrap-resamples", type=int, default=DEFAULT_BOOTSTRAP_RESAMPLES,
                    help=f"Bootstrap resamples (default and minimum {MIN_BOOTSTRAP_RESAMPLES})")
    ap.add_argument("--bootstrap-seed", type=int, default=DEFAULT_BOOTSTRAP_SEED,
                    help=f"Bootstrap seed (default {DEFAULT_BOOTSTRAP_SEED})")
    ap.add_argument("--tdb-arg", action="append", default=[], metavar="ARG",
                    help="Extra argument for every tpch_bench sample process; repeat it, and use --tdb-arg=--flag for values starting with '-'")
    ap.add_argument("--env-item", action="append", default=[], metavar="KEY=VALUE",
                    help="Environment fact to record under 'environment' in the output (repeatable)")
    ap.add_argument("--sample-timeout-secs", type=float, default=DEFAULT_SAMPLE_TIMEOUT_SECS,
                    help=f"Timeout for one sample process (default {DEFAULT_SAMPLE_TIMEOUT_SECS:g})")
    ap.add_argument("--keep-duckdb-files", action="store_true",
                    help="Keep the DuckDB database files in --duckdb-dir after the run")
    return ap


def validate_fair_args(args: argparse.Namespace) -> list[str]:
    """Argument errors for `--fair-protocol`, as messages (empty when valid)."""
    errors: list[str] = []
    if args.cold_samples < 0 or args.hot_samples < 0:
        errors.append("--cold-samples and --hot-samples must be >= 0")
    if args.cold_samples == 0 and args.hot_samples == 0:
        errors.append("at least one of --cold-samples and --hot-samples must be > 0")
    if not getattr(args, "allow_few_samples", False):
        for name, n in (("--cold-samples", args.cold_samples), ("--hot-samples", args.hot_samples)):
            if 0 < n < MIN_FAIR_SAMPLES:
                errors.append(
                    f"{name} must be 0 (skip) or >= {MIN_FAIR_SAMPLES}, got {n} "
                    "(--allow-few-samples accepts fewer for a smoke test whose verdicts are all INCONCLUSIVE)"
                )
    if args.hot_samples > 0 and args.hot_warmups < 1:
        errors.append("--hot-warmups must be >= 1 when --hot-samples > 0 (a hot sample follows an untimed run)")
    if args.bootstrap_resamples < MIN_BOOTSTRAP_RESAMPLES:
        errors.append(f"--bootstrap-resamples must be >= {MIN_BOOTSTRAP_RESAMPLES}")
    if args.duckdb_cluster_shards < 0:
        errors.append("--duckdb-cluster-shards must be >= 0")
    if args.duckdb_cluster_shards and not args.duckdb_clustered:
        errors.append("--duckdb-cluster-shards needs --duckdb-clustered")
    if args.sample_timeout_secs <= 0:
        errors.append("--sample-timeout-secs must be > 0")
    for extra in args.tdb_arg:
        flag = extra.split("=", 1)[0]
        if flag in FAIR_RESERVED_TDB_FLAGS:
            errors.append(f"--tdb-arg {extra} is set by the fair protocol itself")
    try:
        parse_env_items(args.env_item)
    except ValueError as exc:
        errors.append(str(exc))
    return errors


def run_fair_protocol(args: argparse.Namespace) -> int:
    try:
        import duckdb  # type: ignore
    except ImportError as exc:
        raise FairSetupError("the duckdb Python module is required") from exc
    try:
        import pyarrow  # type: ignore
    except ImportError as exc:
        raise FairSetupError(
            "pyarrow is required: the matched timing scope fetches DuckDB results as Arrow tables"
        ) from exc

    try:
        tdb = json.loads(args.tdb_json.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise FairSetupError(f"cannot read --tdb-json {args.tdb_json}: {exc}") from exc
    if not isinstance(tdb, dict):
        raise FairSetupError(f"{args.tdb_json} is not a tpch_bench JSON report (top level is not an object)")
    if tdb.get("completed") is False:
        raise FairSetupError(f"{args.tdb_json} is from a tpch_bench run that did not complete")
    queries_raw = tdb.get("queries")
    if not isinstance(queries_raw, list):
        raise FairSetupError(f"{args.tdb_json} has no 'queries' list")
    queries: list[dict[str, Any]] = queries_raw
    if not queries:
        raise FairSetupError(f"{args.tdb_json} holds no queries")
    for q in queries:
        if not isinstance(q, dict):
            raise FairSetupError(f"{args.tdb_json} has a 'queries' entry that is not an object")
        if q.get("status", "OK") != "OK":
            raise FairSetupError(f"{q.get('id')} in {args.tdb_json} has status {q.get('status')}")
        if q.get("rows") is None:
            raise FairSetupError(
                f"{q.get('id')} in {args.tdb_json} has no 'rows' (re-run tpch_bench without --no-rows)"
            )
        missing = [k for k in ("index", "id", "sql", "row_count") if k not in q]
        if missing:
            raise FairSetupError(
                f"{q.get('id', '?')} in {args.tdb_json} has no " + ", ".join(repr(k) for k in missing)
            )
    if not args.tdb_bin.is_file() or not os.access(args.tdb_bin, os.X_OK):
        raise FairSetupError(f"--tdb-bin {args.tdb_bin} is not an executable file")
    if not args.tdb_data_dir.is_dir():
        raise FairSetupError(f"--tdb-data-dir {args.tdb_data_dir} is not a directory")
    try:
        args.duckdb_dir.mkdir(parents=True, exist_ok=True)
        same_device = os.stat(args.duckdb_dir).st_dev == os.stat(args.tdb_data_dir).st_dev
    except OSError as exc:
        raise FairSetupError(f"cannot prepare --duckdb-dir {args.duckdb_dir}: {exc}") from exc
    if not same_device:
        print(
            "WARNING: --duckdb-dir and --tdb-data-dir are on different filesystems; "
            "cold reads then hit different disks",
            file=sys.stderr,
            flush=True,
        )
    env = parse_env_items(args.env_item)
    scale_factor = tdb.get("scale_factor")
    tdb_extra = list(args.tdb_arg)

    os_cache_drops = 0
    if args.cold_samples > 0:
        # Fail before any loading if the drop is not possible.
        require_cache_drop()
        os_cache_drops += 1

    variants = [DUCKDB_DBGEN_VARIANT]
    if args.duckdb_clustered:
        variants.append(DUCKDB_CLUSTERED_VARIANT)
    engines = [TRAJECTDB_ENGINE, *variants]
    db_paths = {
        DUCKDB_DBGEN_VARIANT: args.duckdb_dir / "tpch_fair_dbgen_order.duckdb",
        DUCKDB_CLUSTERED_VARIANT: args.duckdb_dir / "tpch_fair_clustered.duckdb",
    }

    # Errors while loading DuckDB or checking parity are setup errors (exit 2), not parity failures.
    setup_errors: tuple[type[BaseException], ...] = (OSError, KeyError, ValueError)
    duckdb_error = getattr(duckdb, "Error", None)
    if isinstance(duckdb_error, type) and issubclass(duckdb_error, BaseException):
        setup_errors += (duckdb_error,)

    work_dir = Path(tempfile.mkdtemp(prefix="tdb_tpch_fair_"))
    created: list[Path] = []
    try:
        variant_info: dict[str, dict[str, Any]] = {}
        try:
            dbgen_path = db_paths[DUCKDB_DBGEN_VARIANT]
            remove_duckdb_files(dbgen_path)
            created.append(dbgen_path)
            print("[fair] loading DuckDB in Parquet (dbgen) order", flush=True)
            load_secs, disk_bytes = load_duckdb_from_parquet(args.parquet_dir, dbgen_path)
            variant_info[DUCKDB_DBGEN_VARIANT] = {
                "load_secs": round(load_secs, 3),
                "disk_bytes": disk_bytes,
                "order_by": None,
            }
            if args.duckdb_clustered:
                clustered_path = db_paths[DUCKDB_CLUSTERED_VARIANT]
                created.append(clustered_path)
                print("[fair] loading DuckDB clustered on the tpch_bench sort keys", flush=True)
                load_secs, disk_bytes, order_by = load_duckdb_clustered_from_parquet(
                    args.parquet_dir, clustered_path, args.duckdb_cluster_shards
                )
                variant_info[DUCKDB_CLUSTERED_VARIANT] = {
                    "load_secs": round(load_secs, 3),
                    "disk_bytes": disk_bytes,
                    "order_by": order_by,
                }
            duckdb_settings = read_duckdb_settings(duckdb, dbgen_path)

            print("[fair] parity (untimed)", flush=True)
            parity = {v: duckdb_parity_for_variant(duckdb, db_paths[v], queries) for v in variants}
            parity_failures = sum(
                1 for q in queries if any(parity[v][q["id"]]["parity"] != "PASS" for v in variants)
            )
        except setup_errors as exc:
            raise FairSetupError(
                f"DuckDB load or parity check failed: {type(exc).__name__}: {exc}"
            ) from exc

        sql_files: dict[str, Path] = {}
        for q in queries:
            f = work_dir / f"{q['id']}.sql"
            f.write_text(q["sql"], encoding="utf-8")
            sql_files[q["id"]] = f
        tdb_out = work_dir / "tdb_sample.json"
        duck_out = work_dir / "duckdb_sample.json"
        fetch_methods: set[str] = set()
        results: list[dict[str, Any]] = []

        def report(completed: bool) -> dict[str, Any]:
            return {
                "protocol": "fair_v1",
                "completed": completed,
                "benchmark": f"Derived from TPC-H SF{tdb.get('scale_factor', '?')} ({len(queries)} Queries), fair protocol",
                "scale_factor": scale_factor,
                "q11_fraction": tdb.get("q11_fraction"),
                "duckdb_version": duckdb.__version__,
                "pyarrow_version": getattr(pyarrow, "__version__", None),
                "python_version": platform.python_version(),
                "timing_scope": {
                    "trajectdb": TIMING_SCOPE_TRAJECTDB,
                    "duckdb": TIMING_SCOPE_DUCKDB,
                    "duckdb_arrow_fetch_methods": sorted(fetch_methods),
                    "compared": TIMING_SCOPE_COMPARED,
                    "parity": TIMING_SCOPE_PARITY,
                },
                "config": {
                    "cold_samples": args.cold_samples,
                    "hot_samples": args.hot_samples,
                    "hot_warmups": args.hot_warmups,
                    "cold_definition": (
                        "sync + echo 3 > /proc/sys/vm/drop_caches immediately before each sample; "
                        "each sample is a new engine process that opens the database and runs the "
                        "query once"
                    ),
                    "hot_definition": (
                        "each sample is a new engine process that opens the database, runs the "
                        "query hot_warmups times untimed, then once timed; no page-cache drop"
                    ),
                    "engine_order": (
                        "engines run in the order listed in 'engines' for even sample numbers and "
                        "in reverse order for odd sample numbers"
                    ),
                    "engines": engines,
                    "os_cache_drops_succeeded": os_cache_drops,
                    "bootstrap": {
                        "statistic": "median(DuckDB query_ms) / median(TrajectDB query_ms)",
                        "method": (
                            "percentile interval; each engine's samples resampled independently "
                            "with replacement; quantiles by linear interpolation"
                        ),
                        "resamples": args.bootstrap_resamples,
                        "seed": args.bootstrap_seed,
                        "confidence": BOOTSTRAP_CONFIDENCE,
                    },
                    "verdict_rule": (
                        "WIN if ci95_low > 1.0; LOSS if ci95_high < 1.0; otherwise INCONCLUSIVE; "
                        "no tolerance band. INVALID if any DuckDB variant fails parity on the query."
                    ),
                    "variant_rule": (
                        "per query and temperature, TrajectDB is compared with the DuckDB variant "
                        "with the lower median query_ms; a tie goes to the variant listed first"
                    ),
                    "undefeated_rule": f"wins == {TPCH_QUERY_COUNT} for that temperature",
                    "allow_few_samples": bool(args.allow_few_samples),
                    "min_samples_for_verdict": MIN_FAIR_SAMPLES,
                    "few_samples_rule": (
                        f"with --allow-few-samples, or fewer than {MIN_FAIR_SAMPLES} samples per "
                        "engine at a temperature, every verdict is INCONCLUSIVE (so undefeated is "
                        "false) and the timing result is in timing_verdict"
                    ),
                    "duckdb_clustered": bool(args.duckdb_clustered),
                    "duckdb_cluster_shards": args.duckdb_cluster_shards,
                    "duckdb_dir_same_filesystem_as_trajectdb_data": same_device,
                    "duckdb_settings": duckdb_settings,
                    "trajectdb_sf_arg": scale_factor,
                    "trajectdb_extra_args": tdb_extra,
                    "trajectdb_reference_config": tdb.get("config"),
                },
                "environment": env,
                "dataset": {
                    "total_rows": tdb.get("total_rows"),
                    "table_rows": tdb.get("table_rows"),
                },
                "trajectdb": {
                    "disk_bytes": tdb.get("disk_bytes"),
                    "segment_count": tdb.get("segment_count"),
                    "table_segments": tdb.get("table_segments"),
                },
                "duckdb_variants": variant_info,
                "summary": fair_summary(results, parity_failures),
                "queries": results,
            }

        for q in queries:
            qid = q["id"]
            parity_ok = all(parity[v][qid]["parity"] == "PASS" for v in variants)
            entry: dict[str, Any] = {
                "index": q["index"],
                "id": qid,
                "row_count": q["row_count"],
                "parity": {v: parity[v][qid] for v in variants},
            }
            if "q11_fraction" in q:
                entry["q11_fraction"] = q["q11_fraction"]
            for temp, n_samples, warmups in (
                ("cold", args.cold_samples, 0),
                ("hot", args.hot_samples, args.hot_warmups),
            ):
                if n_samples <= 0:
                    continue
                samples: dict[str, list[dict[str, Any]]] = {e: [] for e in engines}
                for s in range(n_samples):
                    for pos, engine in enumerate(interleaved_order(engines, s)):
                        if temp == "cold":
                            require_cache_drop()
                            os_cache_drops += 1
                        if engine == TRAJECTDB_ENGINE:
                            rec = run_tdb_sample(
                                args.tdb_bin, args.tdb_data_dir, int(q["index"]), q["sql"], warmups,
                                scale_factor, tdb_extra, tdb_out, args.sample_timeout_secs,
                            )
                        else:
                            rec = run_duckdb_sample(
                                db_paths[engine], sql_files[qid], warmups, duck_out, args.sample_timeout_secs
                            )
                            fetch_methods.add(rec["fetch_method"])
                        if rec.get("row_count") != q["row_count"]:
                            raise FairSampleError(
                                f"{engine} {qid} {temp} sample {s} returned {rec.get('row_count')} rows; "
                                f"the reference run returned {q['row_count']}"
                            )
                        rec["position"] = pos
                        samples[engine].append(rec)
                block = summarize_temperature(
                    samples, variants, parity_ok, args.bootstrap_resamples, args.bootstrap_seed,
                    force_inconclusive=verdict_forced_inconclusive(n_samples, args.allow_few_samples),
                )
                entry[temp] = block
                print(
                    f"  {qid} {temp}: tdb={block['trajectdb_median_ms']}ms "
                    f"duck[{block['duckdb_variant']}]={block['duckdb_median_ms']}ms "
                    f"speedup={block['speedup']} ci95=[{block['ci95_low']}, {block['ci95_high']}] "
                    f"{block['verdict']}",
                    flush=True,
                )
            results.append(entry)
            write_json_atomic(args.out_json, report(completed=False))

        final = report(completed=True)
        write_json_atomic(args.out_json, final)
        for temp in ("cold", "hot"):
            s = final["summary"].get(temp)
            if s:
                print(
                    f"[fair] {temp}: wins={s['wins']} losses={s['losses']} "
                    f"inconclusive={s['inconclusive']} invalid={s['invalid']} undefeated={s['undefeated']}",
                    flush=True,
                )
        print(f"[fair] parity failures: {parity_failures}", flush=True)
        print(f"[fair] Wrote {args.out_json}", flush=True)
        return 1 if parity_failures > 0 else 0
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
        if not args.keep_duckdb_files:
            for p in created:
                remove_duckdb_files(p)


def fair_protocol_main(argv: list[str]) -> int:
    ap = build_fair_arg_parser()
    args = ap.parse_args(argv)
    errors = validate_fair_args(args)
    if errors:
        ap.error("; ".join(errors))
    if args.allow_few_samples:
        print(
            "WARNING: --allow-few-samples is for smoke tests only: every verdict of this run is "
            "INCONCLUSIVE (the timing result moves to timing_verdict) and undefeated is false",
            file=sys.stderr,
            flush=True,
        )
    try:
        return run_fair_protocol(args)
    except CacheDropError:
        # The legacy message names --drop-os-caches, which the fair protocol does not have.
        print(f"ERROR: {FAIR_CACHE_DROP_MESSAGE}", file=sys.stderr, flush=True)
        return 2
    except FairSetupError as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        return 2
    except FairSampleError as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        return 3
    except Exception as exc:  # noqa: BLE001  (exit 2, not Python's default 1, which means a parity failure)
        traceback.print_exc(file=sys.stderr)
        print(f"ERROR: unexpected {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return 2


def main() -> int:
    argv = sys.argv[1:]
    if argv[:1] == [INTERNAL_DUCKDB_SAMPLE_FLAG]:
        return duckdb_sample_child_main(argv[1:])
    if FAIR_PROTOCOL_FLAG in argv:
        return fair_protocol_main(argv)
    ap = argparse.ArgumentParser(description="Verify TPC-H 22-query parity against DuckDB and emit combined JSON.")
    ap.add_argument("--tdb-json", type=Path, required=True, help="JSON produced by tpch_bench")
    ap.add_argument("--parquet-dir", type=Path, required=True, help="Root TPC-H Parquet directory")
    ap.add_argument("--out-json", type=Path, default=None, help="Output combined JSON path")
    ap.add_argument("--bench-duckdb", action="store_true", help="Benchmark DuckDB cold/hot latencies on the same VM")
    ap.add_argument("--tries", type=int, default=3)
    ap.add_argument("--drop-os-caches", action="store_true")
    ap.add_argument(
        "--duckdb-decimal-as-double",
        action="store_true",
        help="Load DuckDB DECIMAL columns as DOUBLE, matching the f64 columns tpch_bench loads",
    )
    ap.add_argument(
        "--duckdb-cold-trials",
        type=int,
        default=1,
        help="Cold trials per query for DuckDB, each on a new database instance (with --bench-duckdb)",
    )
    ap.add_argument(
        "--tdb-cold-json",
        type=Path,
        action="append",
        default=None,
        help="Further tpch_bench --skip-load JSON whose first tries add TrajectDB cold trials (repeatable)",
    )
    ap.add_argument(
        "--min-samples",
        type=int,
        default=DEFAULT_MIN_SAMPLES,
        help="Samples per engine and phase needed before a query gets a win/tie/loss verdict",
    )
    ap.add_argument(
        "--duckdb-same-design",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="With --bench-duckdb, also time DuckDB with TrajectDB's physical design (DECIMAL as "
        "DOUBLE, rows in TrajectDB's sort-key order) and count wins against the faster of the two "
        "setups (default: on)",
    )
    ap.add_argument(
        "--tdb-load-json",
        type=Path,
        default=None,
        help="Report of the `tpch_bench --load-only --out-json` run that loaded the data; supplies "
        "the TrajectDB load time when --tdb-json comes from a --skip-load query run",
    )
    ap.add_argument("--instance-type", default=None, help="Cloud instance type, recorded as given")
    args = ap.parse_args()

    import duckdb  # type: ignore

    tdb = json.loads(args.tdb_json.read_text(encoding="utf-8"))
    queries = tdb["queries"]
    tdb_cold_paths: list[Path] = list(args.tdb_cold_json or [])
    try:
        extra_tdb_cold = load_extra_cold_runs(tdb_cold_paths, queries)
    except (OSError, ValueError) as exc:
        print(f"ERROR: --tdb-cold-json: {exc}", file=sys.stderr, flush=True)
        return 2
    per_query_verdicts: list[dict[str, Any]] = []
    significance_rows: list[tuple[str, bool, dict[str, tuple[list[float], list[float]]]]] = []
    load_report = json.loads(args.tdb_load_json.read_text(encoding="utf-8")) if args.tdb_load_json else None
    try:
        tdb_load = trajectdb_load_record(tdb, load_report)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        return 2
    same_design = bool(args.bench_duckdb and args.duckdb_same_design)

    tmp_dir = Path(tempfile.mkdtemp(prefix="tdb_tpch_duck_"))
    db_path = tmp_dir / "tpch.duckdb"
    same_design_path = tmp_dir / "tpch_same_design.duckdb"
    os_cache_drops = 0
    try:
        if args.drop_os_caches:
            require_cache_drop()
            os_cache_drops += 1
        d_load_secs, d_disk_bytes = load_duckdb_from_parquet(
            args.parquet_dir, db_path, decimal_as_double=args.duckdb_decimal_as_double
        )
        setups = [(DEFAULT_SETUP, db_path)]
        if same_design:
            if args.drop_os_caches:
                require_cache_drop()
                os_cache_drops += 1
            s_load_secs, s_disk_bytes = load_duckdb_from_parquet(args.parquet_dir, same_design_path, same_design=True)
            setups.append((SAME_DESIGN_SETUP, same_design_path))

        passed = 0
        failed = 0
        s_passed = 0
        s_failed = 0
        d_cold_vals: list[float] = []
        d_hot_vals: list[float] = []
        s_cold_vals: list[float] = []
        s_hot_vals: list[float] = []
        t_cold_vals: list[float] = []
        t_hot_vals: list[float] = []
        cold_wins = 0
        hot_wins = 0
        best_cold_wins = 0
        best_hot_wins = 0
        ci_hot_wins = 0
        ci_for_every_query = True
        combined_queries: list[dict[str, Any]] = []
        tries = args.tries if args.bench_duckdb else 1

        for q in queries:
            qid = q["id"]
            sql = q["sql"]
            tdb_rows = q.get("rows")
            if tdb_rows is None:
                raise SystemExit(f"ERROR: {qid} in {args.tdb_json} has no 'rows' (re-run tpch_bench without --no-rows)")
            try:
                tdb_per_try = per_try_counters(q)
            except ValueError as exc:
                raise SystemExit(f"ERROR: {args.tdb_json}: {exc}") from exc

            setup_runs: dict[str, list[float]] = {}
            setup_rows: dict[str, list[list[Any]]] = {}
            for name, path in setups:
                if args.drop_os_caches and args.bench_duckdb:
                    require_cache_drop()
                    os_cache_drops += 1
                setup_runs[name], setup_rows[name] = time_duckdb_query(duckdb, path, sql, tries)
            d_runs = setup_runs[DEFAULT_SETUP]
            duck_rows = setup_rows[DEFAULT_SETUP]
            # The further cold trials below open the first setup by the rule `time_duckdb_query`
            # uses: Q15 creates a view, which a read-only connection refuses, and a view statement
            # behind `--` comment lines (qgen output) still counts.
            read_only = not sql_creates_view(sql)

            # Further DuckDB cold trials: each opens a new database instance (the previous one
            # closed with its last connection) after the same cache drop as the first trial.
            d_cold_trials: list[float] = [d_runs[0]]
            if args.bench_duckdb:
                for _ in range(max(1, args.duckdb_cold_trials) - 1):
                    if args.drop_os_caches:
                        require_cache_drop()
                        os_cache_drops += 1
                    con = duckdb.connect(str(db_path), read_only=read_only)
                    t0 = time.perf_counter()
                    exec_duckdb_query(con, sql)
                    d_cold_trials.append(round((time.perf_counter() - t0) * 1000.0, 3))
                    con.close()

            tie_col = 1 if qid == "Q11" else None
            ok, max_rel_err, note = compare_rows(tdb_rows, duck_rows, tie_key_col=tie_col)
            if ok:
                passed += 1
            else:
                failed += 1

            d_cold, d_hot = cold_and_hot(d_runs)
            t_cold = q.get("cold_ms")
            t_hot = q.get("hot_min_ms")
            d_cold_vals.append(d_cold)
            d_hot_vals.append(d_hot)
            if t_cold is not None:
                t_cold_vals.append(t_cold)
                if t_cold < d_cold:
                    cold_wins += 1
            if t_hot is not None:
                t_hot_vals.append(t_hot)
                if t_hot < d_hot:
                    hot_wins += 1

            q_out = {
                "index": q["index"],
                "id": qid,
                "row_count": q["row_count"],
                "duckdb_2_0_1": {
                    "runs_ms": d_runs,
                    "cold_ms": round(d_cold, 3),
                    "hot_min_ms": round(d_hot, 3),
                    "result_digest": rows_digest(duck_rows),
                },
                "trajectdb": {
                    "runs_ms": q["runs_ms"],
                    "cold_ms": t_cold,
                    "hot_min_ms": t_hot,
                    "parity": "PASS" if ok else "FAIL",
                    "max_rel_err": round(max_rel_err, 16) if math.isfinite(max_rel_err) else None,
                    "parity_note": note,
                    "result_digest": rows_digest(tdb_rows),
                },
                "speedup_vs_duckdb": {
                    "cold": round(d_cold / t_cold, 3) if t_cold else None,
                    "hot_min": round(d_hot / t_hot, 3) if t_hot else None,
                },
            }
            if "q11_fraction" in q:
                q_out["q11_fraction"] = q["q11_fraction"]
            q11_ok = q11_fraction_is_valid(q, tdb.get("scale_factor"))
            if "q11_fraction" in q:
                q_out["q11_fraction_valid"] = q11_ok
            tdb_cold_trials = ([float(t_cold)] if t_cold is not None else []) + extra_tdb_cold.get(qid, [])
            q_out["trajectdb"]["cold_trials_ms"] = tdb_cold_trials
            q_out["duckdb_2_0_1"]["cold_trials_ms"] = d_cold_trials
            phase_samples = {
                "hot": ([float(v) for v in q.get("runs_ms", [])[1:]], d_runs[1:]),
                "cold": (tdb_cold_trials, d_cold_trials),
            }
            verdict = query_verdicts(qid, ok, q11_ok, phase_samples, min_samples=args.min_samples)
            q_out["verdict"] = verdict
            per_query_verdicts.append(verdict)
            significance_rows.append((qid, ok and q11_ok, phase_samples))
            if tdb_per_try is not None:
                q_out["trajectdb"]["per_try"] = tdb_per_try
            same_note = ""
            if same_design:
                s_runs = setup_runs[SAME_DESIGN_SETUP]
                s_cold, s_hot = cold_and_hot(s_runs)
                s_cold_vals.append(s_cold)
                s_hot_vals.append(s_hot)
                s_ok, s_max_rel_err, s_note = compare_rows(tdb_rows, setup_rows[SAME_DESIGN_SETUP], tie_key_col=tie_col)
                if s_ok:
                    s_passed += 1
                else:
                    s_failed += 1
                q_out[SAME_DESIGN_SETUP] = {
                    "runs_ms": s_runs,
                    "cold_ms": round(s_cold, 3),
                    "hot_min_ms": round(s_hot, 3),
                    "parity": "PASS" if s_ok else "FAIL",
                    "max_rel_err": round(s_max_rel_err, 16) if math.isfinite(s_max_rel_err) else None,
                    "parity_note": s_note,
                }
                best_cold, best_hot = min(d_cold, s_cold), min(d_hot, s_hot)
                q_out["speedup_vs_duckdb_best_setup"] = {
                    "cold": round(best_cold / t_cold, 3) if t_cold else None,
                    "hot_min": round(best_hot / t_hot, 3) if t_hot else None,
                }
                cold_won, hot_won = best_setup_wins(t_cold, t_hot, [(d_cold, d_hot), (s_cold, s_hot)])
                best_cold_wins += cold_won
                best_hot_wins += hot_won
                # The confidence rule compares TrajectDB's hot runs with those of the DuckDB setup
                # whose median hot time is lower.
                hot_runs = {name: runs[1:] for name, runs in setup_runs.items()}
                ci = None
                if all(len(runs) >= MIN_HOT_RUNS_FOR_CI for runs in hot_runs.values()):
                    rival = min(hot_runs, key=lambda name: statistics.median(hot_runs[name]))
                    ci = hot_ratio_ci95(list(q["runs_ms"][1:]), hot_runs[rival])
                if ci is None:
                    ci_for_every_query = False
                else:
                    ratio, low, high = ci
                    q_out["hot_median_ratio_vs_duckdb_best_setup"] = {
                        "setup": rival,
                        "ratio": round(ratio, 4),
                        "ci95": [round(low, 4), round(high, 4)],
                    }
                    # An interval win must also be a best-setup hot win (fastest hot run), so this
                    # count never exceeds hot_wins_vs_duckdb_best_setup.
                    ci_hot_wins += hot_won and high < 1.0
                same_note = f" | same_design=({s_cold},{s_hot})ms parity={'PASS' if s_ok else 'FAIL'}"
            combined_queries.append(q_out)
            print(
                f"  {qid}: rows={q['row_count']:>4d} | tdb=({t_cold},{t_hot})ms | "
                f"duck=({d_cold},{d_hot})ms | parity={'PASS' if ok else 'FAIL'} (max_rel_err={max_rel_err:.2e})"
                f"{same_note}",
                flush=True,
            )

        out = {
            "benchmark": f"Derived from TPC-H SF{tdb.get('scale_factor', '?')} ({len(queries)} Queries)",
            "scale_factor": tdb.get("scale_factor"),
            "q11_fraction": tdb.get("q11_fraction"),
            "duckdb_version": duckdb.__version__,
            "config": build_run_config(tdb, args, os_cache_drops),
            "dataset": {
                "total_rows": tdb.get("total_rows"),
                "table_rows": tdb.get("table_rows"),
            },
            "summary": {
                "trajectdb": {
                    **tdb_load,
                    "disk_bytes": tdb.get("disk_bytes"),
                    "queries_passed": passed,
                    "queries_total": len(queries),
                    "query_cache_hits": tdb.get("query_cache_hits"),
                    "cold_sum_ms": round(sum(t_cold_vals), 3),
                    "cold_geomean_ms": round(geomean(t_cold_vals), 3),
                    "hot_min_sum_ms": round(sum(t_hot_vals), 3),
                    "hot_min_geomean_ms": round(geomean(t_hot_vals), 3),
                    "cold_wins_vs_duckdb": cold_wins,
                    "hot_wins_vs_duckdb": hot_wins,
                },
                "duckdb_2_0_1_same_vm": {
                    "load_secs": round(d_load_secs, 3),
                    "disk_bytes": d_disk_bytes,
                    "queries_passed": len(queries),
                    "queries_total": len(queries),
                    "cold_sum_ms": round(sum(d_cold_vals), 3),
                    "cold_geomean_ms": round(geomean(d_cold_vals), 3),
                    "hot_min_sum_ms": round(sum(d_hot_vals), 3),
                    "hot_min_geomean_ms": round(geomean(d_hot_vals), 3),
                },
            },
            "queries": combined_queries,
        }
        duckdb_cold_trials = max(1, args.duckdb_cold_trials) if args.bench_duckdb else 1
        out["statistics"] = summarize_verdicts(
            per_query_verdicts,
            min_samples=args.min_samples,
            duckdb_cold_trials=duckdb_cold_trials,
            tdb_cold_runs=1 + len(tdb_cold_paths),
        )
        significance = significance_block(
            significance_rows,
            args.min_samples,
            {
                "hot": (
                    f"warm tries after the first: tpch_bench --tries {(tdb.get('config') or {}).get('tries')}, "
                    f"DuckDB --tries {args.tries}; same machine, engines not interleaved"
                ),
                "cold": (
                    f"first tries: {1 + len(tdb_cold_paths)} tpch_bench processes, "
                    f"{duckdb_cold_trials} new DuckDB database instances; "
                    f"drop_os_caches={bool(args.drop_os_caches)}"
                ),
            },
        )
        if significance:
            out["significance"] = significance
        if same_design:
            summary_tdb = out["summary"]["trajectdb"]
            summary_tdb["cold_wins_vs_duckdb_best_setup"] = best_cold_wins
            summary_tdb["hot_wins_vs_duckdb_best_setup"] = best_hot_wins
            # Null when any query has too few hot runs for the interval.
            summary_tdb["hot_wins_vs_duckdb_best_setup_ci95"] = (
                ci_hot_wins if ci_for_every_query and queries else None)
            out["summary"][f"{SAME_DESIGN_SETUP}_same_vm"] = {
                "design": "DECIMAL columns as DOUBLE; rows sorted on the TrajectDB sort keys",
                "load_secs": round(s_load_secs, 3),
                "disk_bytes": s_disk_bytes,
                "queries_passed": s_passed,
                "queries_total": len(queries),
                "cold_sum_ms": round(sum(s_cold_vals), 3),
                "cold_geomean_ms": round(geomean(s_cold_vals), 3),
                "hot_min_sum_ms": round(sum(s_hot_vals), 3),
                "hot_min_geomean_ms": round(geomean(s_hot_vals), 3),
            }
        if args.out_json:
            # Provenance is built after all timing (it hashes every input file). The DuckDB
            # settings are those every timed connection used: this script sets none, so a fresh
            # connection reports the same values.
            facts_con = duckdb.connect(str(db_path), read_only=True)
            try:
                comparator = duckdb_facts(facts_con, duckdb.__version__, args.duckdb_decimal_as_double)
            finally:
                facts_con.close()
            out["provenance"] = tpch_provenance(
                tdb,
                args,
                cold_runs=[json.loads(Path(p).read_text(encoding="utf-8")) for p in tdb_cold_paths],
                comparator=comparator,
            )
            args.out_json.parent.mkdir(parents=True, exist_ok=True)
            args.out_json.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
            print(f"[tpch_parity] Wrote {args.out_json}", flush=True)
            if out["provenance"]["binary_problems"]:
                print(
                    "[tpch_parity] The runs are not one identified binary, so this file fails the results "
                    f"schema and cannot be committed as a result: {'; '.join(out['provenance']['binary_problems'])}",
                    file=sys.stderr,
                    flush=True,
                )
        return 1 if failed > 0 or s_failed > 0 else 0
    except CacheDropError as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        return 2
    finally:
        import shutil
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
