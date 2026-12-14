#!/usr/bin/env python3
"""Full-result parity verifier & same-VM DuckDB comparator for `examples/tpch_bench.rs`.

Reads `--tdb-json` produced by `tpch_bench`, executes the identical 22 SQL queries (including Q11
with the exact substituted `FRACTION = 0.0001/SF` and Q15 multi-statement view query) against
DuckDB over `--parquet-dir`, verifies row-by-row parity + `max_rel_err`, optionally benchmarks
DuckDB cold/hot latencies on the same VM (`--bench-duckdb`), and writes a unified JSON report.
"""

from __future__ import annotations

import argparse
import datetime as dt
import decimal
import json
import math
import subprocess
import sys
import tempfile
import time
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


def build_run_config(tdb: dict[str, Any], args: argparse.Namespace, os_cache_drops: int) -> dict[str, Any]:
    """Record the settings that decide whether the cold timings are cache-dropped trials.

    `trajectdb` is `tpch_bench`'s own `config` block (including its `drop_os_caches`
    flag), passed through unchanged. It is null when the input JSON has no such block.
    """
    return {
        "drop_os_caches": bool(args.drop_os_caches),
        "duckdb_os_cache_drops_succeeded": os_cache_drops,
        "bench_duckdb": bool(args.bench_duckdb),
        "duckdb_tries": args.tries if args.bench_duckdb else 1,
        "trajectdb": tdb.get("config"),
    }


def norm_val(v: Any) -> Any:
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (dt.date, dt.datetime)):
        return v.isoformat()
    return str(v)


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


def exec_duckdb_query(con: Any, sql: str) -> list[list[Any]]:
    stmts = [s.strip() for s in sql.split(";") if s.strip()]
    if len(stmts) == 1:
        return [[norm_val(c) for c in r] for r in con.execute(stmts[0]).fetchall()]
    out: list[list[Any]] = []
    for st in stmts:
        head = st.split()[0].upper()
        cur = con.execute(st)
        if head in ("SELECT", "WITH"):
            out = [[norm_val(c) for c in r] for r in cur.fetchall()]
    return out


def load_duckdb_from_parquet(parquet_dir: Path, db_path: Path) -> tuple[float, int]:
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
        con.execute(f"CREATE TABLE {tbl} AS SELECT * FROM read_parquet('{esc}')")
    con.execute("CHECKPOINT")
    con.close()
    load_secs = time.perf_counter() - t0
    disk_bytes = db_path.stat().st_size if db_path.exists() else 0
    return load_secs, disk_bytes


def main() -> int:
    ap = argparse.ArgumentParser(description="Verify TPC-H 22-query parity against DuckDB and emit combined JSON.")
    ap.add_argument("--tdb-json", type=Path, required=True, help="JSON produced by tpch_bench")
    ap.add_argument("--parquet-dir", type=Path, required=True, help="Root TPC-H Parquet directory")
    ap.add_argument("--out-json", type=Path, default=None, help="Output combined JSON path")
    ap.add_argument("--bench-duckdb", action="store_true", help="Benchmark DuckDB cold/hot latencies on the same VM")
    ap.add_argument("--tries", type=int, default=3)
    ap.add_argument("--drop-os-caches", action="store_true")
    args = ap.parse_args()

    import duckdb  # type: ignore

    tdb = json.loads(args.tdb_json.read_text(encoding="utf-8"))
    queries = tdb["queries"]

    tmp_dir = Path(tempfile.mkdtemp(prefix="tdb_tpch_duck_"))
    db_path = tmp_dir / "tpch.duckdb"
    os_cache_drops = 0
    try:
        if args.drop_os_caches:
            require_cache_drop()
            os_cache_drops += 1
        d_load_secs, d_disk_bytes = load_duckdb_from_parquet(args.parquet_dir, db_path)

        passed = 0
        failed = 0
        d_cold_vals: list[float] = []
        d_hot_vals: list[float] = []
        t_cold_vals: list[float] = []
        t_hot_vals: list[float] = []
        cold_wins = 0
        hot_wins = 0
        combined_queries: list[dict[str, Any]] = []

        for q in queries:
            qid = q["id"]
            sql = q["sql"]
            tdb_rows = q.get("rows")
            if tdb_rows is None:
                raise SystemExit(f"ERROR: {qid} in {args.tdb_json} has no 'rows' (re-run tpch_bench without --no-rows)")

            if args.drop_os_caches and args.bench_duckdb:
                require_cache_drop()
                os_cache_drops += 1

            con = duckdb.connect(str(db_path), read_only=not any(s.strip().upper().startswith("CREATE VIEW") for s in sql.split(";")))
            d_runs: list[float] = []
            duck_rows: list[list[Any]] = []
            tries = args.tries if args.bench_duckdb else 1
            for attempt in range(tries):
                t0 = time.perf_counter()
                res_rows = exec_duckdb_query(con, sql)
                ms = (time.perf_counter() - t0) * 1000.0
                d_runs.append(round(ms, 3))
                if attempt == 0:
                    duck_rows = res_rows
            con.close()

            tie_col = 1 if qid == "Q11" else None
            ok, max_rel_err, note = compare_rows(tdb_rows, duck_rows, tie_key_col=tie_col)
            if ok:
                passed += 1
            else:
                failed += 1

            d_cold = d_runs[0]
            d_hot = min(d_runs[1:]) if len(d_runs) >= 2 else d_cold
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
                },
                "trajectdb": {
                    "runs_ms": q["runs_ms"],
                    "cold_ms": t_cold,
                    "hot_min_ms": t_hot,
                    "parity": "PASS" if ok else "FAIL",
                    "max_rel_err": round(max_rel_err, 16) if math.isfinite(max_rel_err) else None,
                    "parity_note": note,
                },
                "speedup_vs_duckdb": {
                    "cold": round(d_cold / t_cold, 3) if t_cold else None,
                    "hot_min": round(d_hot / t_hot, 3) if t_hot else None,
                },
            }
            if "q11_fraction" in q:
                q_out["q11_fraction"] = q["q11_fraction"]
            combined_queries.append(q_out)
            print(
                f"  {qid}: rows={q['row_count']:>4d} | tdb=({t_cold},{t_hot})ms | "
                f"duck=({d_cold},{d_hot})ms | parity={'PASS' if ok else 'FAIL'} (max_rel_err={max_rel_err:.2e})",
                flush=True,
            )

        out = {
            "benchmark": f"TPC-H SF{tdb.get('scale_factor', '?')} ({len(queries)} Queries)",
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
                    "load_secs": tdb.get("load_secs"),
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
        if args.out_json:
            args.out_json.parent.mkdir(parents=True, exist_ok=True)
            args.out_json.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
            print(f"[tpch_parity] Wrote {args.out_json}", flush=True)
        return 1 if failed > 0 else 0
    except CacheDropError as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        return 2
    finally:
        import shutil
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
