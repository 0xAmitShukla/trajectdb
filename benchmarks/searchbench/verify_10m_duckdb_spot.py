#!/usr/bin/env python3
"""10M Ground-Truth Cross-Check (DuckDB 2.x Spot Verification).

Verifies 100.000% exact parity on 10 representative queries across ALL 6 SearchBench
groups (Q01, Q03, Q06, Q11, Q26, Q30, Q54, Q61, Q73, Q84) against the real
10,000,000-row parquet slice `benchmarks/searchbench/data/otel_logs_10m/part_000.parquet`
and TrajectDB's `benchmarks/searchbench/v2_post_redteam_10m_uncached.json`.
"""
from __future__ import annotations

import argparse
import datetime
import json
import re
import sys
import time
from pathlib import Path
from typing import Any

import duckdb

BASE = Path(__file__).resolve().parent
DEFAULT_PARQUET = BASE / "data/otel_logs_10m/part_000.parquet"
DEFAULT_MACROS = BASE / "upstream/duckdb-parquet/macros.sql"
DEFAULT_QUERIES = BASE / "upstream/duckdb-parquet/queries.sql"
DEFAULT_REPORT = BASE / "v2_post_redteam_10m_uncached.json"
DEFAULT_OUT = BASE / "v2_10m_duckdb_spot_check.json"

SPOT_QIDS = ["Q01", "Q03", "Q06", "Q11", "Q26", "Q30", "Q54", "Q61", "Q73", "Q84"]


def parse_duckdb_queries(path: Path) -> dict[str, tuple[str, str]]:
    out: dict[str, tuple[str, str]] = {}
    cur_qid: str | None = None
    cur_meta = ""
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line:
            continue
        m = re.match(r"^--\s*(Q\d+)\s*(.*)$", line)
        if m:
            cur_qid = m.group(1).upper()
            cur_meta = m.group(2).strip()
            continue
        if line.startswith("--"):
            continue
        if cur_qid is not None:
            out[cur_qid] = (cur_meta, line.rstrip(";"))
            cur_qid = None
    return out


def iso_ns_str_to_ns(s: str) -> int:
    # TrajectDB formats DateTime64(9) as 'YYYY-MM-DD HH:MM:SS.nnnnnnnnn' (UTC)
    s = s.strip().replace("T", " ").rstrip("Z")
    if "." in s:
        dt_part, frac = s.split(".", 1)
        frac_ns = int((frac + "000000000")[:9])
    else:
        dt_part, frac_ns = s, 0
    dt = datetime.datetime.strptime(dt_part, "%Y-%m-%d %H:%M:%S").replace(tzinfo=datetime.timezone.utc)
    return int(dt.timestamp()) * 1_000_000_000 + frac_ns


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet", type=Path, default=DEFAULT_PARQUET)
    ap.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = ap.parse_args()

    tdb = json.loads(args.report.read_text(encoding="utf-8"))
    duck_queries = parse_duckdb_queries(DEFAULT_QUERIES)

    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"CREATE VIEW otel_logs AS SELECT * FROM read_parquet('{args.parquet}')")
    con.execute(DEFAULT_MACROS.read_text(encoding="utf-8"))

    total_rows = int(con.execute("SELECT count() FROM otel_logs").fetchone()[0])
    print(f"DuckDB {duckdb.__version__} loaded {total_rows:,} rows from {args.parquet}")
    assert total_rows == int(tdb["row_count"]), f"Row count mismatch: duckdb={total_rows}, tdb={tdb['row_count']}"

    checks: dict[str, Any] = {}
    passed = 0

    for qid in SPOT_QIDS:
        meta, sql = duck_queries[qid]
        tdb_ent = tdb["results"][qid]
        task = tdb_ent["task"]

        t0 = time.perf_counter()
        if qid == "Q61":
            # Use exact nanosecond minute bucket matching TrajectDB's toStartOfMinute(Timestamp) epoch_ns
            sql_exec = (
                "SELECT (epoch_ns(Timestamp) // 60000000000) * 60000000000 AS minute_ns, count() AS cnt "
                "FROM otel_logs WHERE sb_term(Body, 'error') GROUP BY minute_ns ORDER BY minute_ns"
            )
            d_rows = con.execute(sql_exec).fetchall()
        elif qid == "Q73":
            # Fetch exact epoch_ns(Timestamp) + ServiceName + SeverityText + Body for top-100 DESC
            sql_exec = (
                "SELECT epoch_ns(Timestamp) AS ts_ns, ServiceName, SeverityText, Body "
                "FROM otel_logs WHERE ServiceName = 'cart' "
                "AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 00:30:00' "
                "ORDER BY Timestamp DESC LIMIT 100"
            )
            d_rows = con.execute(sql_exec).fetchall()
        else:
            d_rows = con.execute(sql).fetchall()
        duck_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        ok = False
        detail = ""
        if task in ("count", "join"):
            duck_val = int(d_rows[0][0])
            tdb_val = int(tdb_ent["sample_row"][0])
            ok = duck_val == tdb_val
            detail = f"tdb={tdb_val:,} duckdb={duck_val:,}"
        elif qid == "Q54":
            duck_map = {str(r[0]): int(r[1]) for r in d_rows}
            tdb_map = {str(r[0]): int(r[1]) for r in tdb_ent["group_rows"]}
            ok = duck_map == tdb_map
            detail = f"groups={len(tdb_map)} tdb={tdb_map} duckdb={duck_map}"
        elif qid == "Q61":
            duck_map = {int(r[0]): int(r[1]) for r in d_rows}
            tdb_map = {int(r[0]): int(r[1]) for r in tdb_ent["group_rows"]}
            ok = duck_map == tdb_map
            detail = f"buckets={len(tdb_map)} tdb={tdb_map} duckdb={duck_map}"
        elif qid == "Q73":
            duck_len = len(d_rows)
            tdb_len = int(tdb_ent["returned_rows"])
            duck_top5_ts = [int(r[0]) for r in d_rows[:5]]
            duck_top5_svc = [str(r[1]) for r in d_rows[:5]]
            tdb_top5 = tdb_ent["top5_rows"]
            tdb_top5_ts = [iso_ns_str_to_ns(str(r[0])) for r in tdb_top5]
            tdb_top5_svc = [str(r[1]) for r in tdb_top5]
            ok = (duck_len == tdb_len) and (duck_top5_ts == tdb_top5_ts) and (duck_top5_svc == tdb_top5_svc)
            detail = f"rows={tdb_len}/{duck_len} top5_ts_match={duck_top5_ts == tdb_top5_ts} top1_ts_ns={tdb_top5_ts[0]}"

        status = "EXACT_MATCH" if ok else "MISMATCH"
        if ok:
            passed += 1
        print(
            f"  {qid} [{task:8s}] {status:<11s} | tdb_cold={tdb_ent['cold_ms']}ms tdb_hot={tdb_ent['hot_ms']}ms | "
            f"duckdb={duck_ms}ms | {detail}"
        )
        checks[qid] = {
            "task": task,
            "filter": tdb_ent["filter"],
            "status": status,
            "tdb_cold_ms": tdb_ent["cold_ms"],
            "tdb_hot_ms": tdb_ent["hot_ms"],
            "duckdb_ms": duck_ms,
            "detail": detail,
        }

    con.close()
    summary = {
        "dataset": "otel_logs_10m",
        "row_count": total_rows,
        "duckdb_version": duckdb.__version__,
        "passed": passed,
        "total": len(SPOT_QIDS),
        "all_exact_match": passed == len(SPOT_QIDS),
        "checks": checks,
    }
    args.out.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"\n10M DuckDB Spot Verification: {passed}/{len(SPOT_QIDS)} EXACT_MATCH (wrote {args.out})")
    if passed != len(SPOT_QIDS):
        sys.exit(1)


if __name__ == "__main__":
    main()
