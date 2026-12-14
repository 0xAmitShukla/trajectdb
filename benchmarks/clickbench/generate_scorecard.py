#!/usr/bin/env python3
"""Deterministic ClickBench 100M scorecard table verifier & generator.

Reads either:
  - the combined head-to-head artifact (`benchmarks/clickbench/gcp_100m_c4a_standard_16.json`), OR
  - a raw JSON report produced by `examples/clickbench_100m.rs --verify-duckdb-parquet ... --out-json ...`

and renders (or `--check` verifies) the per-query ClickBench markdown table without hand edits.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path


def geomean(vals: list[float]) -> float:
    return math.exp(sum(math.log(max(v, 0.001)) for v in vals) / len(vals)) if vals else 0.0


def fmt_ratio(r: float) -> str:
    return f"**{r:.2f}x**" if r >= 1.0 else f"{r:.2f}x"


def render_table(data: dict) -> str:
    queries = data["queries"]
    lines: list[str] = []
    if "trajectdb_v4" in queries[0]:
        lines.append(
            "| QID | TDB V4 Cold (ms) | DDB Cold (ms) | Cold Ratio | TDB V4 Hot (ms) | DDB Hot (ms) | Hot Ratio | V3→V4 Hot | Parity |"
        )
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---|")
        t_c_vals, d_c_vals, t_h_vals, d_h_vals = [], [], [], []
        passed = 0
        has_v3 = any("trajectdb_v3_baseline" in q or "trajectdb_v3" in q for q in queries)
        for q in queries:
            tdb = q["trajectdb_v4"]
            ddb = q.get("duckdb_2_0_1_same_vm") or q["duckdb_2_0_1"]
            v3 = q.get("trajectdb_v3_baseline") or q.get("trajectdb_v3") or {}
            tc = tdb["cold_ms"]
            dc = ddb["cold_ms"]
            th = tdb["hot_min_ms"]
            dh = ddb["hot_min_ms"]
            v3h = v3.get("hot_min_ms")
            cr = dc / tc
            hr = dh / th
            v3_cell = fmt_ratio(v3h / th) if v3h else "—"
            parity = q.get("parity") or "UNVERIFIED"
            if parity in ("EXACT", "TIE_BREAK_MATCH", "UNORDERED_LIMIT_MATCH"):
                passed += 1
            t_c_vals.append(tc)
            d_c_vals.append(dc)
            t_h_vals.append(th)
            d_h_vals.append(dh)
            lines.append(
                f"| {q['id']} | {tc:.2f} | {dc:.2f} | {fmt_ratio(cr)} | {th:.2f} | {dh:.2f} | {fmt_ratio(hr)} | {v3_cell} | {parity} |"
            )
        tc_sum, dc_sum = sum(t_c_vals), sum(d_c_vals)
        th_sum, dh_sum = sum(t_h_vals), sum(d_h_vals)
        tc_gm, dc_gm = geomean(t_c_vals), geomean(d_c_vals)
        th_gm, dh_gm = geomean(t_h_vals), geomean(d_h_vals)
        parity_sum = f"{passed}/{len(queries)}" if passed == len(queries) else f"Unverified ({passed}/{len(queries)})"
        v3_sum = "—" if not has_v3 else "—"
        lines.append(
            f"| **SUM** | **{tc_sum:.2f}** | {dc_sum:.2f} | {fmt_ratio(dc_sum / tc_sum)} | **{th_sum:.2f}** | {dh_sum:.2f} | {fmt_ratio(dh_sum / th_sum)} | {v3_sum} | {parity_sum} |"
        )
        lines.append(
            f"| **GEOMEAN** | **{tc_gm:.2f}** | {dc_gm:.2f} | {fmt_ratio(dc_gm / tc_gm)} | **{th_gm:.2f}** | {dh_gm:.2f} | {fmt_ratio(dh_gm / th_gm)} | — | — |"
        )
    elif "duckdb_2_0_1_same_vm" in queries[0]:
        lines.append(
            "| QID | TDB Cold (ms) | DDB Cold (ms) | Cold Ratio | TDB Hot (ms) | DDB Hot (ms) | Hot Ratio | Rows | Parity |"
        )
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---|")
        t_c_vals, d_c_vals, t_h_vals, d_h_vals = [], [], [], []
        passed = 0
        for q in queries:
            ddb = q["duckdb_2_0_1_same_vm"]
            tc = q["cold_ms"]
            dc = ddb["cold_ms"]
            th = q["hot_min_ms"]
            dh = ddb["hot_min_ms"]
            cr = dc / tc
            hr = dh / th
            parity = q.get("parity") or "UNVERIFIED"
            if parity in ("EXACT", "TIE_BREAK_MATCH", "UNORDERED_LIMIT_MATCH"):
                passed += 1
            t_c_vals.append(tc)
            d_c_vals.append(dc)
            t_h_vals.append(th)
            d_h_vals.append(dh)
            lines.append(
                f"| {q['id']} | {tc:.2f} | {dc:.2f} | {fmt_ratio(cr)} | {th:.2f} | {dh:.2f} | {fmt_ratio(hr)} | {q.get('row_count', 0)} | {parity} |"
            )
        tc_sum, dc_sum = sum(t_c_vals), sum(d_c_vals)
        th_sum, dh_sum = sum(t_h_vals), sum(d_h_vals)
        tc_gm, dc_gm = geomean(t_c_vals), geomean(d_c_vals)
        th_gm, dh_gm = geomean(t_h_vals), geomean(d_h_vals)
        parity_sum = f"{passed}/{len(queries)}" if passed == len(queries) else f"Unverified ({passed}/{len(queries)})"
        lines.append(
            f"| **SUM** | **{tc_sum:.2f}** | {dc_sum:.2f} | {fmt_ratio(dc_sum / tc_sum)} | **{th_sum:.2f}** | {dh_sum:.2f} | {fmt_ratio(dh_sum / th_sum)} | — | {parity_sum} |"
        )
        lines.append(
            f"| **GEOMEAN** | **{tc_gm:.2f}** | {dc_gm:.2f} | {fmt_ratio(dc_gm / tc_gm)} | **{th_gm:.2f}** | {dh_gm:.2f} | {fmt_ratio(dh_gm / th_gm)} | — | — |"
        )
    else:
        lines.append("| QID | Cold (ms) | Hot Min (ms) | Rows | Status | Parity |")
        lines.append("|---|---:|---:|---:|---|---|")
        c_vals, h_vals = [], []
        for q in queries:
            c = q.get("cold_ms")
            h = q.get("hot_min_ms")
            if c is not None:
                c_vals.append(c)
            if h is not None:
                h_vals.append(h)
            c_s = f"{c:.2f}" if c is not None else "-"
            h_s = f"{h:.2f}" if h is not None else "-"
            lines.append(
                f"| {q['id']} | {c_s} | {h_s} | {q.get('row_count', 0)} | {q.get('status', 'OK')} | {q.get('parity', 'UNVERIFIED')} |"
            )
        p = data.get("summary", {}).get("parity", {})
        lines.append(
            f"| **SUM** | **{sum(c_vals):.2f}** | **{sum(h_vals):.2f}** | — | — | passed={p.get('passed', 0)}/{p.get('total', len(queries))} verified={p.get('verified', False)} |"
        )
    return "\n".join(lines) + "\n"


def check_parity_integrity(data: dict, scorecard_path: Path | None) -> None:
    queries = data["queries"]
    counts: dict[str, int] = {}
    for q in queries:
        p = q.get("parity")
        if p is None:
            raise SystemExit(f"ERROR: {q['id']} has null parity")
        counts[p] = counts.get(p, 0) + 1
    p_sum = data["summary"]["parity"]
    bd = p_sum["breakdown"]
    if sum(bd.values()) != p_sum["total"] or p_sum["total"] != len(queries):
        raise SystemExit(f"ERROR: parity breakdown {bd} does not sum to total {p_sum['total']}")
    for k, v in counts.items():
        if bd.get(k, 0) != v:
            raise SystemExit(f"ERROR: breakdown[{k}]={bd.get(k)} != observed {v}")
    if p_sum.get("verified") is True and (
        p_sum["total"] != 43
        or bd.get("UNVERIFIED", 0) != 0
        or bd.get("MISMATCH", 0) != 0
        or bd.get("ERROR", 0) != 0
    ):
        raise SystemExit(
            f"ERROR: parity.verified=true is invalid for total={p_sum['total']} breakdown={bd}"
        )
    if scorecard_path is not None:
        sc = scorecard_path.read_text()
        if "| None |" in sc or "parity: null" in sc:
            raise SystemExit(f"ERROR: {scorecard_path} still contains stale None / parity: null")
        expected_table = render_table(data).strip()
        if expected_table not in sc:
            # Find the exact first differing row for clear diagnostics.
            sc_lines = set(ln.strip() for ln in sc.splitlines())
            for exp_ln in expected_table.splitlines():
                if exp_ln.strip() not in sc_lines:
                    raise SystemExit(
                        f"ERROR: {scorecard_path} table mismatch; expected row:\n  {exp_ln}"
                    )
            raise SystemExit(
                f"ERROR: {scorecard_path} does not contain the exact rendered table block"
            )


def main() -> int:
    ap = argparse.ArgumentParser(description="Verify or render ClickBench 100M scorecard tables from JSON.")
    ap.add_argument("--json", type=Path, default=Path("benchmarks/clickbench/gcp_100m_c4a_standard_16.json"))
    ap.add_argument("--scorecard", type=Path, default=Path("benchmarks/clickbench/SCORECARD_100M_GCP.md"))
    ap.add_argument("--check", action="store_true", help="Verify JSON parity breakdown & full scorecard table match.")
    args = ap.parse_args()
    data = json.loads(args.json.read_text())
    if args.check:
        check_parity_integrity(data, args.scorecard if args.scorecard.exists() else None)
        print(f"OK: {args.json} ({len(data['queries'])} queries) matches {args.scorecard} full table verbatim.")
        return 0
    sys.stdout.write(render_table(data))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
