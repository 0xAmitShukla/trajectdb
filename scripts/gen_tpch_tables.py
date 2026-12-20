#!/usr/bin/env python3
"""Generate the per-query TPC-H comparison table from a committed results JSON.

The input is the JSON written by `benchmarks/tpch/check_tpch_parity.py` (or a file with the
same per-query layout). Every figure in the output comes from that file:

    python3 scripts/gen_tpch_tables.py --json benchmarks/tpch/gcp_sf10_n2d_standard_32.json

A query is invalid when its result parity failed, when it records a Q11 FRACTION other than
0.0001/SF, or when `--invalid QID:reason` names it (for files that do not record the
fraction). Invalid queries stay in the table, marked, and are left out of the counts, sums and
geometric means below it.

When the JSON carries per-query verdicts from the randomization test (`verdict.hot.verdict`,
`verdict.cold.verdict`), the table shows them and the summary counts wins, ties, losses and
unstable queries. Without verdicts, the summary only counts which engine was faster in that
single run and says that the counts are not significance-tested.

Standard library only.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from typing import Any


def fmt_ms(v: Any) -> str:
    return "n/a" if v is None else f"{float(v):.2f}"


def ratio(duck: Any, tdb: Any) -> float | None:
    """DuckDB time / TrajectDB time; above 1 means TrajectDB was faster."""
    if duck is None or tdb is None or float(tdb) <= 0:
        return None
    return float(duck) / float(tdb)


def fmt_ratio(r: float | None) -> str:
    return "n/a" if r is None else f"{r:.3f}x"


def geomean(vals: list[float]) -> float:
    return math.exp(sum(math.log(max(v, 0.001)) for v in vals) / len(vals)) if vals else 0.0


def q11_fraction_invalid(q: dict[str, Any], scale_factor: Any) -> bool:
    if "q11_fraction" not in q:
        return False
    try:
        return not math.isclose(float(q["q11_fraction"]), 0.0001 / float(scale_factor), rel_tol=1e-9)
    except (TypeError, ValueError, ZeroDivisionError):
        return True


def parse_invalid(specs: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for spec in specs:
        qid, sep, reason = spec.partition(":")
        if not sep or not qid.strip() or not reason.strip():
            raise ValueError(f"--invalid expects QID:reason, got {spec!r}")
        out[qid.strip()] = reason.strip()
    return out


def invalid_reason(
    q: dict[str, Any], tdb: dict[str, Any], scale_factor: Any, manual: dict[str, str]
) -> str | None:
    if q.get("id") in manual:
        return manual[q["id"]]
    if tdb.get("parity") not in (None, "PASS"):
        return "result parity FAIL"
    if q11_fraction_invalid(q, scale_factor):
        return f"Q11 FRACTION {q.get('q11_fraction')} is not 0.0001/SF"
    return None


def verdict_of(q: dict[str, Any], phase: str) -> str | None:
    v = q.get("verdict")
    if isinstance(v, dict) and isinstance(v.get(phase), dict):
        return v[phase].get("verdict")
    return None


def build_tables(
    report: dict[str, Any],
    trajectdb_key: str = "trajectdb",
    duckdb_key: str = "duckdb_2_0_1",
    manual_invalid: dict[str, str] | None = None,
) -> str:
    manual = manual_invalid or {}
    sf = report.get("scale_factor")
    lines = [
        "| Query | Rows | Parity | TrajectDB hot-min (ms) | DuckDB hot-min (ms) | Hot ratio | Hot verdict "
        "| TrajectDB cold (ms) | DuckDB cold (ms) | Cold ratio | Cold verdict |",
        "| --- | ---: | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | --- |",
    ]
    valid_hot_t: list[float] = []
    valid_hot_d: list[float] = []
    valid_cold_t: list[float] = []
    valid_cold_d: list[float] = []
    faster = {"hot": 0, "cold": 0}
    verdict_counts: dict[str, dict[str, int]] = {"hot": {}, "cold": {}}
    have_verdicts = False
    invalid_notes: list[str] = []
    total = 0
    for q in report.get("queries", []):
        total += 1
        tdb = q.get(trajectdb_key) or {}
        duck = q.get(duckdb_key) or {}
        reason = invalid_reason(q, tdb, sf, manual)
        cells = {}
        for phase, key in (("hot", "hot_min_ms"), ("cold", "cold_ms")):
            r = ratio(duck.get(key), tdb.get(key))
            v = verdict_of(q, phase)
            if v is not None:
                have_verdicts = True
            if reason is not None:
                shown = "invalid"
            elif v is not None:
                shown = v
            else:
                shown = "not tested"
            cells[phase] = (fmt_ms(tdb.get(key)), fmt_ms(duck.get(key)), fmt_ratio(r), shown)
            if reason is None:
                if r is not None and r > 1.0:
                    faster[phase] += 1
                if v is not None:
                    verdict_counts[phase][v] = verdict_counts[phase].get(v, 0) + 1
        if reason is None:
            for vals, src, key in (
                (valid_hot_t, tdb, "hot_min_ms"),
                (valid_hot_d, duck, "hot_min_ms"),
                (valid_cold_t, tdb, "cold_ms"),
                (valid_cold_d, duck, "cold_ms"),
            ):
                if src.get(key) is not None:
                    vals.append(float(src[key]))
        else:
            invalid_notes.append(f"{q.get('id')}: {reason}")
        hot, cold = cells["hot"], cells["cold"]
        lines.append(
            f"| {q.get('id')} | {q.get('row_count', 'n/a')} | {tdb.get('parity', 'n/a')} "
            f"| {hot[0]} | {hot[1]} | {hot[2]} | {hot[3]} "
            f"| {cold[0]} | {cold[1]} | {cold[2]} | {cold[3]} |"
        )
    valid = total - len(invalid_notes)
    lines.append("")
    if have_verdicts:
        for phase in ("hot", "cold"):
            c = verdict_counts[phase]
            lines.append(
                f"{phase.capitalize()}, {valid} valid queries: {c.get('win', 0)} significant wins, "
                f"{c.get('tie', 0)} ties, {c.get('loss', 0)} significant losses, "
                f"{c.get('unstable', 0)} unstable, {c.get('insufficient_samples', 0)} with too few samples."
            )
    else:
        lines.append(
            f"TrajectDB was faster on {faster['hot']} of {valid} valid queries by hot-min and on "
            f"{faster['cold']} of {valid} by cold time, in one run per engine. These counts are not "
            "significance-tested: a difference of a few percent can be run-to-run noise."
        )
    lines.append(
        f"Valid queries only: hot-min sum {sum(valid_hot_t) / 1000.0:.3f} s TrajectDB vs "
        f"{sum(valid_hot_d) / 1000.0:.3f} s DuckDB (geometric mean {geomean(valid_hot_t):.2f} ms vs "
        f"{geomean(valid_hot_d):.2f} ms); cold sum {sum(valid_cold_t) / 1000.0:.2f} s vs "
        f"{sum(valid_cold_d) / 1000.0:.2f} s."
    )
    for note in invalid_notes:
        lines.append(f"Invalid and left out of the counts and sums: {note}.")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--json", type=Path, required=True, help="TPC-H results JSON")
    ap.add_argument("--trajectdb-key", default="trajectdb", help="Per-query key of the TrajectDB timings")
    ap.add_argument("--duckdb-key", default="duckdb_2_0_1", help="Per-query key of the DuckDB timings")
    ap.add_argument(
        "--invalid",
        action="append",
        default=[],
        metavar="QID:REASON",
        help="Mark a query invalid with a reason (repeatable)",
    )
    ap.add_argument("--out", type=Path, default=None, help="Write the tables here instead of stdout")
    args = ap.parse_args(argv)
    try:
        manual = parse_invalid(args.invalid)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    report = json.loads(args.json.read_text(encoding="utf-8"))
    text = build_tables(report, args.trajectdb_key, args.duckdb_key, manual)
    if args.out:
        args.out.write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
