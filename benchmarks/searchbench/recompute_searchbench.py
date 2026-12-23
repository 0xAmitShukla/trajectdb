#!/usr/bin/env python3
"""Recompute SearchBench 1B figures from a committed runner JSON.

Reads a report written by `examples/searchbench_1b_gcs.rs bench-gcs` and recomputes, from the
per-round values it stores:

- each query's cold time (median over rounds of the first try) and hot time (the smallest of
  the per-try medians after the first try), as the runner computes them;
- the 57-shared and all-query geomeans;
- each query's true cold time, when the report stores one `rounds[]` entry per round: the
  median over rounds of that round's metadata mount time plus the first try that ran on that
  mount. Reports without `rounds[]` (the V1, V2 and V3 runs) recorded one median mount time
  per query, not one per round, so no true cold time can be recomputed from them: a median
  mount time plus a median first try is an unpaired sum that no round measured;
- cold and hot geomeans for each query group of the scorecard's per-group table (the same
  slices of Q01-Q92 as `compare_scorecard.build_report`);
- per-query win counts, both geomeans and the speedup (reference geomean / TrajectDB geomean)
  against each published hippo-20261105 reference, over the 57-shared set, over that
  engine's supported set, and over each query group restricted to that engine's supported
  queries.

The reference numbers are published AWS m8gd.4xlarge + S3 runs, not runs on the same VM. A
count against them only says which of two single figures is smaller: no noise threshold or
significance can be computed against one published figure. Counts that use `cold_ms` exclude
the per-query metadata mount. The 1B per-query statuses are NO_ORACLE: the results were
self-checked only, with no independent oracle.

With `--check` the script exits 1 when a stored figure differs from its recomputed value by
more than one unit in the stored second decimal. Run from the repository root:

    python3 benchmarks/searchbench/recompute_searchbench.py \\
        benchmarks/searchbench/gcp_1b_gcs_v3_c4a_standard_16.json --check
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
from pathlib import Path
from typing import Any

BASE = Path(__file__).resolve().parent
if str(BASE) not in sys.path:
    sys.path.insert(0, str(BASE))

from compare_scorecard import DEFAULT_HIPPO, load_hippo  # noqa: E402

# Stored figures are rounded to two decimals, so a recomputed value may differ by one unit there.
TOLERANCE_MS = 0.01 + 1e-9

REFERENCE_LABEL = (
    "Published reference (hippo-20261105, AWS m8gd.4xlarge + S3, different cloud and hardware). "
    "Not a same-VM comparison; no significance test is possible against one published figure."
)

NO_PAIRED_MOUNT = (
    "This report has no per-round mount values (rounds[]). It stores one median mount time per "
    "query, not one per round, so no true cold time (each mount paired with the first try that "
    "ran on it) can be recomputed from it."
)


def round2(v: float | None) -> float | None:
    """Round half away from zero to two decimals, as the runner's `round2` does."""
    if v is None:
        return None
    return math.copysign(math.floor(abs(v) * 100.0 + 0.5), v) / 100.0


def geomean(vals: list[float | None]) -> float | None:
    """Geometric mean of the positive values, as the runner's `geomean_f64` computes it."""
    pos = [v for v in vals if v is not None and v > 0]
    if not pos:
        return None
    return math.exp(sum(math.log(v) for v in pos) / len(pos))


def cold_hot_from_rounds(rounds_timings_ms: list[list[float]]) -> tuple[float | None, float | None]:
    """(cold, hot) from per-round try timings: per-try medians over rounds, cold is the first
    one and hot the smallest of the rest."""
    max_t = max((len(r) for r in rounds_timings_ms), default=0)
    meds = []
    for ti in range(max_t):
        vals = [r[ti] for r in rounds_timings_ms if len(r) > ti]
        if vals:
            meds.append(statistics.median(vals))
    cold = meds[0] if meds else None
    hot = min(meds[1:]) if len(meds) >= 2 else None
    return cold, hot


def paired_true_cold(rounds: list[dict[str, float]]) -> float | None:
    """Median over rounds of `mount_ms + try0_ms`. Each round's mount is paired with the first
    try that ran on that mount, never with another round's try."""
    sums = [float(r["mount_ms"]) + float(r["try0_ms"]) for r in rounds]
    return statistics.median(sums) if sums else None


def _compare(drift: list[str], where: str, stored: Any, recomputed: float | None) -> None:
    if stored is None and recomputed is None:
        return
    if stored is None or recomputed is None:
        drift.append(f"{where}: stored {stored!r}, recomputed {recomputed!r}")
        return
    if abs(float(stored) - recomputed) > TOLERANCE_MS:
        drift.append(f"{where}: stored {stored!r}, recomputed {round(recomputed, 4)!r}")


def recompute_figures(report: dict[str, Any]) -> dict[str, Any]:
    """Recompute per-query times and geomeans from the report's own per-round values."""
    results = report["results"]
    drift: list[str] = []
    unverifiable: list[str] = []
    paired = bool(results) and all("rounds" in ent for ent in results.values())
    per_query: dict[str, dict[str, Any]] = {}
    for qid in sorted(results):
        ent = results[qid]
        cold, hot = cold_hot_from_rounds(ent.get("rounds_timings_ms") or [])
        _compare(drift, f"results.{qid}.cold_ms", ent.get("cold_ms"), cold)
        _compare(drift, f"results.{qid}.hot_ms", ent.get("hot_ms"), hot)
        true_cold = None
        if paired:
            rounds = ent["rounds"]
            true_cold = paired_true_cold(rounds)
            _compare(drift, f"results.{qid}.true_cold_ms", ent.get("true_cold_ms"), true_cold)
            try0s = [r[0] for r in (ent.get("rounds_timings_ms") or []) if r]
            if [float(r["try0_ms"]) for r in rounds] != [float(t) for t in try0s]:
                drift.append(f"results.{qid}.rounds: try0_ms values differ from rounds_timings_ms")
        elif "cold_incl_mount_ms" in ent:
            unverifiable.append(f"results.{qid}.cold_incl_mount_ms")
        # Geomeans and win counts use the recomputed values, rounded as the runner stores them,
        # so a changed stored figure cannot carry into them.
        per_query[qid] = {
            "shared_57": bool(ent.get("shared_57")),
            "cold_ms": round2(cold),
            "hot_ms": round2(hot),
            "true_cold_ms": round2(true_cold),
        }

    shared = [q for q, v in per_query.items() if v["shared_57"]]
    every = list(per_query)
    gm: dict[str, float | None] = {
        "shared_57_cold": geomean([per_query[q]["cold_ms"] for q in shared]),
        "shared_57_hot": geomean([per_query[q]["hot_ms"] for q in shared]),
        "all_cold": geomean([per_query[q]["cold_ms"] for q in every]),
        "all_hot": geomean([per_query[q]["hot_ms"] for q in every]),
    }
    if paired:
        gm["shared_57_true_cold"] = geomean([per_query[q]["true_cold_ms"] for q in shared])
        gm["all_true_cold"] = geomean([per_query[q]["true_cold_ms"] for q in every])
    stored_gm = report.get("geomean_ms") or {}
    for key, val in gm.items():
        _compare(drift, f"geomean_ms.{key}", stored_gm.get(key), val)
    for key in sorted(stored_gm):
        if key not in gm:
            unverifiable.append(f"geomean_ms.{key}")

    true_cold_info: dict[str, Any] = {"available": paired}
    if not paired:
        true_cold_info["reason"] = NO_PAIRED_MOUNT
    return {
        "per_query": per_query,
        "geomean_ms": {k: (round(v, 2) if v is not None else None) for k, v in gm.items()},
        "true_cold": true_cold_info,
        "drift": drift,
        "unverifiable": unverifiable,
    }


def _wins(
    per_query: dict[str, dict[str, Any]],
    ref_ms: dict[str, float],
    key: str,
    qids: list[str],
) -> dict[str, Any]:
    wins, ties, losses = [], [], []
    for q in qids:
        ours = (per_query.get(q) or {}).get(key)
        theirs = ref_ms.get(q)
        if ours is None or theirs is None:
            continue
        if ours < theirs:
            wins.append(q)
        elif ours > theirs:
            losses.append(q)
        else:
            ties.append(q)
    return {
        "wins": len(wins),
        "compared": len(wins) + len(ties) + len(losses),
        "ties": ties,
        "losses": losses,
    }


def _round(v: float | None, digits: int) -> float | None:
    return round(v, digits) if v is not None else None


def _versus(
    per_query: dict[str, dict[str, Any]],
    ref_ms: dict[str, float],
    key: str,
    qids: list[str],
) -> dict[str, Any]:
    """Win counts over `qids`, plus the TrajectDB geomean over `qids`, the reference geomean
    over those of `qids` it has a figure for, and `speedup` = reference / TrajectDB (above 1
    means TrajectDB is faster)."""
    out = _wins(per_query, ref_ms, key, qids)
    ours = geomean([(per_query.get(q) or {}).get(key) for q in qids])
    theirs = geomean([ref_ms[q] for q in qids if q in ref_ms])
    out["geomean_ms"] = _round(ours, 2)
    out["reference_geomean_ms"] = _round(theirs, 2)
    out["speedup"] = round(theirs / ours, 4) if ours and theirs else None
    return out


def query_groups(shared: list[str]) -> list[tuple[str, list[str]]]:
    """The scorecard's query groups: the same slices of Q01-Q92 as the per-group table of
    `compare_scorecard.build_report`. `shared` is the 57-query set every reference supports."""
    every = [f"Q{i + 1:02d}" for i in range(92)]
    in_shared = set(shared)
    return [
        ("shared_57", sorted(shared)),
        ("all_92", every),
        ("count_shared", [q for q in every[0:32] if q in in_shared]),
        ("count_all", every[0:32]),
        ("bm25_all", every[32:53]),
        ("group_by_shared", [q for q in every[53:67] if q in in_shared]),
        ("group_by_all", every[53:67]),
        ("recent_ordered", every[67:75]),
        ("recent_unordered", every[75:83]),
        ("self_join", every[83:92]),
    ]


def group_geomeans(per_query: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """TrajectDB cold (excluding the per-query mount) and hot geomeans for every query group,
    from the recomputed per-query values."""
    shared = sorted(q for q, v in per_query.items() if v["shared_57"])
    out: dict[str, dict[str, Any]] = {}
    for name, qids in query_groups(shared):
        present = [q for q in qids if q in per_query]
        out[name] = {
            "queries": len(present),
            "cold_ms": _round(geomean([per_query[q]["cold_ms"] for q in present]), 2),
            "hot_ms": _round(geomean([per_query[q]["hot_ms"] for q in present]), 2),
        }
    return out


def reference_wins(
    per_query: dict[str, dict[str, Any]],
    paired: bool,
    hippo_dir: Path = DEFAULT_HIPPO,
) -> tuple[dict[str, Any], list[str]]:
    """Per-engine win counts, geomeans and speedups against the published references, over the
    57-shared set, over each engine's supported set and over each query group restricted to that
    engine's supported queries; and any mismatch between the report's `shared_57` flags and the
    references' shared query set."""
    engines, shared_idxs = load_hippo(hippo_dir)
    hippo_shared = sorted(f"Q{i + 1:02d}" for i in shared_idxs)
    drift: list[str] = []
    json_shared = sorted(q for q, v in per_query.items() if v["shared_57"])
    if json_shared != hippo_shared:
        drift.append("shared_57 flags differ from the published references' shared query set")
    out: dict[str, Any] = {}
    for eng in engines:
        supported = sorted(eng["cold_ms"])
        entry: dict[str, Any] = {"label": REFERENCE_LABEL, "supported": len(supported)}
        for label, ours_key, ref_key in (
            ("cold_excluding_mount", "cold_ms", "cold_ms"),
            ("hot", "hot_ms", "hot_ms"),
        ):
            entry[label] = {
                "shared_57": _versus(per_query, eng[ref_key], ours_key, hippo_shared),
                "supported": _versus(per_query, eng[ref_key], ours_key, supported),
            }
        groups: dict[str, Any] = {}
        for name, qids in query_groups(hippo_shared):
            in_supported = [q for q in qids if q in eng["cold_ms"]]
            if not in_supported:
                continue
            groups[name] = {
                "queries": len(in_supported),
                "cold_excluding_mount": _versus(per_query, eng["cold_ms"], "cold_ms", in_supported),
                "hot": _versus(per_query, eng["hot_ms"], "hot_ms", in_supported),
            }
        entry["groups"] = groups
        if paired:
            entry["true_cold"] = {
                "shared_57": _wins(per_query, eng["cold_ms"], "true_cold_ms", hippo_shared),
                "supported": _wins(per_query, eng["cold_ms"], "true_cold_ms", supported),
            }
        out[eng["name"]] = entry
    return out, drift


def recompute(report: dict[str, Any], hippo_dir: Path = DEFAULT_HIPPO) -> dict[str, Any]:
    figures = recompute_figures(report)
    wins, wins_drift = reference_wins(figures["per_query"], figures["true_cold"]["available"], hippo_dir)
    return {
        "geomean_ms": figures["geomean_ms"],
        "group_geomean_ms": group_geomeans(figures["per_query"]),
        "true_cold": figures["true_cold"],
        "published_reference_wins": wins,
        "drift": figures["drift"] + wins_drift,
        "unverifiable": figures["unverifiable"],
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Recompute SearchBench 1B figures from a runner JSON")
    ap.add_argument("report", type=Path, help="JSON written by searchbench_1b_gcs bench-gcs")
    ap.add_argument("--hippo-dir", type=Path, default=DEFAULT_HIPPO)
    ap.add_argument("--check", action="store_true", help="exit 1 when a stored figure drifts")
    args = ap.parse_args()
    report = json.loads(args.report.read_text(encoding="utf-8"))
    out = recompute(report, args.hippo_dir)
    print(json.dumps(out, indent=2, sort_keys=True))
    if args.check and out["drift"]:
        print(f"{len(out['drift'])} stored figure(s) differ from the recomputed values", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
