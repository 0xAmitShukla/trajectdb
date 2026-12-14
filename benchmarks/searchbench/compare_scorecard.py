#!/usr/bin/env python3
"""Honest SearchBench Scorecard & hippo-20261105 Reference Comparator.

Reads one or more TrajectDB SearchBench JSON reports alongside upstream
`hippo-20261105` 1B S3 results (`datadog-byoc`, `clickhouse-pr17`, `opensearch`,
`duckdb-parquet`, plus `s3_requests.json`) and prints a transparent Markdown
scorecard with explicit scale, storage backend, segment count, and cache-state labels.

NEVER mixes cached and uncached timings; NEVER extrapolates local 1M/10M numbers
as if they were 1B S3 numbers.
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
from pathlib import Path
from typing import Any

BASE = Path(__file__).resolve().parent
DEFAULT_HIPPO = BASE / "upstream/runs/hippo-20261105"

HIPPO_ENGINES = [
    (
        "Datadog BYOC 0.1.36",
        "datadog-byoc/results/datadog-byoc_s3-cloudprem0136-ingestapi-c30-64s-public_otel_logs_1b.json",
        "otel_logs_1b/Datadog BYOC (s3-cloudprem0136-ingestapi-c30-64s-public)",
        "1B · S3 (us-east-1) · 64 splits · 42.1 GiB",
        "Cold: restart+drop; Hot: S3 re-read (footer cache only)",
    ),
    (
        "ClickHouse 26.10",
        "clickhouse-pr17/results/clickhouse_s3-cap1p7g-61p-public_otel_logs_1b.json",
        "otel_logs_1b/ClickHouse (s3-cap1p7g-61p-public)",
        "1B · S3 (us-east-1) · 61 parts · 58.1 GiB",
        "Cold: restart+drop; Hot: S3 re-read (mark/hdr cache only)",
    ),
    (
        "OpenSearch 3.8",
        "opensearch/results/opensearch_s3-16x1-leandesc-median3_otel_logs_1b.json",
        "otel_logs_1b/OpenSearch (s3-16x1-leandesc-median3)",
        "1B · S3 (us-east-1) · 16 shards · 80.0 GiB",
        "Cold: S3 snapshot; Hot: LOCAL file cache (0 S3 GETs!)",
    ),
    (
        "DuckDB 2.0",
        "duckdb-parquet/results/duckdb-parquet_d1b-s3-sorted_otel_logs_1b.json",
        "otel_logs_1b/DuckDB-Parquet (d1b-s3-sorted)",
        "1B · S3 (us-east-1) · sorted Parquet · 24.7 GiB",
        "Cold/Hot: S3 re-read (no data cache, footer cached)",
    ),
]


def is_valid_hippo_entry(entry: Any) -> bool:
    return (
        isinstance(entry, list)
        and len(entry) >= 1
        and isinstance(entry[0], (int, float))
        and entry[0] is not None
        and entry[0] > 0
    )


def gmean(vals: list[float]) -> float | None:
    pos = [v for v in vals if v is not None and v > 0]
    if not pos:
        return None
    return math.exp(sum(math.log(v) for v in pos) / len(pos))


def fmt_ms(v: float | None, width: int = 0) -> str:
    if v is None:
        return "N/A".rjust(width)
    s = f"{v:.2f}" if v < 100 else f"{v:.1f}"
    return s.rjust(width)


def fmt_gib(b: int | float) -> str:
    return f"{b / (1024 ** 3):.2f} GiB"


def extract_trajectdb_times(report: dict[str, Any]) -> tuple[dict[str, float], dict[str, float | None], dict[str, Any]]:
    """Return (cold_ms_by_qid, hot_ms_by_qid, audit_meta)."""
    cfg = report.get("benchmark_config")
    results = report["results"]
    cold_map: dict[str, float] = {}
    hot_map: dict[str, float | None] = {}

    # Detect legacy cached Tries 2-3 (where benchmark_config is absent and tries >= 2)
    has_cfg = isinstance(cfg, dict)
    qcache_disabled = bool(cfg.get("query_cache_disabled", False)) if has_cfg else False
    qcache_hits = cfg.get("query_cache_hits_observed") if has_cfg else None
    cold_mode = cfg.get("cold_restart_mode", "none") if has_cfg else "none (legacy single-process)"
    os_dropped = bool(cfg.get("os_page_cache_dropped", False)) if has_cfg else False

    t2_vals = []
    for qid, ent in results.items():
        ts = ent.get("timings_ms") or []
        c = ent.get("cold_ms") if "cold_ms" in ent else (ts[0] if ts else None)
        if c is not None and c > 0:
            cold_map[qid] = float(c)
        if "hot_ms" in ent:
            h = ent["hot_ms"]
        elif len(ts) >= 2:
            h = min(ts[1:])
        else:
            h = None
        if len(ts) >= 2:
            t2_vals.append(min(ts[1:]))
        # Never expose query-cache-contaminated tries 2-3 as honest "hot" execution without flagging!
        hot_map[qid] = float(h) if (h is not None and h > 0) else None

    suspected_qcache_hit = (not qcache_disabled) and bool(t2_vals) and (gmean(t2_vals) or 999) < 0.5
    layout = report.get("layout") or {}
    row_count = report.get("row_count")
    scale_str = f"{row_count:,} rows" if isinstance(row_count, int) else str(row_count)
    seg_str = f"{layout.get('num_segments', '?')} seg"
    stored_mib = report.get("stored_mib", "?")
    backend = report.get("storage_backend", "local_disk")

    if qcache_disabled:
        cache_label = (
            f"cold={cold_mode} (os_drop={os_dropped}); "
            f"hot=uncached (query_cache_hits={qcache_hits})"
        )
    elif suspected_qcache_hit:
        cache_label = (
            "WARNING: single-process warm; Tries 2-3 HIT HTTP query_cache (~0.25 ms) — NOT uncached hot!"
        )
    else:
        cache_label = "single-process Try 1 only (in-process caches warm across queries)"

    summary = report.get("summary", {})
    exact_match = int(summary.get("EXACT_MATCH", 0))
    # Partial-oracle passes (top-5 rows only / row count only) are reported separately, never as exact.
    top5_match = int(summary.get("TOP5_MATCH", 0))
    rowcount_only = int(summary.get("ROWCOUNT_ONLY", 0))
    unverified = int(summary["NO_ORACLE"]) if "NO_ORACLE" in summary else 0
    succeeded = exact_match + top5_match + rowcount_only + int(summary.get("OK", 0))
    audit = {
        "scale": f"{scale_str} · {backend} · {seg_str} · {stored_mib} MiB",
        "cache_label": cache_label,
        "qcache_disabled": qcache_disabled,
        "qcache_hits": qcache_hits,
        "suspected_qcache_hit": suspected_qcache_hit,
        "cold_mode": cold_mode,
        "exact_match": exact_match,
        "top5_match": top5_match,
        "rowcount_only": rowcount_only,
        "succeeded": succeeded,
        "unverified": unverified,
        "total_queries": len(results),
    }
    return cold_map, hot_map, audit


def load_hippo(hippo_dir: Path) -> tuple[list[dict[str, Any]], list[int]]:
    s3_all = json.loads((hippo_dir / "s3_requests.json").read_text(encoding="utf-8"))
    loaded = []
    for name, rel_path, s3_key, scale_desc, cache_desc in HIPPO_ENGINES:
        raw = json.loads((hippo_dir / rel_path).read_text(encoding="utf-8"))
        res = raw["result"]
        s3_q = s3_all.get(s3_key, {}).get("queries", {})
        cold_ms: dict[str, float] = {}
        hot_ms: dict[str, float] = {}
        cold_gets: dict[str, int] = {}
        cold_bytes: dict[str, int] = {}
        hot_gets: dict[str, int] = {}
        hot_bytes: dict[str, int] = {}
        for idx, entry in enumerate(res):
            qid = f"Q{idx + 1:02d}"
            if is_valid_hippo_entry(entry):
                cold_ms[qid] = float(entry[0]) * 1000.0
                if len(entry) >= 3 and entry[1] and entry[2]:
                    h_idx = 1 if entry[1] <= entry[2] else 2
                    hot_ms[qid] = float(entry[h_idx]) * 1000.0
                elif len(entry) >= 2 and entry[1]:
                    h_idx = 1
                    hot_ms[qid] = float(entry[1]) * 1000.0
                else:
                    h_idx = 0
                sq = s3_q.get(qid)
                if sq and len(sq) >= 1 and sq[0]:
                    cold_gets[qid] = int(sq[0][0] or 0)
                    cold_bytes[qid] = int(sq[0][1] or 0)
                if sq and h_idx > 0 and len(sq) > h_idx and sq[h_idx]:
                    hot_gets[qid] = int(sq[h_idx][0] or 0)
                    hot_bytes[qid] = int(sq[h_idx][1] or 0)
        loaded.append(
            {
                "name": name,
                "scale": scale_desc,
                "cache": cache_desc,
                "cold_ms": cold_ms,
                "hot_ms": hot_ms,
                "cold_gets": cold_gets,
                "cold_bytes": cold_bytes,
                "hot_gets": hot_gets,
                "hot_bytes": hot_bytes,
                "supported": len(cold_ms),
            }
        )

    shared_idxs = [
        i
        for i in range(92)
        if all(f"Q{i + 1:02d}" in eng["cold_ms"] for eng in loaded)
    ]
    return loaded, shared_idxs


def build_report(tdb_paths: list[Path], hippo_dir: Path, top_slowest: int, per_query: bool) -> str:
    hippo_engines, shared_idxs = load_hippo(hippo_dir)
    shared_qids = [f"Q{i + 1:02d}" for i in shared_idxs]
    all_qids = [f"Q{i + 1:02d}" for i in range(92)]

    tdb_runs = []
    for p in tdb_paths:
        rep = json.loads(p.read_text(encoding="utf-8"))
        c_map, h_map, audit = extract_trajectdb_times(rep)
        tdb_runs.append(
            {
                "label": p.stem,
                "path": str(p),
                "report": rep,
                "cold_ms": c_map,
                "hot_ms": h_map,
                "audit": audit,
            }
        )

    lines: list[str] = []
    lines.append("# SearchBench Honest Scorecard: TrajectDB (Local) vs hippo-20261105 (1B S3 Reference)")
    lines.append("")
    lines.append(
        "> **Scale & Methodology Notice (No Apple-to-Orange Extrapolation):** "
        "TrajectDB measurements below are **local disk** runs at **1M (or 10M) rows** on macOS "
        "(kernel page cache not dropped unless explicitly noted). "
        "The `hippo-20261105` columns are published **1,000,000,000-row (1B) S3 (`us-east-1`)** runs on `m8gd.4xlarge` "
        "(16 vCPU ARM64, 64 GiB RAM, 61–64 segments / 16 shards, restart + OS page-cache drop before every query). "
        "Local 1M/10M latencies are shown alongside 1B S3 references solely to track TrajectDB's optimization progress "
        "and highlight architectural bottlenecks — **never** as direct 1:1 1B S3 latency claims."
    )
    lines.append("")
    lines.append(f"- **Exact 57-shared `hippo-20261105` Query IDs:** `{', '.join(shared_qids)}`")
    lines.append("")

    # 1. Run Summary & Cache Audit Table
    lines.append("## 1. Run Summary, Scale, Cache State & S3 I/O")
    lines.append("")
    lines.append(
        "| Engine / Run | Scale & Layout | Cache / Restart State | Supported | "
        "57-Shared Cold gm | 57-Shared Hot gm | All-Supported Cold gm | Cold S3 GETs / GiB (57) | Hot S3 GETs / GiB (57) |"
    )
    lines.append("|---|---|---|---:|---:|---:|---:|---:|---:|")

    for run in tdb_runs:
        a = run["audit"]
        c57 = gmean([run["cold_ms"][q] for q in shared_qids if q in run["cold_ms"]])
        h57_raw = [run["hot_ms"][q] for q in shared_qids if run["hot_ms"].get(q) is not None]
        h57 = gmean(h57_raw) if len(h57_raw) == len(shared_qids) else None
        c92 = gmean([run["cold_ms"][q] for q in all_qids if q in run["cold_ms"]])
        hot_str = (
            f"{fmt_ms(h57)} ms (CACHED!)"
            if (h57 is not None and a["suspected_qcache_hit"])
            else (f"{fmt_ms(h57)} ms" if h57 is not None else "N/A")
        )
        partial_parts = []
        if a["top5_match"] > 0:
            partial_parts.append(f"{a['top5_match']} top-5 rows only")
        if a["rowcount_only"] > 0:
            partial_parts.append(f"{a['rowcount_only']} row count only")
        partial_str = f" + {', '.join(partial_parts)}" if partial_parts else ""
        if a["exact_match"] > 0:
            supp_str = (
                f"{a['exact_match']}/{a['total_queries']} exact{partial_str}"
                if a["unverified"] == 0
                else f"{a['exact_match']}/{a['total_queries']} exact{partial_str} ({a['unverified']} unverified)"
            )
        elif a["succeeded"] > 0:
            supp_str = (
                f"{a['succeeded']}/{a['total_queries']} ok"
                if a["unverified"] == 0
                else f"{a['succeeded']}/{a['total_queries']} ok ({a['unverified']} unverified)"
            )
        elif a["unverified"] > 0:
            supp_str = f"0/{a['total_queries']} verified ({a['unverified']} unverified)"
        else:
            supp_str = f"0/{a['total_queries']} ok"
        lines.append(
            f"| **TrajectDB `{run['label']}`** | {a['scale']} | {a['cache_label']} | "
            f"{supp_str} | **{fmt_ms(c57)} ms** | {hot_str} | "
            f"**{fmt_ms(c92)} ms** | local disk | local disk |"
        )

    for eng in hippo_engines:
        c57 = gmean([eng["cold_ms"][q] for q in shared_qids])
        h57 = gmean([eng["hot_ms"][q] for q in shared_qids])
        call = gmean(list(eng["cold_ms"].values()))
        cg = sum(eng["cold_gets"].get(q, 0) for q in shared_qids)
        cb = sum(eng["cold_bytes"].get(q, 0) for q in shared_qids)
        hg = sum(eng["hot_gets"].get(q, 0) for q in shared_qids)
        hb = sum(eng["hot_bytes"].get(q, 0) for q in shared_qids)
        hot_note = " *" if eng["name"].startswith("OpenSearch") else ""
        lines.append(
            f"| {eng['name']} | {eng['scale']} | {eng['cache']} | {eng['supported']}/92 | "
            f"{fmt_ms(c57)} ms | {fmt_ms(h57)} ms{hot_note} | {fmt_ms(call)} ms | "
            f"{cg:,} / {fmt_gib(cb)} | {hg:,} / {fmt_gib(hb)} |"
        )
    lines.append("")
    lines.append(
        "*Note on hippo-20261105 Hot Geomean:* Computed from `min(try2, try3)` of the published per-try medians "
        "(`hippo-20261105/README.md` notes this differs by ~2% from the median of per-round `min(try2, try3)` — e.g. "
        "Datadog BYOC `344.4 ms` here vs `338 ms` in README, ClickHouse `904.1 ms` vs `894 ms`). "
        "OpenSearch `*` hot tries read its local 8 MiB file cache (`0` S3 GETs), so only its cold try is S3-comparable."
    )
    lines.append("")

    # 2. Per-Group Breakdown Table (Cold & Hot)
    groups = [
        ("57 Shared (all 4 hippo engines)", shared_qids),
        ("All 92 queries", all_qids),
        ("Q01–Q32 Count (28 shared)", [q for q in all_qids[0:32] if q in shared_qids]),
        ("Q01–Q32 Count (all 32)", all_qids[0:32]),
        ("Q33–Q53 Top-K BM25 (21)", all_qids[32:53]),
        ("Q54–Q67 Group-By (13 shared)", [q for q in all_qids[53:67] if q in shared_qids]),
        ("Q54–Q67 Group-By (all 14)", all_qids[53:67]),
        ("Q68–Q75 Recent ORDERED (8)", all_qids[67:75]),
        ("Q76–Q83 Recent UNORDERED (8)", all_qids[75:83]),
        ("Q84–Q92 Self-Join (9)", all_qids[83:92]),
    ]

    lines.append("## 2. Per-Group Geomean (ms) — Cold & Uncached Hot")
    lines.append("")
    hdr = ["Query Group"]
    for run in tdb_runs:
        hdr.append(f"`{run['label']}` Cold")
        if run["audit"]["qcache_disabled"] and any(v is not None for v in run["hot_ms"].values()):
            hdr.append(f"`{run['label']}` Hot (uncached)")
    for eng in hippo_engines:
        short = eng["name"].split()[0]
        hdr.append(f"{short} 1B S3 Cold")
        hdr.append(f"{short} 1B S3 Hot")
    lines.append("| " + " | ".join(hdr) + " |")
    lines.append("|" + "|".join(["---"] + ["---:"] * (len(hdr) - 1)) + "|")

    for gname, qids in groups:
        row = [gname]
        for run in tdb_runs:
            cvals = [run["cold_ms"][q] for q in qids if q in run["cold_ms"]]
            row.append(f"{fmt_ms(gmean(cvals))} ms")
            if run["audit"]["qcache_disabled"] and any(v is not None for v in run["hot_ms"].values()):
                hvals = [run["hot_ms"][q] for q in qids if run["hot_ms"].get(q) is not None]
                row.append(f"{fmt_ms(gmean(hvals))} ms")
        for eng in hippo_engines:
            cvals = [eng["cold_ms"][q] for q in qids if q in eng["cold_ms"]]
            hvals = [eng["hot_ms"][q] for q in qids if q in eng["hot_ms"]]
            if not cvals:
                row.append("N/A")
                row.append("N/A")
            elif len(cvals) < len(qids):
                row.append(f"{fmt_ms(gmean(cvals))} ({len(cvals)}/{len(qids)})")
                row.append(f"{fmt_ms(gmean(hvals))} ({len(hvals)}/{len(qids)})")
            else:
                row.append(f"{fmt_ms(gmean(cvals))} ms")
                row.append(f"{fmt_ms(gmean(hvals))} ms")
        lines.append("| " + " | ".join(row) + " |")
    lines.append("")

    # 2b. Per-Group S3 GETs & GiB Read (hippo-20261105 1B S3 Reference)
    lines.append("## 2b. hippo-20261105 1B S3 Reference — Cold S3 GETs & Bytes Read by Group")
    lines.append("")
    lines.append(
        "| Query Group | Datadog BYOC (64 splits) | ClickHouse (61 parts) | OpenSearch (16 shards) | DuckDB (sorted Parquet) |"
    )
    lines.append("|---|---:|---:|---:|---:|")
    for gname, qids in groups:
        row = [gname]
        for eng in hippo_engines:
            present = [q for q in qids if q in eng["cold_ms"]]
            if not present:
                row.append("N/A")
                continue
            cg = sum(eng["cold_gets"].get(q, 0) for q in present)
            cb = sum(eng["cold_bytes"].get(q, 0) for q in present)
            suffix = f" ({len(present)}/{len(qids)})" if len(present) < len(qids) else ""
            row.append(f"{cg:,} / {fmt_gib(cb)}{suffix}")
        lines.append("| " + " | ".join(row) + " |")
    lines.append("")

    # 3. Primary TrajectDB Run Deep-Dive: Slowest Queries + Q68-Q75 + Q84-Q92
    primary = tdb_runs[-1]
    lines.append(f"## 3. Bottleneck Breakdown for `{primary['label']}`")
    lines.append("")
    for grp_title, grp_qids in [
        ("Q68–Q75 Recent ORDERED (`ORDER BY Timestamp DESC LIMIT 100`)", all_qids[67:75]),
        ("Q84–Q92 TraceId Self-Join (`COUNT(DISTINCT a.TraceId)`)", all_qids[83:92]),
    ]:
        c_list = [primary["cold_ms"][q] for q in grp_qids if q in primary["cold_ms"]]
        h_list = [primary["hot_ms"][q] for q in grp_qids if primary["hot_ms"].get(q) is not None]
        lines.append(
            f"### {grp_title}\n"
            f"- Cold: geomean={fmt_ms(gmean(c_list))} ms | median={fmt_ms(statistics.median(c_list))} ms | "
            f"mean={fmt_ms(sum(c_list)/len(c_list))} ms | max={fmt_ms(max(c_list))} ms"
        )
        if h_list and primary["audit"]["qcache_disabled"]:
            lines.append(
                f"- Hot (uncached): geomean={fmt_ms(gmean(h_list))} ms | median={fmt_ms(statistics.median(h_list))} ms | "
                f"mean={fmt_ms(sum(h_list)/len(h_list))} ms | max={fmt_ms(max(h_list))} ms"
            )
        lines.append("")
        lines.append("| QID | Filter | Detail | Cold (ms) | Hot Uncached (ms) |")
        lines.append("|---|---|---|---:|---:|")
        for q in sorted(grp_qids, key=lambda x: -primary["cold_ms"].get(x, 0.0)):
            ent = primary["report"]["results"][q]
            hval = primary["hot_ms"].get(q) if primary["audit"]["qcache_disabled"] else None
            lines.append(
                f"| {q} | `{ent['filter']}` | {ent['detail']} | {fmt_ms(primary['cold_ms'].get(q))} | {fmt_ms(hval)} |"
            )
        lines.append("")

    # Top-N slowest overall
    ranked = sorted(all_qids, key=lambda q: -primary["cold_ms"].get(q, 0.0))[:top_slowest]
    lines.append(f"### Top {top_slowest} Slowest Queries Overall (`{primary['label']}` Cold)")
    lines.append("")
    lines.append("| Rank | QID | Task | Filter | Detail | Cold (ms) | Hot Uncached (ms) |")
    lines.append("|---:|---|---|---|---|---:|---:|")
    for idx, q in enumerate(ranked, 1):
        ent = primary["report"]["results"][q]
        hval = primary["hot_ms"].get(q) if primary["audit"]["qcache_disabled"] else None
        lines.append(
            f"| {idx} | {q} | {ent['task']} | `{ent['filter']}` | {ent['detail']} | "
            f"{fmt_ms(primary['cold_ms'].get(q))} | {fmt_ms(hval)} |"
        )
    lines.append("")

    if per_query:
        lines.append("## 4. Full Q01–Q92 Per-Query Breakdown")
        lines.append("")
        lines.append("| QID | Shared57 | Task | Filter | TrajectDB Cold (ms) | TrajectDB Hot (ms) | DD 1B Cold (ms) | CH 1B Cold (ms) |")
        lines.append("|---|:---:|---|---|---:|---:|---:|---:|")
        dd_eng, ch_eng = hippo_engines[0], hippo_engines[1]
        for q in all_qids:
            ent = primary["report"]["results"][q]
            s57 = "Y" if q in shared_qids else ""
            hval = primary["hot_ms"].get(q) if primary["audit"]["qcache_disabled"] else None
            lines.append(
                f"| {q} | {s57} | {ent['task']} | `{ent['filter']}` | "
                f"{fmt_ms(primary['cold_ms'].get(q))} | {fmt_ms(hval)} | "
                f"{fmt_ms(dd_eng['cold_ms'].get(q))} | {fmt_ms(ch_eng['cold_ms'].get(q))} |"
            )
        lines.append("")

    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description="Compare TrajectDB SearchBench JSON report(s) vs hippo-20261105")
    ap.add_argument(
        "reports",
        nargs="*",
        type=Path,
        help="TrajectDB JSON report file(s) to compare (last one is primary for bottleneck breakdown)",
    )
    ap.add_argument("--hippo-dir", type=Path, default=DEFAULT_HIPPO)
    ap.add_argument("--top-slowest", type=int, default=15)
    ap.add_argument("--per-query", action="store_true")
    ap.add_argument("--out-md", type=Path, default=None)
    args = ap.parse_args()

    tdb_paths = args.reports
    if not tdb_paths:
        default_uncached = BASE / "m2_ctidx_trajectdb_1m_uncached.json"
        if default_uncached.exists():
            tdb_paths = [BASE / "m1_m3_trajectdb_1m.json", default_uncached]
        else:
            tdb_paths = [BASE / "m1_m3_trajectdb_1m.json", BASE / "m2_ctidx_trajectdb_1m.json"]

    md = build_report(tdb_paths, args.hippo_dir, args.top_slowest, args.per_query)
    if args.out_md:
        args.out_md.write_text(md + "\n", encoding="utf-8")
        print(f"Wrote scorecard to {args.out_md}")
    print(md)


if __name__ == "__main__":
    main()
