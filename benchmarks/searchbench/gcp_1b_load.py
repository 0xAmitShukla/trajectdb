#!/usr/bin/env python3
"""Parallel, Resumable 1B SearchBench GCS / ObjectStore Loader for TrajectDB.

Splits an upstream ClickHouse `otel_logs` Parquet file (e.g., 1B rows / 1,624 row groups)
into contiguous time-ordered segment slices (default 64 segments = ~15.625M rows/segment),
streams Arrow batches directly into `searchbench_1b_gcs build-seg --ndjson -` across parallel
worker processes, skips any segment whose `seg_{N:04d}.meta.json` already exists, and finishes
by invoking `searchbench_1b_gcs publish-manifest`.

All URIs, bucket paths, and temp directories are parameterized via CLI flags.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

COLUMNS = [
    "Timestamp",
    "TraceId",
    "SpanId",
    "TraceFlags",
    "SeverityText",
    "SeverityNumber",
    "ServiceName",
    "Body",
    "ResourceSchemaUrl",
    "ResourceAttributes",
    "ScopeSchemaUrl",
    "ScopeName",
    "ScopeVersion",
    "ScopeAttributes",
    "LogAttributes",
]

try:
    import orjson as _orjson  # type: ignore

    def _dumps_line(obj: dict[str, Any]) -> bytes:
        return _orjson.dumps(obj) + b"\n"

except ImportError:

    def _dumps_line(obj: dict[str, Any]) -> bytes:
        return (json.dumps(obj, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")


def _default_binary() -> Path:
    repo_root = Path(__file__).resolve().parents[2]
    return repo_root / "target" / "release" / "examples" / "searchbench_1b_gcs"


def _meta_is_complete(meta_path: Path) -> bool:
    if not meta_path.is_file():
        return False
    try:
        data = json.loads(meta_path.read_text(encoding="utf-8"))
        return bool(data.get("object_key")) and int(data.get("row_count", 0)) > 0
    except Exception:
        return False


def _stream_table_slice_to_stdin(
    tbl: Any,
    stdin_fh: Any,
    batch_rows: int,
    sec_cache: dict[int, str],
) -> int:
    n = tbl.num_rows
    if n <= 0:
        return 0
    utc = datetime.timezone.utc
    fromtimestamp = datetime.datetime.fromtimestamp
    dumps_line = _dumps_line

    buf = bytearray()
    flush_threshold = 4 * 1024 * 1024  # 4 MiB pipe write chunks

    for start in range(0, n, batch_rows):
        sub = tbl.slice(start, min(batch_rows, n - start))
        m = sub.num_rows
        ts_ns = sub["Timestamp"].cast("int64").to_pylist()
        trace_id = sub["TraceId"].to_pylist()
        span_id = sub["SpanId"].to_pylist()
        trace_flags = sub["TraceFlags"].to_pylist()
        sev_text = sub["SeverityText"].to_pylist()
        sev_num = sub["SeverityNumber"].to_pylist()
        svc_name = sub["ServiceName"].to_pylist()
        body = sub["Body"].to_pylist()
        res_url = sub["ResourceSchemaUrl"].to_pylist()
        res_attrs = sub["ResourceAttributes"].to_pylist()
        scope_url = sub["ScopeSchemaUrl"].to_pylist()
        scope_name = sub["ScopeName"].to_pylist()
        scope_ver = sub["ScopeVersion"].to_pylist()
        scope_attrs = sub["ScopeAttributes"].to_pylist()
        log_attrs = sub["LogAttributes"].to_pylist()

        for i in range(m):
            ns = ts_ns[i]
            sec, rem = divmod(ns, 1_000_000_000)
            sec_str = sec_cache.get(sec)
            if sec_str is None:
                sec_str = fromtimestamp(sec, tz=utc).strftime("%Y-%m-%d %H:%M:%S")
                if len(sec_cache) > 4096:
                    sec_cache.clear()
                sec_cache[sec] = sec_str

            ra = res_attrs[i]
            sa = scope_attrs[i]
            la = log_attrs[i]

            obj = {
                "Timestamp": f"{sec_str}.{rem:09d}",
                "TraceId": trace_id[i] or "",
                "SpanId": span_id[i] or "",
                "TraceFlags": int(trace_flags[i] or 0),
                "SeverityText": sev_text[i] or "",
                "SeverityNumber": int(sev_num[i] or 0),
                "ServiceName": svc_name[i] or "",
                "Body": body[i] or "",
                "ResourceSchemaUrl": res_url[i] or "",
                "ResourceAttributes": dict(ra) if ra else {},
                "ScopeSchemaUrl": scope_url[i] or "",
                "ScopeName": scope_name[i] or "",
                "ScopeVersion": scope_ver[i] or "",
                "ScopeAttributes": dict(sa) if sa else {},
                "LogAttributes": dict(la) if la else {},
            }
            buf.extend(dumps_line(obj))
            if len(buf) >= flush_threshold:
                stdin_fh.write(buf)
                buf.clear()

    if buf:
        stdin_fh.write(buf)
        buf.clear()
    return n


def _build_one_segment(task: dict[str, Any]) -> dict[str, Any]:
    import pyarrow.parquet as pq

    seg_id: int = task["seg_id"]
    parquet_path: str = task["parquet_path"]
    rg_start: int = task["rg_start"]
    rg_end: int = task["rg_end"]
    row_slice: tuple[int, int] | None = task["row_slice"]
    meta_path = Path(task["meta_path"])

    if _meta_is_complete(meta_path):
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        return {
            "seg_id": seg_id,
            "skipped": True,
            "rows": int(meta.get("row_count", 0)),
            "elapsed_s": 0.0,
        }

    t0 = time.perf_counter()
    if row_slice is None:
        # Fast native Rust Parquet reader path (zero Python/NDJSON pipe overhead, minimal RSS).
        cmd = [
            task["binary"],
            "build-seg",
            "--seg-id",
            str(seg_id),
            "--table",
            task["table"],
            "--parquet",
            parquet_path,
            "--rg-start",
            str(rg_start),
            "--rg-end",
            str(rg_end),
            "--object-store",
            task["object_store"],
            "--meta-out",
            str(meta_path),
            "--table-uuid",
            task["table_uuid"],
            "--chunk-rows",
            str(task["chunk_rows"]),
        ]
        if task.get("prefix"):
            cmd.extend(["--prefix", task["prefix"]])
        if task.get("tmp_dir"):
            cmd.extend(["--tmp-dir", task["tmp_dir"]])
        proc = subprocess.run(cmd, capture_output=True)
        stdout_txt = proc.stdout.decode("utf-8", errors="replace").strip()
        stderr_txt = proc.stderr.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            raise RuntimeError(
                f"build-seg {seg_id:04d} failed (rc={proc.returncode})\n"
                f"STDOUT:\n{stdout_txt}\nSTDERR:\n{stderr_txt}"
            )
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        elapsed_s = time.perf_counter() - t0
        return {
            "seg_id": seg_id,
            "skipped": False,
            "rows": int(meta.get("row_count", 0)),
            "elapsed_s": elapsed_s,
            "stdout": stdout_txt,
        }

    cmd = [
        task["binary"],
        "build-seg",
        "--seg-id",
        str(seg_id),
        "--table",
        task["table"],
        "--ndjson",
        "-",
        "--object-store",
        task["object_store"],
        "--meta-out",
        str(meta_path),
        "--table-uuid",
        task["table_uuid"],
        "--chunk-rows",
        str(task["chunk_rows"]),
    ]
    if task.get("prefix"):
        cmd.extend(["--prefix", task["prefix"]])
    if task.get("tmp_dir"):
        cmd.extend(["--tmp-dir", task["tmp_dir"]])

    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=4 * 1024 * 1024,
    )
    assert proc.stdin is not None

    pf = pq.ParquetFile(parquet_path)
    sec_cache: dict[int, str] = {}
    streamed_rows = 0
    batch_rows: int = task["batch_rows"]

    try:
        # Sub-row-group slicing fallback when `num_row_groups < num_segments`.
        want_start, want_end = row_slice
        cur_row = 0
        for rg in range(pf.num_row_groups):
            rg_rows = pf.metadata.row_group(rg).num_rows
            rg_lo = cur_row
            rg_hi = cur_row + rg_rows
            cur_row = rg_hi
            if rg_hi <= want_start:
                continue
            if rg_lo >= want_end:
                break
            tbl = pf.read_row_group(rg, columns=COLUMNS)
            s_off = max(0, want_start - rg_lo)
            e_off = min(rg_rows, want_end - rg_lo)
            sub = tbl.slice(s_off, e_off - s_off)
            streamed_rows += _stream_table_slice_to_stdin(sub, proc.stdin, batch_rows, sec_cache)
            del sub, tbl
        proc.stdin.flush()
    except BrokenPipeError:
        pass
    finally:
        try:
            proc.stdin.close()
        except Exception:
            pass
        proc.stdin = None

    stdout_bytes, stderr_bytes = proc.communicate()
    stdout_txt = stdout_bytes.decode("utf-8", errors="replace").strip()
    stderr_txt = stderr_bytes.decode("utf-8", errors="replace").strip()
    if proc.returncode != 0:
        raise RuntimeError(
            f"build-seg {seg_id:04d} failed (rc={proc.returncode})\n"
            f"STDOUT:\n{stdout_txt}\nSTDERR:\n{stderr_txt}"
        )

    elapsed_s = time.perf_counter() - t0
    return {
        "seg_id": seg_id,
        "skipped": False,
        "rows": streamed_rows,
        "elapsed_s": elapsed_s,
        "stdout": stdout_txt,
    }


def main() -> int:
    ap = argparse.ArgumentParser(
        description="Parallel, resumable 1B SearchBench GCS / ObjectStore loader for TrajectDB."
    )
    ap.add_argument(
        "--parquet",
        type=Path,
        default=Path("/var/tmp/part_000.parquet"),
        help="Input otel_logs Parquet file (default: /var/tmp/part_000.parquet)",
    )
    ap.add_argument(
        "--object-store",
        required=True,
        help="Target ObjectStore URI (e.g. gs://<bucket>/<prefix> or file:///path/to/store)",
    )
    ap.add_argument(
        "--meta-dir",
        type=Path,
        required=True,
        help="Directory to store per-segment seg_NNNN.meta.json files (resumable checkpoint dir)",
    )
    ap.add_argument(
        "--binary",
        type=Path,
        default=_default_binary(),
        help="Path to compiled searchbench_1b_gcs binary",
    )
    ap.add_argument("--table", default="otel_logs", help="Table name (default: otel_logs)")
    ap.add_argument(
        "--table-uuid",
        default="otel_logs_searchbench_1b",
        help="Deterministic table UUID shared across all parallel segment workers",
    )
    ap.add_argument(
        "--num-segments",
        type=int,
        default=64,
        help="Number of contiguous time-ordered segments to build (default: 64 = ~15.625M rows/seg for 1B)",
    )
    ap.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Parallel worker processes (default: 8, tuned to fit comfortably in 64 GiB RAM)",
    )
    ap.add_argument(
        "--chunk-rows",
        type=int,
        default=100_000,
        help="Rows per intermediate flush chunk inside build-seg (default: 100000)",
    )
    ap.add_argument(
        "--batch-rows",
        type=int,
        default=10_000,
        help="Rows per Python Arrow-to-NDJSON batch (default: 10000)",
    )
    ap.add_argument("--prefix", default=None, help="Optional extra object-store key prefix")
    ap.add_argument("--epoch", type=int, default=1, help="Remote manifest epoch (default: 1)")
    ap.add_argument(
        "--tmp-dir",
        type=Path,
        default=None,
        help="Optional scratch temp directory for build-seg local work dirs",
    )
    ap.add_argument(
        "--skip-publish",
        action="store_true",
        help="Skip final publish-manifest step after building segments",
    )
    args = ap.parse_args()

    if not args.parquet.is_file():
        print(f"ERROR: parquet file not found: {args.parquet}", file=sys.stderr)
        return 1
    if not args.binary.is_file():
        print(f"ERROR: searchbench_1b_gcs binary not found: {args.binary}", file=sys.stderr)
        return 1
    if args.num_segments < 1:
        print("ERROR: --num-segments must be >= 1", file=sys.stderr)
        return 1

    import pyarrow.parquet as pq

    args.meta_dir.mkdir(parents=True, exist_ok=True)
    if args.tmp_dir is not None:
        args.tmp_dir.mkdir(parents=True, exist_ok=True)

    pf = pq.ParquetFile(args.parquet)
    num_rgs = pf.num_row_groups
    total_rows = pf.metadata.num_rows
    num_segs = args.num_segments
    del pf

    print(
        f"=== TrajectDB Parallel SearchBench Loader ===\n"
        f"  parquet      : {args.parquet} ({total_rows:,} rows, {num_rgs} row groups)\n"
        f"  object_store : {args.object_store} (prefix={args.prefix or '<uri>'})\n"
        f"  table        : {args.table} (uuid={args.table_uuid})\n"
        f"  segments     : {num_segs} | workers={args.workers} | chunk_rows={args.chunk_rows}\n"
        f"  meta_dir     : {args.meta_dir}",
        flush=True,
    )

    tasks: list[dict[str, Any]] = []
    for s_idx in range(num_segs):
        seg_id = s_idx + 1
        meta_path = args.meta_dir / f"seg_{seg_id:04d}.meta.json"
        if num_rgs >= num_segs:
            rg_start = (s_idx * num_rgs) // num_segs
            rg_end = ((s_idx + 1) * num_rgs) // num_segs
            row_slice = None
        else:
            rg_start = 0
            rg_end = num_rgs
            r_start = (s_idx * total_rows) // num_segs
            r_end = ((s_idx + 1) * total_rows) // num_segs
            row_slice = (r_start, r_end)

        tasks.append(
            {
                "seg_id": seg_id,
                "parquet_path": str(args.parquet),
                "rg_start": rg_start,
                "rg_end": rg_end,
                "row_slice": row_slice,
                "meta_path": str(meta_path),
                "binary": str(args.binary),
                "table": args.table,
                "table_uuid": args.table_uuid,
                "object_store": args.object_store,
                "chunk_rows": args.chunk_rows,
                "batch_rows": args.batch_rows,
                "prefix": args.prefix,
                "tmp_dir": str(args.tmp_dir) if args.tmp_dir else None,
            }
        )

    t_start = time.perf_counter()
    completed = 0
    skipped = 0
    built_rows = 0

    max_workers = max(1, min(args.workers, num_segs))
    with concurrent.futures.ProcessPoolExecutor(max_workers=max_workers) as pool:
        future_map = {pool.submit(_build_one_segment, t): t["seg_id"] for t in tasks}
        for fut in concurrent.futures.as_completed(future_map):
            seg_id = future_map[fut]
            res = fut.result()
            completed += 1
            built_rows += res["rows"]
            if res["skipped"]:
                skipped += 1
                print(
                    f"  [{completed:3d}/{num_segs}] seg_{seg_id:04d} SKIPPED (already exists, rows={res['rows']:,})",
                    flush=True,
                )
            else:
                line = res.get("stdout", "")
                if not line:
                    r_cnt = res["rows"]
                    r_el = res["elapsed_s"]
                    line = f"seg_{seg_id:04d} rows={r_cnt:,} ({r_el:.1f}s)"
                print(
                    f"  [{completed:3d}/{num_segs}] {line}",
                    flush=True,
                )

    load_secs = time.perf_counter() - t_start
    print(
        f"\nAll {num_segs} segments ready ({skipped} skipped, {num_segs - skipped} built, "
        f"{built_rows:,} rows) in {load_secs:.1f}s ({built_rows / max(load_secs, 1e-6):,.0f} rows/s).",
        flush=True,
    )

    if not args.skip_publish:
        pub_cmd = [
            str(args.binary),
            "publish-manifest",
            "--meta-dir",
            str(args.meta_dir),
            "--table-uuid",
            args.table_uuid,
            "--object-store",
            args.object_store,
            "--table",
            args.table,
            "--epoch",
            str(args.epoch),
        ]
        if args.prefix:
            pub_cmd.extend(["--prefix", args.prefix])
        print("\nPublishing remote manifest...", flush=True)
        subprocess.run(pub_cmd, check=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
