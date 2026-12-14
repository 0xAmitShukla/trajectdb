from pathlib import Path
#!/usr/bin/env python3
"""Inspect otel_logs_1m/part_000.parquet schema, cardinalities, timestamp range, and token statistics."""
import collections
import json
import os
import re
import sys
import pyarrow.parquet as pq
import pyarrow.compute as pc

PARQUET_PATH = sys.argv[1] if len(sys.argv) > 1 else (
    str(Path(__file__).resolve().parent / "data" / "otel_logs_1m" / "part_000.parquet")
)

# ClickHouse splitByNonAlpha(lower(Body)) / DuckDB sb_tokens: maximal ASCII [a-z0-9]+ runs on lowercased Body.
# Note: Let's verify both [^a-z0-9]+ (alphanumeric) and [^a-zA-Z]+ (alpha-only) to be 100% exact about
# ClickHouse's `splitByNonAlpha` vs DuckDB's `[^a-z0-9]+`!
TOKEN_ALNUM_RE = re.compile(r"[a-z0-9]+")
TOKEN_ALPHA_RE = re.compile(r"[a-z]+")

pf = pq.ParquetFile(PARQUET_PATH)
file_size = os.path.getsize(PARQUET_PATH)
meta = pf.metadata

print("=== PARQUET FILE METADATA ===")
print(f"Path: {PARQUET_PATH}")
print(f"File size: {file_size:,} bytes ({file_size / (1024*1024):.2f} MiB)")
print(f"Rows: {meta.num_rows:,}")
print(f"Row groups: {meta.num_row_groups}")
print(f"Arrow fields ({len(pf.schema_arrow)}), Parquet leaf columns ({meta.num_columns}):")
for i in range(len(pf.schema_arrow)):
    f = pf.schema_arrow.field(i)
    print(f"  {i:2d}. {f.name:<20s} arrow={str(f.type)}")
print("Leaf column sizes:")
for i in range(meta.num_columns):
    cname = meta.row_group(0).column(i).path_in_schema
    col_comp = sum(meta.row_group(rg).column(i).total_compressed_size for rg in range(meta.num_row_groups))
    col_uncomp = sum(meta.row_group(rg).column(i).total_uncompressed_size for rg in range(meta.num_row_groups))
    print(f"  {i:2d}. {cname:<42s} comp={col_comp/1e6:6.2f}MB uncomp={col_uncomp/1e6:6.2f}MB")

tbl = pf.read()

import datetime
def fmt_ns(ns):
    sec, rem = divmod(ns, 1_000_000_000)
    dt = datetime.datetime.fromtimestamp(sec, tz=datetime.timezone.utc)
    return f"{dt.strftime('%Y-%m-%d %H:%M:%S')}.{rem:09d} UTC ({ns} ns)"

ts = tbl["Timestamp"]
ts_i64 = ts.cast("int64")
print("\n=== TIMESTAMP RANGE ===")
print(f"Arrow type: {ts.type}")
print(f"Min: {fmt_ns(pc.min(ts_i64).as_py())}")
print(f"Max: {fmt_ns(pc.max(ts_i64).as_py())}")
span_s = (pc.max(ts_i64).as_py() - pc.min(ts_i64).as_py()) / 1e9
print(f"Span: {span_s:.3f} seconds ({span_s/60:.2f} minutes)")

for col_name in ["ServiceName", "SeverityText", "SeverityNumber", "ScopeName", "ResourceSchemaUrl", "ScopeSchemaUrl", "ScopeVersion"]:
    arr = tbl[col_name]
    vc = pc.value_counts(arr)
    uniq = len(vc)
    top = sorted(
        [(x["values"], x["counts"]) for x in vc.to_pylist()],
        key=lambda kv: -kv[1]
    )[:10]
    print(f"\n=== {col_name} (distinct={uniq:,}) ===")
    for k, v in top:
        print(f"  {repr(k):<45s}: {v:,}")

trace_arr = tbl["TraceId"]
non_empty_traces = pc.sum(pc.not_equal(trace_arr, "")).as_py()
uniq_traces = pc.count_distinct(trace_arr).as_py()
print(f"\n=== TraceId ===")
print(f"Non-empty rows: {non_empty_traces:,} / {tbl.num_rows:,}, distinct TraceIds: {uniq_traces:,}")

# Body analysis
bodies = tbl["Body"].to_pylist()
total_bytes = 0
min_len = 10**9
max_len = 0
lengths = []
alnum_df = collections.Counter()
alnum_tf = 0
alpha_df = collections.Counter()
alpha_tf = 0
non_ascii_bodies = 0
has_digits_in_tokens = 0

for b in bodies:
    s = b or ""
    bl = len(s.encode("utf-8"))
    total_bytes += bl
    lengths.append(bl)
    if bl < min_len: min_len = bl
    if bl > max_len: max_len = bl
    if not s.isascii():
        non_ascii_bodies += 1
    sl = s.lower()
    toks_alnum = TOKEN_ALNUM_RE.findall(sl)
    alnum_tf += len(toks_alnum)
    for t in set(toks_alnum):
        alnum_df[t] += 1
    toks_alpha = TOKEN_ALPHA_RE.findall(sl)
    alpha_tf += len(toks_alpha)
    for t in set(toks_alpha):
        alpha_df[t] += 1

lengths.sort()
n = len(lengths)
print("\n=== BODY & TOKEN STATS ===")
print(f"Avg Body length: {total_bytes/n:.2f} bytes (total raw: {total_bytes/1e6:.2f} MB)")
print(f"Body length min={min_len}, p50={lengths[n//2]}, p95={lengths[int(n*0.95)]}, p99={lengths[int(n*0.99)]}, max={max_len}")
print(f"Non-ASCII bodies: {non_ascii_bodies:,}")
print(f"[a-z0-9]+ (alnum / splitByNonAlpha): unique_tokens={len(alnum_df):,}, total_tokens={alnum_tf:,}, avg_tokens/doc={alnum_tf/n:.2f}, total_postings={sum(alnum_df.values()):,}")
print(f"[a-z]+    (alpha only):              unique_tokens={len(alpha_df):,}, total_tokens={alpha_tf:,}, avg_tokens/doc={alpha_tf/n:.2f}, total_postings={sum(alpha_df.values()):,}")

# Characterize unique alnum tokens: pure-alpha vs digits/hex vs df==1
df1 = sum(1 for c in alnum_df.values() if c == 1)
df_le5 = sum(1 for c in alnum_df.values() if c <= 5)
pure_alpha = sum(1 for t in alnum_df if t.isalpha())
pure_digits = sum(1 for t in alnum_df if t.isdigit())
hex_like = sum(1 for t in alnum_df if len(t) >= 8 and all(ch in "0123456789abcdef" for ch in t) and not t.isalpha())
print(f"Token breakdown (alnum): df==1: {df1:,} ({100*df1/len(alnum_df):.1f}%), df<=5: {df_le5:,} ({100*df_le5/len(alnum_df):.1f}%)")
print(f"  pure_alpha={pure_alpha:,}, pure_digits={pure_digits:,}, hex_like(len>=8)={hex_like:,}, other={len(alnum_df)-pure_alpha-pure_digits-hex_like:,}")
print("Top 25 alnum tokens by DF:")
for t, c in alnum_df.most_common(25):
    print(f"  {t:<20s}: {c:,}")
print("\nSample 5 Body values:")
for b in bodies[:5]:
    print(f"  {repr(b[:160])}")
