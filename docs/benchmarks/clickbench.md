# ClickBench

> **Verified same-VM measurement (`GCP n2d-standard-32`)**
>
> [Verified artifact (`n2d-standard-32`)](https://github.com/future-agi/trajectdb/blob/main/benchmarks/clickbench/gcp_100m_n2d_standard_32.json) · [Verified scorecard (`n2d-standard-32`)](https://github.com/future-agi/trajectdb/blob/main/benchmarks/clickbench/SCORECARD_100M_N2D32.md) · [Historical `c4a-standard-16` scorecard](https://github.com/future-agi/trajectdb/blob/main/benchmarks/clickbench/SCORECARD_100M_GCP.md) · [Results summary](results-summary.md)
>
> Both TrajectDB and DuckDB 2.0.1 ran on the same `GCP n2d-standard-32` host (32 vCPU AMD EPYC 7B13, 125 GiB RAM, Local SSD) over all 100 official ClickBench Parquet partitions (`99,997,497` rows), with the TrajectDB SQL result cache disabled (`query_cache_hits = 0`, recorded for TrajectDB only; the artifact records no DuckDB hit count) and Linux OS page caches dropped before every cold trial.

## Verified `n2d-standard-32` summary

- **Result parity:** **43 / 43 PASS** against DuckDB 2.0.1, of which `34` are exact (`8` verified boundary tie-break matches, `1` unordered `LIMIT` match on Q17, `0` mismatches, `0` unverified). For Q27 and Q28, the verifier maps ClickBench `length()` (UTF-8 bytes) to DuckDB's `strlen()`, matching official ClickBench `queries.sql`.
- **Latency:** TrajectDB cold sum **55.286 s** (507.5 ms geomean) vs DuckDB 2.0.1 **84.404 s** (848.8 ms geomean); hot min sum **6.063 s** (36.4 ms geomean) vs DuckDB 2.0.1 **11.577 s** (63.5 ms geomean). TrajectDB was shorter on **38 / 43 cold** and **36 / 43 hot** queries.
- **Storage and load:** TrajectDB **10.03 GiB** (`10,772,371,913` bytes, 100 `.ctseg` segments; `load_secs: null`, not captured in this `--skip-load` query sweep) vs DuckDB 2.0.1 **18.10 GiB** (`19,433,271,296` bytes, `79.76 s` load).
- **Q28 AST equivalence:** [tra98_q28_ast_proof_n2d_standard_32.json](https://github.com/future-agi/trajectdb/blob/main/benchmarks/clickbench/tra98_q28_ast_proof_n2d_standard_32.json) confirms identical rows and `1.007x` max hot latency ratio across 3 equivalent regex spellings.

## Interpret the historical `c4a-standard-16` record

Archived `c4a-standard-16` result parity is UNVERIFIED, and the ClickHouse leaderboard reference came from another machine (`c6a.4xlarge`). Use the verified same-VM `n2d-standard-32` artifact above for parity-checked comparisons.

## Reproduction

From the repository root, run the full 100M loader and verifier against the 100 official Parquet partitions, or use the smaller synthetic 20-query harness for quick local checks. See [methodology](methodology.md).

<!-- illustrative -->
```bash
cargo build --locked --release --example clickbench_100m
./target/release/examples/clickbench_100m \
  --parquet-dir ./hits_parquet --data-dir ./tdb_hits \
  --workers 32 --compression balanced --load-only
sudo ./target/release/examples/clickbench_100m \
  --skip-load --data-dir ./tdb_hits \
  --verify-duckdb-parquet ./hits_parquet --bench-duckdb \
  --tries 3 --clear-cache-per-query --drop-os-caches \
  --out-json ./clickbench_100m_verified.json
python3 benchmarks/clickbench/run_clickbench.py --help
```

## Limits

Latency depends on CPU architecture, NVMe throughput, memory bandwidth and partition layout. Retain raw trials and a separate correctness verdict when repeating this workload.

## Not supported

Results on `n2d-standard-32` or archived `c4a-standard-16` do not predict latency on other hardware.
