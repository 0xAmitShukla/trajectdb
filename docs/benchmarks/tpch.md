# TPC-H

> **Verified same-VM measurement (`GCP n2d-standard-32`)**
>
> [Verified artifact (`n2d-standard-32`)](https://github.com/future-agi/trajectdb/blob/main/benchmarks/tpch/gcp_sf10_n2d_standard_32.json) · [Historical `c4a-standard-16` scorecard](https://github.com/future-agi/trajectdb/blob/main/benchmarks/tpch/SCORECARD_SF10_GCP.md) · [Results summary](results-summary.md)
>
> Both TrajectDB and DuckDB 2.0.1 ran on the same `GCP n2d-standard-32` host (32 vCPU AMD EPYC 7B13, 125 GiB RAM, Local SSD) over identical DuckDB-generated SF10 Parquet tables, with the TrajectDB SQL result cache disabled (`query_cache_hits = 0`, recorded for TrajectDB only; the artifact records no DuckDB hit count). The artifact does not record whether Linux OS page caches were dropped before cold trials. It also has no hardware field and names `n2d-standard-32` only in its file name, so the CPU, RAM and SSD detail above is not recorded in it; the only committed hardware record for these `n2d-standard-32` runs is the Multi-Agent artifact's `hardware_spec`.

## Verified `n2d-standard-32` summary

- **Exact parity:** **22 / 22 PASS** against DuckDB 2.0.1 (`max_rel_err <= 3.4e-15`). Query Q11 uses the specification scale factor `FRACTION = 0.0001 / SF = 1e-5` (`8,685` rows, with equal-value tie groups normalized on the `ORDER BY value DESC` key).
- **Latency:** TrajectDB cold sum **19,003.719 ms** (643.98 ms geomean) vs DuckDB 2.0.1 **26,901.61 ms** (924.472 ms geomean); hot min sum **1,121.663 ms** (36.693 ms geomean) vs DuckDB 2.0.1 **1,772.796 ms** (68.751 ms geomean). TrajectDB was shorter on **21 / 22 cold** and **20 / 22 hot** queries.
- **Storage and load:** TrajectDB **2,158,235,238 bytes** (`load_secs: null`, not captured in this `--skip-load` query sweep) vs DuckDB 2.0.1 **2,810,195,968 bytes** (`19.241 s` load). On the earlier measured `c4a-standard-16` run ([SCORECARD_SF10_GCP.md](https://github.com/future-agi/trajectdb/blob/main/benchmarks/tpch/SCORECARD_SF10_GCP.md)), DuckDB loaded SF10 faster (`13.71 s` / `4.08 GiB` load RSS vs TrajectDB `20.67 s` / `9.96 GiB` load RSS).

## Interpret the result

Partition alignment affects join work and transfer volume. Compare both cold first trials and warm uncached repetitions.

## Reproduction

From the repository root, generate the SF10 Parquet tables, then run the full 22-query SF10 benchmark and DuckDB parity checker, or use the smaller synthetic 8-query harness for quick local checks. See [methodology](methodology.md).

The first step uses the DuckDB `tpch` extension (`dbgen`) and writes one Parquet file per table, `<dir>/<table>.parquet`. `tpch_bench` and the checker read that layout or `<dir>/<table>/*.parquet`. The export command used for the committed artifacts was not recorded, so this step reconstructs the input rather than repeating a recorded command.

<!-- illustrative -->
```bash
mkdir -p ./tpch_sf10_parquet
python3 - ./tpch_sf10_parquet <<'PY'
import sys

import duckdb

out = sys.argv[1]
con = duckdb.connect()
con.execute("INSTALL tpch")
con.execute("LOAD tpch")
con.execute("CALL dbgen(sf=10)")
for table in ("region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"):
    con.execute(f"COPY {table} TO '{out}/{table}.parquet' (FORMAT PARQUET)")
PY
cargo build --locked --release --example tpch_bench
./target/release/examples/tpch_bench \
  --sf 10 --parquet-dir ./tpch_sf10_parquet --data-dir ./tdb_sf10 \
  --workers 32 --compression balanced --load-only
sudo ./target/release/examples/tpch_bench \
  --sf 10 --skip-load --data-dir ./tdb_sf10 \
  --tries 3 --clear-cache-per-query --drop-os-caches \
  --out-json ./tpch_sf10_tdb.json
sudo python3 benchmarks/tpch/check_tpch_parity.py \
  --tdb-json ./tpch_sf10_tdb.json --parquet-dir ./tpch_sf10_parquet \
  --bench-duckdb --tries 3 --drop-os-caches \
  --out-json ./tpch_sf10_parity.json
python3 benchmarks/tpch/run_tpch.py --help
```

With `--drop-os-caches`, the parity checker exits with an error if any cache drop fails instead of timing DuckDB on a warm page cache. Its output JSON records the DuckDB-side drop setting, the number of successful drops, and the `tpch_bench` `config` block (including the TrajectDB-side `drop_os_caches` flag) under `config`. The committed `n2d-standard-32` artifact was written before this change and has no `config` block.

## Limits

Latency depends on CPU architecture, storage I/O and co-partitioning layout. Retain raw trials and a separate correctness verdict when repeating this workload.

## Not supported

Results on `n2d-standard-32` or archived `c4a-standard-16` do not predict latency on other hardware.
