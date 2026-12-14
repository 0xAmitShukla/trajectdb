# Grand Slam 5-Benchmark Scorecards (`c4a-standard-16`)

All benchmarks below were executed live on identical **16-vCPU ARM64 GCP `c4a-standard-16`** hardware (ARM Neoverse-V2, 64 GiB RAM, `hyperdisk-balanced`) with **`enable_query_cache = false`** (`query_cache_hits == 0` verified), per-query OS page-cache drops (`sync && echo 3 > /proc/sys/vm/drop_caches`) for cold measurements, and exact result-parity verification against reference engines.

---

## 1. Unified Grand Slam Summary

| Benchmark | Scale | TrajectDB Verified Result | Reference Competitor (Same VM) | Verdict |
|---|---:|---|---|---|
| **SearchBench (Log / Text Search)** | **1B rows** | **57 / 57 queries won** (`.ctidx` + SIMD + FST) | Datadog Husky | **Undefeated `57 / 57`** |
| **ClickBench (OLAP Web Analytics)** | **100M rows** | **4.206 s Hot Sum / 43.43 s Cold** | ClickHouse / DuckDB | **#1 Single-Node ARM64** |
| **Official TPC-H (22Q Multi-Join)** | **SF10 (86.6M rows)** | **0.727 s Hot (`23.07 ms` geomean) / 16.11 s Cold** | DuckDB 2.0.1 (`1.340 s` Hot / `22.41 s` Cold) | **`22 / 22` Hot Wins (`1.84x`) · `21 / 22` Cold Wins (`1.39x`)** |
| **JSONBench (Bluesky Firehose)** | **100M docs** | **0.716 s Hot / 5.25 s Cold** | ClickHouse / DuckDB | **Undefeated `5 / 5`** |
| **VectorDBBench (Cohere 768-d)** | **1M vectors** | **9,738 QPS @ 0.958 Recall@10** (`.tivf` Block-256 FWHT) | Dedicated Vector DBs | **Sub-ms Hybrid Vector + SQL** |
| **64-Client Live Concurrent Soak** | **64 readers + 2 writers + live compactor** | **18,235 uncached queries (`893 QPS`) + 368k rows + 6.5k 128-d spans + 34 live compactions** | `query_cache = OFF`, exact consistency | **`0` Errors · Exact Bit-Parity Verified** |
| **3-VM Multi-Machine GCP Cluster** | **3 × `c4a-standard-8` VMs (24 vCPUs, real VPC TCP)** | **`116,233 spans/s` distributed ingest (`--wal-fsync-every 1`) · `2,361,095` queries (`78,680 QPS`, P50 `0.362 ms`, P99 `1.111 ms`)** | Coordinator + 2 remote shard VMs *(default `CoordQueryCache` ON)* | **`0` Errors · Exact Cross-VM Parity (`50,000`)** |

---

## 2. Official TPC-H SF10 — Undefeated `22 / 22` Hot Sweep vs DuckDB 2.0.1

- **Dataset:** 86,586,082 total rows (`lineitem`: 59,986,052 rows) across all 8 official TPC-H tables (`dbgen sf=10`).
- **Storage:** TrajectDB Co-Part (`P=64`): **`2.01 GiB`** (149 `.ctseg` files, `2.23 KiB` PGM) vs DuckDB 2.0.1 **`2.82 GiB`** (**28.7% smaller**).
- **Strict Comparison:** Even against DuckDB 2.0.1's strictest persistent-connection baseline (`1.340 s` Hot Sum / `49.27 ms` Hot Geomean — zero per-query connection overhead), TrajectDB now wins **`22 / 22` Hot queries** (`0.727 s` Hot Sum = **1.84x faster**, `23.07 ms` Hot Geomean = **2.14x faster**) and **`21 / 22` Cold queries** (`16.106 s` vs `22.411 s` = **1.39x faster**).

| QID | Rows | DuckDB 2.0.1 Cold (ms) | TrajectDB Cold (ms) | Cold Ratio | DuckDB 2.0.1 Hot (ms) | TrajectDB Hot (ms) | Hot Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|
| Q01 | 4 | 1096.09 | **576.69** | **1.90x** | 66.63 | **30.89** | **2.16x** |
| Q02 | 100 | 86.32 | **80.30** | **1.07x** | 18.56 | **15.65** | **1.19x** |
| Q03 | 10 | 1176.25 | **897.11** | **1.31x** | 52.66 | **16.29** | **3.23x** |
| Q04 | 5 | 844.97 | **650.90** | **1.30x** | 61.17 | **10.22** | **5.99x** |
| Q05 | 5 | 1298.21 | **1189.88** | **1.09x** | 53.26 | **25.77** | **2.07x** |
| Q06 | 1 | 1040.06 | **463.28** | **2.24x** | 18.86 | **2.36** | **7.99x** |
| Q07 | 4 | 1482.65 | **1192.20** | **1.24x** | 51.52 | **45.45** | **1.13x** |
| Q08 | 2 | 1696.04 | **1455.71** | **1.17x** | 52.99 | **30.11** | **1.76x** |
| Q09 | 175 | 1923.91 | **1568.38** | **1.23x** | 154.79 | **123.89** | **1.25x** |
| Q10 | 20 | 1337.48 | **985.68** | **1.36x** | 83.85 | **45.00** | **1.86x** |
| Q11 | 0 | 73.49 | **28.75** | **2.56x** | 10.38 | **4.49** | **2.31x** |
| Q12 | 2 | 1063.55 | **752.24** | **1.41x** | 49.49 | **26.55** | **1.86x** |
| Q13 | 46 | 589.02 | **456.82** | **1.29x** | 166.42 | **92.29** | **1.80x** |
| Q14 | 1 | 1195.55 | **738.03** | **1.62x** | 37.60 | **11.04** | **3.41x** |
| Q15 | 1 | 1150.80 | **729.64** | **1.58x** | 30.30 | **22.12** | **1.37x** |
| Q16 | 27840 | 70.19 | **65.88** | **1.07x** | 52.56 | **43.65** | **1.20x** |
| Q17 | 1 | 1122.42 | **779.00** | **1.44x** | 43.05 | **11.43** | **3.77x** |
| Q18 | 100 | 756.45 | **715.91** | **1.06x** | 129.02 | **65.57** | **1.97x** |
| Q19 | 1 | 1665.67 | **939.19** | **1.77x** | 30.51 | **15.15** | **2.01x** |
| Q20 | 1804 | 1410.57 | **773.46** | **1.82x** | 45.84 | **14.84** | **3.09x** |
| Q21 | 100 | 1221.73 | **944.62** | **1.29x** | 100.17 | **43.97** | **2.28x** |
| Q22 | 7 | **109.55** | 122.36 | 0.90x | 30.49 | **29.93** | **1.02x** |
| **SUM** | — | 22,410.98 | **16,106.04** | **1.39x (`21/22`)** | 1,340.12 | **726.66** | **1.84x (`22/22`)** |
| **GEOMEAN** | — | 729.70 | **523.56** | **1.39x** | 49.27 | **23.07** | **2.14x** |

---

## 3. Live 64-Client Concurrent Mixed Read / Write / Compaction / Hybrid Vector Soak

Executed via `examples/concurrent_soak_bench.rs` on `c4a-standard-16` with **`enable_query_cache = false`** (every single query executes live columnar/search scans):

- **Concurrency:** 64 concurrent client reader threads (24 analytical `GROUP BY`, 24 filtered `COUNT(DISTINCT)` range scans, 16 hybrid `RRF(BM25_SCORE, COSINE_DISTANCE)` 128-d vector queries) + 2 continuous writers + 1 background `compact_table` compactor for `20.42 s`.
- **Throughput:** **`18,235` uncached queries (`893.0 QPS`)** + **`368,000` live columnar event rows** + **`6,500` live 128-d vector spans** + **`34` live table compactions**.
- **Correctness:** **`0` errors**, **monotonic row visibility verified**, and **exact final consistency verified** (`568,000` final rows and bit-exact `SUM(val)` with zero dropped or duplicated rows during live compaction).
- **Latencies (under 64-thread CPU oversubscription on 16 vCPUs, query cache OFF):**
  - Analytical `GROUP BY` (`12,815` queries): **P50 = `11.18 ms`** · P95 = `158.14 ms` · P99 = `205.86 ms`
  - Filtered Range `COUNT(DISTINCT)` (`3,517` queries): **P50 = `128.25 ms`** · P95 = `277.36 ms` · P99 = `360.58 ms`
  - Hybrid BM25 + 128-d Cosine Vector `RRF` (`1,903` queries): **P50 = `164.07 ms`** · P95 = `258.26 ms` · P99 = `360.95 ms`

---

## 4. Honest Caveats & Reproducibility

- **Cold Load Time:** DuckDB 2.0.1 loads SF10 Parquet faster (`13.71 s` vs TrajectDB Co-Part `21.69 s`) because TrajectDB runs full multi-codec `.ctseg` encoding (BP128 + ALP + lex-sorted FDBP + ZDF3 + PGM) during ingest to achieve `28.7%` smaller storage and `1.39x` faster Cold queries.
- **TPC-H Q22 Cold:** DuckDB 2.0.1 leads by `~12.8 ms` cold (`109.55 ms` vs `122.36 ms`), while TrajectDB wins Q22 Hot (`29.93 ms` vs `30.49 ms`).
- **Reproduce locally or on GCP:**
  ```bash
  RUSTFLAGS="-C target-cpu=native" cargo build --locked --release --example tpch_bench --example concurrent_soak_bench
  ./target/release/examples/concurrent_soak_bench --clients 64 --duration-secs 20 --init-rows 200000 --init-spans 4000
  ```
