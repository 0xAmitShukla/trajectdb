# TrajectDB — Live Official JSONBench 100M Bluesky Scorecard (`c4a-standard-16`)

Full official **5-query JSONBench** (`ClickHouse/JSONBench`, `Q1`–`Q5`) live benchmark over all **100M real Bluesky Jetstream events** (`file_0001..0100.json.gz`, **`99,999,968`** valid JSON documents after skipping the 32 upstream split-line records, matching ClickHouse's official `"num_loaded_documents": 99999968`), run head-to-head against **DuckDB 2.0.1** (both **Native `data JSON`** and **Shredded `STRUCT`** modes) on identical **GCP `c4a-standard-16`** hardware (16 vCPU ARM64 Neoverse-V2, 64 GiB RAM, `hyperdisk-balanced`) under strict per-query OS cache-drop protocol.

- **Machine-readable artifact:** [`gcp_100m_c4a_standard_16.json`](gcp_100m_c4a_standard_16.json)
- **TrajectDB runner:** [`examples/jsonbench_100m.rs`](../../examples/jsonbench_100m.rs)
- **Result parity:** **`5 / 5` EXACT 100% PARITY** vs both DuckDB 2.0.1 Native `data JSON` and DuckDB 2.0.1 Shredded `STRUCT` — produced outside this repository: `examples/jsonbench_100m.rs` runs only the TrajectDB side, and no JSONBench DuckDB runner or parity checker is committed, so the DuckDB timings and these parity verdicts cannot be regenerated from this repo.
- **Query cache:** Strictly **OFF** (`enable_query_cache = false`, `query_cache_hits == 0` verified)
- **Cold protocol:** `sync && echo 3 > /proc/sys/vm/drop_caches` + internal cache clear before Try 0 of **every** query, followed by 2 consecutive warm tries (`hot_min = min(Try 1, Try 2)`).

---

## 1. Headline Head-to-Head — Identical `c4a-standard-16` Hardware

| Metric (`99,999,968` Real Bluesky Docs) | **TrajectDB (`data JSON` + `.ctseg` shred)** | DuckDB 2.0.1 (`data JSON`, same VM) | DuckDB 2.0.1 (Shredded `STRUCT`, same VM) | TrajectDB vs DuckDB JSON | TrajectDB vs DuckDB Shred |
|---|---:|---:|---:|---:|---:|
| **Load Time (Cold OS Cache)** | **46.46 s** (`2.15M/s`) | 157.02 s | 216.35 s | **3.38x faster** | **4.66x faster** |
| **On-Disk Storage** | **9.23 GiB** | 25.40 GiB | 18.84 GiB | **2.75x smaller** | **2.04x smaller** |
| **Load Peak RSS** | **9.06 GiB** | 29.32 GiB | 28.11 GiB | **3.23x less RAM** | **3.10x less RAM** |
| **Query Peak RSS** | **3.38 GiB** | 31.66 GiB | 23.28 GiB | **9.38x less RAM** | **6.90x less RAM** |
| **Cold Sum (Q1–Q5)** | **5.246 s** | 250.562 s | 43.229 s | **47.76x faster** | **8.24x faster** |
| **Cold Geomean** | **669.50 ms** | 50112.33 ms | 2998.40 ms | **74.85x faster** | **4.48x faster** |
| **Hot Min Sum (Q1–Q5)** | **0.716 s** | 74.690 s | 2.937 s | **104.30x faster** | **4.10x faster** |
| **Hot Geomean** | **99.80 ms** | 13500.58 ms | 219.26 ms | **135.28x faster** | **2.20x faster** |
| **Head-to-Head Wins (Same-VM DuckDB)** | **5/5 Cold · 5/5 Hot** | 0/5 | 0/5 | **5/5 Cold & Hot** | **5/5 Cold & Hot** |
| **Parity / Cache Hits** | **5/5 EXACT · `hits=0`** | Reference | Reference | **100% Exact** | **100% Exact** |

---

## 2. Per-Query Breakdown (`Q1`–`Q5`, ms, Identical `c4a-standard-16`)

| QID | TDB Cold | DDB Shred Cold | DDB JSON Cold | vs Shred (C) | vs JSON (C) | **TDB Hot** | DDB Shred Hot | DDB JSON Hot | vs Shred (H) | vs JSON (H) | Parity |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Q1 | **77.53** | 424.59 | 50014.10 | **5.48x** | **645.05x** | **14.57** | 17.88 | 5742.31 | **1.23x** | **394.06x** | EXACT |
| Q2 | **1863.43** | 33940.67 | 50313.52 | **18.21x** | **27.00x** | **267.84** | 2217.11 | 20282.77 | **8.28x** | **75.73x** | EXACT |
| Q3 | **459.95** | 1122.43 | 50111.21 | **2.44x** | **108.95x** | **82.09** | 228.43 | 22500.56 | **2.78x** | **274.10x** | EXACT |
| Q4 | **1425.84** | 3865.47 | 50082.88 | **2.71x** | **35.13x** | **177.85** | 229.89 | 13092.04 | **1.29x** | **73.61x** | EXACT |
| Q5 | **1419.57** | 3876.12 | 50040.52 | **2.73x** | **35.25x** | **173.77** | 243.48 | 13072.14 | **1.40x** | **75.23x** | EXACT |
| **SUM** | **5246.32** | 43229.29 | 250562.23 | **8.24x** | **47.76x** | **716.12** | 2936.80 | 74689.82 | **4.10x** | **104.30x** | **5/5** |
| **GEOMEAN** | **669.50** | 2998.40 | 50112.33 | **4.48x** | **74.85x** | **99.80** | 219.26 | 13500.58 | **2.20x** | **135.28x** | — |

---

## 3. Published Official `ClickHouse/JSONBench` Reference Context

> **Hardware Caveat (Full Transparency):** Official ClickHouse/JSONBench reference numbers below were published on AWS `m6i.8xlarge` (**32 vCPU x86_64, 128 GiB RAM** — **2x the vCPUs and 2x the RAM** of our GCP `c4a-standard-16`!). Use **Section 1** for identical-hardware apples-to-apples comparisons.

| Engine & Hardware | Docs Loaded | Storage | Cold Sum | Hot Min Sum | Hot Geomean |
|---|---:|---:|---:|---:|---:|
| **TrajectDB (`c4a-standard-16`, 16 vCPU / 64 GiB, this run)** | 99,999,968 | **9.23 GiB** | **5.246 s** | **0.716 s** | **99.80 ms** |
| ClickHouse 25.11 (published `m6i.8xlarge`, 32 vCPU / 128 GiB) | 99,999,968 | 9.00 GiB | 5.826 s | 0.810 s | 110.10 ms |
| DuckDB 2.0.1 Shredded `STRUCT` (`c4a-standard-16`, same VM) | 99,999,968 | 18.84 GiB | 43.229 s | 2.937 s | 219.26 ms |
| DuckDB 2.0.1 Native `data JSON` (`c4a-standard-16`, same VM) | 99,999,968 | 25.40 GiB | 250.562 s | 74.690 s | 13,500.58 ms |

*Note: Against published 32-vCPU ClickHouse 25.11 (`AWS m6i.8xlarge`), 16-vCPU TrajectDB leads **`3/5` Hot** (`Q1` `14.6` vs `27.0 ms`, `Q2` `267.8` vs `402.0 ms`, `Q3` `82.1` vs `214.0 ms`; ClickHouse leads `Q4` `79.0` vs `177.8 ms` and `Q5` `88.0` vs `173.8 ms`) and **`2/5` Cold** (`Q2` `1,863.4` vs `2,322.0 ms`, `Q3` `459.9` vs `2,680.0 ms`; ClickHouse leads `Q1` `77.0` vs `77.5 ms`, `Q4` `234.0` vs `1,425.8 ms`, and `Q5` `513.0` vs `1,419.6 ms`).*
