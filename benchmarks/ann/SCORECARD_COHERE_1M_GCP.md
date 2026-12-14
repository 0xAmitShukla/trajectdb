# TrajectDB — Live VectorDBBench Cohere 1M × 768d + Filtered Hybrid Scorecard (`c4a-standard-16`)

The archived Cohere Medium comparison uses one million 768-dimensional float32 vectors, 1,000 official queries and exact cosine ground truth from `neighbors.parquet`. Measurements ran on GCP `c4a-standard-16` hardware with 16 ARM64 Neoverse-V2 vCPUs, 64 GiB RAM and a balanced Hyperdisk. The separate end-to-end SQL measurements use 100,000 vectors and cover TrajectDB only.

- **Machine-readable artifact:** [`gcp_cohere_1m_c4a_standard_16.json`](gcp_cohere_1m_c4a_standard_16.json)
- **TrajectDB-only runner** [`examples/vectordbbench_cohere_1m.rs`](../../examples/vectordbbench_cohere_1m.rs) measures the embedded index and SQL. The original Qdrant gRPC and LanceDB harnesses are absent. Their numbers cannot be reproduced from this repository.
- **Architecture disclosure:** TrajectDB and LanceDB ran embedded in-process; Qdrant v1.20.3 ran locally over `localhost` gRPC on the identical VM. TrajectDB SQL tests enforced `enable_query_cache = false` with `query_cache_hits == 0` verified.

---

## 1. Build Time & Index Footprint (1,000,000 × 768d, Raw f32 = 2,929.7 MiB)

| Engine / Mode | Reported Time | Reported Rate | Disk / Index Size | Compression vs Raw f32 | Index metadata and cache budget (TrajectDB) or process RSS |
|---|---:|---:|---:|---:|---:|
| **TrajectDB `tiv2_b4_exact`** (`B=4`, Block-256 FWHT, `TV01` rerank, `nlist=2048`) | **19.22 s** | **52,036 vec/s** | 3,297.0 MiB (Stage-1: **361.2 MiB**) | 0.89x total (**8.11x Stage-1**) | **6.1 MiB** structural + 4 GiB cache budget |
| **TrajectDB `tiv2_b4_zero`** (`B=4`, Block-256 FWHT, zero exact f32) | **12.94 s** | **77,280 vec/s** | **367.3 MiB** | **7.98x** | **6.1 MiB** structural + 4 GiB cache budget |
| **TrajectDB `tiv2_b2_zero`** (`B=2`, Block-256 FWHT, zero exact f32) | **12.51 s** | **79,963 vec/s** | **210.4 MiB** | **13.92x** | **6.1 MiB** structural + 4 GiB cache budget |
| **Qdrant `v1.20.3`** (ARM64 HNSW `m=16, ef_c=100`, gRPC) | 149.21 s | 6,702 vec/s | 3,475.2 MiB | 0.84x | 3,423.8 MiB RSS |
| **LanceDB `0.42.1` `IVF_PQ`** (`2048` parts, `96` sub-vecs) | 26.43 s | 37,839 vec/s | 3,035.8 MiB | 0.97x | 8,137.6 MiB RSS |
| **LanceDB `0.42.1` `IVF_HNSW_SQ`** (`2048` parts, `m=20, ef_c=150`) | 35.96 s | 27,806 vec/s | 3,835.0 MiB | 0.76x | 10,111.4 MiB RSS |

- **Memory accounting.** Structural RAM counts only centroids and the cluster directory. The block cache is separate. Its budget is an upper limit on cached blocks, not a process RSS measurement. The TrajectDB search results below used a warmed index with the reported 4 GiB cache budget. The original JSON contains metadata size and peak RSS but omits actual cache occupancy.
- **Timer boundaries.** TrajectDB times `IvfVectorIndex::build_and_save` after all vectors are in memory. Qdrant's 149.21 seconds include 65.97 seconds of gRPC upserts and 83.24 seconds waiting for indexing. Indexing may overlap ingestion, so the wait alone cannot serve as an index-build timer.
- **Data retained.** Qdrant stores the original vectors plus HNSW (3,475.2 MiB). TrajectDB `tiv2_b4_exact` retains the original vectors for reranking (3,297.0 MiB). Both zero-rerank modes discard original vectors. The best Recall@10 in the sweep was 0.9571 for `tiv2_b4_zero` (367.3 MiB) and 0.8887 for `tiv2_b2_zero` (210.4 MiB).

---

## 2. Unfiltered Vector Search Sweep (1,000 Official Cohere Queries, Cosine)

| Engine / Mode | Param | Recall@10 | Recall@100 | Serial P50 (ms) | Serial P99 (ms) | 16T QPS | Peak QPS |
|---|---|---:|---:|---:|---:|---:|---:|
| **TrajectDB `tiv2_b4_exact`** | `nprobe=24` | **0.9192** | 0.8594 | **0.90** | **1.48** | 16,487 | **16,814 (32T)** |
| **TrajectDB `tiv2_b4_exact`** | `nprobe=32` | **0.9365** | 0.8899 | **1.11** | **1.97** | **13,315** | **13,315 (16T)** |
| **TrajectDB `tiv2_b4_exact`** | `nprobe=48` | **0.9580** | 0.9234 | **1.57** | **2.60** | **9,738** | **9,738 (16T)** |
| **TrajectDB `tiv2_b4_exact`** | `nprobe=64` | **0.9703** | 0.9432 | **2.01** | **3.25** | **7,613** | **7,613 (16T)** |
| **TrajectDB `tiv2_b4_exact`** | `nprobe=96` | **0.9840** | 0.9646 | **2.87** | **4.31** | **5,236** | **5,236 (16T)** |
| **TrajectDB `tiv2_b4_zero`** | `nprobe=48` | 0.9355 | 0.9113 | 1.42 | 2.22 | **10,601** | **10,601 (16T)** |
| **TrajectDB `tiv2_b4_zero`** | `nprobe=96` | **0.9571** | 0.9448 | 2.70 | 3.87 | **5,710** | **5,710 (16T)** |
| **TrajectDB `tiv2_b2_zero`** | `nprobe=16` | 0.8240 | 0.7773 | **0.47** | **0.72** | **35,584** | **35,584 (16T)** |
| **Qdrant `v1.20.3`** (gRPC) | `hnsw_ef=64` | 0.9575 | 0.9478 | 1.48 | 1.73 | 1,869 | 1,918 (32T) |
| **Qdrant `v1.20.3`** (gRPC) | `hnsw_ef=128` | 0.9787 | 0.9764 | 2.40 | 2.71 | 1,088 | 1,165 (32T) |
| **Qdrant `v1.20.3`** (gRPC) | `hnsw_ef=256` | 0.9889 | 0.9903 | 4.10 | 4.62 | 617 | 657 (32T) |
| **LanceDB `IVF_PQ`** | `np=64, rf=10` | 0.9342 | 0.8851 | 4.76 | 5.25 | 907 | 907 (16T) |
| **LanceDB `IVF_PQ`** | `np=128, rf=20` | 0.9699 | 0.9418 | 6.65 | 7.19 | 501 | 501 (16T) |
| **LanceDB `IVF_HNSW_SQ`** | `np=64, ef=128, rf=5` | 0.9346 | 0.8894 | 4.83 | 5.41 | 892 | 892 (16T) |
| **LanceDB `IVF_HNSW_SQ`** | `np=96, ef=128, rf=10` | 0.9576 | 0.9244 | 6.23 | 6.87 | 600 | 600 (16T) |

The table below compares peak throughput across the tested thread counts. Each cell gives Recall@10, QPS and threads. The ratio uses the unrounded QPS in the archived JSON. TrajectDB and LanceDB run in process. Qdrant includes local gRPC overhead.

| TrajectDB `tiv2_b4_exact` | Other configuration | Peak QPS ratio |
|---|---|---:|
| np=48 · 0.9580 · 9,738 · 16T | Qdrant ef=64 · 0.9575 · 1,918 · 32T | 5.08x |
| np=48 · 0.9580 · 9,738 · 16T | LanceDB IVF_HNSW_SQ np=96 · 0.9576 · 600 · 16T | 16.2x |
| np=64 · 0.9703 · 7,613 · 16T | LanceDB IVF_PQ np=128 · 0.9699 · 501 · 16T | 15.2x |
| np=96 · 0.9840 · 5,236 · 16T | Qdrant ef=128 · 0.9787 · 1,165 · 32T | 4.49x |
| np=96 · 0.9840 · 5,236 · 16T | Qdrant ef=256 · 0.9889 · 657 · 32T | 7.97x |

---

## 3. Filtered vector search at 1%, 10% and 99% selectivity

The TrajectDB rows time direct Rust library calls with a precomputed `IdPrefilter::DenseBitmap`. Bitmap construction and exact ground truth are outside both timers. SQL, HTTP and FFI cannot reach this bitmap path. SQL uses an allowed-ID set, and the HTTP and FFI vector endpoints do not take this filter. Section 4 separately measures SQL.

The archived TrajectDB `leaks` field counts serial hits outside the supplied bitmap. It does not test tenant isolation or row-level security. Batch throughput is a separate measurement. The updated runner checks every serial and batch hit after timing and records both counts alongside their sum.

| Selectivity | Engine / Config | Recall@10 | Serial P50 (ms) | Serial P99 (ms) | 16T QPS | Reported misses |
|---:|---|---:|---:|---:|---:|---:|
| **1%** | **TrajectDB ACORN** (`DenseBitmap`, `nprobe=32`) | **1.0000** | 5.10 | 7.80 | 2,719 | 0 |
| **1%** | **Qdrant `v1.20.3`** (`hnsw_ef=128`, int payload index) | **1.0000** | **1.47** | **1.75** | **3,876** | 0 |
| **1%** | **LanceDB `IVF_PQ`** / **`IVF_HNSW_SQ`** | 0.7820 / 0.7830 | 5.92 / 5.37 | 6.45 / 6.05 | 519 / 1,091 | 0 |
| **10%** | **TrajectDB ACORN** (`DenseBitmap`, `nprobe=32`) | **0.9930** | 3.73 | 5.51 | **4,064** | 0 |
| **10%** | **Qdrant `v1.20.3`** (`hnsw_ef=128`, int payload index) | 0.9890 | **2.07** | **2.50** | 1,683 | 0 |
| **10%** | **LanceDB `IVF_PQ`** / **`IVF_HNSW_SQ`** | 0.9030 / 0.8960 | 6.00 / 5.61 | 6.82 / 6.39 | 516 / 861 | 0 |
| **99%** | **TrajectDB ACORN** (`DenseBitmap`, `nprobe=32`) | 0.9330 | **1.27** | **1.90** | **10,488** | 0 |
| **99%** | **Qdrant `v1.20.3`** (`hnsw_ef=128`) | **0.9800** | 2.66 | 3.10 | 1,114 | 0 |
| **99%** | **LanceDB `IVF_PQ`** / **`IVF_HNSW_SQ`** | 0.9330 / 0.9400 | 7.61 / 5.96 | 8.58 / 6.54 | 503 / 702 | 0 |

At 1% selectivity Qdrant returned 3,876 QPS and TrajectDB returned 2,719 QPS at the same 1.0000 recall. The 10% and 99% rows compare a Rust index using an already prepared bitmap against Qdrant over local gRPC. They do not measure TrajectDB server throughput. At 99% selectivity, Recall@10 was 0.9330 for TrajectDB and 0.9800 for Qdrant.

---

## 4. End-to-End Hybrid SQL (`100,000 × 768d`, `query_cache_hits == 0` Verified)

- **`ORDER BY COSINE_DISTANCE(...) LIMIT 10`:** P50 **5.19 ms** | P95 **6.75 ms** | P99 **7.36 ms**
- **`WHERE project_id = ... ORDER BY COSINE_DISTANCE(...) LIMIT 10` (10% selectivity):** P50 **25.76 ms** | P95 **27.84 ms** | P99 **28.00 ms**
- **`WHERE project_id = ... ORDER BY RRF(BM25_SCORE(...), COSINE_DISTANCE(...)) DESC LIMIT 10` (10% Hybrid RRF):** P50 **40.95 ms** | P95 **42.80 ms** | P99 **43.46 ms**
