# SearchBench Honest Scorecard: TrajectDB (Local) vs hippo-20261105 (1B S3 Reference)

> **Scale & Methodology Notice (No Apple-to-Orange Extrapolation):** TrajectDB measurements below are **local disk** runs at **1M (or 10M) rows** on macOS (kernel page cache not dropped unless explicitly noted). The `hippo-20261105` columns are published **1,000,000,000-row (1B) S3 (`us-east-1`)** runs on `m8gd.4xlarge` (16 vCPU ARM64, 64 GiB RAM, 61–64 segments / 16 shards, restart + OS page-cache drop before every query). Local 1M/10M latencies are shown alongside 1B S3 references solely to track TrajectDB's optimization progress and highlight architectural bottlenecks — **never** as direct 1:1 1B S3 latency claims.

- **Exact 57-shared `hippo-20261105` Query IDs:** `Q01, Q02, Q03, Q04, Q05, Q06, Q07, Q08, Q09, Q10, Q11, Q12, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21, Q25, Q26, Q27, Q28, Q29, Q30, Q31, Q32, Q54, Q55, Q56, Q57, Q58, Q60, Q61, Q62, Q63, Q64, Q65, Q66, Q67, Q68, Q69, Q70, Q71, Q72, Q73, Q74, Q75, Q76, Q77, Q78, Q79, Q80, Q81, Q82, Q83`

## 1. Run Summary, Scale, Cache State & S3 I/O

| Engine / Run | Scale & Layout | Cache / Restart State | Supported | 57-Shared Cold gm | 57-Shared Hot gm | All-Supported Cold gm | Cold S3 GETs / GiB (57) | Hot S3 GETs / GiB (57) |
|---|---|---|---:|---:|---:|---:|---:|---:|
| **TrajectDB `m1_m3_trajectdb_1m`** | 1,000,000 rows · local_disk · ? seg · 23.93 MiB | single-process Try 1 only (in-process caches warm across queries) | 92/92 | **16.45 ms** | N/A | **24.67 ms** | local disk | local disk |
| **TrajectDB `m2_ctidx_trajectdb_1m`** | 1,000,000 rows · local_disk · ? seg · 45.69 MiB | WARNING: single-process warm; Tries 2-3 HIT HTTP query_cache (~0.25 ms) — NOT uncached hot! | 92/92 | **1.86 ms** | 0.23 ms (CACHED!) | **2.84 ms** | local disk | local disk |
| **TrajectDB `m2_ctidx_trajectdb_1m_uncached`** | 1,000,000 rows · local_disk · 1 seg · 45.69 MiB | cold=query (os_drop=False); hot=uncached (query_cache_hits=0) | 92/92 | **3.45 ms** | 2.24 ms | **4.91 ms** | local disk | local disk |
| **TrajectDB `m2_ctidx_trajectdb_1m_multiseg_uncached`** | 1,000,000 rows · local_disk · 66 seg · 66.08 MiB | cold=round (os_drop=False); hot=uncached (query_cache_hits=0) | 92/92 | **1.58 ms** | 1.35 ms | **2.42 ms** | local disk | local disk |
| Datadog BYOC 0.1.36 | 1B · S3 (us-east-1) · 64 splits · 42.1 GiB | Cold: restart+drop; Hot: S3 re-read (footer cache only) | 77/92 | 515.2 ms | 344.4 ms | 588.3 ms | 26,384 / 35.36 GiB | 22,735 / 34.58 GiB |
| ClickHouse 26.10 | 1B · S3 (us-east-1) · 61 parts · 58.1 GiB | Cold: restart+drop; Hot: S3 re-read (mark/hdr cache only) | 70/92 | 1343.4 ms | 904.1 ms | 1747.9 ms | 64,111 / 47.74 GiB | 53,791 / 47.46 GiB |
| OpenSearch 3.8 | 1B · S3 (us-east-1) · 16 shards · 80.0 GiB | Cold: S3 snapshot; Hot: LOCAL file cache (0 S3 GETs!) | 83/92 | 6089.5 ms | 265.6 ms * | 6947.8 ms | 10,596 / 82.78 GiB | 0 / 0.00 GiB |
| DuckDB 2.0 | 1B · S3 (us-east-1) · sorted Parquet · 24.7 GiB | Cold/Hot: S3 re-read (no data cache, footer cached) | 70/92 | 7768.7 ms | 6683.3 ms | 8525.5 ms | 401,572 / 332.89 GiB | 400,944 / 331.65 GiB |

*Note on hippo-20261105 Hot Geomean:* Computed from `min(try2, try3)` of the published per-try medians (`hippo-20261105/README.md` notes this differs by ~2% from the median of per-round `min(try2, try3)` — e.g. Datadog BYOC `344.4 ms` here vs `338 ms` in README, ClickHouse `904.1 ms` vs `894 ms`). OpenSearch `*` hot tries read its local 8 MiB file cache (`0` S3 GETs), so only its cold try is S3-comparable.

## 2. Per-Group Geomean (ms) — Cold & Uncached Hot

| Query Group | `m1_m3_trajectdb_1m` Cold | `m2_ctidx_trajectdb_1m` Cold | `m2_ctidx_trajectdb_1m_uncached` Cold | `m2_ctidx_trajectdb_1m_uncached` Hot (uncached) | `m2_ctidx_trajectdb_1m_multiseg_uncached` Cold | `m2_ctidx_trajectdb_1m_multiseg_uncached` Hot (uncached) | Datadog 1B S3 Cold | Datadog 1B S3 Hot | ClickHouse 1B S3 Cold | ClickHouse 1B S3 Hot | OpenSearch 1B S3 Cold | OpenSearch 1B S3 Hot | DuckDB 1B S3 Cold | DuckDB 1B S3 Hot |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 57 Shared (all 4 hippo engines) | 16.45 ms | 1.86 ms | 3.45 ms | 2.24 ms | 1.58 ms | 1.35 ms | 515.2 ms | 344.4 ms | 1343.4 ms | 904.1 ms | 6089.5 ms | 265.6 ms | 7768.7 ms | 6683.3 ms |
| All 92 queries | 24.67 ms | 2.84 ms | 4.91 ms | 3.31 ms | 2.42 ms | 2.10 ms | 588.3 (77/92) | 423.0 (77/92) | 1747.9 (70/92) | 1230.1 (70/92) | 6947.8 (83/92) | 216.0 (83/92) | 8525.5 (70/92) | 7476.8 (70/92) |
| Q01–Q32 Count (28 shared) | 11.51 ms | 0.83 ms | 1.75 ms | 1.04 ms | 1.72 ms | 1.48 ms | 411.7 ms | 247.4 ms | 1541.8 ms | 1094.6 ms | 4955.8 ms | 246.7 ms | 12683.5 ms | 11913.6 ms |
| Q01–Q32 Count (all 32) | 12.56 ms | 0.87 ms | 1.81 ms | 1.08 ms | 1.79 ms | 1.55 ms | 408.2 (29/32) | 250.5 (29/32) | 1861.3 (31/32) | 1362.8 (31/32) | 5661.3 ms | 236.9 ms | 14075.6 (31/32) | 13282.4 (31/32) |
| Q33–Q53 Top-K BM25 (21) | 35.91 ms | 5.51 ms | 8.73 ms | 6.24 ms | 5.90 ms | 5.09 ms | 904.2 (19/21) | 790.8 (19/21) | N/A | N/A | 8330.7 ms | 129.9 ms | N/A | N/A |
| Q54–Q67 Group-By (13 shared) | 20.74 ms | 1.59 ms | 2.80 ms | 1.94 ms | 1.83 ms | 1.61 ms | 546.3 ms | 387.5 ms | 1160.4 ms | 820.2 ms | 7347.5 ms | 1195.5 ms | 12245.0 ms | 11757.1 ms |
| Q54–Q67 Group-By (all 14) | 22.89 ms | 1.53 ms | 2.73 ms | 1.85 ms | 1.87 ms | 1.66 ms | 546.3 (13/14) | 387.5 (13/14) | 1403.8 ms | 1015.8 ms | 7746.7 ms | 1033.6 ms | 13289.4 ms | 12785.9 ms |
| Q68–Q75 Recent ORDERED (8) | 23.22 ms | 14.92 ms | 21.16 ms | 15.76 ms | 2.00 ms | 1.54 ms | 1480.0 ms | 1383.7 ms | 1566.6 ms | 997.7 ms | 9301.9 ms | 81.00 ms | 2999.6 ms | 2229.8 ms |
| Q76–Q83 Recent UNORDERED (8) | 27.96 ms | 5.09 ms | 8.47 ms | 6.03 ms | 0.71 ms | 0.65 ms | 357.3 ms | 225.4 ms | 902.3 ms | 491.3 ms | 6042.0 ms | 97.84 ms | 1727.4 ms | 1057.8 ms |
| Q84–Q92 Self-Join (9) | 120.3 ms | 14.01 ms | 18.76 ms | 14.99 ms | 4.52 ms | 4.32 ms | N/A | N/A | 3928.1 ms | 3170.0 ms | N/A | N/A | 7949.6 ms | 7476.1 ms |

## 2b. hippo-20261105 1B S3 Reference — Cold S3 GETs & Bytes Read by Group

| Query Group | Datadog BYOC (64 splits) | ClickHouse (61 parts) | OpenSearch (16 shards) | DuckDB (sorted Parquet) |
|---|---:|---:|---:|---:|
| 57 Shared (all 4 hippo engines) | 26,384 / 35.36 GiB | 64,111 / 47.74 GiB | 10,596 / 82.78 GiB | 401,572 / 332.89 GiB |
| All 92 queries | 37,589 / 54.80 GiB (77/92) | 119,782 / 84.33 GiB (70/92) | 17,247 / 134.74 GiB (83/92) | 521,798 / 457.32 GiB (70/92) |
| Q01–Q32 Count (28 shared) | 13,036 / 7.56 GiB | 37,612 / 29.46 GiB | 4,339 / 33.90 GiB | 248,202 / 153.65 GiB |
| Q01–Q32 Count (all 32) | 13,482 / 7.70 GiB (29/32) | 50,264 / 43.62 GiB (31/32) | 5,995 / 46.84 GiB | 275,514 / 170.60 GiB (31/32) |
| Q33–Q53 Top-K BM25 (21) | 10,759 / 19.30 GiB (19/21) | N/A | 4,587 / 35.84 GiB | N/A |
| Q54–Q67 Group-By (13 shared) | 6,010 / 10.84 GiB | 9,693 / 11.54 GiB | 2,282 / 17.83 GiB | 116,086 / 124.39 GiB |
| Q54–Q67 Group-By (all 14) | 6,010 / 10.84 GiB (13/14) | 20,469 / 18.57 GiB | 2,690 / 21.02 GiB | 125,255 / 133.43 GiB |
| Q68–Q75 Recent ORDERED (8) | 4,191 / 16.29 GiB | 7,830 / 3.91 GiB | 2,630 / 20.55 GiB | 25,115 / 37.11 GiB |
| Q76–Q83 Recent UNORDERED (8) | 3,147 / 0.67 GiB | 8,976 / 2.84 GiB | 1,345 / 10.51 GiB | 12,169 / 17.74 GiB |
| Q84–Q92 Self-Join (9) | N/A | 32,243 / 15.39 GiB | N/A | 83,745 / 98.44 GiB |

## 3. Bottleneck Breakdown for `m2_ctidx_trajectdb_1m_multiseg_uncached`

### Q68–Q75 Recent ORDERED (`ORDER BY Timestamp DESC LIMIT 100`)
- Cold: geomean=2.00 ms | median=2.32 ms | mean=2.24 ms | max=4.31 ms
- Hot (uncached): geomean=1.54 ms | median=1.83 ms | mean=1.68 ms | max=2.49 ms

| QID | Filter | Detail | Cold (ms) | Hot Uncached (ms) |
|---|---|---|---:|---:|
| Q68 | `and,window` | rows=100 | 4.31 | 1.68 |
| Q70 | `term,window` | rows=100 | 2.81 | 2.24 |
| Q71 | `phrase,window` | rows=100 | 2.81 | 2.49 |
| Q75 | `or,window` | rows=100 | 2.43 | 2.31 |
| Q74 | `regexp,window` | rows=100 | 2.20 | 1.99 |
| Q69 | `or,window` | rows=100 | 1.19 | 0.80 |
| Q73 | `window` | rows=100 | 1.15 | 1.06 |
| Q72 | `and,window` | rows=100 | 1.01 | 0.85 |

### Q84–Q92 TraceId Self-Join (`COUNT(DISTINCT a.TraceId)`)
- Cold: geomean=4.52 ms | median=4.40 ms | mean=4.61 ms | max=6.85 ms
- Hot (uncached): geomean=4.32 ms | median=4.34 ms | mean=4.40 ms | max=6.76 ms

| QID | Filter | Detail | Cold (ms) | Hot Uncached (ms) |
|---|---|---|---:|---:|
| Q88 | `and` | count=5192 | 6.85 | 6.76 |
| Q84 | `term` | count=5308 | 5.05 | 3.56 |
| Q86 | `phrase` | count=5308 | 4.93 | 4.88 |
| Q89 | `or` | count=10742 | 4.64 | 4.39 |
| Q90 | `and` | count=6768 | 4.40 | 4.09 |
| Q92 | `prefix` | count=8774 | 4.33 | 4.35 |
| Q87 | `regexp` | count=8774 | 4.32 | 4.34 |
| Q85 | `or` | count=5308 | 3.61 | 3.83 |
| Q91 | `term` | count=5308 | 3.37 | 3.43 |

### Top 15 Slowest Queries Overall (`m2_ctidx_trajectdb_1m_multiseg_uncached` Cold)

| Rank | QID | Task | Filter | Detail | Cold (ms) | Hot Uncached (ms) |
|---:|---|---|---|---|---:|---:|
| 1 | Q46 | top_k | `regexp` | rows=100 | 11.50 | 8.01 |
| 2 | Q34 | top_k | `term` | rows=100 | 9.34 | 4.55 |
| 3 | Q49 | top_k | `fuzzy` | rows=100 | 8.48 | 7.53 |
| 4 | Q42 | top_k | `or,minmatch` | rows=100 | 8.29 | 7.81 |
| 5 | Q51 | top_k | `phrase,or` | rows=100 | 7.84 | 7.18 |
| 6 | Q88 | join | `and` | count=5192 | 6.85 | 6.76 |
| 7 | Q44 | top_k | `phrase` | rows=100 | 6.82 | 5.71 |
| 8 | Q50 | top_k | `like` | rows=100 | 6.48 | 6.31 |
| 9 | Q48 | top_k | `fuzzy` | rows=100 | 6.29 | 6.34 |
| 10 | Q52 | top_k | `and,negation` | rows=100 | 5.91 | 5.25 |
| 11 | Q35 | top_k | `term` | rows=100 | 5.70 | 3.65 |
| 12 | Q45 | top_k | `phrase` | rows=100 | 5.49 | 5.04 |
| 13 | Q33 | top_k | `term` | rows=100 | 5.40 | 4.07 |
| 14 | Q38 | top_k | `and` | rows=100 | 5.40 | 4.36 |
| 15 | Q39 | top_k | `or` | rows=100 | 5.29 | 5.05 |

