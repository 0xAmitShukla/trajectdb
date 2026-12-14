# Multi-agent workload: TrajectDB and ClickHouse

This suite runs a synthetic multi-agent telemetry workload against TrajectDB and ClickHouse on the same virtual machine. The harness is in [`benchmarks/prod_200x_suite/`](https://github.com/future-agi/trajectdb/tree/main/benchmarks/prod_200x_suite).

`gen_200x_dataset.py` generates spans, evaluation scores and ground truth. `clickhouse_200x_setup.py` loads ClickHouse. `bench_200x_vs_clickhouse.py` runs the queries, checks each result and writes the JSON report.

Every figure on this page comes from one committed report, [gcp_1m_hot_n2d_standard_32.json](https://github.com/future-agi/trajectdb/blob/main/benchmarks/prod_200x_suite/gcp_1m_hot_n2d_standard_32.json). Names in code font are keys in that file.

## Run metadata {#metadata}

Recorded in [gcp_1m_hot_n2d_standard_32.json](https://github.com/future-agi/trajectdb/blob/main/benchmarks/prod_200x_suite/gcp_1m_hot_n2d_standard_32.json):

| Field | Value |
| --- | --- |
| Report time | 2026-12-13T15:01:38Z (`generated_at_utc`) |
| Hardware | GCP n2d-standard-32 (32 vCPU AMD EPYC 7B13, 125 GiB RAM, Local SSD) (`hardware_spec`) |
| Dataset | 1,000,000 spans and 200,000 evaluation scores in 4 shards, compact payloads, seed 20261203 (`dataset_meta`) |
| Raw size | 2.76 GB of JSON (`raw_gb`) |
| Tenancy | 16 orgs, 48 workspaces, 64 customers and 100 projects, plus 20 monster traces (`hierarchy_counts`, `monster_trace_count`) |
| Targets | TrajectDB on local SSD (`traject_hot`) and ClickHouse on local SSD (`ch_hot`). The report has no object-store target results. |
| Engine versions | Not recorded in the report |
| SQL result cache | TrajectDB queries carry per-query SQL nonces (`uncached`), and the TrajectDB cache-hit delta is 0 (`total_cache_hits_delta`). The harness collector that read it also returned 0 when topology or `/metrics` could not be read, so the 0 does not by itself prove the counters were read; the harness now aborts an uncached run when any coordinator or shard-replica counter is unreadable. The harness adds no nonces to ClickHouse queries, and the report records no ClickHouse hit count (`query_cache_hits_delta` is null). |
| OS page cache | Not dropped on either target (`caches_dropped` is empty) |

## Results {#results}

Each latency summarizes all queries of one target (`summary_latency`). The report stores the first execution of each query under `cold_*` keys. No cache drop ran, so this page calls it the first run, not a cold-cache trial. Warm figures summarize the repeated executions of each query (`warm_runs_ms`).

Measured in [gcp_1m_hot_n2d_standard_32.json](https://github.com/future-agi/trajectdb/blob/main/benchmarks/prod_200x_suite/gcp_1m_hot_n2d_standard_32.json):

| Metric | TrajectDB (`traject_hot`) | ClickHouse (`ch_hot`) |
| --- | --- | --- |
| Ground-truth checks passed (`parity_passed` of `parity_total`) | 24 of 24 | 24 of 24 |
| First run P50 / P95 | 7.14 / 22.14 ms | 12.96 / 64.48 ms |
| First run mean | 9.62 ms | 19.54 ms |
| Warm P50 / P95 | 2.88 / 7.23 ms | 13.44 / 39.79 ms |
| Warm mean | 3.5 ms | 17.0 ms |
| Stored size and ratio to raw (`stored_gb`, `compression_ratio`) | 3.315 GB (0.83x) | 0.117 GB (23.65x) |
| Storage source (`storage_sources`) | `bulk-convert` report `compressed_bytes` | `system.parts` active parts `bytes_on_disk` |
| Load time (`ingest_elapsed_secs`) | 153.648 s, offline `bulk-convert` | 12.212 s, `spans_hot` INSERT and `OPTIMIZE ... FINAL` |
| Peak RSS (`peak_rss_mib`) | Not captured (0.0, no nodes sampled) | 4,786.11 MiB |
| Concurrency stress (`cat_d_stress`) | Not run | Not run |

The checker in `bench_200x_vs_clickhouse.py` requires exact counts and token sums. It compares floating-point sums, averages and sketch quantiles within relative or absolute tolerances, so a pass is not bit-for-bit equality. The pairwise comparison of the two engines recorded no mismatches (`pairwise_parity`).

The two load times measure different work, so no ratio is given. The TrajectDB time is the whole offline conversion, which also converts the scores when they are supplied. It runs offline through in-process shard writers with a buffered WAL, not through an ingest endpoint, so it does not measure ingest. The ClickHouse time covers the `spans_hot` load and its `OPTIMIZE` only. The `scores_hot` load is not timed.

The report also contains cost projections (`tco_projections`). They extrapolate the measured sizes linearly and are not measurements, so this page does not cite them.

## Runs without a committed report {#not-archived}

Earlier revisions of this page reported a larger multi-agent run of about ten million spans, an object-store run of one billion spans, concurrency stress results, cost projections and component microbenchmarks (vector search, embedded files, edge builds, encryption, streaming ingest and others). No raw report for those runs is committed under `benchmarks/`, so their figures were removed. Re-run the workload and commit its JSON report before citing them again.

## Reproduce {#reproduce}

1. Generate the dataset and ground truth with `gen_200x_dataset.py`, using the `dataset_meta` values above.
2. Load ClickHouse from the same files with `clickhouse_200x_setup.py`.
3. Convert the same files with `trajectdb bulk-convert`, keep its JSON report and start TrajectDB on the converted data.
4. Run `bench_200x_vs_clickhouse.py`. Pass `--traject-bulk-report` and `--ch-load-stats` so the report records stored sizes and load times for both engines.
5. Commit the JSON report under `benchmarks/prod_200x_suite/` and link it from this page.

Each script lists its options with `--help`. The harness clears caches only for the object-store (`*_cold`) targets, and drops the OS page cache only when `--drop-os-caches` is set.

## Limits {#limits}

- The data is synthetic and uses compact payloads. Storage ratios on this data do not predict ratios on real payloads.
- This is one run on one virtual machine, with local-SSD targets only. There are no object-store, cold-cache or concurrency results.
- The report does not record either engine version.
- TrajectDB memory use was not sampled.
- The target label in the report reads `8-Shard`, while `dataset_meta` records 4 shards. The harness hard-coded that label; it now records the live coordinator shard count as `traject_shard_count` and builds the label from it.

## Not supported {#not-supported}

This report does not establish performance at a larger scale, on object storage, under concurrent load or for a different query mix.
