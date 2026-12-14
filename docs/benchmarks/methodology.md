# Benchmark methodology

## Read an archived result {#read}

[Results](results-summary.md) are historical observations. Use the linked JSON for individual query measurements and the report for hardware and workload details. A report date and the package version at commit time do not establish the execution timestamp or binary hash.

Separate results from the same machine from published measurements on another machine. Record CPU architecture, memory, local disks, cloud region, object-store class, client protocol, compression and engine versions. A library call and a network request have different costs.

## Reproduce a workload {#reproduce}

1. Choose a suite below. Pin the source revision, dependency lockfile, dataset checksum, runner arguments, query list and comparator version. Save these with the run timestamp and machine configuration.
2. Build both engines with comparable settings. Isolate the host, load identical data and check counts, types and order-sensitive results before timing.
3. Record result-cache, engine block-cache, filesystem-cache and remote-cache policies separately. Check cache-hit counters. Repeat the same cold and warm procedure on both systems.
4. Save every trial, timeout, error and parity verdict. Compare identical query sets and report excluded cases. Check recall against independent ground truth for approximate search.
5. Publish raw records alongside summaries. A geometric mean of query latencies, a sum of query times and a workload percentile answer different questions.

| Workload | Procedure |
| --- | --- |
| Search | [SearchBench](searchbench.md) |
| Analytics | [ClickBench](clickbench.md) and [TPC-H](tpch.md) |
| JSON | [JSONBench](jsonbench.md) |
| Vector and hybrid | [VectorDBBench](ann.md) |
| Distributed telemetry | [Multi-agent comparison](multi-agent-scale-vs-clickhouse.md) |
| Public data | [Dataset harness](real-world-benchmarks.md) |

## Limits

The repository does not contain every external harness or historic client configuration. Do not infer result correctness from latency or compare throughput across different recall thresholds.

## Not supported

Archived metrics cannot establish a capacity target or a current release ranking.
