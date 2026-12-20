# SearchBench

> **Historical measurement**
>
> [Archived scorecard and hardware](https://github.com/future-agi/trajectdb/blob/main/benchmarks/searchbench/SCORECARD_1B_GCP_V3_FINAL.md) · [Report dates and source revisions](results-summary.md)
>
> Datadog BYOC and ClickHouse on AWS were published external baselines. TrajectDB used Google Cloud Storage. The archived run mounted storage per query and disabled query and data block caches. Some index metadata survived warm attempts.

## Interpret the result

On the shared subset all measured TrajectDB requests were faster when cold times exclude the metadata mount that ran before every query (median 344.3 ms). The larger overlap includes slower cases. The full-scale result status is NO_ORACLE, so comparisons with previous TrajectDB output cannot establish independent parity.

## Reproduction

From the repository root, inspect the input, output and cache options before allocating storage. See [methodology](methodology.md) for checks to record with a fresh run.

<!-- illustrative -->
```bash
python3 benchmarks/searchbench/run_searchbench.py --help
```

The local runner uses a smaller input with an external oracle. Do not extrapolate its performance to the archived object-store run.

A new object-store run is committed as `benchmarks/searchbench/results/<YYYYMMDD>/<machine>.json` with the provenance block of `benchmarks/schema/bench_result_v2.json`. On the benchmark host, from the clean checkout the runner was built from, add the block to the runner's report:

<!-- illustrative -->
```bash
python3 benchmarks/searchbench/record_provenance.py --report ./searchbench_1b.json \
  --dataset queries=./queries.sql \
  --out-json benchmarks/searchbench/results/<YYYYMMDD>/<machine>.json
```

The block takes the binary's sha256, build commit, Cargo profile and argv from the report's `invocation` block, and the cold protocol from its `benchmark_config`; it adds the checkout's commit, the host and the sha256 of each input file. A report whose binary was built from another commit, or that records no `invocation`, no `benchmark_config` or no `query_cache_hits` counter, gets a block the schema rejects, so it cannot be committed as a result. The runner does not record a `query_cache_hits` counter yet, so its reports cannot be committed as results until it does.

## Limits

The report does not pin every implementation or environment detail. Retain raw trials and a separate correctness verdict when repeating this workload.

## Not supported

The historical comparison does not predict latency on other hardware.
