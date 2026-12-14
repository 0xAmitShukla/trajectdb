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

## Limits

The report does not pin every implementation or environment detail. Retain raw trials and a separate correctness verdict when repeating this workload.

## Not supported

The historical comparison does not predict latency on other hardware.
