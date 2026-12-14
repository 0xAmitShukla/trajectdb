# JSONBench

> **Historical measurement**
>
> [Archived scorecard and hardware](https://github.com/future-agi/trajectdb/blob/main/benchmarks/jsonbench/SCORECARD_100M_GCP.md) · [Report dates and source revisions](results-summary.md)
>
> DuckDB ran locally with native JSON and shredded structures. Published ClickHouse results use different hardware. The report distinguishes per-query cache resets from warm trials.

## Interpret the result

The input contains split-line records. Reconcile the loaded population and compare each query result against both representations before interpreting timings.

## Reproduction

From the repository root, inspect the input, output and cache options before allocating storage. See [methodology](methodology.md) for checks to record with a fresh run.

<!-- illustrative -->
```bash
cargo run --locked --release --example jsonbench_100m -- --help
```

Use the [runner](https://github.com/future-agi/trajectdb/blob/main/examples/jsonbench_100m.rs) with a separate input directory and empty data directory. Record rejected input lines.

## Limits

The report does not pin every implementation or environment detail. Retain raw trials and a separate correctness verdict when repeating this workload.

## Not supported

The historical comparison does not predict latency on other hardware.
