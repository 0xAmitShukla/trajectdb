# VectorDBBench with Cohere

> **Historical measurement**
>
> [Archived scorecard and hardware](https://github.com/future-agi/trajectdb/blob/main/benchmarks/ann/SCORECARD_COHERE_1M_GCP.md) · [Report dates and source revisions](results-summary.md)
>
> TrajectDB and LanceDB ran embedded. Qdrant ran on the same host via gRPC. Vector measurements used a warmed index. The separate SQL run checked that the result cache had no hits.

## Interpret the result

Compare recall at a fixed probe budget and selectivity. The SQL sample has a different population and includes execution overhead absent from direct vector calls.

## Reproduction

From the repository root, inspect the input, output and cache options before allocating storage. See [methodology](methodology.md) for checks to record with a fresh run.

<!-- illustrative -->
```bash
python3 benchmarks/ann/run_ann_bench.py --help
```

The [Cohere runner](https://github.com/future-agi/trajectdb/blob/main/examples/vectordbbench_cohere_1m.rs) covers TrajectDB. The archived external harnesses are missing. The local ANN harness is a separate workload.

## Limits

The report does not pin every implementation or environment detail. Retain raw trials and a separate correctness verdict when repeating this workload.

## Not supported

The historical comparison does not predict latency on other hardware.
