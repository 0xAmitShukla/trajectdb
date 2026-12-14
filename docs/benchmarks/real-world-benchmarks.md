# Public dataset harness

> **Reproduction status**
>
> The [dataset runner](https://github.com/future-agi/trajectdb/blob/main/deploy/benchmarks/bench_real_world_datasets.py) is available. No complete historical report with the machine, binary and cache counters for these measurements is linked here. This page reports no timings.

## Inputs and execution

Review the runner’s dataset sources, licenses, expected hashes, dependency requirements and storage paths. Use a dedicated scratch volume and isolate test data from application workloads. The runner can download external inputs. Inspect the CLI before choosing an input and record the exact revision.

<!-- illustrative -->
```bash
python3 deploy/benchmarks/bench_real_world_datasets.py --help
```

## Verification

Record accepted rows, rejected records and the final stored population for each dataset. Retain raw results and query plans, the binary digest, transport, cache-hit deltas and cold versus warm procedure. Review [methodology](methodology.md) before comparing an additional engine.

## Limits

Hardware, input availability and authentication requirements depend on the selected sources.

## Not supported

A dataset download alone does not measure query performance.

## Live multimodal lossless codec benchmark

To repeat the synthetic codec workload against a local build, run from the repository root:

<!-- illustrative -->
```bash
python3 deploy/benchmarks/bench_lossless_codecs.py --profile balanced --binary target/release/trajectdb
```

The synthetic inputs in `deploy/benchmarks/bench_lossless_codecs.py` produced the following results on a local Darwin arm64 debug server with `--compression-profile balanced`, recorded in `deploy/benchmarks/codec_benchmark_results.json`:

| Synthetic input | Blob format or image codec | Raw bytes | Stored bytes | Raw / stored |
| :--- | :--- | ---: | ---: | ---: |
| Synthetic PNG (256x256 RGBA) | `png` | `4,279 B` | `4,481 B` | `0.95×` |
| JFIF header and synthetic bytes (32 KiB) | `jpeg` | `32,768 B` | `33,059 B` | `0.99×` |
| FastCDC 256 KiB Binary Blob (orig) | `unknown` | `262,144 B` | `263,274 B` | `1.00×` |
| FastCDC 256 KiB + 37B Prefix Shift | `unknown` | `262,181 B` | `18,278 B` | `14.34×` |
| 256 KiB Structured JSON Trace Log | `unknown` | `262,144 B` | `8,337 B` | `31.44×` |
| 256x256 RGBA8 UI Keyframe (TI01) | `ti01_lz4_fast` | `262,144 B` | `23,496 B` | `11.16×` |
| 256x256 RGBA8 +3% Next Frame (Delta 1) | `fd01_td01_lz4_fast` | `262,144 B` | `1,949 B` | `134.50×` |
| 256x256 RGBA8 +2% Frame (Delta 2) | `fd01_td01_lz4_fast` | `262,144 B` | `1,971 B` | `133.00×` |
| 256x256 RGBA8 +2% Frame (Delta 3) | `fd01_td01_lz4_fast` | `262,144 B` | `2,358 B` | `111.17×` |
| 256x256 RGBA8 +2% Frame (Delta 4) | `fd01_td01_lz4_fast` | `262,144 B` | `1,468 B` | `178.57×` |
| 256x256 RGB8 Camera Frame (TI01) | `ti01_zstd` | `196,608 B` | `3,425 B` | `57.40×` |
| 256x256 Gray16 Depth Map (TI01) | `ti01_zstd` | `131,072 B` | `2,273 B` | `57.66×` |

