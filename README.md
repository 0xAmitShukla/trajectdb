# TrajectDB

[![CI](https://github.com/future-agi/trajectdb/actions/workflows/ci.yml/badge.svg)](https://github.com/future-agi/trajectdb/actions/workflows/ci.yml)
[Documentation](docs/README.md) · [Quickstart](docs/getting-started/quickstart.md) · [Release notes](CHANGELOG.md) · [Security policy](SECURITY.md)

TrajectDB is a database for traces, agent trajectories, evaluation scores and
application tables. Ingest traces over OTLP, inspect individual calls with SQL
and search text or vectors. Use the [compatibility matrix](docs/reference/compatibility.md)
to check a client or plan a migration.

## Start on loopback

### Getting TrajectDB

A source checkout, stable Rust and a C toolchain are enough to build locally.
See [installation](docs/getting-started/installation.md) for build and platform requirements.

Each tagged [GitHub release](https://github.com/future-agi/trajectdb/releases)
attaches `trajectdb` and `trajectdb-edge` archives for Linux amd64/arm64 and
macOS arm64, the WebAssembly package, the Studio files and `SHA256SUMS.txt`.
The release workflow also pushes the container image `ghcr.io/future-agi/trajectdb:<tag>`.
Install the Python and TypeScript SDKs from a checkout and the Go SDK with
`go get`. See [release artifacts and SDKs](docs/getting-started/access.md) for the commands.

### Run a local server

The default build enables 12 direct dependencies and scans the root
[Cargo.lock](Cargo.lock) (`ring` and `zstd-sys` are transitive; [`deny.toml`](deny.toml)
ignores `RUSTSEC-2026-0543` for `chrono`, and unshipped dev tooling under `fuzz/` is excluded).
The Linux release links glibc. See [Cargo.toml](Cargo.toml). From the repository root,
build once and add the binary directory to this shell.

<!-- illustrative -->
```bash
cargo build --locked --release --bin trajectdb
export PATH="$PWD/target/release:$PATH"
```

Use a fresh directory for the demo. Run the next three blocks in the same Bash session. **With no authentication configured, anyone
who can reach these listeners has administrator access.** Only use this on a
trusted, isolated machine. See [enable authentication](docs/getting-started/quickstart.md#enable-authentication).

<!-- test -->
```bash
work="$(mktemp -d)"
trajectdb serve --data "$work/data" --bind 127.0.0.1:4318 \
  --grpc-bind 127.0.0.1:4317 --pg-bind 127.0.0.1:5432 \
  --clickhouse-tcp-port 9000 --wal-fsync-every 1 >"$work/server.log" 2>&1 &
pid=$!
curl --retry 20 --retry-connrefused --retry-delay 1 -fsS http://127.0.0.1:4318/readyz
kill -0 "$pid"
trajectdb query --url http://127.0.0.1:4318 "SELECT count(*) AS spans FROM spans"
```

The [quickstart](docs/getting-started/quickstart.md) walks through ingest and
authentication. For Python's native ClickHouse client, install
`python3 -m pip install 'clickhouse-driver[lz4]'` before using `compression="lz4"`.

### Try a rollup and a residency policy

Run these against the fresh local server. The rollup groups new spans into
hourly buckets. An empty result is expected before ingest. The policy applies
to the example tenant and is removed after inspection.

<!-- test -->
```bash
trajectdb query --url http://127.0.0.1:4318 \
  "CREATE ROLLUP VIEW hourly_model_stats BUCKET 1h GROUP BY model METRICS COUNT(*), SUM(cost_usd), DDSKETCH(duration_ms), HLL(trace_id)"
trajectdb query --url http://127.0.0.1:4318 "SELECT * FROM rollup('hourly_model_stats')"
trajectdb query --url http://127.0.0.1:4318 \
  "SET GEO RESIDENCY POLICY 'eu_enterprise' REGION 'eu-west-1' ALLOWED 'eu-central-1' MODE STRICT"
trajectdb query --url http://127.0.0.1:4318 "SHOW GEO RESIDENCY POLICIES"
trajectdb query --url http://127.0.0.1:4318 "DROP GEO RESIDENCY POLICY 'eu_enterprise'"
```

### Check a signed report and an offline backup

The CLI fetches the compliance report online. For this disposable instance,
save its public key once and pass that file to the verifier. For a deployed
server, confirm the key with the operator over a separate trusted channel before
pinning it and use TLS plus admin authentication. Refresh only on verified rotation.

Online `backup --url` requires authentication (`--api-keys-file` or `TRAJECTDB_API_KEYS`)
and writes under `<data_dir>/backups/<name>`. Stop the unauthenticated demo node
first to take and verify an offline backup with `--data-dir`.

<!-- test -->
```bash
curl -fsS http://127.0.0.1:4318/api/v1/security/attestation-key -o "$work/attestation_pk.json"
trajectdb verify-compliance --url http://127.0.0.1:4318 --public-key "$work/attestation_pk.json" > "$work/verification.txt"
grep "^Signature Verified:" "$work/verification.txt"
kill "$pid"
wait "$pid" || true
unset pid
trajectdb backup --data-dir "$work/data" --out "$work/backup"
trajectdb verify-backup --backup "$work/backup"
```

### Query trajectories across spans and Parquet

Join live spans with external Parquet files using `TRAJECTORY` pattern matching:

<!-- illustrative -->
```sql
SELECT s.trace_id, s.model, e.score
FROM spans AS s
JOIN parquet('/data/lake/evals/') AS e ON s.trace_id = e.trace_id
WHERE s.TRAJECTORY 'AGENT -> TOOL(ERROR) >> LLM' AND e.score >= 0.85
LIMIT 20;
```

## Other deployment options

See [Docker with TLS and keys](docs/getting-started/installation.md#docker-with-tls-and-api-keys)
or [Kubernetes prerequisites](docs/operations/kubernetes.md). The default chart
uses one pod per data shard. Restarting it interrupts access to that shard.
Review [upgrades and rollback](docs/operations/upgrades.md) before changing a cluster.

**Read replica.** Set `OBJECT_STORE` to an existing authorized object store URI
and adjust the prefixes to match your writers. The disk cache size is in MiB.

<!-- illustrative -->
```bash
trajectdb reader --object-store "${OBJECT_STORE:?provide the store URI}" \
  --object-store-prefixes cluster-v3/shard-0,cluster-v3/shard-1 \
  --nvme-cache-dir "$HOME/.cache/trajectdb" --nvme-cache-mb 16384 \
  --manifest-poll-ms 1000 --bind 127.0.0.1:4319
```

**Studio.** Run from the root of a clone, `./scripts/install.sh --with-studio`
downloads and checks the release binary, then copies Studio from the clone with
no checksum. Run from any other directory, it also downloads Studio for the
release tag and checks the binary and Studio before installing either. Prebuilt
targets are Linux amd64/arm64 and macOS arm64.
Use a [release with Studio checksums](docs/getting-started/access.md) or build
from a trusted checkout as below, including on Intel macOS. Launch the server
in a separate terminal before opening Studio.

<!-- illustrative -->
```bash
export PATH="$HOME/.local/bin:$PATH"
TRAJECTDB_URL=http://127.0.0.1:4318 ./studio/install.sh --launch
```

**Embedded Python.** `trajectdb.open()` requires a native library separate
from the Python wheel. Build it with `cargo build --locked --release --lib`
and set `TRAJECTDB_LIB_PATH` as shown in [embedded mode](docs/getting-started/embedded.md).
Single-file `.tdb` bundles have a [16 GiB uncompressed limit](include/trajectdb.h).
Use directory mode for larger databases. Preserve the working directory reported
by a failed close until the data has been recovered.

## Verified same-VM benchmarks

All rows below ran on one `GCP n2d-standard-32` host (32 vCPU AMD EPYC 7B13, 125 GiB RAM, Local SSD) with the TrajectDB SQL result cache disabled or bypassed. Result-cache hit counts are recorded for TrajectDB only: `query_cache_hits: 0` in the ClickBench and TPC-H artifacts, `total_cache_hits_delta: 0` in the Multi-Agent artifact (read by a harness collector that at the time also reported `0` when `/metrics` could not be read; the harness now aborts instead), and `coord_query_cache_hits_delta: 0` in the cluster artifact. The soak artifact records `query_cache: false` but no hit count. No artifact records a comparator hit count (ClickHouse `query_cache_hits_delta: null`; the harness never sets ClickHouse `use_query_cache`, and the ClickHouse server profile is not in this repository). The **ClickBench** artifact records `drop_os_caches: true` (Linux OS page caches dropped before cold trials); the **TPC-H** artifact does not record whether OS caches were dropped; the **Multi-Agent 1M Hot SSD** run executed hot targets immediately after ingest with **no OS page-cache drop** (`caches_dropped: []` on both engines), so its first column is a **1st run (warm OS cache)** rather than a cache-dropped cold trial. See [benchmark results](docs/benchmarks/results-summary.md) and [methodology](docs/benchmarks/methodology.md) for full details and reproduction commands.

| Workload and artifact | Comparator | Cache drop | Result check | TrajectDB (latency · storage · load/ingest) | Comparator (latency · storage · load/ingest) |
| --- | --- | --- | --- | --- | --- |
| [ClickBench 100M (43Q)](benchmarks/clickbench/gcp_100m_n2d_standard_32.json) | DuckDB 2.0.1 (same VM) | Yes (OS caches dropped) | **43 / 43 PASS** vs DuckDB: `34` exact; `8` tie-break and `1` unordered-`LIMIT` matches where the SQL leaves row order open | 55.29 s / 6.06 s cold/hot sum · 10.03 GiB · load not captured (`null`) | 84.40 s / 11.58 s cold/hot sum · 18.10 GiB · 79.76 s load |
| [TPC-H SF10 (22Q)](benchmarks/tpch/gcp_sf10_n2d_standard_32.json) | DuckDB 2.0.1 (same VM) | Not recorded in artifact | **22 / 22 PASS** vs DuckDB (`max_rel_err <= 3.41e-15`) | 19.00 s / 1.12 s cold/hot sum · 2.01 GiB · load not captured (`null`) | 26.90 s / 1.77 s cold/hot sum · 2.62 GiB · 19.24 s load |
| [Multi-Agent 1M Hot SSD (24Q)](benchmarks/prod_200x_suite/gcp_1m_hot_n2d_standard_32.json) | ClickHouse (same VM; version not recorded in artifact) | **No** (`caches_dropped: []`, warm OS cache) | **24 / 24 PASS** for both engines vs precomputed ground truth, tolerance-checked: counts exact, float aggregates within `1e-3` relative, P50/P95/P99 and `uniq` within `3%` (each with a small absolute floor) | 7.14 ms 1st-run / 2.88 ms warm P50 · 3.315 GB (`0.83x`) · 153.6 s ingest | 12.96 ms 1st-run / 13.44 ms warm P50 · 0.117 GB (`23.65x`) · 12.2 s ingest (`spans_hot`) |
| [64-Client Soak](benchmarks/soak/gcp_soak_64_n2d_standard_32.json) / [Cluster](benchmarks/cluster/gcp_multinode_n2d_standard_32.json) | None (standalone operational runs) | N/A | `0` errors, exact | 643.4 QPS soak / 3,532.3 QPS cluster | None (soak: `query_cache: false`, no hit count recorded; cluster: `coord_query_cache_hits_delta: 0`) |

**Trade-offs and measurement notes:** On the synthetic `--compact-payloads` Multi-Agent 1M Hot SSD run, ClickHouse stored ~28x less on disk (`0.117 GB` / `23.65x` vs TrajectDB `3.315 GB` / `0.83x` over `2.76 GB` raw) and recorded a shorter ingest time (`12.2 s` vs `153.6 s`), but the two figures time different work: ClickHouse's is the `spans_hot` INSERT plus `OPTIMIZE TABLE ... FINAL` only (the `scores_hot` load is not timed), while TrajectDB's is the offline `bulk-convert` elapsed time, which also converts scores when they are supplied, so no like-for-like ratio is claimed, and TrajectDB peak RSS was not captured (`0.0 MiB` in artifact vs ClickHouse `4,786 MiB`). TrajectDB `load_secs` was `null` (not captured during `--skip-load` query sweeps) in both `n2d-standard-32` ClickBench and TPC-H JSONs; on the earlier measured `c4a-standard-16` TPC-H SF10 run ([SCORECARD_SF10_GCP.md](benchmarks/tpch/SCORECARD_SF10_GCP.md)), DuckDB loaded SF10 faster (`13.71 s` / `4.08 GiB` load RSS vs TrajectDB `20.67 s` / `9.96 GiB` load RSS).

## Next steps

- [Use the Python](sdk/python/README.md), [TypeScript](sdk/typescript/README.md), [Go](sdk/go/README.md) or [WebAssembly](sdk/wasm/README.md) SDK.
- Check the [durability contract](docs/architecture/durability.md) and [limits](docs/reference/limits.md) before choosing a storage mode.
- Review [ClickHouse migration](docs/MIGRATION_CLICKHOUSE.md) or [PostgreSQL mirroring](docs/guides/postgresql-cdc.md).
- Compare [benchmark results](docs/benchmarks/results-summary.md) using the [benchmark methodology](docs/benchmarks/methodology.md).
- Read the [contribution guide](CONTRIBUTING.md) and [Apache License](LICENSE).
