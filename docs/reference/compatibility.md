# Compatibility

Check this matrix before selecting a package or switching a client. A successful handshake only tests connection setup. Validate parameter binding, types, ordering and failure behavior with the intended workload.

| Area | Evidence and scope | Before deployment |
| --- | --- | --- |
| OS and architecture | The [release job](https://github.com/future-agi/trajectdb/blob/main/.github/workflows/release.yml) defines the binary targets. See [installation](../getting-started/installation.md) for the package table. | Match OS, CPU and libc. Build from source for an unlisted target and run local tests. |
| ClickHouse clients | [Native protocol](https://github.com/future-agi/trajectdb/blob/main/src/server/clickhouse_tcp.rs) declares revisions 54405–54460 and identifies as 24.8.1.1. | Check the negotiated revision and compression with [client setup](../getting-started/connect.md). Review [SQL differences](sql-differences.md). |
| PostgreSQL drivers | [PGwire](../interfaces/pgwire-and-flight-sql.md) serves SQL clients. | Test prepared statements and the table kind used by transactions. |
| PostgreSQL logical replication | [pgoutput](https://github.com/future-agi/trajectdb/blob/main/src/streaming/pg_cdc.rs) targets PostgreSQL 15–17 (default `pgoutput` v1; optional streaming v2 and two-phase v3 options; `pgoutput` v4 parallel streaming is not supported). | Verify source version, slot configuration and [mirror restrictions](../guides/postgresql-cdc.md). Protocol decoding does not certify every server release. |
| OpenTelemetry semantic conventions | [OTLP mapping](../OTLP_COMPATIBILITY.md) specifies recognized attributes. No blanket semantic-convention version is guaranteed. | Compare exported fields and inspect partial success. |
| Kubernetes and Helm | The [chart](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/Chart.yaml) uses Helm chart API v2. It does not specify a Kubernetes version range. | Use Helm 3 or compatible tooling and validate rendered resources against the target API server and installed CRDs. |
| Python | [Package metadata](https://github.com/future-agi/trajectdb/blob/main/sdk/python/pyproject.toml) | Match the declared runtime and native architecture for embedded use. |
| TypeScript and Edge | [TypeScript metadata](https://github.com/future-agi/trajectdb/blob/main/sdk/typescript/package.json) and [WASM metadata](https://github.com/future-agi/trajectdb/blob/main/sdk/wasm/package.json) | Package runtime requirements can differ from the Node version needed to run uncompiled source tests. |
| Go | [Go module](https://github.com/future-agi/trajectdb/blob/main/sdk/go/go.mod) | Match the module’s Go version and test the intended transport. |

See [PostgreSQL and ClickHouse](../POSTGRES_CLICKHOUSE_PARITY.md) for a narrower SQL comparison.
