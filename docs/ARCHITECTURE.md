# Architecture overview

TrajectDB stores spans, evaluations, recordings and user-defined tables. Start with a local data directory on persistent storage. Select a [deployment mode](architecture/deployment-modes.md) by deciding which records must survive losing a process, a disk or a replica.

**If a memory, sensor frame, plan or voice turn must survive a restart, avoid `--stateless-s3`.** Those writes can succeed and still disappear when the process exits. See the [durability contract](architecture/durability.md) before choosing a writer.

## From a client to storage {#topology}

A client can connect to `serve` directly. A coordinator can route requests to shards and merge their results. Shard replication through Multi-Raft is optional. The catalog Raft service and shard replication have different roles.

<!-- illustrative -->
```mermaid
flowchart LR
    Client --> Shard["serve"]
    Client --> Coordinator
    Coordinator -->|Unreplicated| Shard
    Coordinator -.->|Optional Multi-Raft| Group["Shard leader and followers"]
    Group -->|Apply| Shard
    Shard -->|Local writes| Disk["WAL and table files"]
    Disk -->|Optional publish on flush| Store["Object storage"]
    Shard -->|Stateless span writes| Store
    Shard -->|Stateless local records| Temp["Process scratch space"]
    Store --> Reader["Read-only replica"]
```

The [engine internals](architecture/engine-internals.md) describe how a shard stores data. The [consistency guide](architecture/consistency.md) explains when queries on another node can see it.

## Server listeners {#listeners}

These are [`serve` defaults](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) without environment overrides. HTTP routes share a listener. The other listeners require explicit configuration. The authentication column describes configured authentication.

| Protocol | Flag | Default | Authentication and use |
| --- | --- | --- | --- |
| HTTP | `--bind` | [`127.0.0.1:4318`](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) | [Bearer or API key](https://github.com/future-agi/trajectdb/blob/main/src/server/routes.rs). REST, OTLP traces, [MCP](reference/mcp.md), Arrow IPC, Parquet and ClickHouse SQL. ClickHouse headers and Basic auth are also accepted. |
| [PostgreSQL wire](https://github.com/future-agi/trajectdb/blob/main/src/server/pgwire.rs) | `--pg-bind` | Disabled | SCRAM-SHA-256 when authentication is required. Supports PostgreSQL clients with a subset of PostgreSQL behavior. |
| [ClickHouse Native TCP](https://github.com/future-agi/trajectdb/blob/main/src/server/clickhouse_tcp.rs) | `--clickhouse-tcp-port` | Disabled | Supply the key as the password. An empty password falls back to the user field. Uses the HTTP bind host. |
| [gRPC](https://github.com/future-agi/trajectdb/blob/main/src/server/grpc.rs) | `--grpc-bind` | Disabled | Bearer or API-key metadata. Carries OTLP and Arrow Flight SQL. |
| Health and metrics | `--health-bind` | Separate listener disabled | Plain HTTP probes and metrics. Restrict network access to monitoring clients. |
| Multi-Raft peers | `--multi-raft-bind` | Disabled | Configure mutual TLS or a peer credential. Client API keys do not establish peer identity. |

Without authentication configured, callers may have administrator privileges. Restrict local development to loopback. Configure credentials and TLS before allowing external clients. See [installation](getting-started/installation.md).

## Paging exports {#exports}

The [HTTP export handlers](https://github.com/future-agi/trajectdb/blob/main/src/server/routes.rs) accept read queries at `POST /api/v1/flight/query` for Arrow IPC and `POST /api/v1/export/parquet` for Parquet. HTTP Arrow IPC is separate from gRPC Flight SQL. [Both query paths](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) materialize the result rows in memory before chunked encoding. The optional `?format=v1` Parquet path checks a [250,000-row limit](https://github.com/future-agi/trajectdb/blob/main/src/codec/arrow_parquet.rs) after the query and buffers the encoded file too.

Use a unique, immutable sort key. On an empty scratch database, execute these statements in order. The first page ends at `event_id = 2`, so the next page starts after that key.

<!-- test -->
```sql
CREATE TABLE export_example (event_id UInt64, label String) ENGINE = MergeTree;
INSERT INTO export_example (event_id, label) VALUES (2, 'two'), (1, 'one'), (3, 'three');
SELECT event_id, label FROM export_example ORDER BY event_id LIMIT 2;
SELECT event_id, label FROM export_example WHERE event_id > 2 ORDER BY event_id LIMIT 2;
```

For a real export, send each `SELECT` separately and use the last returned key as the next lower bound. Stop when a page is empty. Freeze the source for a consistent copy. Concurrent inserts below an already exported key can be skipped.

## Limits {#limits}

The archived [Cohere benchmark](https://github.com/future-agi/trajectdb/blob/main/benchmarks/ann/SCORECARD_COHERE_1M_GCP.md) exercised an embedded index on one million vectors. Its end-to-end SQL test used a smaller dataset. Those results describe those workloads and hardware only. Size a deployment against its own ingest, cache, restart and recovery requirements.

The [coordinator](https://github.com/future-agi/trajectdb/blob/main/src/cluster/coordinator.rs) defaults to [64 MiB](https://github.com/future-agi/trajectdb/blob/main/src/cluster/coordinator.rs) for bounded fan-in paths (`--max-fanin-mb`). Narrow projections and filters reduce intermediate data. [Search](guides/vector-and-hybrid-search.md) and [memory](architecture/storage.md) have additional limits.

## Not supported

A distributed query has no cross-shard snapshot guarantee. Adding a coordinator does not by itself create redundant copies. See [failure and recovery](architecture/failure-model.md) for the consequences of an outage.
