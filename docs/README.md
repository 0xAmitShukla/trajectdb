# TrajectDB

TrajectDB stores traces, spans, evaluations and application tables. Use SQL to inspect a trace, aggregate model usage or join evaluations with application data. You can run a server, embed the engine in a process or use the browser playground.

!!! note "Development documentation"
    Check the [release notes](releases/index.md) against your installed binary. These pages describe the current source tree, including changes that may be absent from a release package.

## Start locally {#start}

[Install the binary](getting-started/installation.md), then follow the [quickstart](getting-started/quickstart.md) to write data and query it. Keep the demo on loopback. A fresh server without authentication gives callers administrative access.

Before connecting clients, configure [authentication and TLS](getting-started/authentication.md). If setup fails, check [first-run troubleshooting](getting-started/troubleshooting.md).

## Find a task {#tasks}

| I want to | Start here |
| --- | --- |
| Send telemetry from an application | [Ingest data](getting-started/sdks-and-ingestion.md) and [OTel Collector recipes](guides/otel-recipes.md) |
| Understand duplicate spans | [Data model and identity](getting-started/concepts.md) |
| Search text and vectors | [Query guide](guides/vector-and-hybrid-search.md) and [SQL reference](guides/sql-reference.md) |
| Move a workload | [ClickHouse migration](MIGRATION_CLICKHOUSE.md) or [PostgreSQL replication](guides/postgresql-cdc.md) |
| Choose a deployment | [Deployment modes](architecture/deployment-modes.md) and [durability](architecture/durability.md) |
| Prepare for production | [Checklist](operations/checklist.md), [limits](reference/limits.md) and [failure recovery](architecture/failure-model.md) |
| Check a client, SQL feature or flag | [Compatibility](reference/compatibility.md), [SQL limitations](reference/unsupported-sql.md) and [configuration](reference/configuration.md) |

## Evaluate a workload {#evaluate}

Compare results on representative data before moving traffic. Review [how benchmarks were run](benchmarks/methodology.md), including cache state and the source of each comparison. The [FAQ](project/faq.md) covers licensing, maturity and package access.
