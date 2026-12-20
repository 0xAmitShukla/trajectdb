# Frequently asked questions

## Is TrajectDB ready for production? {#production}

Decide per workload. Set recovery objectives, test a restore using the actual keys and storage backend, measure concurrent queries and verify the required protocols. Start with the [production checklist](../operations/checklist.md). Document any requirement that the test could not establish.

## Can I replace ClickHouse? {#clickhouse}

TrajectDB supports parts of the native and HTTP interfaces. SQL semantics and table implementations differ. Review [unsupported SQL](../reference/unsupported-sql.md), replay representative queries and use the [cutover procedure](../operations/production-cutover-runbook.md) before moving traffic.

## Which install path should I use? {#install}

Use a matching [release binary](../getting-started/installation.md) for local evaluation. Build the exact source revision when testing development changes. Use [embedded mode](../getting-started/embedded.md) for one owning process and [Kubernetes prerequisites](../operations/kubernetes.md) for a managed deployment.

## What is the license and how do I get packages? {#license}

The repository includes the [Apache License](https://github.com/future-agi/trajectdb/blob/main/LICENSE). Each GitHub release attaches prebuilt binaries, and the release workflow pushes a container image. Releases built by the current workflow also attach the Python SDK wheel and sdist. Install the Python SDK from a checkout or from that wheel, the TypeScript SDK from a checkout and the Go SDK with `go get`. See [release artifacts and SDKs](../getting-started/access.md), including what to check if a download fails.

## How mature are the features? {#maturity}

| Feature | Evaluation boundary |
| --- | --- |
| Local ingest and SQL | Reproduce the [quickstart](../getting-started/quickstart.md) and verify results against your data. |
| Distributed writes | Verify replication, quorum and [recovery](../architecture/failure-model.md) under a real failure. |
| Object storage and readers | Check the [durability contract](../architecture/durability.md) for each record type and measure visibility delay. |
| PostgreSQL mirroring | Test source DDL, large transactions and restart behavior before trusting parity. |
| Browser and Studio | Treat them as client tools. Inspect [Studio limits](../guides/studio-troubleshooting.md) and browser persistence separately. |
| Search | Measure recall as well as throughput. See [methodology](../benchmarks/methodology.md). |
