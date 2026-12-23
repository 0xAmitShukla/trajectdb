# Tuning after migration

Use representative reads and writes on a disposable copy. Record latency, memory use, result-cache hits and scanned rows before each change. Confirm the results are still correct and include cold and warm measurements separately. See [schema design](../guides/best-practices.md) for tenant keys, attributes and retention.

## Map table settings

| ClickHouse feature | TrajectDB custom-table behavior | What to tune |
| --- | --- | --- |
| `ORDER BY` | Compaction sorts rows by this key. For `ReplacingMergeTree` it also defines replacement identity. | Test common leading filters. Keep a stable unique key for replacement and choose an explicit version column. |
| `PARTITION BY` | Recognized time expressions (`toYYYYMM`, `toYYYYMMDD`, `toDate`, `toStartOfMonth`, `toStartOfDay`, `toStartOfHour`, minute and second buckets, supported `toStartOfInterval` forms) split rows into separate time-partition segments on flush and on compaction. Other expressions are kept as metadata. | Bound scans by time and tenant. Measure actual pruning after compaction. |
| Skip indexes | `ADD INDEX` and `MATERIALIZE INDEX` persist metadata. Storage uses automatic min/max zone maps. | Group similar values in the sort order and compare rows read for selective filters. |
| Projections | Projection DDL is recorded without query rewrites. | Query an explicitly maintained summary where appropriate. Check refresh lag and reconcile against source rows. |
| Column `CODEC` | Codec clauses do not override automatic encoding. | Measure the stored bytes of the actual data distribution. |
| TTL tiering | Custom-table TTL supports deletes on explicit compaction. | Review delete conditions on a disposable copy. Manage archival separately. |

## Test retention before compaction

> Custom-table TTL deletes matching rows during explicit compaction. Strip TTL tiering and rollup rules before replaying DDL, because current builds reject TTL rules that use TO VOLUME, TO DISK, RECOMPRESS or GROUP BY. Older builds can treat the first TTL interval as an unconditional delete, ignore the TTL DELETE WHERE condition and approximate months and years.

In older code, a month could mean 30 days and a year 365 days. The [current implementation](https://github.com/future-agi/trajectdb/blob/main/src/storage/custom_tables.rs) evaluates supported comma-separated delete rules, including `DELETE WHERE` and calendar month and year intervals. There is no background TTL timer. An unsupported legacy rule may block compaction until you replace or remove it.

Review `SHOW CREATE TABLE` and test rows on both sides of the expiry boundary with matching and nonmatching predicates. Check affected rows before and after an explicit `OPTIMIZE TABLE` on the copy. Validate the retained rows and backup restoration before applying retention to live data. See [table engines](../reference/table-engines.md).

## Tune the workload

- Set `--max-query-memory-mb` and `--max-query-ms` against measured query budgets. Leave space for concurrent queries, ingestion and compaction. Change `--block-cache-mb` separately from the result-cache policy.
- Use `serve --no-query-cache` and `coordinator --no-coord-query-cache` to measure execution without SQL result reuse. Repeat with the deployment's cache settings and label the results.
- Vary `--batch-size` and `--workers` on the [migrator](production-cutover-runbook.md) while measuring replica lag and destination write latency. Stop increasing concurrency when latency or retries grow.

## Limits

Full-table mutations and replacement compaction can require memory proportional to active rows. An imported DDL definition alone cannot predict performance.

## Not supported

The [synthetic load generator](https://github.com/future-agi/trajectdb/blob/main/deploy/benchmarks/dryrun_prod_clickhouse_10x_100x.py) requires a source checkout and a release build at `target/release/trajectdb`. Its optional `--prod-sample-jsonl` input contributes only selected `attrs_string` keys **and their values** to generated spans. Use synthetic or sanitized samples. This is not a replay of production spans or queries.
