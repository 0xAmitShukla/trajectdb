# Unsupported and ignored SQL

Use this checklist before running a migration. A successful parse does not establish that a clause takes effect.

## Supported within limits

| Operation | Scope | How to use it |
| --- | --- | --- |
| `CREATE TABLE` | Plain relational DDL and MergeTree DDL create [different table kinds](../sql/statements-ddl.md#two-table-kinds). | Specify `ENGINE = MergeTree()` to force custom storage. |
| `PARTITION BY` | Custom compaction splits recognized time keys. | Use a supported [time expression](table-engines.md) and inspect the parts. |
| Table `TTL` | Delete rules run on explicit compaction. | Test `DELETE WHERE` on a copy of the data before compacting. |
| `SAMPLE` | One numeric fraction. | Use `SAMPLE 0.1` for a fraction, or `LIMIT` for a row bound. |
| Correlated queries | `SELECT` supports correlated scalar, membership and existence subqueries. | Use a join or precompute the target keys for mutations. |
| `t.*` over a `JOIN` | Returns the same columns as `*`: the columns of every joined table, not only those of `t` as in PostgreSQL and ClickHouse. | List the columns of `t`, for example `SELECT t.id, t.name FROM t JOIN u ON t.id = u.t_id`. |

## Accepted but ignored or limited to metadata

| Clause | Consequence | Alternative |
| --- | --- | --- |
| `CLEAR COLUMN` with `IN PARTITION` | **Clears historical values across the table.** | On a custom table use a conditional `UPDATE` with an explicit predicate. |
| `OPTIMIZE` with `PARTITION` or `DEDUPLICATE BY` | Compacts the table. Ignores the partition and column list. | Plan for table-wide compaction and use the engine's merge key. |
| `KILL QUERY` with `TEST` | **Actually requests cancellation.** The left side of `WHERE` is ignored. | Inspect `system.processes` first. |
| `SYSTEM STOP MERGES` or `SYSTEM START MERGES` with a table | Changes node-wide state. | Coordinate the pause across users of that node. |
| `SYSTEM SYNC REPLICA` | Flushes locally and syncs the stateless catalog where configured. | Check follower progress separately. |
| `SELECT ... SETTINGS` | Does not change runtime limits. | Configure the server's query limits. |
| `SAMPLE BY` | The declaration is discarded. | Use `SAMPLE` in the query. |
| `CONSTRAINT ... CHECK` or `CONSTRAINT ... UNIQUE` | Neither stored nor enforced. | Validate at the producer and audit existing rows. |
| `CODEC`, column `TTL` | Metadata only on custom tables. | Use automatic encoding and a table deletion rule for row expiry. |
| Inline `INDEX` or `PROJECTION` | Supported text indexes can build local sidecars. Other declarations can be metadata only. | Check `EXPLAIN` and use a suitable sort key or materialized view. |

## Not supported

| Syntax | Workaround |
| --- | --- |
| `INSERT ... SELECT` | Export and reload [JSONEachRow](../sql/statements-dml.md). |
| `DROP PARTITION`, `DETACH PARTITION`, `ATTACH PARTITION` | Filter or reload rows in a separate table. |
| Move, recompression and aggregation TTLs | Remove these rules before replaying DDL. Manage storage separately. |
| `GROUPING SETS` | Use `WITH ROLLUP` for prefixes or `UNION ALL` for arbitrary groupings. |
| `DISTINCT ON` | Filter an outer query on `ROW_NUMBER()` over the desired partition and deterministic ordering. |
| `WITH RECURSIVE` | Iterate in the client or use `SHOW TREE` for traces. |
| `numbers(n)` | Load a small sequence table or combine constant rows with `UNION ALL`. |
| Unknown ClickHouse HTTP `FORMAT` | The server returns HTTP 400, code 73. Choose a [listed format](../sql/statements-select.md) or omit it to use the configured default. |

<!-- generated-sql -->

| Missing single-node function | Alternative |
| --- | --- |
| `date_part` | Use `EXTRACT(YEAR FROM ts)` or `EXTRACT(MONTH FROM ts)`. |

<!-- /generated-sql -->

## Limits

Review [portability differences](sql-differences.md) for accepted expressions whose results can differ. The [generated index](../sql/function-index.md) covers the validator names.
