# System tables

Use these tables for local catalog discovery and diagnostics. The process list and query log describe the node answering the query. **Do not use `system.replicas` for health checks or `system.mutations` as an audit trail.** Both provide compatibility output only.

With authentication enabled, `system.processes`, `system.query_log`, `system.mutations` and `system.replicas` require administrative access. The other system tables, including `system.migrations`, are outside that admin-only check. Table permissions, owner checks and policies can still affect results.

## Column index

Generated from `materialize_system_table` in `src/query/executor.rs` by `scripts/generate_sql_reference.py`. The [SQL smoke test](../guides/sql-reference.md) compares the list with live results, including empty tables.

<!-- generated-sql -->

The executor defines **15 virtual tables**.

| Table | Columns in result order |
| --- | --- |
| `system.tables` | `database`, `name`, `engine`, `total_rows`, `total_bytes`, `sorting_key`, `partition_key`, `primary_key`, `create_table_query`, `comment` |
| `system.columns` | `database`, `table`, `name`, `type`, `position`, `default_kind`, `default_expression`, `compression_codec`, `comment` |
| `system.parts` | `database`, `table`, `name`, `active`, `rows`, `bytes_on_disk`, `compression_codec`, `schema_version` |
| `system.metrics` | `metric`, `value`, `description` |
| `system.settings` | `name`, `value`, `changed`, `description`, `type` |
| `system.processes` | `query_id`, `user`, `query`, `elapsed`, `started_ns`, `is_cancelled` |
| `system.query_log` | `type`, `event_time`, `timestamp_ns`, `query_duration_ms`, `elapsed_ms`, `result_rows`, `row_count`, `segments_scanned`, `segments_pruned`, `fast_path`, `cache_hit`, `query`, `sql` |
| `system.dictionaries` | `database`, `name`, `status`, `type`, `key`, `attribute_names`, `element_count`, `source`, `lifetime_min`, `lifetime_max` |
| `system.mutations` | `database`, `table`, `mutation_id`, `command`, `create_time`, `is_done`, `parts_to_do`, `latest_fail_reason` |
| `system.replicas` | `database`, `table`, `engine`, `is_leader`, `is_readonly`, `total_replicas`, `active_replicas`, `queue_size`, `log_pointer`, `zookeeper_path` |
| `system.migrations` | `version`, `name`, `checksum`, `applied_at_ns`, `execution_ms`, `statements_count`, `status` |
| `system.databases` | `name`, `engine`, `data_path`, `metadata_path`, `uuid`, `comment` |
| `system.functions` | `name`, `is_aggregate`, `case_insensitive`, `alias_to`, `origin` |
| `system.clusters` | `cluster`, `shard_num`, `shard_weight`, `replica_num`, `host_name`, `host_address`, `port`, `is_local`, `user`, `default_database` |
| `system.one` | `dummy` |

<!-- /generated-sql -->

## 1. `system.tables`

Look up built-ins, custom tables and materialized views by database and name. The span engine is `NativeColumnar`. Some totals are placeholders or include disk parts only. For example, span totals use visible on-disk parts and exclude pending writes. Obtain an exact count from the table itself.

<!-- test -->
```sql
SELECT database, name, engine, total_rows, total_bytes, sorting_key
FROM system.tables
WHERE database != 'system'
ORDER BY total_bytes DESC;
```

## 2. `system.columns`

Check output types, positions, defaults, comments and declared compression metadata. The built-in catalog and [names protected by extension DDL](built-in-tables.md) differ. A codec declaration does not select the physical encoding.

<!-- test -->
```sql
SELECT position, name, type, default_kind, default_expression, compression_codec
FROM system.columns
WHERE database = 'default' AND table = 'spans'
ORDER BY position;
```

## 3. `system.parts`

Inspect physical span and custom-table parts. Group by database and table to avoid combining names across catalogs.

<!-- test -->
```sql
SELECT database, table, COUNT(*) AS active_parts, SUM(rows) AS stored_rows,
       SUM(bytes_on_disk) AS disk_bytes
FROM system.parts WHERE active = 1
GROUP BY database, table ORDER BY active_parts DESC;
```

## 4. `system.metrics`

Metrics describe the node that answers the query.

<!-- test -->
```sql
SELECT metric, value, description FROM system.metrics ORDER BY metric;
```

## 5. `system.settings`

Settings include selected defaults and compatibility values such as `standard_conforming_strings` and `allow_extra_columns`. Use `SHOW CREATE TABLE` for table-specific settings.

<!-- test -->
```sql
SELECT name, value, type, changed, description FROM system.settings ORDER BY name;
```

## 6. `system.processes`

Each row identifies a running query. `started_ns` is Unix time in nanoseconds, `elapsed` is seconds and `is_cancelled` is a boolean. Check the query text and ID before requesting [cancellation](../sql/statements-maintenance.md).

<!-- test -->
```sql
SELECT query_id, user, elapsed, started_ns, is_cancelled, query
FROM system.processes ORDER BY elapsed DESC;
```

## 7. `system.query_log`

The recent in-memory entries have type `QueryFinish`. `event_time` is integer Unix time in seconds and `timestamp_ns` gives nanoseconds. The duration columns use milliseconds. `row_count` duplicates `result_rows` and `sql` duplicates `query`. The log lacks query IDs, user identities, failure status and exceptions. Capture errors from the client response.

<!-- test -->
```sql
SELECT event_time, query_duration_ms, result_rows, segments_scanned, segments_pruned,
       fast_path, cache_hit, query
FROM system.query_log ORDER BY query_duration_ms DESC LIMIT 10;
```

## 8. `system.dictionaries`

Inspect keys, attribute names, source, layout and entry count. `status` is always `LOADED`. Both lifetime columns report the same stored refresh interval in seconds. Verify reloads with a known lookup.

<!-- test -->
```sql
SELECT name, type, key, attribute_names, element_count, source, lifetime_min, lifetime_max
FROM system.dictionaries ORDER BY name;
```

## 9. `system.mutations`

This compatibility stub returns an empty result even after a successful mutation. Inspect the affected table and save statement outcomes in your deployment or application logs.

## 10. `system.replicas`

This static stub lists spans and visible custom tables with fixed values. Each row reports a writable leader, one active replica out of one, zero queued entries and a zero log pointer. The ZooKeeper path is synthetic. Check [operational metrics](../operations/monitoring-and-alerts.md) and actual replica progress before failover.

## 11. `system.migrations`

The migration ledger records the filename stem, checksum, application time in Unix nanoseconds, elapsed milliseconds and statement count. Compare its checksums with the migration files in your release.

<!-- test -->
```sql
SELECT version, name, checksum, applied_at_ns, execution_ms, statements_count, status
FROM system.migrations ORDER BY version;
```

## Databases, functions, clusters and the single-row table

- `system.databases` lists visible databases. Paths and identifiers are compatibility fields.
- `system.functions` contains a curated subset. Use the [generated function index](../sql/function-index.md) for validator names.
- `system.clusters` returns a fixed localhost entry. Obtain real endpoints from deployment configuration.
- `system.one` supplies one row with `dummy = 0` for scalar expressions.

<!-- test -->
```sql
SELECT name, engine FROM system.databases ORDER BY name;
SELECT name, is_aggregate FROM system.functions ORDER BY name;
SELECT cluster, host_name, is_local FROM system.clusters;
SELECT dummy FROM system.one;
```

## Limits

The virtual tables are built at query time. Use [SHOW and DESCRIBE](../sql/statements-ddl.md) to inspect individual objects.

## Not supported

The compatibility stubs provide neither replica lag nor a history of mutations. The node query log cannot answer which requests failed.
