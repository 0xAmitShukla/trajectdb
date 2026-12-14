# Schema design and retention

## Choose stable identifiers

Use a consistent `project_id`, `org_id` and `workspace_id` across writers. Include the tenant scope when comparing records. Preserve raw trace and span IDs across retries. For custom tables, use a stable `ORDER BY` key. On a `ReplacingMergeTree` table, changing that key changes the row identity. Use an explicit increasing version and query the live view with `FINAL`.

Decide how late events and duplicate IDs should resolve before enabling dual-write. Send `Idempotency-Key` for supported mutating HTTP requests and reuse it only for retries of the same operation. The receipt cache is process-local and bounded. Restarts, expiry, replica changes and eviction can cause a write to repeat. Use stable record IDs and reconcile ambiguous responses.

## Design attributes for filters

- Keep attribute names stable. Put request IDs and user IDs in values, since dynamic keys consume the attribute index budget. Use consistent scalar types and document units.
- Choose one representation per path. A literal `http.method` takes precedence over the `method` field inside a nested `http` object. Mixed scalar types at one path can go into the JSON overflow data. Older segments can require reading original values until compaction.
- A boolean literal matches native booleans or ASCII case-insensitive boolean text. The `!=` operator matches other present values. Neither test selects missing or null attributes.
- Keep long prompts in `input_messages` and generated text in `output_text`. Store media separately. Avoid copying large payloads into every attribute map.

The [attribute index](https://github.com/future-agi/trajectdb/blob/main/src/storage/attr_store.rs) indexes up to 4,096 leaves per span and traverses up to 16 levels. A segment has an incomplete attribute index when it holds a span over the leaf budget, or when it is an older segment written with neither a value Bloom filter nor coverage information. While any segment in the store is incomplete, every query that reads an attribute path skips the columnar fast path for all segments, not only the incomplete one. The fallback decodes the original span rows and charges at least 512 bytes per retained span (plus its `output_text`) against the query memory budget (`--max-query-memory-mb`, 256 MiB by default). An attribute aggregate with no `WHERE` filter can therefore fail at roughly 500,000 spans. When compaction rewrites an older segment, the new segment records coverage and is complete again unless one of its spans exceeds the leaf budget. A span over the budget keeps its segment incomplete, including after compaction, so keep spans under 4,096 attribute leaves.

## Restrict access

Grant each role only the tables and operations it needs. Use row policies on canonical tenant keys and test read, write, annotation and aggregate behavior with separate synthetic tenants. In particular, check who can attach an annotation to a trace and which traces and scores appear in rollups. Check result isolation again after schema changes. Use separate TLS trust and credentials for public and internal traffic.

## Plan common queries

Keep highly selective predicates on explicit columns. For text search on a known field, start with `CONTAINS(output_text, 'timeout')` or `ILIKE` on that field. Use `SEARCH_TEXT` for a wider search. Restrict by tenant and time where possible and project only required score columns.

Use keyset pagination with a deterministic tie-breaker. A timestamp alone can skip rows sharing the last timestamp of a page. Inspect plans and actual work on staging with representative values. Compare cached and uncached latency, rows read, memory use and segments pruned. See [search](vector-and-hybrid-search.md) and [tuning after migration](../operations/clickhouse-tuning.md).

## Set retention and test restoration

For segment lifecycle rules, configure a [`RetentionPolicy`](https://github.com/future-agi/trajectdb/blob/main/src/storage/tiering.rs) using the Rust method [`TrajectDb::set_retention_policy`](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs). Inspect tier placement with `GET /api/v1/admin/tiers`. The [`POST /api/v1/admin/retention` route](https://github.com/future-agi/trajectdb/blob/main/src/server/routes.rs) triggers a retention pass using the existing policy. It cannot set policy thresholds. A pass can expire data. Check the configured rules and test restoration before triggering it.

Custom-table TTL has a separate lifecycle. [Explicit compaction](../reference/table-engines.md) can delete matching rows. Test matching and nonmatching rows on both sides of the expiry boundary.

Keep backups outside the database's failure domain. A finite write-ahead log archive cannot provide an unlimited restore window. Confirm which records your recovery method includes and rehearse restores using a new data directory.

## Limits

Set `--max-query-memory-mb` and `--max-query-ms` against observed concurrency and query sizes. Leave memory for caches, ingestion and compaction. Check disk space during replacement compaction and measure retained backup and WAL bytes separately from active data.

## Not supported

Attribute indexes do not replace tenant authorization. An acknowledgement cache does not provide durable exactly-once delivery. A retention pass does not configure custom-table TTL.
