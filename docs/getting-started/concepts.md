# Data model and identity

A support request can produce a conversation with several traces. One trace
might contain an agent span, a model call and a tool invocation. Give each
operation its own span ID. Reuse the same trace ID for its children and put
the invoking span's ID in `parent_span_id`.

## From spans to summaries

| Entity | How to identify it | What it tells you |
| --- | --- | --- |
| Span | `trace_id`, `span_id` and tenant scope | A timed operation with a name, kind, status, token counts, cost and optional attributes |
| Trace | `trace_id` | A summary of related spans, including span count, cost and errors. Parent IDs describe the call tree. |
| Conversation | `conversation_id`, with `session_id` as a fallback on JSON ingest | A grouping of activity across turns |
| User | `user_id` | Activity attributed to a caller across traces |
| Score | Evaluation identity and a reference to the evaluated trace or span | A separate evaluation that can arrive after the trace |

Supply user and conversation IDs as top-level fields to populate the built-in
columns. An attribute with the same spelling stays in the attributes map.
A trajectory describes a sequence of related operations. A streaming rollup
view is a separate definition grouping incoming records into time buckets
and computing the requested metrics. Do not infer that it backfills all
historical spans. See [built-in tables](../reference/built-in-tables.md).

## Three kinds of tables

* **Built-in telemetry tables** expose spans and derived summaries such as
  `traces` and `conversations`. Their fields have predefined meanings.
* **Custom tables** use a declared schema and engine. For example,
  `CREATE TABLE ... ENGINE = MergeTree` stores application rows, while
  `ReplacingMergeTree` resolves versions for an ordering key. Use `FINAL`
  when a query needs replacement semantics before compaction.
* **Keyed tables** store records such as scores, annotations and memories
  under an entity-specific key in the
  [evaluation store](https://github.com/future-agi/trajectdb/blob/main/src/storage/eval_lsm.rs).
  Write them through the corresponding entity API.

The `system.*` views describe the database itself. They are separate from
application storage.

## Duplicates and retries

When an ingest response is lost, retry the same payload with the same
`Idempotency-Key` where the endpoint supports it. The deduplication cache is
bounded and local to a process. Expiry, eviction, restarts and a retry sent to
another replica can repeat a write. Keep stable trace and span IDs and compare
the resulting rows before treating a retry as successful.

For versioned spans, [`SpanLwwKey`](https://github.com/future-agi/trajectdb/blob/main/src/model/span.rs)
contains tenant scope, trace ID, span ID and the optional original string span
ID. Last-write-wins resolution compares the version first. At equal versions
a deletion wins over a live row, then the higher write or segment rank breaks a
tie. Ordinary unversioned writes can still produce duplicates. These rules
apply to span conflict resolution, independently of request retry handling.

## Reserved names

| Attribute | Effect |
| --- | --- |
| `_version`, `_peerdb_version` | Select a version for conflict resolution |
| `is_deleted`, `_peerdb_is_deleted` | Mark a deletion when truthy |
| Other `_peerdb_*` | Reserve for replication metadata |
| `__trajectdb_raw_*` | Internal preservation of arbitrary string IDs |
| `__trajectdb_rls_scope` | Server-stamped scope for enforced row-level security policies |

Avoid these names for ordinary business attributes. For example, store a
third-party deletion flag as `source_deleted` if it should be searchable
without deleting the span.

## Sharding and tenant scope

The [coordinator routing key](https://github.com/future-agi/trajectdb/blob/main/src/cluster/sharding.rs)
prefers a normalized nonzero trace ID so related spans reach the same shard.
A missing or zero ID can fall back to project identity. Generate a stable
trace ID before sending a batch.

For writes subject to row-level security, the server's policy scope takes
precedence in span conflict resolution. For unscoped or legacy spans, the
fallback uses the first populated value in `project_id`, `tenant_id`,
`org_id`, `workspace_id` order. Sharing a shard or setting a project field
does not enforce access control. Configure [authentication](quickstart.md#enable-authentication)
and the required role and row policies separately.
