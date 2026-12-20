# Consistency and isolation

Read from the writer when an application must see a just-acknowledged local span. For a report that combines shards or replicas, decide how much lag is acceptable and record a cutoff before starting the query.

## When data becomes visible {#visibility}

| Reader | What the reader can see | How to verify freshness |
| --- | --- | --- |
| Local writer | [Span scans](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) include pending memtable rows and sealed segments. Secondary indexing is asynchronous by default. | Look up a known trace on the writer. A search result can lag an ingest. |
| Object-store reader | Published manifests. [`--manifest-poll-ms`](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) defaults to [500 ms](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs). | Compare a known published trace on both nodes. Publication and fetch time add to the poll interval. |
| Stateless writer or reader | Committed span manifests, with a [250 ms](https://github.com/future-agi/trajectdb/blob/main/src/storage/stateless_ingest.rs) default manifest poll cache (`TRAJECTDB_STATELESS_MANIFEST_POLL_TTL_MS`). | Confirm remote publication. An async acknowledgement can precede publication. |
| Multi-Raft | Success for a routed proposal follows [majority commit and leader apply](https://github.com/future-agi/trajectdb/blob/main/src/cluster/multi_raft.rs). Followers can still be applying entries. | Read from the leader or wait for the follower to catch up. |
| Coordinator | Each shard answers at its own point in time. | For reproducible results, read an immutable dataset or quiesce writers and confirm propagation. |

## Which version wins {#identity}

For versioned spans, [`SpanLwwKey`](https://github.com/future-agi/trajectdb/blob/main/src/model/span.rs) combines a tenant scope, trace ID, span ID and any stored noncanonical span identifier. Keep identifiers and scope stable on retry. Do not rely on a client-supplied attribute as authorization. The tenant scope comes from one of two places:

- **Stamped rows.** When the writer's role has row-level security (RLS) policies on spans, the [server](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) stamps the policy columns and values into the reserved `__trajectdb_rls_scope` attribute, sorted by column, for example `user_id=A`. The key uses that stamp alone. Within one stamp, `project_id` is not part of the key, so the same trace and span IDs sent with different `project_id` values share one key.
- **Unstamped rows.** Writes by a superuser without an [`lww_scope`](#superuser-lww-scope) or by a role without span policies are not stamped, and rows stored before the stamp existed have none. Their scope is the first non-empty `project_id`, `tenant_id`, `org_id` or `workspace_id` attribute, or empty if there is none. An integer value uses its decimal spelling, so `42` and `"42"` are the same scope. See [normalized tenant metadata](../getting-started/concepts.md#span-identity).

These rules have the following effects:

- On the last-write-wins ingest paths, a policy-scoped writer can replace or delete its own unstamped rows. When a stored row without a stamp satisfies the writer's policies, the server matches it under the writer's stamp.
- Two unstamped rows with the same trace and span IDs and the same attribute scope share one key, even when different RLS tenants wrote them. Last-write-wins resolution can then keep only one of them, for example during `OPTIMIZE TABLE spans FINAL`. Stored rows are not backfilled with a stamp: the writer's scope of a row stored without one was never recorded, so the server cannot stamp it correctly later. Rows written through a role with span policies, or by a superuser with an [`lww_scope`](#superuser-lww-scope), are stamped, so they do not share a key with another tenant's stamped rows.
- Trace IDs are 16-byte identifiers meant to be unique across all systems ([W3C Trace Context](https://www.w3.org/TR/trace-context/)), so the same trace and span IDs under two `project_id` values in one stamp are two versions of one span, not two spans. Last-write-wins resolution keeps one of them.
- A write without a stamp, by a superuser without an `lww_scope` or by a role without span policies, is keyed by its attribute scope. It does not replace or delete a stamped row unless that attribute scope is the same text as the stamp, for example a `project_id` of `user_id=A`. To replace or delete a stamped row, use a superuser write with an [`lww_scope`](#superuser-lww-scope).
- The internal shard import that rebalancing uses (`POST /api/v1/internal/shard/import`, admin only) keeps the stamps of the imported rows as sent. Before an import batch starts, the server records an audit intent for it (`mutation.intent`, resource `shard.import:spans=<count>`). When the audit log cannot be written, the batch is refused and nothing is imported. Under the default `--audit-on-failure fail-operation` the request's `auth.success` record fails first, and the refusal is 503 for an I/O error the ledger recovers from, or 500 when the ledger needs an operator (see [audit write failures](../operations/enterprise-security.md#audit-on-failure)). A request that gets past that record, for example under `--audit-on-failure continue`, is refused by the intent with 500. A replica applying a replicated copy of the request skips the intent, as for every replicated write. After the import, each batch also adds a `shard.import` event with the span count to the audit log.

### Superuser writes with an explicit scope {#superuser-lww-scope}

A superuser can stamp span writes with a scope as if a role with one span policy per pair had written them. Pass `lww_scope=<column>=<value>[;<column>=<value>]`, URL-encoded, on `POST /api/v1/spans`, `POST /api/v1/spans/batch` or `POST /v1/traces`. On a ClickHouse HTTP `INSERT INTO spans`, use `SETTINGS lww_scope = '<column>=<value>'` or the same URL parameter. The server then:

- fills an empty column with the given value, and refuses the whole request with 400 when a span already holds a different value in that column;
- writes the canonical stamp, sorted by column, for example `user_id=A`;
- on the last-write-wins paths (`dedup_span_id=1`, or a ClickHouse insert whose rows carry `_version`, `_peerdb_version`, `is_deleted` or `_peerdb_is_deleted`), matches stored rows exactly as for a role with those policies. A stored row with that stamp, or an unstamped row whose columns satisfy every pair, can be replaced or deleted. A row with another stamp is never touched.

A caller that is not a superuser gets 403. A scope that is empty, that names a column twice, that has a value containing `=` or a column that is not a plain name, or that is longer than 1024 bytes gets 400.

ClickHouse Native TCP does not support `lww_scope`. On a single node and on a coordinator, a Native TCP query that sets `lww_scope`, either in a `SETTINGS` clause or in the query's settings, is refused with ClickHouse error code 36 before anything is written.

Through the coordinator, `lww_scope` on `POST /api/v1/spans`, `POST /api/v1/spans/batch` and `POST /v1/traces` needs a coordinator admin API key, or a coordinator without authentication, and Multi-Raft shards. The coordinator stamps the batch before it proposes it, and the shard resolves it with last-write-wins. On this path an unstamped stored row is not matched under the scope. The coordinator refuses `lww_scope` with 400 on other clusters and on ClickHouse inserts. A Multi-Raft shard also refuses it on writes that it would replicate as a whole HTTP request, because in this release its replicas would apply them without the scope.

**Reserve `_version`, `_peerdb_version`, `is_deleted` and `_peerdb_is_deleted` for change capture.** Higher versions win. At equal version, a deletion wins over a live row, then the [write rank](https://github.com/future-agi/trajectdb/blob/main/src/model/span.rs) breaks ties. An application attribute `is_deleted=true` can hide the span. Use a separate domain-specific name for business state and review the [reserved names](../getting-started/concepts.md#reserved-names).

While read-time last-write-wins is active, a span query that the [executor](https://github.com/future-agi/trajectdb/blob/main/src/query/executor.rs) answers by decoding whole spans keeps one entry per distinct span key in the scanned segments and memtable, so that every version of a key competes before the `WHERE` clause is applied. When the `WHERE` clause has conjuncts on core span columns (for example `start_ns >= now() - INTERVAL 1 HOUR`), they are evaluated on each version as it is read. Each distinct key costs about 220 bytes plus its tenant and raw span ID strings against the query memory budget. A version that fails the conditions, or a tombstone, is kept only as its key's version and costs nothing more; a version that passes costs 512 bytes plus its output text each time it becomes the key's winner, as on other full-span scans. A newer version that fails the conditions still hides an older one that passes, so results equal filtering after deduplication. The default 256 MiB budget therefore covers roughly one million distinct keys per query; past that, such a query fails with the memory budget error instead of returning partial results. Statements applied through Multi-Raft replication keep charging every version as a whole span. Queries with joins, `ARRAY JOIN` or `BM25_SCORE` also charge every version as a whole span.

## Retry scope {#retries}

On [participating HTTP POST routes](https://github.com/future-agi/trajectdb/blob/main/src/server/routes.rs), `Idempotency-Key` reserves a request under the resolved role, method, path and key. The generic cache does not compare request bodies. Reuse a key only to retry the same logical operation. SQL and MCP have separate routing checks.

The [local response cache](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) targets 16,384 entries and a 600-second lifetime for completed responses. A [pending request](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) can block a duplicate for 60 seconds. Eviction, process restart or switching nodes can permit another execution. After an ambiguous timeout, check the stored identity before retrying.

## Limits {#limits}

[Explicit transactions](https://github.com/future-agi/trajectdb/blob/main/src/query/executor.rs) require a stateful session such as PGwire or Flight SQL with a transaction. Supported relational operations stage their changes until commit. PGwire reports read committed. Do not infer repeatable reads or serializable execution from that setting.

## Not supported

Stateless HTTP requests cannot carry a transaction across calls. Writes to spans, custom columnar tables and dictionaries are outside the staged relational transaction model. The idempotency cache cannot provide cluster-wide exactly-once delivery.
