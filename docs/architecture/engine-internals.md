# Engine internals

The [architecture overview](../ARCHITECTURE.md) covers clients and topology. This page follows a write inside a shard and describes how the query engine locates the resulting rows. Start with the [replication modes](deployment-modes.md#replication-modes) and [sync defaults](durability.md#sync) when interpreting a successful response.

## Write path {#write-path}

The [engine](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) parses a span, applies configured transformations and prepares its searchable fields. A normal local write appends to the redo-only, CRC32C-framed [WAL](https://github.com/future-agi/trajectdb/blob/main/src/storage/wal.rs). Concurrent requests may share a sync. The writer inserts the rows into a striped memtable and schedules secondary indexing.

A flush takes a snapshot so later writes can continue. Readers include both the active and flushing memtables until sealed segments become visible. [Local columnar segments](storage.md#layout) contain compressed row groups and a directory of byte ranges. A [content-addressed store](https://github.com/future-agi/trajectdb/blob/main/src/storage/merkle_dag.rs) can share messages and blobs between spans using hashes and links to earlier messages.

With object-store-primary publication, sealed files upload before a new manifest references them. In [stateless mode](deployment-modes.md#publication), spans instead enter remote micro-segments and carry their ordered input messages inline. Older compactors that do not preserve this suffix can discard those messages. Upgrade readers and compactors before enabling such writers.

**Stateless mode still uses local disk.** The temporary WAL and evaluation store for memories, sensor frames, plans and voice turns do not survive restart. Review [record durability](durability.md#records), [async loss windows](durability.md#stateless) and [recovery limits](failure-model.md#pitr).

## Skip indexes {#skip-indexes}

The planner can use [segment metadata](https://github.com/future-agi/trajectdb/blob/main/src/storage/columnar_seg.rs) to rule out data before reading payloads. Bloom filters can return false positives. Candidates still need predicate checks.

| Predicate | Metadata | Decision |
| --- | --- | --- |
| Time, duration, cost | Minimum and maximum at segment and row-group level | Skip ranges that cannot overlap. |
| Model | Exact `models` set | Reject an absent model name. |
| Trace and span identifiers | `trace_bloom`, `span_bloom` and trace row ranges | Locate candidate segments and rows. |
| User, conversation, tool, experiment | Corresponding Bloom filters | Skip impossible equality matches. |
| Project, organization, workspace | Optional `project_bloom` and exact values where recorded | Narrow the scan. Authorization is a separate check. |
| Strings, attributes, payload text | Trigram and attribute-value filters, plus optional [text sidecars](../guides/vector-and-hybrid-search.md#files) | Skip candidates only if the available index covers that predicate. |

A deletion vector (`.tdv`) can hide physical rows before compaction removes them. When matching versions, the [last-write-wins key](consistency.md#identity) determines which span is visible. Review [reserved version and deletion attributes](../getting-started/concepts.md#reserved-names) before mapping source fields.

## Tables and derived data {#tables}

- [Evaluation storage](https://github.com/future-agi/trajectdb/blob/main/src/storage/eval_lsm.rs) buffers changes to scores and other mutable records, then writes sorted `.tsst` files. Its persistence depends on the selected write path.
- [Custom tables](https://github.com/future-agi/trajectdb/blob/main/src/storage/custom_tables.rs) have a separate catalog, per-table log and `.ctseg` segments. Stable column IDs let a rename continue to refer to older bytes. A logical drop can leave historical bytes until compaction.
- [Built-in extensions](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) on `spans` and `scores` map typed display names to stored attribute keys. Keep the extension metadata with the data.
- [Incremental materialized views](https://github.com/future-agi/trajectdb/blob/main/src/storage/materialized_views.rs) log changes and checkpoint group state. On a version change the engine can retract reversible contributions. Validate results against source rows when importing old checkpoints.

## Limits {#limits}

A view's in-memory set of seen span identities [spills at 65,536 entries](https://github.com/future-agi/trajectdb/blob/main/src/storage/materialized_views.rs) to a sorted file. Older checkpoints that reached the former [200,000-key cap](https://github.com/future-agi/trajectdb/blob/main/src/storage/materialized_views.rs) may already have dropped identities and double-counted retries. The loader marks that coverage invalid. Rebuild from complete source rows before trusting those aggregates.

The text and vector indexes have [different coverage limits](../guides/vector-and-hybrid-search.md#limits). For memory budgeting, account for both resident indexes and any fallback scan.

## Not supported

The WAL cannot undo arbitrary statements. [Recovery](failure-model.md) depends on the remaining history and storage type. A declared SQL secondary index is [catalog metadata](../guides/vector-and-hybrid-search.md#files), with no corresponding acceleration guarantee.
