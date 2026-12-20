# Durability and acknowledgement

An acknowledgement means the selected write path succeeded. Use the entry point to identify its sync policy, then check the storage path for the record. Keep an independent, tested backup for loss of the underlying volume or object prefix.

## Local sync policy {#sync}

The [write-ahead log (WAL)](https://github.com/future-agi/trajectdb/blob/main/src/storage/wal.rs) is a redo-only, CRC32C-framed log. It carries log sequence numbers (LSNs). Recovery replays complete records. WAL sync and publishing data to object storage are separate operations.

| Entry point | Default | Exposure on failure |
| --- | --- | --- |
| [`serve`](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) | `--wal-fsync-every 1` (`Always`) | Local WAL writes wait for sync, which concurrent writes may share. Disk loss still requires recovery from another copy. |
| [Embedded Rust](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs), [FFI directory and single-file mode](https://github.com/future-agi/trajectdb/blob/main/src/ffi.rs) | `DbConfig::new` uses `EveryN(64)` | Up to [63 unsynced WAL records](https://github.com/future-agi/trajectdb/blob/main/src/storage/wal.rs) between syncs can be lost on power failure. Set `SyncMode::Always` in Rust for per-commit sync. |
| [`quickstart`](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) | [`EveryN(64)`](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) | Same unsynced window as an embedded open. Use `serve` for explicit sync controls. |
| [FFI `:memory:`](https://github.com/future-agi/trajectdb/blob/main/src/ffi.rs) | Buffered in a temporary directory | Expect to lose all state at exit. |
| [`bulk-convert`](https://github.com/future-agi/trajectdb/blob/main/src/storage/bulk_convert.rs) | Buffered for conversion, with separate bulk paths | No per-row sync promise. Retain input until conversion, final flush and verification finish. |

For `serve`, [zero](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) selects buffered writes with no fixed record window. Larger positive values sync at a record threshold. A record can represent multiple rows. For a single-file `.tdb` handle, [save or close](https://github.com/future-agi/trajectdb/blob/main/src/ffi.rs) successfully to repack the working directory. Preserve any orphan working directory for recovery.

## What survives a restart {#records}

| Record | Persistent local writer | `--stateless-s3` |
| --- | --- | --- |
| Spans | WAL, in-memory rows and flushed `.tseg` files. The local path can store repeated input messages in content-addressed packs. | The span path writes remote micro-segments with inline input messages. Durability depends on the mode below. |
| Scores | WAL and mutable evaluation store. | Separate `scores_state.json` snapshot, subject to [last-writer-wins replacement](deployment-modes.md#publication). |
| Disk-backed custom tables | [Per-table WAL](https://github.com/future-agi/trajectdb/blob/main/src/storage/custom_tables.rs) and `.ctseg` files. Normal inserts sync the table WAL. | Catalog bundle upload, independent of span manifest commits. On a stateless writer, an insert through any route is acknowledged only after a bundle that holds its rows is uploaded. Inserts applied through Raft replication upload a bundle only when a view reads the table. Concurrent inserts share one upload, but each upload carries the whole catalog bundle, including every custom-table file, so the cost of an insert grows with the stored catalog state. Batch the writes. A failed upload returns a server error, and a later upload can still publish those rows. Retry with the same operation ID where the API takes one. On a stateless writer, the ClickHouse HTTP `Idempotency-Key` header and the PostgreSQL CDC batch key act as one for the same rows. A retry without one can store the rows twice. |
| Incremental materialized views | [Delta log and checkpoints](https://github.com/future-agi/trajectdb/blob/main/src/storage/materialized_views.rs). Reconcile against source data after an error. | Catalog state may lag an acknowledged span if post-commit updates or synchronization fail. |
| [Memories, sensor frames and plans](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs), [voice sessions and turns](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) | WAL and evaluation log-structured merge tree (LSM). | Local scratch only. Even an orderly restart loses these records. |
| [FastCDC blobs](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) | Content-addressed pack files. `Always` explicitly syncs the pack store. | Do not rely on span acknowledgements to persist blob files or their references. Keep the originals. |

The [restart check](https://github.com/future-agi/trajectdb/blob/main/scripts/test_architecture_docs.py) compares ordinary local storage with a stateless writer backed by the filesystem object-store adapter. Repeat the test with production storage before rollout.

## Stateless spans {#stateless}

The default `--stateless-s3-durability sync` waits for segment PUTs and a conditional manifest commit. Budget for at least an upload and a CAS per batch, plus any sidecars and retries. Batch client writes to amortize this cost.

`--stateless-s3-durability async` can acknowledge spans held in RAM. The [defaults](https://github.com/future-agi/trajectdb/blob/main/src/storage/stateless_ingest.rs) are a [32 MiB](https://github.com/future-agi/trajectdb/blob/main/src/storage/stateless_ingest.rs) retry budget (`TRAJECTDB_STATELESS_MAX_RETRY_BYTES`) and a five-second flush interval (`TRAJECTDB_STATELESS_FLUSH_INTERVAL_MS`). A crash can lose unflushed acknowledgements. Outages can extend the window past the timer and trigger backpressure.

## Limits {#limits}

Restoring to a log position requires unpruned WAL history. See [recovery limits](failure-model.md#pitr) and [retry scope](consistency.md#retries). Derive a recovery point from a verified copy and measured lag.

## Not supported

A successful span write cannot certify publication of every derived view, custom table or blob. Neither the WAL nor repeated client requests replace a tested backup.
