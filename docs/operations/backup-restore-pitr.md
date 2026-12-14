# Backup, restore and point-in-time recovery

Treat a backup as a copy of **one local storage root**. Plan separately for remote objects, encryption keys, service configuration and consistency across nodes. A verified copy establishes file integrity. A recovery drill establishes whether the application can use that copy.

| Operation | Where it runs | Scope |
| --- | --- | --- |
| `backup --url … --out …` or SQL `BACKUP TO` | Storage server | The destination must be a new or empty directory writable by the server. The server returns a report to the caller. |
| `verify-backup --backup …` | Machine running the CLI | Reads the manifest and local files. Mount or retrieve them first. |
| `restore --backup … --data-dir …` | Machine running the CLI | Installs a verified local copy. Use an isolated target with all writers stopped. |
| Offline `backup`, `doctor` or `scrub` | Machine running the CLI | Opens the data directory exclusively without a KeyRing. Use only on **stopped, unencrypted** directories. |
| `RESTORE PITR` | SQL server | Replays the main WAL from the beginning into a separate target. Requires complete local WAL history. |

[The engine](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) flushes and snapshots its storage root. [The backup implementation](https://github.com/future-agi/trajectdb/blob/main/src/storage/backup.rs) excludes transient locks and temporary files. It also excludes segment files (`.tseg`, `.tseg.tdv`, `.tidx`) and evaluation SSTs (`.tsst`) that `segments/MANIFEST` or `eval_lsm/LSM_MANIFEST` does not list, such as compaction inputs already replaced and merge outputs not yet published, along with VACUUM's private `indexes/.vacuum-*` staging. Concurrent compaction or `VACUUM` can delete those files at any time, and a restore never loads them. It syncs files and directories before publishing `BACKUP_MANIFEST.json` by rename. An unpublished or partial directory is unusable. Protect the manifest alongside the files and retain a trusted record of the backup independently.

## Take and retain a snapshot

For a live node use HTTPS. The example assumes a shell **on the storage host or a Job sharing the exact same mount**. Set `SHARD_URL` to the storage node's base URL and `ADMIN_KEY_FILE` to a mounted key file. For a mesh listener set `MESH_DIR` to a directory containing the issuing CA and a client certificate and key. Do not put keys on command lines. Adapt the certificate options for a standalone node without client authentication.

<!-- illustrative -->
```bash
set -eu
name="retained-$(date -u +%Y%m%dT%H%M%SZ)"
trajectdb backup --url "${SHARD_URL:?}" --out "$name" \
  --api-key-file "${ADMIN_KEY_FILE:?}" --ca-cert "${MESH_DIR:?}/ca.crt" \
  --client-cert "$MESH_DIR/tls.crt" --client-key "$MESH_DIR/tls.key"
trajectdb verify-backup --backup "${BACKUP_ROOT:?}/$name"
```

Upload the verified directory, including hidden files, to independent immutable storage under a unique per-shard path. Retain the manifest, node ID, image digest, source prefix, key versions and an ingestion cutoff. Download into a new directory and repeat verification. Monitor the age of the newest **retrievable** recovery point. Quiesce ingestion and background jobs or use a replayable upstream cutoff when coordinating multiple shards. Independent snapshots do not establish a single cluster transaction.

### Kubernetes

The Helm shard root filesystem is read-only. `/tmp` is ephemeral. With `backupVerify.enabled=true`, set `backupVerify.sharedBackupClaimName` to an existing ReadWriteMany claim. The chart mounts it at `/scratch` in shards and in the [verification CronJob](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/backup-verify-cronjob.yaml).

**The CronJob is a drill. It deletes each successful snapshot and retains no backup.** It tests the backup request and checksum verification only. Failed attempts can leave scratch data. Use a separate scheduled Job for retention. Mount the same claim at the same path, authorize that Job to reach the shard HTTPS listener through NetworkPolicy, mount its mesh client identity and admin key, and use a distinct directory from the drill. Run verification and upload from that Job, then verify the independent copy before expiring staging data. Size the claim for concurrent runs. If disabling the chart drill, arrange the shard mount separately.

## Object-store primary and stateless storage

With the Helm default `objectStore.primary=true`, segments and manifests can exist **only in the bucket**. The local backup may contain WAL, identity, keys wrapped by a provider, custom tables, metadata and local caches. It does not walk the remote prefix. Stateless S3 stores additional state remotely and its local scratch copy is insufficient. Enable object versioning and retain immutable copies or object locks where supported. Use independent cross-region or cross-account replication and verify it includes every referenced object. Protect against deletion propagation and account for replication lag. Preserve external [key access](key-management.md).

1. Stop new writes, compaction and GC. Capture a consistent object inventory and matching local snapshots. Preserve the original data and record the exact per-node prefixes.
2. Recover a complete object version set into isolated storage. Restore referenced segment and state objects before exposing manifests. Verify the selected manifests reference existing versions. Keep destination writers stopped.
3. Verify the downloaded local snapshot, restore it to an unused volume, and provide the matching node ID, original storage keys and restored prefix. For stateless mode use the matching remote state and a fresh scratch directory. Keep networking isolated from production.
4. Start a single storage process with the recovery configuration. Use online `doctor`, `POST /api/v1/admin/scrub` and application read-back. Compare known traces, custom tables, deletes, permissions and object counts to the cutoff. Reconcile authoritative erasures and any later accepted writes. For replicated data see [quorum recovery](troubleshooting.md#46-multi-raft-quorum-loss-split-brain-recovery) before starting peers.
5. Restore service only after verification. Record the observed recovery time and missing write interval. Neither local WAL nor a replica count guarantees a recovery-point objective after storage loss.

## Restore a local snapshot

Set `SNAPSHOT` to the downloaded directory and `RECOVERY_DIR` to an isolated, unused target. Encrypted copies can be checked and installed as bytes. Reopening them requires the original keys. Avoid overwriting the only surviving copy.

<!-- illustrative -->
```bash
trajectdb verify-backup --backup "${SNAPSHOT:?}" &&
  trajectdb restore --backup "$SNAPSHOT" --data-dir "${RECOVERY_DIR:?}"
```

### Restoring a mounted data directory

Stop every writer and local reader before restoring. Mount the target volume at the usual data path, such as `/data`, and provide enough free space on that volume for the staged backup alongside the previous files. The restore process needs write permission inside the volume. It can run with a read-only container root filesystem.

1. **Lock and verify.** TrajectDB acquires the target's `.trajectdb.lock`, creates a private staging directory under the target, verifies the manifest, and checks the BLAKE3 digest again as it copies each file. Preparation failures leave the original data in place.
2. **Install.** TrajectDB syncs the staged tree and publishes a restore intent by renaming the staging directory. Under the same lock, it moves the previous top-level entries aside, installs the new entries, and removes the retired files. The target directory, its lock and the filesystem's `lost+found` stay in place.
3. **Recover after interruption.** The next writable open or restore discards uncommitted preparation or completes the recorded installation before opening the database. A read-only open refuses a pending restore. Do not delete the `.trajectdb_restore_*` working directory.

Older releases created sibling directories named `.trajectdb_restore_old_<pid>_<time>` and `.trajectdb_restore_staging_<pid>_<time>`. If the data directory is missing and a pair exists, writable startup reports the old path instead of creating an empty database. Those names do not identify the original destination. Verify which database the pair belongs to and preserve both copies until recovery has been checked.

## Point-in-time recovery limits

The [WAL archive](https://github.com/future-agi/trajectdb/blob/main/src/storage/wal.rs) is local. Flushes rotate WAL segments. By default the archive prunes old segments above **4,096 segments or 512 MiB**, keeping at least the newest segment. Positive values of `TRAJECTDB_WAL_ARCHIVE_MAX_SEGMENTS` and `TRAJECTDB_WAL_ARCHIVE_MAX_BYTES` change those limits. A local archive is not off-host WAL shipping.

Estimate time to first pruning from the smaller of remaining bytes divided by observed archived bytes per second and remaining segment slots divided by archived segments per second. Include peak flush rates. This estimate is **not a sliding window**. A positive `wal_archive/ARCHIVE_PRUNED_LSN` blocks full replay even for a recent target. A backup taken after pruning can contain that same marker. Restoring it cannot recreate missing history. Never clear the marker to force replay.

1. Preserve the source and work on a consistent, isolated copy. Check `wal_archive/ARCHIVE_PRUNED_LSN`, the archive index and active WAL files. Stop if the marker is positive or history is incomplete. Use a verified snapshot and authoritative upstream replay instead.
2. Identify the last known clean main-WAL LSN for **this shard** from retained telemetry and audit evidence. A sampled `trajectdb_wal_last_lsn` is only a bound. Check it against the source.
3. On an isolated unencrypted copy, submit `RESTORE PITR '/path/to/source' TO '/path/to/new-target' LSN 42` to a separate admin SQL process with access to both paths (the SQL statement returns `(target_dir, target_lsn, wal_replayed, notes)`; note that the default <data_dir>/backups rejects the source unless both paths reside under an allowed `--copy-allowed-dir` root). Substitute the verified LSN and paths. The [SQL executor](https://github.com/future-agi/trajectdb/blob/main/src/query/executor.rs) calls the unkeyed API. Encrypted replay requires the Rust API `TrajectDb::restore_point_in_time_with_keyring` and all relevant keys.
4. Verify the staged result before routing traffic. Replay includes logged span deletes but excludes independent custom MergeTree table WALs. Recover custom tables from full snapshots or a separate source. Reconcile later erasures before opening reads.

**Erasure and the local archive.** `DELETE USER`, `PURGE TRACE`, `DELETE FROM spans` and `VACUUM` do not rewrite or prune `wal_archive/`. WAL segments that hold records written before an erasure keep those records once archived, until archive retention removes the segments. Without at-rest encryption, those records, including identifiers such as `user_id`, are readable as plain bytes. Apply the same access controls and retention to `wal_archive/` and its copies as to backups. A replay to an LSN before the erasure brings the erased rows back.

## 5. Sequential WORM `.ttape` Cold Archives

For long-term regulatory retention (180+ days, Glacier Deep Archive, or immutable WORM object locks), TrajectDB packages cold segments and Merkle packfiles into sequential `.ttape` (`TTAP`) containers (`src/storage/tiering.rs`):

- **Binary Framing:** `[Magic "TTAP" 4B][Version u32][EntryCount u64]`, followed by per-entry `[PathLen varint][Path][BLAKE3 32B][RawLen u64][CompLen u32][LZ4 Payload][EntryCRC32C u32]`, closed by `[FullTapeCRC32C u32][Magic "TTAP" 4B]`.
- **Dual Integrity Verification:** `read_and_verify_tape_archive` checks the full-tape CRC32C, every entry's CRC32C, decompressed length, and every entry's BLAKE3-256 hash before extracting any file (with strict path-traversal rejection).
- **Live rows:** `ARCHIVE TO TAPE` replaces partially deleted local `.tseg` files with live-only segments under new IDs, even without `OFFLOAD`. It fails before writing the tape if a selected segment still has deletions, for example because a branch pins it. This does not scrub unreferenced blobs from shared append-only Merkle packs or modify existing tapes.
- **Restore from Tape:** `TrajectDb::restore_from_tape(tape_path)` (`RESTORE FROM TAPE`) verifies all CRC32C and BLAKE3 hashes up front, merges append-only `chunks/` files without shrinking or overwriting live files (failing closed on byte divergence before any file is written; the exception is a live `chunks/compaction_edges.log` rewritten by KMS key rotation, which is kept when it decodes under the current key ring and still contains every compaction edge, trace owner and trace head on the tape), writes missing or extending files per-entry via `.restore.tmp` + `sync_data()` + `rename()`, and rebuilds `chunks/merkle_idx/` while refreshing the columnar read handle whenever any chunk file was written. If chunk files were written and moving `merkle_idx/` aside or reopening the Merkle store then fails, the database switches to read-only and rejects writes with `database switched to read-only after failed tape-restore Merkle index reopen; restart required`. Restart the process; the next open rescans the packs.

**Erasure history:** Back up `segments/tape_purges.ledger` with the database. Each local `DELETE USER`, `PURGE TRACE` or unrestricted simple `DELETE FROM spans` equality on `user_id` or `trace_id` appends a record even when no matching rows are mounted. The ledger retains BLAKE3 digests of erased identifiers and local WAL positions indefinitely, including on databases that have not yet written tapes. Records are encrypted when database encryption is active. Otherwise the digests are visible and guessable identifiers can be matched against them. Treat the ledger and its backups as sensitive data; monitor disk usage and do not delete it after a restore.

**Restore boundaries:** Before registering a segment, the engine marks matching rows deleted when the latest recorded purge LSN is at least the segment's minimum LSN. There are no per-row LSNs. If a memtable flush or compaction combined rows from before and after a purge, this conservative rule can also hide legitimate later rows with the same identifier. Only segments whose minimum LSN is strictly above the cutoff are exempt. Restore rejects non-`.tseg` entries under `segments/` and files that differ from the live segment of the same name; it does not replace local deletion vectors or the ledger with tape metadata.

**Upgrade:** The first writable local open without a ledger imports user and trace purges (including simple `DELETE FROM spans` equality deletes on `user_id` and `trace_id`) from the retained WAL and `wal_archive/`. On a database that was upgraded from plaintext to at-rest encryption, migration reads pre-encryption plaintext segments strictly older than the earliest encrypted segment while continuing to reject plaintext segments at or after the encryption boundary. An unreadable or damaged archived WAL segment blocks this open rather than silently omitting erasures; recover the affected files from a verified backup and retry. WAL history pruned before upgrade cannot be reconstructed this way.

**Crash recovery and ledger integrity:** On a writable open, if a crash tore the final frame at EOF of `segments/tape_purges.ledger`, TrajectDB logs a `[trajectdb-tape-purges] warning: repaired torn tail` message, truncates the ledger cleanly to the last valid frame boundary with `sync_data()`, and replays any committed `DELETE USER`, `PURGE TRACE`, or simple `DELETE FROM spans` (`user_id` / `trace_id`) WAL records to re-persist the ledger. Read-only opens refuse to modify a torn ledger and require a writable open first. Invalid header magic (`TPURG001`), mid-file frame corruption (any damaged frame followed by additional bytes or a later valid frame), or encryption/key mismatches always fail closed; restore `segments/tape_purges.ledger` from a verified backup and retry.

**Before serving a restore:** WAL positions are local to one database history. A foreign tape's minimum LSN can exceed a destination purge LSN even if the destination erased the same identifier later. A fresh database or older backup can also lack the required history. Restore such tapes in isolation and reconcile erasures against the authoritative records before allowing reads. Arbitrary SQL predicates are not replayed against historical tapes.

**Named-key retirement scope:** A pre-shred backup can retain a sealed named key in `kms/named_keys.tae2` and omit later retirement records. Restrict access to backups, enforce retention schedules, and reconcile retirements against an independent ledger before serving a restored copy (re-running `SHRED ENCRYPTION KEY` for any retired name still active or pending, then confirming with `PROVE ERASURE`).

---

## Recovery drill checklist

Record the backup identity, storage version set, key versions, elapsed recovery time, last confirmed write and any differences. Exercise the full path including retrieval to fresh storage, encrypted restart, a known trace and a custom table read, a test write, and reconciliation against the upstream record. Review [incident response](troubleshooting.md) if counts diverge. Keep recovery environments isolated until the discrepancy is understood.
