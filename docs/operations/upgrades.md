# Upgrades and rollback

## Supported paths and preflight {#preflight}

Review the [release notes](../releases/index.md) for every intervening release. There is no general guarantee that an older process can open a directory written by a newer one. Test the exact upgrade and rollback on a restored copy first.

Record the binary digest, command flags, replication membership, table counts and representative query results. Verify an off-node backup, remote object versions, encryption keys, audit checkpoints and available scratch space. Pause background maintenance, migrations and garbage collection.

## Format checkpoints {#formats}

| Release boundary | Stored state to check | Consequence |
| --- | --- | --- |
| [0.9.0](https://github.com/future-agi/trajectdb/blob/main/CHANGELOG.md) | Text index moved from TIX1 to TIX2. | Verify index compatibility and rebuild derived indexes with the matching reader if required. |
| [0.10.0](https://github.com/future-agi/trajectdb/blob/main/CHANGELOG.md) | Disk-backed custom table segments. | Preserve catalog, WAL and segments together. The current [reader](https://github.com/future-agi/trajectdb/blob/main/src/storage/custom_tables.rs) handles CTSG versions 1 and 2. |
| [1.8.0 to 1.8.1](maintenance-and-compaction.md) | Last-write-wins reconciliation markers. | See the stopped-node procedure below if the older binary wrote data. |
| [1.12.0](https://github.com/future-agi/trajectdb/blob/main/CHANGELOG.md) | New column codecs and remote custom-table manifests. | Test old-reader compatibility before allowing new writes or compaction. |
| [Unreleased](../releases/index.md) | Edge checkpoints and replication changes. | Read the exact revision’s compatibility notes before downgrading or mixing peers. |

## Order and version skew {#order}

1. If the selected releases do not explicitly support mixed peers, schedule downtime and stop writes. Keep clients on the old deployment until validation.
2. Upgrade storage shards first. For replicated groups with an established rolling path, change one member at a time. Wait for quorum, catch-up and matching reads after each change. A single-replica shard is unavailable while it restarts.
3. Check reader visibility, then upgrade coordinators and verify requests through each routing path. Resume compactors and other background writers only after confirming every reader understands new formats.
4. Compare counts, sampled payloads, aggregates and high-water marks. Resume writes gradually and retain the rollback snapshot.

**Score deletes in Multi-Raft clusters.** Coordinators now replicate each score row's `is_deleted` / `_peerdb_is_deleted` flag inside the `ingest_score_batch` Raft command. An older replica ignores the flag and stores the row as a live score, and the mixed-version check does not catch this because the command name is unchanged. Upgrade every shard replica before any coordinator, as in step 2. Raft entries committed before the upgrade carry no flag, and replay or snapshots do not repair them. After every replica and coordinator runs the new release, re-send from your CDC source the score deletes issued before or during the upgrade.

## Downgrade and rollback {#rollback}

If validation fails, stop writes and preserve the failed state. Point clients back to a consistent old cluster or restore the pre-upgrade snapshot into an isolated directory with its matching binary and keys. Reconcile intervening writes before routing traffic. A deployment rollback alone does not reverse new storage formats.

For a directory written by 1.8.0, stop the node and back it up. Before returning to 1.8.1 or later, remove only the stale `lww_reconciled` marker and preserve `lww_unreconciled`. The next open must derive reconciliation state again. See [maintenance](maintenance-and-compaction.md) and the [deployment procedure](production-deployment.md).
