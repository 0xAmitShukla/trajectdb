# Storage keys and rotation

Choose the encryption configuration **before the first write**. A server started with a KeyRing rejects [plaintext WAL frames](https://github.com/future-agi/trajectdb/blob/main/src/storage/wal.rs). Adding a Secret to an existing plaintext directory is not a supported in-place migration. For a migration preserve the original, initialize a fresh encrypted target, import through supported application interfaces, reconcile data and test a restart and restore before redirecting traffic.

## Static KeyRing

The [KeyRing parser](https://github.com/future-agi/trajectdb/blob/main/src/crypto/aead.rs) accepts a bare 64-character hex string for key ID 1 or JSON with numeric `active_kid` and a `keys` object mapping decimal ID strings to hex values. Use a fresh random key per installation. This example creates a private file in a fresh directory. Store it in a secret manager and retain a protected recovery copy separately from the data.

<!-- illustrative -->
```bash
umask 077
keydir=$(mktemp -d)
openssl rand -hex 32 > "$keydir/kms-keys"
```

Mount it for `--kms-key-file`. The Helm chart uses `kms.existingSecret` and key `kms-keys`. Keys needed for recovery include those for archived WAL, manifests, replicas, backups, audit history and tapes. Restrict access to key material and keep its version history.

### Rotate a static ring in two stages

1. **Distribute first.** Generate an independent key with a new ID. In your secret manager construct the new JSON ring with both entries under `keys`. Keep `active_kid` on the old ID. Update and restart every consumer using the [upgrade procedure](production-deployment.md#rolling-upgrades-and-rollback), including shards, readers, coordinator spill, compactors, GC and any mirror or maintenance jobs. Replace old job templates and wait for old processes to exit. Confirm each role loaded the new Secret version and reads old data. A projected Secret update alone does not reload a running KeyRing.
2. **Activate second.** Keep both keys and change `active_kid` to the new ID. Roll shards and other writers, then remaining consumers. Verify new writes, compaction, reads by every role, WAL replay and restore in isolation. To revert activation, keep both IDs and select the old writer ID. Restoring a single-key Secret after new writes can strand data.

Remove the old key only after demonstrating that no live or recoverable state still needs it. Include retained object versions, snapshots, delayed replicas, pending jobs and backups. Activation does not rewrite historical data.

## Cloud envelope keys

[The CLI](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) configures envelope providers independently of the Helm static ring. The chart has **no `kms.provider` value**. A provider-backed deployment needs explicit process configuration and provider credentials.

- GCP KMS uses a static `TRAJECTDB_KMS_GCP_TOKEN`. The CLI does not use the refresh provider. Boot unwraps data keys into memory. Token expiry need not interrupt existing reads, but restart, unwrap and rotation can fail. Refresh the credential via your deployment system before the token expires and rehearse restart. Do not infer KMS access from working GCS Workload Identity.
- AWS KMS reads `TRAJECTDB_KMS_AWS_ACCESS_KEY` and `TRAJECTDB_KMS_AWS_SECRET_KEY` or `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. Supply the session token for temporary credentials. The KMS path has no IRSA refresh. Renew credentials before restart or rotation.
- Vault Transit needs a valid token and endpoint. Plan renewal and verify access to old key versions.

Preserve `kms/envelopes.json` or the corresponding stateless object with the recovery point. Verify the provider can still unwrap every referenced key. An envelope rotation request on a single process does not distribute static keys across a cluster. See [enterprise security](enterprise-security.md) and [backup and restore](backup-restore-pitr.md).
