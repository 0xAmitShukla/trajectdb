# Enterprise security and cryptography

The [default full build](https://github.com/future-agi/trajectdb/blob/main/Cargo.toml) uses `aes-gcm`, `hkdf`, `sha2` and `rustls` with the `ring` provider. Consult the build manifest and lockfile for the dependency set. Keep API keys out of shell history and process arguments. See [key management](key-management.md) and [Helm trust domains](kubernetes.md#secret-inventory).

## 1. Pure-Rust OIDC / JWT Single Sign-On

The [identity verifier](https://github.com/future-agi/trajectdb/blob/main/src/security/enterprise.rs) supports RS256 and HS256.

- **RFC 7518 §3.3 Key Strength Enforcement:** RSA JWKs and signatures strictly require a **minimum 2048-bit modulus (`MIN_RSA_MODULUS_BYTES = 256`)** — weaker keys are hard-rejected.
- **Fail-Closed Validation:** Always rejects `alg: "none"`, algorithm confusion, tampered signatures, expired `exp`, future `nbf` (beyond configurable clock skew), wrong `iss`, and wrong `aud`.
- **Zero Implicit Privilege Escalation:**
  - Strict `role_claim` and `tenant_claim` lookup with **zero silent fallback** to alternate claim names.
  - If the JWT contains the claim named by `tenant_claim`, its value must be a non-blank JSON string, a signed 64-bit integer, or an array containing exactly one non-blank string. Strings are trimmed and integers use decimal notation, so `"1042"`, `1042` and `["1042"]` bind the same tenant. Other values, including `null`, `1042.0`, blank strings and multi-element arrays, are rejected (`403 Forbidden` over HTTP) even for allowlisted admins.
  - The case-insensitive **`admin_roles`** allowlist defaults to **empty**. An allowlisted role gets unrestricted admin access only when the configured tenant claim is absent. With a valid tenant claim it gets a tenant-scoped writer role, not admin or superuser access.
  - Explicit case-insensitive **`write_roles`** allowlist (default: **empty**). Tenant-scoped non-admin tokens with an unlisted OIDC role receive a dynamic read-only `oidc_*` role bound to their tenant RLS scope; any non-admin OIDC token **without** a tenant claim is rejected fail-closed (`403 Forbidden` on HTTP, ClickHouse `Code: 516` on Coordinator Native TCP, SQLSTATE `28P01` on Coordinator PGwire) even if its role name matches `write_roles` or a local RBAC role (OIDC tokens never inherit local RBAC roles by name).
  - Verified tenant claims automatically bind dynamic tenant RLS policies scoped to `table_name: "*"` (protecting both built-in telemetry tables and user-created SQL tables!).
- **Auth Gate Enforcement:** Configuring OIDC immediately sets `requires_auth() == true` across HTTP, ClickHouse TCP, gRPC, and PGwire (preventing unauthenticated fallbacks on OIDC-only deployments). Browser `Origin`/`Sec-Fetch-Site` checks and non-wildcard CORS protections run in every auth mode (including no-auth local mode). `Host` validation runs on loopback listeners in every auth mode and, when authentication is off, on every listener except health and metrics probes; an authenticated non-loopback listener checks `Host` only when `--allowed-hosts` is set.

### OIDC CLI Flags & Environment Variables

| CLI Flag | Environment Variable | Default / Description |
| :--- | :--- | :--- |
| `--oidc-issuer URL` | `TRAJECTDB_OIDC_ISSUER` | Required `iss` claim (e.g. `https://accounts.google.com` or Okta/Auth0 issuer) |
| `--oidc-audience AUD` | `TRAJECTDB_OIDC_AUDIENCE` | Required `aud` claim (e.g. `trajectdb-prod`) |
| `--oidc-jwks-file PATH` | `TRAJECTDB_OIDC_JWKS_FILE` | Path to JWKS JSON file (`keys: [...]` containing RSA-2048+ or `oct` keys) |
| `--oidc-jwks-json JSON` | `TRAJECTDB_OIDC_JWKS_JSON` | Inline JWKS JSON string |
| `--oidc-hs256-secret SECRET` | `TRAJECTDB_OIDC_HS256_SECRET` | Optional raw HS256 shared secret |
| `--oidc-allowed-algs LIST` | `TRAJECTDB_OIDC_ALLOWED_ALGS` | Comma-separated allowlist (default: `RS256,HS256`; recommend `RS256` in prod) |
| `--oidc-role-claim NAME` | `TRAJECTDB_OIDC_ROLE_CLAIM` | Primary JWT claim for user role(s) (default: `role`) |
| `--oidc-tenant-claim NAME` | `TRAJECTDB_OIDC_TENANT_CLAIM` | Primary JWT claim for tenant isolation (default: `tenant_id`) |
| `--oidc-tenant-column COL` | `TRAJECTDB_OIDC_TENANT_COLUMN` | Column enforced by auto-provisioned RLS (default: `user_id`; set `project_id` or `org_id` for multi-tenant SaaS) |
| `--oidc-clock-skew-secs N` | `TRAJECTDB_OIDC_CLOCK_SKEW_SECS` | Allowed `exp`/`nbf` clock skew in seconds (default: `60`) |

### Live OIDC configuration

Use the authenticated admin endpoint `GET /api/v1/security/oidc` to inspect settings and `POST /api/v1/security/oidc` to update them. Verify the issuer, audience, signing keys and explicit roles on each node. Keep deployment configuration consistent with live settings before rolling pods.

## 2. Indexed Auth Cache, Per-Session `SET ROLE`, ClickHouse TCP Re-Auth & Tenant Isolation

TrajectDB hardens multi-tenant authentication, ClickHouse Native TCP sessions, catalog objects, and write isolation under high concurrency (`src/security/mod.rs`, `src/server/clickhouse_tcp.rs`, `src/engine.rs`, `src/server/routes.rs`):

- **Indexed BLAKE3 Auth Lookup (`AuthLookupCache`) & Default-Deny Table ACLs:** Uses fast domain-separated BLAKE3-256 key hashes (`hash_api_key_bytes` + constant-time `ct_bytes_eq`) stored in an indexed cache separate from the database lock — eliminating PBKDF2 latency on the HTTP/TCP auth hot path while keeping persisted SCRAM-SHA-256 verifiers for PGwire. Rebuilt atomically on `CREATE ROLE`, `DROP ROLE`, `GRANT`, `REVOKE`, `CREATE POLICY`/`DROP POLICY`, OIDC config updates, key changes, WAL replay, and persisted to `<prefix>/stateless_state/rbac_state.json` in `--stateless-s3` mode. Non-superuser roles created via SQL `CREATE ROLE` start with an empty `allowed_tables` set meaning **no tables granted** (fail-closed HTTP `403` / SQL `permission denied`), and revoking a role's last table grant returns it to zero table access; wildcard access requires an explicit `"*"` grant (`GRANT SELECT ON *` / `ALL`). Roles bootstrapped from `--api-keys-file` / `TRAJECTDB_API_KEYS` and OIDC tenant-scoped roles default to explicit `"*"` (to narrow them, first run `REVOKE SELECT ON * FROM <role>` then explicit `GRANT SELECT ON <table>`). Pre-v2 persisted roles without `"table_acl_v": 2` and with empty `allowed_tables` are migrated on decode to explicit `"*"` with a `[SECURITY WARNING]` logged once per role per process so existing deployments do not silently lose access.
- **Incremental tenant-scope onboarding:** The first sign-in for a new OIDC tenant scope takes the database write lock to record one dynamic `oidc_*` role and one RLS policy (persisted on writers, in memory on read-only readers), then adds both to the cache without a full rebuild. Later sign-ins for that scope use only the cache. WAL followers and PITR restores rebuild the cache once per replicated batch.
- **ClickHouse Native TCP Live Per-Query Re-Auth & TLS 1.3:** Every `Client::Query` on `--clickhouse-tcp-port` re-evaluates live RBAC/OIDC state so revoked keys, dropped roles, and policy updates take effect immediately on long-lived connections (returning ClickHouse `Code: 497` on denial, rejecting `Client::Data` blocks before draining when lacking `can_write`, never logging raw API keys to audit logs, and wrapping all sockets in `rustls` TLS 1.3 when `--tls-cert`/`--tls-key` are configured).
- **ClickHouse HTTP Auth Parity:** Accepts `Authorization: Bearer <key>`, **HTTP Basic Auth** (`user:key` or `key:`), and **`X-ClickHouse-User` / `X-ClickHouse-Key`** headers cleanly through the same auth & RBAC pipeline.
- **Per-Session `SET ROLE` Isolation:** Eliminates process-global active-role state; `SET ROLE` uses per-thread `thread_local!` storage keyed by `instance_id`, and stateless `query_as_role` / `query_in_session` executions never inherit or leak thread-local role state.
- **Server-Stamped RLS `SpanLwwKey`, Internal-Attribute Anti-Spoof & Tenant-Scoped Scores:** LWW deduplication, read-time dedup, local/stateless compaction, and tombstone watermarks key spans by `SpanLwwKey(lww_tenant_scope, trace_id, span_id, raw_span_id)`, where `lww_tenant_scope` prefers the server-stamped reserved `__trajectdb_rls_scope` (sorted `;`-delimited `col=val` from enforced write RLS, preserved across Multi-Raft log & snapshots, WAL follower, shard rebalance export/import, and geo-replication hops) while bare `tenant_scope()` remains unchanged for rollups, CDC sinks, and geo residency. Public ingest paths strip/reject client-supplied `__trajectdb_raw_*` and `__trajectdb_rls_scope` markers.
- **Custom Table, MV & Dictionary Security:** Enforces `owner_role`/`tenant_scope` access (`check_owner_access`), blocks shadowing reserved built-in tables, enforces per-dictionary & per-row tenant RLS on `dictGet*`/`dictHas`, and strictly gates `FILE` dictionary sources to **admins only** with canonicalized `allowed_file_dirs`, regular-file (`is_file()`) checks, and **`32 MiB` bounded off-lock reads**.
- **Strict `CREATE ROLE` Duplicate Guard, `--api-keys-file` Restart Safety & Real SIEM Actor Attribution:** Duplicate SQL `CREATE ROLE <name>` fails fast with an explicit error (`sync_cli_api_key_roles` reconciles `--api-keys-file` / `TRAJECTDB_API_KEYS` on boot and on `reader` remote SST refreshes), and all SQL DDL / admin endpoints record the real authenticated `actor` in `AuditLogger` via `AuditActorGuard`.
- **Atomic Tenant Write-Scope RLS Validation:** Enforced across `POST /api/v1/spans`, `POST /api/v1/spans/batch`, `POST /api/v1/scores`, OTLP `POST /v1/traces`, ClickHouse HTTP & Native TCP `INSERT`s, and the **Coordinator (`--api-keys-file`) pre-quorum** before Multi-Raft replication — rejecting cross-tenant writes with HTTP `403 PermissionDenied` (or ClickHouse `Code: 497`). For custom-table row ingestion, the stored value after column conversion must match an allowed policy value. Only omitted or `null` scope fields can be filled from a single allowed value. Blank strings are rejected, and roles with multiple allowed values must specify one.

---

## Cloud KMS envelope encryption

[Provider setup](key-management.md#cloud-envelope-keys) is separate from the Helm static ring. The CLI uses a **static** `TRAJECTDB_KMS_GCP_TOKEN` for GCP KMS and static access keys for AWS KMS. It does not refresh the GCP token or obtain AWS KMS keys through IRSA. A running process can continue using data keys already unwrapped at boot while an expired credential prevents restart or rotation. Helm has no `kms.provider` setting.

### Plaintext storage metadata

Transparent data encryption (TDE) protects supported payloads. Anyone who can read the data directory or a backup may still see storage metadata. Examples include the following files when present.

| Path under the data directory | Visible information |
| --- | --- |
| `segments/MANIFEST` | Segment names, flush progress and cold object references |
| `TIER_MANIFEST.json` | Retention policy and per-segment file name, tier, time range, size, row count, cold object key and tape path |
| `wal_archive/ARCHIVE_INDEX` | Archived segment IDs and log sequence number ranges |
| `wal_archive/ARCHIVE_PRUNED_LSN` | Last pruned log position |
| `mv_watermark.lsn`, `score_mv_watermark.lsn`, `span_views.lsn` | Materialized view replay and rebuild positions |
| `custom_tables/<table>/`, `custom_tables/<table>.wal`, `custom_tables/<table>.snap` | Table names in directory and file paths |
| `databases.json` | Database names |
| `mv_states/<view>.bin`, `mv_states/<view>.wal`, `mv_states/<view>.seen.<n>.sst` | Materialized view names in file paths |
| `dictionaries/<name>.json` | Dictionary names in file paths |
| `audit/siem_audit.jsonl` (or the `--audit-log-path` file) | Every audit record in clear JSON: sequence, timestamp, actor, role, tenant, action, resource, outcome and chain hashes. TDE does not encrypt this file; its hash chain and MAC protect integrity only. |

In a backup, `BACKUP_MANIFEST.json` also lists the captured paths in plaintext. Keep sensitive values out of database, table, view and dictionary names. Restrict filesystem and backup access even when `SHOW ENCRYPTION STATUS` reports encrypted writers.

### Supported KMS Providers (`--kms-provider` / `TRAJECTDB_KMS_PROVIDER`)

| Provider | CLI Value | Protocol / Endpoint | Required Auth Env Vars |
| :--- | :---: | :--- | :--- |
| **AWS KMS** | `aws` (`aws_kms`) | Native AWS SigV4 (`TrentService.GenerateDataKey` / `Decrypt`, default `https://kms.<region>.amazonaws.com`) | `TRAJECTDB_KMS_AWS_ACCESS_KEY` (or `AWS_ACCESS_KEY_ID`), `TRAJECTDB_KMS_AWS_SECRET_KEY` (or `AWS_SECRET_ACCESS_KEY`), optional `AWS_SESSION_TOKEN` & `TRAJECTDB_KMS_AWS_REGION`/`AWS_REGION` |
| **GCP Cloud KMS** | `gcp` (`gcp_kms`) | Cloud KMS REST v1 (`:encrypt` / `:decrypt`, default `https://cloudkms.googleapis.com`) | `TRAJECTDB_KMS_GCP_TOKEN` (OAuth2 bearer token); `--kms-key-id` set to full `projects/.../cryptoKeys/...` resource |
| **HashiCorp Vault Transit** | `vault` (`vault_transit`) | Vault HTTP/TLS Transit API (`/v1/{mount}/encrypt\|decrypt/{key}`) | `TRAJECTDB_KMS_VAULT_TOKEN` (or `VAULT_TOKEN`), `--kms-endpoint` (or `TRAJECTDB_KMS_VAULT_ADDR` / `VAULT_ADDR`), optional `TRAJECTDB_KMS_VAULT_MOUNT` (default `transit`) & `VAULT_NAMESPACE` |
| **Local KMS** | `local` | HKDF-SHA256 + AES-256-GCM local master key wrapping (dev / air-gapped) | `--kms-local-secret` or `TRAJECTDB_KMS_LOCAL_SECRET` |

Additional KMS transport flags:
- `--kms-key-id ID` (`TRAJECTDB_KMS_KEY_ID`, default `trajectdb-master`)
- `--kms-endpoint URL` (`TRAJECTDB_KMS_ENDPOINT`)
- `--kms-cache-ttl-secs N` (`TRAJECTDB_KMS_CACHE_TTL_SECS`)
- `--kms-ca-cert`, `--kms-client-cert`, `--kms-client-key` (`TRAJECTDB_KMS_CA_CERT` / `CLIENT_CERT` / `CLIENT_KEY`) for private CA / mTLS KMS endpoints.

For a provider-backed node, `POST /api/v1/security/kms/rotate` requests a new data key. Before rotating, validate provider access, preserve wrapped envelopes and confirm all other processes can read the new key. For a static ring use [staged distribution](key-management.md#rotate-a-static-ring-in-two-stages) instead.

## 4. Tenant-Scoped Blob & Media ACLs (Cross-Tenant Dedup + 403 Isolation)

TrajectDB stores content-addressed multimodal blobs (`POST /api/v1/blobs`), lossless raw images (`POST /api/v1/media/image`), and trace media (`POST /api/v1/media`) in a shared BLAKE3 Merkle-DAG so identical FastCDC chunks and visual frames deduplicate globally.

To prevent cross-tenant oracle leaks without sacrificing deduplication, `MediaAclStore` (`src/security/enterprise.rs`) persists an atomic **`<data_dir>/media_acl.json`** mapping `media_hash -> HashSet<tenant_scope>`:

- When Tenant A uploads a blob or raw image, its `tenant_scope` is authorized on that `blob_hash` / `media_hash`.
- If Tenant B later uploads byte-identical data, physical FastCDC chunks deduplicate on disk while Tenant B is also granted ACL access to that hash.
- If Tenant C attempts `GET /api/v1/blobs/{hash}` or `GET /api/v1/media/image/{hash}` — or passes Tenant A's `prev_frame_hash` as a temporal delta base without owning it — TrajectDB **fails closed with HTTP `403 Forbidden`** and records an audit denial event!
- Media tracks (`POST /api/v1/media/tracks`) reject client-supplied `chunks`, `last_keyframe_hash` and `last_keyframe_dhash` with `403` on create and on owner re-POST, so a track's keyframe base only ever comes from its own appends. For non-admin callers, the `POST /api/v1/media/tracks/{id}/chunks` reply reports `deduplicated: true` (with `stored_bytes: 0`) only when the chunk matches that track's own previous keyframe. A chunk that deduplicates against bytes stored by any other track or tenant is still stored once on disk, but the reply shows `deduplicated: false` and `stored_bytes` equal to the encoded payload length, exactly as for a first upload.

---

## SIEM log growth and archival

The [audit logger](https://github.com/future-agi/trajectdb/blob/main/src/security/enterprise.rs) appends JSONL to `<data_dir>/audit/siem_audit.jsonl` by default. A `trajectdb reader` with one prefix uses `<data_dir>/audit/siem_audit.jsonl`. With several prefixes, each mounted shard keeps its own ledger at `<data_dir>/shard_<i>/audit/siem_audit.jsonl`, where `<i>` is the prefix's 0-based position in `--object-store-prefixes`. Without `--data`, `<data_dir>` is `trajectdb_reader_<node_id>` under the OS temporary directory, so the ledger lasts only as long as that directory (the Helm reader mounts `/tmp` as a pod `emptyDir`). With `--audit-log-path`, every shard in the reader process appends to one hash chain in that file. The ledger is locked to that process, and a second process opening it fails with an 'audit ledger ... is locked' error. There is **no automatic rotation or size cap**. Track bytes per day, free capacity and verification time. Normal startup uses an authenticated checkpoint and surfaces any anchor/MAC mismatch via `checkpoint_problem` on `GET /api/v1/audit/verify`; if a checkpoint is missing, opening can read the entire file and a non-empty unanchored log is suspect. Mutating, auth, KMS, GDPR, and denied events synchronize and advance the checkpoint immediately; successful read-only `SELECT` outcomes are buffered and synchronize at least every 256 buffered reads and on clean shutdown (`flush_checkpoint()`), so an ungraceful `SIGKILL` can leave up to 255 trailing read-only `SELECT` records unanchored (reopening rolls forward authenticated records, while offline truncation of that unsynced read tail is not caught without an external anchor). Anyone with read/write access to the data directory (including the local MAC key file, or companion files placed alongside a custom `--audit-log-path` whose parent directory is not `audit`) can rewrite history or delete both the ledger and anchor together to start at 0 entries; ship checkpoints to independent WORM/SIEM storage for external tamper resistance. Upgrading a legacy v1 ledger without a checkpoint blocks client mutations until you run `trajectdb audit-upgrade`. Verification walks the chain. Budget for both file growth and verification. The log is written as plaintext JSON even when TDE is on, and `SHOW ENCRYPTION STATUS` reports `audit_log` as not encrypted. Restrict access to it as you would to a backup.

### Collect audit pages {#audit-export-pages}

Collect events through `GET /api/v1/audit/logs` and check `GET /api/v1/audit/verify`. Ship checkpoints independently to detect simultaneous rollback of the ledger and its local anchor.

### Checkpoint coverage of read outcomes {#audit-checkpoint-window}

Successful read-only query outcomes are buffered: they are appended without moving the authenticated checkpoint. The checkpoint covers them once 256 records lie past it, when the next mutation intent is written, when any other event is written while [`audit_fsync`](../reference/configuration.md) is on (the default), when `serve` or `reader` shuts down after `SIGTERM` or `SIGINT`, before an online backup, and when the ledger closes. A stop that skips all of these, such as `SIGKILL`, a crash or power loss, can leave up to 255 trailing successful read records outside the checkpoint. Those records can be lost. Removing them also leaves `GET /api/v1/audit/verify` at `valid: true` after restart, because reopening accepts every complete, authenticated record past the checkpoint. With `audit_fsync = false`, only mutation intents move the checkpoint immediately, and the same 256-record window applies to every other event.

### Verify and archive the audit ledger {#audit-verification}

1. For archival, stop the writer and copy the complete log and matching anchor as a unit. Preserve the MAC key or the required encryption keys separately. For the default path the companion files are `.siem_audit_anchor.json` and, when used, `.siem_audit_mac.key` in the data directory.
2. Do not use copy-truncate, delete the anchor or rename only the active log. To start a new chain, archive and verify the complete old chain, record its final head externally and start with a distinct `--audit-log-path` **and filename stem**. Confirm the new anchor and successful verification after new events. Preserve the old history for independent checks. There is no automatic cryptographic link across chains.

## Internal TLS

| Trust domain | Process and flags | Identity |
| --- | --- | --- |
| Public ingress | `coordinator --tls-cert --tls-key` | `tls.existingSecret` for external HTTPS and optional SQL ports |
| Shard HTTP | `coordinator --shard-ca --shard-client-cert --shard-client-key` | `meshTls.coordinatorSecret` for the client, `meshTls.existingSecret` on the shards |
| Data Multi-Raft | `serve --multi-raft-bind --multi-raft-peers --multi-raft-ca --multi-raft-client-cert --multi-raft-client-key` with server TLS and `--tls-client-ca` | Per-pod mesh identities with exact DNS SANs. `--multi-raft-allowed-peers` supports explicit node bindings. A shared `--raft-peer-token` alone does not identify individual peers. |
| Topology Raft | `raft --peer-ca --peer-client-cert --peer-client-key --verify-peer-identity` with server TLS and `--tls-client-ca` | `raft.tls.existingSecret` for peer leaves |
| Topology reader | `coordinator --raft-ca --raft-client-cert --raft-client-key` | `raft.tls.clientSecret` for the topology client |

## Verify compliance evidence

The CLI fetches signed evidence from a running node. Set `SHARD_URL` to its HTTPS base URL and `ADMIN_KEY_FILE` to a mounted admin key. Supply the issuing CA and client identity for an mTLS listener.

<!-- illustrative -->
```bash
trajectdb verify-compliance --url "${SHARD_URL:?}" \
  --api-key-file "${ADMIN_KEY_FILE:?}" --ca-cert "${MESH_DIR:?}/ca.crt" \
  --client-cert "$MESH_DIR/tls.crt" --client-key "$MESH_DIR/tls.key" \
  --fetch-attestation-key
```

### Hardware attestation scope {#hardware-attestation}

For independent signer verification, replace `--fetch-attestation-key` with `--public-key` and a trusted key file obtained separately. Fetching both the report and the key from the server checks consistency with that server's key. Self-tests do not scan dependency advisories. The historical `external_crypto_cves` field in version 1 evidence was hard-coded and cannot establish advisory status.

Intel TDX v4 and AMD SEV-SNP v2 quote parsing and verification exist only as a Rust library API (`src/security/tee_attestation.rs`). `serve`, the CLI, SQL, HTTP and MCP do not collect or verify hardware quotes. `TeeProvider` produces a bundle only from a pre-provisioned `QuoteFile`; the `/dev/tdx_guest` and `/dev/sev-guest` device providers return an error. Verification trusts a caller-pinned raw Intel PCK (P-256) or AMD VCEK (P-384) public key and does not validate an X.509 vendor certificate chain. `TrajectDb::set_tee_attestation_bundle` attaches a quote without verifying it, so `verify_compliance()` reports `tee_attestation_verified` as false. Rust callers that need a verified quote in a signed report call `TrajectDb::verify_compliance_with_tee(&policy, expected_nonce)` with a pinned platform key and a fresh nonce.

On a trusted local instance, save the response from `GET /api/v1/security/attestation-key` as `./attestation_pk.json`. Confirm the key with the operator before pinning it. Run `trajectdb verify-compliance --url http://127.0.0.1:4318 --public-key ./attestation_pk.json` to download the current report and check its signature locally. A valid signature does not establish regulatory compliance.

## Tenant residency and WAN span replication {#configure-wan-span-replication}

Use `SET GEO RESIDENCY POLICY 'eu_enterprise' REGION 'eu-west-1' ALLOWED 'eu-central-1' MODE STRICT;` and inspect it with `SHOW GEO RESIDENCY POLICIES;`. Check each write and replication path before relying on regional restrictions.

With `--wan-bind` and `--wan-peers`, `serve` queues spans from the append-only ingest path (such as OTLP) for each peer. The queue is held in memory only. A span is dropped from it once every configured peer has batched it. Spans not yet shipped are lost on restart, and the queue grows for as long as a peer stays unreachable. A node started without `--wan-peers` queues nothing. Writes through ClickHouse `INSERT INTO spans` and deletes (`delete_user_data`, trace purge, SQL `DELETE`) are not replicated to peers; apply them in each region.

## Key derivation, retirement, and per-table write grants

- **Passphrase KDF:** Local KMS master passphrases, Apple Keychain passphrases (`TAKC2`), SQL `CREATE/ROTATE ENCRYPTION KEY ... FROM SECRET`, and edge `set_encryption_passphrase` derive 32-byte keys with PBKDF2-HMAC-SHA256 using at least 600,000 iterations. The server-side paths use a per-key 16-byte OS CSPRNG salt. Legacy un-salted envelopes remain unwrap-only for migration. For `FROM SECRET` keys, the KDF id, iteration count and salt of each key version are sealed with that version in `kms/named_keys.tae2`; versions created before this record existed have none. Edge `set_encryption_passphrase` takes the salt from the caller (at least 16 bytes) and stores no KDF id in the edge file, so keep the salt with your application data. Edge data encrypted with a passphrase by a build that used iterated BLAKE3 does not open with the new derivation: in Rust, derive its key with `crypto::xchacha20::derive_edge_key_from_passphrase_legacy_blake3` and the same passphrase, salt and rounds (pass `0` for the old default of 100,000; the shorter salts those builds allowed are accepted), open it with the raw key, then call `set_encryption_passphrase` with a salt of at least 16 bytes to re-encrypt it. The C, C++, WASM, Swift and Android SDKs open encrypted edge data only with a raw key; their passphrase call re-keys a handle that is already open.
- **Named-key retirement (`SHRED ENCRYPTION KEY` / `PROVE ERASURE`):** Shredding a named key persists a durable pending reservation before removing key material and reserves the key name against reuse across restarts. Pre-shred backups can retain sealed copies in `kms/named_keys.tae2` and externally held passphrases remain outside database control, so `PROVE ERASURE` reports GDPR Article 17 compliance as `partial` until backup expiry and external key governance are reconciled independently.
- **Audit ledger upgrades and recovery:** Use `trajectdb audit-upgrade` offline to attach a verified checkpoint to legacy v1 audit logs. Live opens fail closed on missing or mismatched checkpoints and reconcile interrupted crash tails against the last verified checkpoint.
- **Per-table write grants (v3):** `GRANT WRITE` / `INSERT` / `UPDATE` / `DELETE` / `ALL ON <table>` grants SELECT and WRITE on that table, while `REVOKE WRITE ON <table>` revokes write access without removing SELECT or writes on other tables. Non-superuser `can_admin` roles still obey `allowed_tables` and explicit write exceptions. Rust API readers return `GrantedRole` (dereferencing to `RoleDef`); pass the complete `GrantedRole` back when updating roles so table grants and exceptions are preserved.
