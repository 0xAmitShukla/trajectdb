# Migrate from ClickHouse

Use an isolated copy of your source to rehearse the migration. The [Python migrator](https://github.com/future-agi/trajectdb/blob/main/deploy/migration/clickhouse_to_trajectdb.py) reads ClickHouse over HTTP, transforms spans and scores, and sends other rows to matching custom tables. It does not create those tables, mirror live changes or switch your application.

> **Check retention before loading data.** Custom-table TTL deletes matching rows during explicit compaction. Strip tiering and rollup rules before replaying DDL. Current builds reject TO VOLUME, TO DISK, RECOMPRESS and GROUP BY rules. Older builds can treat the first interval as an unconditional delete, ignore WHERE and approximate months and years.

## Plan the migration

1. [Create tables first and map the source](operations/clickhouse-source-schema.md). Keep stable IDs, version columns and tenant keys. Confirm the source engine supports `FINAL`.
2. Test your clients and replay representative reads in staging. Include errors, duplicate IDs, empty sets, nulls, time boundaries and large partitions.
3. [Rehearse the cutoff backfill and resume](operations/production-cutover-runbook.md). Run the [aggregate parity spot-check](operations/clickhouse-verification.md) on an isolated copy **before dual-write**. Compare the full projected data by day.
4. Start dual-write, backfill through the cutoff plus overlap, reconcile late arrivals and compare shadow reads. Use the [cutover and rollback runbook](operations/production-cutover-runbook.md) for the read switch.
5. [Tune after migration](operations/clickhouse-tuning.md) with the same data and query mix.

## Test a client

The [server CLI](interfaces/cli-reference.md) uses `127.0.0.1:4318` for HTTP by default. Enable the optional native listener with `--clickhouse-tcp-port`. The [TCP handshake](https://github.com/future-agi/trajectdb/blob/main/src/server/clickhouse_tcp.rs) requires client revision `54405` or later (a lower revision gets an exception and the connection closes) and negotiates `min(client_revision, 54460)`. Negotiation alone does not establish driver compatibility.

> **API key file.** `--api-keys-file` takes one `role:key` per line, for example `reader:` followed by a generated key. Send the key in the ClickHouse password field. With a nonempty password, the username is ignored for authorization. An empty password falls back to using the username as the key. The role comes from the server file. Explicitly name each role because the first unnamed key grants admin access.

For a local test, run this from an empty directory in Bash. Keep the shell open. Use a separate migration key with the required write permissions for backfills. This example starts a disposable server with a read-only key.

<!-- illustrative -->
```bash
umask 077
export TRAJECTDB_API_KEY="$(openssl rand -hex 32)"
printf 'reader:%s\n' "$TRAJECTDB_API_KEY" > ./demo-keys
trajectdb serve --data ./demo-data --bind 127.0.0.1:4318 \
  --clickhouse-tcp-port 9000 --api-keys-file ./demo-keys &
demo_pid=$!
```

Wait for startup. With `clickhouse-driver` installed in the current Python environment, run this in the same shell.

<!-- illustrative -->
```bash
python3 - <<'PY'
import os
from clickhouse_driver import Client
client = Client(host="127.0.0.1", port=9000, user="default",
                password=os.environ["TRAJECTDB_API_KEY"])
print(client.execute("SELECT count(*) FROM spans"))
PY
kill "$demo_pid"
```

Use TLS off the local host. See the [native TCP guide](interfaces/clickhouse-native-tcp.md) and [HTTP API](interfaces/http-rest-api.md).

## Replay queries in staging

Most familiar syntax parses. Functions absent from the executor can fail at execution. From ClickHouse `system.query_log`, select successful read-only statements across the reporting period, group by normalized query shape and preserve representative bindings and result types. Remove credentials and sensitive literals. Exclude DDL, writes and external table functions. Replay against the staging data through the same driver and role used by the application. Compare values, nulls, types, errors, row ordering and latency before cutover.

### Unsupported and version-dependent SQL

- Treat `toTimeZone` as unsupported (`date_part` also has [documented alternatives](reference/unsupported-sql.md)). Normalize timestamps to UTC before migration and handle display zones in the application. `toYear`, `toMonth`, `toDayOfWeek`, `toStartOfYear`, `dateAdd`, `log2`, `exp`, and `toTypeName` are implemented in the executor; retest queries against your target binary and verify UTC and calendar semantics.
- A parsed `CODEC`, skip index or projection declaration does not guarantee the corresponding ClickHouse physical optimization. Review [table engines](reference/table-engines.md) and the [SQL reference](guides/sql-reference.md).
- On the ClickHouse HTTP (`POST /`) and native TCP ports, a `\xHH` escape in a single-quoted string with `HH` from `80` to `FF` decodes to the Unicode character `U+0080`..`U+00FF`, stored as two UTF-8 bytes, where ClickHouse stores one raw byte. `length()` and `hex()` of such strings differ from ClickHouse.

## PostgreSQL sources

For tables owned by PostgreSQL, check `trajectdb pg-mirror --help` on the installed binary. See [Mirror PostgreSQL](guides/postgresql-cdc.md) for setup, replication keys, slot recovery, schema changes and parity checks. These [CLI settings](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) differ from [library defaults](https://github.com/future-agi/trajectdb/blob/main/src/streaming/pg_cdc.rs).

### CLI vs Rust API

| Feature | CLI | Rust API |
| --- | --- | --- |
| Protocol and snapshot | `--pgoutput-proto-version 1`, `--snapshot-parallelism 1` | Same defaults |
| Streaming and two-phase commit | `--pgoutput-streaming` and `--pgoutput-two-phase` off | `pgoutput_streaming` and `pgoutput_two_phase` false |
| Transaction spill | `--tx-spill-threshold-mb 32` MiB, `--max-tx-spill-mb 4096` MiB | `tx_spill_threshold_bytes = None`, 4 GiB ceiling if enabled |
| Spill disabled | `--tx-spill-threshold-mb 0` imposes `--max-tx-buffer-ops 250000` and `--max-tx-buffer-mb 64` MiB | Same operation and approximate byte caps |
| Logical heartbeat and hard abort | `--heartbeat-interval-secs` and `--max-slot-lag-hard-abort-mb` off | `heartbeat_interval` and `max_slot_lag_hard_abort_bytes` unset |

A keyless table with `REPLICA IDENTITY FULL` is rejected. A `RENAME COLUMN` on a non-key column is applied to the destination in place. Renaming a key column, a possible rename that cannot be verified against PostgreSQL `pg_attribute`, or a rename while an open transaction has spilled rows for that table to disk (or has spilled so many rows that their tables are no longer tracked) stops replication with an explicit error naming the table. A column name reused after a drop is dropped and added again on the destination, without its earlier values, when the mirror detects the reuse. A reintroduced table can require a fresh bootstrap. A missing prepared transaction buffer stops replication. Preserve the checkpoint and follow the [recovery steps](guides/postgresql-cdc.md).

## Limits

The default `full` build has [12 direct dependencies](https://github.com/future-agi/trajectdb/blob/main/Cargo.toml). [The lockfile](https://github.com/future-agi/trajectdb/blob/main/Cargo.lock) includes `ring` and `zstd-sys` as transitive dependencies. CI runs `cargo audit` and `cargo deny` against the root `Cargo.lock` ([`deny.toml`](https://github.com/future-agi/trajectdb/blob/main/deny.toml) ignores `RUSTSEC-2026-0543` for `chrono`); unshipped dev tooling under `fuzz/` is excluded from that scan.

## Not supported

The migrator cannot translate arbitrary schemas, replay a query log automatically or guarantee complete equality with `--shadow-diff`. Use the [verification checklist](operations/clickhouse-verification.md) to decide whether to switch reads.
