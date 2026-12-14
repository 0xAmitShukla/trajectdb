# PostgreSQL mirror WAL lag

The [chart rule](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/prometheusrule.yaml) uses `trajectdb_pg_mirror_lag_alert_active`. Check that the target is still being scraped before interpreting a missing series.

## Diagnose

Compare retained WAL and free space on the primary with slot progress, destination latency, transaction size and spill volume.

The gauge also covers the initial snapshot and warm-restart backfills: the mirror reads `pg_current_wal_lsn()` once per status interval on a separate connection. If a reading fails, the mirror logs `[WARN] pg-mirror: WAL lag sample ... failed` and keeps the last reading, so check `pg_replication_slots` directly while that warning repeats.

## Respond

Reduce upstream pressure, resolve sink errors and check [transaction limits](../../reference/limits.md). Protect source disk capacity. Dropping the slot can require a new snapshot.

## Verify recovery

Verify the confirmed flush position advances, retained bytes fall and destination reads reflect recent changes.

Return to [monitoring and alerts](../monitoring-and-alerts.md).
