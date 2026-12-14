# WAL or flush errors

The [chart rule](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/prometheusrule.yaml) uses `trajectdb_wal_errors_total` and `trajectdb_flush_errors_total`. Check that the target is still being scraped before interpreting a missing series.

## Diagnose

Compare new errors with free space, inodes, mount status, sync latency and remote upload failures.

## Respond

Pause incoming writes if durability is uncertain. Preserve the volume and logs. Repair storage access or provision space without deleting WAL or manifests.

## Verify recovery

Confirm a flush succeeds, error counters stop increasing and a synthetic write can be recovered on an isolated restore.

Return to [monitoring and alerts](../monitoring-and-alerts.md).
