# Object-store errors

The [chart rule](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/prometheusrule.yaml) uses `trajectdb_s3_errors_total`. Check that the target is still being scraped before interpreting a missing series.

## Diagnose

Break down failures by operation, endpoint and status. Check token expiry, time, region, quotas and TLS trust.

## Respond

Restore connectivity and required read, write and conditional-create permissions. Pause compaction and garbage collection if the manifest state is uncertain.

## Verify recovery

Verify an existing segment, a fresh write and a subsequent reader refresh. Confirm the error rate returns to baseline.

Return to [monitoring and alerts](../monitoring-and-alerts.md).
