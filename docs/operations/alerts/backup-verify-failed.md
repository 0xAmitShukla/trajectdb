# Backup verification failed

The [chart rule](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/prometheusrule.yaml) uses `kube_job_status_failed`. Check that the target is still being scraped before interpreting a missing series.

## Diagnose

Identify the failed Job and container, its mount and the exact backup path. Check service identity, permissions, available space and access to required keys.

## Respond

Preserve the failed run and latest known good copy. Repair the cause, rerun verification in isolation and check the separate retention process.

## Verify recovery

Complete a [restore drill](../backup-restore-pitr.md) with a retained off-node copy and compare representative data. A successful Job alone does not prove recovery.

Return to [monitoring and alerts](../monitoring-and-alerts.md).
