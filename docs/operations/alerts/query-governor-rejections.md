# Query governor rejections

The [chart rule](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/prometheusrule.yaml) uses `trajectdb_query_governor_rejected_total`. Check that the target is still being scraped before interpreting a missing series.

## Diagnose

Correlate rejected requests with concurrency, expensive scans and caller retries. Separate admission pressure from query errors.

## Respond

Throttle clients, bound retry queues and reduce scanned ranges or fan-in. Review the active query budgets before changing limits.

## Verify recovery

Confirm admitted work completes within the service objective, queues drain and rejection growth subsides.

Return to [monitoring and alerts](../monitoring-and-alerts.md).
