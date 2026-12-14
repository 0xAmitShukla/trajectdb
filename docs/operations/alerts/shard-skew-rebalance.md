# Shard skew

The [chart rule](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/prometheusrule.yaml) uses `trajectdb_spans_total` and `trajectdb_columnar_disk_bytes`. Check that the target is still being scraped before interpreting a missing series.

## Diagnose

Compare per-shard row counts, sizes, ingest rates and tenant distribution. A large tenant can make averages misleading.

## Respond

Check the routing map and compaction backlog. Plan [shard scale-out](../scale-out.md) only after separating uneven traffic from stale data or a missing scrape.

## Verify recovery

Verify distribution and latency under normal traffic. Check keys crossing the old boundary for missing or duplicate rows.

Return to [monitoring and alerts](../monitoring-and-alerts.md).
