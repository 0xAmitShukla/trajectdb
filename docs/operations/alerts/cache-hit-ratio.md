# Low column cache hit ratio

The [chart rule](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/prometheusrule.yaml) uses `trajectdb_column_cache_hits_total` and `trajectdb_column_cache_misses_total`. Check that the target is still being scraped before interpreting a missing series.

## Diagnose

Check the denominator and compare like workloads. A restart or a large scan can legitimately lower hits.

## Respond

Review query ranges, projected columns, active segments, eviction pressure and object-store traffic. Check [memory headroom](../capacity.md) before increasing the cache.

## Verify recovery

Compare warmed-query latency and bytes fetched over equivalent windows. Confirm memory pressure has not increased.

Return to [monitoring and alerts](../monitoring-and-alerts.md).
