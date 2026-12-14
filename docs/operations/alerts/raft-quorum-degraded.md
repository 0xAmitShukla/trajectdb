# Raft quorum degraded

The [chart rule](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/prometheusrule.yaml) uses `trajectdb_component_ready`. Check that the target is still being scraped before interpreting a missing series.

## Diagnose

Compare the live member list with the intended voters. The chart’s readiness count is a heuristic and cannot prove a majority for each data shard.

## Respond

Pause membership changes. Restore connectivity and the identities of existing voters before replacing any member. If no majority remains, stop writes and follow the [failure procedure](../../architecture/failure-model.md).

## Verify recovery

Verify a stable leader, advancing commit position and an authenticated write and read through the normal path.

Return to [monitoring and alerts](../monitoring-and-alerts.md).
