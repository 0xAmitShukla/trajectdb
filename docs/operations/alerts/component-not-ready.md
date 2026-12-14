# Component not ready

The [chart rule](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/prometheusrule.yaml) uses `trajectdb_component_ready`. Check that the target is still being scraped before interpreting a missing series.

## Diagnose

Identify the role and check whether startup replay, a planned drain or a restart explains the transition. Distinguish liveness from readiness.

## Respond

Check startup logs, volume ownership, available space, TLS names and reachability of required storage and peers. Keep the instance out of rotation while it recovers.

## Verify recovery

Require sustained readiness, then read a known record through the affected component and watch for restarts.

Return to [monitoring and alerts](../monitoring-and-alerts.md).
