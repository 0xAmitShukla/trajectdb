# Compactor errors

The [chart rules](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/prometheusrule.yaml) send two alerts here. `TrajectDbCompactorCycleErrors` uses `trajectdb_compactor_cycle_errors_total`. `TrajectDbCompactorStalled` fires when `trajectdb_compactor_last_success_timestamp_seconds` and `trajectdb_compactor_started_timestamp_seconds` are both older than `monitoring.prometheusRule.thresholds.compactorStallSecs` (default 900 seconds), so a prefix has finished no error-free cycle since its worker started or last succeeded. Check that the compactor target is still being scraped before interpreting a missing series.

## Diagnose

Inspect the `step` and `prefix` labels on the alert together with the compactor pod logs. Common causes are object-store permission or network errors, manifest CAS contention from overlapping writers, or corrupt source segments.

`GET /readyz` on the compactor health port returns 503 and names each prefix as `<prefix>: healthy` or `<prefix>: <reason>`. A prefix is not ready when its worker exited, when 3 cycles in a row failed, or when it finished no error-free cycle within the stall window. The stall window defaults to 10 daemon intervals and at least 600 seconds. Set `TRAJECTDB_COMPACTOR_STALL_SECS` on the compactor to override it. A stalled prefix with a flat `trajectdb_compactor_cycles_total` and no new error lines is usually stuck inside an object-store call. A rising `trajectdb_compactor_consecutive_failures` means every cycle fails.

## Respond

Verify object-store connectivity, credentials, and conditional-put permissions for the affected prefix. Ensure only one compactor owns each prefix and confirm disk scratch space on the compactor pod. Restart a pod whose worker is stuck inside a store call after you have fixed the store.

## Verify recovery

Wait for two consecutive error-free compaction cycles and confirm `trajectdb_compactor_cycle_errors_total` stops increasing, `trajectdb_compactor_stalled` returns to 0 and `/readyz` returns 200. Check that reader refreshes advance cleanly to the new manifest generation.

Return to [monitoring and alerts](../monitoring-and-alerts.md).
