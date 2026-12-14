# Production checklist

Use a staging copy with the same topology, storage and identities as the intended service. Record each check, observed result and owner before routing production traffic.

| Check | Acceptance evidence |
| --- | --- |
| Listeners | Only intended service addresses are reachable. Unused PGwire, ClickHouse, gRPC and probe listeners are disabled. |
| TLS and keys | A client verifies the service name and certificate chain. The [protected query](../getting-started/authentication.md#verify) rejects anonymous access and allows the intended reader. |
| Role names | A reporting user has an explicit read-only name and cannot modify a disposable table. Every principal has a defined scope. |
| Metrics and probes | Restrict `/metrics` and `--health-bind` to monitoring and probes with a NetworkPolicy or host firewall. Check readiness during restart. |
| Key management | Every reader, writer and maintenance process can access required historical keys. Rehearse [rotation](key-management.md) and restore in isolation. |
| Backups and PITR | Store independent copies off the node, include remote objects and record the recoverable WAL range. [Restore and verify](backup-restore-pitr.md) actual data. A successful verification job alone does not prove retention. |
| Capacity | Measure [peak RSS, temporary space and growth](capacity.md) at expected concurrency, including a compaction and a restart. |
| Alerts | Send a test alert through the intended receiver. Confirm the linked procedure and the escalation owner. |
| Availability | Rehearse failure and recovery for the selected [deployment mode](../architecture/deployment-modes.md). A restarted process is not evidence of quorum or complete data. |
| Rollback | Preserve the old binary and pre-upgrade state. Run [rollback checks](upgrades.md) on a copy. |

Keep the rollout paused while any data integrity, authorization or recovery check is unresolved.
