# Monitoring, Metrics & Production Alerting

TrajectDB exposes native Prometheus exposition metrics (`text/plain; version=0.0.4`) on `/metrics`, lightweight liveness/readiness probes on `/healthz`, `/readyz`, and `/ping`, optional storage-node gRPC health checking (`grpc.health.v1`) on `:4317`, and a pre-built Grafana dashboard (`deploy/grafana/trajectdb-overview-dashboard.json`) combining live PGwire SQL telemetry with Prometheus engine health.

> For incident response runbooks triggered by the alerts below, see [Troubleshooting](troubleshooting.md). For Kubernetes deployment and Helm values, see [Production Deployment](production-deployment.md).

---

## 1. Observability Architecture

<!-- illustrative -->
```mermaid
flowchart LR
    subgraph Cluster["TrajectDB Production Cluster"]
        Shard["Storage Shards\n:8081/metrics, /healthz, /readyz"]
        Coord["Coordinators\n:8081/metrics, /healthz, /readyz\noptional PGwire :5432"]
        Raft["Raft Control Plane\n:8081/healthz, /readyz"]
        Comp["Stateless Compactor\n:8081/metrics, /healthz, /readyz"]
    end

    SM["Prometheus / ServiceMonitor\nScrape :8081/metrics (15s)"] --> AM["Alertmanager\nPagerDuty / Slack / Opsgenie"]
    Shard --> SM
    Coord --> SM
    SM --> Graf["Grafana Overview Dashboard\n(Prometheus + PGwire SQL)"]
    Coord --> Graf
```

!!! tip "Dedicated Plaintext Probe Port (`--health-bind 0.0.0.0:8081`)"
    Always configure `--health-bind 0.0.0.0:8081` in Kubernetes so kubelet probes (`/healthz`, `/readyz`) and Prometheus `ServiceMonitor` scrapes (`/metrics`) work reliably even when the main ingress port (`--bind :4318`) enforces strict TLS 1.3 + client mTLS or RBAC API-key authentication. Never expose `:8081` outside your cluster network!

---

## 2. Selected Prometheus `/metrics` Catalog

### 2.1 Storage Node & Engine Metrics (`src/engine.rs`)

Inspect `GET /metrics` for the exact set emitted by your binary.

#### Telemetry, Eval & Multimodal Inventory Gauges

| Metric Name | Type | Description |
| :--- | :--- | :--- |
| `trajectdb_spans_total` | `gauge` | Total stored AI agent spans across memtable and segments |
| `trajectdb_traces_total` | `gauge` | Total distinct traces tracked |
| `trajectdb_users_total` | `gauge` | Total distinct users tracked |
| `trajectdb_conversations_total` | `gauge` | Total distinct conversations/sessions tracked |
| `trajectdb_eval_scores_total` | `gauge` | Total evaluation scores stored in `eval_lsm` |
| `trajectdb_memories_total` | `gauge` | Total bi-temporal agent memories stored |
| `trajectdb_sensor_frames_total` | `gauge` | Total robotics/telemetry sensor frames stored |
| `trajectdb_media_assets_total` | `gauge` | Total multimodal media assets indexed |
| `trajectdb_computer_actions_total` | `gauge` | Total computer-use action events stored |
| `trajectdb_materialized_views_total` | `gauge` | Active persisted Materialized Views |

#### Storage, Tiering & Compression Gauges

| Metric Name | Type | Description |
| :--- | :--- | :--- |
| `trajectdb_columnar_segments` | `gauge` | Active `.tseg` columnar segment count (alert if unbounded bloat occurs) |
| `trajectdb_columnar_disk_bytes` | `gauge` | Total bytes on disk across active `.tseg` columnar segments |
| `trajectdb_merkle_dedup_ratio` | `gauge` | Merkle-DAG content-addressed prompt/prefix deduplication savings multiplier (e.g., `4.2500`) |
| `trajectdb_tape_segments_total` | `gauge` | Segments archived to sequential WORM `.ttape` containers |

#### Throughput, WAL Group Commit & Query Counters

| Metric Name | Type | Description |
| :--- | :--- | :--- |
| `trajectdb_ingests_total` | `counter` | Cumulative span ingest operations (`rate(...[5m])` = ingests/sec) |
| `trajectdb_queries_total` | `counter` | Cumulative SQL/ATQL queries executed (`rate(...[5m])` = QPS) |
| `trajectdb_query_cache_hits_total` | `counter` | Cumulative query result cache hits |
| `trajectdb_wal_last_lsn` | `gauge` | Highest durable WAL Log Sequence Number (record for PITR checkpoints) |
| `trajectdb_group_commit_batches_total` | `counter` | Cumulative leader-follower WAL group-commit batches flushed |
| `trajectdb_group_commit_writers_coalesced_total` | `counter` | Cumulative concurrent writers coalesced into group-commit batches (divide rate by `batches_total` for fan-in ratio) |

#### Durability, S3 & Bit-Rot Error Indicators

| Metric Name | Type | Description |
| :--- | :--- | :--- |
| `trajectdb_wal_errors_total` | `counter` | Cumulative WAL write or fsync errors (**must remain `0`**) |
| `trajectdb_flush_errors_total` | `counter` | Cumulative segment flush errors (**must remain `0`**) |
| `trajectdb_s3_errors_total` | `counter` | Cumulative object-store write errors. An object-store-primary flush counts a failed Merkle pack, eval SST or segment upload, a failed segment manifest commit, and a custom-table manifest commit that still conflicts after 16 attempts; other custom-table publish errors in that flush are not counted. A stateless-S3 shard counts each failed segment write from span ingest and flush, compaction run by the shard, and DELETE/erasure rewrites (a failed local segment encode, segment PUT or manifest CAS commit), and each failed state-object PUT. On both paths, a manifest read or object existence check that fails inside a counted upload or commit attempt counts as that failed attempt. Nothing else is counted: stateless custom-table publishes, state-object and orphan-GC deletes, best-effort manifest hint writes, and read, list and GET errors outside counted attempts stay out of this counter. |
| `trajectdb_scrub_corrupted_objects` | `gauge` | Corrupted objects detected by last CRC32C/BLAKE3 integrity scrub (**page immediately if `> 0`**) |

#### Kernel I/O & Column Block Cache Metrics

| Metric Name | Type | Description |
| :--- | :--- | :--- |
| `trajectdb_kernel_hw_crc32c` | `gauge` | `1` if hardware-accelerated CRC32C (`SSE4.2` / `ARMv8`) is active, `0` otherwise |
| `trajectdb_kernel_mmap_active_segments` | `gauge` | Count of currently memory-mapped zero-copy `.tseg` segments |
| `trajectdb_kernel_mmap_read_hits_total` | `counter` | Cumulative zero-copy mmap segment reads |
| `trajectdb_kernel_io_uring_available` | `gauge` | `1` if Linux `io_uring` async kernel I/O is available, `0` otherwise |
| `trajectdb_column_cache_hits_total` | `counter` | Cumulative in-memory column block cache hits |
| `trajectdb_column_cache_misses_total` | `counter` | Cumulative in-memory column block cache misses |
| `trajectdb_column_cache_bytes` | `gauge` | Current RAM bytes occupied by the column block cache |

### 2.2 Coordinator & Distributed Cluster Metrics (`src/cluster/coordinator.rs`)

Every `trajectdb coordinator` instance exports **8 cluster-routing and rebalancing metrics** at `GET /metrics`:

| Metric Name | Type | Description |
| :--- | :--- | :--- |
| `trajectdb_coordinator_shards` | `gauge` | Active shard count in the consistent-hash topology ring |
| `trajectdb_coordinator_ejected_endpoints` | `gauge` | Shard endpoints currently ejected by the health circuit breaker (**page if `> 0`**) |
| `trajectdb_coordinator_routed_writes_total` | `counter` | Cumulative write requests routed to owning shard leaders |
| `trajectdb_coordinator_scatter_queries_total` | `counter` | Cumulative scatter-gather analytical queries fanned out across shards |
| `trajectdb_coordinator_replica_failovers_total` | `counter` | Cumulative automatic read/write failovers to healthy replica endpoints |
| `trajectdb_coordinator_pooled_reuses_total` | `counter` | Cumulative persistent HTTP/mTLS connection pool reuses to shards |
| `trajectdb_coordinator_rebalance_active` | `gauge` | `1` while a live shard rebalance (`Preparing`, `Backfilling`, `Verifying`) is in progress, `0` when idle |
| `trajectdb_coordinator_rebalance_spans_migrated_total` | `counter` | Cumulative spans migrated across shards during online rebalancing |

### 2.3 Staging Shadow-Diff Metrics (`deploy/k8s-sandbox/shadow-diff-cronjob.yaml`)

When running ClickHouse-to-TrajectDB shadow parity checks, the sandbox `CronJob` emits **5 parity gauges** labeled with `namespace="trajectdb-sandbox"`:

| Metric Name | Type | Description |
| :--- | :--- | :--- |
| `trajectdb_sandbox_shadow_diff_pass` | `gauge` | `1` if latest shadow-diff passed with zero mismatches, `0` otherwise |
| `trajectdb_sandbox_shadow_diff_checks_total` | `gauge` | Total parity checks executed in the latest run |
| `trajectdb_sandbox_shadow_diff_passed_total` | `gauge` | Parity checks passed in the latest run |
| `trajectdb_sandbox_shadow_diff_mismatches_total` | `gauge` | Parity mismatches detected (**blocks production cutover if `> 0`**) |
| `trajectdb_sandbox_shadow_diff_last_run_timestamp_seconds` | `gauge` | Unix epoch seconds of the most recent completed shadow-diff run |

---

## 3. Grafana Overview Dashboard (`deploy/grafana/`)

TrajectDB ships a ready-to-import Grafana dashboard at `deploy/grafana/trajectdb-overview-dashboard.json` (refresh `15s`, default window `6h`) backed by two datasources:

- `trajectdb-pgwire` (set `pgwire.enabled=true` and use the coordinator Service, e.g. `trajectdb.trajectdb.svc.cluster.local:5432`, with the analyst role, its credential and a trusted public CA)
- `trajectdb-prometheus` (Prometheus datasource scraping `:8081/metrics`)

### Dashboard Panel Breakdown (16 Built-In Panels + 4 Recommended Production SLO Panels)

The Grafana PostgreSQL datasource expands `$__unixEpochNanoFilter(column)` into inclusive lower and upper bounds in Unix nanoseconds. Span and trace panels use the start time. Score panels use the evaluation creation time. Panel 11 groups range-bound `spans` by `user_id`.

| Row | Panel ID | Title | Datasource | Query / Metric Summary |
| :--- | :---: | :--- | :--- | :--- |
| **Row 1: Executive KPIs** | `1` | Total Spans | PGwire SQL | `SELECT COUNT(*) AS total_spans FROM spans WHERE $__unixEpochNanoFilter(start_ns)` |
| | `2` | Total Traces | PGwire SQL | `SELECT COUNT(*) AS total_traces FROM traces WHERE $__unixEpochNanoFilter(start_ns)` |
| | `3` | Total Token Burn | PGwire SQL | `SELECT SUM(input_tokens) + SUM(output_tokens) AS total_tokens FROM spans WHERE $__unixEpochNanoFilter(start_ns)` |
| | `4` | Total LLM Cost (USD) | PGwire SQL | `SELECT SUM(cost_usd) AS total_cost_usd FROM spans WHERE $__unixEpochNanoFilter(start_ns)` (`yellow >= $100`, `red >= $1000`) |
| | `5` | Span Error Rate (%) | PGwire SQL | `100.0 * COUNT_IF(status = 'ERROR') / COUNT(*) FROM spans WHERE $__unixEpochNanoFilter(start_ns)` (`yellow >= 2%`, `red >= 5%`) |
| | `6` | Eval Pass Rate (%) | PGwire SQL | `100.0 * COUNT_IF(value_bool = true) / COUNT(*) FROM scores WHERE $__unixEpochNanoFilter(created_ns)` (`red < 80%`, `green >= 92%`) |
| **Row 2: Throughput & Latency** | `7` | Span Throughput & Errors / Min | PGwire SQL | `DATE_TRUNC('minute', start_ns)` span & error bar timeseries with `WHERE $__unixEpochNanoFilter(start_ns)` |
| | `8` | Span Latency Percentiles (ms) | PGwire SQL | `P50(duration_ms)`, `P95(duration_ms)`, `P99(duration_ms)` per minute with `WHERE $__unixEpochNanoFilter(start_ns)` |
| **Row 3: Cost, Models & Users** | `9` | Token Burn, Cost & Latency by Model | PGwire SQL | `WHERE $__unixEpochNanoFilter(start_ns) GROUP BY model ORDER BY cost_usd DESC` |
| | `10` | Top Failing Models & Agents | PGwire SQL | `WHERE $__unixEpochNanoFilter(start_ns) AND status = 'ERROR' GROUP BY model, agent_name LIMIT 20` |
| | `11` | Top Users by Cost Burn & Span Volume | PGwire SQL | `SELECT user_id, COUNT(DISTINCT trace_id) AS trace_count, COUNT(*) AS span_count, SUM(cost_usd) AS total_cost_usd FROM spans WHERE user_id IS NOT NULL AND user_id != '' AND $__unixEpochNanoFilter(start_ns) GROUP BY user_id ORDER BY total_cost_usd DESC LIMIT 20` |
| | `12` | Evaluation Quality by Scorer | PGwire SQL | `WHERE $__unixEpochNanoFilter(created_ns) GROUP BY name` avg score & pass rate across `scores` |
| | `13` | Slowest & Highest-Impact Traces | PGwire SQL | `SELECT ... FROM traces WHERE $__unixEpochNanoFilter(start_ns) ORDER BY duration_ms DESC LIMIT 25` |
| **Row 4: Storage & Cluster Health** | `14` | Engine Ingest & Query Throughput | Prometheus | `rate(trajectdb_ingests_total[5m])`, `rate(trajectdb_queries_total[5m])`, `rate(trajectdb_query_cache_hits_total[5m])` |
| | `15` | Merkle Dedup, Segments & Group Commit | Prometheus | `avg(trajectdb_merkle_dedup_ratio)`, `sum(trajectdb_columnar_segments)`, WAL group-commit fan-in ratio |
| | `16` | Durability, Scrubber & Circuit Breaker | Prometheus | `trajectdb_scrub_corrupted_objects`, `increase(trajectdb_wal_errors_total[5m]) + flush_errors`, `trajectdb_s3_errors_total`, `trajectdb_coordinator_ejected_endpoints` |

## Prometheus alert rules

Install the Prometheus Operator CRDs and set `monitoring.prometheusRule.enabled=true`. Enable `serviceMonitor.enabled` and configure the Operator's selectors to pick up both resources. The [chart template](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/prometheusrule.yaml) owns the alert names, expressions and durations. Set `monitoring.prometheusRule.runbookBaseUrl` if you host the runbooks elsewhere.

<!-- illustrative -->
```bash
helm template trajectdb deploy/helm/trajectdb -n trajectdb \
  --set monitoring.prometheusRule.enabled=true,serviceMonitor.enabled=true \
  --show-only templates/prometheusrule.yaml
```

The Raft readiness rule deduplicates series by pod and compares their sum to a majority of the configured peers. `or vector(0)` keeps the rule active when **all targets disappear**. Missing scrapes can look like quorum loss. Confirm discovery and inspect the peers before acting. A readiness count alone cannot establish consensus. The backup alert checks a [temporary integrity drill](backup-restore-pitr.md#kubernetes). Monitor retained copies independently.

For additional capacity alerts use pod names, since container names vary by component. For release and namespace `trajectdb`, start with these cAdvisor and kubelet selectors. Replace the release prefix and namespace for other installations. Validate target labels and configure thresholds from measured headroom.

<!-- illustrative -->
```promql
sum by (pod) (container_memory_working_set_bytes{namespace="trajectdb",pod=~"trajectdb-(coordinator|shard|readers|raft|compactor)-.*",container!="",container!="POD"})
```

<!-- illustrative -->
```promql
kubelet_volume_stats_available_bytes{namespace="trajectdb",persistentvolumeclaim=~"(data-trajectdb-shard|raft-data-trajectdb-raft)-[0-9]+"}
/
kubelet_volume_stats_capacity_bytes{namespace="trajectdb",persistentvolumeclaim=~"(data-trajectdb-shard|raft-data-trajectdb-raft)-[0-9]+"}
```

## Reader query rate

The engine exports `trajectdb_queries_total`. The optional reader HPA expects a derived Pods metric named `trajectdb_queries_per_second`. Configure the following Prometheus Adapter rule in its Helm values. Check that Prometheus attaches `namespace` and `pod` to reader counters and avoids duplicate scrapes.

<!-- illustrative -->
```yaml
rules:
  custom:
    - seriesQuery: 'trajectdb_queries_total{namespace!="",pod!=""}'
      resources:
        overrides:
          namespace: {resource: namespace}
          pod: {resource: pod}
      name:
        matches: "^trajectdb_queries_total$"
        as: trajectdb_queries_per_second
      metricsQuery: 'sum(rate(<<.Series>>{<<.LabelMatchers>>}[1m])) by (<<.GroupBy>>)'
```

Verify the per-pod rate under load using `custom.metrics.k8s.io` before setting `readers.hpa.customQpsMetric.enabled=true`. Enable readers and the reader HPA as well. Tune `targetAverageValue` to observed capacity.

## Probe semantics

[The storage health listener](https://github.com/future-agi/trajectdb/blob/main/src/server/http.rs) serves plaintext HTTP on the chart's internal health port. Scrape the coordinator via `<release>-health:8081`. Keep this port private.

| Endpoint | Storage-node response | Interpretation |
| --- | --- | --- |
| `GET /healthz` | `200 {"status":"ok"}` | The probe listener responds, even during startup. |
| `GET /readyz` | `200 {"status":"ready"}` | Startup finished, the process is not draining, and the audit ledger accepts appends. Startup, drain, a halted Multi-Raft apply or a degraded audit ledger return 503. |
| `GET /metrics` | Prometheus text once initialized | Check WAL, flush, object-store and scrub errors. |

The audit ledger becomes degraded when an audit append fails or when opening the ledger finds a problem. While the fault lasts, `/readyz` returns 503 with `not ready: audit ledger degraded: <reason>`, and mutations that must record an audit intent first, such as SQL writes and DDL, RBAC, KMS, GDPR erasure, trace purge, geo-residency and OIDC settings changes, fail with `audit intent unavailable, mutation not started`. An I/O error such as `ENOSPC` or `EMFILE` makes the fault transient, and the reason starts with `transient audit I/O failure`. `serve` retries recovery in the background about every 2 seconds; other commands have no such timer. Each audited append also retries recovery first. A recovery attempt re-reads and verifies the whole committed ledger against its checkpoint, removes any partial record after the committed end and writes a new checkpoint. Once an attempt succeeds, the fault clears and `/readyz` returns 200 without a restart. Other faults are not cleared automatically: a changed ledger length, a checkpoint changed outside the process, a committed record that fails verification, an append failure that is not an I/O error, or a problem found when the ledger was opened.

Coordinator readiness also checks the control-plane lease where applicable and whether a shard has lost all healthy endpoints. After a restart, check errors and perform an end-to-end ingest and query as described in [Runbook A](production-deployment.md#runbook-a-restart-after-a-crash). See [shard probes and shutdown hooks](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/shards.yaml) for actual periods and mounted identities.

A reader that mounts several prefixes labels each mount's engine series on `:8081/metrics` with `shard="<id>"`, the ID that `X-TrajectDB-Target-Shard` uses. When one logical shard has several replica mounts (a repeated `ID=PREFIX` in `--object-store-prefixes`), every replica is exported with an extra `replica="<n>"` label, its position among that shard's mounts, and `trajectdb_reader_replica_selected` marks the replica that serves reads. Process-wide families appear once. A reader with a single mount keeps unlabelled series.

The compactor's `/readyz` returns 503 when a prefix's worker exited, failed 3 cycles in a row, or finished no error-free cycle within the stall window. The window defaults to 10 daemon intervals and at least 600 seconds; `TRAJECTDB_COMPACTOR_STALL_SECS` overrides it. Its `/metrics` adds per-prefix error, cycle, consecutive-failure, stall, last-success and start series. See [compactor errors](alerts/compactor-errors.md).

## Related Documentation

- [Troubleshooting](troubleshooting.md) — Step-by-step incident playbooks for every alert listed above
- [System Tables](../reference/system-tables.md) — Column schemas for `system.metrics`, `system.query_log`, `system.processes`, and `system.parts`
- [Maintenance & Compaction](maintenance-and-compaction.md) — Scrubber intervals, compaction schedules, and cache management
- [Production Deployment](production-deployment.md) — Helm chart tuning and resource sizing
