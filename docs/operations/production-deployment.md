# Production deployment

The [default Helm chart](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/values.yaml) runs a single pod per data shard. Each restart makes that shard unavailable and can interrupt the whole Service. Plan a maintenance window or provision replicated shards with `multiRaft.enabled=true` and `multiRaft.replicasPerShard >= 3`. See [rolling upgrades and rollback](#rolling-upgrades-and-rollback) before changing images.

## Choose the deployment

| Deployment | Data and routing | Before accepting writes |
| --- | --- | --- |
| Single server | `serve` uses a persistent data directory for WAL and local data. | Configure TLS and authentication, choose encryption before initial ingestion and arrange off-host backups. |
| Object-store primary | `--object-store-primary` stores segments and manifests remotely. The local directory still carries WAL and identity. | Give each node a stable node ID, dedicated volume and unique object prefix. Protect both sides in the [recovery plan](backup-restore-pitr.md). |
| Stateless S3 | `--stateless-s3` uses remote manifests and local scratch. Async durability can acknowledge buffered data before persistence. | Test sync writes and restart against your actual storage backend. A local directory copy cannot protect the remote dataset. |
| Distributed cluster | The coordinator routes requests to data shards. Raft for topology and Multi-Raft for data use separate processes and identities. | See [Kubernetes prerequisites, cloud overlays and scale-out](kubernetes.md). Rehearse failure and recovery before production traffic. |

Clients send OTLP/HTTP to `POST /v1/traces` on the coordinator, for example `https://trajectdb.trajectdb.svc.cluster.local:4318` for release and namespace `trajectdb`. The coordinator has no gRPC listener. OTLP/gRPC requires a storage node with `serve --grpc-bind`. Bypassing the coordinator can bypass routing and direct writes may be rejected in a replicated deployment. Use the HTTP exporter for cluster ingestion.

## Single server

Use a writable volume for `/var/lib/trajectdb`. Provision a PEM chain and matching key for the advertised DNS name, a restricted `api-keys` file with one `role:secret` per line and a [storage key](key-management.md). Both TLS and authentication are required for non-loopback data listeners. Keep plaintext health probes private. Consult the [CLI reference](../interfaces/cli-reference.md) for supported flags and environment mappings per command.

### Span PII redaction {#span-redaction}

Pass `--pii-redact` or set `TRAJECTDB_PII_REDACT=1` to redact emails, API keys, SSNs and Luhn-valid card numbers in ingested spans. [Redaction](https://github.com/future-agi/trajectdb/blob/main/src/model/pii.rs) covers the `name`, `operation_name`, `status_message`, `finish_reason`, `tool_name`, `mcp_method`, `mcp_resource_uri`, `output_text`, `tool_args` and `tool_result` columns, message roles, names, contents and parts, tool-call names and arguments, tags, every string value nested in attributes, and event names and attribute values. Attribute keys, trace and span IDs, internal raw-ID attributes, the server-stamped row-level security scope attribute and all-digit `_version` or `_peerdb_version` strings are kept as received. Emails, API keys, SSNs and Luhn-valid card numbers of 13 to 19 digits are replaced with `[REDACTED_EMAIL]`, `[REDACTED_API_KEY]`, `[REDACTED_SSN]` and `[REDACTED_CARD]`.

Identifier fields skip card-number detection, so numeric IDs such as 19-digit snowflake user IDs stay intact and `DELETE USER` can still match them. Emails, API keys and SSNs in these fields are still redacted. The identifier fields are the columns in the table below, tool-call IDs in input messages (a message's `tool_call_id`, the `id` of each of its tool calls and the `id` of its `tool_call` and `tool_call_response` parts), and string span attributes under any key in the table. Each column's keys are its own name and every OTLP attribute that fills that column. Arrays and objects under those keys, and all span event attributes, still get card-number detection.

| Column | Span attribute keys |
| --- | --- |
| `user_id` | `user_id`, `enduser.id`, `user.id`, `fi.user.id`, `langfuse.user.id`, `trajectdb.user_id`, `voice.caller_id`, `livekit.participant.identity`, `rtc.participant_id`, `botx.operator_id`, `traceloop.association.properties.user_id` |
| `session_id` | `session_id`, `session.id`, `fi.session.id`, `langfuse.session.id`, `mcp.session.id`, `mcp.session_id`, `gen_ai.conversation.id`, `voice.session_id`, `livekit.room.sid`, `rtc.room_id`, `call.id`, `botx.session_id`, `traceloop.association.properties.session_id` |
| `conversation_id` | `conversation_id`, `gen_ai.conversation.id`, `fi.session.id`, `langfuse.session.id`, `voice.conversation_id`, `voice.session_id`, `call.id`, `livekit.room.name`, `session.id` |
| `generation_id` | `generation_id`, `trajectdb.generation_id`, `rl.generation_id`, `botx.policy.version`, `robot.policy.version`, `policy.generation_id` |
| `rollout_group_id` | `rollout_group_id`, `trajectdb.rollout_group_id`, `rl.group_id`, `botx.episode_id`, `lerobot.episode_id`, `robot.episode_id`, `eval.task_id` |
| `embodiment_id` | `embodiment_id`, `trajectdb.embodiment_id`, `botx.embodiment_id`, `botx.robot_id`, `robot.embodiment_id`, `robot.id`, `robot.serial`, `lerobot.robot_type`, `device.id`, `device.serial` |
| `experiment_id` | `experiment_id`, `trajectdb.experiment_id`, `eval.experiment_id` |
| `dataset_item_id` | `dataset_item_id`, `trajectdb.dataset_item_id`, `eval.dataset_item_id` |
| `agent_name` | `agent_name`, `gen_ai.agent.name`, `agent.name`, `voice.agent.name`, `botx.agent_name`, `robot.agent_name`, `service.name` |
| `agent_version` | `agent_version`, `gen_ai.agent.version`, `voice.agent.version`, `botx.firmware.version`, `service.version` |
| `model` | `model`, `gen_ai.request.model`, `gen_ai.response.model`, `llm.model_name`, `voice.model`, `voice.asr.model`, `voice.tts.model`, `botx.policy.model`, `robot.policy.model` |
| `provider` | `provider`, `gen_ai.provider.name`, `gen_ai.system`, `llm.provider`, `voice.provider`, `voice.asr.provider`, `voice.tts.provider`, `botx.vendor` |

OTLP fills some of these columns from attributes that can hold free text, such as `service.name`, `service.version`, `livekit.room.name`, `device.serial`, `robot.serial` and `lerobot.robot_type`. A card number in one of those attributes is stored unredacted, both in the attribute and in any column filled from it. Card detection is skipped for the whole value of an identifier field, so a card number in any form, including grouped digits such as `4111 1111 1111 1111`, is stored unredacted there.

Check these effects before enabling redaction:

- A `user_id` that is an email address is stored as `[REDACTED_EMAIL]`, the same value for every such user. `DELETE USER` with the original address then matches none of that user's spans, and a row-level security policy on `user_id` compares its value with the stored, redacted one.
- The tenant attributes `project_id`, `tenant_id`, `org_id` and `workspace_id` are redacted like other attributes, card numbers included. Geo-residency checks see the values as received, but the last-write-wins scope of a row without a server-stamped scope is read after redaction. Spans with the same trace and span IDs under different email-, card- or SSN-shaped tenant values can then be deduplicated as one row.
- A tenant value that redaction rewrites, such as a card- or SSN-shaped ID, becomes a marker that is not a valid tenant ID. The local write succeeds, but the span is left out of WAN geo-replication without an error.

Spans that the server ingests and queues for WAN geo-replication are redacted the same way before they enter the outbound queue.

With `multiRaft.enabled=true`, a shard redacts span ingest batches before it appends them to its Raft log. A write that a shard replicates as a whole HTTP request is stored in the Raft log as received, with the body base64-encoded, and is redacted only when each replica applies it. This covers keyed writes, OIDC-authenticated SQL and OTLP requests, trace deletes, migrations, and rebalance imports and prunes. It also covers the coordinator's span writes when the caller may not propose directly to the quorum: native span batches (including the `dedup_span_id=1` batches sent to a rebalancing target), OTLP requests and ClickHouse `INSERT INTO spans` requests. A caller may propose directly only if its API key matches a coordinator role policy, it authenticates as a coordinator admin, or the coordinator has no authentication configured and the request carries no credential. OIDC callers and callers with a plain API key therefore take the whole-request route. The Raft log on such a shard can hold unredacted request bodies. Configure a [storage key](key-management.md) so the log is encrypted at rest, and restrict access to the shard's data volume.

**Upgrading from a build that card-redacted identifiers.** A build that applied card-number detection to `user_id`, or to any attribute key in the table, stored a Luhn-valid ID there as `[REDACTED_CARD]`. Those spans keep `[REDACTED_CARD]` after an upgrade. Where `user_id` was collapsed, `DELETE USER '<id>'` does not match the span, and `DELETE USER '[REDACTED_CARD]'` matches the spans of every user whose ID was collapsed. Each node with redaction enabled also redacts span writes again, with its own build, when it applies them from a Multi-Raft log (span batches and replicated HTTP requests) or from WAL shipping. A replica therefore keeps the ID only if it runs a build with this behaviour and, for writes redacted before replication (Multi-Raft span batches and WAL-shipped spans), so does the node that redacted them. During a rolling upgrade, replicas of one span can store different values. See the [compatibility matrix](#compatibility-matrix).

<!-- illustrative -->
```bash
trajectdb serve --data /var/lib/trajectdb --node-id shard-0 \
  --bind 0.0.0.0:4318 --health-bind 127.0.0.1:8081 \
  --tls-cert /etc/trajectdb/server.crt --tls-key /etc/trajectdb/server.key \
  --api-keys-file /etc/trajectdb/api-keys --kms-key-file /etc/trajectdb/kms-keys
```

## Docker and single-container platforms

Both [the source image](https://github.com/future-agi/trajectdb/blob/main/Dockerfile) and [the prebuilt runtime](https://github.com/future-agi/trajectdb/blob/main/deploy/Dockerfile.prebuilt) default to `0.0.0.0:4318` inside the container, so a bare `docker run` exits at the non-loopback security guard unless TLS + authentication or `--allow-insecure-bind` are supplied. For any networked server supply TLS and authentication before exposing the service.

For this example set `TDB_IMAGE` to the verified image, `TDB_MOUNTS` to the absolute path containing the four files above and `TDB_S3_URI` to a dedicated `s3://bucket/prefix`. Make mounted files readable by container UID 10001. Provide `AWS_REGION` and S3 credentials via the platform's secret manager. Docker forwards the environment variables by name. Supply `AWS_SESSION_TOKEN` for temporary credentials. Keep the volume and prefix paired across restarts. This example publishes only to host loopback. Route production traffic through an approved private endpoint with a matching certificate.

<!-- illustrative -->
```bash
docker run --rm -p 127.0.0.1:4318:4318 \
  -v trajectdb_data:/data -v "${TDB_MOUNTS:?}:/run/tdb:ro" \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN -e AWS_REGION \
  "${TDB_IMAGE:?}" serve --data /data --node-id shard-0 \
  --bind 0.0.0.0:4318 --tls-cert /run/tdb/server.crt --tls-key /run/tdb/server.key \
  --api-keys-file /run/tdb/api-keys --kms-key-file /run/tdb/kms-keys \
  --object-store "${TDB_S3_URI:?}" --object-store-primary
```

The default health check uses `http://127.0.0.1:8081/healthz` inside the container. If changing the port, set both `TRAJECTDB_HEALTH_BIND` and `TRAJECTDB_HEALTH_URL`. An explicit `--health-bind` overrides the listener setting.

The image setting also applies to `raft`. Without TLS, `raft` serves its unauthenticated `/topology` and `POST /propose` routes on the health listener only when that listener is on loopback or `--allow-insecure-bind` is set. Otherwise the listener answers `/healthz`, `/readyz` and `/metrics` only. A plaintext `--topology-bind` on a non-loopback address is refused without `--allow-insecure-bind`.

## Local Compose

Use the [generator](https://github.com/future-agi/trajectdb/blob/main/scripts/generate_compose_secrets.sh) once per new set of volumes. It requires Bash and OpenSSL with `req -addext`. The [Compose stack](https://github.com/future-agi/trajectdb/blob/main/docker-compose.yml) shares a development CA and server leaf and publishes only the coordinator on host loopback. Do not use this material in production.

<!-- illustrative -->
```bash
./scripts/generate_compose_secrets.sh
docker compose --env-file deploy/local-secrets/compose.env up --build
```

On restart run only the Compose command. Keep `deploy/local-secrets` private (`0755` directory with `0444` mounted secret files for container UID 10001 and `0400` on `.ca.key` and `compose.env`). The generator creates PEM `ca.crt`, `server.crt`, `server.key`, `client.crt`, `client.key`, a single `admin:secret` line in `api-keys` and a hex `kms-keys` file. The server SANs cover `localhost`, `127.0.0.1`, `trajectdb-coordinator` and `trajectdb-shard-0` through `trajectdb-shard-2`. Keep MinIO credentials from `compose.env`, the CA signing key and all data encryption keys out of source control. Rotate the short-lived certificates separately from storage keys.

## Kubernetes

Follow the [Helm guide](kubernetes.md) for EKS, GKE, AKS, on-premises storage or [local development](kubernetes.md#local-kubernetes). Production uses separate public, shard-mesh and Raft trust domains. Set up [key management](key-management.md), [retained backups](backup-restore-pitr.md), [monitoring and alerting](monitoring-and-alerts.md) and [maintenance](maintenance-and-compaction.md) first.

For Grafana set `pgwire.enabled=true`. Use the coordinator Service, for example `trajectdb.trajectdb.svc.cluster.local:5432`, with an analyst role and `verify-full` against the public CA. The [datasource example](https://github.com/future-agi/trajectdb/blob/main/deploy/grafana/provisioning/datasources/trajectdb-pgwire.yaml) assumes the default port. Direct shard connections need separate mesh access and can show only part of the dataset.

## Rolling upgrades and rollback

With `multiRaft.enabled=false`, each [shard ID maps to one endpoint](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/_helpers.tpl). The separate Raft control plane does not replicate shard data. During a restart, a [coordinator](https://github.com/future-agi/trajectdb/blob/main/src/cluster/coordinator.rs) can eject the only endpoint and fail [its readiness probe](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/coordinator.yaml). Kubernetes can then remove all coordinators from the Service. A graceful drain or a disruption budget cannot preserve availability here.

To keep a second endpoint, use `multiRaft.enabled=true` and at least two replicas per shard. A pair loses its write majority if either pod stops. Use **at least three healthy replicas per group** for maintenance, distributed across failure domains. [The coordinator template](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/coordinator.yaml) groups consecutive pod ordinals. Make `shards.replicas` (total pods) a multiple of `multiRaft.replicasPerShard` so the last group is complete. Leader changes can still interrupt requests. Check OTLP partial rejections even on successful HTTP responses.

Kubernetes rejects changes to `podManagementPolicy` on an existing StatefulSet. Before `helm upgrade`, read the live shard value with `kubectl -n <namespace> get statefulset <release>-shard -o jsonpath='{.spec.podManagementPolicy}'` and pass it as `--set shards.podManagementPolicy=<value>`. The chart default is `Parallel`.

### Compatibility matrix

| Component | This reader accepts | Upgrade and downgrade constraint |
| --- | --- | --- |
| [Text indexes](https://github.com/future-agi/trajectdb/blob/main/src/storage/fst_index.rs) | TIX1 and TIX2, with keys required for TIXE | Older readers may miss TIX2 support. |
| [Vector graphs](https://github.com/future-agi/trajectdb/blob/main/src/storage/vector.rs) | Legacy THNS and THN3 | Test the old reader against new graphs before relying on rollback. |
| [Materialized views](https://github.com/future-agi/trajectdb/blob/main/src/storage/materialized_views.rs) | `TMVS` v1–v3 checkpoints, `TMVW` v1 JSON deltas and interim `MWD2` frames from pre-release builds. Writes `TMVS` v2 checkpoints and `TMVW` v1 JSON deltas, converting interim files on writable open. | Pre-release readers only understand v1/v2 checkpoints and JSON deltas. Before testing that reader on a copy, pause writers and run `VACUUM` on the current build to checkpoint the MV catalog and state, then verify the counts. Older binaries ignore on-disk seen-span indexes and score membership, so keep them read-only and avoid replaying updates on them. Future checkpoint or WAL header versions stop this reader without quarantining the files. |
| [WAL](https://github.com/future-agi/trajectdb/blob/main/src/storage/wal.rs), catalog, manifests and snapshots | Test the exact source and candidate builds with the actual keys and data formats. | Treat cross-release writes and downgrades as unverified. |
| [GenAI message parts](https://github.com/future-agi/trajectdb/blob/main/src/model/span.rs) | `parts` arrays in span `input_messages` and OTLP `gen_ai.input.messages`. Parts are included in each message's hashed bytes, so they change the `context_dag_head`. | A build without `parts` support drops them when it applies a Multi-Raft span entry or replays a replicated HTTP write. That replica then stores empty text for parts-only messages and a different `context_dag_head` from the other replicas for the same entry. The Multi-Raft mixed-version gate checks command names only and does not detect `parts`. Upgrade every replica of a shard before clients send messages with `parts`. Do not roll a replica back to such a build while it can still apply or replay those entries. |
| [Span PII redaction](https://github.com/future-agi/trajectdb/blob/main/src/model/pii.rs) | With `--pii-redact`, keeps numeric IDs that pass the Luhn check in `user_id` and the other [identifier fields](#span-redaction). | A build that card-redacts these fields stores such an ID as `[REDACTED_CARD]` when it ingests a span, applies a Multi-Raft span batch, replays a replicated HTTP write or applies WAL-shipped spans. Replicas of one span can then store different values in these fields. Spans already stored that way keep `[REDACTED_CARD]` after an upgrade. Upgrade every replica and WAL follower before relying on numeric IDs in these fields, for example for `DELETE USER`. Do not roll a node back to such a build while it can still ingest or apply spans. |

1. Record the old image digests, chart revision, values, topology, keys and recovery point. Rehearse restoration in isolation. Test both RPC directions, replay and new writes with the exact mixed versions on a staging copy. Without that evidence, allow no version skew. Buffer ingestion, stop writers and background jobs and upgrade offline.
2. For a rehearsed rolling change, pause compaction and GC. Stage image changes by component and use StatefulSet partitions to admit a single pod change per step. A chart-wide image change can update several workloads together. Keep both Raft quorums healthy. Start with a follower, wait for log catch-up and verify leadership before proceeding. Then update coordinators and readers in batches that preserve capacity and resume background jobs last.
3. At each step compare Service endpoints, write errors, rejected spans and read-back of known trace IDs with the pre-change baseline. Stop on regression. Preserve any newly accepted writes for reconciliation.
4. To roll back, pause ingestion and isolate the affected processes. Reapply the previous chart, values and digest only if the old binary can read all new state. Otherwise restore the matched pre-upgrade storage and keys into a separate environment, reconcile later writes from the upstream buffer and verify reads and counts before switching traffic. A Helm rollback alone cannot undo disk or object-store changes.
5. With `multiRaft.enabled=true`, roll coordinators back before shards when the rollback crosses a new Multi-Raft log command. Do not start a shard rollback while committed entries of the newer command are unapplied on any replica. In `GET /raft/status` on every shard, each group must show `last_applied` equal to `commit_index` and `apply_error_count` 0.

---

## Operational runbooks

### Runbook A. Restart after a crash

1. Preserve the failed volume and logs. Restore the original node identity, storage keys, object-store prefix and data directory, or follow [isolated recovery](backup-restore-pitr.md) if the volume is missing.
2. Wait for replay and inspect startup errors. On a shard, `GET /readyz` returning `200 {"status":"ready"}` means startup finished, the process is not draining, Multi-Raft apply is not halted in any shard group on the node and the audit ledger is healthy. A `503` with `not ready: Multi-Raft state-machine apply halted` means a committed entry could not be applied, for example one written by a newer build. Read `last_apply_error` in `GET /raft/status` before restoring traffic. A coordinator also checks shard health and any required control-plane lease.
3. Compare `trajectdb_wal_errors_total`, `trajectdb_flush_errors_total` and `trajectdb_s3_errors_total` before and after test traffic. Check restarts for counter resets. Run authenticated online `doctor` and `POST /api/v1/admin/scrub` against the storage node.
4. Read a known pre-crash trace. Submit a uniquely identified synthetic span via the normal ingestion route, inspect the OTLP partial-success fields and read the trace back. Confirm replica catch-up before restoring traffic.

### Runbook B. Corruption or quorum loss

Stop writes to affected storage and preserve evidence. Check key availability before declaring corruption. Use [troubleshooting and reseeding](troubleshooting.md#46-multi-raft-quorum-loss-split-brain-recovery). Do not run offline `scrub`, `backup` or `doctor` against a running or encrypted directory. For a previously affected replica with an invalid high Raft term, preserve the complete volume, isolate the replica and check the remaining quorum before replacement. Deleting only the Raft metadata can leave application state inconsistent.

### Runbook C. Fan-in pressure

On a coordinator HTTP 413, check whether the query exceeded `--max-fanin-mb`. Reduce the time range, add a tenant predicate or limit results. Verify memory headroom before increasing the limit.

### Runbook D. Compaction lag

For rising `trajectdb_columnar_segments`, check flush errors, compactor logs, object-store access, key availability and scratch space. Confirm compactors and GC use the same prefixes and retention settings as writers. See [maintenance](maintenance-and-compaction.md).
