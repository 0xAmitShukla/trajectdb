# Quickstart

Start a local node, send two spans, query them, verify a backup, and test authentication. [Install the binary](installation.md) on your `PATH` first. Run the Bash blocks in order in one shell with `curl` and `openssl` installed. Use free ports and a fresh data directory.

## Start a local node

**Only do this on an isolated development machine.** On a fresh database with no authentication configured, callers have administrator access. Keep every listener on loopback (`127.0.0.1`). For any network deployment, configure TLS and authentication first.

<!-- test -->
```bash
work="$(mktemp -d)"
url=http://127.0.0.1:4318
trajectdb serve --data "$work/data" --bind 127.0.0.1:4318 \
  --grpc-bind 127.0.0.1:4317 --pg-bind 127.0.0.1:5432 \
  --clickhouse-tcp-port 9000 --wal-fsync-every 1 >"$work/server.log" 2>&1 &
pid=$!
curl --retry 20 --retry-connrefused --retry-delay 1 -fsS "$url/readyz"
kill -0 "$pid"
# {"status":"ready","engine":"trajectdb"}
curl -fsS "$url/healthz"
# {"status":"ok","engine":"trajectdb"}
```

If startup fails, inspect `$work/server.log` before continuing. For a pre-seeded demo instead of an empty server, stop this server first (or choose unused `--bind` and `--pg-bind` ports) and run `trajectdb quickstart`.

## Ingest a trace

The two spans share a `trace_id`. The second names the first as its parent. Retrying the same request with the same `Idempotency-Key` is deduplicated in a bounded, process-local in-memory cache (`16,384` entries, `10 min` TTL), so use stable span IDs as well.

<!-- test -->
```bash
curl -fsS "$url/api/v1/spans/batch" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: quickstart-batch-001' \
  -d '{
    "spans": [
      {
        "trace_id": "00000000000000000000000000000101",
        "span_id": "0000000000000101",
        "name": "agent_turn",
        "kind": "AGENT",
        "model": "example-model",
        "start_ns": 1700000000000000000,
        "end_ns": 1700000000250000000,
        "status": "OK",
        "input_tokens": 120,
        "output_tokens": 45,
        "cost_usd": 0.0021
      },
      {
        "trace_id": "00000000000000000000000000000101",
        "span_id": "0000000000000102",
        "parent_span_id": "0000000000000101",
        "name": "tool_lookup",
        "kind": "TOOL",
        "start_ns": 1700000000050000000,
        "end_ns": 1700000000120000000,
        "status": "OK"
      }
    ]
  }'
```

## Query via CLI, HTTP, and interactive shell

Query via the `trajectdb query` CLI, `POST /api/v1/query`, or the interactive `trajectdb shell`. Note that `trajectdb shell` does not print a prompt until the first statement line is entered; terminate each statement with `;`.

<!-- test -->
```bash
trajectdb query --url "$url" \
  "SELECT name, kind, status, cost_usd FROM spans ORDER BY start_ns"
printf "SELECT count(*) AS total_spans FROM spans;\n" | trajectdb shell --url "$url"
```

For Python ClickHouse Native TCP clients using `compression="lz4"`, install `python3 -m pip install 'clickhouse-driver[lz4]' clickhouse-cityhash`.

## Launch TrajectDB Studio

Start Studio against the running loopback node on `:4318`, which is also Studio's default target:

<!-- illustrative -->
```bash
./studio/install.sh
"$HOME/.local/bin/trajectdb-studio" --target http://127.0.0.1:4318 --open
```

## Stop the unauthenticated demo server

<!-- test -->
```bash
kill "$pid"
wait "$pid" || true
unset pid
```

## Verify a backup

Online `trajectdb backup --url ... --out snap-01` requires admin authentication (`--api-keys-file` or `TRAJECTDB_API_KEYS`) and writes on the **server** under `<data_dir>/backups/<name>` (unless `--copy-allowed-dir` overrides it). After stopping the unauthenticated demo node, take and verify an offline backup locally:

<!-- test -->
```bash
trajectdb backup --data-dir "$work/data" --out "$work/quickstart-snap"
trajectdb verify-backup --backup "$work/quickstart-snap"
```

## Enable authentication {#enable-authentication}

Configure keys before exposing TrajectDB beyond loopback or trusting local browser traffic:

* Server keys use `TRAJECTDB_API_KEYS` (comma-separated) or `--api-keys-file PATH` (`TRAJECTDB_API_KEYS_FILE`) with one `role:key` entry per line.
* Client requests set `TRAJECTDB_API_KEY` to a single raw key (without the `role:` prefix) and send `Authorization: Bearer $TRAJECTDB_API_KEY` or `X-API-Key: $TRAJECTDB_API_KEY`.
* **Role rules:** The first bare (unnamed) key becomes `admin`; later bare keys get write access. Explicit `admin`, `superuser`, and `root` names are privileged. Read-only access applies to `analyst`, `reader`, `readonly`, `viewer`, `auditor`, `ro_*`, `read_*`, and `*_readonly`. Any other role name gets write access.

<!-- test -->
```bash
export TRAJECTDB_API_KEY="$(openssl rand -hex 32)"
TRAJECTDB_API_KEYS="reader:$TRAJECTDB_API_KEY" \
  trajectdb serve --data "$work/keyed" --bind 127.0.0.1:4318 >"$work/keyed.log" 2>&1 &
pid=$!
curl --retry 20 --retry-connrefused --retry-delay 1 -fsS "$url/readyz"
kill -0 "$pid"
query_status() {
  curl -sS -o /dev/null -w '%{http_code}' "$url/api/v1/query" \
    -H 'Content-Type: application/json' -d '{"sql":"SELECT 1"}' "$@"
}
without_key="$(query_status)"
with_key="$(query_status -H "Authorization: Bearer $TRAJECTDB_API_KEY")"
printf 'Anonymous %s, authenticated %s\n' "$without_key" "$with_key"
test "$without_key" = 401
test "$with_key" = 200
kill "$pid"
wait "$pid" || true
unset pid TRAJECTDB_API_KEY
printf 'Demo data and logs remain in %s\n' "$work"
```

Continue with [SDKs and Ingestion](sdks-and-ingestion.md) or [Core Concepts](concepts.md).
