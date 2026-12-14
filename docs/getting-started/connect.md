# Connect a client

[Enable authentication](quickstart.md#enable-authentication) on the server. The server reads `TRAJECTDB_API_KEYS` with `role:key` entries. Set the client's `TRAJECTDB_API_KEY` to just the value for its role. Examples below assume an `ingestor` key on a local standalone server.

Use a read-only role for BI.

## Choose a protocol

The [server flags](../interfaces/cli-reference.md) determine which listeners are available. The port numbers below match the loopback examples. Use verified TLS for remote connections.

| Client | Listener | Authentication |
| --- | --- | --- |
| curl, SDKs and [ClickHouse HTTP](../interfaces/http-rest-api.md) | `--bind 127.0.0.1:4318` | Bearer key or `X-API-Key`. ClickHouse clients may use `X-ClickHouse-Key`. |
| [PGwire](../interfaces/pgwire-and-flight-sql.md#credentials-by-subcommand) | `--pg-bind 127.0.0.1:5432` | On `serve` use the matching role and API key with SCRAM. The coordinator uses a different password challenge. |
| [ClickHouse Native TCP](../interfaces/clickhouse-native-tcp.md) | `--clickhouse-tcp-port 9000` on the host of `--bind` | Use the key as the native password. |
| OTLP traces | HTTP `/v1/traces` or `--grpc-bind 127.0.0.1:4317` | Use a write key. Set `authorization` in gRPC metadata. |
| [MCP](../reference/mcp.md) | HTTP `POST /mcp` | Give each agent a dedicated read-only key unless it needs a specific write operation. |

## OTLP traces

Point an existing HTTP exporter at `http://127.0.0.1:4318/v1/traces` with `Authorization: Bearer <key>`. For gRPC enable `--grpc-bind 127.0.0.1:4317` and use [the trace exporter settings](../OTLP_COMPATIBILITY.md#transport).

<!-- test -->
```bash
curl -fsS -X POST http://127.0.0.1:4318/v1/traces \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TRAJECTDB_API_KEY" \
  -d '{
    "resourceSpans": [{
      "resource": {"attributes": [{"key":"service.name","value":{"stringValue":"botx-voice-agent"}}]},
      "scopeSpans": [{"spans": [{
        "traceId": "0102030405060708090a0b0c0d0e0f10",
        "spanId": "0102030405060708",
        "name": "voice_turn_1",
        "startTimeUnixNano": "1735000000000000000",
        "endTimeUnixNano": "1735000000420000000",
        "attributes": [
          {"key":"voice.session_id","value":{"stringValue":"vs_99"}},
          {"key":"botx.robot_id","value":{"stringValue":"botx-humanoid-04"}},
          {"key":"voice.barge_in","value":{"boolValue":true}}
        ]
      }]}]
    }]
  }'
```

For batching, gzip, retry policy and queue sizing, see the [Collector recipes](../guides/otel-recipes.md). Use a separate receiver port when the Collector and database share a machine.

## ClickHouse HTTP and Parquet

Query with `JSON`, `JSONEachRow` (NDJSON), `CSVWithNames`, `TabSeparated` or `Pretty`.

<!-- test -->
```bash
# Chunked NDJSON. The server materializes the result first.
curl -fsS -X POST http://127.0.0.1:4318/ \
  -H "Authorization: Bearer $TRAJECTDB_API_KEY" \
  --data "SELECT model, COUNT(*) AS calls, SUM(cost_usd) AS spend FROM spans GROUP BY model FORMAT JSONEachRow"

# Zstd-compressed Apache Parquet directly to disk
curl -fsS -X POST http://127.0.0.1:4318/api/v1/export/parquet \
  -H "Authorization: Bearer $TRAJECTDB_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"sql":"SELECT trace_id, model, duration_ms, cost_usd FROM spans"}' \
  -o training_batch.parquet
```

For native clients use [clickhouse-client](../interfaces/clickhouse-native-tcp.md#clickhouse-cli) or the [Python driver with LZ4](../interfaces/clickhouse-native-tcp.md#python-driver). For JSONEachRow file uploads use [HTTP](../interfaces/clickhouse-native-tcp.md#load-an-ndjson-file).

## PostgreSQL

Enable `--pg-bind 127.0.0.1:5432`. The local SCRAM example uses the role name matching the password. See [the TLS variant](../interfaces/pgwire-and-flight-sql.md#connecting-with-psql) for remote servers.

<!-- test pg -->
```bash
PGPASSWORD="$TRAJECTDB_API_KEY" psql -X -v ON_ERROR_STOP=1 \
  "host=127.0.0.1 port=5432 user=ingestor dbname=trajectdb sslmode=disable" \
  -c "SELECT agent_name, COUNT(*) AS spans FROM spans GROUP BY agent_name"
```

For a TLS server with a certificate matching `PGHOST` and a CA file at `PGSSLROOTCERT`, keep the same username and SCRAM password.

<!-- illustrative -->
```bash
PGPASSWORD="$TRAJECTDB_API_KEY" psql -X -v ON_ERROR_STOP=1 \
  "host=$PGHOST port=5432 user=ingestor dbname=trajectdb sslmode=verify-full sslrootcert=$PGSSLROOTCERT" \
  -c "SELECT 1"
```

## Arrow IPC over HTTP

Install PyArrow in your virtual environment.

<!-- illustrative -->
```python
import os
import urllib.request, json, pyarrow.ipc as ipc

req = urllib.request.Request(
    "http://127.0.0.1:4318/api/v1/flight/query",
    data=json.dumps({"query": "SELECT trace_id, model, cost_usd FROM spans"}).encode(),
    headers={"Content-Type": "application/json", "Authorization": "Bearer " + os.environ["TRAJECTDB_API_KEY"]},
)
with urllib.request.urlopen(req) as resp:
    table = ipc.open_stream(resp).read_all()
```

## MCP

Use a JSON-RPC client that supports HTTP POST without SSE. [Discover the available tools and permissions](../interfaces/http-rest-api.md#built-in-mcp-tools).

<!-- test -->
```bash
curl -fsS http://127.0.0.1:4318/mcp \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $TRAJECTDB_API_KEY" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"trajectdb_mcp_tool_analytics","arguments":{"min_calls":1,"limit":10}}}'
```

## Thin SDKs

From the repository root, run `export PYTHONPATH="$PWD/sdk/python"`. For the source TypeScript SDK use Node.js 22.6+ and `--experimental-strip-types`. See [SDK setup](sdks-and-ingestion.md) for Go, Node.js and Python.

<!-- test -->
```python
import os
from trajectdb import TrajectClient

with TrajectClient("http://127.0.0.1:4318", api_key=os.environ["TRAJECTDB_API_KEY"]) as client:
    with client.span("plan_step", kind="AGENT", agent_name="demo") as sp:
        sp["attributes"] = {"voice.barge_in": False}
    print(client.query("SELECT name FROM spans LIMIT 5")["rows"])
```

## Limits

PGwire, gRPC and native TCP require explicit listener settings. Arrow and Parquet downloads materialize query results. See [HTTP limits](../interfaces/http-rest-api.md#limits) before sizing batches.

## Not supported

OTLP logs and metrics require another receiver. MCP hosts that require SSE need an adapter. See [error codes](../reference/error-codes.md) for retry guidance.
