# Developer cheat sheet

## Start a local server

> **Disposable local example only.** With no API keys configured, callers have administrator privileges. Keep the listeners on loopback and use synthetic data. Use authenticated connections for a shared instance.

Run the [server](../interfaces/cli-reference.md) in one terminal with a fresh data directory.

<!-- illustrative -->
```bash
trajectdb serve --data ./tdb_demo --bind 127.0.0.1:4318 \
  --pg-bind 127.0.0.1:5432 --clickhouse-tcp-port 9000
```

Optionally, from the repository root in another terminal, launch [Studio](trajectdb-studio.md).

<!-- illustrative -->
```bash
TRAJECTDB_BUILD_LOCAL=1 TRAJECTDB_URL=http://127.0.0.1:4318 ./studio/install.sh --launch
```

## Connect

For HTTP use `curl`, for PGwire use `psql` and for the native TCP listener use `clickhouse-client`. Each command is independent.

<!-- illustrative -->
```bash
curl -fsS http://127.0.0.1:4318/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT name, engine, total_rows FROM system.tables ORDER BY name"}'
```

<!-- illustrative -->
```bash
psql -X "postgres://default@127.0.0.1:5432/default?sslmode=disable" -c "SELECT COUNT(*) FROM spans"
```

<!-- illustrative -->
```bash
clickhouse-client --host 127.0.0.1 --port 9000 -q "SHOW TABLES"
```

Python's standard library also works with the HTTP interface.

<!-- illustrative -->
```python
import json
from urllib.request import Request, urlopen

request = Request("http://127.0.0.1:4318/api/v1/query",
                  data=json.dumps({"sql": "SELECT COUNT(*) AS n FROM spans"}).encode(),
                  headers={"Content-Type": "application/json"})
with urlopen(request, timeout=10) as result:
    print(json.load(result)["rows"])
```

## Create and change tables

Run the SQL in order, one statement per request.

<!-- illustrative -->
```sql
CREATE TABLE events (
  tenant String,
  ts DateTime,
  user_id Int64,
  latency_ms Float64,
  payload JSON
) ENGINE = MergeTree ORDER BY (tenant, ts);

CREATE TABLE users_mirror (
  id Int64,
  email String,
  plan String,
  updated_at DateTime
) ENGINE = ReplacingMergeTree(updated_at) ORDER BY id;

ALTER TABLE events ADD COLUMN region String DEFAULT 'us-east';
ALTER TABLE events DROP COLUMN IF EXISTS legacy_flag;
```

## Query JSON and vectors

<!-- illustrative -->
```sql
SELECT JSONExtractString(payload, 'model') AS model,
       COUNT(*) AS calls, AVG(latency_ms) AS avg_ms
FROM events
WHERE JSONExtractString(payload, 'status') = 'ok'
GROUP BY model ORDER BY calls DESC;
```

This [hybrid search](vector-and-hybrid-search.md) uses a three-dimensional vector. Match the stored embedding dimension when replacing it with your own query vector.

<!-- illustrative -->
```sql
SELECT span_id, name,
       RRF(BM25_SCORE('timeout deadlock'),
           COSINE_DISTANCE(embedding, [0.1, -0.2, 0.3])) AS score
FROM spans ORDER BY score DESC LIMIT 15;
```

## Inspect parts and settings

Span parts are admin-only. Other roles see accessible custom tables. An empty result can also mean the data has yet to flush. See [system tables](../reference/system-tables.md).

<!-- illustrative -->
```sql
SELECT table, name, rows, bytes_on_disk FROM system.parts
ORDER BY bytes_on_disk DESC LIMIT 20;
SELECT * FROM system.metrics ORDER BY metric;
SELECT * FROM system.settings ORDER BY name;
```

## Export Parquet

From the shell, export the demo events into a new file.

<!-- illustrative -->
```bash
curl -fsS http://127.0.0.1:4318/api/v1/export/parquet \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT tenant, user_id, latency_ms FROM events"}' \
  -o events_export.parquet
```

## Limits

The demo starts empty. Counts and result sets reflect only the records you insert. For more workflows, see [ClickHouse migration](../MIGRATION_CLICKHOUSE.md), [PostgreSQL replication](postgresql-cdc.md) and [historical results](../benchmarks/results-summary.md).

## Not supported

This setup does not enable TLS or access controls. Do not expose these listeners to other hosts.
