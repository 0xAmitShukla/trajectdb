# Search, indexing and autocomplete

Use `SEARCH_TEXT` to find spans containing text. Use `COSINE_DISTANCE` when you have a query vector from the same embedding model as the stored vectors. The SQL command `HYBRID SEARCH` accepts text and uses a lexical hash sketch. It does not call a language model.

## Try text and vector queries {#examples}

Use an empty, disposable database. Run the shell example on the same host as the server, then run the SQL statements in order. The example vector is synthetic.

!!! danger "Local demonstration only"
    The example assumes an isolated, unauthenticated loopback server. Unauthenticated callers have administrator access. Keep it off shared networks and configure credentials and TLS for deployment.

<!-- test -->
```bash
curl -q -fsS "http://127.0.0.1:${TRAJECTDB_PORT:-4318}/api/v1/spans" \
  -H 'Content-Type: application/json' \
  -d '{"trace_id":"0a1b2c3d4e5f60718293a4b5c6d7e8f9","span_id":"1122334455667788","name":"retry","status":"ERROR","output_text":"timeout retry","embedding":[1,0,0]}'
```

The first query filters text. The second ranks by distance, with closer vectors first. The last uses reciprocal rank fusion (`RRF`) to combine a lexical score and the caller's vector ranking. The [example test](https://github.com/future-agi/trajectdb/blob/main/scripts/test_architecture_docs.py) checks the returned span ID for each query.

<!-- test -->
```sql
SELECT span_id, name FROM spans
WHERE SEARCH_TEXT('timeout') AND status = 'ERROR' LIMIT 10;

SELECT span_id FROM spans WHERE status = 'ERROR'
ORDER BY COSINE_DISTANCE(embedding, [1,0,0]) ASC LIMIT 10;

SELECT span_id FROM spans WHERE status = 'ERROR'
ORDER BY RRF(BM25_SCORE('retry'), COSINE_DISTANCE(embedding, [1,0,0])) DESC
LIMIT 10;
```

### Vector search endpoint {#vector-http}

For an application with a separate [IVF vector index](https://github.com/future-agi/trajectdb/blob/main/src/storage/ivf_vector.rs), callers with read access, subject to table and tenant permissions, can supply a numeric `vector` to `POST /api/v1/vectors/search` and tune `k` and `nprobe`. A caller limited to RLS tenant scopes can search only those tenants; see the [REST reference](../interfaces/http-rest-api.md). SQL filters use the permitted rows. Only direct Rust callers can pass `IdPrefilter::DenseBitmap` to `IvfVectorIndex`.

## Search a custom table {#logs}

This example requires table creation and write privileges. It uses a substring predicate on the message column.

<!-- test -->
```sql
CREATE TABLE logs (service String, message String) ENGINE = MergeTree;
INSERT INTO logs (service, message) VALUES ('worker', 'deadlock detected');
SELECT service, COUNT(*) AS error_hits FROM logs
WHERE message ILIKE '%deadlock detected%' GROUP BY service;
```

## Privileges and discovery {#discovery}

**Admin only.** The [SQL authorization check](https://github.com/future-agi/trajectdb/blob/main/src/query/executor.rs) restricts `ANALYZE TABLE`, `HYBRID SEARCH`, `RECALL MEMORY` and `ANALYZE CACHE`. The corresponding [REST routes](https://github.com/future-agi/trajectdb/blob/main/src/server/routes.rs), including `POST /api/v1/search/hybrid`, `POST /api/v1/memories/recall` and the trace cache endpoint, are also restricted.

For row-level security (RLS), run a regular `SELECT` through `/api/v1/query` with the tenant's role. Use the span filters above, inspect permitted keys in `attribute_catalog` or aggregate visible rows instead of requesting global diagnostics. Confirm table access and policies on each queried table.

`GET /api/v1/autocomplete` and the [MCP](../reference/mcp.md) tool **`trajectdb_autocomplete`** accept these optional arguments. MCP clients send them under `params.arguments` in a `tools/call` request.

| Argument | Meaning |
| --- | --- |
| `prefix` | Text to match against names or terms. |
| `table` | Table to inspect, such as `spans`. |
| `column` | Column or `attributes.` followed by a key for observed values. |
| `mode` | `all` for general completion, `terms` for search terms. |
| `limit` | Integer per section. [Default 20, clamped to 1–100](https://github.com/future-agi/trajectdb/blob/main/src/server/routes.rs). |

## Index files and SQL definitions {#files}

| File | Format | Purpose |
| --- | --- | --- |
| `indexes/fulltext.tidx` | [`TIDX`, `TIZ2` or `TIZ3`](https://github.com/future-agi/trajectdb/blob/main/src/storage/fulltext.rs) | Persisted lexical BM25 postings. |
| `.tidx` beside a span segment | [`TIX2` or encrypted `TIXE`](https://github.com/future-agi/trajectdb/blob/main/src/storage/fst_index.rs) | Term and trigram postings associated with physical rows in that segment. |
| `.thnsw` | [HNSW graph](https://github.com/future-agi/trajectdb/blob/main/src/storage/vector.rs) | Approximate neighbor search over indexed vectors. |
| `.tivf` | [Inverted file index](https://github.com/future-agi/trajectdb/blob/main/src/storage/ivf_vector.rs) | Searches selected partitions of a prepared vector dataset. |

Standalone `CREATE INDEX` with methods such as `HASH` or `BTREE` records [catalog metadata](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) for `SHOW INDEXES` and `DROP INDEX`. It does **not** build a physical index or change the query plan. [Segment skip indexes](../architecture/engine-internals.md#skip-indexes) are built separately.

## Limits {#limits}

The [in-memory span indexes](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) cap BM25 at 250,000 documents and automatic HNSW sketches at 25,000 nodes. Explicit vectors bypass the sketch cap. In-memory extraction limits text to [2 KiB per field and 4 KiB per span](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs).

`WHERE MATCHES`, top-k `ORDER BY BM25_SCORE(...) ... LIMIT k` queries, the BM25 leg of `HYBRID SEARCH` (also `POST /api/v1/search/hybrid`) and the Rust `search_fulltext` call use the in-memory BM25 index only while it covers every live span in full. Otherwise they read the stored spans and evaluate the query against their untruncated text, and each query costs a full scan. The index stops covering every span when any of these happens, and stays that way until it is rebuilt:

- A span arrives after the index holds 250,000 documents.
- A span has text the index cuts, such as a text field over 2 KiB, more than one input message, or attributes beyond the per-span index limits.
- The store reopens with a non-empty persisted `indexes/fulltext.tidx`. That file does not record whether its spans were indexed in full.

Rebuilds happen, for example, on SQL `VACUUM` (unless writes keep arriving while it rebuilds) and when deleting spans, purging a trace or deleting a user's data removes rows. The rebuilt index covers every span again only if every live span fits these limits and no span segment has moved to cold object storage. A query also scans while last-write-wins read deduplication is active, or while the number of span documents in the index differs from the number of stored span rows. Top-k `ORDER BY BM25_SCORE(...) ... LIMIT k` queries scan as well while the index holds any document without an indexed span body. Such a document holds text from a media track chunk, or from a media asset, computer action or voice turn that names no span or names a span the index does not hold. The scan behind `HYBRID SEARCH` and `search_fulltext` fails with an error when it passes 30 seconds or its 256 MiB memory budget.

A media asset, computer action or voice turn can name a span ID that has no stored span. The BM25 leg of `HYBRID SEARCH` and `search_fulltext` match its text under that span ID while the index covers every span. A scan does not, because it adds only records that name no span.

[Text-only hybrid search](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) combines BM25 and HNSW ranks. Incomplete lexical coverage can trigger a full BM25 scan. The sketch leg still searches the resident graph. SQL vector ranking can scan live rows when filtering or index coverage prevents an index-only plan. [SQL fusion](https://github.com/future-agi/trajectdb/blob/main/src/storage/vector.rs) ranks every row that passes `WHERE` and row-level security, so `RRF(...)` returns the same rows and values whatever the query shape. Hybrid fusion ranks every filtered row within the query memory budget (`max_query_memory_bytes`) and fails with a budget error rather than return approximate scores.

## Not supported

A lexical sketch cannot substitute for the query embedding from a learned model. Approximate vector search cannot guarantee every nearest neighbor. Autocomplete suggestions do not establish that a query will return matching rows.
