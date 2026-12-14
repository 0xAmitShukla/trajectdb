# Glossary

## Records, queries and replication {#terms}

| Term | Meaning |
| --- | --- |
| Trace, span | A trace groups related operations. A span describes one operation. See [identity](../getting-started/concepts.md). |
| Trajectory, ATQL | Ordered agent activity and the [SQL extensions](../sql/atql-and-ai-queries.md) for querying it. |
| LWW | [Last-write-wins](../architecture/consistency.md#identity) chooses a visible version for a given key. |
| WAL, LSN | A [write-ahead log](../architecture/engine-internals.md#write-path) records changes for replay. A log sequence number identifies an ordered position. |
| PITR | [Point-in-time recovery](../architecture/failure-model.md#pitr) needs retained history up to the recovery point. |
| Manifest, CAS | A manifest lists a published storage snapshot. Compare-and-swap updates it conditionally. See [object storage](../architecture/storage.md#mount). |
| Shard, replica | A [shard](../architecture/deployment-modes.md) owns a partition of data. A replica holds another copy within the replication group. |
| BM25, HNSW, RRF | A lexical ranker, an approximate vector graph and a way to combine rankings. See [search](../guides/vector-and-hybrid-search.md). |
| MV | A [materialized view](../architecture/engine-internals.md#tables) stores derived results. |
| OTLP, MCP | [OpenTelemetry Protocol](../OTLP_COMPATIBILITY.md) carries traces. [Model Context Protocol](mcp.md) exposes tools. |

## Files and encodings {#formats}

See the [data directory inventory](data-directory.md#files) for filename suffixes and ownership. Format tags identify individual structures or payloads, not software versions.

| Tag | Meaning |
| --- | --- |
| SA02 | [Shredded attribute representation](https://github.com/future-agi/trajectdb/blob/main/src/storage/attr_store.rs) with separately encoded paths. |
| TIX2 | [Unicode text index](https://github.com/future-agi/trajectdb/blob/main/src/storage/fst_index.rs) for token lookup. |
| CTSG | [Custom table segment](https://github.com/future-agi/trajectdb/blob/main/src/storage/custom_tables.rs) storing column blocks. |
| ZDF3 | [Dictionary-compressed string tiles](https://github.com/future-agi/trajectdb/blob/main/src/codec/columnar.rs). |
| TAE3 | [Authenticated encryption envelope](https://github.com/future-agi/trajectdb/blob/main/src/crypto/aead.rs) around a protected payload. |
| BP12, FDBP | [Packed integers and dictionary IDs](https://github.com/future-agi/trajectdb/blob/main/src/codec/columnar.rs). |
| TV01, TI01, FD01, FM01 | [Tensor, image, frame delta and chunk manifest formats](../architecture/lossless-compression.md#formats). |
| CATV3, CATL3 | [Remote catalog root and leaf records](https://github.com/future-agi/trajectdb/blob/main/src/storage/catalog_v3.rs). |

The [compression frame](https://github.com/future-agi/trajectdb/blob/main/src/codec/compress.rs) stores a numeric codec tag. These values do not identify a table engine.

| Tag | Encoding |
| --- | --- |
| 0 | Raw bytes |
| 1 | Run-length encoding |
| 2 | LZ4 fast |
| 3 | LZ4 high compression |
| 4 | Range asymmetric numeral systems |
| 5 | Lempel–Ziv followed by rANS |
| 6 | Delta followed by rANS |
| 7 | Burrows–Wheeler, move-to-front, run-length encoding and rANS |
| 8 | Zstandard |
