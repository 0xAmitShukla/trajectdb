# Memory Management, Storage Engine & Petabyte Scale Design

TrajectDB is engineered so that **local RAM and NVMe size never bound total dataset size**. A stateless compute pod can boot without a persistent volume, mount a petabyte S3 bucket from a `_latest` hint plus one GET per manifest partition (no O(N) `LIST`), and execute bounded-memory analytical queries without OOMing. It still needs local scratch space for a temporary WAL, the evaluation store and a bounded segment cache. Memories, sensor frames, plans and voice turns kept there do not survive a restart (see [record durability](architecture/durability.md#records)).

---

## 1. Storage Engine Architecture (5 Specialized Subsystems)

### A. Write-Ahead Log (`src/storage/wal.rs`)
- Every write is checksummed with **CRC32C** and optionally envelope-encrypted via **`KeyRing`** (NIST AES-256-GCM + HKDF-SHA256 per-domain DEKs, tagging each record/object with its `key_id` for seamless live key rotation without rewriting historical files).
- Torn tails after hard crashes (`SIGKILL` / power loss) are safely truncated at the last valid CRC boundary.
- Secondary index startup uses a persisted LSN watermark (`indexes/watermark.lsn`) so restarts replay **only the delta since the last flush** instead of scanning the entire historical segment set.

### B. Row-Group Columnar Segments (`.tseg` — `src/storage/columnar_seg.rs`)
- Spans flush from the bounded memtable into immutable `.tseg` columnar files divided into row groups of at most **512 rows or 1 MiB of raw data** (`ROW_GROUP_ROWS = 512`, `ROW_GROUP_MAX_RAW_BYTES = 1 MiB`).
- Each `.tseg` footer stores:
  - **Segment-level zonemaps** (`min/max start_ns`, `duration_ns`, `cost_usd`, Bloom filters for `trace_id`, `user_id`, `conversation_id`, `tool_name`, plus an exact `model` set).
  - **Per-row-group directory (`RowGroupMeta`)** with exact byte offset, byte length, row count, and per-group min/max bounds (`start_ns`, `duration_ns`, `cost_usd`, `min/max trace_id`).
- **Partial S3 Range-GET Reads:** When querying a specific trace or time range on S3-primary pods, TrajectDB issues a single suffix range-GET for the footer, prunes non-matching row groups, and range-GETs **only the matching row-group bytes** through the LRU block cache!
- **Lock-Free Scans & Safe Unlink (`SegmentDropGuard`):** Active readers hold cheap `Arc<ColumnarSegment>` snapshots and **drop the global `DbInner` read lock BEFORE performing disk or S3 I/O**. Each segment carries a refcounted `SegmentDropGuard` (`unlink_on_drop`) so concurrent compaction, GDPR erasure, or cold offload never causes `ENOENT` races on active readers.

### C. Shredded Wide-Attribute Store (1,000–10,000+ Attributes — `src/storage/attr_store.rs`)
AI voice, robotics, and agent evaluation workloads frequently attach **1,000 to 10,000+ dynamic key/value attributes** across the spans of a segment (sensor health flags, feature store embeddings, ASR diagnostics, experiment hyperparameters). Each span is indexed up to **4,096 attribute leaves** (`MAX_ATTR_KEYS_PER_SPAN`).
- Rather than storing a giant unindexed JSON blob that must be parsed for every row, `AttrStore` dynamically **shreds up to 2,048 attribute keys per segment into their own typed sparse columnar subcolumns** (`Int64`, `Float64`, `Bool`, `String` dictionary-encoded + LZ4 compressed) with roaring-style presence bitmaps; further keys share 64 hashed overflow buckets (`TB64`).
- Queries like `WHERE attributes->'voice.barge_in' = true` or `GROUP BY attributes->'tenant.region'` read **only the 1–2 touched attribute subcolumns**, completely skipping the other 4,000+ attributes! (A key that lives in an overflow bucket also decodes the other keys in that bucket.)
- A span over 4,096 attribute leaves makes its segment's attribute index incomplete. While any segment is incomplete, attribute queries decode the full span rows for every segment instead of reading subcolumns, so keep each span under the limit (see [attribute index coverage](guides/best-practices.md#attribute-index-coverage)).

### D. Content-Addressed Prompt Merkle-DAG (`src/storage/merkle_dag.rs`)
In a 50-turn coding or voice agent trace, turn $k$ resends turns $1 \dots k-1$ in `input_messages` — causing $O(N^2)$ storage blowup in standard log/trace databases.
- Every message and payload blob is hashed with **BLAKE3**, stored once in immutable `.tpak` packs, and chained via a **Merkle-DAG prefix pointer**.
- Multi-turn agent workloads routinely achieve **10x–40x physical payload deduplication**, and the same DAG powers instant prompt-cache bust detection (`ANALYZE CACHE '<trace_id>'`).
- In `object_store_primary` mode, sealed chunks and DAG nodes upload idempotently (chunks before DAG pointers!) on `flush()` and transparently hydrate via `ObjectStore::get` on cold stateless pods.

### E. Mutable Eval & Metadata LSM Overlay (`src/storage/eval_lsm.rs`)
Evaluations, human labels, RL rewards, voice diagnostics, and GDPR tombstones arrive **hours or days after** spans become immutable.
- Instead of rewriting petabytes of columnar `.tseg` segments, mutable metadata lands in an LSM tree flushed into immutable `.tsst` sorted string tables with LWW timestamps and Bloom filters.
- Stateless pods mount remote `.tsst` tables from the S3 manifest and perform **range-GET block lookups** directly against S3 without downloading whole SSTables.

---

## 2. How Memory Is Bounded & Protected

TrajectDB prevents OOM crashes across every layer:

| Layer | Bound / Mechanism | Default | Configuration |
|---|---|---|---|
| **S3 Block Cache** | `LruBlockCache` byte-capped LRU over `(key, offset, len)` | `64 MiB` | `--block-cache-mb` / `TRAJECTDB_BLOCK_CACHE_MB` |
| **Per-Query Memory Budget** | `QueryExecutionContext::reserve_memory()` checked on every row group & accumulation step | `256 MiB` | `--max-query-memory-mb` / `TRAJECTDB_MAX_QUERY_MEMORY_MB` |
| **Per-Query Wall-Clock Deadline** | `QueryExecutionContext::check()` + cooperative `AtomicBool` cancel (wired to PGwire `CancelRequest`) | `30,000 ms` | `--max-query-ms` / `TRAJECTDB_MAX_QUERY_MS` |
| **Query Worker Pool** | Bounded pool: `MAX_QUERY_WORKERS = 8` per query for local segments, up to 12 when a query touches remote segments (never spawns 1 thread per segment!) | `8 threads` (12 with remote segments) | Built-in fixed pool |
| **Streaming Execution** | Row-group streaming scan with pushed-down `WHERE`, early-stop `LIMIT`, bounded Top-K truncation, and deferred payload hydration | `≤ 512 rows or 1 MiB per RG` | Automatic |
| **HTTP Streaming Responses** | `ChannelChunkWriter` backpressured `sync_channel(4)` (~256 KiB peak encoding buffer) for Arrow IPC & Zstd Parquet v2 (result rows are materialized before encoding) | `64 KiB chunks` | Automatic (zero 64 MiB buffer cap) |
| **Coordinator Fan-In Cap** | Aggregate byte cap across all shards + Top-K `LIMIT (offset + limit)` pushdown | `64 MiB` (`HTTP 413`) | `--max-fanin-mb` |
| **HTTP Admission & Rate Limit** | Fixed worker pool + TLS-aware 503 overflow pool + per-API-key token bucket (`429 + Retry-After`) | `16` (shard) / `32` (coord) | `--workers`, `--rate-limit-rps` |

---

## 3. Petabyte S3 Catalog, Compaction & Zero-Downtime Key Rotation

1. **O(1) Manifest Discovery (`src/storage/compactor.rs`):**
   - Manifest commits use S3 conditional `PUT ... If-None-Match: *` (CAS on epoch `v0000000000000001.json`).
   - Writers update a small `_latest` hint pointer; readers load `_latest` in **1 GET** and probe forward with exponential + binary `HEAD` probes (falling back to `LIST` only when the hint is missing or stale beyond the probe window, never as the normal path over millions of historical manifests!).
   - Once inline segments exceed `256`, older entries are frozen into immutable **Iceberg-style manifest list partitions** (`segment_list_refs`) so the root manifest stays kilobytes even at 100,000+ segments.
2. **Stateless Streaming Compaction (`trajectdb compactor`):**
   - Separate stateless Kubernetes pods run a **bounded streaming K-way min-heap merge** over row groups (peaking at O(K) row groups in RAM, never whole segments!), retire source segments with timestamps, run deferred GC after `gc_grace_secs`, and prune old manifests (`keep_manifests`).
3. **Envelope Encryption & Live Key Rotation (`KeyRing`):**
   - `KeyRing` loads versioned KEKs from `--kms-key-file` or `--kms-key-env` (JSON format: `{"active_kid": 2, "keys": {"1": "<64-hex>", "2": "<64-hex>"}}`, or a bare 64-char hex key).
   - Rotating the active key (`rotate_encryption_key`) immediately encrypts all new WAL records, `.tseg` segments, `.tpak` packs, and `.tsst` tables under the new `key_id` while transparently decrypting historical files encrypted under older keys.
