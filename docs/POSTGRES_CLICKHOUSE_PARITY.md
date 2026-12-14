# PostgreSQL and ClickHouse compatibility

TrajectDB accepts selected SQL features and client protocols from both systems. Treat this map as a migration guide. Validate application queries on the intended protocol and topology. The [function index](sql/function-index.md) is generated from the SQL validators.

## SQL query language

| Feature | Support and limits |
| --- | --- |
| `SELECT`, CTEs, joins, grouping, windows, set operations | Use [SELECT](sql/statements-select.md) for grammar, ordering and `NULL` behavior. Recursive CTEs and arbitrary grouping sets need rewrites. |
| Subqueries | Correlated scalar, `[NOT] IN` and `[NOT] EXISTS` forms work in `SELECT`. Correlation in update and delete predicates or assignments is rejected. |
| Names and quoting | Use backticks. Double-quoted expressions are string literals. Missing fields can return `NULL`. Backslash behavior depends on the dialect. |
| LIKE and ILIKE | PostgreSQL wire treats a backslash literally by default. The ClickHouse dialect defaults to backslash escaping. See [pattern operators](sql/functions-scalar.md#pattern-operators-like-ilike). |
| Casts and arithmetic | `CAST` and `::` accept DDL type aliases. Int64 addition, subtraction, multiplication and negation wrap. Integer division with `/` produces a float. |
| Aggregates | `COUNT(DISTINCT x)` is exact in ordinary queries. `uniq` and persisted incremental states have [different accuracy limits](sql/functions-aggregate.md). |
| Date, JSON, array and hash functions | See [SQL differences](reference/sql-differences.md) for calendar arithmetic, timestamp units and compatibility names. |
| `SETTINGS` and `FORMAT` | SELECT settings are ignored. ClickHouse HTTP rejects an unknown output format. |

### Unsupported SQL and workarounds

If the scalar registry lacks `toYear`, `toMonth` or `date_part`, use `EXTRACT`. Replace `GROUPING SETS` with separate groups and `UNION ALL`, `DISTINCT ON` with an outer filter on `ROW_NUMBER()`, `WITH RECURSIVE` with client iteration and `numbers()` with a sequence table. For `INSERT ... SELECT`, use [JSONEachRow backfill](sql/statements-dml.md). See the [full porting checklist](reference/unsupported-sql.md) for partition operations, ignored clauses and more function substitutions.

The sections below identify implementations in the repository. Availability depends on build features, server flags and deployment mode.

## Storage Engine, Compression, Performance & Analytics (ClickHouse + PostgreSQL)

| Capability | PostgreSQL | ClickHouse | TrajectDB Status | Implementation |
| :--- | :---: | :---: | :--- | :--- |
| Crash-safe Write-Ahead Log (WAL) with CRC32C & torn-tail repair | Yes | ZooKeeper/WAL | Available | `src/storage/wal.rs` |
| Immutable Sorted Columnar Segments (Delta+BitPack, Gorilla XOR, Dict, LZ4) | No (row-store) | Yes (MergeTree) | Available | `src/storage/columnar_seg.rs` |
| Vectorized span aggregation | No | Yes | Available | `try_vectorized_span_aggregation` |
| **Multi-Core Parallel Segment Scanning (`std::thread::scope`)** | Parallel Workers | Yes | Available | `decode_segment_fast_rows` parallel fan-out |
| Automatic Write-Invalidated Query Result Cache | External | Yes | Available | `DbInner.query_cache` |
| Dynamic attribute shredding | TOAST JSONB | Variant/JSON | Available | `src/storage/attr_store.rs` |
| Mutable LSM Overlay for Late-Arriving Updates & Tombstones | MVCC Heap | ReplacingMergeTree | Available | `src/storage/eval_lsm.rs` |
| Incremental `AggregatingMergeTree` Materialized Views (`CREATE MATERIALIZED VIEW ... TO ... [POPULATE]`, delta `.wal` with periodic checkpoints, `*Merge`, LWW retraction) | Yes | Yes | Available | `src/storage/materialized_views.rs`, `src/engine.rs` |
| ClickHouse In-Memory Dictionaries (`CREATE DICTIONARY`, `dictGet*`, `dictHas`, `RELOAD`, `LIFETIME`, tenant RLS, admin-only allowlisted `FILE`) | No | Yes | Available | `src/storage/dictionaries.rs`, `src/query/executor.rs` |
| Generic `MergeTree` / `ReplacingMergeTree` / `ReplicatedReplacingMergeTree` User-Defined Tables (`AggregateFunction`, columnar storage and cluster DDL) | Yes | Yes | Available | `src/storage/custom_tables.rs`, `src/cluster/coordinator.rs` |
| Full-Text BM25 Search & SQ8 HNSW Semantic Vector Search + Hybrid RRF | Extensions (`pgvector`) | Experimental | Available | `src/storage/{fulltext,vector}.rs` |
| Min-Max Zonemaps, Bloom Filters & Table Statistics (`ANALYZE TABLE` -> `pg_stats`) | BRIN | Skipping Indexes | Available | `columnar_seg.rs`, `relations.rs` |
| User Secondary Indexes (`CREATE INDEX ... USING HASH/BTREE`) | B-Tree/GIN/BRIN | Skipping Indexes | **Metadata only** | `CREATE INDEX` records [catalog metadata](sql/statements-ddl.md) for `SHOW INDEXES` and `DROP INDEX`. It builds no index and does not change the query plan (`src/engine.rs`). |
| Deep End-to-End Bit-Rot Scrubber (CRC32C + full BLAKE3 re-hash) | Page checksums | Part checksums | Available | `src/storage/scrubber.rs` |

---

## Relational DDL/DML & ACID Transactions (PostgreSQL)

| Capability | PostgreSQL | ClickHouse | TrajectDB Status | Implementation |
| :--- | :---: | :---: | :--- | :--- |
| User tables | Relational | MergeTree | [Two table kinds](sql/statements-ddl.md#two-table-kinds) | Plain relational DDL uses `relations.rs`. An engine clause, ClickHouse column features or `IF NOT EXISTS` select `custom_tables.rs`. |
| `INSERT`, `UPDATE`, `DELETE` | Yes | Mutations | Partial | SQL inserts use `VALUES`. Custom tables also support JSONEachRow ingestion. |
| Explicit Transactions (`BEGIN`, `SAVEPOINT`, `ROLLBACK TO`, `ROLLBACK`, `COMMIT`) | Yes (MVCC) | Experimental | Relational sessions only | Copy-on-write snapshot buffer + atomic WAL commit (`relations.rs`); non-transactional writes and side-effecting statements (custom `.ctseg` tables including `CREATE TABLE traces`, `spans`, dictionaries, `PURGE TRACE`, `DELETE USER`, `REPLAY`, `PREPARE`, `COPY`, and ClickHouse Native TCP streaming `INSERT`) fail closed inside active transactions with `SQLSTATE 0A000` (PGwire `DEALLOCATE` succeeds as a session-level command and `EXECUTE` delegates to its inner statement); stateless HTTP and transaction-less Flight RPCs reject `BEGIN`/`COMMIT`/`ROLLBACK`/`SAVEPOINT` with `SQLSTATE 0A000` |
| Multi-session Serializable SSI / Foreign Key Cascades / Check Constraints | Yes | No | **Partial / Scoped** | Relational PK and NOT NULL checks. Named CHECK and UNIQUE constraints are discarded. No foreign-key cascades. |

---

## Storage Tiering, Cold Tape Archival, Backup, PITR & Compliance

| Capability | PostgreSQL | ClickHouse | TrajectDB Status | Implementation |
| :--- | :---: | :---: | :--- | :--- |
| Hot / Warm / Cold Object-Store Tiering (S3 SigV4 / LocalFS) | External | Storage Policies | Available | `src/storage/{object_store,tiering}.rs` |
| **Sequential WORM Cold Tape Archive (`.ttape`)** with per-entry CRC32C + BLAKE3 verify & hot restore | `pg_basebackup`/tar | Frozen Parts | Available | `ARCHIVE TO TAPE ... OFFLOAD`, `RESTORE FROM TAPE` |
| Retention | External (`pg_partman`) | Native `TTL` | Scoped | Custom-table delete TTLs run on explicit compaction. `APPLY RETENTION` manages separate storage policies. |
| Hot Consistent Snapshot Backup & BLAKE3-Verified Restore (`BACKUP TO`) | `pg_basebackup` | `BACKUP TABLE` | Available | `src/storage/backup.rs` |
| **Point-in-Time Recovery (PITR)** via Archived Main WAL to Exact LSN (`RESTORE PITR`) | Yes (`archive_mode`) | No | [Main WAL while history is retained](sql/statements-maintenance.md), excluding custom MergeTree tables | `wal_archive/` + `TrajectDb::restore_pitr` |
| GDPR Right-to-Be-Forgotten (`DELETE USER`, `PURGE TRACE`) + `VACUUM` + `COMPACT` | `DELETE` + `VACUUM` | Lightweight Delete | [Delete semantics](sql/statements-dml.md#engine-specific-delete-semantics) | `DELETE USER` preserves mixed traces' trace-level scores and stops when linked scores may be present in stateless mode. |
| Bulk Import / Export (`COPY ... TO/FROM` CSV / JSONL / TSV) | Yes (`COPY`) | `INTO OUTFILE` | Partial | COPY FROM targets relational tables only. |

---

## Distribution, Replication, Consensus & Cloud-Native Operations

| Capability | PostgreSQL | ClickHouse | TrajectDB Status | Implementation |
| :--- | :---: | :---: | :--- | :--- |
| Consistent-Hash Sharding (128 vnodes/shard) + Live Scatter-Gather Coordinator | Citus extension | Distributed Engine | Available | `src/cluster/{sharding,coordinator}.rs` |
| Consensus & Leader Failover (3-node Multi-Raft with **Raft §9.6 Pre-Vote**, **§4.2.3 Leader Lease**, hardened CheckQuorum & immutable versioned streaming snapshots v2) | Patroni/etcd | ClickHouse Keeper | Available | `src/cluster/multi_raft.rs`, `src/cluster/raft.rs` |
| Mergeable distributed quantiles (DDSketch) | Pooler/PgBouncer | ReplicatedMergeTree | Available | `coordinator.rs`, `ddsketch.rs` |
| **Live Async Primary → Follower WAL Shipping Replication** | Streaming Replication | ReplicatedMergeTree | Available | `GET /api/v1/replication/wal` + `replicate_from_leader()` |
| Health/Readiness Probes (`/healthz`, `/readyz`), Prometheus `/metrics`, `query_log`, `SHOW TABLES`, `DESCRIBE` | Extensions | Native | Available | `src/server/routes.rs`, `src/engine.rs` |
| Docker, Docker Compose & Kubernetes StatefulSet/HPA/PDB/ServiceMonitor | Operators | ClickHouse Operator | Available | `Dockerfile`, `docker-compose.yml`, `deploy/kubernetes/` |

---

## Security, Real-Time Streaming & Wire Protocols

| Capability | PostgreSQL | ClickHouse | TrajectDB Status | Implementation |
| :--- | :---: | :---: | :--- | :--- |
| RBAC Roles (`CREATE/DROP ROLE`, `GRANT`, `SET ROLE`, API-key role binding) | Yes | Yes | Available | `src/security/mod.rs`, `src/engine.rs` |
| **Row-Level Security (RLS)** (`CREATE POLICY ... ON <table> FOR <role> USING ...`) | Yes | Row Policies | Available | Automatic row filtering on SQL + HTTP queries |
| Real-Time Streaming / CDC (`LISTEN`, `NOTIFY`, Declarative `CREATE TRIGGER`, Single-Batch HTTP Poll `/api/v1/stream`) | `LISTEN`/`NOTIFY` + Triggers | No | Available | `src/streaming/mod.rs`, `src/server/routes.rs` |
| **PostgreSQL Wire Protocol v3.0 TCP Server (`--pg-bind 127.0.0.1:5432`)** | Native | MySQL/PG compat | Available | `src/server/pgwire.rs` (Simple Query `'Q'` protocol) |
| ClickHouse Native TCP | No | Native | [Protocol and types](interfaces/clickhouse-native-tcp.md) | `src/server/clickhouse_tcp.rs` |
| ClickHouse HTTP SQL | No | Native | [Supported output formats](sql/statements-select.md) | `src/server/routes.rs` |
| Flight SQL and OTLP over gRPC | Extensions | Experimental | [Listener and RPC scope](interfaces/pgwire-and-flight-sql.md) | `src/server/grpc.rs` |
| TLS, mTLS, SCRAM, OIDC and managed encryption | Yes | Yes | Depends on build and listener | `src/crypto/tls.rs`, `src/security/enterprise.rs` and `src/server/pgwire.rs` |

---

## Limits

Verify the cluster and protocol path independently. `SYSTEM SYNC REPLICA` does not wait for followers. `system.replicas` contains static values. Review [maintenance commands](sql/statements-maintenance.md) before using a PostgreSQL or ClickHouse runbook.

## Not supported

Procedural server-side languages, general foreign data wrappers, foreign-key cascades and distributed two-phase transactions are outside this SQL interface.

## Deep-Dive Reference Chapters

- [Data Types Reference](reference/data-types.md) — Custom-table coercion and wire types
- [Table Engines & Storage](reference/table-engines.md) — `MergeTree`, `ReplacingMergeTree`, `AggregatingMergeTree`, `SummingMergeTree`, `CollapsingMergeTree`, and `.ctseg` storage
- [System Tables Reference](reference/system-tables.md) — Virtual tables and compatibility stubs
- [SQL & ATQL Reference Manual](guides/sql-reference.md) — SQL, DDL, DML, maintenance, scalar, aggregate, and ATQL documentation
- [PGwire, Arrow Flight SQL & OTLP](interfaces/pgwire-and-flight-sql.md) & [ClickHouse Native TCP](interfaces/clickhouse-native-tcp.md)
