use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use trajectdb::codec::json::JsonValue;
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::Span;
use trajectdb::storage::object_store::{InMemoryObjectStore, ObjectStore};
use trajectdb::storage::stateless_ingest::{
    stateless_state_key, StatelessS3Config, StatelessS3ServerEngine,
};
use trajectdb::{DbConfig, RetentionPolicy, TrajectDb};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("span_views_{}", SpanId::new_random().to_hex())))
    }

    fn open(&self) -> Result<TrajectDb> {
        Ok(TrajectDb::open(DbConfig::new(&self.0))?)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn seed(db: &TrajectDb) -> Result<Vec<TraceId>> {
    db.query("CREATE MATERIALIZED VIEW per_user ENGINE = AggregatingMergeTree ORDER BY user_id \
              AS SELECT user_id, count() AS n, sum(cost_usd) AS cost FROM spans GROUP BY user_id")?;
    db.query("CREATE MATERIALIZED VIEW per_model ENGINE = AggregatingMergeTree ORDER BY model \
              AS SELECT model, count() AS n, sum(cost_usd) AS cost, max(cost_usd) AS peak \
              FROM spans GROUP BY model")?;
    db.query("CREATE ROLLUP VIEW usage_buckets BUCKET 60s GROUP BY user_id METRICS COUNT, SUM(cost_usd)")?;
    let mut traces = Vec::new();
    let mut spans = Vec::new();
    for (user, cost) in [("alice", 1.0), ("alice", 1.0), ("alice", 5.0), ("bob", 2.0), ("bob", 2.0)] {
        let trace_id = TraceId::new_random();
        if user == "alice" {
            traces.push(trace_id);
        }
        spans.push(Span {
            trace_id,
            span_id: SpanId::new_random(),
            name: "request".into(),
            user_id: user.into(),
            model: "m1".into(),
            cost_usd: cost,
            start_ns: 1_760_000_040_000_000_000,
            end_ns: 1_760_000_040_001_000_000,
            ..Span::default()
        });
    }
    db.ingest_spans(spans)?;
    check_views(db, true)?;
    Ok(traces)
}

fn check_views(db: &TrajectDb, alice: bool) -> Result<()> {
    let mut expected = vec![("bob", 2, 4)];
    if alice {
        expected.push(("alice", 3, 7));
    }
    let buckets = db.query_rollup_view("usage_buckets", "", None, None)?;
    for (rows, offset) in [
        (db.query("SELECT * FROM per_user")?.rows, 0),
        (db.query("SELECT user_id, count(), sum(cost_usd) FROM spans GROUP BY user_id")?.rows, 0),
        (buckets.rows, 1),
    ] {
        assert_eq!(rows.len(), expected.len(), "{rows:?}");
        for &(user, n, cost) in &expected {
            assert!(rows.iter().any(|r| {
                r[offset].as_str() == Some(user)
                    && r[offset + 1].as_i64() == Some(n)
                    && r[offset + 2].as_i64() == Some(cost)
            }), "missing {user} {n} {cost} in {rows:?}");
        }
    }
    let model = db.query("SELECT * FROM per_model")?;
    assert_eq!(model.rows.len(), 1);
    assert_eq!(model.rows[0][0].as_str(), Some("m1"));
    let metrics: Vec<_> = model.rows[0][1..].iter().map(JsonValue::as_i64).collect();
    let expected: [i64; 3] = if alice { [5, 11, 5] } else { [2, 4, 2] };
    assert_eq!(metrics, expected.map(Some));
    Ok(())
}

fn check_files(root: &Path, alice: bool) -> Result<()> {
    // This fixture uses plaintext checkpoints and uncompressed seen blocks.
    // Inspect all generations, not just the one referenced by the current .bin.
    let mut bob_in_bin = false;
    let mut bob_in_seen = false;
    for entry in fs::read_dir(root.join("mv_states"))? {
        let path = entry?.path();
        let bytes = fs::read(&path)?;
        let user_state = path.file_name().is_some_and(|n| n.to_string_lossy().starts_with("per_user."))
            && path.extension().is_some_and(|ext| ext == "bin" || ext == "sst");
        assert_eq!(
            bytes.windows(5).any(|w| w == b"alice"),
            alice && user_state,
            "{path:?}"
        );
        if bytes.windows(3).any(|w| w == b"bob") {
            bob_in_bin |= path.extension().is_some_and(|ext| ext == "bin");
            bob_in_seen |= path.extension().is_some_and(|ext| ext == "sst");
        }
    }
    assert!(bob_in_bin && bob_in_seen);
    Ok(())
}

#[test]
fn span_erasure_replaces_groups_and_seen_history_before_vacuum() -> Result<()> {
    for operation in [
        "DELETE USER 'alice'",
        "DELETE FROM spans WHERE user_id = 'alice'",
        "ALTER TABLE spans DELETE WHERE user_id = 'alice'",
        "DELETE FROM spans WHERE cost_usd = 5 OR cost_usd = 1",
        "purge",
        "rebalance",
    ] {
        let dir = TestDir::new();
        let db = dir.open()?;
        let traces = seed(&db)?;
        let wal = fs::read(dir.0.join("mv_states/per_user.wal"))?;
        assert!(wal.windows(5).any(|w| w == b"alice"));
        db.query("FLUSH")?;
        db.mv_catalog().flush()?;
        check_files(&dir.0, true)?;
        match operation {
            "purge" => {
                for tid in traces {
                    db.query(&format!("PURGE TRACE '{}'", tid.to_hex()))?;
                }
            }
            "rebalance" => assert_eq!(db.purge_trace_spans_batch(&traces)?, 3),
            sql => { db.query(sql)?; }
        }
        check_views(&db, false)?;
        check_files(&dir.0, false)?;
        db.query("VACUUM")?;
        check_views(&db, false)?;
        drop(db);
        let reopened = dir.open()?;
        check_views(&reopened, false)?;
        check_files(&dir.0, false)?;
    }
    Ok(())
}

#[test]
fn interrupted_predicate_delete_blocks_reads_then_recovers_without_a_purge_wal_record() -> Result<()> {
    let dir = TestDir::new();
    let db = dir.open()?;
    seed(&db)?;
    db.query("FLUSH")?;
    db.mv_catalog().flush()?;
    // Force checkpoint rename to fail after the deletion vector has landed.
    let path = dir.0.join("mv_states/per_user.bin");
    let saved = dir.0.join("saved.bin");
    fs::rename(&path, &saved)?;
    fs::create_dir(&path)?;
    assert!(db.query("DELETE FROM spans WHERE user_id = 'alice'").is_err());
    assert!(db.query("SELECT * FROM per_user").is_err());
    assert!(db.query_rollup_view("usage_buckets", "", None, None).is_err());
    drop(db);
    fs::remove_dir(&path)?;
    fs::rename(saved, path)?;
    let reopened = dir.open()?;
    check_views(&reopened, false)?;
    check_files(&dir.0, false)?;
    reopened.query("DELETE FROM spans")?;
    assert!(reopened.query("SELECT * FROM per_user")?.rows.is_empty());
    assert!(reopened.query_rollup_view("usage_buckets", "", None, None)?.rows.is_empty());
    Ok(())
}

#[test]
fn retry_after_checkpoint_failure_recovers_even_when_no_more_spans_match() -> Result<()> {
    let dir = TestDir::new();
    let db = dir.open()?;
    seed(&db)?;
    db.flush()?;
    db.mv_catalog().flush()?;
    let path = dir.0.join("mv_states/per_user.bin");
    let saved = dir.0.join("saved.bin");
    fs::rename(&path, &saved)?;
    fs::create_dir(&path)?;
    assert!(db.delete_user_data("alice").is_err());
    assert!(db.query("SELECT * FROM per_user").is_err());
    fs::remove_dir(&path)?;
    fs::rename(saved, path)?;
    let result = db.delete_user_data("alice")?;
    assert_eq!(result.get("spans_purged").and_then(JsonValue::as_i64), Some(0));
    check_views(&db, false)?;
    check_files(&dir.0, false)
}

#[test]
fn replay_and_replica_rebuild_from_surviving_memtable_rows() -> Result<()> {
    let leader_dir = TestDir::new();
    let follower_dir = TestDir::new();
    let leader = leader_dir.open()?;
    let follower = follower_dir.open()?;
    seed(&follower)?;
    leader.delete_user_data("alice")?;
    follower.apply_replicated_wal_entries(leader.wal_entries_since(0, 100)?)?;
    check_views(&follower, false)?;
    drop(follower);
    check_views(&follower_dir.open()?, false)
}

#[test]
fn encrypted_view_rebuild_reopens_with_survivors_only() -> Result<()> {
    let dir = TestDir::new();
    let ring = trajectdb::crypto::aead::KeyRing::new(1, [0x34; 32]);
    let open = || {
        let mut cfg = DbConfig::new(&dir.0);
        cfg.key_ring = Some(ring.clone());
        TrajectDb::open(cfg)
    };
    let db = open()?;
    seed(&db)?;
    db.mv_catalog().flush()?;
    db.delete_user_data("alice")?;
    check_views(&db, false)?;
    db.query("VACUUM")?;
    drop(db);
    check_views(&open()?, false)
}

#[test]
fn stateless_erasure_survives_fresh_catalog_restore() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let dir = TestDir::new();
    let open = |node: &str| {
        let cfg = StatelessS3Config::new("span-views", dir.0.join(node)).with_manifest_poll_ttl_ms(0);
        TrajectDb::open_stateless_s3(Arc::clone(&store), cfg, None)
    };
    let writer = open("writer")?;
    seed(&writer)?;
    writer.query("DELETE USER 'alice'")?;
    check_views(&writer, false)?;
    drop(writer);
    check_views(&open("reader")?, false)
}

fn versioned(user: &str, version: i64, deleted: bool) -> Span {
    let mut sp = Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        name: "request".into(),
        user_id: user.into(),
        cost_usd: 2.0,
        start_ns: 1_760_000_040_000_000_000,
        end_ns: 1_760_000_040_001_000_000,
        ..Span::default()
    };
    sp.attributes.insert("_peerdb_version".into(), JsonValue::Int(version));
    sp.attributes.insert("_peerdb_is_deleted".into(), JsonValue::Bool(deleted));
    sp
}

const CREATE_USAGE: &str = "CREATE MATERIALIZED VIEW usage_mv ENGINE = AggregatingMergeTree \
    ORDER BY user_id AS SELECT user_id, count() AS n, sum(cost_usd) AS cost FROM spans GROUP BY user_id";

#[test]
fn lww_tombstones_retract_without_backfilling_non_populate_views() -> Result<()> {
    for remote in [false, true] {
        let dir = TestDir::new();
        let db = if remote {
            TrajectDb::open_stateless_s3(
                Arc::new(InMemoryObjectStore::new()),
                StatelessS3Config::new("lww", &dir.0),
                None,
            )?
        } else {
            dir.open()?
        };
        db.ingest_spans_lww(vec![versioned("historical", 1, false)])?;
        db.query(CREATE_USAGE)?;
        let live = versioned("alice", 1, false);
        db.ingest_spans_lww(vec![live.clone()])?;
        db.mv_catalog().flush()?;
        let rows = db.query("SELECT * FROM usage_mv")?.rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].as_str(), Some("alice"));
        db.ingest_spans_lww(vec![versioned("never_seen", 2, true)])?;
        assert_eq!(db.query("SELECT * FROM usage_mv")?.rows, rows);
        let mut tomb = versioned("alice", 2, true);
        tomb.trace_id = live.trace_id;
        tomb.span_id = live.span_id;
        db.ingest_spans_lww(vec![tomb, versioned("bob", 1, false)])?;
        let rows = db.query("SELECT * FROM usage_mv")?.rows;
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0][0].as_str(), Some("bob"));
        assert_eq!(rows[0][1].as_i64(), Some(1));
        assert_eq!(rows[0][2].as_i64(), Some(2));
    }
    Ok(())
}

#[test]
fn stateless_delete_retires_older_versions_and_preserves_tombstone_watermarks() -> Result<()> {
    let dir = TestDir::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let open = || TrajectDb::open_stateless_s3(
        Arc::clone(&store), StatelessS3Config::new("versions", &dir.0), None,
    );
    let db = open()?;
    db.query(CREATE_USAGE)?;
    let old = versioned("former", 1, false);
    let mut new = versioned("alice", 2, false);
    new.trace_id = old.trace_id;
    new.span_id = old.span_id;
    let stale = versioned("stale", 1, false);
    let mut deleted = versioned("stale", 2, true);
    deleted.trace_id = stale.trace_id;
    deleted.span_id = stale.span_id;
    db.ingest_spans_lww(vec![old, versioned("alice", 1, false), versioned("bob", 1, false)])?;
    db.ingest_spans_lww(vec![new, versioned("carol", 1, false)])?;
    db.ingest_spans_lww(vec![deleted])?;
    assert_eq!(db.query("SELECT * FROM usage_mv")?.rows.len(), 3);
    db.query("DELETE FROM spans WHERE user_id = 'alice'")?;
    let s3 = db.stateless_s3().ok_or("expected stateless engine")?;
    assert_eq!(s3.list_active_segments()?.len(), 3);
    drop(db);
    let db = open()?;
    // Plain ingest bypasses the in-memory LWW watermark check. Both the
    // manifest and the rebuilt MV must still prefer the persisted tombstone.
    db.ingest_spans(vec![stale])?;
    for sql in ["SELECT user_id FROM spans", "SELECT * FROM usage_mv"] {
        let rows = db.query(sql)?.rows;
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert!(rows.iter().any(|r| r[0].as_str() == Some("bob")));
        assert!(rows.iter().any(|r| r[0].as_str() == Some("carol")));
    }
    Ok(())
}

#[test]
fn stateless_delete_rebases_over_an_append_after_planning() -> Result<()> {
    struct AppendOnFence {
        inner: Arc<dyn ObjectStore>,
        other: StatelessS3ServerEngine,
    }
    impl ObjectStore for AppendOnFence {
        fn put(&self, key: &str, bytes: &[u8]) -> trajectdb::Result<()> {
            self.inner.put(key, bytes)?;
            if key.ends_with("/span_views.pending") {
                self.other.ingest_sync(vec![versioned("concurrent", 1, false)])?;
            }
            Ok(())
        }
        fn put_if_none_match(&self, key: &str, bytes: &[u8]) -> trajectdb::Result<bool> {
            self.inner.put_if_none_match(key, bytes)
        }
        fn get(&self, key: &str) -> trajectdb::Result<Vec<u8>> {
            self.inner.get(key)
        }
        fn get_range(&self, key: &str, start: u64, end: u64) -> trajectdb::Result<Vec<u8>> {
            self.inner.get_range(key, start, end)
        }
        fn exists(&self, key: &str) -> trajectdb::Result<bool> {
            self.inner.exists(key)
        }
        fn delete(&self, key: &str) -> trajectdb::Result<()> {
            self.inner.delete(key)
        }
        fn list(&self, prefix: &str) -> trajectdb::Result<Vec<String>> {
            self.inner.list(prefix)
        }
    }
    let dir = TestDir::new();
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let other = StatelessS3ServerEngine::new(
        Arc::clone(&inner), StatelessS3Config::new("append", dir.0.join("other")), None,
    )?;
    let db = TrajectDb::open_stateless_s3(
        Arc::new(AppendOnFence { inner, other }),
        StatelessS3Config::new("append", dir.0.join("writer")),
        None,
    )?;
    db.query(CREATE_USAGE)?;
    db.ingest_spans(vec![versioned("alice", 1, false), versioned("bob", 1, false)])?;
    assert_eq!(db.query("SELECT * FROM usage_mv")?.rows.len(), 2);
    db.delete_user_data("alice")?;
    for sql in ["SELECT user_id FROM spans", "SELECT * FROM usage_mv"] {
        let rows = db.query(sql)?.rows;
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert!(rows.iter().any(|r| r[0].as_str() == Some("bob")));
        assert!(rows.iter().any(|r| r[0].as_str() == Some("concurrent")));
    }
    Ok(())
}

/// The `files` map of a published stateless `catalog_bundle.json`.
fn bundle_files(bytes: &[u8]) -> Result<std::collections::BTreeMap<String, JsonValue>> {
    let bundle = trajectdb::codec::json::parse(std::str::from_utf8(bytes)?)?;
    let files = bundle
        .get("files")
        .and_then(JsonValue::as_object)
        .ok_or("catalog bundle has no files map")?;
    Ok(files.clone())
}

/// With only rollup views, a span batch changes no bundle entry except the rollup snapshot.
/// Stateless mode has no WAL, so a plain batch that updates a rollup view publishes the
/// current rollup snapshot for a replacement node (`TRA-282`). LWW ingest publishes nothing
/// until FLUSH, and an erasure publishes the erased state.
#[test]
fn stateless_rollup_only_ingest_does_not_publish_a_catalog_per_batch() -> Result<()> {
    const ROLLUP_SNAPSHOT: &str = "streaming/incremental_mvs.timv";
    let dir = TestDir::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let db = TrajectDb::open_stateless_s3(
        Arc::clone(&store), StatelessS3Config::new("rollup-only", &dir.0), None,
    )?;
    db.query("CREATE ROLLUP VIEW usage_buckets BUCKET 60s GROUP BY user_id METRICS COUNT")?;
    let bundle = stateless_state_key("rollup-only", "catalog_bundle.json")?;
    let before = store.get(&bundle)?;
    db.ingest_spans(vec![versioned("alice", 1, false)])?;
    let after_plain = store.get(&bundle)?;
    let mut old_files = bundle_files(&before)?;
    let mut new_files = bundle_files(&after_plain)?;
    let old_snapshot = old_files.remove(ROLLUP_SNAPSHOT).ok_or("no rollup snapshot before")?;
    let new_snapshot = new_files.remove(ROLLUP_SNAPSHOT).ok_or("no rollup snapshot after")?;
    assert_ne!(new_snapshot, old_snapshot, "the bundle must carry the current rollup snapshot");
    assert_eq!(new_files, old_files, "only the rollup snapshot may change per batch");
    db.ingest_spans_lww(vec![versioned("bob", 1, false)])?;
    assert_eq!(db.query_rollup_view("usage_buckets", "", None, None)?.rows.len(), 2);
    assert_eq!(store.get(&bundle)?, after_plain);
    db.delete_user_data("alice")?;
    let erased = store.get(&bundle)?;
    assert_ne!(erased, before);
    assert_ne!(erased, after_plain);
    assert_eq!(db.query_rollup_view("usage_buckets", "", None, None)?.rows.len(), 1);
    Ok(())
}

#[test]
fn raw_retention_keeps_aggregate_history_across_reopen() -> Result<()> {
    let dir = TestDir::new();
    let db = dir.open()?;
    seed(&db)?;
    db.flush()?;
    db.set_retention_policy(RetentionPolicy {
        warm_after_secs: None,
        cold_after_secs: None,
        tape_after_secs: None,
        expire_after_secs: Some(60),
        ..RetentionPolicy::default()
    })?;
    let result = db.apply_retention(None, None, Some(1_760_007_240_000_000_000))?;
    assert_eq!(result.get("expired").and_then(JsonValue::as_i64), Some(1));
    assert!(db.query("SELECT user_id FROM spans")?.rows.is_empty());
    assert!(!db.mv_catalog().is_span_coverage_valid());
    assert_eq!(db.query("SELECT * FROM per_user")?.rows.len(), 2);
    db.mv_catalog().flush()?;
    drop(db);
    let reopened = dir.open()?;
    assert_eq!(reopened.query("SELECT * FROM per_user")?.rows.len(), 2);
    assert_eq!(reopened.query_rollup_view("usage_buckets", "", None, None)?.rows.len(), 2);
    Ok(())
}

#[test]
fn read_only_open_never_acknowledges_shared_recovery() -> Result<()> {
    let dir = TestDir::new();
    let db = dir.open()?;
    seed(&db)?;
    db.flush()?;
    db.mv_catalog().flush()?;
    drop(db);
    let checkpoint = dir.0.join("mv_states/per_user.bin");
    let saved = fs::read(&checkpoint)?;
    let marker = dir.0.join("span_views.pending");
    fs::write(&marker, b"1")?;
    let reader = TrajectDb::open(DbConfig::new(&dir.0).with_read_only(true))?;
    assert!(reader.query("SELECT * FROM per_user").is_err());
    assert!(reader.query_rollup_view("usage_buckets", "", None, None).is_err());
    drop(reader);
    assert_eq!(fs::read(marker)?, b"1");
    assert_eq!(fs::read(checkpoint)?, saved);
    check_views(&dir.open()?, true)?;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let prefix = "shared";
    let writer = TrajectDb::open_stateless_s3(
        Arc::clone(&store), StatelessS3Config::new(prefix, dir.0.join("writer")), None,
    )?;
    seed(&writer)?;
    let bundle = stateless_state_key(prefix, "catalog_bundle.json")?;
    let marker = stateless_state_key(prefix, "span_views.pending")?;
    let saved = store.get(&bundle)?;
    store.put(&marker, b"1")?;
    let mut cfg = DbConfig::new(dir.0.join("reader")).with_read_only(true);
    cfg.stateless_s3 = Some((Arc::clone(&store), StatelessS3Config::new(prefix, dir.0.join("reader"))));
    let reader = TrajectDb::open(cfg)?;
    assert!(reader.query("SELECT * FROM per_user").is_err());
    assert!(reader.query_rollup_view("usage_buckets", "", None, None).is_err());
    drop(reader);
    assert_eq!(store.get(&marker)?, b"1");
    assert_eq!(store.get(&bundle)?, saved);
    writer.delete_user_data("alice")?;
    check_views(&writer, false)
}

#[test]
fn invalidated_legacy_checkpoint_waits_for_a_writable_upgrade() -> Result<()> {
    let dir = TestDir::new();
    let db = dir.open()?;
    db.ingest_spans(vec![versioned("historical", 1, false)])?;
    db.flush()?;
    db.query(CREATE_USAGE)?;
    db.ingest_spans(vec![versioned("bob", 1, false)])?;
    db.mv_catalog().invalidate_span_coverage();
    db.flush()?;
    db.mv_catalog().flush()?;
    assert_eq!(db.query("SELECT * FROM usage_mv")?.rows.len(), 1);
    drop(db);
    // Simulate a pre-upgrade v3 checkpoint: an unknown field of equal
    // length preserves framing, and the checksum still covers the payload.
    let path = dir.0.join("mv_states/usage_mv.bin");
    let mut bytes = fs::read(&path)?;
    let tag = b"erasure_aware";
    if let Some(pos) = bytes.windows(tag.len()).position(|w| w == tag) {
        bytes[pos..pos + tag.len()].copy_from_slice(b"legacy_marker");
        let crc = trajectdb::crypto::crc32c::crc32c(&bytes[28..]);
        bytes[24..28].copy_from_slice(&crc.to_le_bytes());
        fs::write(&path, &bytes)?;
    }
    let reader = TrajectDb::open(DbConfig::new(&dir.0).with_read_only(true))?;
    assert!(reader.query("SELECT * FROM usage_mv").is_err());
    drop(reader);
    assert_eq!(fs::read(&path)?, bytes);
    let writer = dir.open()?;
    assert_eq!(writer.query("SELECT * FROM usage_mv")?.rows.len(), 2);
    drop(writer);
    let reader = TrajectDb::open(DbConfig::new(&dir.0).with_read_only(true))?;
    assert_eq!(reader.query("SELECT * FROM usage_mv")?.rows.len(), 2);
    Ok(())
}

#[test]
fn deferred_replica_erasure_waits_for_cold_attachment() -> Result<()> {
    let dir = TestDir::new();
    let leader_dir = TestDir::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let mut cfg = DbConfig::new(&dir.0);
    cfg.cold_store = Some(Arc::clone(&store));
    let db = TrajectDb::open(cfg)?;
    seed(&db)?;
    db.flush()?;
    db.set_retention_policy(RetentionPolicy {
        warm_after_secs: Some(60),
        cold_after_secs: Some(3600),
        tape_after_secs: None,
        expire_after_secs: None,
        ..RetentionPolicy::default()
    })?;
    let result = db.apply_retention(None, None, Some(1_760_007_240_000_000_000))?;
    assert_eq!(result.get("moved_cold").and_then(JsonValue::as_i64), Some(1));
    drop(db);
    let leader = leader_dir.open()?;
    leader.delete_user_data("alice")?;
    let follower = dir.open()?;
    follower.apply_replicated_wal_entries(leader.wal_entries_since(0, 100)?)?;
    assert!(follower.query("SELECT * FROM per_user").is_err());
    assert!(follower.query_rollup_view("usage_buckets", "", None, None).is_err());
    drop(follower);
    let follower = dir.open()?;
    assert!(follower.query("SELECT * FROM per_user").is_err());
    follower.attach_cold_object_store(store)?;
    check_views(&follower, false)?;
    check_files(&dir.0, false)
}

#[test]
fn stateless_replicated_wal_erasure_removes_spans_from_s3() -> Result<()> {
    use trajectdb::storage::wal::WalRecordType;

    let leader_dir = TestDir::new();
    let follower_dir = TestDir::new();
    let reader_dir = TestDir::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let prefix = "replicated-erasure";

    let trace_alice = TraceId::new_random();
    let trace_purge = TraceId::new_random();
    let trace_rebalance = TraceId::new_random();
    let trace_mixed = TraceId::new_random();
    let trace_bob = TraceId::new_random();

    let span = |trace_id, name: &str, user_id: &str| Span {
        trace_id,
        span_id: SpanId::new_random(),
        name: name.into(),
        user_id: user_id.into(),
        model: "m1".into(),
        cost_usd: 1.0,
        start_ns: 1_760_000_040_000_000_000,
        end_ns: 1_760_000_040_001_000_000,
        ..Span::default()
    };

    let spans = vec![
        span(trace_alice, "alice-span", "alice"),
        span(trace_purge, "purge-trace-span", "carol"),
        span(trace_rebalance, "rebalance-span", "carol"),
        span(trace_mixed, "drop-me", "carol"),
        span(trace_mixed, "keep-me", "carol"),
        span(trace_bob, "bob-span", "bob"),
    ];

    let leader = leader_dir.open()?;
    leader.ingest_spans(spans.clone())?;
    let lsn_after_ingest = leader
        .wal_entries_since(0, 100)?
        .last()
        .map(|e| e.lsn)
        .unwrap_or(0);

    let follower = TrajectDb::open_stateless_s3(
        Arc::clone(&store),
        StatelessS3Config::new(prefix, &follower_dir.0),
        None,
    )?;
    follower.ingest_spans(spans)?;
    assert_eq!(follower.query("SELECT count() FROM spans")?.rows[0][0].as_i64(), Some(6));

    // Produce all 4 erasure WAL record types on the leader.
    leader.delete_user_data("alice")?;
    leader.purge_trace(&trace_purge)?;
    leader.purge_trace_spans_batch(&[trace_rebalance])?;
    leader.query("DELETE FROM spans WHERE name = 'drop-me'")?;

    let entries = leader.wal_entries_since(lsn_after_ingest, 200)?;
    assert!(entries.iter().any(|e| e.record_type == WalRecordType::GdprPurgeUser));
    assert!(entries.iter().any(|e| e.record_type == WalRecordType::GdprPurgeTrace));
    assert!(entries.iter().any(|e| e.record_type == WalRecordType::RebalancePruneSpans));
    assert!(entries.iter().any(|e| e.record_type == WalRecordType::SpanDelete));

    follower.apply_replicated_wal_entries(entries)?;
    drop(follower);

    // Reopen a fresh stateless reader against the same S3 store to verify S3 erasure persisted.
    let mut reader_cfg = DbConfig::new(&reader_dir.0).with_read_only(true);
    reader_cfg.stateless_s3 = Some((
        Arc::clone(&store),
        StatelessS3Config::new(prefix, &reader_dir.0),
    ));
    let reader = TrajectDb::open(reader_cfg)?;
    let rows = reader.query("SELECT name FROM spans ORDER BY name")?.rows;
    let names: Vec<_> = rows.iter().filter_map(|r| r[0].as_str()).collect();
    assert_eq!(names, vec!["bob-span", "keep-me"]);
    Ok(())
}

#[test]
fn internal_shard_prune_traces_returns_error_http_status() -> Result<()> {
    use std::io::{Read, Write};
    use std::net::TcpStream;

    let dir = TestDir::new();
    let writer = dir.open()?;
    drop(writer);
    let ro = TrajectDb::open(DbConfig::new(&dir.0).with_read_only(true))?;
    let server = trajectdb::server::http::spawn_server(ro, "127.0.0.1:0", 2)?;

    let body = format!(r#"{{"trace_ids":["{}"]}}"#, TraceId::new_random().to_hex());
    let mut stream = TcpStream::connect(&server.addr)?;
    let req = format!(
        "POST /api/v1/internal/shard/prune_traces HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        server.addr,
        body.len(),
        body
    );
    stream.write_all(req.as_bytes())?;
    stream.flush()?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw)?;
    let status: u16 = raw
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    assert_eq!(status, 403, "expected 403 PermissionDenied, got response: {raw}");
    Ok(())
}

// ---- TRA-203: stateless erasure through every entry point, and cache eviction ----

const ALICE_EMAIL: &str = "alice@example.com";

fn erasure_span(trace_id: TraceId, user: &str, input: &str) -> Span {
    Span {
        trace_id,
        span_id: SpanId::new_random(),
        name: "request".into(),
        user_id: user.into(),
        model: "m1".into(),
        cost_usd: 1.0,
        start_ns: 1_760_000_040_000_000_000,
        end_ns: 1_760_000_040_001_000_000,
        input_messages: vec![trajectdb::model::span::ChatMessage {
            role: "user".into(),
            content: input.into(),
            name: None,
            tool_call_id: None,
            parts: None,
            tool_calls: Vec::new(),
        }],
        ..Span::default()
    }
}

fn count_rows(db: &TrajectDb, sql: &str) -> Result<i64> {
    db.query(sql)?
        .rows
        .first()
        .and_then(|r| r.first())
        .and_then(JsonValue::as_i64)
        .ok_or_else(|| format!("no count returned by {sql}").into())
}

fn open_stateless_writer(store: &Arc<dyn ObjectStore>, prefix: &str, dir: &Path) -> Result<TrajectDb> {
    Ok(TrajectDb::open_stateless_s3(
        Arc::clone(store),
        StatelessS3Config::new(prefix, dir).with_manifest_poll_ttl_ms(0),
        None,
    )?)
}

fn open_stateless_reader(store: &Arc<dyn ObjectStore>, prefix: &str, dir: &Path) -> Result<TrajectDb> {
    let mut cfg = DbConfig::new(dir).with_read_only(true);
    cfg.stateless_s3 = Some((
        Arc::clone(store),
        StatelessS3Config::new(prefix, dir).with_manifest_poll_ttl_ms(0),
    ));
    Ok(TrajectDb::open(cfg)?)
}

/// Positive control before any erasure: both subjects are readable, including through the
/// `input_text` predicate the general delete path evaluates.
fn assert_alice_present(db: &TrajectDb, alice: &TraceId, bob: &TraceId) -> Result<()> {
    assert_eq!(count_rows(db, "SELECT count() FROM spans WHERE user_id = 'alice'")?, 1);
    assert_eq!(count_rows(db, "SELECT count() FROM spans WHERE input_text LIKE '%alice@%'")?, 1);
    assert!(!db.get_trace_spans(alice)?.is_empty());
    assert_eq!(count_rows(db, "SELECT count() FROM spans WHERE user_id = 'bob'")?, 1);
    assert!(!db.get_trace_spans(bob)?.is_empty());
    Ok(())
}

/// Bob is the control: his row and trace survive every erasure of alice's.
fn assert_alice_erased(db: &TrajectDb, alice: &TraceId, bob: &TraceId, label: &str) -> Result<()> {
    assert_eq!(
        count_rows(db, "SELECT count() FROM spans WHERE user_id = 'bob'")?,
        1,
        "{label}: bob control row"
    );
    assert!(!db.get_trace_spans(bob)?.is_empty(), "{label}: trace B control");
    assert_eq!(
        count_rows(db, "SELECT count() FROM spans WHERE user_id = 'alice'")?,
        0,
        "{label}: alice rows"
    );
    assert_eq!(
        count_rows(db, "SELECT count() FROM spans WHERE input_text LIKE '%alice@%'")?,
        0,
        "{label}: alice input text"
    );
    assert!(db.get_trace_spans(alice)?.is_empty(), "{label}: trace A");
    Ok(())
}

fn http_call(addr: &str, method: &str, path: &str) -> Result<(u16, String)> {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(addr)?;
    stream.set_read_timeout(Some(std::time::Duration::from_secs(30)))?;
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes())?;
    stream.flush()?;
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw);
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status: u16 = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body = text.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
    Ok((status, body))
}

/// The local segment cache names files `seg_<segment_id>_<digest>.tseg`.
fn cached_segment_file(dir: &Path, segment_id: u64) -> Result<bool> {
    let prefix = format!("seg_{segment_id}_");
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if name.starts_with(&prefix) && name.ends_with(".tseg") {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Count the local segment cache files (`seg_*.tseg`) at the top level of `dir`.
fn cached_segment_files(dir: &Path) -> Result<usize> {
    let mut n = 0;
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if name.starts_with("seg_") && name.ends_with(".tseg") {
            n += 1;
        }
    }
    Ok(n)
}

/// Count NVMe range files, which live at `<dir>/<h0..2>/<stem>.tcache`.
fn tcache_files(dir: &Path) -> Result<usize> {
    let mut n = 0;
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            for sub in fs::read_dir(&path)? {
                if sub?.file_name().to_string_lossy().ends_with(".tcache") {
                    n += 1;
                }
            }
        }
    }
    Ok(n)
}

#[test]
fn stateless_erasure_entry_points_remove_rows_across_reopen_and_second_reader() -> Result<()> {
    for (n, operation) in [
        "PURGE TRACE",
        "HTTP DELETE /api/v1/traces",
        "DELETE FROM spans WHERE input_text LIKE '%alice@%'",
        "ALTER TABLE spans DELETE WHERE user_id = 'alice'",
    ]
    .into_iter()
    .enumerate()
    {
        let dir = TestDir::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
        let prefix = format!("erasure-entry-{n}");
        let alice = TraceId::new_random();
        let bob = TraceId::new_random();
        let writer = open_stateless_writer(&store, &prefix, &dir.0.join("writer"))?;
        writer.ingest_spans(vec![erasure_span(alice, "alice", ALICE_EMAIL)])?;
        writer.ingest_spans(vec![erasure_span(bob, "bob", "bob@example.org")])?;
        assert_alice_present(&writer, &alice, &bob)?;

        match operation {
            "PURGE TRACE" => {
                let res = writer.query(&format!("PURGE TRACE '{}'", alice.to_hex()))?;
                assert_eq!(res.rows[0][1].as_i64(), Some(1), "{operation}: spans_purged");
            }
            "HTTP DELETE /api/v1/traces" => {
                let server =
                    trajectdb::server::http::spawn_server(writer.clone(), "127.0.0.1:0", 2)?;
                let path_a = format!("/api/v1/traces/{}", alice.to_hex());
                let path_b = format!("/api/v1/traces/{}", bob.to_hex());
                let (status, body) = http_call(&server.addr, "GET", &path_a)?;
                assert_eq!(status, 200, "GET trace A before the delete: {body}");
                let (status, body) = http_call(&server.addr, "DELETE", &path_a)?;
                assert_eq!(status, 200, "DELETE trace A: {body}");
                let res = trajectdb::codec::json::parse(&body)?;
                assert_eq!(
                    res.get("spans_purged").and_then(JsonValue::as_i64),
                    Some(1),
                    "DELETE trace A must report the purged span: {body}"
                );
                let (status, body) = http_call(&server.addr, "GET", &path_a)?;
                assert_eq!(status, 404, "GET trace A after the delete: {body}");
                let (status, body) = http_call(&server.addr, "GET", &path_b)?;
                assert_eq!(status, 200, "GET trace B control after the delete: {body}");
                drop(server);
            }
            sql => {
                let res = writer.query(sql)?;
                assert_eq!(res.rows[0][1].as_i64(), Some(1), "{sql}: affected rows");
            }
        }
        assert_alice_erased(&writer, &alice, &bob, &format!("{operation} (writer)"))?;
        drop(writer);
        let reopened = open_stateless_writer(&store, &prefix, &dir.0.join("reopened"))?;
        assert_alice_erased(&reopened, &alice, &bob, &format!("{operation} (reopened)"))?;
        let reader = open_stateless_reader(&store, &prefix, &dir.0.join("reader"))?;
        assert_alice_erased(&reader, &alice, &bob, &format!("{operation} (second reader)"))?;
    }
    Ok(())
}

#[test]
fn stateless_async_delete_user_before_flush_timer_erases_buffered_span() -> Result<()> {
    use trajectdb::storage::stateless_ingest::StatelessDurability;

    let dir = TestDir::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let prefix = "erasure-async";
    let alice = TraceId::new_random();
    let bob = TraceId::new_random();
    let mut cfg = StatelessS3Config::new(prefix, dir.0.join("writer"))
        .with_durability(StatelessDurability::Async)
        .with_manifest_poll_ttl_ms(0);
    // Keep the flush timer far away so the delete runs while both spans are still buffered.
    cfg.flush_interval_ms = 600_000;
    let writer = TrajectDb::open_stateless_s3(Arc::clone(&store), cfg, None)?;
    writer.ingest_spans(vec![
        erasure_span(alice, "alice", ALICE_EMAIL),
        erasure_span(bob, "bob", "bob@example.org"),
    ])?;
    let s3 = writer.stateless_s3().ok_or("expected stateless engine")?;
    assert!(
        s3.list_active_segments()?.is_empty(),
        "fixture: both spans must still be buffered when DELETE USER runs"
    );
    let res = writer.query("DELETE USER 'alice'")?;
    assert_eq!(
        res.rows[0][1].as_i64(),
        Some(1),
        "DELETE USER must drain the async buffer and erase the buffered span"
    );
    s3.flush()?;
    assert_alice_erased(&writer, &alice, &bob, "async writer after flush")?;
    drop(writer);
    let reopened = open_stateless_writer(&store, prefix, &dir.0.join("reopened"))?;
    assert_alice_erased(&reopened, &alice, &bob, "async (reopened)")?;
    let reader = open_stateless_reader(&store, prefix, &dir.0.join("reader"))?;
    assert_alice_erased(&reader, &alice, &bob, "async (second reader)")?;
    Ok(())
}

#[test]
fn stateless_delete_evicts_retired_segment_from_writer_disk_cache() -> Result<()> {
    let dir = TestDir::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cache_dir = dir.0.join("writer");
    let alice = TraceId::new_random();
    let bob = TraceId::new_random();
    let writer = open_stateless_writer(&store, "erasure-cache", &cache_dir)?;
    writer.ingest_spans(vec![erasure_span(alice, "alice", ALICE_EMAIL)])?;
    writer.ingest_spans(vec![erasure_span(bob, "bob", "bob@example.org")])?;
    let s3 = writer.stateless_s3().ok_or("expected stateless engine")?;
    let mut alice_seg = None;
    let mut bob_seg = None;
    for seg in s3.list_active_segments()? {
        let users: Vec<String> = s3.read_spans(&seg, None)?.into_iter().map(|sp| sp.user_id).collect();
        if users.iter().any(|u| u == "alice") {
            alice_seg = Some(seg.segment_id);
        }
        if users.iter().any(|u| u == "bob") {
            bob_seg = Some(seg.segment_id);
        }
    }
    let alice_seg = alice_seg.ok_or("alice segment")?;
    let bob_seg = bob_seg.ok_or("bob segment")?;
    assert_ne!(alice_seg, bob_seg, "fixture: alice and bob must land in separate segments");

    // Populate the local segment cache directory with both segments.
    assert_eq!(s3.reader().scan_all()?.len(), 2);
    assert!(cached_segment_file(&cache_dir, alice_seg)?, "positive control: alice segment cached");
    assert!(cached_segment_file(&cache_dir, bob_seg)?, "positive control: bob segment cached");

    let res = writer.query("DELETE USER 'alice'")?;
    assert_eq!(res.rows[0][1].as_i64(), Some(1));
    assert!(
        !cached_segment_file(&cache_dir, alice_seg)?,
        "the retired segment holding alice must leave the writer's cache dir once the delete commits"
    );
    assert!(cached_segment_file(&cache_dir, bob_seg)?, "the untouched bob segment stays cached");
    assert_eq!(s3.stats().disk_cache.entries, 1);
    Ok(())
}

#[test]
fn stateless_refresh_evicts_retired_segments_from_nvme_and_disk_caches() -> Result<()> {
    use trajectdb::storage::nvme_cache_ring::{CachingObjectStore, NvmeCacheConfig, NvmeDiskCache};

    let dir = TestDir::new();
    let backing: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let nvme = Arc::new(NvmeDiskCache::open(NvmeCacheConfig::new(dir.0.join("nvme")))?);
    let store: Arc<dyn ObjectStore> =
        Arc::new(CachingObjectStore::new(Arc::clone(&backing), Arc::clone(&nvme)));
    let disk_dir = dir.0.join("disk");
    let engine = StatelessS3ServerEngine::new(
        store,
        StatelessS3Config::new("evict-nvme", &disk_dir).with_manifest_poll_ttl_ms(0),
        None,
    )?;
    let r1 = engine.ingest_sync(vec![erasure_span(TraceId::new_random(), "alice", ALICE_EMAIL)])?;
    let r2 = engine.ingest_sync(vec![erasure_span(TraceId::new_random(), "bob", "bob@example.org")])?;
    let k1 = r1.segment_key.ok_or("segment key 1")?;
    let k2 = r2.segment_key.ok_or("segment key 2")?;
    let id1 = r1.segment_id.ok_or("segment id 1")?;
    let id2 = r2.segment_id.ok_or("segment id 2")?;

    // Warm the RAM range cache and the NVMe cache under it, then the local segment cache dir.
    for seg in engine.list_active_segments()? {
        engine.read_spans(&seg, None)?;
    }
    assert_eq!(engine.reader().scan_all()?.len(), 2);
    assert!(nvme.entry_count() > 0, "positive control: the NVMe cache holds segment ranges");
    assert!(cached_segment_file(&disk_dir, id1)? && cached_segment_file(&disk_dir, id2)?);
    let gen1 = nvme.object_generation(&k1);
    let gen2 = nvme.object_generation(&k2);

    let compacted = engine.compact_segments(2)?.ok_or("compaction must commit")?;
    assert_eq!(compacted.retired_segment_ids.len(), 2);
    engine.refresh_manifest()?;

    assert!(
        !cached_segment_file(&disk_dir, id1)? && !cached_segment_file(&disk_dir, id2)?,
        "retired segments must leave the local segment cache dir"
    );
    assert_eq!(engine.stats().disk_cache.entries, 0);
    assert!(
        nvme.object_generation(&k1) > gen1 && nvme.object_generation(&k2) > gen2,
        "retired segments must be invalidated in the NVMe cache wrapping the store"
    );
    // The generation advances even when nothing is removed, so also check the entries and the
    // range files. Only the two retired segments were read through the NVMe cache.
    assert_eq!(nvme.entry_count(), 0, "no NVMe range of a retired segment may stay tracked");
    assert_eq!(
        tcache_files(&dir.0.join("nvme"))?,
        0,
        "no NVMe range file of a retired segment may stay on disk"
    );
    // Eviction never deletes objects; grace-period orphan GC owns that.
    assert!(backing.exists(&k1)? && backing.exists(&k2)?);
    assert_eq!(engine.read_all_spans(None, None)?.len(), 2);
    Ok(())
}

#[test]
fn stateless_reopen_sweeps_segment_files_cached_by_an_earlier_process() -> Result<()> {
    let dir = TestDir::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let prefix = "erasure-cache-restart";
    let cache_dir = dir.0.join("writer");
    let alice = TraceId::new_random();
    let bob = TraceId::new_random();
    let (alice_seg, bob_seg) = {
        let writer = open_stateless_writer(&store, prefix, &cache_dir)?;
        writer.ingest_spans(vec![erasure_span(alice, "alice", ALICE_EMAIL)])?;
        writer.ingest_spans(vec![erasure_span(bob, "bob", "bob@example.org")])?;
        let s3 = writer.stateless_s3().ok_or("expected stateless engine")?;
        let (mut alice_seg, mut bob_seg) = (None, None);
        for seg in s3.list_active_segments()? {
            for sp in s3.read_spans(&seg, None)? {
                match sp.user_id.as_str() {
                    "alice" => alice_seg = Some(seg.segment_id),
                    "bob" => bob_seg = Some(seg.segment_id),
                    _ => {}
                }
            }
        }
        // Populate the local segment cache directory with both segments.
        assert_eq!(s3.reader().scan_all()?.len(), 2);
        (alice_seg.ok_or("alice segment")?, bob_seg.ok_or("bob segment")?)
    };
    assert_ne!(alice_seg, bob_seg, "fixture: alice and bob must land in separate segments");
    // The first process is gone. Its cache files are still on disk and no index tracks them.
    assert!(cached_segment_file(&cache_dir, alice_seg)?, "positive control: alice segment cached");
    assert!(cached_segment_file(&cache_dir, bob_seg)?, "positive control: bob segment cached");

    // Restart on the same cache directory and erase alice without reading through the segment
    // cache, so no fetch can re-index the leftover file.
    let reopened = open_stateless_writer(&store, prefix, &cache_dir)?;
    let res = reopened.query("DELETE USER 'alice'")?;
    assert_eq!(res.rows[0][1].as_i64(), Some(1));
    assert_alice_erased(&reopened, &alice, &bob, "after restart")?;
    assert!(
        !cached_segment_file(&cache_dir, alice_seg)?,
        "a segment cached before the restart must not keep alice's bytes in the cache dir"
    );
    let s3 = reopened.stateless_s3().ok_or("expected stateless engine")?;
    assert_eq!(
        cached_segment_files(&cache_dir)?,
        s3.stats().disk_cache.entries,
        "every segment file in the cache dir must be tracked, so a later erasure can evict it"
    );
    Ok(())
}

#[test]
fn stateless_first_install_drops_nvme_ranges_of_segments_retired_while_down() -> Result<()> {
    use trajectdb::storage::nvme_cache_ring::{CachingObjectStore, NvmeCacheConfig, NvmeDiskCache};

    let dir = TestDir::new();
    let backing: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let nvme_dir = dir.0.join("nvme");
    let cfg = |name: &str| {
        StatelessS3Config::new("evict-nvme-restart", dir.0.join(name)).with_manifest_poll_ttl_ms(0)
    };
    let (k1, k2) = {
        let nvme = Arc::new(NvmeDiskCache::open(NvmeCacheConfig::new(&nvme_dir))?);
        let store: Arc<dyn ObjectStore> =
            Arc::new(CachingObjectStore::new(Arc::clone(&backing), Arc::clone(&nvme)));
        let pod = StatelessS3ServerEngine::new(store, cfg("pod"), None)?;
        let r1 = pod.ingest_sync(vec![erasure_span(TraceId::new_random(), "alice", ALICE_EMAIL)])?;
        let r2 = pod.ingest_sync(vec![erasure_span(TraceId::new_random(), "bob", "bob@example.org")])?;
        for seg in pod.list_active_segments()? {
            pod.read_spans(&seg, None)?;
        }
        assert!(nvme.entry_count() > 0, "positive control: the NVMe cache holds segment ranges");
        (r1.segment_key.ok_or("segment key 1")?, r2.segment_key.ok_or("segment key 2")?)
    };
    // While the pod is down, another writer with no NVMe cache retires both segments.
    let other = StatelessS3ServerEngine::new(Arc::clone(&backing), cfg("other"), None)?;
    let compacted = other.compact_segments(2)?.ok_or("compaction must commit")?;
    assert_eq!(compacted.retired_segment_ids.len(), 2);
    let live_key = compacted.compacted_segment_key.ok_or("compacted segment key")?;

    // The restarted pod reloads the retired segments' ranges from its NVMe directory.
    let nvme = Arc::new(NvmeDiskCache::open(NvmeCacheConfig::new(&nvme_dir))?);
    let reloaded = nvme.entry_count();
    assert!(reloaded > 0, "positive control: NVMe entries survive the restart");
    let caching = Arc::new(CachingObjectStore::new(Arc::clone(&backing), Arc::clone(&nvme)));
    // Cache one range of the live segment; the first install must keep it.
    let head = caching.get_range(&live_key, 0, 15)?;
    assert_eq!(head.len(), 16);
    assert_eq!(nvme.entry_count(), reloaded + 1);
    let store: Arc<dyn ObjectStore> = caching;
    let pod = StatelessS3ServerEngine::new(store, cfg("pod"), None)?;
    // The first install has no previous manifest that lists the retired segments.
    pod.refresh_manifest()?;
    assert_eq!(nvme.entry_count(), 1, "only the live segment's range may stay in the NVMe cache");
    assert_eq!(tcache_files(&nvme_dir)?, 1, "retired segments' range files must leave the NVMe dir");
    // Eviction never deletes objects; grace-period orphan GC owns that.
    assert!(backing.exists(&k1)? && backing.exists(&k2)?);
    assert_eq!(pod.read_all_spans(None, None)?.len(), 2);
    Ok(())
}
