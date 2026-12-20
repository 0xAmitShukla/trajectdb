//! Live writable `object_store_primary` manifest refresh after external compaction and GC.
//!
//! Verifies that a live `--object-store-primary` shard automatically polls and remounts newer
//! committed object-store manifests so full `SELECT` and `WHERE trace_id = ...` queries continue
//! succeeding after `StatelessCompactor::compact_once` + `gc_retired_segments` delete retired
//! segments, with no restart, while preserving acked memtable rows, locally flushed unpublished
//! `.tseg` segments, and unpublished local custom-table writes.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::error::DbError;
use trajectdb::model::eval::{EvalScore, ScoreSource};
use trajectdb::model::ids::{SpanId, TraceId, now_unix_nanos};
use trajectdb::model::span::Span;
use trajectdb::storage::compactor::{ManifestCatalog, StatelessCompactor};
use trajectdb::storage::object_store::{InMemoryObjectStore, ObjectStore};

static DIR_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "trajectdb_primary_manifest_refresh_{tag}_{}_{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).expect("create temp test dir");
        Self(p)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct TogglePutFailStore {
    inner: InMemoryObjectStore,
    fail_puts: AtomicBool,
    deleted_tseg_count: AtomicU64,
}

impl TogglePutFailStore {
    fn new() -> Self {
        Self {
            inner: InMemoryObjectStore::new(),
            fail_puts: AtomicBool::new(false),
            deleted_tseg_count: AtomicU64::new(0),
        }
    }

    fn set_fail_puts(&self, fail: bool) {
        self.fail_puts.store(fail, Ordering::SeqCst);
    }

    fn deleted_tseg_count(&self) -> u64 {
        self.deleted_tseg_count.load(Ordering::Relaxed)
    }
}

impl ObjectStore for TogglePutFailStore {
    fn uri_root(&self) -> trajectdb::Result<Option<String>> {
        self.inner.uri_root()
    }
    fn put(&self, key: &str, bytes: &[u8]) -> trajectdb::Result<()> {
        if self.fail_puts.load(Ordering::SeqCst) {
            return Err(DbError::Storage("injected object-store PUT failure".into()));
        }
        self.inner.put(key, bytes)
    }
    fn put_if_none_match(&self, key: &str, bytes: &[u8]) -> trajectdb::Result<bool> {
        if self.fail_puts.load(Ordering::SeqCst) {
            return Err(DbError::Storage("injected object-store CAS failure".into()));
        }
        self.inner.put_if_none_match(key, bytes)
    }
    fn get(&self, key: &str) -> trajectdb::Result<Vec<u8>> {
        self.inner.get(key)
    }
    fn head_size(&self, key: &str) -> trajectdb::Result<Option<u64>> {
        self.inner.head_size(key)
    }
    fn last_modified_secs(&self, key: &str) -> trajectdb::Result<Option<u64>> {
        self.inner.last_modified_secs(key)
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> trajectdb::Result<Vec<u8>> {
        self.inner.get_range(key, start, end)
    }
    fn exists(&self, key: &str) -> trajectdb::Result<bool> {
        self.inner.exists(key)
    }
    fn delete(&self, key: &str) -> trajectdb::Result<()> {
        if key.ends_with(".tseg") && self.inner.exists(key).unwrap_or(false) {
            self.deleted_tseg_count.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.delete(key)
    }
    fn list(&self, prefix: &str) -> trajectdb::Result<Vec<String>> {
        self.inner.list(prefix)
    }
}

fn make_spans(batch: u64, count: u64, base_ns: u64) -> Vec<Span> {
    (0..count)
        .map(|i| {
            let tid = batch * 1_000 + i + 1;
            Span {
                trace_id: TraceId::parse_flexible(&format!("{tid:032x}")).expect("trace id"),
                span_id: SpanId::parse_flexible(&format!("{tid:016x}")).expect("span id"),
                name: format!("b{batch}-s{i}"),
                start_ns: base_ns + (batch * 100 + i) * 1_000_000,
                end_ns: base_ns + (batch * 100 + i) * 1_000_000 + 500_000,
                ..Default::default()
            }
        })
        .collect()
}

fn count_rows(db: &TrajectDb, sql: &str) -> i64 {
    let res = db.query(sql).expect("query failed");
    match res.rows.first().and_then(|row| row.first()) {
        Some(JsonValue::Int(n)) => *n,
        Some(JsonValue::Float(f)) => *f as i64,
        other => panic!("unexpected COUNT(*) cell for '{sql}': {other:?}"),
    }
}

fn trace_hex(batch: u64, idx: u64) -> String {
    format!("{:032x}", batch * 1_000 + idx + 1)
}

#[test]
fn live_object_store_primary_refreshes_after_compaction_and_gc() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let prefix = "primary-refresh/shard-0";
    let writer_dir = TempDir::new("writer");
    let comp_dir = TempDir::new("comp");
    let base_ns = now_unix_nanos().saturating_sub(10_000_000_000);

    let mut cfg = DbConfig::new(writer_dir.path()).with_manifest_poll_interval_ms(40);
    cfg.cold_store = Some(Arc::clone(&store));
    cfg.object_store_primary = true;
    cfg.object_store_prefix = prefix.to_string();
    let writer = TrajectDb::open(cfg).expect("open object_store_primary writer");

    // Publish 3 separate segments.
    for batch in 1..=3 {
        writer
            .ingest_spans(make_spans(batch, 3, base_ns))
            .expect("ingest batch");
        writer.flush().expect("flush batch");
    }
    let epoch_before_compact = writer.reader_manifest_epoch();
    assert!(epoch_before_compact >= 3);

    // Acked unflushed rows in memtable + unpublished local custom-table rows.
    writer
        .ingest_spans(make_spans(4, 2, base_ns))
        .expect("ingest unflushed memtable batch");
    writer
        .query("CREATE TABLE local_notes (id Int64, note String) ENGINE = MergeTree ORDER BY id")
        .expect("create custom table");
    writer
        .query("INSERT INTO local_notes VALUES (1, 'alpha'), (2, 'beta')")
        .expect("insert custom table rows");

    let before_full = writer
        .query("SELECT trace_id, span_id, name FROM spans")
        .expect("pre-compaction full select");
    assert_eq!(before_full.rows.len(), 11);

    // Run external compactor and immediately GC retired segments.
    let compactor = StatelessCompactor::new(
        "compactor-live-refresh",
        Arc::clone(&store),
        prefix,
        comp_dir.path(),
        None,
    )
    .expect("create compactor");
    let rep = compactor
        .compact_once(8, 100_000)
        .expect("compact published segments");
    assert!(rep.committed, "compaction must commit a new manifest");
    assert_eq!(
        rep.retired_keys.len(),
        3,
        "all 3 published segments must be retired"
    );
    let gc_deleted = compactor
        .gc_retired_segments(0)
        .expect("gc retired segments");
    assert_eq!(
        gc_deleted.len(),
        3,
        "all 3 retired segments must be deleted from object store"
    );
    for key in &rep.retired_keys {
        assert!(
            !store.exists(key).expect("check retired key deleted"),
            "retired segment '{key}' must be deleted before query verification"
        );
    }

    let target_epoch = ManifestCatalog::new(Arc::clone(&store), prefix)
        .load_latest()
        .expect("load latest manifest")
        .expect("manifest exists")
        .epoch;
    assert!(target_epoch > epoch_before_compact);

    // Wait for the live shard's background manifest tailer to remount the compacted manifest
    // without any manual refresh call or restart.
    let deadline = Instant::now() + Duration::from_secs(10);
    while writer.reader_manifest_epoch() < target_epoch && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        writer.reader_manifest_epoch() >= target_epoch,
        "live object_store_primary shard must refresh to epoch {target_epoch} (stuck at {})",
        writer.reader_manifest_epoch()
    );

    // Full SELECT and WHERE trace_id = ... must succeed with zero 404s and no lost rows.
    let after_full = writer
        .query("SELECT trace_id, span_id, name FROM spans")
        .expect("post-gc full select must succeed without restart");
    assert_eq!(
        after_full.rows.len(),
        11,
        "all published and unflushed spans must remain visible"
    );
    assert_eq!(count_rows(&writer, "SELECT COUNT(*) FROM spans"), 11);

    for (batch, idx) in [(1, 0), (2, 1), (3, 2), (4, 1)] {
        let tid = trace_hex(batch, idx);
        let q = format!("SELECT trace_id, span_id, name FROM spans WHERE trace_id = '{tid}'");
        let res = writer
            .query(&q)
            .expect("post-gc trace_id query must succeed without restart");
        assert_eq!(res.rows.len(), 1, "missing trace_id '{tid}' after gc");
    }

    assert_eq!(
        count_rows(&writer, "SELECT COUNT(*) FROM local_notes"),
        2,
        "unpublished local custom-table rows must survive remote manifest refresh"
    );

    // Subsequent flush must publish cleanly without segment-ID collision.
    writer.flush().expect("post-refresh flush");
    assert_eq!(count_rows(&writer, "SELECT COUNT(*) FROM spans"), 11);

    // Drop must promptly stop and join the background tailer thread.
    let drop_start = Instant::now();
    drop(writer);
    assert!(
        drop_start.elapsed() < Duration::from_secs(5),
        "dropping writer took too long: {:?}",
        drop_start.elapsed()
    );
}

#[test]
fn live_object_store_primary_refresh_preserves_unpublished_local_segments() {
    let inner_store = Arc::new(TogglePutFailStore::new());
    let store: Arc<dyn ObjectStore> = inner_store.clone();
    let prefix = "primary-refresh/local-hot";
    let writer_dir = TempDir::new("local-hot-writer");
    let comp_dir = TempDir::new("local-hot-comp");
    let base_ns = now_unix_nanos().saturating_sub(10_000_000_000);

    let mut cfg = DbConfig::new(writer_dir.path()).with_manifest_poll_interval_ms(40);
    cfg.cold_store = Some(Arc::clone(&store));
    cfg.object_store_primary = true;
    cfg.object_store_prefix = prefix.to_string();
    let writer = TrajectDb::open(cfg).expect("open writer");

    for batch in 1..=2 {
        writer
            .ingest_spans(make_spans(batch, 2, base_ns))
            .expect("ingest published batch");
        writer.flush().expect("flush published batch");
    }
    let epoch_before_compact = writer.reader_manifest_epoch();

    // Force a local flush whose S3 upload fails so a local unpublished `.tseg` segment
    // (`remote_key: None`) exists in the shard alongside the published remote segments.
    writer
        .ingest_spans(make_spans(3, 2, base_ns))
        .expect("ingest local-only batch");
    inner_store.set_fail_puts(true);
    let failed_flush = writer.flush();
    assert!(
        failed_flush.is_err(),
        "flush must fail when object-store PUT fails"
    );
    inner_store.set_fail_puts(false);

    let compactor = StatelessCompactor::new(
        "compactor-local-hot",
        Arc::clone(&store),
        prefix,
        comp_dir.path(),
        None,
    )
    .expect("create compactor");
    let rep = compactor
        .compact_once(8, 100_000)
        .expect("compact published segments");
    assert!(rep.committed);
    assert_eq!(rep.retired_keys.len(), 2);
    let deleted = compactor.gc_retired_segments(0).expect("gc retired");
    assert_eq!(deleted.len(), 2);

    let target_epoch = ManifestCatalog::new(Arc::clone(&store), prefix)
        .load_latest()
        .expect("load manifest")
        .expect("manifest exists")
        .epoch;
    assert!(target_epoch > epoch_before_compact);

    let deadline = Instant::now() + Duration::from_secs(10);
    while writer.reader_manifest_epoch() < target_epoch && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        writer.reader_manifest_epoch() >= target_epoch,
        "live shard must refresh compacted manifest while holding unpublished local segment"
    );

    let full = writer
        .query("SELECT trace_id, span_id, name FROM spans")
        .expect("full select after compaction + gc");
    assert_eq!(
        full.rows.len(),
        6,
        "all compacted remote rows and unpublished local segment rows must be visible"
    );
    for (batch, idx) in [(1, 0), (2, 1), (3, 0), (3, 1)] {
        let tid = trace_hex(batch, idx);
        let q = format!("SELECT trace_id, span_id, name FROM spans WHERE trace_id = '{tid}'");
        let res = writer.query(&q).expect("trace_id select after gc");
        assert_eq!(res.rows.len(), 1, "missing trace_id '{tid}'");
    }

    // Retry flush now that object store accepts PUTs; local segment must publish cleanly once.
    writer.flush().expect("publish previously failed local segment");
    assert_eq!(count_rows(&writer, "SELECT COUNT(*) FROM spans"), 6);
}

#[test]
fn writer_flush_reconciles_compactor_epoch_without_waiting_for_tailer() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let prefix = "primary-refresh/flush-overtake";
    let writer_dir = TempDir::new("overtake-writer");
    let comp_dir = TempDir::new("overtake-comp");
    let base_ns = now_unix_nanos().saturating_sub(10_000_000_000);

    // Very long poll interval so the background tailer cannot fire during this test;
    // the writer flush itself must reconcile external compaction commits.
    let mut cfg = DbConfig::new(writer_dir.path()).with_manifest_poll_interval_ms(60_000);
    cfg.cold_store = Some(Arc::clone(&store));
    cfg.object_store_primary = true;
    cfg.object_store_prefix = prefix.to_string();
    let writer = TrajectDb::open(cfg).expect("open writer");

    for batch in 1..=3 {
        writer
            .ingest_spans(make_spans(batch, 3, base_ns))
            .expect("ingest initial batch");
        writer.flush().expect("flush initial batch");
    }

    let compactor = StatelessCompactor::new(
        "compactor-overtake",
        Arc::clone(&store),
        prefix,
        comp_dir.path(),
        None,
    )
    .expect("create compactor");
    let rep1 = compactor
        .compact_once(8, 100_000)
        .expect("compact_once 1");
    assert!(rep1.committed);
    assert_eq!(rep1.retired_keys.len(), 3);

    // Writer ingests and flushes BEFORE the tailer ticks, overtaking the compactor's epoch.
    writer
        .ingest_spans(make_spans(4, 2, base_ns))
        .expect("ingest batch 4");
    writer.flush().expect("flush batch 4 overtaking compactor");

    // Immediately GC retired segments; writer must already have swapped them out.
    let deleted1 = compactor.gc_retired_segments(0).expect("gc retired 1");
    assert_eq!(deleted1.len(), 3);
    for key in &rep1.retired_keys {
        assert!(!store.exists(key).expect("check deleted key"));
    }

    let full1 = writer
        .query("SELECT span_id, trace_id, name FROM spans")
        .expect("post-gc select after flush overtake must not 404");
    assert_eq!(full1.rows.len(), 11);
    for (batch, idx) in [(1, 0), (2, 1), (3, 2), (4, 1)] {
        let tid = trace_hex(batch, idx);
        let q = format!("SELECT span_id, trace_id, name FROM spans WHERE trace_id = '{tid}'");
        let res = writer.query(&q).expect("trace_id lookup after flush overtake");
        assert_eq!(res.rows.len(), 1, "missing trace_id '{tid}'");
    }

    // Sibling path: custom-table-only flush (`needs_ct_publish = true`, no new span segments)
    // overtaking a compactor commit must also reconcile remote segments.
    writer
        .query("CREATE TABLE flush_ct (id Int64, label String) ENGINE = MergeTree ORDER BY id")
        .expect("create custom table");
    writer
        .query("INSERT INTO flush_ct VALUES (1, 'first')")
        .expect("insert ct row 1");
    writer
        .ingest_spans(make_spans(5, 2, base_ns))
        .expect("ingest batch 5");
    writer.flush().expect("flush batch 5 with custom table");

    let rep2 = compactor
        .compact_once(8, 100_000)
        .expect("compact_once 2");
    assert!(rep2.committed);
    assert!(rep2.retired_keys.len() >= 2);

    // Only modify the custom table (zero new spans) and flush so Phase 2d CAS overtakes compaction.
    writer
        .query("INSERT INTO flush_ct VALUES (2, 'second')")
        .expect("insert ct row 2");
    writer
        .flush()
        .expect("custom-table flush overtaking compactor");

    let deleted2 = compactor.gc_retired_segments(0).expect("gc retired 2");
    assert_eq!(deleted2.len(), rep2.retired_keys.len());
    for key in &rep2.retired_keys {
        assert!(!store.exists(key).expect("check deleted key round 2"));
    }

    let full2 = writer
        .query("SELECT span_id, trace_id, name FROM spans")
        .expect("post-gc select after custom-table flush overtake must not 404");
    assert_eq!(full2.rows.len(), 13);
    for (batch, idx) in [(1, 0), (4, 0), (5, 1)] {
        let tid = trace_hex(batch, idx);
        let q = format!("SELECT span_id, trace_id, name FROM spans WHERE trace_id = '{tid}'");
        let res = writer.query(&q).expect("trace_id lookup round 2");
        assert_eq!(res.rows.len(), 1, "missing trace_id '{tid}' round 2");
    }
    assert_eq!(count_rows(&writer, "SELECT COUNT(*) FROM flush_ct"), 2);
}

#[test]
fn compactor_daemon_continuous_ingest_two_grace_periods_zero_404() {
    let counted_store = Arc::new(TogglePutFailStore::new());
    let store: Arc<dyn ObjectStore> = counted_store.clone();
    let prefix = "primary-refresh/daemon-continuous";
    let writer_dir = TempDir::new("daemon-writer");
    let comp_dir = TempDir::new("daemon-comp");
    let base_ns = now_unix_nanos().saturating_sub(10_000_000_000);

    let mut cfg = DbConfig::new(writer_dir.path()).with_manifest_poll_interval_ms(80);
    cfg.cold_store = Some(Arc::clone(&store));
    cfg.object_store_primary = true;
    cfg.object_store_prefix = prefix.to_string();
    let writer = TrajectDb::open(cfg).expect("open writer");

    let compactor = Arc::new(
        StatelessCompactor::new(
            "compactor-daemon",
            Arc::clone(&store),
            prefix,
            comp_dir.path(),
            None,
        )
        .expect("create compactor"),
    );
    let grace_period = Duration::from_millis(250);
    let daemon = compactor.spawn_daemon(
        Duration::from_millis(40),
        grace_period.as_nanos() as u64,
        8,
        8,
        100_000,
    );

    let started = Instant::now();
    let min_duration = grace_period * 3;
    let max_duration = Duration::from_secs(10);
    let mut batch: u64 = 0;
    let mut expected_rows: usize = 0;

    while (started.elapsed() < min_duration || counted_store.deleted_tseg_count() < 2)
        && started.elapsed() < max_duration
    {
        batch += 1;
        writer
            .ingest_spans(make_spans(batch, 2, base_ns))
            .expect("continuous ingest");
        expected_rows += 2;
        writer.flush().expect("continuous flush");

        let full = writer
            .query("SELECT span_id, trace_id, name FROM spans")
            .expect("full select during continuous ingest and daemon gc");
        assert_eq!(
            full.rows.len(),
            expected_rows,
            "row count mismatch at batch {batch}"
        );

        // Verify both earliest and most recent traces remain point-queryable.
        for (check_batch, idx) in [(1, 0), (batch, 1)] {
            let tid = trace_hex(check_batch, idx);
            let q = format!("SELECT span_id, trace_id, name FROM spans WHERE trace_id = '{tid}'");
            let res = writer
                .query(&q)
                .expect("trace_id select during continuous ingest and daemon gc");
            assert_eq!(res.rows.len(), 1, "missing trace_id '{tid}' at batch {batch}");
        }
        std::thread::sleep(Duration::from_millis(35));
    }

    assert!(
        started.elapsed() >= grace_period * 2,
        "continuous ingest loop must span at least two grace periods"
    );
    assert!(
        counted_store.deleted_tseg_count() >= 2,
        "compactor daemon must GC retired .tseg objects during continuous ingest (deleted={})",
        counted_store.deleted_tseg_count()
    );

    daemon.join();

    // Post-daemon verification across early, middle, and final batches.
    let final_full = writer
        .query("SELECT span_id, trace_id, name FROM spans")
        .expect("final post-daemon full select");
    assert_eq!(final_full.rows.len(), expected_rows);
    for check_batch in [1, (batch / 2).max(1), batch] {
        let tid = trace_hex(check_batch, 0);
        let q = format!("SELECT span_id, trace_id, name FROM spans WHERE trace_id = '{tid}'");
        let res = writer.query(&q).expect("final post-daemon trace_id select");
        assert_eq!(res.rows.len(), 1, "missing final trace_id '{tid}'");
    }
}

#[test]
fn writable_refresh_object_store_manifest_unmounts_retired_eval_ssts_after_tailer_tick() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let prefix = "primary-refresh/writable-eval-unmount";
    let writer_dir = TempDir::new("eval-writer");
    let reader_dir = TempDir::new("eval-reader");

    let mut wcfg = DbConfig::new(writer_dir.path()).with_manifest_poll_interval_ms(500);
    wcfg.cold_store = Some(Arc::clone(&store));
    wcfg.object_store_primary = true;
    wcfg.object_store_prefix = prefix.to_string();
    let writer = TrajectDb::open(wcfg).expect("open writer");

    let now = now_unix_nanos();
    writer
        .put_score(EvalScore {
            score_id: "sc-unmount-1".to_string(),
            trace_id: TraceId::new_random(),
            span_id: None,
            name: "accuracy".to_string(),
            value_num: Some(0.95),
            value_bool: None,
            value_cat: None,
            source: ScoreSource::LlmJudge,
            evaluator_version: "v1".to_string(),
            rationale: "refresh-test".to_string(),
            experiment_id: String::new(),
            dataset_item_id: String::new(),
            created_ns: now,
            version_ns: now,
        })
        .expect("put_score");
    writer.flush().expect("flush score");

    // Open a writable primary handle with a fast background tailer poll interval so the tailer
    // advances `reader_manifest_epoch` before the explicit `refresh_object_store_manifest()` call.
    let mut rcfg = DbConfig::new(reader_dir.path()).with_manifest_poll_interval_ms(20);
    rcfg.cold_store = Some(Arc::clone(&store));
    rcfg.object_store_primary = true;
    rcfg.object_store_prefix = prefix.to_string();
    let reader = TrajectDb::open(rcfg).expect("open writable reader");
    assert_eq!(count_rows(&reader, "SELECT COUNT(*) FROM scores"), 1);

    let catalog = ManifestCatalog::new(Arc::clone(&store), prefix);
    let mut latest = catalog
        .load_latest()
        .expect("load latest")
        .expect("manifest exists");
    latest.epoch += 1;
    latest.eval_ssts.clear();
    assert!(catalog.try_commit(&latest).expect("commit cleared eval_ssts"));

    let deadline = Instant::now() + Duration::from_secs(5);
    while reader.reader_manifest_epoch() < latest.epoch && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(15));
    }
    assert!(
        reader.reader_manifest_epoch() >= latest.epoch,
        "primary tailer should advance reader_manifest_epoch"
    );

    // Explicit public refresh must still synchronize eval_ssts on writable nodes even after the
    // background tailer already mounted the epoch's columnar segments.
    reader
        .refresh_object_store_manifest()
        .expect("refresh_object_store_manifest");
    assert_eq!(
        count_rows(&reader, "SELECT COUNT(*) FROM scores"),
        0,
        "refresh_object_store_manifest must unmount retired remote eval SSTs on writable nodes"
    );
    assert!(
        !reader
            .refresh_object_store_manifest_nonblocking()
            .expect("idempotent refresh"),
        "subsequent refresh at same epoch must be a no-op"
    );
}

#[test]
fn encrypted_live_primary_refresh_handles_colliding_local_filename() {
    let inner_store = Arc::new(TogglePutFailStore::new());
    let store: Arc<dyn ObjectStore> = inner_store.clone();
    let prefix = "primary-refresh/encrypted-collision";
    let writer_dir = TempDir::new("enc-writer");
    let comp_dir = TempDir::new("enc-comp");
    let master_key = [0x5Au8; 32];
    let base_ns = now_unix_nanos().saturating_sub(10_000_000_000);

    let mut cfg = DbConfig::new(writer_dir.path()).with_manifest_poll_interval_ms(60_000);
    cfg.cold_store = Some(Arc::clone(&store));
    cfg.object_store_primary = true;
    cfg.object_store_prefix = prefix.to_string();
    cfg.encryption_key = Some(master_key);
    let writer = TrajectDb::open(cfg).expect("open encrypted writer");

    for batch in 1..=2 {
        writer
            .ingest_spans(make_spans(batch, 2, base_ns))
            .expect("ingest encrypted batch");
        writer.flush().expect("flush encrypted batch");
    }

    // Create a local unpublished encrypted segment at the same numeric segment_id the compactor
    // will allocate next.
    writer
        .ingest_spans(make_spans(3, 2, base_ns))
        .expect("ingest local encrypted batch");
    inner_store.set_fail_puts(true);
    assert!(writer.flush().is_err());
    inner_store.set_fail_puts(false);

    let compactor = StatelessCompactor::new(
        "compactor-enc",
        Arc::clone(&store),
        prefix,
        comp_dir.path(),
        Some(master_key),
    )
    .expect("create encrypted compactor");
    let rep = compactor
        .compact_once(8, 100_000)
        .expect("compact encrypted segments");
    assert!(rep.committed);
    let output_key = rep.output_key.clone().expect("compactor output_key");
    let deleted = compactor.gc_retired_segments(0).expect("gc retired");
    assert_eq!(deleted.len(), 2);

    // Pre-create a colliding file at the remote key's basename in `segments/` so
    // `remote_placeholder_path` must take its hashed fallback while preserving the `seg_<id>_`
    // prefix for AEAD segment-ID AAD inference.
    let key_base = output_key
        .rsplit('/')
        .next()
        .expect("remote output basename");
    fs::write(writer_dir.path().join("segments").join(key_base), b"occupant")
        .expect("create colliding placeholder file");

    writer
        .refresh_object_store_manifest()
        .expect("refresh encrypted manifest with placeholder collision");

    let full = writer
        .query("SELECT span_id, trace_id, name FROM spans")
        .expect("query encrypted compacted and local spans");
    assert_eq!(full.rows.len(), 6);
    for (batch, idx) in [(1, 0), (2, 1), (3, 0), (3, 1)] {
        let tid = trace_hex(batch, idx);
        let q = format!("SELECT span_id, trace_id, name FROM spans WHERE trace_id = '{tid}'");
        let res = writer.query(&q).expect("encrypted trace_id query");
        assert_eq!(res.rows.len(), 1, "missing encrypted trace_id '{tid}'");
    }
}
