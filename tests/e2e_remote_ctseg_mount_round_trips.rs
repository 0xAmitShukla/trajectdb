//! Mounting a custom table from an object store: for each remote `.ctseg`, the reader fetches
//! the start of the file (header and a typical column directory) and the footer in one parallel
//! step, and opens the segment's `.ctidx` text index at the same time, so the mount waits for
//! the slowest of those requests instead of their sum.
//!
//! The store below delays every ranged GET and records how many `.ctseg` and `.ctidx` GETs ran
//! and how many were in flight at once. Before this change a one-segment mount issued four
//! sequential `.ctseg` GETs (header, directory, footer, write-seq probe) and opened the text
//! index only afterwards, so at most one GET was ever in flight.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use trajectdb::codec::json::JsonValue;
use trajectdb::error::Result;
use trajectdb::storage::custom_tables::CustomRow;
use trajectdb::storage::object_store::{LocalFsObjectStore, ObjectStore};
use trajectdb::{DbConfig, TrajectDb};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "tdb_ctseg_mount_{tag}_{}_{}",
            std::process::id(),
            TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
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

/// Local object store that, while `measuring` is set, delays every ranged GET of a `.ctseg` or
/// `.ctidx` object and records GET counts, the peak number in flight at once, and the peak
/// number of different `.ctidx` objects with a GET in flight at once.
struct SlowCountingStore {
    inner: LocalFsObjectStore,
    delay: Duration,
    measuring: AtomicBool,
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    ctseg_gets: AtomicU64,
    ctidx_gets: AtomicU64,
    ctidx_in_flight: Mutex<HashMap<String, usize>>,
    peak_distinct_ctidx: AtomicUsize,
}

impl SlowCountingStore {
    fn new(root: &Path, delay: Duration) -> Self {
        Self {
            inner: LocalFsObjectStore::new(root).unwrap(),
            delay,
            measuring: AtomicBool::new(false),
            in_flight: AtomicUsize::new(0),
            peak_in_flight: AtomicUsize::new(0),
            ctseg_gets: AtomicU64::new(0),
            ctidx_gets: AtomicU64::new(0),
            ctidx_in_flight: Mutex::new(HashMap::new()),
            peak_distinct_ctidx: AtomicUsize::new(0),
        }
    }

    fn start(&self) {
        self.in_flight.store(0, Ordering::SeqCst);
        self.peak_in_flight.store(0, Ordering::SeqCst);
        self.ctseg_gets.store(0, Ordering::SeqCst);
        self.ctidx_gets.store(0, Ordering::SeqCst);
        self.ctidx_in_flight.lock().unwrap().clear();
        self.peak_distinct_ctidx.store(0, Ordering::SeqCst);
        self.measuring.store(true, Ordering::SeqCst);
    }

    fn stop(&self) {
        self.measuring.store(false, Ordering::SeqCst);
    }

    fn timed<T>(&self, key: &str, f: impl FnOnce() -> T) -> T {
        let tracked = self.measuring.load(Ordering::SeqCst)
            && (key.ends_with(".ctseg") || key.ends_with(".ctidx"));
        if !tracked {
            return f();
        }
        let is_ctidx = key.ends_with(".ctidx");
        if is_ctidx {
            self.ctidx_gets.fetch_add(1, Ordering::SeqCst);
            let mut g = self.ctidx_in_flight.lock().unwrap();
            *g.entry(key.to_string()).or_insert(0) += 1;
            self.peak_distinct_ctidx.fetch_max(g.len(), Ordering::SeqCst);
        } else {
            self.ctseg_gets.fetch_add(1, Ordering::SeqCst);
        }
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_in_flight.fetch_max(now, Ordering::SeqCst);
        std::thread::sleep(self.delay);
        let out = f();
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        if is_ctidx {
            let mut g = self.ctidx_in_flight.lock().unwrap();
            if let Some(n) = g.get_mut(key) {
                *n -= 1;
                if *n == 0 {
                    g.remove(key);
                }
            }
        }
        out
    }
}

impl ObjectStore for SlowCountingStore {
    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        self.inner.put(key, data)
    }

    fn put_if_none_match(&self, key: &str, data: &[u8]) -> Result<bool> {
        self.inner.put_if_none_match(key, data)
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.timed(key, || self.inner.get(key))
    }

    fn head_size(&self, key: &str) -> Result<Option<u64>> {
        self.inner.head_size(key)
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Vec<u8>> {
        self.timed(key, || self.inner.get_range(key, start, end_inclusive))
    }

    fn exists(&self, key: &str) -> Result<bool> {
        self.inner.exists(key)
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix)
    }
}

fn open_reader(dir: &Path, store: &Arc<SlowCountingStore>, prefix: &str) -> TrajectDb {
    let mut cfg = DbConfig::new(dir);
    cfg.read_only = true;
    cfg.cold_store = Some(Arc::clone(store) as Arc<dyn ObjectStore>);
    cfg.object_store_prefix = prefix.to_string();
    cfg.enable_query_cache = false;
    store.start();
    let db = TrajectDb::open(cfg).expect("mount read-only reader from the object store");
    store.stop();
    db
}

#[test]
fn remote_ctseg_mount_overlaps_its_gets_and_needs_fewer_of_them() {
    let writer_dir = TempDir::new("writer");
    let obj_dir = TempDir::new("obj");
    let reader_dir = TempDir::new("reader");

    let writer = {
        let mut cfg = DbConfig::new(writer_dir.path());
        cfg.enable_query_cache = false;
        TrajectDb::open(cfg).unwrap()
    };
    writer.custom_tables().set_memtable_max_rows(100_000);
    writer
        .query(
            "CREATE TABLE logs (
                `Timestamp` DateTime64(9) CODEC(Delta(8), ZSTD(1)),
                `ServiceName` LowCardinality(String) CODEC(ZSTD(1)),
                `Body` String CODEC(ZSTD(1)),
                INDEX text_idx(Body) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(Body))
            ) ENGINE = MergeTree ORDER BY (ServiceName, Timestamp)",
        )
        .unwrap();
    // One segment, large enough that its start and its footer are separate ranged GETs.
    let mut rows: Vec<CustomRow> = Vec::new();
    let mut expected_errors = 0i64;
    let mut h = 0x9E37_79B9_7F4A_7C15u64;
    for r in 0..40_000u64 {
        h = h.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let is_error = r.is_multiple_of(17);
        let mut body = format!("svc=api seq={r} payload={h:016x}");
        if is_error {
            body.push_str(" error upstream timeout");
            expected_errors += 1;
        }
        let mut row = BTreeMap::new();
        row.insert(
            "Timestamp".into(),
            JsonValue::String(format!("2025-09-23 00:{:02}:{:02}.000000000", (r / 60) % 60, r % 60)),
        );
        row.insert("ServiceName".into(), JsonValue::String("api".into()));
        row.insert("Body".into(), JsonValue::String(body));
        rows.push(row);
    }
    writer.custom_tables().insert_rows("logs", rows).unwrap();
    writer.custom_tables().flush_table("logs").unwrap();
    assert_eq!(writer.custom_tables().table_disk_stats("logs").unwrap().segment_count, 1);

    let store = Arc::new(SlowCountingStore::new(obj_dir.path(), Duration::from_millis(40)));
    let prefix = "mount_round_trips";
    writer
        .custom_tables()
        .publish_to_object_store(store.as_ref(), prefix, 1)
        .unwrap();
    let ctseg_len: u64 = store
        .list(prefix)
        .unwrap()
        .iter()
        .filter(|k| k.ends_with(".ctseg"))
        .map(|k| store.head_size(k).unwrap().unwrap_or(0))
        .sum();
    assert!(
        ctseg_len > 128 * 1024,
        "the segment must be large enough that its start and footer are separate GETs ({ctseg_len} B)"
    );

    let db = open_reader(reader_dir.path(), &store, prefix);
    let ctseg_gets = store.ctseg_gets.load(Ordering::SeqCst);
    let ctidx_gets = store.ctidx_gets.load(Ordering::SeqCst);
    let peak = store.peak_in_flight.load(Ordering::SeqCst);
    assert!(ctidx_gets >= 1, "the mount must open the .ctidx text index");
    assert!(
        (1..=3).contains(&ctseg_gets),
        "one .ctseg mount needs at most 3 GETs (start + footer, then the write-seq probe only \
         when it lies past the prefetched start); got {ctseg_gets}"
    );
    assert!(
        peak >= 2,
        "the .ctseg start, its footer and the .ctidx open must overlap; peak in flight was {peak}"
    );

    // The mounted table answers from the text index exactly as before.
    let res = db
        .query("SELECT count() FROM logs WHERE hasToken(Body, 'error')")
        .unwrap();
    assert_eq!(res.rows[0][0].as_i64(), Some(expected_errors));
    let res = db.query("SELECT count() FROM logs").unwrap();
    assert_eq!(res.rows[0][0].as_i64(), Some(40_000));
}

#[test]
fn remote_ctseg_with_a_directory_past_the_prefetched_start_still_mounts() {
    let writer_dir = TempDir::new("wide_writer");
    let obj_dir = TempDir::new("wide_obj");
    let reader_dir = TempDir::new("wide_reader");

    let writer = {
        let mut cfg = DbConfig::new(writer_dir.path());
        cfg.enable_query_cache = false;
        TrajectDb::open(cfg).unwrap()
    };
    // 400 columns give a column directory larger than the bytes read with the footer, so the
    // reader takes the extra directory GET.
    const COLS: usize = 400;
    let cols: Vec<String> = (0..COLS).map(|i| format!("`c{i}` Int64")).collect();
    writer
        .query(&format!(
            "CREATE TABLE wide ({}) ENGINE = MergeTree ORDER BY c0",
            cols.join(", ")
        ))
        .unwrap();
    let mut rows: Vec<CustomRow> = Vec::new();
    for r in 0..50i64 {
        let mut row = BTreeMap::new();
        for i in 0..COLS {
            row.insert(format!("c{i}"), JsonValue::Int(r * 1_000 + i as i64));
        }
        rows.push(row);
    }
    writer.custom_tables().insert_rows("wide", rows).unwrap();
    writer.custom_tables().flush_table("wide").unwrap();

    let store = Arc::new(SlowCountingStore::new(obj_dir.path(), Duration::from_millis(1)));
    let prefix = "mount_wide_directory";
    writer
        .custom_tables()
        .publish_to_object_store(store.as_ref(), prefix, 1)
        .unwrap();

    let db = open_reader(reader_dir.path(), &store, prefix);
    let last = COLS - 1;
    let res = db
        .query(&format!("SELECT count(), max(c{last}), min(c0) FROM wide"))
        .unwrap();
    assert_eq!(res.rows[0][0].as_i64(), Some(50));
    assert_eq!(res.rows[0][1].as_i64(), Some(49 * 1_000 + last as i64));
    assert_eq!(res.rows[0][2].as_i64(), Some(0));
}

/// A segment with more text indexes than the mount opens on threads of its own (at most 8 per
/// segment): no more than 8 different `.ctidx` objects are fetched at once, the others open on
/// the mounting thread afterwards, and every index is mounted and answers its queries. Without
/// the bound, all 10 `.ctidx` objects would be fetched at once, one thread each.
#[test]
fn remote_ctseg_with_more_text_indexes_than_open_threads_mounts_every_index() {
    const WORDS: [&str; 10] = [
        "ant", "bee", "cat", "dog", "eel", "fox", "gnu", "hen", "ibis", "jay",
    ];
    const ROWS: u64 = 2_000;
    let writer_dir = TempDir::new("many_idx_writer");
    let obj_dir = TempDir::new("many_idx_obj");
    let reader_dir = TempDir::new("many_idx_reader");

    let writer = {
        let mut cfg = DbConfig::new(writer_dir.path());
        cfg.enable_query_cache = false;
        TrajectDb::open(cfg).unwrap()
    };
    writer.custom_tables().set_memtable_max_rows(100_000);
    let cols: Vec<String> = (0..WORDS.len()).map(|i| format!("`b{i}` String")).collect();
    let indexes: Vec<String> = (0..WORDS.len())
        .map(|i| format!("INDEX idx_b{i}(b{i}) TYPE text(tokenizer = 'splitByNonAlpha')"))
        .collect();
    writer
        .query(&format!(
            "CREATE TABLE many_idx (`k` Int64, {}, {}) ENGINE = MergeTree ORDER BY k",
            cols.join(", "),
            indexes.join(", ")
        ))
        .unwrap();
    // Column b{i} holds WORDS[i] in every (i + 2)-th row.
    let mut rows: Vec<CustomRow> = Vec::new();
    for r in 0..ROWS {
        let mut row = BTreeMap::new();
        row.insert("k".to_string(), JsonValue::Int(r as i64));
        for (i, word) in WORDS.iter().enumerate() {
            let tag = if r.is_multiple_of(i as u64 + 2) {
                *word
            } else {
                "plain"
            };
            row.insert(format!("b{i}"), JsonValue::String(format!("row {r} {tag}")));
        }
        rows.push(row);
    }
    writer.custom_tables().insert_rows("many_idx", rows).unwrap();
    writer.custom_tables().flush_table("many_idx").unwrap();
    assert_eq!(writer.custom_tables().table_disk_stats("many_idx").unwrap().segment_count, 1);

    let store = Arc::new(SlowCountingStore::new(obj_dir.path(), Duration::from_millis(40)));
    let prefix = "mount_many_text_indexes";
    writer
        .custom_tables()
        .publish_to_object_store(store.as_ref(), prefix, 1)
        .unwrap();
    let published = store
        .list(prefix)
        .unwrap()
        .iter()
        .filter(|k| k.ends_with(".ctidx"))
        .count();
    assert_eq!(published, WORDS.len(), "one .ctidx per text-indexed column");

    let db = open_reader(reader_dir.path(), &store, prefix);
    let ctidx_gets = store.ctidx_gets.load(Ordering::SeqCst);
    assert!(
        ctidx_gets >= WORDS.len() as u64,
        "the mount must open all {} .ctidx objects; it made {ctidx_gets} .ctidx GETs",
        WORDS.len()
    );
    let peak_ctidx = store.peak_distinct_ctidx.load(Ordering::SeqCst);
    assert!(
        (2..=8).contains(&peak_ctidx),
        "the mount must fetch .ctidx objects together but at most 8 at once; \
         {peak_ctidx} different .ctidx objects had a GET in flight at once"
    );
    for (i, word) in WORDS.iter().enumerate() {
        let expected = ROWS.div_ceil(i as u64 + 2) as i64;
        let res = db
            .query(&format!("SELECT count() FROM many_idx WHERE hasToken(b{i}, '{word}')"))
            .unwrap();
        assert_eq!(res.rows[0][0].as_i64(), Some(expected), "column b{i}");
    }
}
