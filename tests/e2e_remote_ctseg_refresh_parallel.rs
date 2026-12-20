//! Refreshing a custom-table mount after a publish opens the newly published `.ctseg` segments
//! together, as the initial mount does, so the refresh waits for the slowest new segment rather
//! than the sum of all of them.
//!
//! The store below records how many different `.ctseg` objects had a GET in flight at the same
//! time while measuring. Opening the new segments one at a time never has more than one in
//! flight; this test needs at least two. The new segments are opened on the shared worker pool,
//! whose threads may be busy with other tests' work for a while, so the store holds a `.ctseg`
//! GET until a GET of a different `.ctseg` object starts, up to a generous timeout, instead of
//! sampling for an overlap that pool load could delay. Opening one segment at a time never
//! starts that second GET, so the wait times out once and the test fails.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use trajectdb::codec::json::JsonValue;
use trajectdb::error::Result;
use trajectdb::storage::custom_tables::{CustomRow, CustomTableStore};
use trajectdb::storage::object_store::{LocalFsObjectStore, ObjectStore};
use trajectdb::{DbConfig, TrajectDb};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "tdb_ctseg_refresh_{tag}_{}_{}",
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

/// Longest time a `.ctseg` GET is held waiting for a GET of a different `.ctseg` object. Pool
/// threads busy with other tests' work free up well within it.
const OVERLAP_WAIT: Duration = Duration::from_secs(30);

/// Local object store that, while `measuring` is set, holds the first `.ctseg` GETs until a GET
/// of a different `.ctseg` object is in flight too (at most `OVERLAP_WAIT`, once), then delays
/// every `.ctseg` GET, and records the peak number of different `.ctseg` objects with a GET in
/// flight.
struct DistinctInFlightStore {
    inner: LocalFsObjectStore,
    delay: Duration,
    measuring: AtomicBool,
    in_flight: Mutex<HashMap<String, usize>>,
    another_object: Condvar,
    stopped_waiting: AtomicBool,
    peak_distinct_ctseg: AtomicUsize,
    ctseg_gets: AtomicU64,
}

impl DistinctInFlightStore {
    fn new(root: &Path, delay: Duration) -> Self {
        Self {
            inner: LocalFsObjectStore::new(root).unwrap(),
            delay,
            measuring: AtomicBool::new(false),
            in_flight: Mutex::new(HashMap::new()),
            another_object: Condvar::new(),
            stopped_waiting: AtomicBool::new(false),
            peak_distinct_ctseg: AtomicUsize::new(0),
            ctseg_gets: AtomicU64::new(0),
        }
    }

    fn start(&self) {
        self.in_flight.lock().unwrap().clear();
        self.peak_distinct_ctseg.store(0, Ordering::SeqCst);
        self.ctseg_gets.store(0, Ordering::SeqCst);
        self.stopped_waiting.store(false, Ordering::SeqCst);
        self.measuring.store(true, Ordering::SeqCst);
    }

    fn stop(&self) {
        self.measuring.store(false, Ordering::SeqCst);
    }

    fn timed<T>(&self, key: &str, f: impl FnOnce() -> T) -> T {
        if !(self.measuring.load(Ordering::SeqCst) && key.ends_with(".ctseg")) {
            return f();
        }
        self.ctseg_gets.fetch_add(1, Ordering::SeqCst);
        {
            let mut g = self.in_flight.lock().unwrap();
            *g.entry(key.to_string()).or_insert(0) += 1;
            self.peak_distinct_ctseg.fetch_max(g.len(), Ordering::SeqCst);
            self.another_object.notify_all();
            // Until two different objects have had a GET in flight together, hold this one. After
            // one timed-out wait, no GET waits again, so a one-at-a-time open fails the test once
            // instead of waiting on every GET.
            let deadline = Instant::now() + OVERLAP_WAIT;
            while self.peak_distinct_ctseg.load(Ordering::SeqCst) < 2
                && !self.stopped_waiting.load(Ordering::SeqCst)
            {
                let now = Instant::now();
                if now >= deadline {
                    self.stopped_waiting.store(true, Ordering::SeqCst);
                    self.another_object.notify_all();
                    break;
                }
                g = self.another_object.wait_timeout(g, deadline - now).unwrap().0;
            }
        }
        std::thread::sleep(self.delay);
        let out = f();
        let mut g = self.in_flight.lock().unwrap();
        if let Some(n) = g.get_mut(key) {
            *n -= 1;
            if *n == 0 {
                g.remove(key);
            }
        }
        out
    }
}

impl ObjectStore for DistinctInFlightStore {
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

fn insert_and_flush(writer: &TrajectDb, first: i64, count: i64) {
    let rows: Vec<CustomRow> = (first..first + count)
        .map(|k| {
            let mut row = BTreeMap::new();
            row.insert("k".to_string(), JsonValue::Int(k));
            row.insert("v".to_string(), JsonValue::String(format!("value-{k}")));
            row
        })
        .collect();
    writer.custom_tables().insert_rows("t", rows).unwrap();
    writer.custom_tables().flush_table("t").unwrap();
}

#[test]
fn refresh_opens_newly_published_segments_together() {
    let writer_dir = TempDir::new("writer");
    let obj_dir = TempDir::new("obj");

    let writer = {
        let mut cfg = DbConfig::new(writer_dir.path());
        cfg.enable_query_cache = false;
        TrajectDb::open(cfg).unwrap()
    };
    writer.custom_tables().set_memtable_max_rows(100_000);
    writer
        .query("CREATE TABLE t (`k` Int64, `v` String) ENGINE = MergeTree ORDER BY k")
        .unwrap();
    insert_and_flush(&writer, 0, 2_000);

    let store = Arc::new(DistinctInFlightStore::new(obj_dir.path(), Duration::from_millis(40)));
    let store_dyn: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let prefix = "refresh_parallel";
    writer
        .custom_tables()
        .publish_to_object_store(store.as_ref(), prefix, 1)
        .unwrap();
    let mounted = CustomTableStore::mount_from_object_store(Arc::clone(&store_dyn), prefix, None)
        .expect("mount epoch 1");
    assert_eq!(mounted.mounted_epoch(), 1);
    let epoch1_segments = mounted.table_disk_stats("t").unwrap().segment_count;

    // Three more flushes: the next publish adds at least two segments the mount has not opened.
    insert_and_flush(&writer, 2_000, 2_000);
    insert_and_flush(&writer, 4_000, 2_000);
    insert_and_flush(&writer, 6_000, 2_000);
    let writer_stats = writer.custom_tables().table_disk_stats("t").unwrap();
    assert!(
        writer_stats.segment_count >= epoch1_segments + 2,
        "the writer must hold at least two new segments ({} after {epoch1_segments})",
        writer_stats.segment_count
    );
    writer
        .custom_tables()
        .publish_to_object_store(store.as_ref(), prefix, 2)
        .unwrap();

    store.start();
    let epoch = mounted
        .refresh_from_object_store(Arc::clone(&store_dyn), prefix, None)
        .expect("refresh to epoch 2");
    store.stop();
    assert_eq!(epoch, 2);

    let gets = store.ctseg_gets.load(Ordering::SeqCst);
    let peak = store.peak_distinct_ctseg.load(Ordering::SeqCst);
    assert!(gets >= 2, "the refresh must read the new segments ({gets} .ctseg GETs)");
    assert!(
        peak >= 2,
        "new segments must be opened together; at most {peak} .ctseg object had a GET in flight"
    );

    // The refreshed mount holds every segment and row the writer published.
    let stats = mounted.table_disk_stats("t").unwrap();
    assert_eq!(stats.segment_count, writer_stats.segment_count);
    assert_eq!(stats.disk_rows, 8_000);
}
