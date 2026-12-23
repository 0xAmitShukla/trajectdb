//! Stateless S3 custom-table inserts are acknowledged only once a published catalog bundle
//! holds their rows. An upload that keeps the previous bundle, as an ordinary catalog sync
//! does when it cannot read a local view file, fails the insert instead of acknowledging rows
//! that no published bundle holds.
use super::*;
use crate::storage::object_store::InMemoryObjectStore;
use crate::storage::stateless_ingest::StatelessS3Config;
use std::sync::mpsc;
use std::time::Duration;

const TABLE: &str = "kept_rows";

/// Records the name of every stateless state object PUT, and can hold the next catalog bundle
/// PUT until it is released.
struct RecordingStore {
    inner: InMemoryObjectStore,
    state_puts: Mutex<Vec<String>>,
    /// Once set, the next bundle PUT reports that it started and waits to be released.
    hold_bundle: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

impl RecordingStore {
    fn new() -> Self {
        Self {
            inner: InMemoryObjectStore::new(),
            state_puts: Mutex::new(Vec::new()),
            hold_bundle: Mutex::new(None),
        }
    }

    fn take_state_puts(&self) -> Vec<String> {
        std::mem::take(&mut *self.state_puts.lock().unwrap())
    }
}

impl ObjectStore for RecordingStore {
    fn uri_root(&self) -> Result<Option<String>> {
        self.inner.uri_root()
    }
    fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        if let Some((_, name)) = key.split_once("stateless_state/") {
            self.state_puts.lock().unwrap().push(name.to_string());
        }
        if key.ends_with("/catalog_bundle.json") {
            let hold = self.hold_bundle.lock().unwrap().take();
            if let Some((started, release)) = hold {
                started.send(()).unwrap();
                release.recv_timeout(Duration::from_secs(30)).unwrap();
            }
        }
        self.inner.put(key, bytes)
    }
    fn put_if_none_match(&self, key: &str, bytes: &[u8]) -> Result<bool> {
        self.inner.put_if_none_match(key, bytes)
    }
    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.inner.get(key)
    }
    fn head_size(&self, key: &str) -> Result<Option<u64>> {
        self.inner.head_size(key)
    }
    fn last_modified_secs(&self, key: &str) -> Result<Option<u64>> {
        self.inner.last_modified_secs(key)
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, start, end)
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

fn create_table(db: &TrajectDb) {
    db.query(&format!(
        "CREATE TABLE {TABLE} (id Int64) ENGINE = MergeTree ORDER BY id"
    ))
    .unwrap();
}

struct Directory(PathBuf);

impl Directory {
    fn new(tag: &str) -> Self {
        Self(std::env::temp_dir().join(format!(
            "tdb_stateless_custom_insert_{tag}_{}",
            SpanId::new_random().to_hex()
        )))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(store: &Arc<dyn ObjectStore>, dir: &Directory) -> TrajectDb {
    TrajectDb::open_stateless_s3(
        Arc::clone(store),
        StatelessS3Config::new("custom-insert", &dir.0).with_manifest_poll_ttl_ms(0),
        None,
    )
    .unwrap()
}

fn rows(ids: std::ops::Range<i64>) -> Vec<crate::storage::custom_tables::CustomRow> {
    ids.map(|id| BTreeMap::from([("id".to_string(), JsonValue::Int(id))]))
        .collect()
}

fn count(db: &TrajectDb) -> i64 {
    let res = db.query(&format!("SELECT count() FROM {TABLE}")).unwrap();
    res.rows[0][0].as_i64().unwrap()
}

#[test]
fn stateless_insert_is_refused_when_the_upload_keeps_the_previous_bundle() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let first = Directory::new("first");
    {
        let db = open(&store, &first);
        db.query(&format!(
            "CREATE TABLE {TABLE} (id Int64) ENGINE = MergeTree ORDER BY id"
        ))
        .unwrap();
        // A view file that exists but cannot be read, so the sync keeps the previous bundle.
        let unreadable = STATELESS_VIEW_FILES
            .iter()
            .map(|rel| db.storage_root.join(rel))
            .find(|path| !path.exists())
            .expect("a catalog view file this node has not written");
        std::fs::create_dir_all(&unreadable).unwrap();
        let err = db
            .insert_custom_rows_idempotent(TABLE, rows(0..3), Some("op-kept"))
            .expect_err("rows that no published bundle holds must not be acknowledged");
        assert!(err.to_string().contains("not published"), "{err}");
        std::fs::remove_dir(&unreadable).unwrap();
        // The retry is a replay on this node, and it publishes before it is acknowledged.
        assert_eq!(
            db.insert_custom_rows_idempotent(TABLE, rows(0..3), Some("op-kept"))
                .unwrap(),
            (3, true)
        );
        // Dropped with no FLUSH, as when a pod is replaced.
    }
    let next = Directory::new("next");
    let db = open(&store, &next);
    assert_eq!(count(&db), 3);
}

// An insert into a table that no view reads uploads the catalog bundle once and no other state
// object, through the engine API and through SQL `INSERT ... VALUES`, whose insert already
// published, so the catalog sync after the statement is skipped. Other statements still sync.
#[test]
fn stateless_custom_insert_uploads_the_catalog_bundle_once() {
    let recording = Arc::new(RecordingStore::new());
    let store: Arc<dyn ObjectStore> = recording.clone();
    let dir = Directory::new("put_count");
    let db = open(&store, &dir);
    create_table(&db);
    recording.take_state_puts();
    assert_eq!(db.insert_custom_rows(TABLE, rows(0..3)).unwrap(), 3);
    assert_eq!(recording.take_state_puts(), ["catalog_bundle.json"]);
    db.query(&format!("INSERT INTO {TABLE} VALUES (3), (4)")).unwrap();
    assert_eq!(recording.take_state_puts(), ["catalog_bundle.json"]);
    assert_eq!(count(&db), 5);
    db.query(&format!("TRUNCATE TABLE {TABLE}")).unwrap();
    assert!(
        recording
            .take_state_puts()
            .iter()
            .any(|name| name == "catalog_bundle.json")
    );
}

// The insert releases its table's source gate before it uploads, so a cut on the table, as
// `CREATE MATERIALIZED VIEW ... POPULATE` takes, does not wait for the upload.
#[test]
fn stateless_custom_insert_uploads_without_holding_the_source_gate() {
    let recording = Arc::new(RecordingStore::new());
    let store: Arc<dyn ObjectStore> = recording.clone();
    let dir = Directory::new("source_gate");
    let db = open(&store, &dir);
    create_table(&db);
    let (started_tx, started) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    *recording.hold_bundle.lock().unwrap() = Some((started_tx, release_rx));
    let writer = db.clone();
    let insert = std::thread::spawn(move || writer.insert_custom_rows(TABLE, rows(0..2)));
    started
        .recv_timeout(Duration::from_secs(30))
        .expect("the insert started its upload");
    let ctx = crate::query::executor::QueryExecutionContext::new(Some(2_000), 1 << 20, None);
    let cut = db
        .mv_catalog
        .source_cut(&MvSourceTable::Custom(TABLE.into()), &ctx);
    assert!(cut.is_ok(), "the cut waited for the upload to finish");
    drop(cut);
    release.send(()).unwrap();
    assert_eq!(insert.join().unwrap().unwrap(), 2);
}

// Another insert flushes the table while a publish walks the catalog files: the walk has
// listed the table directory but not read its files, and the flush writes a segment, a new
// manifest and a reset WAL. The publish takes a new snapshot instead of publishing a bundle
// read across the flush, so a replacement node opens and holds every acknowledged row.
#[test]
fn stateless_insert_publish_takes_a_new_snapshot_after_a_table_flush_during_the_walk() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let first = Directory::new("flush_race_first");
    {
        let db = open(&store, &first);
        create_table(&db);
        // A first segment, so the table directory holds files when the walk lists it.
        assert_eq!(db.insert_custom_rows(TABLE, rows(0..2)).unwrap(), 2);
        db.custom_tables().flush_table(TABLE).unwrap();
        let flushed = Arc::new(AtomicBool::new(false));
        let (flusher, done) = (db.clone(), Arc::clone(&flushed));
        // Runs on this thread, inside the publish, so it writes through the table store and
        // not through the engine insert path, which would wait for this publish.
        let flush: Box<dyn FnOnce()> = Box::new(move || {
            let tables = flusher.custom_tables();
            tables.insert_rows(TABLE, rows(100..102)).unwrap();
            tables.flush_table(TABLE).unwrap();
            done.store(true, Ordering::SeqCst);
        });
        STATELESS_CATALOG_WALK_LISTED
            .with(|hook| *hook.borrow_mut() = Some((format!("custom_tables/{TABLE}"), flush)));
        STATELESS_CATALOG_SNAPSHOTS.with(|taken| taken.set(0));
        assert_eq!(db.insert_custom_rows(TABLE, rows(2..4)).unwrap(), 2);
        assert!(
            flushed.load(Ordering::SeqCst),
            "the walk listed the table directory"
        );
        assert!(
            STATELESS_CATALOG_SNAPSHOTS.with(|taken| taken.get()) >= 2,
            "the publish took a new snapshot after the flush"
        );
        // Dropped with no FLUSH, as when a pod is replaced.
    }
    let next = Directory::new("flush_race_next");
    let db = open(&store, &next);
    let acknowledged = db
        .query(&format!("SELECT count() FROM {TABLE} WHERE id < 100"))
        .unwrap();
    assert_eq!(acknowledged.rows[0][0].as_i64(), Some(4));
}
