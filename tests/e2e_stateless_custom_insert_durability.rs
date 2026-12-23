//! Stateless S3 mode: a custom-table insert through a direct route (the engine insert API
//! that CDC and bulk loads use, the idempotent insert API, and ClickHouse HTTP JSONEachRow)
//! is acknowledged only after the catalog bundle that holds its rows is published, even when
//! no view reads the table. A retry with the same operation id publishes again before it is
//! acknowledged, so a first attempt whose publish failed is never acknowledged by its retry
//! while the rows are still missing from the object store. The ClickHouse HTTP
//! `Idempotency-Key` header and the PostgreSQL CDC batch key act as the operation id, so such
//! a retry stores the rows once.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use trajectdb::TrajectDb;
use trajectdb::codec::json::JsonValue;
use trajectdb::model::ids::SpanId;
use trajectdb::storage::object_store::{InMemoryObjectStore, ObjectStore};
use trajectdb::storage::stateless_ingest::StatelessS3Config;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const TABLE: &str = "direct_rows";
const CREATE_TABLE: &str =
    "CREATE TABLE direct_rows (id Int64, note String) ENGINE = MergeTree ORDER BY id";

struct TestDir(PathBuf);

impl TestDir {
    fn new(label: &str) -> Self {
        Self(std::env::temp_dir().join(format!("{label}_{}", SpanId::new_random().to_hex())))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Fails the next catalog bundle publish once armed.
struct FailBundleOnce {
    inner: InMemoryObjectStore,
    armed: AtomicBool,
}

impl ObjectStore for FailBundleOnce {
    fn uri_root(&self) -> trajectdb::Result<Option<String>> {
        self.inner.uri_root()
    }
    fn put(&self, key: &str, bytes: &[u8]) -> trajectdb::Result<()> {
        if key.ends_with("/catalog_bundle.json") && self.armed.swap(false, Ordering::SeqCst) {
            return Err(trajectdb::DbError::Storage("catalog write fault".into()));
        }
        self.inner.put(key, bytes)
    }
    fn put_if_none_match(&self, key: &str, bytes: &[u8]) -> trajectdb::Result<bool> {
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
        self.inner.delete(key)
    }
    fn list(&self, prefix: &str) -> trajectdb::Result<Vec<String>> {
        self.inner.list(prefix)
    }
}

fn open_node(store: &Arc<dyn ObjectStore>, prefix: &str, dir: &Path) -> Result<TrajectDb> {
    Ok(TrajectDb::open_stateless_s3(
        Arc::clone(store),
        StatelessS3Config::new(prefix, dir).with_manifest_poll_ttl_ms(0),
        None,
    )?)
}

fn rows(ids: std::ops::Range<i64>) -> Vec<BTreeMap<String, JsonValue>> {
    ids.map(|id| {
        BTreeMap::from([
            ("id".to_string(), JsonValue::Int(id)),
            ("note".to_string(), JsonValue::String(format!("row-{id}"))),
        ])
    })
    .collect()
}

/// A ClickHouse HTTP `INSERT ... FORMAT JSONEachRow` body for `ids`.
fn json_each_row(ids: std::ops::Range<i64>) -> String {
    use std::fmt::Write as _;
    let mut body = format!("INSERT INTO {TABLE} FORMAT JSONEachRow\n");
    for id in ids {
        writeln!(body, "{{\"id\":{id},\"note\":\"row-{id}\"}}").expect("write to a String");
    }
    body
}

fn http_post(addr: &str, body: &str) -> Result<(u16, String)> {
    http_post_with_key(addr, body, None)
}

/// [`http_post`] with an optional `Idempotency-Key` header.
fn http_post_with_key(addr: &str, body: &str, key: Option<&str>) -> Result<(u16, String)> {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(addr)?;
    stream.set_read_timeout(Some(std::time::Duration::from_secs(30)))?;
    let key_header = key
        .map(|k| format!("Idempotency-Key: {k}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "POST / HTTP/1.1\r\nHost: {addr}\r\n{key_header}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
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
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    Ok((status, body))
}

fn count(db: &TrajectDb, filter: &str) -> Result<i64> {
    let sql = format!("SELECT count() FROM {TABLE}{filter}");
    db.query(&sql)?
        .rows
        .first()
        .and_then(|r| r.first())
        .and_then(JsonValue::as_i64)
        .ok_or_else(|| format!("no count returned by {sql}").into())
}

// No view reads the table, so only a per-insert publish can carry these rows. A replacement
// node opened on the same prefix with an empty disk, after the first node is dropped with no
// FLUSH, holds every acknowledged row from each engine API exactly once.
#[test]
fn stateless_engine_api_custom_inserts_survive_node_replacement_without_flush() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let prefix = "direct-insert-api";
    let first = TestDir::new("stateless_direct_insert_api_first");
    {
        let db = open_node(&store, prefix, &first.0)?;
        db.query(CREATE_TABLE)?;
        // The engine insert API, as the PostgreSQL CDC sink and bulk loads call it.
        assert_eq!(db.insert_custom_rows(TABLE, rows(0..3))?, 3);
        // The idempotent insert API.
        assert_eq!(
            db.insert_custom_rows_idempotent(TABLE, rows(3..5), Some("batch-a"))?,
            (2, false)
        );
        assert_eq!(count(&db, "")?, 5);
        // Dropped with no FLUSH, as when a pod is replaced.
    }
    let next = TestDir::new("stateless_direct_insert_api_next");
    let db = open_node(&store, prefix, &next.0)?;
    assert_eq!(count(&db, " WHERE id < 3")?, 3, "engine insert API rows");
    assert_eq!(
        count(&db, " WHERE id >= 3 AND id < 5")?,
        2,
        "idempotent insert API rows"
    );
    assert_eq!(count(&db, "")?, 5);
    Ok(())
}

// The same for ClickHouse HTTP `INSERT ... FORMAT JSONEachRow`, which takes the row-by-row
// route in stateless mode.
#[test]
fn stateless_clickhouse_http_custom_inserts_survive_node_replacement_without_flush() -> Result<()>
{
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let prefix = "direct-insert-http";
    let first = TestDir::new("stateless_direct_insert_http_first");
    {
        let db = open_node(&store, prefix, &first.0)?;
        db.query(CREATE_TABLE)?;
        let server = trajectdb::server::http::spawn_server(db.clone(), "127.0.0.1:0", 2)?;
        let (status, body) = http_post(&server.addr, &json_each_row(0..4))?;
        drop(server);
        assert_eq!(status, 200, "ClickHouse HTTP JSONEachRow insert: {body}");
        assert_eq!(count(&db, "")?, 4);
        // Dropped with no FLUSH, as when a pod is replaced.
    }
    let next = TestDir::new("stateless_direct_insert_http_next");
    let db = open_node(&store, prefix, &next.0)?;
    assert_eq!(count(&db, "")?, 4);
    Ok(())
}

// The first attempt writes its rows on this node but cannot publish them, so it is not
// acknowledged. The client's retry with the same operation id is a replay here, and it still
// publishes before it is acknowledged, so a replacement node holds the rows exactly once and
// treats a further retry as a replay. Over ClickHouse HTTP the same failure is a server error,
// never an acknowledgement or a client error.
#[test]
fn stateless_custom_insert_retry_with_the_same_op_id_publishes_before_acknowledging() -> Result<()>
{
    let store = Arc::new(FailBundleOnce {
        inner: InMemoryObjectStore::new(),
        armed: AtomicBool::new(false),
    });
    let shared: Arc<dyn ObjectStore> = store.clone();
    let prefix = "direct-insert-retry";
    let first = TestDir::new("stateless_direct_insert_retry_first");
    {
        let db = open_node(&shared, prefix, &first.0)?;
        db.query(CREATE_TABLE)?;
        store.armed.store(true, Ordering::SeqCst);
        assert!(
            db.insert_custom_rows_idempotent(TABLE, rows(0..4), Some("batch-1"))
                .is_err(),
            "an insert whose rows were not published must not be acknowledged"
        );
        assert!(
            !store.armed.load(Ordering::SeqCst),
            "the insert must publish the catalog bundle"
        );
        assert_eq!(
            db.insert_custom_rows_idempotent(TABLE, rows(0..4), Some("batch-1"))?,
            (4, true)
        );
        assert_eq!(count(&db, "")?, 4);

        store.armed.store(true, Ordering::SeqCst);
        let server = trajectdb::server::http::spawn_server(db.clone(), "127.0.0.1:0", 2)?;
        let (status, body) = http_post(&server.addr, &json_each_row(10..12))?;
        drop(server);
        assert!(
            status >= 500,
            "a failed publish must be a server error, got {status}: {body}"
        );
        // Dropped with no FLUSH, as when a pod is replaced.
    }
    // Rows 10 and 11 were never acknowledged, so only the acknowledged rows are checked.
    let next = TestDir::new("stateless_direct_insert_retry_next");
    let db = open_node(&shared, prefix, &next.0)?;
    assert_eq!(
        count(&db, " WHERE id < 4")?,
        4,
        "the acknowledged rows, exactly once"
    );
    assert_eq!(
        db.insert_custom_rows_idempotent(TABLE, rows(0..4), Some("batch-1"))?,
        (4, true)
    );
    assert_eq!(count(&db, " WHERE id < 4")?, 4);
    Ok(())
}

// A failed publish leaves the rows written on the first node only. A ClickHouse HTTP retry
// with the same `Idempotency-Key`, and a PostgreSQL CDC replay of the same batch key through
// the local sink, are each applied once, so neither this node nor a replacement node holds
// the rows twice.
#[test]
fn stateless_retries_with_the_same_idempotency_key_store_the_rows_once() -> Result<()> {
    use trajectdb::streaming::pg_cdc::{LocalTrajectDbSink, PgCdcSink};
    let store = Arc::new(FailBundleOnce {
        inner: InMemoryObjectStore::new(),
        armed: AtomicBool::new(false),
    });
    let shared: Arc<dyn ObjectStore> = store.clone();
    let prefix = "direct-insert-idempotency-key";
    let first = TestDir::new("stateless_direct_insert_key_first");
    {
        let db = open_node(&shared, prefix, &first.0)?;
        db.query(CREATE_TABLE)?;
        let server = trajectdb::server::http::spawn_server(db.clone(), "127.0.0.1:0", 2)?;
        let load = json_each_row(0..3);
        store.armed.store(true, Ordering::SeqCst);
        let (status, body) = http_post_with_key(&server.addr, &load, Some("load-1"))?;
        assert!(
            status >= 500,
            "a failed publish must be a server error, got {status}: {body}"
        );
        assert!(
            !store.armed.load(Ordering::SeqCst),
            "the insert must publish the catalog bundle"
        );
        let (status, body) = http_post_with_key(&server.addr, &load, Some("load-1"))?;
        drop(server);
        assert_eq!(status, 200, "the retry is acknowledged: {body}");
        assert_eq!(count(&db, "")?, 3, "the HTTP retry stored the rows once");

        let sink = LocalTrajectDbSink::new(Arc::new(db.clone()));
        store.armed.store(true, Ordering::SeqCst);
        assert!(
            sink.insert_rows(TABLE, rows(10..12), "cdc-batch-1").is_err(),
            "a CDC batch that no published bundle holds must not be acknowledged"
        );
        assert_eq!(sink.insert_rows(TABLE, rows(10..12), "cdc-batch-1")?, 2);
        assert_eq!(count(&db, "")?, 5, "the CDC replay stored its batch once");
        // Dropped with no FLUSH, as when a pod is replaced.
    }
    let next = TestDir::new("stateless_direct_insert_key_next");
    let db = open_node(&shared, prefix, &next.0)?;
    assert_eq!(count(&db, "")?, 5);
    Ok(())
}
