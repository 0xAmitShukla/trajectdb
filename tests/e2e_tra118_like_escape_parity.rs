//! E2E verification for TRA-118:
//! `LIKE` / `ILIKE` / `NOT LIKE` / `NOT ILIKE` with `ESCAPE '<c>'` across:
//! - Custom MergeTree table (flushed)
//! - Flushed spans `name` (vectorized columnar path with trigram/FST)
//! - Flushed spans `attributes->'k'`
//! - Cluster coordinator `FROM (SELECT name FROM spans)` derived-table path vs single node.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use trajectdb::cluster::coordinator::spawn_coordinator;
use trajectdb::cluster::sharding::ConsistentHashRing;
use trajectdb::codec::json::{self, JsonValue};
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::Span;
use trajectdb::server::http::{HttpServerConfig, spawn_server_with_config};

static COUNTER: AtomicU64 = AtomicU64::new(1);

struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(prefix: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_tra118_{prefix}_{}_{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

fn query_strings(db: &TrajectDb, sql: &str) -> Vec<String> {
    let mut out: Vec<String> = db
        .query(sql)
        .unwrap_or_else(|e| panic!("SQL `{sql}` failed: {e}"))
        .rows
        .into_iter()
        .map(|r| r[0].as_str().unwrap().to_string())
        .collect();
    out.sort();
    out
}

fn post_coord_query(addr: &str, sql: &str) -> Vec<String> {
    let mut obj = std::collections::BTreeMap::new();
    obj.insert("sql".into(), JsonValue::String(sql.into()));
    let body = JsonValue::Object(obj).to_canonical_string();
    let req = format!(
        "POST /api/v1/query HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
    s.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let body_part = resp.split("\r\n\r\n").nth(1).unwrap_or("");
    let jv = json::parse(body_part)
        .unwrap_or_else(|e| panic!("invalid JSON from coord for `{sql}`: {e} ({resp})"));
    let mut out: Vec<String> = jv
        .get("rows")
        .and_then(|v| v.as_array())
        .unwrap_or_else(|| panic!("missing rows for `{sql}`: {body_part}"))
        .iter()
        .map(|r| {
            r.as_object()
                .and_then(|m| m.values().next())
                .or_else(|| r.as_array().and_then(|a| a.first()))
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string()
        })
        .collect();
    out.sort();
    out
}

#[test]
fn tra118_like_escape_and_coordinator_single_node_parity() {
    let g = DirGuard(temp_dir("parity"));
    let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();

    // Fixture rows: `100%`, `100\x`, `a_b`, `axb`
    let fixtures = ["100%", r"100\x", "a_b", "axb"];

    // 1. Custom MergeTree table (flushed)
    db.query("CREATE TABLE t (s String) ENGINE = MergeTree ORDER BY s")
        .unwrap();
    for val in &fixtures {
        let escaped = val.replace('\'', "''");
        db.query(&format!("INSERT INTO t VALUES ('{escaped}')"))
            .unwrap();
    }
    db.custom_tables().flush_table("t").unwrap();

    // 2. Flushed spans `name` (vectorized columnar + trigram/FST) and `attributes->'k'`
    for (i, val) in fixtures.iter().enumerate() {
        let mut sp = Span {
            trace_id: TraceId::new_random(),
            span_id: SpanId::new_random(),
            name: (*val).into(),
            start_ns: 1_700_000_000_000_000_000 + (i as u64) * 1_000_000,
            end_ns: 1_700_000_000_001_000_000 + (i as u64) * 1_000_000,
            ..Default::default()
        };
        sp.attributes
            .insert("k".into(), JsonValue::String((*val).into()));
        db.ingest_span(sp).unwrap();
    }
    db.flush().unwrap();

    // Verify ESCAPE '#' across custom table, spans.name, and spans attributes->'k'
    for (label, sel_prefix, col_expr) in [
        ("custom_table", "SELECT s FROM t WHERE", "s"),
        ("spans.name", "SELECT name FROM spans WHERE", "name"),
        (
            "spans.attrs",
            "SELECT attributes->'k' FROM spans WHERE",
            "attributes->'k'",
        ),
    ] {
        assert_eq!(
            query_strings(&db, &format!("{sel_prefix} {col_expr} LIKE 'a#_b' ESCAPE '#'")),
            vec!["a_b"],
            "{label}: LIKE 'a#_b' ESCAPE '#'"
        );
        assert_eq!(
            query_strings(&db, &format!("{sel_prefix} {col_expr} LIKE '100#%' ESCAPE '#'")),
            vec!["100%"],
            "{label}: LIKE '100#%' ESCAPE '#'"
        );
        assert_eq!(
            query_strings(&db, &format!("{sel_prefix} {col_expr} ILIKE 'A#_B' ESCAPE '#'")),
            vec!["a_b"],
            "{label}: ILIKE 'A#_B' ESCAPE '#'"
        );
        assert_eq!(
            query_strings(&db, &format!("{sel_prefix} {col_expr} NOT LIKE 'a#_b' ESCAPE '#'")),
            vec!["100%", r"100\x", "axb"],
            "{label}: NOT LIKE 'a#_b' ESCAPE '#'"
        );
        assert_eq!(
            query_strings(&db, &format!("{sel_prefix} {col_expr} NOT ILIKE 'A#_B' ESCAPE '#'")),
            vec!["100%", r"100\x", "axb"],
            "{label}: NOT ILIKE 'A#_B' ESCAPE '#'"
        );
        // Standard SQL literal backslash: `LIKE '100\%'` matches `100\x` (literal `\` + `%` wildcard)
        assert_eq!(
            query_strings(&db, &format!("{sel_prefix} {col_expr} LIKE '100\\%'")),
            vec![r"100\x"],
            "{label}: Standard SQL LIKE '100\\%' keeps literal backslash"
        );
        // Explicit `ESCAPE '\'` matches literal `%`
        assert_eq!(
            query_strings(&db, &format!("{sel_prefix} {col_expr} LIKE '100\\%' ESCAPE '\\'")),
            vec!["100%"],
            "{label}: LIKE '100\\%' ESCAPE '\\' matches literal 100%"
        );
    }

    // Multi-character ESCAPE must fail closed
    assert!(
        db.query("SELECT s FROM t WHERE s LIKE 'a##_b' ESCAPE '##'").is_err(),
        "multi-char ESCAPE must return an error"
    );

    // 3. Coordinator `FROM (SELECT name FROM spans)` path MUST agree with single-node!
    let shard_srv =
        spawn_server_with_config(db.clone(), HttpServerConfig::new("127.0.0.1:0")).unwrap();
    let coord_port = free_port();
    let coord_addr = format!("127.0.0.1:{coord_port}");
    let mut ring = ConsistentHashRing::new(64);
    ring.add_shard(0, vec![format!("http://{}", shard_srv.addr)]);
    let coord = spawn_coordinator(ring, &coord_addr).unwrap();

    for (q_direct, q_derived, expected) in [
        (
            "SELECT name FROM spans WHERE name LIKE '100\\%'",
            "SELECT name FROM (SELECT name FROM spans) WHERE name LIKE '100\\%'",
            vec![r"100\x"],
        ),
        (
            "SELECT name FROM spans WHERE name LIKE 'a#_b' ESCAPE '#'",
            "SELECT name FROM (SELECT name FROM spans) WHERE name LIKE 'a#_b' ESCAPE '#'",
            vec!["a_b"],
        ),
        (
            "SELECT name FROM spans WHERE name LIKE '100#%' ESCAPE '#'",
            "SELECT name FROM (SELECT name FROM spans) WHERE name LIKE '100#%' ESCAPE '#'",
            vec!["100%"],
        ),
        (
            "SELECT name FROM spans WHERE name NOT LIKE 'a#_b' ESCAPE '#'",
            "SELECT name FROM (SELECT name FROM spans) WHERE name NOT LIKE 'a#_b' ESCAPE '#'",
            vec!["100%", r"100\x", "axb"],
        ),
        (
            "SELECT name FROM spans WHERE name ILIKE 'A#_B' ESCAPE '#'",
            "SELECT name FROM (SELECT name FROM spans) WHERE name ILIKE 'A#_B' ESCAPE '#'",
            vec!["a_b"],
        ),
    ] {
        let single = query_strings(&db, q_direct);
        let coord_derived = post_coord_query(&coord_addr, q_derived);
        assert_eq!(single, expected, "single-node mismatch for `{q_direct}`");
        assert_eq!(
            coord_derived, single,
            "coordinator derived-table path disagreed with single-node for `{q_derived}`"
        );
    }

    drop(coord);
    shard_srv.stop();
}
