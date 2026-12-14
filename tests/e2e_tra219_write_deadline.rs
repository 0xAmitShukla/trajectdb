use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};
use trajectdb::server::http::spawn_server;

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "trajectdb_tra219_{tag}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).expect("create temp dir");
        Self(p)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn make_span(tid: TraceId, sid: u64, user_id: &str) -> Span {
    Span {
        trace_id: tid,
        span_id: SpanId::from_hex(&format!("{sid:016x}")).unwrap(),
        name: format!("op-{sid}"),
        kind: SpanKind::Llm,
        user_id: user_id.to_string(),
        status: SpanStatus::Ok,
        ..Span::default()
    }
}

fn http_post_json(addr: &str, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect http");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).unwrap();
    let status = resp
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body_out = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, body_out)
}

fn scalar_i64(db: &TrajectDb, sql: &str) -> i64 {
    let res = db.query(sql).expect("scalar query");
    match res.rows.first().and_then(|r| r.first()) {
        Some(JsonValue::Int(i)) => *i,
        Some(JsonValue::Float(f)) => *f as i64,
        other => panic!("expected int from `{sql}`, got {other:?}"),
    }
}

#[test]
fn test_tra219_committed_writes_never_return_timeout_error_or_double_apply() {
    let dir = TempDirGuard::new("engine");
    let tid_purge = TraceId::from_hex("0102030405060708090a0b0c0d0e0f10").unwrap();
    let tid_other = TraceId::from_hex("1112131415161718191a1b1c1d1e1f20").unwrap();

    // Seed spans and custom table with no timeout
    {
        let mut cfg = DbConfig::new(dir.path());
        cfg.max_query_ms = None;
        let db = TrajectDb::open(cfg).unwrap();
        for batch in 0..4u64 {
            let mut spans = Vec::new();
            for i in 0..25u64 {
                let sid = batch * 100 + i + 1;
                spans.push(make_span(tid_other, sid, "u-123"));
                spans.push(make_span(tid_purge, sid + 1000, "u-purge"));
                spans.push(make_span(tid_other, sid + 2000, "u-456"));
            }
            db.ingest_spans(spans).unwrap();
            db.flush().unwrap();
        }
        db.query("CREATE TABLE counters (id Int64, n Int64) ENGINE = MergeTree ORDER BY id")
            .unwrap();
        let vals: Vec<String> = (1..=300).map(|i| format!("({i}, 10)")).collect();
        db.query(&format!("INSERT INTO counters VALUES {}", vals.join(",")))
            .unwrap();
    }

    // Reopen with tiny 1ms budget so every write takes longer than max_query_ms
    let mut cfg = DbConfig::new(dir.path());
    cfg.max_query_ms = Some(1);
    let db = TrajectDb::open(cfg).unwrap();

    // Helper: unlimited reader DB? We can just check counts using a fresh unlimited handle after closing,
    // or check with a read-only / generous config. Even simpler: test each mutation and verify consistency.
    let del_user_res = db.query("DELETE USER 'u-123'");
    let purge_res = db.query(&format!("PURGE TRACE '{}'", tid_purge.to_hex()));
    let del_spans_res = db.query("DELETE FROM spans WHERE user_id = 'u-456'");
    let upd_res = db.query("UPDATE counters SET n = n + 1");

    // Retry check: if UPDATE returned Err, retry once (simulating client retry)
    let upd_retried = if upd_res.is_err() {
        Some(db.query("UPDATE counters SET n = n + 1"))
    } else {
        None
    };

    drop(db);

    // Reopen with unlimited budget to inspect ground truth
    let mut check_cfg = DbConfig::new(dir.path());
    check_cfg.max_query_ms = None;
    let check_db = TrajectDb::open(check_cfg).unwrap();

    let u123_left = scalar_i64(&check_db, "SELECT COUNT(*) FROM spans WHERE user_id = 'u-123'");
    match &del_user_res {
        Ok(_) => assert_eq!(u123_left, 0, "DELETE USER returned Ok but rows remain"),
        Err(e) => assert_eq!(
            u123_left, 100,
            "DELETE USER returned Err({e}) AFTER committing erasure!"
        ),
    }

    let purge_left = scalar_i64(
        &check_db,
        &format!(
            "SELECT COUNT(*) FROM spans WHERE trace_id = '{}'",
            tid_purge.to_hex()
        ),
    );
    match &purge_res {
        Ok(_) => assert_eq!(purge_left, 0, "PURGE TRACE returned Ok but trace remains"),
        Err(e) => assert_eq!(
            purge_left, 100,
            "PURGE TRACE returned Err({e}) AFTER committing purge!"
        ),
    }

    let u456_left = scalar_i64(&check_db, "SELECT COUNT(*) FROM spans WHERE user_id = 'u-456'");
    match &del_spans_res {
        Ok(_) => assert_eq!(u456_left, 0, "DELETE FROM spans returned Ok but rows remain"),
        Err(e) => assert_eq!(
            u456_left, 100,
            "DELETE FROM spans returned Err({e}) AFTER committing delete!"
        ),
    }

    let sum_n = scalar_i64(&check_db, "SELECT SUM(n) FROM counters");
    let expected_sum_if_applied = 300 * 11;
    let expected_sum_if_untouched = 300 * 10;
    match (&upd_res, &upd_retried) {
        (Ok(_), None) => assert_eq!(sum_n, expected_sum_if_applied),
        (Err(_), Some(Ok(_))) => assert_eq!(
            sum_n, expected_sum_if_applied,
            "retry after Err double-applied UPDATE! sum_n={sum_n}"
        ),
        (Err(_), Some(Err(_))) => assert_eq!(
            sum_n, expected_sum_if_untouched,
            "UPDATE returned Err twice yet mutated counters! sum_n={sum_n}"
        ),
        _ => unreachable!(),
    }

    // Positive control: a SELECT that exceeds max_query_ms still returns an error
    drop(check_db);
    let mut sel_cfg = DbConfig::new(dir.path());
    sel_cfg.max_query_ms = Some(1);
    let sel_db = TrajectDb::open(sel_cfg).unwrap();
    let sel_err = sel_db
        .query("SELECT a.id, b.id FROM counters a CROSS JOIN counters b")
        .expect_err("slow SELECT must still enforce max_query_ms");
    assert!(
        sel_err.to_string().contains("max_query_ms"),
        "expected max_query_ms error on slow SELECT, got: {sel_err}"
    );
}

#[test]
fn test_tra219_http_query_and_audit_outcome_consistency() {
    let dir = TempDirGuard::new("http");
    let tid = TraceId::from_hex("2122232425262728292a2b2c2d2e2f30").unwrap();
    {
        let mut cfg = DbConfig::new(dir.path());
        cfg.max_query_ms = None;
        let db = TrajectDb::open(cfg).unwrap();
        for batch in 0..3u64 {
            let spans: Vec<Span> = (0..30u64)
                .map(|i| make_span(tid, batch * 100 + i + 1, "u-http"))
                .collect();
            db.ingest_spans(spans).unwrap();
            db.flush().unwrap();
        }
    }

    let mut cfg = DbConfig::new(dir.path());
    cfg.max_query_ms = Some(1);
    let db = TrajectDb::open(cfg).unwrap();
    let srv = spawn_server(db.clone(), "127.0.0.1:0", 2).unwrap();
    let addr = srv.addr.to_string();

    let (status, body) = http_post_json(
        &addr,
        "/api/v1/query",
        r#"{"query":"DELETE USER 'u-http'"}"#,
    );

    // Also run a syntax-error query to ensure non-permission errors are NOT audited as "deny"
    let (bad_status, _) = http_post_json(
        &addr,
        "/api/v1/query",
        r#"{"query":"SELECT FROM WHERE"}"#,
    );
    assert_eq!(bad_status, 400);

    let sql_logs = db.audit_logger().query_logs(50, Some("sql.query")).unwrap();
    let gdpr_logs = db
        .audit_logger()
        .query_logs(50, Some("gdpr.delete"))
        .unwrap();

    // Never a gdpr.delete "success" paired with a sql.query "deny"
    let del_sql_log = sql_logs
        .iter()
        .find(|e| e.resource.contains("DELETE USER"))
        .expect("sql.query audit entry for DELETE USER");
    if status == 200 {
        assert_eq!(del_sql_log.outcome, "allow", "200 DELETE USER must be audited allow");
    } else {
        assert_ne!(
            del_sql_log.outcome, "deny",
            "non-permission error must not be audited as deny (status={status}, body={body})"
        );
        assert!(
            gdpr_logs.iter().all(|e| e.outcome != "success"),
            "HTTP {status} DELETE USER must not have committed gdpr.delete success!"
        );
    }

    let syntax_log = sql_logs
        .iter()
        .find(|e| {
            e.resource.contains("SELECT FROM WHERE")
                || e.resource == "[UNPARSEABLE SQL REDACTED]"
        })
        .expect("sql.query audit entry for syntax error");
    assert_eq!(
        syntax_log.outcome, "error",
        "syntax error must be audited as error, not deny"
    );

    drop(srv);
}
