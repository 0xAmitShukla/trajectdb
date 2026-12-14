//! Synthetic local ledger checks using only fresh temporary directories.
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use trajectdb::crypto::aead::{derive_key_from_secret, KeyRing};
use trajectdb::query::{executor::execute_statement, parser::parse_query};
use trajectdb::security::LocalKmsProvider;
use trajectdb::{DbConfig, Span, SpanId, TraceId, TrajectDb};

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("audit-local-{}", SpanId::new_random().to_hex())))
    }

    fn db(&self, name: &str) -> TrajectDb {
        let mut config = DbConfig::new(self.0.join(name));
        config.audit_log_path = Some(self.0.join("logs").join("events.jsonl"));
        TrajectDb::open(config).unwrap()
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn library_handles_share_one_ledger() {
    let root = Temp::new();
    let a = root.db("first");
    let b = root.db("second");
    let first = a
        .audit_logger()
        .log_event("alice", "reader", "*", "query", "one", "allow")
        .unwrap();
    let second = b
        .audit_logger()
        .log_event("bob", "reader", "*", "query", "two", "allow")
        .unwrap();
    assert_eq!(second.seq, first.seq + 1);
    assert_eq!(second.prev_hash, first.entry_hash);
    assert!(a.audit_logger().verify_chain().unwrap().valid);
    assert!(b.audit_logger().verify_chain().unwrap().valid);
}

#[test]
fn direct_operations_wait_for_the_ledger() {
    let root = Temp::new();
    let db = root.db("db");
    let trace_id = TraceId::new_random();
    db.ingest_span(Span {
        trace_id,
        span_id: SpanId::new_random(),
        user_id: "local".into(),
        name: "step".into(),
        start_ns: 1,
        end_ns: 2,
        ..Span::default()
    })
    .unwrap();
    let path = db.audit_logger().path();
    fs::create_dir(&path).unwrap();
    let sql = "CREATE TABLE ledger_check (n Int64) ENGINE = MergeTree ORDER BY n";
    let error = execute_statement(&db, parse_query(sql).unwrap(), None).unwrap_err();
    assert!(error.to_string().contains("audit"), "{error}");
    assert!(
        db.delete_user_data("local")
            .unwrap_err()
            .to_string()
            .contains("audit")
    );
    assert!(
        db.purge_trace(&trace_id)
            .unwrap_err()
            .to_string()
            .contains("audit")
    );
    assert_eq!(db.get_trace_spans(&trace_id).unwrap().len(), 1);
    fs::remove_dir(path).unwrap();
    execute_statement(&db, parse_query(sql).unwrap(), None).unwrap();
    db.delete_user_data("local").unwrap();
    assert!(db.get_trace_spans(&trace_id).unwrap().is_empty());
    let rows = db
        .audit_logger()
        .query_logs(50, Some("gdpr.delete"))
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].outcome, "success");
    assert!(db.audit_logger().verify_chain().unwrap().valid);
}

#[test]
fn named_role_change_and_actor_are_recorded() {
    let root = Temp::new();
    let db = root.db("db");
    db.query("CREATE ROLE reviewer").unwrap();
    let path = db.audit_logger().path();
    let backup = root.0.join("initial.jsonl");
    fs::rename(&path, &backup).unwrap();
    fs::create_dir(&path).unwrap();
    let err = db
        .grant_role_table_as_actor("reviewer", "spans", false, "operator")
        .unwrap_err();
    assert!(err.to_string().contains("audit"));
    assert!(
        !db.role_table_scope("reviewer")
            .unwrap()
            .unwrap()
            .1
            .contains("spans")
    );
    fs::remove_dir(&path).unwrap();
    fs::rename(backup, path).unwrap();
    db.grant_role_table_as_actor("reviewer", "spans", false, "operator")
        .unwrap();
    assert!(
        db.role_table_scope("reviewer")
            .unwrap()
            .unwrap()
            .1
            .contains("spans")
    );
    let rows = db
        .audit_logger()
        .query_logs(50, Some("rbac.change"))
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].actor, "operator");
    db.query_as_role("SELECT count() FROM spans", Some("reviewer"))
        .unwrap();
    let events = db.audit_logger().query_logs(50, Some("sql.query")).unwrap();
    assert_eq!(events.last().unwrap().actor, "reviewer");
    assert!(db.audit_logger().verify_chain().unwrap().valid);
}

#[test]
fn local_native_insert_and_ddl() {
    use trajectdb::codec::json;
    use trajectdb::server::clickhouse_tcp::{ClickHouseTcpHandler, LocalDbClickHouseHandler};
    let root = Temp::new();
    let db = root.db("db");
    let handler = LocalDbClickHouseHandler::new(db.clone());
    let principal = db.authenticate_http_bearer(None).unwrap();
    let path = db.audit_logger().path();
    let sql = "CREATE TABLE native_probe (n Int64) ENGINE = MergeTree ORDER BY n";
    let rows = || vec![json::parse(r#"{"n":1}"#).unwrap()];
    fs::create_dir(&path).unwrap();
    assert!(
        handler
            .execute_query(sql, &principal)
            .unwrap_err()
            .to_string()
            .contains("audit")
    );
    fs::remove_dir(&path).unwrap();
    handler.execute_query(sql, &principal).unwrap();
    let backup = root.0.join("initial.jsonl");
    fs::rename(&path, &backup).unwrap();
    fs::create_dir(&path).unwrap();
    let err = handler
        .execute_insert("native_probe", rows(), &principal)
        .unwrap_err();
    assert!(err.to_string().contains("audit"), "{err}");
    fs::remove_dir(&path).unwrap();
    fs::rename(backup, &path).unwrap();
    assert_eq!(
        handler
            .execute_insert("native_probe", rows(), &principal)
            .unwrap(),
        1
    );
    let result = db.query("SELECT count() FROM native_probe").unwrap();
    assert_eq!(result.rows[0][0].as_i64(), Some(1));
    let rows = db.audit_logger().query_logs(20, Some("sql.query")).unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1].actor, principal.actor);
    assert_eq!(rows[1].resource, "INSERT INTO native_probe FORMAT Native");
    assert!(db.audit_logger().verify_chain().unwrap().valid);
}

const SINK_ADMIN_KEY: &str = "audit-local-sink-admin";

/// Send one request through the HTTP router as the configured superuser key.
fn admin_request(db: &TrajectDb, method: &str, path: &str, body: &str) -> (u16, String) {
    use std::collections::HashMap;
    use trajectdb::server::http::HttpRequest;
    use trajectdb::server::routes::handle_request;
    let mut headers = HashMap::new();
    headers.insert("authorization".to_string(), format!("Bearer {SINK_ADMIN_KEY}"));
    headers.insert("content-type".to_string(), "application/json".to_string());
    let response = handle_request(
        db,
        &HttpRequest {
            method: method.into(),
            path: path.into(),
            query: String::new(),
            headers,
            body: body.as_bytes().to_vec(),
        },
    );
    (
        response.status,
        String::from_utf8_lossy(&response.body).into_owned(),
    )
}

/// Move the ledger aside and leave a directory at its path, so every append fails with an
/// I/O error for any uid, including root.
fn break_sink(db: &TrajectDb, saved: &Path) -> PathBuf {
    db.audit_logger()
        .log_event("setup", "admin", "*", "test.setup", "ledger", "allow")
        .unwrap();
    let path = db.audit_logger().path();
    fs::rename(&path, saved).unwrap();
    fs::create_dir(&path).unwrap();
    path
}

fn restore_sink(path: &Path, saved: &Path) {
    fs::remove_dir(path).unwrap();
    fs::rename(saved, path).unwrap();
}

fn assert_refused_by_sink(status: u16, reply: &str, request: &str) {
    assert!(
        !(200..300).contains(&status),
        "{request} succeeded without an audit sink: HTTP {status} {reply}"
    );
    assert!(
        reply.to_ascii_lowercase().contains("audit"),
        "{request} must be refused for the audit sink: HTTP {status} {reply}"
    );
}

fn assert_verify_endpoint_valid(db: &TrajectDb) {
    let (status, body) = admin_request(db, "GET", "/api/v1/audit/verify", "");
    assert_eq!(status, 200, "{body}");
    let report = trajectdb::codec::json::parse(&body).unwrap();
    assert_eq!(
        report.get("valid").and_then(|v| v.as_bool()),
        Some(true),
        "{body}"
    );
    assert!(report.get("checkpoint_problem").is_none(), "{body}");
}

/// HTTP CREATE TABLE, RBAC grant, KMS rotation and GDPR delete with the audit sink broken:
/// each is refused, none is visible once the sink returns, and the same requests then succeed
/// with their audit records and a valid chain.
#[test]
fn http_mutations_wait_for_the_ledger() {
    let root = Temp::new();
    let mut config = DbConfig::new(root.0.join("db"));
    config.api_keys = vec![SINK_ADMIN_KEY.into()];
    config.kms_provider = Some(Arc::new(LocalKmsProvider::from_secret(
        "audit-local-kms-master",
    )));
    config.kms_key_id = Some("audit-local-key".into());
    let db = TrajectDb::open(config).unwrap();
    db.query("CREATE ROLE sink_reviewer").unwrap();
    let trace_id = TraceId::new_random();
    db.ingest_span(Span {
        trace_id,
        span_id: SpanId::new_random(),
        user_id: "sink_subject".into(),
        name: "step".into(),
        start_ns: 1,
        end_ns: 2,
        ..Span::default()
    })
    .unwrap();
    let active_kid = || {
        db.kms_envelope_manager()
            .expect("KMS provider configured")
            .active_dek()
            .unwrap()
            .0
    };
    let has_table = || {
        db.custom_tables()
            .list_tables()
            .unwrap()
            .iter()
            .any(|t| t.name.ends_with("sink_probe"))
    };
    let granted = || {
        db.role_table_scope("sink_reviewer")
            .unwrap()
            .unwrap()
            .1
            .contains("spans")
    };
    let kid_before = active_kid();
    let requests = [
        (
            "/api/v1/query",
            r#"{"query":"CREATE TABLE sink_probe (id Int64) ENGINE = MergeTree ORDER BY id"}"#,
        ),
        (
            "/api/v1/query",
            r#"{"query":"GRANT SELECT ON spans TO sink_reviewer"}"#,
        ),
        ("/api/v1/security/kms/rotate", "{}"),
        ("/api/v1/query", r#"{"query":"DELETE USER 'sink_subject'"}"#),
    ];

    let saved = root.0.join("ledger.keep");
    let path = break_sink(&db, &saved);
    for (route, body) in requests {
        let (status, reply) = admin_request(&db, "POST", route, body);
        assert_refused_by_sink(status, &reply, &format!("POST {route} {body}"));
    }
    restore_sink(&path, &saved);

    assert!(!has_table(), "refused CREATE TABLE must not create the table");
    assert!(!granted(), "refused GRANT must not change the role");
    assert_eq!(active_kid(), kid_before, "refused rotation must keep the active kid");
    assert_eq!(
        db.get_trace_spans(&trace_id).unwrap().len(),
        1,
        "refused DELETE USER must not erase spans"
    );

    for (route, body) in requests {
        let (status, reply) = admin_request(&db, "POST", route, body);
        assert!(
            (200..300).contains(&status),
            "POST {route} {body} with a healthy sink: HTTP {status} {reply}"
        );
    }
    assert!(has_table());
    assert!(granted());
    assert_ne!(active_kid(), kid_before);
    assert!(db.get_trace_spans(&trace_id).unwrap().is_empty());

    let events = db.audit_logger().query_logs(10_000, None).unwrap();
    for (action, outcome, needle) in [
        ("sql.query", "allow", "sink_probe"),
        ("rbac.change", "success", "grant:sink_reviewer:"),
        ("kms.rotate", "success", "->"),
        ("gdpr.delete", "success", "user_id=sink_subject"),
    ] {
        assert!(
            events
                .iter()
                .any(|e| e.action == action && e.outcome == outcome && e.resource.contains(needle)),
            "missing {action}/{outcome} audit record containing '{needle}'"
        );
    }
    assert_verify_endpoint_valid(&db);
}

/// HTTP CREATE ENCRYPTION KEY with the audit sink broken: refused, no key registered once the
/// sink returns, then the same request succeeds with its audit record and a valid chain.
#[test]
fn http_named_key_creation_waits_for_the_ledger() {
    let root = Temp::new();
    let mut config = DbConfig::new(root.0.join("db"));
    config.api_keys = vec![SINK_ADMIN_KEY.into()];
    config.key_ring = Some(KeyRing::new(
        1,
        derive_key_from_secret("audit-local-named-key-master"),
    ));
    let db = TrajectDb::open(config).unwrap();
    let request = r#"{"query":"CREATE ENCRYPTION KEY 'sink_key'"}"#;
    let keys_before = db.list_named_encryption_keys().unwrap().len();

    let saved = root.0.join("ledger.keep");
    let path = break_sink(&db, &saved);
    let (status, reply) = admin_request(&db, "POST", "/api/v1/query", request);
    assert_refused_by_sink(status, &reply, request);
    restore_sink(&path, &saved);
    assert_eq!(
        db.list_named_encryption_keys().unwrap().len(),
        keys_before,
        "refused CREATE ENCRYPTION KEY must not register a key"
    );

    let (status, reply) = admin_request(&db, "POST", "/api/v1/query", request);
    assert!(
        (200..300).contains(&status),
        "{request} with a healthy sink: HTTP {status} {reply}"
    );
    assert_eq!(db.list_named_encryption_keys().unwrap().len(), keys_before + 1);
    let events = db
        .audit_logger()
        .query_logs(10_000, Some("kms.create_key"))
        .unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.outcome == "success" && e.resource.contains("key=sink_key")),
        "missing kms.create_key audit record: {events:?}"
    );
    assert_verify_endpoint_valid(&db);
}
