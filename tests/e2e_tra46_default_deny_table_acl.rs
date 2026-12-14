//! Standalone `TRA-46` regression & fail-before/pass-after test suite.
//!
//! Intentionally uses ONLY public APIs present on the pre-fix baseline (no `allows_table`,
//! `from_json_with_origin`, or `RoleOrigin`) so this file compiles and runs verbatim on
//! the pre-fix baseline (failing on grant-less `r1` reading `spans`, `SHOW ROLES` printing `"*"`,
//! HTTP 200 instead of 403, and unsupported SQL `REVOKE`) and passes after the fix.

use std::collections::{BTreeMap, HashSet};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::eval::{EvalScore, ScoreSource};
use trajectdb::model::ids::{now_unix_nanos, SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};
use trajectdb::security::{RlsPolicy, RoleDef};
use trajectdb::server::http::{spawn_server_with_config, HttpServerConfig};

static SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "trajectdb_tra46_{label}_{}_{}_{}",
            std::process::id(),
            seq,
            nanos
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[allow(clippy::too_many_arguments)]
fn make_span(
    trace_id: TraceId,
    project_id: &str,
    user_id: &str,
    name: &str,
    secret_tag: &str,
    output_text: &str,
    status: SpanStatus,
    status_message: &str,
) -> Span {
    let mut attributes = BTreeMap::new();
    attributes.insert(
        "project_id".to_string(),
        trajectdb::codec::json::JsonValue::String(project_id.to_string()),
    );
    attributes.insert(
        "secret_tag".to_string(),
        trajectdb::codec::json::JsonValue::String(secret_tag.to_string()),
    );
    Span {
        trace_id,
        span_id: SpanId::new_random(),
        parent_span_id: None,
        name: name.to_string(),
        kind: SpanKind::Llm,
        status,
        status_message: status_message.to_string(),
        start_ns: 1_700_000_000_000_000_000,
        end_ns: 1_700_000_000_100_000_000,
        model: format!("model-{project_id}"),
        provider: "openai".to_string(),
        input_tokens: 10,
        output_tokens: 20,
        cost_usd: 0.001,
        input_messages: vec![trajectdb::model::span::ChatMessage::new("user", output_text)],
        output_text: output_text.to_string(),
        attributes,
        user_id: user_id.to_string(),
        session_id: format!("sess-{project_id}"),
        ..Span::default()
    }
}

fn raw_http_request(addr: &str, raw_req: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect to http server");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(raw_req.as_bytes()).unwrap();
    stream.flush().unwrap();
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw);
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((text.as_str(), ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    (status, body.to_string())
}

#[test]
fn test_tra46_grantless_role_default_deny_sql_revoke_and_403() {
    let dir = TempDir::new("default_deny");
    let mut cfg = DbConfig::new(&dir.0);
    cfg.api_keys = vec!["k_admin_tra46".into()];
    let db = TrajectDb::open(cfg).unwrap();

    let tid = TraceId::new_random();
    db.ingest_spans(vec![make_span(
        tid,
        "proj_a",
        "u1",
        "tra46_span",
        "tag_a",
        "hello alpha",
        SpanStatus::Ok,
        "",
    )])
    .unwrap();
    db.ingest_scores_as_role(vec![EvalScore {
        score_id: "sc_tra46_1".into(),
        trace_id: tid,
        span_id: None,
        name: "quality".into(),
        value_num: Some(0.95),
        value_bool: Some(true),
        value_cat: Some("pass".into()),
        rationale: "ok".into(),
        source: ScoreSource::LlmJudge,
        evaluator_version: "v1".into(),
        experiment_id: String::new(),
        dataset_item_id: String::new(),
        created_ns: now_unix_nanos(),
        version_ns: now_unix_nanos(),
    }], None)
    .unwrap();

    // 1. Grant-less SQL CREATE ROLE starts with zero tables granted (fail-closed!).
    db.query("CREATE ROLE r1 API_KEY 'k1'").unwrap();
    let err_spans = db
        .query_as_role("SELECT * FROM spans LIMIT 1", Some("r1"))
        .expect_err("grant-less role r1 MUST NOT read spans");
    assert!(
        err_spans
            .to_string()
            .to_ascii_lowercase()
            .contains("permission denied"),
        "expected 'permission denied' on spans, got: {err_spans}"
    );
    let err_scores = db
        .query_as_role("SELECT * FROM scores LIMIT 1", Some("r1"))
        .expect_err("grant-less role r1 MUST NOT read scores");
    assert!(
        err_scores
            .to_string()
            .to_ascii_lowercase()
            .contains("permission denied"),
        "expected 'permission denied' on scores, got: {err_scores}"
    );

    // SHOW ROLES must print "" (not "*") for grant-less role r1.
    let roles_res = db.query("SHOW ROLES").unwrap();
    let r1_row = roles_res
        .rows
        .iter()
        .find(|r| r[0].as_str() == Some("r1"))
        .expect("SHOW ROLES must list r1");
    assert_eq!(
        r1_row[3].as_str(),
        Some(""),
        "SHOW ROLES must print empty tables for grant-less r1, got: {:?}",
        r1_row[3]
    );

    // HTTP POST /api/v1/query with Bearer k1 MUST return HTTP 403 Forbidden (not 200 or 400).
    let srv = spawn_server_with_config(db.clone(), HttpServerConfig::new("127.0.0.1:0")).unwrap();
    let addr = srv.addr.clone();
    let post_query = |bearer: &str, sql: &str| -> (u16, String) {
        let body = format!(r#"{{"query":"{sql}"}}"#);
        let req = format!(
            "POST /api/v1/query HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {bearer}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        raw_http_request(&addr, &req)
    };
    let (st_r1, body_r1) = post_query("k1", "SELECT * FROM spans LIMIT 1");
    assert_eq!(
        st_r1, 403,
        "HTTP /api/v1/query for grant-less r1 must return 403, got {st_r1}: {body_r1}"
    );

    // 2. Positive control: admin reads both spans and scores with HTTP 200.
    let (st_adm, body_adm) = post_query("k_admin_tra46", "SELECT COUNT(*) FROM spans");
    assert_eq!(st_adm, 200, "admin control query must return 200: {body_adm}");

    // 3. Explicit single-table grant + revoke_role_table last table returns to zero access.
    db.query("CREATE ROLE r2 API_KEY 'k2'").unwrap();
    db.query("GRANT SELECT ON spans TO r2").unwrap();
    assert_eq!(
        db.query_as_role("SELECT * FROM spans LIMIT 1", Some("r2"))
            .unwrap()
            .rows
            .len(),
        1
    );
    let err_r2_scores = db
        .query_as_role("SELECT * FROM scores LIMIT 1", Some("r2"))
        .expect_err("r2 with only spans granted must be denied scores");
    assert!(err_r2_scores
        .to_string()
        .to_ascii_lowercase()
        .contains("permission denied"));
    db.revoke_role_table("r2", "spans", false).unwrap();
    assert!(db
        .query_as_role("SELECT * FROM spans LIMIT 1", Some("r2"))
        .is_err());
    assert!(db
        .query_as_role("SELECT * FROM scores LIMIT 1", Some("r2"))
        .is_err());

    // 4. Explicit wildcard GRANT SELECT ON * enables access; SQL REVOKE clears it again.
    db.query("GRANT SELECT ON * TO r1").unwrap();
    let (st_r1_star, body_r1_star) = post_query("k1", "SELECT * FROM spans LIMIT 1");
    assert_eq!(
        st_r1_star, 200,
        "after GRANT SELECT ON * TO r1, HTTP /api/v1/query must return 200, got {st_r1_star}: {body_r1_star}"
    );
    let err_non_su_revoke = db
        .query_as_role("REVOKE SELECT ON * FROM r1", Some("r1"))
        .expect_err("non-superuser must not be permitted to execute SQL REVOKE");
    assert!(err_non_su_revoke
        .to_string()
        .to_ascii_lowercase()
        .contains("permission denied"));
    db.query("REVOKE SELECT ON * FROM r1").unwrap();
    let (st_r1_revoked, body_r1_revoked) = post_query("k1", "SELECT * FROM spans LIMIT 1");
    assert_eq!(
        st_r1_revoked, 403,
        "after SQL REVOKE SELECT ON * FROM r1, HTTP /api/v1/query must return 403, got {st_r1_revoked}: {body_r1_revoked}"
    );
}

#[test]
fn test_tra46_can_admin_non_superuser_rls_and_table_acl_isolation() {
    let dir = TempDir::new("can_admin_rls");
    let mut cfg = DbConfig::new(&dir.0);
    cfg.api_keys = vec!["k_su_tra46".into()];
    let db = TrajectDb::open(cfg).unwrap();

    let tid_a = TraceId::new_random();
    let tid_b = TraceId::new_random();
    db.ingest_spans(vec![
        make_span(
            tid_a,
            "proj_a",
            "user_a",
            "alpha_span",
            "secret_tag_alpha",
            "contact alice_alpha@proj-a.example ssn 123-45-6789",
            SpanStatus::Error,
            "alpha failure reason",
        ),
        make_span(
            tid_b,
            "proj_b",
            "user_b",
            "beta_span",
            "secret_tag_beta",
            "contact bob_beta@proj-b.example ssn 987-65-4321",
            SpanStatus::Error,
            "beta failure reason",
        ),
    ])
    .unwrap();
    db.ingest_scores_as_role(vec![EvalScore {
        score_id: "sc_b_1".into(),
        trace_id: tid_b,
        span_id: None,
        name: "beta_eval".into(),
        value_num: Some(0.5),
        value_bool: Some(false),
        value_cat: None,
        rationale: "beta".into(),
        source: ScoreSource::LlmJudge,
        evaluator_version: "v1".into(),
        experiment_id: String::new(),
        dataset_item_id: String::new(),
        created_ns: now_unix_nanos(),
        version_ns: now_unix_nanos(),
    }], None)
    .unwrap();

    // Non-superuser can_admin role with wildcard tables + RLS policy project_id = 'proj_a'
    db.create_role(RoleDef {
        role_name: "tenant_a_ops".into(),
        is_superuser: false,
        can_write: true,
        can_admin: true,
        allowed_tables: HashSet::from(["*".into()]),
        api_key: Some("k_ops_a".into()),
        created_ns: now_unix_nanos(),
    })
    .unwrap();
    db.create_policy(RlsPolicy {
        policy_name: "pol_ops_a".into(),
        table_name: "*".into(),
        role_name: "tenant_a_ops".into(),
        filter_column: "project_id".into(),
        filter_value: "proj_a".into(),
        created_ns: now_unix_nanos(),
    })
    .unwrap();

    // Non-superuser can_admin role limited strictly to {spans} (must NOT bypass table ACL!)
    db.create_role(RoleDef {
        role_name: "ops_spans_only".into(),
        is_superuser: false,
        can_write: true,
        can_admin: true,
        allowed_tables: HashSet::from(["spans".into()]),
        api_key: Some("k_ops_spans".into()),
        created_ns: now_unix_nanos(),
    })
    .unwrap();

    let srv = spawn_server_with_config(db.clone(), HttpServerConfig::new("127.0.0.1:0")).unwrap();
    let addr = srv.addr.clone();

    // 1. /api/v1/attributes/values must return proj_a's tag and hide proj_b's tag!
    let req_attr = format!(
        "GET /api/v1/attributes/values?key=secret_tag HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer k_ops_a\r\nConnection: close\r\n\r\n"
    );
    let (st_attr, body_attr) = raw_http_request(&addr, &req_attr);
    assert_eq!(st_attr, 200, "/api/v1/attributes/values failed: {body_attr}");
    assert!(
        body_attr.contains("secret_tag_alpha"),
        "expected proj_a attribute value in {body_attr}"
    );
    assert!(
        !body_attr.contains("secret_tag_beta"),
        "RLS LEAK: can_admin role saw proj_b attribute value in /api/v1/attributes/values: {body_attr}"
    );

    // 2. /api/v1/cluster and /api/v1/failures/cluster must return proj_a and hide proj_b!
    let cl_body = r#"{"entity":"spans","k":4}"#;
    let req_cl = format!(
        "POST /api/v1/cluster HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer k_ops_a\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{cl_body}",
        cl_body.len()
    );
    let (st_cl, body_cl) = raw_http_request(&addr, &req_cl);
    assert_eq!(st_cl, 200, "/api/v1/cluster failed: {body_cl}");
    assert!(
        body_cl.contains(&tid_a.to_hex()) || body_cl.contains("alpha_span") || body_cl.contains("alpha failure"),
        "expected proj_a span presence in /api/v1/cluster response: {body_cl}"
    );
    assert!(
        !body_cl.contains(&tid_b.to_hex())
            && !body_cl.contains("beta_span")
            && !body_cl.contains("beta failure reason"),
        "RLS LEAK: can_admin role saw proj_b in /api/v1/cluster: {body_cl}"
    );

    let fcl_body = r#"{"k":4}"#;
    let req_fcl = format!(
        "POST /api/v1/failures/cluster HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer k_ops_a\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{fcl_body}",
        fcl_body.len()
    );
    let (st_fcl, body_fcl) = raw_http_request(&addr, &req_fcl);
    assert_eq!(st_fcl, 200, "/api/v1/failures/cluster failed: {body_fcl}");
    assert!(
        body_fcl.contains("alpha") || body_fcl.contains(&tid_a.to_hex()) || body_fcl.contains("\"total_failures\":1"),
        "expected proj_a failure cluster presence in /api/v1/failures/cluster: {body_fcl}"
    );
    assert!(
        !body_fcl.contains(&tid_b.to_hex())
            && !body_fcl.contains("beta_span")
            && !body_fcl.contains("beta failure reason"),
        "RLS LEAK: can_admin role saw proj_b in /api/v1/failures/cluster: {body_fcl}"
    );

    // 3. SCAN MERKLE_PII must include proj_a specifically and hide proj_b!
    let pii_res = db
        .query_as_role("SCAN MERKLE_PII", Some("tenant_a_ops"))
        .unwrap();
    let pii_dump = format!("{:?}", pii_res.rows);
    assert!(
        pii_dump.contains(&tid_a.to_hex()) || pii_dump.contains("alice_alpha") || pii_dump.contains("proj-a.example"),
        "expected specific proj_a PII hit in SCAN MERKLE_PII, got: {pii_dump}"
    );
    assert!(
        !pii_dump.contains(&tid_b.to_hex())
            && !pii_dump.contains("bob_beta")
            && !pii_dump.contains("proj-b.example"),
        "RLS LEAK: can_admin role saw proj_b in SCAN MERKLE_PII: {pii_dump}"
    );

    // 4. Positive control: superuser sees BOTH proj_a and proj_b in /api/v1/attributes/values.
    let req_attr_su = format!(
        "GET /api/v1/attributes/values?key=secret_tag HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer k_su_tra46\r\nConnection: close\r\n\r\n"
    );
    let (st_su, body_su) = raw_http_request(&addr, &req_attr_su);
    assert_eq!(st_su, 200);
    assert!(body_su.contains("secret_tag_alpha") && body_su.contains("secret_tag_beta"));

    // 5. can_admin limited to {spans} must succeed on spans and be denied on scores, traces, and memories
    //    across BOTH in-process and HTTP GET/POST routes!
    assert_eq!(
        db.query_as_role("SELECT * FROM spans LIMIT 1", Some("ops_spans_only"))
            .unwrap()
            .rows
            .len(),
        1
    );
    let err_scores = db
        .query_as_role("SELECT * FROM scores LIMIT 1", Some("ops_spans_only"))
        .expect_err("can_admin role limited to {spans} must be denied SELECT on scores");
    assert!(
        err_scores
            .to_string()
            .to_ascii_lowercase()
            .contains("permission denied"),
        "expected 'permission denied' on scores for ops_spans_only, got: {err_scores}"
    );

    // HTTP POST /api/v1/memories with ops_spans_only (can_admin=true, is_superuser=false, allowed={spans}) -> 403!
    let mem_body = r#"{"user_id":"user_a","content":"should_be_denied"}"#;
    let req_mem = format!(
        "POST /api/v1/memories HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer k_ops_spans\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{mem_body}",
        mem_body.len()
    );
    let (st_mem, body_mem) = raw_http_request(&addr, &req_mem);
    assert_eq!(
        st_mem, 403,
        "can_admin non-superuser limited to {{spans}} MUST get 403 on POST /api/v1/memories, got {st_mem}: {body_mem}"
    );

    // HTTP GET & POST /api/v1/query on scores & traces for ops_spans_only -> 403 (role MUST NOT be dropped on GET)!
    let req_get_scores = format!(
        "GET /api/v1/query?query=SELECT%20*%20FROM%20scores%20LIMIT%201 HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer k_ops_spans\r\nConnection: close\r\n\r\n"
    );
    let (st_gs, body_gs) = raw_http_request(&addr, &req_get_scores);
    assert_eq!(
        st_gs, 403,
        "can_admin non-superuser limited to {{spans}} MUST get 403 on GET /api/v1/query scores, got {st_gs}: {body_gs}"
    );

    let post_scores_body = r#"{"query":"SELECT * FROM scores LIMIT 1"}"#;
    let req_post_scores = format!(
        "POST /api/v1/query HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer k_ops_spans\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{post_scores_body}",
        post_scores_body.len()
    );
    let (st_ps, body_ps) = raw_http_request(&addr, &req_post_scores);
    assert_eq!(
        st_ps, 403,
        "can_admin non-superuser limited to {{spans}} MUST get 403 on POST /api/v1/query scores, got {st_ps}: {body_ps}"
    );

    let req_get_traces = format!(
        "GET /api/v1/query?query=SELECT%20trace_id%20FROM%20traces%20LIMIT%201 HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer k_ops_spans\r\nConnection: close\r\n\r\n"
    );
    let (st_gt, body_gt) = raw_http_request(&addr, &req_get_traces);
    assert_eq!(
        st_gt, 403,
        "spans-only role MUST get 403 on traces, got {st_gt}: {body_gt}"
    );

    // HTTP GET /api/v1/query as tenant_a_ops (can_admin=true, is_superuser=false, RLS=proj_a) MUST enforce RLS!
    let req_get_rls = format!(
        "GET /api/v1/query?query=SELECT%20name,%20project_id%20FROM%20spans HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer k_ops_a\r\nConnection: close\r\n\r\n"
    );
    let (st_grls, body_grls) = raw_http_request(&addr, &req_get_rls);
    assert_eq!(st_grls, 200, "GET /api/v1/query spans as tenant_a_ops failed: {body_grls}");
    assert!(body_grls.contains("alpha_span"), "expected proj_a span on GET: {body_grls}");
    assert!(
        !body_grls.contains("beta_span") && !body_grls.contains("proj_b"),
        "RLS LEAK: can_admin non-superuser saw proj_b on GET /api/v1/query: {body_grls}"
    );
}
