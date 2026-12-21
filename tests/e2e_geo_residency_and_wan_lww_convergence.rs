//! Integration tests for geo-residency write enforcement across multimodal/memory/RL routes,
//! policy-drop lifecycle behavior, inbound WAN residency refusal with retry delivery after
//! policy widening, and active-active WAN LWW convergence under skewed versions and concurrent
//! live/tombstone writes.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use trajectdb::cluster::geo_replication::{
    GeoResidencyRegistry, RegionId, WanAuthConfig, WanCompression, WanReplicationMesh,
    WanStreamConfig,
};
use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::error::DbError;
use trajectdb::model::ids::{now_unix_nanos, SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};
use trajectdb::server::http::HttpRequest;
use trajectdb::server::routes::handle_request;

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDataDir(PathBuf);

impl TempDataDir {
    fn new(prefix: &str) -> Self {
        let n = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "tdb_geo_wan_{prefix}_{}_{}_{}",
            std::process::id(),
            now_unix_nanos(),
            n
        ));
        std::fs::create_dir_all(&path).expect("create temp test directory");
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDataDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn http_post(db: &TrajectDb, token: Option<&str>, path: &str, body: &str) -> (u16, String) {
    let mut headers = HashMap::new();
    headers.insert("content-type".into(), "application/json".into());
    if let Some(tok) = token {
        headers.insert("authorization".into(), format!("Bearer {tok}"));
    }
    let resp = handle_request(
        db,
        &HttpRequest {
            method: "POST".into(),
            path: path.into(),
            query: String::new(),
            headers,
            body: body.as_bytes().to_vec(),
        },
    );
    (resp.status, String::from_utf8_lossy(&resp.body).into_owned())
}

fn http_sql(db: &TrajectDb, token: Option<&str>, sql: &str) -> (u16, String) {
    let mut m = BTreeMap::new();
    m.insert("query".into(), JsonValue::String(sql.into()));
    http_post(
        db,
        token,
        "/api/v1/query",
        &JsonValue::Object(m).to_canonical_string(),
    )
}

fn make_lww_span(
    tenant: &str,
    trace_id: TraceId,
    span_id: SpanId,
    name: &str,
    version: u64,
    is_deleted: bool,
) -> Span {
    let mut attrs = BTreeMap::new();
    attrs.insert("project_id".into(), JsonValue::String(tenant.into()));
    attrs.insert(
        "_version".into(),
        JsonValue::Int(version.min(i64::MAX as u64) as i64),
    );
    if is_deleted {
        attrs.insert("is_deleted".into(), JsonValue::Bool(true));
    }
    let now = now_unix_nanos();
    Span {
        trace_id,
        span_id,
        name: name.into(),
        kind: SpanKind::Llm,
        status: SpanStatus::Ok,
        start_ns: now,
        end_ns: now + 1_000,
        attributes: attrs,
        ..Span::default()
    }
}

fn span_names_by_key(db: &TrajectDb) -> BTreeMap<(String, String), String> {
    let qr = db
        .query("SELECT trace_id, span_id, name FROM spans")
        .expect("query spans");
    let mut out = BTreeMap::new();
    for row in qr.rows {
        let tid = row[0].as_str().unwrap_or_default().to_string();
        let sid = row[1].as_str().unwrap_or_default().to_string();
        let name = row[2].as_str().unwrap_or_default().to_string();
        out.insert((tid, sid), name);
    }
    out
}

fn hmac_auth(hmac_key: [u8; 32]) -> WanAuthConfig {
    let mut cfg = WanAuthConfig::default();
    cfg.hmac_secret = Some(hmac_key);
    cfg.require_hmac = true;
    cfg
}

fn start_attached_wan_node(
    dir: &std::path::Path,
    region_name: &str,
    hmac_key: [u8; 32],
) -> (Arc<TrajectDb>, Arc<WanReplicationMesh>) {
    let cfg = DbConfig::new(dir).with_region_id(region_name);
    let db = Arc::new(TrajectDb::open(cfg).expect("open regional db"));
    let region = RegionId::new(region_name).unwrap();
    let ckpt_path = dir.join("cluster").join("wan_checkpoint.twnc");
    let outbound_dir = dir.join("cluster").join("wan_outbound");
    let scfg = WanStreamConfig::new(region)
        .with_compression(WanCompression::Zstd)
        .with_checkpoint(ckpt_path, None)
        .with_outbound_log_dir(outbound_dir)
        .with_hmac_secret(hmac_key, true);
    let srv_auth = hmac_auth(hmac_key);
    let mesh = Arc::new(
        WanReplicationMesh::start(
            "127.0.0.1:0",
            Arc::clone(&db),
            Arc::new(GeoResidencyRegistry::new()),
            scfg,
            srv_auth,
        )
        .expect("start WAN mesh"),
    );
    db.attach_wan_mesh(Arc::clone(&mesh))
        .expect("attach WAN mesh");
    (db, mesh)
}

fn count_geo_write_deny_audits(db: &TrajectDb) -> usize {
    db.audit_logger()
        .query_logs(1_000, Some("geo.residency.write"))
        .unwrap_or_default()
        .into_iter()
        .filter(|ev| ev.outcome == "deny")
        .count()
}

fn table_row_count(db: &TrajectDb, table: &str) -> i64 {
    let qr = db
        .query(&format!("SELECT COUNT(*) FROM {table}"))
        .unwrap_or_else(|e| panic!("query count on {table} failed: {e}"));
    qr.rows
        .first()
        .and_then(|r| r.first())
        .and_then(|v| v.as_i64())
        .unwrap_or(-1)
}

// =================================================================================================
// 1. Geo-residency write enforcement across computer-use, voice, media tracks/chunks, memory, RL,
//    and robotics routes (both admin body tenant and RLS role-stamped project_id, + restart).
// =================================================================================================

#[test]
fn test_geo_residency_multimodal_memory_rl_and_robotics_write_routes() {
    let dir = TempDataDir::new("routes_gate");
    let admin_key = "geo_routes_admin_key_1";
    let eu_role_key = "geo_routes_eu_role_key_1";

    let open_db = || {
        let mut cfg = DbConfig::new(dir.path()).with_region_id("us-east-1");
        cfg.api_keys = vec![admin_key.into()];
        TrajectDb::open(cfg).expect("open regional db")
    };

    let db = open_db();
    let setup_stmts = [
        "SET GEO RESIDENCY POLICY 'eu_bank' REGION 'eu-west-1' ALLOWED 'eu-central-1' MODE STRICT",
        "SET GEO RESIDENCY POLICY 'us_co' REGION 'us-east-1' ALLOWED 'eu-west-1' MODE STRICT",
        &format!("CREATE ROLE eurole WRITE API_KEY '{eu_role_key}'"),
        "GRANT WRITE ON * TO eurole",
        "CREATE POLICY eu_spans ON spans FOR eurole USING (project_id = 'eu_bank')",
        "CREATE POLICY eu_computer_actions ON computer_actions FOR eurole USING (project_id = 'eu_bank')",
        "CREATE POLICY eu_voice_sessions ON voice_sessions FOR eurole USING (project_id = 'eu_bank')",
        "CREATE POLICY eu_voice_turns ON voice_turns FOR eurole USING (project_id = 'eu_bank')",
        "CREATE POLICY eu_media_tracks ON media_tracks FOR eurole USING (project_id = 'eu_bank')",
        "CREATE POLICY eu_memories ON memories FOR eurole USING (project_id = 'eu_bank')",
        "CREATE POLICY eu_rl_signals ON rl_signals FOR eurole USING (project_id = 'eu_bank')",
        "CREATE POLICY eu_sensor_frames ON sensor_frames FOR eurole USING (project_id = 'eu_bank')",
        "CREATE POLICY eu_plan_graphs ON plan_graphs FOR eurole USING (project_id = 'eu_bank')",
    ];
    for sql in setup_stmts {
        let (st, body) = http_sql(&db, Some(admin_key), sql);
        assert_eq!(st, 200, "setup SQL '{sql}' failed: {body}");
    }

    let eu_trace = TraceId::new_random().to_hex();
    let eu_span = SpanId::new_random().to_hex();
    let us_trace = TraceId::new_random().to_hex();
    let us_span = SpanId::new_random().to_hex();

    // Seed an authorized us_co span so trace-scoped routes can reference it cleanly.
    let (st, body) = http_post(
        &db,
        Some(admin_key),
        "/api/v1/spans/batch",
        &format!(
            r#"{{"spans":[{{"trace_id":"{us_trace}","span_id":"{us_span}","name":"us-seed","attributes":{{"tenant_id":"us_co"}}}}]}}"#
        ),
    );
    assert_eq!(st, 201, "us_co seed span must succeed: {body}");

    // Helper: assert 403 geo_residency_violation AND a new geo.residency.write deny audit entry.
    let assert_denied = |label: &str, token: &str, path: &str, payload: &str| {
        let before = count_geo_write_deny_audits(&db);
        let (status, resp) = http_post(&db, Some(token), path, payload);
        assert_eq!(
            status, 403,
            "{label} must be refused with 403 (got {status}: {resp})"
        );
        assert!(
            resp.contains("geo_residency_violation"),
            "{label} must report geo_residency_violation (got {resp})"
        );
        let after = count_geo_write_deny_audits(&db);
        assert!(
            after > before,
            "{label} must record a geo.residency.write deny audit entry (before={before}, after={after})"
        );
    };

    // 1. Admin writes carrying forbidden tenant `eu_bank` in body -> ALL refused with 403.
    assert_denied(
        "admin spans/batch eu_bank",
        admin_key,
        "/api/v1/spans/batch",
        &format!(
            r#"{{"spans":[{{"trace_id":"{eu_trace}","span_id":"{eu_span}","name":"x","attributes":{{"tenant_id":"eu_bank"}}}}]}}"#
        ),
    );
    assert_denied(
        "admin computer-use eu_bank",
        admin_key,
        "/api/v1/computer-use",
        &format!(
            r#"{{"trace_id":"{eu_trace}","action_type":"TYPE","text_input":"cua-eu","attributes":{{"tenant_id":"eu_bank"}}}}"#
        ),
    );
    assert_denied(
        "admin voice/sessions eu_bank",
        admin_key,
        "/api/v1/voice/sessions",
        &format!(
            r#"{{"trace_id":"{eu_trace}","session_id":"vs-eu","attributes":{{"tenant_id":"eu_bank"}}}}"#
        ),
    );
    assert_denied(
        "admin voice/turns single eu_bank",
        admin_key,
        "/api/v1/voice/turns",
        &format!(
            r#"{{"trace_id":"{eu_trace}","turn_id":"vt-eu","spoken_text":"hello","attributes":{{"tenant_id":"eu_bank"}}}}"#
        ),
    );
    assert_denied(
        "admin voice/turns mixed batch atomic",
        admin_key,
        "/api/v1/voice/turns",
        &format!(
            r#"[{{"trace_id":"{us_trace}","turn_id":"vt-mix-ok","spoken_text":"ok","attributes":{{"tenant_id":"us_co"}}}},{{"trace_id":"{eu_trace}","turn_id":"vt-mix-bad","spoken_text":"no","attributes":{{"tenant_id":"eu_bank"}}}}]"#
        ),
    );
    assert_eq!(
        table_row_count(&db, "voice_turns"),
        0,
        "mixed voice_turns batch must not partially persist us_co row when eu_bank is denied"
    );
    assert_denied(
        "admin media/tracks eu_bank",
        admin_key,
        "/api/v1/media/tracks",
        &format!(
            r#"{{"trace_id":"{eu_trace}","track_id":"mt-eu","modality":"AUDIO","attributes":{{"tenant_id":"eu_bank"}}}}"#
        ),
    );
    assert_denied(
        "admin memories eu_bank",
        admin_key,
        "/api/v1/memories",
        r#"{"content":"mem-eu","user_id":"u1","attributes":{"tenant_id":"eu_bank"}}"#,
    );
    assert_denied(
        "admin rl/signals eu_bank",
        admin_key,
        "/api/v1/rl/signals",
        &format!(
            r#"{{"trace_id":"{eu_trace}","tenant_id":"eu_bank","signal_id":"rl-eu-admin","outcome_reward":1.0}}"#
        ),
    );
    assert_denied(
        "admin robotics/frames eu_bank",
        admin_key,
        "/api/v1/robotics/frames",
        &format!(
            r#"{{"trace_id":"{eu_trace}","frame_id":"rf-eu","attributes":{{"tenant_id":"eu_bank"}}}}"#
        ),
    );

    // 2. Role-scoped `eurole` writes with NO tenant in body (RLS stamps project_id = 'eu_bank')
    //    -> ALL refused with 403.
    assert_denied(
        "eurole spans/batch",
        eu_role_key,
        "/api/v1/spans/batch",
        &format!(r#"{{"spans":[{{"trace_id":"{eu_trace}","span_id":"{eu_span}","name":"x"}}]}}"#),
    );
    assert_denied(
        "eurole computer-use",
        eu_role_key,
        "/api/v1/computer-use",
        &format!(r#"{{"trace_id":"{eu_trace}","action_type":"TYPE","text_input":"cua-role"}}"#),
    );
    assert_denied(
        "eurole voice/sessions",
        eu_role_key,
        "/api/v1/voice/sessions",
        &format!(r#"{{"trace_id":"{eu_trace}","session_id":"vs-role"}}"#),
    );
    assert_denied(
        "eurole voice/turns",
        eu_role_key,
        "/api/v1/voice/turns",
        &format!(r#"{{"trace_id":"{eu_trace}","turn_id":"vt-role","spoken_text":"hi"}}"#),
    );
    assert_denied(
        "eurole media/tracks",
        eu_role_key,
        "/api/v1/media/tracks",
        &format!(r#"{{"trace_id":"{eu_trace}","track_id":"mt-role","modality":"AUDIO"}}"#),
    );
    assert_denied(
        "eurole memories",
        eu_role_key,
        "/api/v1/memories",
        r#"{"content":"mem-role","user_id":"u1"}"#,
    );
    assert_denied(
        "eurole rl/signals",
        eu_role_key,
        "/api/v1/rl/signals",
        &format!(r#"{{"trace_id":"{eu_trace}","signal_id":"rl-eu-role","outcome_reward":1.0}}"#),
    );
    assert_denied(
        "eurole robotics/frames",
        eu_role_key,
        "/api/v1/robotics/frames",
        &format!(r#"{{"trace_id":"{eu_trace}","frame_id":"rf-role"}}"#),
    );
    assert_denied(
        "eurole robotics/plans",
        eu_role_key,
        "/api/v1/robotics/plans",
        &format!(r#"{{"trace_id":"{eu_trace}","plan_id":"pl-role","goal":"test"}}"#),
    );

    // 3. Chunk append on an existing track whose tenant policy is subsequently narrowed to
    //    exclude us-east-1 -> refused with 403 and deny audit record.
    let (st, body) = http_sql(
        &db,
        Some(admin_key),
        "SET GEO RESIDENCY POLICY 'narrow_co' REGION 'us-east-1' ALLOWED 'eu-west-1' MODE STRICT",
    );
    assert_eq!(st, 200, "create narrow_co policy: {body}");
    let (st, body) = http_post(
        &db,
        Some(admin_key),
        "/api/v1/media/tracks",
        &format!(
            r#"{{"trace_id":"{us_trace}","track_id":"mt-narrow","modality":"AUDIO","codec":"pcm16","attributes":{{"tenant_id":"narrow_co"}}}}"#
        ),
    );
    assert_eq!(st, 201, "create narrow_co track while allowed: {body}");
    let (st, body) = http_sql(
        &db,
        Some(admin_key),
        "SET GEO RESIDENCY POLICY 'narrow_co' REGION 'eu-west-1' ALLOWED 'eu-central-1' MODE STRICT",
    );
    assert_eq!(st, 200, "narrow narrow_co policy away from us-east-1: {body}");
    assert_denied(
        "admin media/tracks/mt-narrow/chunks after policy narrowed",
        admin_key,
        "/api/v1/media/tracks/mt-narrow/chunks",
        r#"{"start_ms":0,"end_ms":20,"data_b64":"AQIDBA=="}"#,
    );

    // 4. Authorized `us_co` writes on EVERY route still return 201.
    let us_routes = [
        (
            "/api/v1/computer-use",
            format!(
                r#"{{"trace_id":"{us_trace}","action_type":"TYPE","text_input":"cua-us","attributes":{{"tenant_id":"us_co"}}}}"#
            ),
        ),
        (
            "/api/v1/voice/sessions",
            format!(
                r#"{{"trace_id":"{us_trace}","session_id":"vs-us","attributes":{{"tenant_id":"us_co"}}}}"#
            ),
        ),
        (
            "/api/v1/voice/turns",
            format!(
                r#"{{"trace_id":"{us_trace}","turn_id":"vt-us","spoken_text":"ok-us","attributes":{{"tenant_id":"us_co"}}}}"#
            ),
        ),
        (
            "/api/v1/media/tracks",
            format!(
                r#"{{"trace_id":"{us_trace}","track_id":"mt-us","modality":"AUDIO","codec":"pcm16","attributes":{{"tenant_id":"us_co"}}}}"#
            ),
        ),
        (
            "/api/v1/media/tracks/mt-us/chunks",
            r#"{"start_ms":0,"end_ms":20,"data_b64":"AQIDBA=="}"#.to_string(),
        ),
        (
            "/api/v1/memories",
            r#"{"content":"mem-us","user_id":"u1","attributes":{"tenant_id":"us_co"}}"#.to_string(),
        ),
        (
            "/api/v1/rl/signals",
            format!(
                r#"{{"trace_id":"{us_trace}","tenant_id":"us_co","signal_id":"rl-us","outcome_reward":0.9}}"#
            ),
        ),
        (
            "/api/v1/robotics/frames",
            format!(
                r#"{{"trace_id":"{us_trace}","frame_id":"rf-us","attributes":{{"tenant_id":"us_co"}}}}"#
            ),
        ),
    ];
    for (path, payload) in &us_routes {
        let (st, resp) = http_post(&db, Some(admin_key), path, payload);
        assert_eq!(st, 201, "us_co write to {path} must succeed: {resp}");
    }

    // 5. Flush and restart -> zero eu_bank rows persisted anywhere; us_co rows survived.
    let (st, body) = http_post(&db, Some(admin_key), "/api/v1/admin/flush", "{}");
    assert_eq!(st, 200, "flush failed: {body}");
    drop(db);

    let db2 = open_db();
    assert_eq!(table_row_count(&db2, "computer_actions"), 1);
    assert_eq!(table_row_count(&db2, "voice_sessions"), 1);
    assert_eq!(table_row_count(&db2, "voice_turns"), 1);
    // mt-narrow (created while allowed) + mt-us = 2; zero mt-eu / mt-role.
    assert_eq!(table_row_count(&db2, "media_tracks"), 2);
    assert_eq!(table_row_count(&db2, "memories"), 1);
    assert_eq!(table_row_count(&db2, "rl_signals"), 1);
    assert_eq!(table_row_count(&db2, "sensor_frames"), 1);

    let mem_rows = db2.query("SELECT content FROM memories").unwrap();
    assert_eq!(mem_rows.rows.len(), 1);
    assert_eq!(mem_rows.rows[0][0].as_str(), Some("mem-us"));

    let cua_rows = db2
        .query("SELECT text_input FROM computer_actions")
        .unwrap();
    assert_eq!(cua_rows.rows.len(), 1);
    assert_eq!(cua_rows.rows[0][0].as_str(), Some("cua-us"));
}

// =================================================================================================
// 2. Dropping the last geo residency policy restores tenantless OTLP writes (before and after
//    restart) when default-deny for unregistered tenants is off, while keeping denial active when
//    any policy exists or when default-deny is enabled.
// =================================================================================================

#[test]
fn test_drop_last_geo_residency_policy_restores_tenantless_otlp_writes() {
    let dir1 = TempDataDir::new("drop_last_n1");
    let dir2 = TempDataDir::new("drop_last_n2");
    let admin_key = "geo_drop_admin_key";

    let open_n1 = || {
        let mut cfg = DbConfig::new(dir1.path()).with_region_id("us-east-1");
        cfg.api_keys = vec![admin_key.into()];
        TrajectDb::open(cfg).expect("open N1")
    };
    let open_n2 = || {
        let mut cfg = DbConfig::new(dir2.path()).with_region_id("us-east-1");
        cfg.api_keys = vec![admin_key.into()];
        TrajectDb::open(cfg).expect("open N2")
    };

    let send_tenantless_otlp = |db: &TrajectDb, span_hex: &str| {
        let body = format!(
            r#"{{"resourceSpans":[{{"resource":{{"attributes":[{{"key":"service.name","value":{{"stringValue":"checkout"}}}}]}},"scopeSpans":[{{"spans":[{{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"{span_hex}","name":"op","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000000001000000"}}]}}]}}]}}"#
        );
        http_post(db, Some(admin_key), "/v1/traces", &body)
    };

    let n1 = open_n1();
    let n2 = open_n2();

    // Control: both N1 (before any policy) and N2 (never had a policy) accept tenantless OTLP.
    let (st, body) = send_tenantless_otlp(&n2, "0000000000000001");
    assert_eq!(st, 200, "N2 without policy must accept OTLP: {body}");
    let (st, body) = send_tenantless_otlp(&n1, "0000000000000002");
    assert_eq!(st, 200, "N1 before any policy must accept OTLP: {body}");

    // Set a policy -> tenantless OTLP write must be refused with 403 empty tenant_id denied.
    let (st, body) = http_sql(
        &n1,
        Some(admin_key),
        "SET GEO RESIDENCY POLICY 'eu_bank' REGION 'eu-west-1' ALLOWED 'eu-central-1' MODE STRICT",
    );
    assert_eq!(st, 200, "SET policy failed: {body}");
    let (st, body) = send_tenantless_otlp(&n1, "0000000000000003");
    assert_eq!(st, 403, "N1 with active policy must deny tenantless OTLP: {body}");
    assert!(body.contains("empty tenant_id denied"), "unexpected body: {body}");

    // Drop the last policy -> SHOW returns empty and tenantless OTLP writes succeed again.
    let (st, body) = http_sql(
        &n1,
        Some(admin_key),
        "DROP GEO RESIDENCY POLICY IF EXISTS 'eu_bank'",
    );
    assert_eq!(st, 200, "DROP policy failed: {body}");
    assert!(n1.list_geo_residency_policies().unwrap().is_empty());
    let (st, body) = send_tenantless_otlp(&n1, "0000000000000004");
    assert_eq!(
        st, 200,
        "N1 after dropping last policy must accept tenantless OTLP: {body}"
    );

    // Restart N1 -> geo_residency.tgeo still exists on disk, yet tenantless OTLP still succeeds.
    drop(n1);
    assert!(
        dir1.path().join("cluster").join("geo_residency.tgeo").exists(),
        "catalog file remains on disk preserving violation audit history"
    );
    let n1_restarted = open_n1();
    assert!(n1_restarted.list_geo_residency_policies().unwrap().is_empty());
    let (st, body) = send_tenantless_otlp(&n1_restarted, "0000000000000005");
    assert_eq!(
        st, 200,
        "N1 after drop + restart must still accept tenantless OTLP: {body}"
    );

    // With default-deny for unregistered tenants enabled, tenantless writes remain refused even
    // with 0 policies, both before and after restart.
    n1_restarted
        .set_geo_default_deny_unregistered(true)
        .expect("enable default-deny");
    let (st, body) = send_tenantless_otlp(&n1_restarted, "0000000000000006");
    assert_eq!(
        st, 403,
        "default-deny enabled must deny tenantless OTLP with 0 policies: {body}"
    );
    drop(n1_restarted);

    let n1_restarted_dd = open_n1();
    let (st, body) = send_tenantless_otlp(&n1_restarted_dd, "0000000000000007");
    assert_eq!(
        st, 403,
        "persisted default-deny must still deny tenantless OTLP after restart: {body}"
    );
}

// =================================================================================================
// 3. Receiver refuses unauthorized replicated batches without advancing checkpoint, exposes
//    violations and deny audit records, and receives all queued spans once its policy is widened.
// =================================================================================================

#[test]
fn test_wan_receiver_refuses_unauthorized_batch_and_delivers_after_widening() {
    let dir_ew = TempDataDir::new("widen_ew");
    let dir_us = TempDataDir::new("widen_us");
    let hmac_key = [0x67u8; 32];

    let (ew_db, ew_mesh) = start_attached_wan_node(dir_ew.path(), "eu-west-1", hmac_key);
    let (us_db, us_mesh) = start_attached_wan_node(dir_us.path(), "us-east-1", hmac_key);

    let ew = RegionId::new("eu-west-1").unwrap();
    let us = RegionId::new("us-east-1").unwrap();
    let cli_auth = hmac_auth(hmac_key);
    ew_mesh
        .add_peer(us.clone(), us_mesh.local_addr().unwrap().to_string(), cli_auth.clone())
        .unwrap();
    us_mesh
        .add_peer(ew.clone(), ew_mesh.local_addr().unwrap().to_string(), cli_auth)
        .unwrap();

    // Initial policy on both regions excludes us-east-1.
    let init_policy =
        "SET GEO RESIDENCY POLICY 'eu_bank' REGION 'eu-west-1' ALLOWED 'eu-central-1' MODE ACTIVE_ACTIVE";
    assert_eq!(http_sql(&ew_db, None, init_policy).0, 200);
    assert_eq!(http_sql(&us_db, None, init_policy).0, 200);

    // Widen EW first (sender authorized to ship to us-east-1; receiver still excludes eu_bank).
    let widened_policy =
        "SET GEO RESIDENCY POLICY 'eu_bank' REGION 'eu-west-1' ALLOWED 'eu-central-1,us-east-1' MODE ACTIVE_ACTIVE";
    assert_eq!(http_sql(&ew_db, None, widened_policy).0, 200);

    // Write Batch A (20 spans) on EW.
    let mut batch_a = Vec::with_capacity(20);
    for i in 0..20 {
        batch_a.push(make_lww_span(
            "eu_bank",
            TraceId::new_random(),
            SpanId::new_random(),
            &format!("batch_a_{i}"),
            now_unix_nanos() + i as u64,
            false,
        ));
    }
    ew_db.ingest_spans_lww(batch_a).expect("ingest batch A on EW");

    // Attempt sync while US still excludes eu_bank -> US refuses the batch!
    let sync_err = ew_mesh.sync_peer(&us).expect_err(
        "receiver excluding eu_bank must refuse the batch instead of acknowledging and dropping",
    );
    assert!(
        matches!(sync_err, DbError::PermissionDenied(ref m) if m.contains("geo_residency_violation")),
        "expected PermissionDenied geo_residency_violation, got {sync_err:?}"
    );

    // Receiver stored 0 rows, recorded violations in geo status, and emitted a deny audit record.
    assert_eq!(table_row_count(&us_db, "spans"), 0);
    let us_status = us_db.geo_replication_status().unwrap();
    let us_blocked = us_status
        .get("violations_blocked")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let us_audit_cnt = us_status
        .get("audit_events_count")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    assert!(
        us_blocked >= 20,
        "receiver geo/status violations_blocked must reflect blocked records (got {us_blocked})"
    );
    assert!(
        us_audit_cnt >= 20,
        "receiver geo/status audit_events_count must reflect blocked records (got {us_audit_cnt})"
    );
    let has_rep_deny = us_db
        .audit_logger()
        .query_logs(1_000, Some("geo.residency.replicate"))
        .unwrap_or_default()
        .iter()
        .any(|ev| ev.outcome == "deny" && ev.tenant == "eu_bank");
    assert!(
        has_rep_deny,
        "receiver audit log must contain a geo.residency.replicate deny record for eu_bank"
    );

    // Sender did NOT count Batch A as shipped and retains non-zero pending lag.
    let ew_lag = ew_mesh.lag_report_for(&us).unwrap().unwrap();
    assert_eq!(ew_lag.records_shipped, 0);
    assert!(ew_lag.pending_batches >= 1);
    assert!(ew_lag.lag_bytes > 0);
    assert!(ew_lag.last_error.is_some());

    // Now widen US to match EW, write Batch B (20 spans) on EW, and sync.
    assert_eq!(http_sql(&us_db, None, widened_policy).0, 200);
    let mut batch_b = Vec::with_capacity(20);
    for i in 0..20 {
        batch_b.push(make_lww_span(
            "eu_bank",
            TraceId::new_random(),
            SpanId::new_random(),
            &format!("batch_b_{i}"),
            now_unix_nanos() + 10_000 + i as u64,
            false,
        ));
    }
    ew_db.ingest_spans_lww(batch_b).expect("ingest batch B on EW");

    let report = ew_mesh
        .sync_peer(&us)
        .expect("sync must deliver both retained Batch A and new Batch B after widening");
    assert_eq!(report.records_applied_remote, 40);

    let ew_lag_after = ew_mesh.lag_report_for(&us).unwrap().unwrap();
    assert_eq!(ew_lag_after.records_shipped, 40);
    assert_eq!(ew_lag_after.pending_batches, 0);
    assert_eq!(ew_lag_after.lag_bytes, 0);
    assert!(ew_lag_after.last_error.is_none());

    // Verify all 20 spans from Batch A and all 20 spans from Batch B exist on US.
    let us_names: Vec<String> = span_names_by_key(&us_db).into_values().collect();
    let count_a = us_names.iter().filter(|n| n.starts_with("batch_a_")).count();
    let count_b = us_names.iter().filter(|n| n.starts_with("batch_b_")).count();
    assert_eq!(count_a, 20, "all 20 spans from Batch A must reach US");
    assert_eq!(count_b, 20, "all 20 spans from Batch B must reach US");

    ew_mesh.shutdown();
    us_mesh.shutdown();
    let _ = ew_db.detach_wan_mesh();
    let _ = us_db.detach_wan_mesh();
}

// =================================================================================================
// 4. Active-active WAN LWW convergence when an earlier concurrent write carries a higher client
//    `_version` (live vs live, tombstone vs live, live vs tombstone) + restart persistence.
// =================================================================================================

#[test]
fn test_active_active_wan_lww_convergence_skewed_versions_and_restart() {
    let dir_ew = TempDataDir::new("lww_skew_ew");
    let dir_ec = TempDataDir::new("lww_skew_ec");
    let hmac_key = [0x66u8; 32];

    let (ew_db, ew_mesh) = start_attached_wan_node(dir_ew.path(), "eu-west-1", hmac_key);
    let (ec_db, ec_mesh) = start_attached_wan_node(dir_ec.path(), "eu-central-1", hmac_key);

    let ew = RegionId::new("eu-west-1").unwrap();
    let ec = RegionId::new("eu-central-1").unwrap();
    let cli_auth = hmac_auth(hmac_key);
    ew_mesh
        .add_peer(ec.clone(), ec_mesh.local_addr().unwrap().to_string(), cli_auth.clone())
        .unwrap();
    ec_mesh
        .add_peer(ew.clone(), ew_mesh.local_addr().unwrap().to_string(), cli_auth)
        .unwrap();

    let policy =
        "SET GEO RESIDENCY POLICY 'eu_bank' REGION 'eu-west-1' ALLOWED 'eu-central-1' MODE ACTIVE_ACTIVE";
    assert_eq!(http_sql(&ew_db, None, policy).0, 200);
    assert_eq!(http_sql(&ec_db, None, policy).0, 200);

    // Seed 3 groups x 50 keys = 150 spans from EW -> EC.
    const GROUP_SIZE: usize = 50;
    let make_keys = || -> Vec<(TraceId, SpanId)> {
        (0..GROUP_SIZE)
            .map(|_| (TraceId::new_random(), SpanId::new_random()))
            .collect()
    };
    let g2_keys = make_keys(); // earlier skewed live on EW vs later live on EC
    let g4_keys = make_keys(); // earlier skewed tombstone on EW vs later live on EC
    let g4b_keys = make_keys(); // earlier skewed live on EW vs later tombstone on EC

    let seed_base = now_unix_nanos();
    let mut seed_spans = Vec::with_capacity(GROUP_SIZE * 3);
    for (idx, &(tid, sid)) in g2_keys
        .iter()
        .chain(g4_keys.iter())
        .chain(g4b_keys.iter())
        .enumerate()
    {
        seed_spans.push(make_lww_span(
            "eu_bank",
            tid,
            sid,
            "seed",
            seed_base + idx as u64,
            false,
        ));
    }
    ew_db.ingest_spans_lww(seed_spans).unwrap();
    ew_mesh.sync_peer(&ec).unwrap();
    assert_eq!(table_row_count(&ew_db, "spans"), (GROUP_SIZE * 3) as i64);
    assert_eq!(table_row_count(&ec_db, "spans"), (GROUP_SIZE * 3) as i64);

    // Earlier writes on EW with +200 ms skewed client `_version`.
    let skew_ns = 200_000_000u64;
    let t_ew = now_unix_nanos() + skew_ns;
    let mut ew_writes = Vec::with_capacity(GROUP_SIZE * 3);
    for (i, &(tid, sid)) in g2_keys.iter().enumerate() {
        ew_writes.push(make_lww_span("eu_bank", tid, sid, "w", t_ew + i as u64, false));
    }
    for (i, &(tid, sid)) in g4_keys.iter().enumerate() {
        ew_writes.push(make_lww_span("eu_bank", tid, sid, "w", t_ew + i as u64, true));
    }
    for (i, &(tid, sid)) in g4b_keys.iter().enumerate() {
        ew_writes.push(make_lww_span("eu_bank", tid, sid, "w", t_ew + i as u64, false));
    }
    ew_db.ingest_spans_lww(ew_writes).unwrap();

    // 50 ms later, concurrent writes on EC with unskewed true-clock `_version` (< EW's `_version`).
    thread::sleep(Duration::from_millis(50));
    let t_ec = now_unix_nanos();
    assert!(
        t_ew > t_ec,
        "test setup requires EW client _version ({t_ew}) > EC client _version ({t_ec})"
    );
    let mut ec_writes = Vec::with_capacity(GROUP_SIZE * 3);
    for (i, &(tid, sid)) in g2_keys.iter().enumerate() {
        ec_writes.push(make_lww_span("eu_bank", tid, sid, "c", t_ec + i as u64, false));
    }
    for (i, &(tid, sid)) in g4_keys.iter().enumerate() {
        ec_writes.push(make_lww_span("eu_bank", tid, sid, "c", t_ec + i as u64, false));
    }
    for (i, &(tid, sid)) in g4b_keys.iter().enumerate() {
        ec_writes.push(make_lww_span("eu_bank", tid, sid, "c", t_ec + i as u64, true));
    }
    ec_db.ingest_spans_lww(ec_writes).unwrap();

    // Bi-directional sync until both peers quiesce.
    ew_mesh.sync_peer(&ec).unwrap();
    ec_mesh.sync_peer(&ew).unwrap();
    ew_mesh.sync_peer(&ec).unwrap();
    ec_mesh.sync_peer(&ew).unwrap();

    let ew_map = span_names_by_key(&ew_db);
    let ec_map = span_names_by_key(&ec_db);
    assert_eq!(
        ew_map, ec_map,
        "EW and EC must converge to identical rows across all skewed-version groups"
    );
    // Verify EC's later HLC writes won cleanly on both nodes for every group:
    // G2 -> "c", G4 -> "c" (resurrected over EW's earlier tombstone), G4b -> absent (deleted).
    for &(tid, sid) in &g2_keys {
        let k = (tid.to_hex(), sid.to_hex());
        assert_eq!(ew_map.get(&k).map(String::as_str), Some("c"));
        assert_eq!(ec_map.get(&k).map(String::as_str), Some("c"));
    }
    for &(tid, sid) in &g4_keys {
        let k = (tid.to_hex(), sid.to_hex());
        assert_eq!(ew_map.get(&k).map(String::as_str), Some("c"));
        assert_eq!(ec_map.get(&k).map(String::as_str), Some("c"));
    }
    for &(tid, sid) in &g4b_keys {
        let k = (tid.to_hex(), sid.to_hex());
        assert_eq!(ew_map.get(&k), None);
        assert_eq!(ec_map.get(&k), None);
    }

    // Restart both regions and verify convergence persists identically from disk/WAL.
    ew_mesh.shutdown();
    ec_mesh.shutdown();
    let _ = ew_db.detach_wan_mesh();
    let _ = ec_db.detach_wan_mesh();
    drop(ew_mesh);
    drop(ec_mesh);
    drop(ew_db);
    drop(ec_db);

    let ew_reopened = TrajectDb::open(DbConfig::new(dir_ew.path()).with_region_id("eu-west-1"))
        .expect("reopen EW");
    let ec_reopened = TrajectDb::open(DbConfig::new(dir_ec.path()).with_region_id("eu-central-1"))
        .expect("reopen EC");
    let ew_after = span_names_by_key(&ew_reopened);
    let ec_after = span_names_by_key(&ec_reopened);
    assert_eq!(
        ew_after, ew_map,
        "EW state after restart must match converged state"
    );
    assert_eq!(
        ec_after, ec_map,
        "EC state after restart must match converged state"
    );
}

// =================================================================================================
// 5. Concurrent live write in region A and tombstone in region B at the same moment (with active
//    background async WAN replication) must converge identically over 25 rounds.
// =================================================================================================

#[test]
fn test_active_active_wan_concurrent_live_and_tombstone_converges_25_rounds() {
    let dir_ew = TempDataDir::new("g3_ew");
    let dir_ec = TempDataDir::new("g3_ec");
    let hmac_key = [0x36u8; 32];

    let (ew_db, ew_mesh) = start_attached_wan_node(dir_ew.path(), "eu-west-1", hmac_key);
    let (ec_db, ec_mesh) = start_attached_wan_node(dir_ec.path(), "eu-central-1", hmac_key);

    let ew = RegionId::new("eu-west-1").unwrap();
    let ec = RegionId::new("eu-central-1").unwrap();
    let cli_auth = hmac_auth(hmac_key);
    ew_mesh
        .add_peer(ec.clone(), ec_mesh.local_addr().unwrap().to_string(), cli_auth.clone())
        .unwrap();
    ec_mesh
        .add_peer(ew.clone(), ew_mesh.local_addr().unwrap().to_string(), cli_auth)
        .unwrap();

    let policy =
        "SET GEO RESIDENCY POLICY 'eu_bank' REGION 'eu-west-1' ALLOWED 'eu-central-1' MODE ACTIVE_ACTIVE";
    assert_eq!(http_sql(&ew_db, None, policy).0, 200);
    assert_eq!(http_sql(&ec_db, None, policy).0, 200);

    let mut ew_repl = ew_mesh
        .spawn_background_replicator(Duration::from_millis(5))
        .unwrap();
    let mut ec_repl = ec_mesh
        .spawn_background_replicator(Duration::from_millis(5))
        .unwrap();

    let wait_quiescent = || {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let _ = ew_mesh.sync_peer(&ec);
            let _ = ec_mesh.sync_peer(&ew);
            let l1 = ew_mesh.lag_report_for(&ec).unwrap().unwrap();
            let l2 = ec_mesh.lag_report_for(&ew).unwrap().unwrap();
            if l1.lag_bytes == 0
                && l1.pending_batches == 0
                && l2.lag_bytes == 0
                && l2.pending_batches == 0
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "WAN replication failed to quiesce: ew={l1:?} ec={l2:?}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    };

    const ROUNDS: usize = 25;
    const KEYS_PER_ROUND: usize = 20;

    for round in 0..ROUNDS {
        let keys: Vec<(TraceId, SpanId)> = (0..KEYS_PER_ROUND)
            .map(|_| (TraceId::new_random(), SpanId::new_random()))
            .collect();
        let seed_ver = now_unix_nanos();
        let seed: Vec<Span> = keys
            .iter()
            .enumerate()
            .map(|(i, &(tid, sid))| {
                make_lww_span("eu_bank", tid, sid, "seed", seed_ver + i as u64, false)
            })
            .collect();
        ew_db.ingest_spans_lww(seed).unwrap();
        wait_quiescent();

        let barrier = Arc::new(Barrier::new(2));
        let ew_db_c = Arc::clone(&ew_db);
        let ec_db_c = Arc::clone(&ec_db);
        let keys_ew = keys.clone();
        let keys_ec = keys.clone();
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);

        let h1 = thread::spawn(move || {
            b1.wait();
            let ver = now_unix_nanos();
            let batch: Vec<Span> = keys_ew
                .iter()
                .enumerate()
                .map(|(i, &(tid, sid))| {
                    make_lww_span("eu_bank", tid, sid, "w", ver + i as u64, false)
                })
                .collect();
            ew_db_c.ingest_spans_lww(batch).unwrap();
        });
        let h2 = thread::spawn(move || {
            b2.wait();
            let ver = now_unix_nanos();
            let batch: Vec<Span> = keys_ec
                .iter()
                .enumerate()
                .map(|(i, &(tid, sid))| {
                    make_lww_span("eu_bank", tid, sid, "del", ver + i as u64, true)
                })
                .collect();
            ec_db_c.ingest_spans_lww(batch).unwrap();
        });
        h1.join().unwrap();
        h2.join().unwrap();

        wait_quiescent();

        let ew_map = span_names_by_key(&ew_db);
        let ec_map = span_names_by_key(&ec_db);
        for &(tid, sid) in &keys {
            let k = (tid.to_hex(), sid.to_hex());
            assert_eq!(
                ew_map.get(&k),
                ec_map.get(&k),
                "round {round} diverged for span {:?}: EW={:?} EC={:?}",
                k,
                ew_map.get(&k),
                ec_map.get(&k)
            );
        }
    }

    ew_repl.stop();
    ec_repl.stop();
    ew_mesh.shutdown();
    ec_mesh.shutdown();
    let _ = ew_db.detach_wan_mesh();
    let _ = ec_db.detach_wan_mesh();
}
