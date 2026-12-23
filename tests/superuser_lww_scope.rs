//! Superuser span writes with `lww_scope` over HTTP.
//!
//! - Two tenants, each a policy-scoped OIDC writer, store rows with the same trace and span IDs.
//! - A superuser tombstone without a scope cannot delete either stamped row.
//! - With `lww_scope=user_id=A` it deletes tenant A's row only.
//! - A caller that is not a superuser gets 403 for `lww_scope`, and a malformed scope gets 400.
//! - Each internal shard import batch adds one `shard.import` audit event.
//! - An internal shard import batch is refused, and imports nothing, while its audit intent
//!   cannot be written.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

use trajectdb::codec::json::{self, JsonValue};
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::now_unix_nanos;
use trajectdb::security::{sign_jwt_hs256, OidcConfig};
use trajectdb::server::http::HttpRequest;
use trajectdb::server::routes::handle_request;

const ADMIN_KEY: &str = "lww_scope_admin_key";
const ISSUER: &str = "https://idp.lww-scope.invalid";
const AUDIENCE: &str = "trajectdb-lww-scope";
const SECRET: &str = "lww-scope-hs256-fixture-secret-0123456789abcdef";
const TRACE_ID: &str = "5c0e0000000000000000000000000001";
const SPAN_ID: &str = "5c0e000000000001";

struct DataDir(PathBuf);

impl DataDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "lww_scope_{}_{}",
            std::process::id(),
            now_unix_nanos()
        ));
        std::fs::create_dir(&path).expect("fresh data directory");
        Self(path)
    }

    /// A static admin key (a superuser) and OIDC writer tokens whose tenant is bound to
    /// `user_id`, so each tenant's span writes are stamped `user_id=<tenant>`.
    fn open(&self) -> TrajectDb {
        let mut oidc = OidcConfig::new(ISSUER, AUDIENCE);
        oidc.allowed_algs = vec!["HS256".into()];
        oidc.hs256_secret = Some(SECRET.into());
        oidc.tenant_rls_column = "user_id".into();
        oidc.write_roles = vec!["writer".into()];
        let mut cfg = DbConfig::new(self.0.join("db"));
        cfg.api_keys = vec![ADMIN_KEY.into()];
        cfg.oidc_config = Some(oidc);
        cfg.audit_log_path = Some(self.0.join("audit").join("events.jsonl"));
        TrajectDb::open(cfg).expect("open database")
    }
}

impl Drop for DataDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn tenant_token(tenant: &str) -> String {
    let claims = BTreeMap::from([
        ("iss".to_string(), JsonValue::String(ISSUER.into())),
        ("aud".to_string(), JsonValue::String(AUDIENCE.into())),
        ("exp".to_string(), JsonValue::Int(4_102_444_800)),
        ("sub".to_string(), JsonValue::String(format!("user-{tenant}"))),
        ("role".to_string(), JsonValue::String("writer".into())),
        ("tenant_id".to_string(), JsonValue::String(tenant.into())),
    ]);
    sign_jwt_hs256(None, &claims, SECRET.as_bytes())
}

fn post(db: &TrajectDb, token: &str, path: &str, query: &str, body: &str) -> (u16, String) {
    let response = handle_request(
        db,
        &HttpRequest {
            method: "POST".into(),
            path: path.into(),
            query: query.into(),
            headers: HashMap::from([
                ("authorization".into(), format!("Bearer {token}")),
                ("content-type".into(), "application/json".into()),
            ]),
            body: body.as_bytes().to_vec(),
        },
    );
    (
        response.status,
        String::from_utf8_lossy(&response.body).into_owned(),
    )
}

/// One span with the fixed IDs, `_version` and, for a tombstone, `is_deleted`.
fn batch(name: &str, version: i64, deleted: bool) -> String {
    let mut attrs = BTreeMap::from([("_version".to_string(), JsonValue::Int(version))]);
    if deleted {
        attrs.insert("is_deleted".into(), JsonValue::Bool(true));
    }
    let span = BTreeMap::from([
        ("trace_id".to_string(), JsonValue::String(TRACE_ID.into())),
        ("span_id".to_string(), JsonValue::String(SPAN_ID.into())),
        ("name".to_string(), JsonValue::String(name.into())),
        ("start_ns".to_string(), JsonValue::Int(1_760_000_000_000_000_000)),
        ("end_ns".to_string(), JsonValue::Int(1_760_000_000_000_000_500)),
        ("attributes".to_string(), JsonValue::Object(attrs)),
    ]);
    JsonValue::Array(vec![JsonValue::Object(span)]).to_canonical_string()
}

fn count_named(db: &TrajectDb, name: &str) -> i64 {
    let body = JsonValue::Object(BTreeMap::from([(
        "query".to_string(),
        JsonValue::String(format!("SELECT count() AS n FROM spans WHERE name = '{name}'")),
    )]));
    let (status, text) = post(db, ADMIN_KEY, "/api/v1/query", "", &body.to_canonical_string());
    assert_eq!(status, 200, "count {name}: {text}");
    json::parse(&text)
        .expect("count result")
        .get("rows")
        .and_then(|r| r.as_array())
        .and_then(|r| r.first())
        .and_then(|row| row.get("n"))
        .and_then(|v| v.as_i64())
        .unwrap_or_else(|| panic!("count {name}: {text}"))
}

#[test]
fn superuser_tombstone_reaches_a_stamped_row_only_through_its_lww_scope() {
    let dir = DataDir::new();
    let db = dir.open();
    let dedup = "dedup_span_id=1";
    let batch_path = "/api/v1/spans/batch";

    for (tenant, name) in [("A", "a_row"), ("B", "b_row")] {
        let (status, text) = post(&db, &tenant_token(tenant), batch_path, dedup, &batch(name, 1, false));
        assert_eq!(status, 201, "tenant {tenant} write: {text}");
    }
    assert_eq!(count_named(&db, "a_row"), 1);
    assert_eq!(count_named(&db, "b_row"), 1);

    // Without a scope the superuser tombstone is unstamped and matches neither stamped row.
    let (status, text) = post(&db, ADMIN_KEY, batch_path, dedup, &batch("tombstone", 2, true));
    assert_eq!(status, 201, "{text}");
    assert_eq!(count_named(&db, "a_row"), 1);
    assert_eq!(count_named(&db, "b_row"), 1);

    // A caller that is not a superuser cannot set a scope, and a malformed scope is refused.
    let scoped = "dedup_span_id=1&lww_scope=user_id%3DA";
    let (status, text) = post(&db, &tenant_token("B"), batch_path, scoped, &batch("tombstone", 3, true));
    assert_eq!(status, 403, "{text}");
    let (status, text) = post(
        &db,
        ADMIN_KEY,
        batch_path,
        "dedup_span_id=1&lww_scope=user_id",
        &batch("tombstone", 3, true),
    );
    assert_eq!(status, 400, "{text}");
    assert_eq!(count_named(&db, "a_row"), 1);
    assert_eq!(count_named(&db, "b_row"), 1);

    // With the scope the tombstone is stamped `user_id=A` and deletes A's row only.
    let (status, text) = post(&db, ADMIN_KEY, batch_path, scoped, &batch("tombstone", 3, true));
    assert_eq!(status, 201, "{text}");
    assert_eq!(count_named(&db, "a_row"), 0);
    assert_eq!(count_named(&db, "b_row"), 1);

    // A span whose scope column already holds another value is refused with 400.
    let mut conflicting = json::parse(&batch("conflict", 4, false)).unwrap();
    if let JsonValue::Array(items) = &mut conflicting
        && let Some(JsonValue::Object(span)) = items.first_mut()
    {
        span.insert("user_id".into(), JsonValue::String("B".into()));
    }
    let (status, text) = post(
        &db,
        ADMIN_KEY,
        batch_path,
        scoped,
        &conflicting.to_canonical_string(),
    );
    assert_eq!(status, 400, "{text}");
    assert_eq!(count_named(&db, "conflict"), 0);
}

/// The ClickHouse HTTP form: `SETTINGS lww_scope = '...'` on `INSERT INTO spans`.
#[test]
fn clickhouse_insert_settings_lww_scope_stamps_rows_for_superusers_only() {
    let dir = DataDir::new();
    let db = dir.open();
    let insert = |token: &str, name: &str| {
        let row = BTreeMap::from([
            ("trace_id".to_string(), JsonValue::String("5c0e0000000000000000000000000009".into())),
            ("span_id".to_string(), JsonValue::String("5c0e000000000009".into())),
            ("name".to_string(), JsonValue::String(name.into())),
            ("start_ns".to_string(), JsonValue::Int(1_760_000_000_000_000_000)),
            ("end_ns".to_string(), JsonValue::Int(1_760_000_000_000_000_500)),
        ]);
        post(
            &db,
            token,
            "/",
            "",
            &format!(
                "INSERT INTO spans SETTINGS lww_scope = 'user_id=A' FORMAT JSONEachRow\n{}\n",
                JsonValue::Object(row).to_canonical_string()
            ),
        )
    };

    let (status, text) = insert(&tenant_token("B"), "ch_denied");
    assert_eq!(status, 403, "{text}");
    assert_eq!(count_named(&db, "ch_denied"), 0);

    let (status, text) = insert(ADMIN_KEY, "ch_row");
    assert_eq!(status, 200, "{text}");
    let body = JsonValue::Object(BTreeMap::from([(
        "query".to_string(),
        JsonValue::String("SELECT count() AS n FROM spans WHERE name = 'ch_row' AND user_id = 'A'".into()),
    )]));
    let (status, text) = post(&db, ADMIN_KEY, "/api/v1/query", "", &body.to_canonical_string());
    assert_eq!(status, 200, "{text}");
    let n = json::parse(&text)
        .expect("count result")
        .get("rows")
        .and_then(|r| r.as_array())
        .and_then(|r| r.first())
        .and_then(|row| row.get("n"))
        .and_then(|v| v.as_i64());
    assert_eq!(n, Some(1), "the scope fills the empty user_id: {text}");
}

#[test]
fn each_internal_shard_import_batch_is_audited() {
    let dir = DataDir::new();
    let db = dir.open();
    let before = db
        .audit_logger()
        .query_logs(100, Some("shard.import"))
        .unwrap()
        .len();
    let (status, text) = post(
        &db,
        ADMIN_KEY,
        "/api/v1/internal/shard/import",
        "dedup_span_id=1",
        &batch("imported", 1, false),
    );
    assert!((200..300).contains(&status), "import: {status} {text}");
    let events = db
        .audit_logger()
        .query_logs(100, Some("shard.import"))
        .unwrap();
    assert_eq!(events.len(), before + 1, "one audit event per import batch");
    let event = events
        .iter()
        .find(|e| e.resource == "spans=1")
        .expect("the import event names the span count");
    assert_eq!(event.outcome, "allow");
    assert!(
        !event.resource.contains("imported"),
        "the event must not carry row values"
    );
}

/// The import trusts the stamps in its batch, so it is audited before it starts. While the audit
/// log cannot be written, an import batch is refused and imports nothing. With the default
/// `--audit-on-failure fail-operation`, the request's `auth.success` record fails first, and the
/// I/O fault, which the ledger recovers from, is answered with 503. With `continue`, the request
/// gets past that record and the import's own `mutation.intent` refuses it with 500. Once the log
/// is back, the same batch records a `mutation.intent` for `shard.import` and is imported.
#[test]
fn shard_import_is_refused_while_its_audit_intent_cannot_be_written() {
    use trajectdb::security::enterprise::AuditFailurePolicy;

    let dir = DataDir::new();
    let db = dir.open();
    let import = || {
        post(
            &db,
            ADMIN_KEY,
            "/api/v1/internal/shard/import",
            "dedup_span_id=1",
            &batch("audited_import", 1, false),
        )
    };

    // Move the audit log aside and leave a directory at its path, so every append fails.
    db.audit_logger()
        .log_event("setup", "admin", "*", "test.setup", "ledger", "allow")
        .unwrap();
    let ledger = db.audit_logger().path();
    let saved = dir.0.join("audit.keep");
    std::fs::rename(&ledger, &saved).unwrap();
    std::fs::create_dir(&ledger).unwrap();
    let (gate_status, gate_text) = import();
    db.audit_logger()
        .set_failure_policy(AuditFailurePolicy::Continue);
    let (intent_status, intent_text) = import();
    db.audit_logger()
        .set_failure_policy(AuditFailurePolicy::FailOperation);
    std::fs::remove_dir(&ledger).unwrap();
    std::fs::rename(&saved, &ledger).unwrap();
    assert_eq!(gate_status, 503, "{gate_text}");
    assert!(gate_text.to_ascii_lowercase().contains("audit"), "{gate_text}");
    assert!(gate_text.contains("58030"), "{gate_text}");
    assert_eq!(intent_status, 500, "{intent_text}");
    assert!(
        intent_text.contains("audit intent unavailable"),
        "the import's own intent must refuse it: {intent_text}"
    );
    assert_eq!(count_named(&db, "audited_import"), 0, "a refused batch imports nothing");

    let (status, text) = import();
    assert!((200..300).contains(&status), "import: {status} {text}");
    assert_eq!(count_named(&db, "audited_import"), 1);
    let intents = db
        .audit_logger()
        .query_logs(100, Some("mutation.intent"))
        .unwrap();
    assert!(
        intents
            .iter()
            .any(|e| e.resource == "shard.import:spans=1" && e.outcome == "requested"),
        "missing shard.import intent: {intents:?}"
    );
}
