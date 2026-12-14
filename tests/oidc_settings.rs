//! Persistence and reopen-precedence tests for live OIDC settings (TRA-341).
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use trajectdb::codec::json::{self, JsonValue};
use trajectdb::engine::{AuthenticatedPrincipal, HttpAuthFailure};
use trajectdb::security::enterprise::base64url_encode;
use trajectdb::security::{sign_jwt_hs256, JwkKey, OidcConfig};
use trajectdb::server::{http::HttpRequest, routes::handle_request_with_principal};
use trajectdb::storage::{object_store::InMemoryObjectStore, stateless_ingest::StatelessS3Config};
use trajectdb::{DbConfig, SpanId, TrajectDb};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("settings-{}", SpanId::new_random().to_hex())))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// Repeated bytes stand in for public metadata. No key pair exists.
fn settings(label: &str) -> OidcConfig {
    let mut cfg = OidcConfig::new(format!("https://{label}.invalid"), format!("aud-{label}"));
    let bytes = [if label == "start" { 0xa5 } else { 0xb5 }; 256];
    cfg.jwks = vec![JwkKey::rsa(
        Some(label.to_owned()),
        base64url_encode(&bytes),
        "AQAB",
    )];
    cfg.allowed_algs = vec!["RS256".into()];
    cfg.role_claim = format!("groups-{label}");
    cfg.tenant_claim = format!("team-{label}");
    cfg.tenant_rls_column = "project_id".into();
    cfg.clock_skew_secs = 32;
    cfg.default_role = "example".into();
    cfg.admin_roles = vec![format!("operator-{label}")];
    cfg.write_roles = vec![format!("reviewer-{label}")];
    cfg
}

fn api(db: &TrajectDb, method: &str, body: JsonValue, status: u16) -> JsonValue {
    let principal = AuthenticatedPrincipal {
        actor: "fixture".into(),
        resolved_role: Some("fixture".into()),
        is_admin: true,
        is_superuser: true,
        can_write: true,
        tenant_scopes: vec![],
        unscoped_single_tenant: true,
        auth_method: "fixture",
        forwarding_credential: None,
    };
    let response = handle_request_with_principal(
        db,
        &HttpRequest {
            method: method.into(),
            path: "/api/v1/security/oidc".into(),
            query: String::new(),
            headers: Default::default(),
            body: body.to_canonical_string().into_bytes(),
        },
        principal,
    );
    assert_eq!(response.status, status);
    json::parse(std::str::from_utf8(&response.body).unwrap()).unwrap()
}

fn apply(db: &TrajectDb) {
    let response = api(db, "POST", settings("saved").to_public_json(), 200);
    assert_eq!(response.get("status").unwrap().as_str(), Some("configured"));
    assert_summary(db, "saved");
}

fn assert_summary(db: &TrajectDb, label: &str) {
    let response = api(db, "GET", JsonValue::Null, 200);
    assert_eq!(response.get("configured").unwrap().as_bool(), Some(true));
    assert_eq!(
        response.get("oidc"),
        Some(&settings(label).to_public_json())
    );
}

#[test]
fn saved_overrides_startup_until_reset() {
    let root = Temp::new();
    let mut cfg = DbConfig::new(&root.0);
    cfg.oidc_config = Some(settings("start"));
    {
        let db = TrajectDb::open(cfg.clone()).unwrap();
        assert_summary(&db, "start");
        apply(&db);
    }
    let db = TrajectDb::open(cfg.clone()).unwrap();
    assert_summary(&db, "saved");
    let response = api(&db, "GET", JsonValue::Null, 200);
    assert_eq!(response.get("source").unwrap().as_str(), Some("saved"));
    api(
        &db,
        "POST",
        json::parse(r#"{"reset_to_startup":true}"#).unwrap(),
        200,
    );
    assert_summary(&db, "start");
    drop(db);
    let db = TrajectDb::open(cfg).unwrap();
    assert_summary(&db, "start");
    assert_eq!(
        api(&db, "GET", JsonValue::Null, 200)
            .get("source")
            .unwrap()
            .as_str(),
        Some("startup")
    );
}

#[test]
fn rotated_keys_and_narrowed_admin_roles_survive_reopen_auth() {
    let root = Temp::new();
    let mut startup = OidcConfig::new("https://sso.example", "trajectdb-prod");
    startup.allowed_algs = vec!["HS256".into()];
    startup.hs256_secret = Some("startup-signing-secret-k1".into());
    startup.admin_roles = vec!["platform_admin".into(), "ops".into()];

    let mut rotated = OidcConfig::new("https://sso.example", "trajectdb-prod");
    rotated.allowed_algs = vec!["HS256".into()];
    rotated.hs256_secret = Some("rotated-signing-secret-k2".into());
    rotated.admin_roles = vec!["platform_admin".into()];

    let mint = |role: &str, secret: &str| {
        let claims = BTreeMap::from([
            ("iss".into(), JsonValue::String("https://sso.example".into())),
            ("aud".into(), JsonValue::String("trajectdb-prod".into())),
            ("exp".into(), JsonValue::Int(4_102_444_800)),
            ("sub".into(), JsonValue::String("alice".into())),
            ("role".into(), JsonValue::String(role.into())),
        ]);
        sign_jwt_hs256(None, &claims, secret.as_bytes())
    };
    let a1 = mint("platform_admin", "startup-signing-secret-k1");
    let o1 = mint("ops", "startup-signing-secret-k1");
    let a2 = mint("platform_admin", "rotated-signing-secret-k2");
    let o2 = mint("ops", "rotated-signing-secret-k2");

    let mut cfg = DbConfig::new(&root.0);
    cfg.api_keys = vec!["admin-bootstrap-key".into()];
    cfg.oidc_config = Some(startup);
    {
        let db = TrajectDb::open(cfg.clone()).unwrap();
        assert!(db.authenticate_http_bearer(Some(&o1)).unwrap().is_superuser);
        db.configure_oidc(rotated).unwrap();
    }
    let db = TrajectDb::open(cfg).unwrap();
    assert!(matches!(
        db.authenticate_http_bearer(Some(&a1)),
        Err(HttpAuthFailure::Unauthorized(_))
    ));
    assert!(matches!(
        db.authenticate_http_bearer(Some(&o2)),
        Err(HttpAuthFailure::Forbidden(_))
    ));
    assert!(db.authenticate_http_bearer(Some(&a2)).unwrap().is_superuser);
}

#[test]
fn startup_only_control() {
    let root = Temp::new();
    let mut cfg = DbConfig::new(&root.0);
    cfg.oidc_config = Some(settings("start"));
    for _ in 0..2 {
        let db = TrajectDb::open(cfg.clone()).unwrap();
        assert_summary(&db, "start");
    }
}

#[test]
fn api_only_reopen() {
    let root = Temp::new();
    apply(&TrajectDb::open_path(&root.0).unwrap());
    let db = TrajectDb::open_path(&root.0).unwrap();
    assert!(db.has_oidc_configured());
    assert_summary(&db, "saved");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(root.0.join("oidc_settings.bin"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}

#[test]
fn stateless_reopens_from_object_store_without_local_state() {
    let store = Arc::new(InMemoryObjectStore::new());
    let open = |dir: &Temp| {
        let mut cfg = DbConfig::new(&dir.0);
        cfg.oidc_config = Some(settings("start"));
        cfg.stateless_s3 = Some((store.clone(), StatelessS3Config::new("fixture", &dir.0)));
        TrajectDb::open(cfg).unwrap()
    };
    {
        let root = Temp::new();
        apply(&open(&root));
    }
    let root = Temp::new();
    let db = open(&root);
    assert_summary(&db, "saved");
    assert_eq!(
        api(&db, "GET", JsonValue::Null, 200)
            .get("source")
            .unwrap()
            .as_str(),
        Some("saved")
    );
    api(
        &db,
        "POST",
        json::parse(r#"{"reset_to_startup":true}"#).unwrap(),
        200,
    );
    drop(db);
    let other = Temp::new();
    assert_summary(&open(&other), "start");
}

#[test]
fn failed_save_does_not_publish() {
    let root = Temp::new();
    let mut cfg = DbConfig::new(&root.0);
    cfg.oidc_config = Some(settings("start"));
    let db = TrajectDb::open(cfg).unwrap();
    fs::create_dir(root.0.join("oidc_settings.bin")).unwrap();
    api(&db, "POST", settings("saved").to_public_json(), 500);
    assert_summary(&db, "start");
}

#[test]
fn unreadable_state_is_not_treated_as_absent() {
    let root = Temp::new();
    let mut cfg = DbConfig::new(&root.0);
    cfg.oidc_config = Some(settings("start"));
    fs::create_dir_all(&root.0).unwrap();
    fs::write(root.0.join("oidc_settings.bin"), []).unwrap();
    assert!(TrajectDb::open(cfg).is_err());
}

#[test]
fn reader_and_coordinator_resolve_the_same_local_override() {
    let root = Temp::new();
    apply(&TrajectDb::open_path(&root.0).unwrap());
    let mut cfg = DbConfig::new(&root.0).with_read_only(true);
    cfg.oidc_config = Some(settings("start"));
    let coordinator = TrajectDb::coordinator_oidc_settings(&root.0, cfg.oidc_config.clone(), None)
        .unwrap()
        .unwrap();
    assert_eq!(
        coordinator.to_public_json(),
        settings("saved").to_public_json()
    );
    let reader = TrajectDb::open(cfg).unwrap();
    assert_summary(&reader, "saved");
    api(&reader, "POST", settings("start").to_public_json(), 403);
    assert_summary(&reader, "saved");
}

#[test]
fn encrypted_mock_settings_and_redacted_responses() {
    use trajectdb::crypto::aead::KeyRing;
    let root = Temp::new();
    let mut cfg = DbConfig::new(&root.0);
    cfg.key_ring = Some(KeyRing::new(1, [0x22; 32]));
    let mut record = settings("saved");
    let marker = "not-a-credential-fixture-marker";
    record.hs256_secret = Some(marker.to_owned());
    record.jwks.push(JwkKey::hs256(
        Some("metadata-only".into()),
        marker.as_bytes(),
    ));
    {
        let db = TrajectDb::open(cfg.clone()).unwrap();
        db.configure_oidc(record).unwrap();
        let public = api(&db, "GET", JsonValue::Null, 200).to_canonical_string();
        assert!(!public.contains(marker));
        assert!(!public.contains(&base64url_encode(marker.as_bytes())));
        let blob = fs::read(root.0.join("oidc_settings.bin")).unwrap();
        for value in [marker, "operator-saved", "aud-saved"] {
            assert!(
                !blob
                    .windows(value.len())
                    .any(|window| window == value.as_bytes())
            );
        }
    }
    let db = TrajectDb::open(cfg).unwrap();
    let current = db.oidc_verifier().config_snapshot().unwrap();
    assert!(current.hs256_secret.as_deref() == Some(marker));
    assert!(current.jwks[1].k == Some(base64url_encode(marker.as_bytes())));
}

#[test]
fn object_store_primary_persists_oidc_override_for_stateless_readers() {
    use std::sync::Arc;
    use trajectdb::storage::object_store::{LocalFsObjectStore, ObjectStore};

    let root = Temp::new();
    let obj_dir = root.0.join("object_store");
    let writer_dir = root.0.join("writer_local");
    let reader_dir = root.0.join("reader_scratch");
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFsObjectStore::new(&obj_dir).unwrap());

    let mut wcfg = DbConfig::new(&writer_dir);
    wcfg.cold_store = Some(Arc::clone(&store));
    wcfg.object_store_primary = true;
    wcfg.object_store_prefix = "shared-oidc-prefix".to_string();
    wcfg.oidc_config = Some(settings("start"));
    {
        let writer = TrajectDb::open(wcfg).unwrap();
        apply(&writer);
        assert_summary(&writer, "saved");
    }

    // Separate reader scratch directory on the same object store prefix MUST load the saved override!
    let mut rcfg = DbConfig::new(&reader_dir).with_read_only(true);
    rcfg.cold_store = Some(Arc::clone(&store));
    rcfg.object_store_primary = true;
    rcfg.object_store_prefix = "shared-oidc-prefix".to_string();
    rcfg.oidc_config = Some(settings("start"));
    let reader = TrajectDb::open(rcfg).unwrap();
    assert_summary(&reader, "saved");
}
