//! TRA-369 timing checks for OIDC first sign-ins, through `authenticate_http_bearer` with signed
//! HS256 tokens (tenant claim and RLS column `project_id`).
//!
//! 1. Growth: the second block of first sign-ins takes at most 2x the first block.
//! 2. Lock hold: the worst and p99 `SELECT 1` latency while new tenants sign in does not grow
//!    from 1,000 to 10,000 known tenants by more than 4x (2 ms floor).
//!
//! The bounds hold only in optimized builds. Rust Gate runs this file in release
//! (`.github/workflows/rust-gate.yml`); debug runs use small blocks and check only the structure.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use trajectdb::codec::json::JsonValue;
use trajectdb::security::{sign_jwt_hs256, OidcConfig};
use trajectdb::{DbConfig, SpanId, SyncMode, TrajectDb};

const ISSUER: &str = "https://idp.tra369-timing.example";
const AUDIENCE: &str = "trajectdb-tra369-timing";
const SECRET: &str = "tra369-timing-hs256-secret-of-at-least-32-bytes";

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        let name = format!("tra369-timing-{}", SpanId::new_random().to_hex());
        Self(std::env::temp_dir().join(name))
    }

    /// A writer with HS256 OIDC configured. Windows cannot write the OIDC settings file
    /// owner-only, so saving a symmetric secret there needs an encryption key ring.
    fn open_with_oidc(&self) -> TrajectDb {
        let mut config = DbConfig::new(&self.0);
        config.wal_sync_mode = SyncMode::Buffered;
        if cfg!(windows) {
            config.key_ring = Some(trajectdb::crypto::aead::KeyRing::new(1, [0x69; 32]));
        }
        let db = TrajectDb::open(config).unwrap();
        let mut oidc = OidcConfig::new(ISSUER, AUDIENCE);
        oidc.allowed_algs = vec!["HS256".into()];
        oidc.hs256_secret = Some(SECRET.into());
        oidc.tenant_claim = "project_id".into();
        oidc.tenant_rls_column = "project_id".into();
        db.configure_oidc(oidc).unwrap();
        db
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn signed_token(tenant: usize) -> String {
    let exp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3600;
    let mut claims = BTreeMap::new();
    claims.insert("iss".to_string(), JsonValue::String(ISSUER.into()));
    claims.insert("aud".to_string(), JsonValue::String(AUDIENCE.into()));
    claims.insert("sub".to_string(), JsonValue::String(format!("user-{tenant}")));
    claims.insert("exp".to_string(), JsonValue::Int(exp as i64));
    claims.insert("role".to_string(), JsonValue::String("viewer".into()));
    claims.insert(
        "project_id".to_string(),
        JsonValue::String(format!("org-{tenant}")),
    );
    sign_jwt_hs256(None, &claims, SECRET.as_bytes())
}

fn sign_in(db: &TrajectDb, tenant: usize, token: &str) {
    let principal = db
        .authenticate_http_bearer(Some(token))
        .unwrap_or_else(|e| panic!("signed token for tenant {tenant} rejected: {e:?}"));
    assert_eq!(
        principal.tenant_scopes,
        [format!("rls:project_id=org-{tenant}")]
    );
    assert!(principal.resolved_role.is_some());
}

#[test]
fn signed_token_onboarding_growth() {
    let n = if cfg!(debug_assertions) { 50 } else { 5000 };
    let dir = Directory::new();
    let db = dir.open_with_oidc();
    // Sign every token before timing, so only authentication is measured.
    let tokens: Vec<String> = (0..2 * n).map(signed_token).collect();
    let run = |range: std::ops::Range<usize>| {
        let start = Instant::now();
        for tenant in range {
            sign_in(&db, tenant, &tokens[tenant]);
        }
        start.elapsed()
    };
    let first = run(0..n);
    let second = run(n..2 * n);
    eprintln!(
        "signed first sign-ins, two blocks of {n}: {first:?} / {second:?}; ratio {:.2}",
        second.as_secs_f64() / first.as_secs_f64()
    );
    assert_eq!(db.list_roles().unwrap().len(), 2 * n);
    if !cfg!(debug_assertions) {
        assert!(
            second <= first * 2,
            "the second block of {n} first sign-ins took {second:?}, more than 2x the first \
             block's {first:?}"
        );
    }
}

#[test]
fn signed_onboarding_query_latency() {
    let (thresholds, count) = if cfg!(debug_assertions) {
        ([20, 100], 20)
    } else {
        ([1000, 10000], 200)
    };
    let dir = Directory::new();
    let db = dir.open_with_oidc();
    let total = thresholds[1] + count;
    let tokens: Vec<String> = (0..total).map(signed_token).collect();
    let mut next = 0;
    let mut worst_max = Vec::new();
    let mut worst_p99 = Vec::new();
    for threshold in thresholds {
        while next < threshold {
            sign_in(&db, next, &tokens[next]);
            next += 1;
        }
        let gate = Barrier::new(2);
        let done = AtomicBool::new(false);
        let queries = AtomicUsize::new(0);
        let mut samples = thread::scope(|scope| {
            let worker = scope.spawn(|| {
                db.query("SELECT 1").unwrap();
                gate.wait();
                let mut elapsed = Vec::new();
                loop {
                    let start = Instant::now();
                    db.query("SELECT 1").unwrap();
                    elapsed.push(start.elapsed().as_micros());
                    queries.fetch_add(1, Ordering::Release);
                    if done.load(Ordering::Acquire) {
                        break;
                    }
                }
                elapsed
            });
            gate.wait();
            // Wait for a new query before each sign-in and after the last one, so every
            // sign-in is bracketed by queries. A finished (panicked) worker ends the wait, and
            // join below reports its panic.
            let wait_for_query = |seen: usize| {
                while queries.load(Ordering::Acquire) == seen && !worker.is_finished() {
                    thread::yield_now();
                }
                queries.load(Ordering::Acquire)
            };
            let mut seen = wait_for_query(0);
            for _ in 0..count {
                sign_in(&db, next, &tokens[next]);
                next += 1;
                seen = wait_for_query(seen);
            }
            done.store(true, Ordering::Release);
            worker.join().unwrap()
        });
        samples.sort_unstable();
        assert!(
            samples.len() >= count,
            "only {} queries ran during {count} sign-ins at {threshold} tenants",
            samples.len()
        );
        let max = *samples.last().unwrap();
        let p99 = samples[(samples.len() * 99 / 100).min(samples.len() - 1)];
        eprintln!(
            "signed, at {threshold}, {count} new tenants: {} queries; p99={p99}us max={max}us",
            samples.len()
        );
        worst_max.push(max);
        worst_p99.push(p99);
    }
    assert_eq!(db.list_roles().unwrap().len(), next);
    if !cfg!(debug_assertions) {
        let floor = Duration::from_millis(2).as_micros();
        let base_max = worst_max[0].max(floor);
        assert!(
            worst_max[1] <= base_max * 4,
            "worst query latency grew from {}us to {}us",
            worst_max[0],
            worst_max[1]
        );
        let base_p99 = worst_p99[0].max(floor);
        assert!(
            worst_p99[1] <= base_p99 * 4,
            "p99 query latency grew from {}us to {}us",
            worst_p99[0],
            worst_p99[1]
        );
    }
}
