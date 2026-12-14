//! TRA-415: enabling whole-DB TDE on a plaintext database with `rotate_encryption_key` must
//! not leave a purge ledger in a different mode than the appends that follow a failure.
//! TRA-414: the same upgrade must re-encrypt cold-remote segments so they stay readable under
//! the key, and must refuse to start while cold segments are detached.

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use trajectdb::crypto::aead::{is_aead_envelope, KeyRing};
use trajectdb::crypto::crc32c::crc32c;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::error::Result;
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::Span;
use trajectdb::storage::object_store::{InMemoryObjectStore, ObjectStore};
use trajectdb::storage::tiering::RetentionPolicy;

const BASE_NS: u64 = 1_700_000_000_000_000_000;

struct Scratch(PathBuf);

impl Scratch {
    fn new(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!("tde_upgrade_{tag}_{}", SpanId::new_random().to_hex()));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn config(data: &Path) -> DbConfig {
    let mut cfg = DbConfig::new(data);
    cfg.auto_sketch_embeddings = false;
    cfg.async_secondary_indexing = false;
    cfg
}

fn span(user: &str, i: u64) -> Span {
    Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        name: format!("operation_{i}"),
        user_id: user.into(),
        start_ns: BASE_NS + i,
        end_ns: BASE_NS + i + 100,
        ..Span::default()
    }
}

/// `(frames, frames sealed as AEAD envelopes)` of a `tape_purges.ledger` image.
fn ledger_frames(bytes: &[u8]) -> (usize, usize) {
    assert!(bytes.starts_with(b"TPURG001"), "bad tape purge ledger header");
    let mut frames = &bytes[8..];
    let (mut total, mut sealed) = (0, 0);
    while !frames.is_empty() {
        let mut len = [0; 4];
        let mut crc = [0; 4];
        frames.read_exact(&mut len).unwrap();
        frames.read_exact(&mut crc).unwrap();
        let (record, rest) = frames.split_at(u32::from_le_bytes(len) as usize);
        assert_eq!(crc32c(record), u32::from_le_bytes(crc));
        total += 1;
        if is_aead_envelope(record) {
            sealed += 1;
        }
        frames = rest;
    }
    (total, sealed)
}

/// TRA-415: a failed segment rewrite during the upgrade (an `ENOSPC` stand-in) must leave the
/// tape purge ledger in the mode it had, and the node must stop acknowledging writes instead of
/// appending purge frames into a half-switched store.
#[test]
fn tra415_failed_upgrade_rewrite_keeps_ledger_mode_and_latches_read_only() -> Result<()> {
    let scratch = Scratch::new("tra415");
    let data = scratch.0.join("data");
    let db = TrajectDb::open(config(&data))?;
    db.ingest_spans(vec![span("alice", 1), span("bob", 2), span("carol", 3)])?;
    db.flush()?;
    db.delete_user_data("alice")?;
    db.flush()?;
    let segments = data.join("segments");
    let ledger_path = segments.join("tape_purges.ledger");
    let before = fs::read(&ledger_path)?;
    assert_eq!(ledger_frames(&before), (1, 0), "precondition: one plaintext purge frame");

    // Every unused segment id gets a directory at its temporary path, so the first staged
    // replacement write fails to create its file.
    let mut planted = Vec::new();
    for id in 1..=512u64 {
        let final_path = segments.join(format!("seg_{id:08}.tseg"));
        let tmp_path = segments.join(format!("seg_{id:08}.tseg.tmp"));
        if !final_path.exists() && !tmp_path.exists() {
            fs::create_dir(&tmp_path)?;
            planted.push(tmp_path);
        }
    }
    let rotated = db.rotate_encryption_key(1, [0x41; 32]);
    for dir in &planted {
        fs::remove_dir(dir)?;
    }
    assert!(rotated.is_err(), "the staged segment rewrite must fail");

    // The ledger was not resealed ahead of the failed rewrite.
    assert_eq!(fs::read(&ledger_path)?, before, "ledger changed although the upgrade failed");

    // No further purge (or any other write) is acknowledged into the half-switched state, and
    // the refusal names the failed upgrade, not a tape restore.
    let refused = db
        .delete_user_data("bob")
        .expect_err("a purge after the failed upgrade must be refused");
    assert!(
        refused
            .to_string()
            .contains("failed encryption key rotation or whole-DB TDE upgrade"),
        "unexpected refusal: {refused}"
    );
    assert!(db.ingest_spans(vec![span("dave", 4)]).is_err());
    assert_eq!(fs::read(&ledger_path)?, before);
    Ok(())
}

const TDE_KEY: [u8; 32] = [0x52; 32];

/// Ingest `spans`, flush them into one segment and tier that segment to the attached cold store.
fn tier_cold(db: &TrajectDb, spans: &[Span]) -> Result<()> {
    db.ingest_spans(spans.to_vec())?;
    db.flush()?;
    db.set_retention_policy(RetentionPolicy {
        policy_id: "tra414".into(),
        warm_after_secs: Some(1),
        cold_after_secs: Some(2),
        tape_after_secs: None,
        expire_after_secs: None,
        ..RetentionPolicy::default()
    })?;
    let report = db.apply_retention(None, None, Some(BASE_NS + 60 * 1_000_000_000))?;
    assert_eq!(
        report.get("moved_cold").and_then(|v| v.as_i64()),
        Some(1),
        "precondition: one segment tiered cold: {report:?}"
    );
    Ok(())
}

/// Object keys of the cold `.tseg` segments in `store`.
fn cold_segment_keys(store: &dyn ObjectStore) -> Result<Vec<String>> {
    Ok(store
        .list("cold/")?
        .into_iter()
        .filter(|k| k.ends_with(".tseg"))
        .collect())
}

fn assert_spans_readable(db: &TrajectDb, spans: &[Span]) -> Result<()> {
    for s in spans {
        let got = db.get_trace_spans(&s.trace_id)?;
        assert_eq!(got.len(), 1, "span {} must be readable", s.name);
        assert!(got[0].span_id == s.span_id, "span {} came back with another id", s.name);
        assert_eq!(got[0].name, s.name);
    }
    Ok(())
}

/// TRA-414: enabling TDE re-encrypts a plaintext cold-remote segment. The sealed copy goes to a
/// new object key, every span stays readable without a restart and after reopening with the key,
/// and the plaintext object is deleted once the whole upgrade has succeeded.
#[test]
fn tra414_upgrade_reencrypts_cold_segment_under_new_key_and_reopens() -> Result<()> {
    let scratch = Scratch::new("tra414_cold");
    let data = scratch.0.join("data");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let open = |key_ring: Option<KeyRing>| {
        let mut cfg = config(&data);
        cfg.cold_store = Some(store.clone());
        cfg.key_ring = key_ring;
        TrajectDb::open(cfg)
    };
    let spans: Vec<Span> = (1..=3).map(|i| span("alice", i)).collect();
    let db = open(None)?;
    tier_cold(&db, &spans)?;
    let plain_keys = cold_segment_keys(store.as_ref())?;
    assert_eq!(plain_keys.len(), 1, "{plain_keys:?}");
    assert_spans_readable(&db, &spans)?;

    db.rotate_encryption_key(1, TDE_KEY)?;
    assert_spans_readable(&db, &spans)?;
    let sealed_keys = cold_segment_keys(store.as_ref())?;
    assert_eq!(sealed_keys.len(), 1, "{sealed_keys:?}");
    assert_ne!(
        sealed_keys, plain_keys,
        "the sealed copy must not overwrite the plaintext object in place"
    );
    assert!(
        !store.exists(&plain_keys[0])?,
        "the replaced plaintext object must be deleted after the switch"
    );
    // The upgrade completed, so the node did not latch read-only.
    db.ingest_spans(vec![span("bob", 4)])?;
    drop(db);

    let db = open(Some(KeyRing::new(1, TDE_KEY)))?;
    assert_spans_readable(&db, &spans)?;
    Ok(())
}

/// TRA-414: with a cold segment recorded in `MANIFEST` but no cold store attached, the upgrade
/// is refused before anything changes. The node keeps no key ring, and the cold segment is
/// untouched and readable once the store is attached again.
#[test]
fn tra414_upgrade_refused_while_cold_segments_are_detached() -> Result<()> {
    let scratch = Scratch::new("tra414_detached");
    let data = scratch.0.join("data");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let attached = || {
        let mut cfg = config(&data);
        cfg.cold_store = Some(store.clone());
        TrajectDb::open(cfg)
    };
    let spans: Vec<Span> = (1..=3).map(|i| span("alice", i)).collect();
    {
        let db = attached()?;
        tier_cold(&db, &spans)?;
    }
    let plain_keys = cold_segment_keys(store.as_ref())?;
    assert_eq!(plain_keys.len(), 1, "{plain_keys:?}");

    let db = TrajectDb::open(config(&data))?;
    let refused = db
        .rotate_encryption_key(1, TDE_KEY)
        .expect_err("the upgrade must be refused while cold segments are detached");
    assert!(
        refused
            .to_string()
            .contains("cannot enable whole-DB TDE while cold segments"),
        "unexpected error: {refused}"
    );
    assert!(!db.has_key_ring(), "the refused upgrade must not install a key ring");
    drop(db);

    assert_eq!(cold_segment_keys(store.as_ref())?, plain_keys);
    let db = attached()?;
    assert_spans_readable(&db, &spans)?;
    Ok(())
}
