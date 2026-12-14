//! TRA-415: enabling whole-DB TDE on a plaintext database with `rotate_encryption_key` must
//! not leave a purge ledger in a different mode than the appends that follow a failure.

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use trajectdb::crypto::aead::is_aead_envelope;
use trajectdb::crypto::crc32c::crc32c;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::error::Result;
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::Span;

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

    // No further purge (or any other write) is acknowledged into the half-switched state.
    assert!(db.delete_user_data("bob").is_err());
    assert!(db.ingest_spans(vec![span("dave", 4)]).is_err());
    assert_eq!(fs::read(&ledger_path)?, before);
    Ok(())
}
