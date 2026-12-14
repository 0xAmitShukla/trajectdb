//! Cross-store regressions for spans written before integer identities were promoted.
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use trajectdb::codec::json::{self, JsonValue};
use trajectdb::model::eval::EvalScore;
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{ChatMessage, Span};
use trajectdb::query::compaction::RehydrateMode;
use trajectdb::storage::object_store::InMemoryObjectStore;
use trajectdb::storage::stateless_ingest::StatelessS3Config;
use trajectdb::{DbConfig, Result, TrajectDb};

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("legacy_erasure_{}", SpanId::new_random())))
    }
    fn config(&self) -> DbConfig {
        let mut cfg = DbConfig::new(self.0.join("writer"));
        cfg.copy_allowed_dir = Some(self.0.clone());
        cfg
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn legacy(trace_id: TraceId, key: &str, number: i64, text: &str) -> Span {
    let mut span = Span {
        trace_id,
        span_id: SpanId::new_random(),
        input_messages: vec![ChatMessage::new("user", text)],
        output_text: text.to_owned(),
        tool_args: "shared arguments".into(),
        ..Span::default()
    };
    span.attributes.insert(key.into(), JsonValue::Int(number));
    span
}

#[test]
fn legacy_purge_retires_hashes_and_heads_without_losing_shared_bytes() -> Result<()> {
    for flush in [false, true] {
        let f = Fixture::new();
        let db = TrajectDb::open(f.config())?;
        let trace = TraceId::new_random();
        let alice = legacy(trace, "user.id", 42, "private");
        let mut bob = legacy(trace, "user.id", 42, "survivor");
        bob.user_id = "bob".into();
        db.ingest_span(alice)?;
        let cp = db.create_replay_plan(&trace, 0)?.checkpoint;
        let head = cp.context_dag_head.unwrap();
        let row = db.get_trace_spans(&trace)?.remove(0);
        let output = row.output_blob_ref.unwrap();
        let shared = row.tool_args_ref.unwrap();
        db.record_compaction_trace_head(&trace.to_hex(), "default", head.0)?;
        if flush {
            db.flush()?;
        }
        db.ingest_span(bob)?;
        if flush {
            db.flush()?;
        }
        assert_eq!(db.query("DELETE USER '042'")?.rows[0][1], JsonValue::Int(0));
        assert_eq!(db.read_multimodal_blob(output)?, b"private");
        let result = db.query("DELETE USER '42'")?;
        assert_eq!(result.rows[0][1], JsonValue::Int(1));
        let check = |db: &TrajectDb| -> Result<()> {
            assert!(
                db.read_multimodal_blob(output).is_err(),
                "private output, flush={flush}"
            );
            assert!(db.reconstruct_messages(head).is_err());
            assert_eq!(db.read_multimodal_blob(shared)?, b"shared arguments");
            let turns = db
                .rehydrate_trajectory(&trace.to_hex(), "default", RehydrateMode::FullLossless)?
                .turns;
            assert_eq!(turns.len(), 1);
            assert_eq!(turns[0].content, "survivor");
            Ok(())
        };
        check(&db)?;
        assert_eq!(result.rows[0][3], JsonValue::Int(1));
        drop(db);
        let db = TrajectDb::open(f.config())?;
        check(&db)?;
        assert_eq!(
            db.vacuum()?
                .get("merkle_reclaim")
                .and_then(JsonValue::as_str),
            Some("reclaimed_local")
        );
        drop(db);
        check(&TrajectDb::open(f.config())?)?;
    }
    Ok(())
}

#[test]
fn legacy_purge_resolves_span_and_trace_score_owners() -> Result<()> {
    for flush in [false, true] {
        let f = Fixture::new();
        let db = TrajectDb::open(f.config())?;
        let private = TraceId::new_random();
        let mixed = TraceId::new_random();
        let victim = legacy(mixed, "enduser.id", -42, "first");
        let survivor = legacy(mixed, "fi.user.id", -43, "second");
        let score = |trace: TraceId, span: Option<SpanId>, name: &str| -> Result<EvalScore> {
            let mut score = EvalScore::from_json(&json::parse(&format!(
                r#"{{"trace_id":"{}","name":"{name}","value":1}}"#,
                trace.to_hex()
            ))?)?;
            score.span_id = span;
            Ok(score)
        };
        db.put_scores(vec![
            score(private, None, "private")?,
            score(mixed, None, "mixed")?,
            score(mixed, Some(victim.span_id), "gone")?,
            score(mixed, Some(survivor.span_id), "kept")?,
        ])?;
        db.ingest_spans(vec![
            legacy(private, "user.id", -42, "owned"),
            victim,
            survivor,
        ])?;
        if flush {
            db.flush()?;
        }
        assert_eq!(db.query("DELETE USER '-42'")?.rows[0][1], JsonValue::Int(2));
        let check = |db: &TrajectDb| -> Result<()> {
            let rows = db.query("SELECT name FROM scores ORDER BY name")?.rows;
            assert_eq!(
                rows,
                vec![
                    vec![JsonValue::String("kept".into())],
                    vec![JsonValue::String("mixed".into())]
                ]
            );
            Ok(())
        };
        check(&db)?;
        drop(db);
        check(&TrajectDb::open(f.config())?)?;
    }
    Ok(())
}

#[test]
fn legacy_user_replay_and_lagging_follower_do_not_resurrect_payloads() -> Result<()> {
    let f = Fixture::new();
    let db = TrajectDb::open(f.config())?;
    let trace = TraceId::new_random();
    db.ingest_span(legacy(trace, "enduser.id", 42, "private replay"))?;
    let output = db.get_trace_spans(&trace)?[0].output_blob_ref.unwrap();
    let follower_cfg = DbConfig::new(f.0.join("caught_up"));
    let follower = TrajectDb::open(follower_cfg.clone())?;
    follower.apply_replicated_wal_entries(db.wal_entries_since(0, 100)?)?;
    let before = db.wal_last_lsn();
    db.delete_user_data("42")?;
    follower.apply_replicated_wal_entries(db.wal_entries_since(before, 100)?)?;
    assert!(follower.read_multimodal_blob(output).is_err());
    drop(follower);
    assert!(
        TrajectDb::open(follower_cfg)?
            .read_multimodal_blob(output)
            .is_err()
    );
    for sweep in [false, true] {
        if sweep {
            db.vacuum()?;
        }
        let cfg = DbConfig::new(f.0.join(format!("lagging_{sweep}")));
        let lagging = TrajectDb::open(cfg.clone())?;
        lagging.apply_replicated_wal_entries(db.wal_entries_since(0, 1)?)?;
        assert!(lagging.read_multimodal_blob(output).is_err());
        lagging.apply_replicated_wal_entries(db.wal_entries_since(before, 100)?)?;
        drop(lagging);
        assert!(TrajectDb::open(cfg)?.get_trace_spans(&trace)?.is_empty());
    }
    Ok(())
}

#[test]
fn legacy_stateless_mixed_trace_uses_surviving_inline_head() -> Result<()> {
    let f = Fixture::new();
    let cfg = f.config().with_stateless_s3(
        Arc::new(InMemoryObjectStore::new()),
        StatelessS3Config::new("legacy", f.0.join("cache")),
    );
    let db = TrajectDb::open(cfg.clone())?;
    let trace = TraceId::new_random();
    let read = |db: &TrajectDb| {
        db.rehydrate_trajectory(&trace.to_hex(), "default", RehydrateMode::FullLossless)
    };
    db.ingest_span(legacy(trace, "user.id", 42, "private"))?;
    db.flush()?;
    db.record_compaction_trace_head(&trace.to_hex(), "default", read(&db)?.turns[0].node_hash)?;
    db.ingest_span(legacy(trace, "enduser.id", 7, "keep"))?;
    db.flush()?;
    assert_eq!(db.query("DELETE USER '42'")?.rows[0][1], JsonValue::Int(1));
    assert_eq!(read(&db)?.turns[0].content, "keep");
    drop(db);
    assert_eq!(read(&TrajectDb::open(cfg)?)?.turns[0].content, "keep");
    Ok(())
}

#[test]
fn tape_distinguishes_legacy_user_purge_from_column_equality() -> Result<()> {
    for (sql, n) in [
        ("DELETE USER '42'", 0),
        ("DELETE FROM spans WHERE user_id='42'", 1),
        ("DELETE USER '042'", 1),
    ] {
        let f = Fixture::new();
        let db = TrajectDb::open(f.config())?;
        let trace = TraceId::new_random();
        let keep = TraceId::new_random();
        db.ingest_spans(vec![
            legacy(trace, "user.id", 42, "offloaded"),
            legacy(keep, "user.id", 7, "keep"),
        ])?;
        let tape = f.0.join("archive.ttape");
        db.archive_to_tape(&tape, None, true)?;
        db.query(sql)?;
        db.flush()?;
        drop(db);
        let db = TrajectDb::open(f.config())?;
        db.restore_from_tape(tape)?;
        assert_eq!(db.get_trace_spans(&trace)?.len(), n, "{sql}");
        assert_eq!(db.get_trace_spans(&keep)?.len(), 1);
    }
    Ok(())
}
