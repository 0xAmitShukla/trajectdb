//! Regression tests for backup/restore of offloaded tape archives, date/interval
//! arithmetic in SELECT and UPDATE, and pre-execution expression depth enforcement.

use std::fs;
use std::path::PathBuf;

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::Span;
use trajectdb::storage::backup::{create_backup, restore_backup, verify_backup};

struct DirGuard(PathBuf);

impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!(
        "trajectdb_reg_{tag}_{}",
        SpanId::new_random().to_hex()
    ));
    fs::create_dir_all(&p).unwrap();
    p
}

#[test]
fn backup_and_restore_preserves_offloaded_tape_archives_inplace_and_cross_dir() {
    let g = DirGuard(temp_dir("tape_backup_restore"));
    let data_dir = g.0.join("db_primary");
    let backup_dir = g.0.join("external_snap");
    let fresh_dir = g.0.join("db_restored");
    let tape_file = data_dir.join("backups").join("offload.ttape");

    let tid = TraceId::new_random();
    {
        let mut cfg = DbConfig::new(&data_dir);
        cfg.auto_sketch_embeddings = false;
        let db = TrajectDb::open(cfg).unwrap();
        let batch: Vec<Span> = (0..120u64)
            .map(|i| Span {
                trace_id: tid,
                span_id: SpanId::new_random(),
                name: format!("offloaded_span_{i}"),
                start_ns: 1_700_000_000_000_000_000 + i,
                end_ns: 1_700_000_000_000_000_001 + i,
                ..Span::default()
            })
            .collect();
        db.ingest_spans(batch).unwrap();
        db.flush().unwrap();
        fs::create_dir_all(data_dir.join("backups")).unwrap();
        db.query(&format!(
            "ARCHIVE TO TAPE '{}' OFFLOAD",
            tape_file.display()
        ))
        .unwrap();
        assert!(tape_file.is_file(), "offload tape file must exist");
    }

    // 1. Create and verify backup — must capture backups/offload.ttape and verify cleanly.
    let rep = create_backup(&data_dir, &backup_dir).unwrap();
    assert!(rep.files_copied >= 2);
    assert!(
        backup_dir.join("backups").join("offload.ttape").is_file(),
        "backup must include offloaded tape archive"
    );
    verify_backup(&backup_dir).unwrap();

    // 2. In-place restore over data_dir must preserve backups/offload.ttape after swapping old_dir.
    restore_backup(&backup_dir, &data_dir).unwrap();
    assert!(
        tape_file.is_file(),
        "in-place restore must preserve backups/offload.ttape"
    );
    {
        let mut cfg = DbConfig::new(&data_dir);
        cfg.auto_sketch_embeddings = false;
        let db = TrajectDb::open(cfg).unwrap();
        db.query(&format!("RESTORE FROM TAPE '{}'", tape_file.display()))
            .unwrap();
        let qr = db.query("SELECT count(*) AS cnt FROM spans").unwrap();
        assert_eq!(qr.rows[0][0], JsonValue::Int(120));
    }

    // 3. Cross-directory restore after original data_dir is removed must rewrite TIER_MANIFEST
    //    tape_path and allow full span recovery from the restored tape.
    fs::remove_dir_all(&data_dir).unwrap();
    restore_backup(&backup_dir, &fresh_dir).unwrap();
    let fresh_tape = fresh_dir.join("backups").join("offload.ttape");
    assert!(fresh_tape.is_file(), "cross-dir restore must include tape");
    let tier_txt = fs::read_to_string(fresh_dir.join("TIER_MANIFEST.json")).unwrap();
    assert!(
        tier_txt.contains(&fresh_tape.to_string_lossy().to_string()),
        "restored TIER_MANIFEST.json must point tape_path at restored directory"
    );
    {
        let mut cfg = DbConfig::new(&fresh_dir);
        cfg.auto_sketch_embeddings = false;
        let db = TrajectDb::open(cfg).unwrap();
        db.query(&format!("RESTORE FROM TAPE '{}'", fresh_tape.display()))
            .unwrap();
        let qr = db.query("SELECT count(*) AS cnt FROM spans").unwrap();
        assert_eq!(qr.rows[0][0], JsonValue::Int(120));
    }

    // 4. Removing the tape file from backup_dir must cause verify_backup to fail.
    fs::remove_file(backup_dir.join("backups").join("offload.ttape")).unwrap();
    assert!(
        verify_backup(&backup_dir).is_err(),
        "verify_backup must fail when offloaded tape file is missing"
    );
}

#[test]
fn date_interval_arithmetic_works_in_select_and_update() {
    let g = DirGuard(temp_dir("date_interval"));
    let mut cfg = DbConfig::new(&g.0);
    cfg.auto_sketch_embeddings = false;
    let db = TrajectDb::open(cfg).unwrap();

    db.query("CREATE TABLE events (id Int64, d Date)").unwrap();
    db.query("INSERT INTO events (id, d) VALUES (1, DATE '2026-01-10')")
        .unwrap();

    let add_res = db
        .query("SELECT d + INTERVAL 1 DAY AS next_day, d - INTERVAL 2 DAY AS prev_day FROM events")
        .unwrap();
    assert_eq!(add_res.rows[0][0], JsonValue::String("2026-01-11".into()));
    assert_eq!(add_res.rows[0][1], JsonValue::String("2026-01-08".into()));

    db.query("UPDATE events SET d = d + INTERVAL 1 DAY WHERE id = 1")
        .unwrap();
    let after = db.query("SELECT d FROM events WHERE id = 1").unwrap();
    assert_eq!(after.rows[0][0], JsonValue::String("2026-01-11".into()));
}

#[test]
fn deeply_nested_expression_fails_query_instead_of_silently_deleting_rows() {
    let g = DirGuard(temp_dir("deep_expr_delete"));
    let mut cfg = DbConfig::new(&g.0);
    cfg.auto_sketch_embeddings = false;
    let db = TrajectDb::open(cfg).unwrap();

    db.query("CREATE TABLE items (id Int64, val Int64)")
        .unwrap();
    db.query("INSERT INTO items (id, val) VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();

    // Mix additive chain (127 deep, accepted by parser binary-chain loop with O(1) stack)
    // inside 4 nested unary negations so combined AST depth (132) exceeds MAX_EVAL_DEPTH (128).
    let mut inner = String::from("val");
    for _ in 0..127 {
        inner.push_str(" + 1");
    }
    let mut deep_expr = format!("({inner})");
    for _ in 0..4 {
        deep_expr = format!("-({deep_expr})");
    }
    let sql = format!("DELETE FROM items WHERE ({deep_expr}) IS NULL");
    let res = db.query(&sql);
    assert!(
        res.is_err(),
        "over-deep WHERE expression must fail with an explicit error, got: {res:?}"
    );

    let count = db.query("SELECT count(*) AS cnt FROM items").unwrap();
    assert_eq!(
        count.rows[0][0],
        JsonValue::Int(3),
        "failed over-deep DELETE must leave all rows intact"
    );
}
