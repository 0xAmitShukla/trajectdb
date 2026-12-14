use std::fs;
use std::path::PathBuf;

use trajectdb::codec::{json, varint};
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::eval::EvalScore;
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::Span;
use trajectdb::storage::wal::{SyncMode, WalRecordType, WriteAheadLog};

const SC_MV_DDL: &str = "CREATE MATERIALIZED VIEW sc_mv ENGINE = AggregatingMergeTree() ORDER BY name \
                         AS SELECT name, countState() AS c, sumState(value_num) AS s FROM scores GROUP BY name";

fn post_score(db: &TrajectDb, raw: &str) {
    let v = json::parse(raw).expect("parse score json");
    db.ingest_score_json_as_role(&[v], None)
        .expect("ingest score");
}

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let p = std::env::temp_dir().join(format!("{prefix}_{}", SpanId::new_random().to_hex()));
        let _ = fs::create_dir_all(&p);
        Self(p)
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn query_sc_mv(db: &TrajectDb) -> (i64, f64) {
    let qr = db
        .query("SELECT name, countMerge(c), sumMerge(s) FROM sc_mv WHERE name = 'correctness' GROUP BY name")
        .expect("query sc_mv");
    assert_eq!(qr.rows.len(), 1, "expected 1 row in sc_mv, got {:?}", qr.rows);
    (
        qr.rows[0][1].as_i64().unwrap(),
        qr.rows[0][2].as_f64().unwrap(),
    )
}

fn query_base_scores(db: &TrajectDb) -> (i64, f64) {
    let qr = db
        .query("SELECT count(), sum(value_num) FROM scores WHERE name = 'correctness'")
        .expect("query base scores");
    assert_eq!(qr.rows.len(), 1);
    (
        qr.rows[0][0].as_i64().unwrap(),
        qr.rows[0][1].as_f64().unwrap(),
    )
}

#[test]
fn tra310_score_mv_retracts_regrades_retries_deletes_and_survives_restart() {
    let dir = TempDirGuard::new("tdb_tra310");
    let mv_ddl = "CREATE MATERIALIZED VIEW sc_mv ENGINE = AggregatingMergeTree() ORDER BY name \
                  AS SELECT name, countState() AS c, sumState(value_num) AS s FROM scores GROUP BY name";

    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");
        db.query(mv_ddl).expect("create sc_mv");

        // 1. Re-grade s1: 0.2 -> 0.9.
        post_score(
            &db,
            r#"{"score_id":"s1","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","name":"correctness","value":0.2}"#,
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
        post_score(
            &db,
            r#"{"score_id":"s1","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","name":"correctness","value":0.9}"#,
        );
        let (mc, ms) = query_sc_mv(&db);
        assert_eq!(mc, 1, "regrade must not increment count");
        assert!((ms - 0.9).abs() < 1e-6, "regrade sum must be 0.9, got {ms}");

        // 2. Post s2=0.5, then delete s2 with is_deleted=true.
        post_score(
            &db,
            r#"{"score_id":"s2","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","name":"correctness","value":0.5}"#,
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
        post_score(
            &db,
            r#"{"score_id":"s2","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","name":"correctness","is_deleted":true}"#,
        );
        let (mc, ms) = query_sc_mv(&db);
        let (bc, bs) = query_base_scores(&db);
        assert_eq!(mc, bc);
        assert_eq!(mc, 1);
        assert!((ms - 0.9).abs() < 1e-6);
        assert!((bs - 0.9).abs() < 1e-6);

        // 3. Posting s1=0.9 again leaves view at 1, 0.9.
        post_score(
            &db,
            r#"{"score_id":"s1","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","name":"correctness","value":0.9}"#,
        );
        let (mc, ms) = query_sc_mv(&db);
        assert_eq!(mc, 1);
        assert!((ms - 0.9).abs() < 1e-6);
    }

    // 4a. Reopen from WAL replay.
    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen 1");
        let (mc, ms) = query_sc_mv(&db);
        assert_eq!(mc, 1);
        assert!((ms - 0.9).abs() < 1e-6);

        // Flush MV checkpoint + SST spill.
        db.mv_catalog().flush().expect("flush mv");
    }

    // 4b. Reopen after MV checkpoint.
    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen 2");
        let (mc, ms) = query_sc_mv(&db);
        assert_eq!(mc, 1);
        assert!((ms - 0.9).abs() < 1e-6);
    }
}

#[test]
fn tra310_positive_control_three_distinct_scores_and_populate() {
    let dir = TempDirGuard::new("tdb_tra310_ctrl");
    let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");
    db.query(
        "CREATE MATERIALIZED VIEW sc_mv ENGINE = AggregatingMergeTree() ORDER BY name \
         AS SELECT name, countState() AS c, sumState(value_num) AS s FROM scores GROUP BY name",
    )
    .expect("create sc_mv");

    post_score(
        &db,
        r#"{"score_id":"a","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","name":"correctness","value":0.2}"#,
    );
    post_score(
        &db,
        r#"{"score_id":"b","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","name":"correctness","value":0.9}"#,
    );
    post_score(
        &db,
        r#"{"score_id":"c","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","name":"correctness","value":0.5}"#,
    );

    let (mc, ms) = query_sc_mv(&db);
    let (bc, bs) = query_base_scores(&db);
    assert_eq!(mc, 3);
    assert_eq!(bc, 3);
    assert!((ms - 1.6).abs() < 1e-6);
    assert!((bs - 1.6).abs() < 1e-6);

    // POPULATE view must also track LWW state so a subsequent re-grade retracts cleanly.
    db.query(
        "CREATE MATERIALIZED VIEW sc_pop ENGINE = AggregatingMergeTree() ORDER BY name POPULATE \
         AS SELECT name, countState() AS c, sumState(value_num) AS s FROM scores GROUP BY name",
    )
    .expect("create sc_pop");
    std::thread::sleep(std::time::Duration::from_millis(2));
    post_score(
        &db,
        r#"{"score_id":"a","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","name":"correctness","value":1.2}"#,
    );
    let qr_pop = db
        .query("SELECT name, countMerge(c), sumMerge(s) FROM sc_pop WHERE name = 'correctness' GROUP BY name")
        .expect("query sc_pop");
    assert_eq!(qr_pop.rows[0][1].as_i64().unwrap(), 3);
    assert!((qr_pop.rows[0][2].as_f64().unwrap() - 2.6).abs() < 1e-6);
}

#[test]
fn tra310_scoped_regrade_retracts_legacy_unscoped_score_from_mv() {
    let dir = TempDirGuard::new("tdb_tra310_legacy");
    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");
        db.query(
            "CREATE MATERIALIZED VIEW sc_mv ENGINE = AggregatingMergeTree() ORDER BY name \
             AS SELECT name, countState() AS c, sumState(value_num) AS s FROM scores GROUP BY name",
        )
        .expect("create sc_mv");

        // s1 first without a project, then re-graded with one.
        post_score(
            &db,
            r#"{"score_id":"s1","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","name":"correctness","value":0.2}"#,
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
        post_score(
            &db,
            r#"{"score_id":"s1","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","name":"correctness","project_id":"acme","value":0.9}"#,
        );
        let (bc, bs) = query_base_scores(&db);
        let (mc, ms) = query_sc_mv(&db);
        assert_eq!(bc, 1);
        assert!((bs - 0.9).abs() < 1e-6, "base sum must be 0.9, got {bs}");
        assert_eq!(mc, bc, "the legacy unscoped score must be retracted from the view");
        assert!((ms - 0.9).abs() < 1e-6, "view sum must be 0.9, got {ms}");
    }

    let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen");
    let (mc, ms) = query_sc_mv(&db);
    assert_eq!(mc, 1);
    assert!((ms - 0.9).abs() < 1e-6, "view sum after reopen must be 0.9, got {ms}");
}

fn assert_view_matches_base(db: &TrajectDb, phase: &str) {
    let (bc, bs) = query_base_scores(db);
    let (mc, ms) = query_sc_mv(db);
    assert_eq!(bc, 1, "{phase}: base count");
    assert!((bs - 0.9).abs() < 1e-6, "{phase}: base sum must be 0.9, got {bs}");
    assert_eq!(mc, bc, "{phase}: view count must equal scores count");
    assert!((ms - 0.9).abs() < 1e-6, "{phase}: view sum must be 0.9, got {ms}");
}

#[test]
fn tra310_delete_user_retracts_linked_scores_from_score_mv() {
    let dir = TempDirGuard::new("tdb_tra310_delete_user");
    let victim_trace = TraceId::new_random();
    let victim_span = SpanId::new_random();
    let other_trace = TraceId::new_random();
    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");
        db.query(SC_MV_DDL).expect("create sc_mv");
        db.ingest_spans(vec![Span {
            trace_id: victim_trace,
            span_id: victim_span,
            user_id: "u1".into(),
            name: "n1".into(),
            start_ns: 1,
            end_ns: 2,
            ..Default::default()
        }])
        .expect("ingest u1 span");
        // Linked to u1's span: erased by DELETE USER.
        post_score(
            &db,
            &format!(
                r#"{{"score_id":"linked","trace_id":"{}","span_id":"{}","name":"correctness","value":0.4}}"#,
                victim_trace.to_hex(),
                victim_span.to_hex()
            ),
        );
        // Control on a trace with no u1 span: must survive.
        post_score(
            &db,
            &format!(
                r#"{{"score_id":"keep","trace_id":"{}","name":"correctness","value":0.9}}"#,
                other_trace.to_hex()
            ),
        );
        let (mc, ms) = query_sc_mv(&db);
        assert_eq!(mc, 2);
        assert!((ms - 1.3).abs() < 1e-6);

        db.delete_user_data("u1").expect("delete user");
        assert_view_matches_base(&db, "after DELETE USER");
    }
    let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen");
    assert_view_matches_base(&db, "after reopen");
    db.mv_catalog().flush().expect("flush mv");
    drop(db);
    let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen after checkpoint");
    assert_view_matches_base(&db, "after MV checkpoint");
}

#[test]
fn tra310_live_purge_trace_retracts_scores_from_score_mv() {
    let dir = TempDirGuard::new("tdb_tra310_purge_live");
    let victim_trace = TraceId::new_random();
    let other_trace = TraceId::new_random();
    let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");
    db.query(SC_MV_DDL).expect("create sc_mv");
    post_score(
        &db,
        &format!(
            r#"{{"score_id":"victim","trace_id":"{}","name":"correctness","value":0.4}}"#,
            victim_trace.to_hex()
        ),
    );
    post_score(
        &db,
        &format!(
            r#"{{"score_id":"keep","trace_id":"{}","name":"correctness","value":0.9}}"#,
            other_trace.to_hex()
        ),
    );
    db.purge_trace(&victim_trace).expect("purge trace");
    assert_view_matches_base(&db, "after PURGE TRACE");
    drop(db);
    let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen");
    assert_view_matches_base(&db, "after reopen");
}

/// Crash after the `GdprPurgeTrace` WAL record but before the live score-MV retraction:
/// open-time replay must retract the purged scores from the view.
#[test]
fn tra310_gdpr_purge_trace_replay_retracts_scores_from_score_mv() {
    let dir = TempDirGuard::new("tdb_tra310_purge_replay");
    let victim_trace = TraceId::new_random();
    let other_trace = TraceId::new_random();
    let victim_json = format!(
        r#"{{"score_id":"victim","trace_id":"{}","name":"correctness","value":0.4,"version_ns":100}}"#,
        victim_trace.to_hex()
    );
    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");
        db.query(SC_MV_DDL).expect("create sc_mv");
        post_score(&db, &victim_json);
        post_score(
            &db,
            &format!(
                r#"{{"score_id":"keep","trace_id":"{}","name":"correctness","value":0.9}}"#,
                other_trace.to_hex()
            ),
        );
        let (mc, _) = query_sc_mv(&db);
        assert_eq!(mc, 2);
    }

    // Append the V3 purge record a live `purge_trace` writes, as if the process died right
    // after it: `V3\0`, varint floor, varint-length target, then per key a varint
    // (version - floor) and a varint-length composite key (`1:` = score namespace).
    let victim_key = EvalScore::from_json(&json::parse(&victim_json).expect("parse victim"))
        .expect("victim score")
        .lsm_key();
    let floor: u64 = 1_000;
    let target = victim_trace.to_hex();
    let composite = format!("1:{victim_key}");
    let mut payload = b"V3\0".to_vec();
    varint::encode_u64(floor, &mut payload);
    varint::encode_u64(target.len() as u64, &mut payload);
    payload.extend_from_slice(target.as_bytes());
    varint::encode_u64(0, &mut payload);
    varint::encode_u64(composite.len() as u64, &mut payload);
    payload.extend_from_slice(composite.as_bytes());
    {
        let (mut wal, _, _) = WriteAheadLog::open(dir.0.join("wal"), 1 << 20, SyncMode::Always)
            .expect("open wal");
        wal.append(WalRecordType::GdprPurgeTrace, &payload)
            .expect("append purge record");
    }

    let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen after crash");
    assert_view_matches_base(&db, "after purge replay");
    drop(db);
    let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("second reopen");
    assert_view_matches_base(&db, "after second replay");
}
