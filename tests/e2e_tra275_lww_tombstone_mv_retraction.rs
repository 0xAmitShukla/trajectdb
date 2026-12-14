use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};
use trajectdb::storage::object_store::{InMemoryObjectStore, ObjectStore};
use trajectdb::storage::stateless_ingest::StatelessS3Config;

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

fn make_repro_span(span_hex: &str, cost: f64, ver: i64, deleted: bool) -> Span {
    let tid = TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap();
    let sid = SpanId::from_hex(span_hex).unwrap();
    let mut attrs = BTreeMap::new();
    attrs.insert("_version".into(), JsonValue::Int(ver));
    if deleted {
        attrs.insert("is_deleted".into(), JsonValue::Bool(true));
    }
    Span {
        trace_id: tid,
        span_id: sid,
        name: "llm".into(),
        kind: SpanKind::Llm,
        status: SpanStatus::Ok,
        model: "gpt-4o".into(),
        start_ns: 1_760_000_000_000_000_000,
        end_ns: 1_760_000_000_050_000_000,
        cost_usd: cost,
        attributes: attrs,
        ..Default::default()
    }
}

fn query_mv_count_sum(db: &TrajectDb) -> Vec<(String, i64, f64)> {
    let qr = db
        .query("SELECT model, countMerge(c), sumMerge(cost) FROM mv_cost GROUP BY model")
        .expect("query mv_cost");
    qr.rows
        .into_iter()
        .map(|r| {
            let m = r[0].as_str().unwrap_or("").to_string();
            let c = r[1].as_i64().unwrap_or(0);
            let s = r[2].as_f64().unwrap_or(0.0);
            (m, c, s)
        })
        .collect()
}

fn query_base_count_sum(db: &TrajectDb) -> Vec<(String, i64, f64)> {
    let qr = db
        .query("SELECT model, count(), sum(cost_usd) FROM spans GROUP BY model")
        .expect("query spans");
    qr.rows
        .into_iter()
        .map(|r| {
            let m = r[0].as_str().unwrap_or("").to_string();
            let c = r[1].as_i64().unwrap_or(0);
            let s = r[2].as_f64().unwrap_or(0.0);
            (m, c, s)
        })
        .collect()
}

#[test]
fn tra275_lww_tombstones_retract_span_mv_local_and_survive_restart() {
    let dir = TempDirGuard::new("tdb_tra275_local");
    let mv_ddl = "CREATE MATERIALIZED VIEW mv_cost ENGINE = AggregatingMergeTree() ORDER BY model \
                  AS SELECT model, countState() AS c, sumState(cost_usd) AS cost FROM spans GROUP BY model";

    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");
        db.query(mv_ddl).expect("create mv");

        // 1. Positive control: v1 ingest of 2 spans.
        db.ingest_spans_dedup(vec![
            make_repro_span("00f067aa0ba902b7", 1.0, 1, false),
            make_repro_span("00f067aa0ba902b8", 2.0, 1, false),
        ])
        .expect("ingest v1");
        assert_eq!(query_mv_count_sum(&db), vec![("gpt-4o".into(), 2, 3.0)]);
        assert_eq!(query_base_count_sum(&db), vec![("gpt-4o".into(), 2, 3.0)]);

        // 2. Tombstone b7 at v2 via ingest_spans_dedup (?dedup_span_id=1 / Kafka / NATS path).
        db.ingest_spans_dedup(vec![make_repro_span("00f067aa0ba902b7", 0.0, 2, true)])
            .expect("tombstone b7");
        assert_eq!(
            query_mv_count_sum(&db),
            vec![("gpt-4o".into(), 1, 2.0)],
            "TRA-275: MV must retract tombstoned span b7"
        );
        assert_eq!(query_base_count_sum(&db), vec![("gpt-4o".into(), 1, 2.0)]);
        assert!(
            db.mv_catalog().is_span_coverage_valid(),
            "precise LWW tombstone retraction must keep coverage_valid=true"
        );

        // 7a. Identical tombstone retry changes nothing.
        db.ingest_spans_dedup(vec![make_repro_span("00f067aa0ba902b7", 0.0, 2, true)])
            .expect("retry tombstone b7");
        assert_eq!(query_mv_count_sum(&db), vec![("gpt-4o".into(), 1, 2.0)]);

        // 7d. Higher-version live update on b8 (v3, cost 5.0) replaces prior contribution.
        db.ingest_spans_dedup(vec![make_repro_span("00f067aa0ba902b8", 5.0, 3, false)])
            .expect("update b8 to v3");
        assert_eq!(query_mv_count_sum(&db), vec![("gpt-4o".into(), 1, 5.0)]);

        // 7b. Stale tombstone (v1 after live v3) changes nothing.
        db.ingest_spans_dedup(vec![make_repro_span("00f067aa0ba902b8", 0.0, 1, true)])
            .expect("stale tombstone b8");
        assert_eq!(query_mv_count_sum(&db), vec![("gpt-4o".into(), 1, 5.0)]);
    }

    // 5. Restart and verify retracted state persists!
    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen 1");
        assert_eq!(query_mv_count_sum(&db), vec![("gpt-4o".into(), 1, 5.0)]);
        assert_eq!(query_base_count_sum(&db), vec![("gpt-4o".into(), 1, 5.0)]);

        // 4. Tombstone b8 at v4 via ingest_spans_lww_as_role (ClickHouse HTTP/TCP INSERT path).
        db.ingest_spans_lww_as_role(
            vec![make_repro_span("00f067aa0ba902b8", 0.0, 4, true)],
            None,
        )
        .expect("tombstone b8");
        assert!(
            query_mv_count_sum(&db).is_empty(),
            "TRA-275: gpt-4o group must disappear when all spans are tombstoned"
        );
        assert!(query_base_count_sum(&db).is_empty());
    }

    // Reopen again and verify empty MV persists!
    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen 2");
        assert!(query_mv_count_sum(&db).is_empty());
        assert!(query_base_count_sum(&db).is_empty());
    }
}

fn copy_tree(src: &std::path::Path, dst: &std::path::Path) {
    fs::create_dir_all(dst).expect("create copy destination");
    for entry in fs::read_dir(src).expect("read copy source") {
        let entry = entry.expect("dir entry");
        let to = dst.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_tree(&entry.path(), &to);
        } else {
            fs::copy(entry.path(), &to).expect("copy file");
        }
    }
}

/// TRA-275 closure item: a tombstone that is durable in the main WAL but whose MV
/// retraction never reached disk (crash between the WAL commit and the MV's own
/// write) must be replayed into the MV on open. Open-time replay used to skip
/// deleted spans, so the MV kept counting the deleted span forever.
#[test]
fn tra275_wal_tombstone_missed_by_mv_is_replayed_on_open() {
    let dir = TempDirGuard::new("tdb_tra275_replay");
    let bak = TempDirGuard::new("tdb_tra275_replay_bak");
    let mv_ddl = "CREATE MATERIALIZED VIEW mv_cost ENGINE = AggregatingMergeTree() ORDER BY model \
                  AS SELECT model, countState() AS c, sumState(cost_usd) AS cost FROM spans GROUP BY model";

    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");
        db.query(mv_ddl).expect("create mv");
        db.ingest_spans(vec![
            make_repro_span("00f067aa0ba902b7", 1.0, 1, false),
            make_repro_span("00f067aa0ba902b8", 2.0, 1, false),
        ])
        .expect("ingest v1");
        assert_eq!(query_mv_count_sum(&db), vec![("gpt-4o".into(), 2, 3.0)]);
        // Make the MV state and its watermark durable before the tombstone exists.
        db.flush().expect("flush");
    }

    let wm_name = "mv_watermark.lsn";
    copy_tree(&dir.0.join("mv_states"), &bak.0.join("mv_states"));
    fs::copy(dir.0.join("mv_catalog.json"), bak.0.join("mv_catalog.json"))
        .expect("back up mv_catalog.json");
    let had_wm = dir.0.join(wm_name).exists();
    if had_wm {
        fs::copy(dir.0.join(wm_name), bak.0.join(wm_name)).expect("back up mv watermark");
    }

    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen 1");
        // The plain ingest path commits the tombstone to the main WAL.
        db.ingest_spans(vec![make_repro_span("00f067aa0ba902b7", 0.0, 2, true)])
            .expect("tombstone b7");
        assert_eq!(query_mv_count_sum(&db), vec![("gpt-4o".into(), 1, 2.0)]);
        // No FLUSH: the tombstone stays in the WAL above the MV watermark.
    }

    // Roll the MV back to its pre-tombstone durable state, as if the process died after
    // the WAL commit and before the MV's retraction was written.
    fs::remove_dir_all(dir.0.join("mv_states")).expect("remove mv_states");
    copy_tree(&bak.0.join("mv_states"), &dir.0.join("mv_states"));
    fs::copy(bak.0.join("mv_catalog.json"), dir.0.join("mv_catalog.json"))
        .expect("restore mv_catalog.json");
    if had_wm {
        fs::copy(bak.0.join(wm_name), dir.0.join(wm_name)).expect("restore mv watermark");
    }

    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen 2");
        assert_eq!(
            query_mv_count_sum(&db),
            vec![("gpt-4o".into(), 1, 2.0)],
            "TRA-275: open-time WAL replay must apply the tombstone the MV missed"
        );
        assert_eq!(query_base_count_sum(&db), vec![("gpt-4o".into(), 1, 2.0)]);
    }

    // Replaying the same tombstone again on the next open changes nothing.
    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen 3");
        assert_eq!(query_mv_count_sum(&db), vec![("gpt-4o".into(), 1, 2.0)]);
    }
}

#[test]
fn tra275_lww_tombstones_retract_span_mv_stateless_s3_across_pods() {
    let pod_a_dir = TempDirGuard::new("tdb_tra275_s3_a");
    let pod_b_dir = TempDirGuard::new("tdb_tra275_s3_b");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let s3_cfg = StatelessS3Config::new("tra275-bucket", "tra275-prefix");

    let mv_ddl = "CREATE MATERIALIZED VIEW mv_cost ENGINE = AggregatingMergeTree() ORDER BY model \
                  AS SELECT model, countState() AS c, sumState(cost_usd) AS cost FROM spans GROUP BY model";

    {
        let cfg_a = DbConfig::new(&pod_a_dir.0).with_stateless_s3(Arc::clone(&store), s3_cfg.clone());
        let pod_a = TrajectDb::open(cfg_a).expect("open pod A");
        pod_a.query(mv_ddl).expect("create mv");
        pod_a
            .ingest_spans_lww(vec![
                make_repro_span("00f067aa0ba902b7", 1.0, 1, false),
                make_repro_span("00f067aa0ba902b8", 2.0, 1, false),
            ])
            .expect("ingest v1 s3");
        assert_eq!(query_mv_count_sum(&pod_a), vec![("gpt-4o".into(), 2, 3.0)]);

        pod_a
            .ingest_spans_lww(vec![make_repro_span("00f067aa0ba902b7", 0.0, 2, true)])
            .expect("tombstone b7 s3");
        assert_eq!(
            query_mv_count_sum(&pod_a),
            vec![("gpt-4o".into(), 1, 2.0)],
            "TRA-275 stateless S3 Pod A must retract b7"
        );
    }

    // Open brand-new Pod B against the same S3 store and verify MV returns 1 / 2.0!
    {
        let cfg_b = DbConfig::new(&pod_b_dir.0).with_stateless_s3(Arc::clone(&store), s3_cfg);
        let pod_b = TrajectDb::open(cfg_b).expect("open pod B");
        assert_eq!(
            query_mv_count_sum(&pod_b),
            vec![("gpt-4o".into(), 1, 2.0)],
            "TRA-275 stateless S3 Pod B must see retracted MV state"
        );
    }
}
