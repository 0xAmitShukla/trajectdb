use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};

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

fn make_span(idx: u64, tenant: Option<&str>, model: &str, start_ns: u64, cost: f64) -> Span {
    let mut attrs = BTreeMap::new();
    if let Some(t) = tenant {
        attrs.insert("project_id".into(), JsonValue::String(t.into()));
    }
    let mut tb = [0u8; 16];
    tb[0..8].copy_from_slice(&(idx + 1).to_be_bytes());
    let mut sb = [0u8; 8];
    sb.copy_from_slice(&(idx + 1).to_be_bytes());
    Span {
        trace_id: TraceId(tb),
        span_id: SpanId(sb),
        name: "llm".into(),
        kind: SpanKind::Llm,
        status: SpanStatus::Ok,
        model: model.into(),
        start_ns,
        end_ns: start_ns + 10_000,
        cost_usd: cost,
        attributes: attrs,
        ..Default::default()
    }
}

#[test]
fn tra279_rolling_retention_evicts_old_buckets_and_overflow_rejects_reads() {
    let dir = TempDirGuard::new("tdb_tra279_retention");
    let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");

    // 1. MAX_GROUPS 100, 200 consecutive minutes -> keeps newest 100 minutes (100..199).
    db.query(
        "CREATE ROLLUP VIEW per_min BUCKET 60s GROUP BY model \
         METRICS COUNT, SUM(cost_usd) MAX_GROUPS 100",
    )
    .expect("create per_min");

    let base_ns = 1_760_000_040_000_000_000u64; // aligned to 60s
    let min_ns = 60_000_000_000u64;
    let spans: Vec<Span> = (0..200u64)
        .map(|m| make_span(m, None, "gpt-x", base_ns + m * min_ns + 1_000, 1.0))
        .collect();
    db.ingest_spans(spans).expect("ingest 200 minutes");

    let qr = db
        .query("SELECT * FROM rollup('per_min')")
        .expect("query per_min");
    assert_eq!(qr.rows.len(), 100, "must retain 100 newest minutes");
    let newest_bucket = (base_ns + 199 * min_ns) as i64;
    let oldest_retained = (base_ns + 100 * min_ns) as i64;
    let buckets: Vec<i64> = qr
        .rows
        .iter()
        .filter_map(|r| r[0].as_i64())
        .collect();
    assert!(
        buckets.contains(&newest_bucket),
        "newest minute {newest_bucket} must be present in rollup('per_min')"
    );
    assert!(
        buckets.contains(&oldest_retained),
        "oldest retained minute {oldest_retained} must be present"
    );
    assert!(
        !buckets.contains(&(base_ns as i64)),
        "evicted oldest minute {base_ns} must be gone"
    );

    // 2. Single-bucket overflow (MAX_GROUPS 5, 10 distinct models in same minute) MUST reject reads.
    db.query(
        "CREATE ROLLUP VIEW overflow_v BUCKET 60s GROUP BY model \
         METRICS COUNT MAX_GROUPS 5",
    )
    .expect("create overflow_v");
    let same_min: Vec<Span> = (0..10u64)
        .map(|i| make_span(1_000 + i, None, &format!("m-{i}"), base_ns + 250 * min_ns + 5_000, 1.0))
        .collect();
    db.ingest_spans(same_min).expect("ingest overflow batch");
    let err = db
        .query("SELECT * FROM rollup('overflow_v')")
        .expect_err("overflowed rollup view must reject incomplete reads");
    assert!(
        err.to_string().contains("incomplete") || err.to_string().contains("MAX_GROUPS"),
        "expected incomplete/MAX_GROUPS error, got: {err}"
    );
}

#[test]
fn tra279_checkpoint_cadence_unrelated_tenant_and_crash_wal_replay() {
    let dir = TempDirGuard::new("tdb_tra279_ckpt");
    let timv_path = dir.0.join("streaming").join("incremental_mvs.timv");
    let base_ns = 1_760_000_040_000_000_000u64;

    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");
        // Create tenant-scoped rollup view for `tenant-a` only.
        let def = trajectdb::streaming::incremental_mv::RollupViewDef {
            name: "ta_min".into(),
            tenant_id: "tenant-a".into(),
            time_bucket_ns: 60_000_000_000,
            group_by_fields: vec!["model".into()],
            where_filters: Vec::new(),
            metrics: vec![
                trajectdb::streaming::incremental_mv::RollupMetricSpec::count(),
                trajectdb::streaming::incremental_mv::RollupMetricSpec::sum("cost_usd"),
            ],
            max_groups_per_view: 100_000,
            created_ns: 1,
        };
        db.create_rollup_view(def).expect("create tenant-a view");
        let ino_before = fs::metadata(&timv_path).expect("timv exists").ino();

        // 3. Spans from `tenant-b` (no rollup view) MUST NOT rewrite `incremental_mvs.timv` at all.
        for i in 0..10u64 {
            db.ingest_spans(vec![make_span(
                i,
                Some("tenant-b"),
                "gpt-4o",
                base_ns + 1_000,
                1.0,
            )])
            .expect("ingest tenant-b");
        }
        let ino_after_tb = fs::metadata(&timv_path).expect("timv exists").ino();
        assert_eq!(
            ino_before, ino_after_tb,
            "unrelated tenant ingest must not rewrite incremental_mvs.timv"
        );

        // 2. 150 single-span ingests for `tenant-a` must NOT rewrite `.timv` 150 times (cadence=64).
        let mut rewrites = 0usize;
        let mut prev_ino = ino_after_tb;
        for i in 0..150u64 {
            db.ingest_spans(vec![make_span(
                100 + i,
                Some("tenant-a"),
                if i % 2 == 0 { "m1" } else { "m2" },
                base_ns + 1_000,
                2.0,
            )])
            .expect("ingest tenant-a");
            let cur_ino = fs::metadata(&timv_path).expect("timv exists").ino();
            if cur_ino != prev_ino {
                rewrites += 1;
                prev_ino = cur_ino;
            }
        }
        assert!(
            rewrites <= 5,
            "expected <= 5 checkpoint rewrites for 150 batches (cadence 64), got {rewrites}"
        );
        // Note: batches 129..150 (22 spans) are NOT yet checkpointed to `.timv` — only in main WAL!
    }

    // 5. Reopen without flush (simulating crash / kill -9): WAL replay must restore ALL 150 spans!
    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen after crash");
        let res = db
            .query_rollup_view("ta_min", "tenant-a", None, None)
            .expect("query ta_min after reopen");
        let cnt_col = res
            .columns
            .iter()
            .position(|c| c == "count")
            .expect("count col");
        let sum_col = res
            .columns
            .iter()
            .position(|c| c == "sum_cost_usd")
            .expect("sum_cost_usd col");
        let total_cnt: u64 = res
            .rows
            .iter()
            .filter_map(|r| r[cnt_col].as_u64())
            .sum();
        let total_sum: f64 = res
            .rows
            .iter()
            .filter_map(|r| r[sum_col].as_f64())
            .sum();
        assert_eq!(total_cnt, 150, "WAL replay must recover all 150 spans");
        assert!(
            (total_sum - 300.0).abs() < 1e-6,
            "WAL replay must recover exact sum 300.0, got {total_sum}"
        );
    }
}

#[test]
fn tra279_late_key_on_oldest_bucket_does_not_poison_and_retained_window_reads() {
    let dir = TempDirGuard::new("tdb_tra279_blocker6");
    let base_ns = 1_760_000_040_000_000_000u64;
    let min_ns = 60_000_000_000u64;

    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");
        // MAX_GROUPS = 2 across 2 buckets (min 0 and min 1) -> view is full with >1 buckets.
        db.query("CREATE ROLLUP VIEW win_v BUCKET 60s GROUP BY model METRICS COUNT MAX_GROUPS 2")
            .expect("create win_v");
        db.ingest_spans(vec![
            make_span(1, None, "m0", base_ns + 1_000, 1.0),
            make_span(2, None, "m1", base_ns + min_ns + 1_000, 1.0),
        ])
        .expect("fill 2 buckets");

        // 1. Late new key arrives in the oldest bucket (min 0) while full with >1 buckets:
        //    must expire min 0 (`retained_from = min 1`) WITHOUT poisoning overflow drops!
        db.ingest_spans(vec![make_span(3, None, "m0-late", base_ns + 2_000, 1.0)])
            .expect("late key on oldest bucket");

        // Omitted-start read succeeds and returns retained window (min 1 only)!
        let qr_omitted = db
            .query_rollup_view("win_v", "", None, None)
            .expect("omitted-start must succeed without overflow poison");
        assert_eq!(qr_omitted.rows.len(), 1);
        assert_eq!(qr_omitted.rows[0][0], JsonValue::Int((base_ns + min_ns) as i64));

        // 2. Explicit pre-retention start_ns returns InvalidArgument naming `retained_from`!
        let err_pre = db
            .query_rollup_view("win_v", "", Some(base_ns), None)
            .expect_err("explicit pre-retention start_ns must return InvalidArgument");
        assert!(
            matches!(err_pre, trajectdb::error::DbError::InvalidArgument(_))
                && err_pre.to_string().contains("retained_from"),
            "expected InvalidArgument naming retained_from, got: {err_pre:?}"
        );

        // 3. End-only range before retained_from returns empty rows cleanly!
        let qr_end_only = db
            .query_rollup_view("win_v", "", None, Some(base_ns + 10_000))
            .expect("end-only before retained_from must return empty rows");
        assert!(qr_end_only.rows.is_empty());

        db.flush().expect("flush");
    }

    // 4. Reopen persists `retained_from` and stays unpoisoned!
    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("reopen");
        let qr = db
            .query_rollup_view("win_v", "", None, None)
            .expect("omitted-start after reopen must succeed");
        assert_eq!(qr.rows.len(), 1);
        assert_eq!(qr.rows[0][0], JsonValue::Int((base_ns + min_ns) as i64));
        assert!(db.query_rollup_view("win_v", "", Some(base_ns), None).is_err());
    }
}
