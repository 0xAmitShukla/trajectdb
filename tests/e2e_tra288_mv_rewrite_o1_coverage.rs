use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::time::Instant;

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};
use trajectdb::storage::materialized_views::{
    MaterializedViewCatalog, MaterializedViewDef, MvAggregateFunc, MvAggregateSpec, MvGroupKey,
    MvSourceTable,
};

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

fn make_span(idx: u64, ver: i64, deleted: bool, session: &str) -> Span {
    let mut attrs = BTreeMap::new();
    attrs.insert("session_id".into(), JsonValue::String(session.into()));
    if ver > 0 {
        attrs.insert("_version".into(), JsonValue::Int(ver));
    }
    if deleted {
        attrs.insert("is_deleted".into(), JsonValue::Bool(true));
    }
    let mut tb = [0u8; 16];
    tb[0..8].copy_from_slice(&(idx + 1).to_be_bytes());
    let mut sb = [0u8; 8];
    sb.copy_from_slice(&(idx + 1).to_be_bytes());
    Span {
        trace_id: TraceId(tb),
        span_id: SpanId(sb),
        name: "n1".into(),
        kind: SpanKind::Llm,
        status: SpanStatus::Ok,
        model: "m1".into(),
        session_id: session.into(),
        conversation_id: session.into(),
        start_ns: 1_760_000_000_000_000_000 + idx * 1_000,
        end_ns: 1_760_000_000_000_000_500 + idx * 1_000,
        cost_usd: 1.0,
        attributes: attrs,
        ..Default::default()
    }
}

fn assert_running_total_matches_groups(cat: &MaterializedViewCatalog, mv_name: &str, expected: u64) {
    let cands = cat.list_span_rewrite_candidates().expect("list candidates");
    let cand = cands
        .iter()
        .find(|c| c.def.name == mv_name)
        .expect("mv candidate must exist");
    let rows = cat.query_mv_rows(mv_name).expect("query mv rows");
    let fresh_sum: u64 = rows
        .iter()
        .map(|r| r.values.get("c").and_then(|v| v.as_u64()).unwrap_or(0))
        .sum();
    assert_eq!(cand.total_count_rows, fresh_sum);
    assert_eq!(cand.total_count_rows, expected);
}

#[test]
fn tra288_running_total_exact_across_lww_tombstones_flush_reopen_and_import() {
    let dir = TempDirGuard::new("tdb_tra288_total");
    let mv_name = "per_session";
    let def = MaterializedViewDef::new(
        mv_name,
        MvSourceTable::Spans,
        None,
        vec![MvGroupKey::Column("session_id".into())],
        None,
        vec![MvAggregateSpec {
            alias: "c".into(),
            func: MvAggregateFunc::Count,
            expr: String::new(),
            condition: None,
        }],
    );

    let exported: Vec<u8>;
    {
        let cat = MaterializedViewCatalog::open(&dir.0).expect("open cat");
        cat.create_mv(def, false).expect("create mv");

        // 1. Ingest 2,000 distinct spans.
        let batch1: Vec<Span> = (0..2_000u64)
            .map(|i| make_span(i, 1, false, &format!("s-{i}")))
            .collect();
        cat.on_spans_ingested(&batch1).expect("ingest v1");
        assert_running_total_matches_groups(&cat, mv_name, 2_000);

        // 2. LWW re-ingest of 1,000 spans at v2 (moving half to new sessions).
        let batch2: Vec<Span> = (0..1_000u64)
            .map(|i| make_span(i, 2, false, &format!("s-v2-{i}")))
            .collect();
        cat.on_spans_ingested(&batch2).expect("ingest v2");
        assert_running_total_matches_groups(&cat, mv_name, 2_000);

        // 3. Tombstones for 500 spans.
        let tombs: Vec<Span> = (0..500u64)
            .map(|i| make_span(i, 3, true, &format!("s-v2-{i}")))
            .collect();
        cat.on_spans_ingested(&tombs).expect("tombstones");
        assert_running_total_matches_groups(&cat, mv_name, 1_500);

        // 4. Unflushed WAL delta + reopen check, then flush + reopen check.
        cat.on_spans_ingested(&[make_span(9_999, 1, false, "s-wal")])
            .expect("wal delta");
        assert_running_total_matches_groups(&cat, mv_name, 1_501);
    }

    // Reopen from WAL replay.
    {
        let cat = MaterializedViewCatalog::open(&dir.0).expect("reopen wal");
        assert_running_total_matches_groups(&cat, mv_name, 1_501);
        cat.flush().expect("flush checkpoint");
        assert_running_total_matches_groups(&cat, mv_name, 1_501);
    }

    // Reopen from `.bin` checkpoint + export/import.
    {
        let cat = MaterializedViewCatalog::open(&dir.0).expect("reopen bin");
        assert_running_total_matches_groups(&cat, mv_name, 1_501);
        exported = cat.export_state_bytes().expect("export");
    }

    let dir2 = TempDirGuard::new("tdb_tra288_import");
    let cat2 = MaterializedViewCatalog::open(&dir2.0).expect("open cat2");
    cat2.import_state_bytes(&exported).expect("import");
    assert_running_total_matches_groups(&cat2, mv_name, 1_501);
}

#[test]
fn tra288_mv_rewrite_positive_controls_and_o1_candidate_check() {
    let dir = TempDirGuard::new("tdb_tra288_e2e");
    let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");

    db.query(
        "CREATE MATERIALIZED VIEW per_session ENGINE = AggregatingMergeTree() ORDER BY session_id \
         AS SELECT session_id, countState() AS c FROM spans GROUP BY session_id",
    )
    .expect("create per_session");

    let spans: Vec<Span> = (1..=500u64)
        .map(|i| make_span(i, 0, false, &format!("s-{i:04}")))
        .collect();
    db.ingest_spans(spans).expect("ingest 500 spans");

    // Non-matching query must not take O(groups) and must not rewrite.
    let t0 = Instant::now();
    for _ in 0..50 {
        let defs = db.mv_catalog().list_span_rewrite_defs();
        assert_eq!(defs.len(), 1);
    }
    assert!(
        t0.elapsed().as_millis() < 50,
        "50 candidate def snapshots must be sub-millisecond O(1)"
    );

    // Matching query uses `mv_rewrite = "per_session"`.
    let qr = db
        .query("SELECT session_id, count() AS c FROM spans GROUP BY session_id ORDER BY session_id LIMIT 3")
        .expect("matching mv query");
    assert_eq!(qr.rows.len(), 3);
    assert_eq!(
        qr.extra_json.as_ref().and_then(|v| v.get("mv_rewrite")),
        Some(&JsonValue::String("per_session".into()))
    );
    for r in &qr.rows {
        assert_eq!(r[1], JsonValue::Int(1));
    }

    // Ingest one more span -> still uses MV and totals match.
    db.ingest_spans(vec![make_span(501, 0, false, "s-0501")])
        .expect("ingest 501");
    let qr2 = db
        .query("SELECT count() FROM spans")
        .expect("total count");
    assert_eq!(qr2.rows[0][0], JsonValue::Int(501));
    let qr3 = db
        .query("SELECT session_id, count() AS c FROM spans GROUP BY session_id ORDER BY session_id LIMIT 3")
        .expect("matching mv query after ingest");
    assert_eq!(
        qr3.extra_json.as_ref().and_then(|v| v.get("mv_rewrite")),
        Some(&JsonValue::String("per_session".into()))
    );
    assert_eq!(qr3.rows, qr.rows);
    let qr_all = db
        .query("SELECT session_id, count() AS c FROM spans GROUP BY session_id")
        .expect("matching mv query, all groups");
    assert_eq!(
        qr_all.extra_json.as_ref().and_then(|v| v.get("mv_rewrite")),
        Some(&JsonValue::String("per_session".into()))
    );
    let mv_total: i64 = qr_all
        .rows
        .iter()
        .map(|r| r[1].as_i64().expect("count column is an integer"))
        .sum();
    assert_eq!(mv_total, 501);

    // After DELETE FROM spans -> falls back cleanly (no mv_rewrite) and returns 500.
    db.query("DELETE FROM spans WHERE session_id = 's-0001'")
        .expect("delete s-0001");
    let qr_after = db
        .query("SELECT session_id, count() AS c FROM spans GROUP BY session_id ORDER BY session_id LIMIT 3")
        .expect("fallback query after delete");
    assert_ne!(
        qr_after.extra_json.as_ref().and_then(|v| v.get("mv_rewrite")),
        Some(&JsonValue::String("per_session".into())),
        "must fall back after untracked DELETE"
    );
    assert_eq!(qr_after.rows[0][0], JsonValue::String("s-0002".into()));

    // No-MV control: same spans, same rows, no rewrite.
    let dir_nomv = TempDirGuard::new("tdb_tra288_nomv");
    let db_nomv = TrajectDb::open(DbConfig::new(&dir_nomv.0)).expect("open no-mv db");
    let spans_nomv: Vec<Span> = (1..=501u64)
        .map(|i| make_span(i, 0, false, &format!("s-{i:04}")))
        .collect();
    db_nomv.ingest_spans(spans_nomv).expect("ingest 501 spans, no mv");
    let qr_nomv = db_nomv
        .query("SELECT session_id, count() AS c FROM spans GROUP BY session_id ORDER BY session_id LIMIT 3")
        .expect("no-mv query");
    assert!(
        qr_nomv
            .extra_json
            .as_ref()
            .and_then(|v| v.get("mv_rewrite"))
            .is_none(),
        "a db with no MVs must not report mv_rewrite"
    );
    assert_eq!(qr_nomv.rows, qr.rows);
}

/// A retracted MV that cannot answer a MIN/MAX/uniq/quantile query must be rejected under the
/// MV read lock BEFORE any group is copied, so the failed probe costs O(1), not O(groups).
#[test]
fn tra288_retracted_non_retractable_mv_rejected_before_copying_groups() {
    let dir = TempDirGuard::new("tdb_tra288_retracted");
    let mv_name = "per_session_max";
    let def = MaterializedViewDef::new(
        mv_name,
        MvSourceTable::Spans,
        None,
        vec![MvGroupKey::Column("session_id".into())],
        None,
        vec![
            MvAggregateSpec::new("c", MvAggregateFunc::Count, ""),
            MvAggregateSpec::new("max_cost", MvAggregateFunc::Max, "cost"),
        ],
    );
    let cat = MaterializedViewCatalog::open(&dir.0).expect("open cat");
    cat.create_mv(def, false).expect("create mv");

    let batch: Vec<Span> = (0..100u64)
        .map(|i| make_span(i, 1, false, &format!("s-{i}")))
        .collect();
    cat.on_spans_ingested(&batch).expect("ingest v1");

    // Positive control before any retraction: rows are copied and counted.
    let before = cat.work_stats().span_rewrite_rows_copied;
    let (cand, rows) = cat
        .query_span_rewrite_candidate_and_rows_checked(mv_name, 100, None, true, true)
        .expect("checked probe")
        .expect("non-retracted MV answers");
    assert!(!cand.has_retraction);
    assert_eq!(rows.len(), 100);
    assert_eq!(cat.work_stats().span_rewrite_rows_copied - before, 100);

    // LWW re-ingest of one span at a higher version retracts its old contribution.
    cat.on_spans_ingested(&[make_span(0, 2, false, "s-v2-0")])
        .expect("ingest v2");
    let cands = cat.list_span_rewrite_candidates().expect("list candidates");
    let listed = cands
        .iter()
        .find(|c| c.def.name == mv_name)
        .expect("candidate listed");
    assert!(listed.has_retraction);
    assert_eq!(listed.total_count_rows, 100);

    // A query that needs a retraction-free MAX: rejected, and no group is copied.
    let before = cat.work_stats().span_rewrite_rows_copied;
    assert!(
        cat.query_span_rewrite_candidate_and_rows_checked(mv_name, 100, None, true, true)
            .expect("checked probe")
            .is_none(),
        "a retracted MV must not answer a MIN/MAX/uniq/quantile rewrite"
    );
    assert_eq!(
        cat.work_stats().span_rewrite_rows_copied,
        before,
        "the rejected probe must not copy any MV group"
    );

    // A COUNT-only query can still use the retracted MV, through both entry points.
    let (cand, rows) = cat
        .query_span_rewrite_candidate_and_rows_checked(mv_name, 100, None, true, false)
        .expect("checked probe")
        .expect("COUNT-only probe answers");
    assert!(cand.has_retraction);
    assert_eq!(rows.len(), 100);
    assert_eq!(cat.work_stats().span_rewrite_rows_copied - before, 100);
    assert!(
        cat.query_span_rewrite_candidate_and_rows(mv_name, 100, None, true)
            .expect("legacy probe")
            .is_some()
    );
}
