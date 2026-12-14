//! Regression test for TRA-84:
//! `p25..p99`, `median`, `quantileExact`, and `quantilesExact` on `spans` must compute exact
//! unbounded local percentiles above 2,048 values per group (including flushed + memtable merge,
//! two-argument syntax, and `SELECT DISTINCT` row-path parity) instead of degrading to ~1%-error
//! DDSketch.

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind};

fn make_temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tdb_tra84_{tag}_{}_{}",
        std::process::id(),
        trajectdb::model::ids::now_unix_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn make_span(i: u64) -> Span {
    let start = 1_700_000_000_000_000_000u64 + i;
    Span {
        trace_id: TraceId((i as u128).to_be_bytes()),
        span_id: SpanId(i.to_be_bytes()),
        name: "q84".into(),
        kind: SpanKind::Llm,
        user_id: "u_all".into(),
        start_ns: start,
        end_ns: start + i * 1_000_000, // duration_ns = i ms
        ..Span::default()
    }
}

#[test]
fn test_tra84_exact_quantiles_and_percentiles_above_2048_rows() {
    let dir = make_temp_dir("exact");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    // Insert 4,000 flushed spans + 1,000 memtable spans = 5,000 total spans (> 2,048 DDSketch cliff)
    let batch1: Vec<Span> = (1..=4000u64).map(make_span).collect();
    db.ingest_spans(batch1).unwrap();
    db.flush().unwrap();

    let batch2: Vec<Span> = (4001..=5000u64).map(make_span).collect();
    db.ingest_spans(batch2).unwrap();

    // Linear interpolation exact values for sorted 1..=5000 (index = p * 4999):
    // p50 / median: 2_500_500_000.0 ns; p95: 4_750_050_000.0 ns; p99: 4_950_010_000.0 ns.
    // ClickHouse quantileExact element selection (sorted[floor(p * 5000)]):
    // p=0.5 -> sorted[2500] = 2_501_000_000.0 ns; p=0.99 -> sorted[4950] = 4_951_000_000.0 ns.
    let sql = "SELECT \
               median(duration_ns), \
               p50(duration_ns), \
               p95(duration_ns), \
               p99(duration_ns), \
               quantileExact(0.99)(duration_ns), \
               quantileExact(0.99, duration_ns), \
               quantilesExact(0.5, 0.99)(duration_ns) \
             FROM spans \
             WHERE user_id = 'u_all'";
    let res = db.query(sql).unwrap();
    let res_distinct = db.query(&sql.replacen("SELECT ", "SELECT DISTINCT ", 1)).unwrap();
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows, res_distinct.rows, "TRA-84: fast path must match SELECT DISTINCT bit-for-bit");
    let row = &res.rows[0];
    let med = row[0].as_f64().expect("median float");
    let p50 = row[1].as_f64().expect("p50 float");
    let p95 = row[2].as_f64().expect("p95 float");
    let p99 = row[3].as_f64().expect("p99 float");
    let qe99 = row[4].as_f64().expect("quantileExact(0.99) float");
    let qe99_two = row[5].as_f64().expect("quantileExact(0.99, duration_ns) float");

    assert_eq!(med.to_bits(), 2_500_500_000.0_f64.to_bits(), "TRA-84: median got {med}");
    assert_eq!(p50.to_bits(), 2_500_500_000.0_f64.to_bits(), "TRA-84: p50 got {p50}");
    assert_eq!(p95.to_bits(), 4_750_050_000.0_f64.to_bits(), "TRA-84: p95 got {p95}");
    assert_eq!(p99.to_bits(), 4_950_010_000.0_f64.to_bits(), "TRA-84: p99 got {p99}");
    assert_eq!(qe99.to_bits(), 4_951_000_000.0_f64.to_bits(), "TRA-84/234: quantileExact(0.99) got {qe99}");
    assert_eq!(qe99_two.to_bits(), 4_951_000_000.0_f64.to_bits(), "TRA-84/234: quantileExact(0.99, col) got {qe99_two}");
    let JsonValue::Array(ref qarr) = row[6] else {
        panic!("expected Array from quantilesExact, got {:?}", row[6]);
    };
    assert_eq!(qarr.len(), 2);
    assert_eq!(qarr[0].as_f64().unwrap().to_bits(), 2_501_000_000.0_f64.to_bits());
    assert_eq!(qarr[1].as_f64().unwrap().to_bits(), 4_951_000_000.0_f64.to_bits());

    // Positive control: grouped exact quantiles with GROUP BY user_id also exact!
    let grp = db
        .query("SELECT user_id, p99(duration_ns), quantileExact(0.99)(duration_ns), quantileExact(0.99, duration_ns) FROM spans GROUP BY user_id")
        .unwrap();
    assert_eq!(grp.rows.len(), 1);
    assert_eq!(grp.rows[0][1].as_f64().unwrap().to_bits(), 4_950_010_000.0_f64.to_bits());
    assert_eq!(grp.rows[0][2].as_f64().unwrap().to_bits(), 4_951_000_000.0_f64.to_bits());
    assert_eq!(grp.rows[0][3].as_f64().unwrap().to_bits(), 4_951_000_000.0_f64.to_bits());

    let _ = std::fs::remove_dir_all(&dir);
}
