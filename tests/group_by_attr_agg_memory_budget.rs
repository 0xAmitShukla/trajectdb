//! Verifies that GROUP BY aggregations using `min`/`max`/`sum`/`avg` over shredded span
//! attributes stay on the bounded-memory vectorized aggregation path instead of materializing
//! every span under a tight `max_query_memory_bytes` budget, while preserving exact value types
//! (including >2^53 Int64, strings, mixed Int/Float, NULLs, and special floats).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};

static COUNTER: AtomicU64 = AtomicU64::new(1);

struct DirGuard(PathBuf);

impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(prefix: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("trajectdb_attr_agg_mem_{prefix}_{pid}_{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn group_by_attr_min_max_sum_avg_stay_within_memory_budget_and_preserve_types() {
    let g = DirGuard(temp_dir("budget"));
    // 512 KiB budget: full-span fallback charges >= 512 B/span (~1,024 spans max).
    // With 4,600 spans across 3 flushed segments + live memtable, any fallback fails with
    // `max_query_memory_bytes`.
    let mut cfg = DbConfig::new(&g.0);
    cfg.max_query_memory_bytes = 512 * 1024;
    cfg.enable_query_cache = false;
    let db = TrajectDb::open(cfg).unwrap();

    const SEG_COUNT: usize = 3;
    const ROWS_PER_SEG: usize = 1_500;
    const MEM_ROWS: usize = 100;
    const BIG_INT_BASE: i64 = 9_007_199_254_740_993; // 2^53 + 1

    let models = ["m0", "m1", "m2", "m3"];
    let tiers = ["alpha", "beta", "gamma", "omega"];

    let mut expected_lat_min = [f64::INFINITY; 4];
    let mut expected_lat_max = [f64::NEG_INFINITY; 4];
    let mut expected_lat_sum = [0.0f64; 4];
    let mut expected_lat_cnt = [0u64; 4];
    let mut expected_id_min = [i64::MAX; 4];
    let mut expected_id_max = [i64::MIN; 4];

    let total_rows = SEG_COUNT * ROWS_PER_SEG + MEM_ROWS;
    let mut batch = Vec::with_capacity(ROWS_PER_SEG);
    for i in 0..total_rows {
        let seg_idx = i / ROWS_PER_SEG;
        let mi = i % models.len();
        let start_ns = 1_700_000_000_000_000_000u64 + (i as u64) * 1_000_000;
        let mut sp = Span {
            trace_id: TraceId::new_random(),
            span_id: SpanId::new_random(),
            name: "op".into(),
            model: models[mi].into(),
            kind: SpanKind::Llm,
            status: SpanStatus::Ok,
            start_ns,
            end_ns: start_ns + 5_000_000,
            ..Span::default()
        };

        // Leave m3 without `latency_ms` / `exact_id` to verify per-group NULL output.
        if mi < 3 {
            // Unique float per row so each segment exceeds attr_val_bloom's 1,024-value cap.
            let lat = 10.0 + (i as f64) * 0.25;
            sp.attributes
                .insert("latency_ms".into(), JsonValue::Float(lat));
            expected_lat_min[mi] = expected_lat_min[mi].min(lat);
            expected_lat_max[mi] = expected_lat_max[mi].max(lat);
            expected_lat_sum[mi] += lat;
            expected_lat_cnt[mi] += 1;

            let exact_id = BIG_INT_BASE + (i as i64) * 2;
            sp.attributes
                .insert("exact_id".into(), JsonValue::Int(exact_id));
            expected_id_min[mi] = expected_id_min[mi].min(exact_id);
            expected_id_max[mi] = expected_id_max[mi].max(exact_id);
        }

        // String attribute with small cardinality (kept inside attr_val_bloom).
        let tier = tiers[(i / 4) % tiers.len()];
        sp.attributes
            .insert("tier".into(), JsonValue::String(tier.into()));

        // Mixed Int/Float attribute across segments (pure Int in seg 0, pure Float in seg >= 1).
        if seg_idx == 0 {
            sp.attributes
                .insert("mixed_num".into(), JsonValue::Int(100 + (i % 50) as i64));
        } else {
            sp.attributes
                .insert("mixed_num".into(), JsonValue::Float(50.5 + (i % 200) as f64));
        }

        // Special float attribute covering -Inf, +Inf, NaN, and finite values.
        let special = match i % 5 {
            0 => f64::NEG_INFINITY,
            1 => -10.0,
            2 => 10.0,
            3 => f64::INFINITY,
            _ => f64::NAN,
        };
        sp.attributes
            .insert("special_f".into(), JsonValue::Float(special));

        sp.attributes
            .insert("only_null".into(), JsonValue::Null);

        batch.push(sp);
        if seg_idx < SEG_COUNT && batch.len() == ROWS_PER_SEG {
            db.ingest_spans(std::mem::take(&mut batch)).unwrap();
            db.flush().unwrap();
        }
    }
    if !batch.is_empty() {
        db.ingest_spans(batch).unwrap();
    }

    // 1. Exact reproduction query: max(attributes.latency_ms) GROUP BY model.
    let res_max = db
        .query("SELECT model, max(attributes.latency_ms) FROM spans GROUP BY model ORDER BY model")
        .expect("max(attributes.latency_ms) GROUP BY model must stay within 512 KiB budget");
    assert_eq!(res_max.rows.len(), 4);
    for (mi, row) in res_max.rows.iter().enumerate() {
        assert_eq!(row[0], JsonValue::String(models[mi].into()));
        if mi < 3 {
            match row[1] {
                JsonValue::Float(v) => assert!((v - expected_lat_max[mi]).abs() < 1e-9),
                ref other => panic!("expected Float for {}, got {other:?}", models[mi]),
            }
        } else {
            assert_eq!(row[1], JsonValue::Null);
        }
    }

    // 2. Sibling numeric aggregates together in one query.
    let res_all = db
        .query(
            "SELECT model, min(attributes.latency_ms), max(attributes.latency_ms), \
             sum(attributes.latency_ms), avg(attributes.latency_ms) \
             FROM spans GROUP BY model ORDER BY model",
        )
        .expect("min/max/sum/avg(attributes.latency_ms) GROUP BY model must stay within budget");
    assert_eq!(res_all.rows.len(), 4);
    for (mi, row) in res_all.rows.iter().enumerate() {
        assert_eq!(row[0], JsonValue::String(models[mi].into()));
        if mi < 3 {
            let expected_avg = expected_lat_sum[mi] / expected_lat_cnt[mi] as f64;
            match (&row[1], &row[2], &row[3], &row[4]) {
                (
                    JsonValue::Float(mn),
                    JsonValue::Float(mx),
                    JsonValue::Float(sm),
                    JsonValue::Float(av),
                ) => {
                    assert!((mn - expected_lat_min[mi]).abs() < 1e-9);
                    assert!((mx - expected_lat_max[mi]).abs() < 1e-9);
                    assert!((sm - expected_lat_sum[mi]).abs() < 1e-5);
                    assert!((av - expected_avg).abs() < 1e-9);
                }
                other => panic!("unexpected aggregate types for {}: {other:?}", models[mi]),
            }
        } else {
            assert_eq!(row[1], JsonValue::Null);
            assert_eq!(row[2], JsonValue::Null);
            assert_eq!(row[3], JsonValue::Null);
            assert_eq!(row[4], JsonValue::Null);
        }
    }

    // 3. Exact Int64 > 2^53 preserved as JsonValue::Int without f64 rounding.
    let res_int = db
        .query(
            "SELECT model, min(attributes.exact_id), max(attributes.exact_id) \
             FROM spans GROUP BY model ORDER BY model",
        )
        .expect("min/max(attributes.exact_id) must stay within budget");
    assert_eq!(res_int.rows.len(), 4);
    for (mi, row) in res_int.rows.iter().enumerate() {
        assert_eq!(row[0], JsonValue::String(models[mi].into()));
        if mi < 3 {
            assert_eq!(row[1], JsonValue::Int(expected_id_min[mi]));
            assert_eq!(row[2], JsonValue::Int(expected_id_max[mi]));
        } else {
            assert_eq!(row[1], JsonValue::Null);
            assert_eq!(row[2], JsonValue::Null);
        }
    }

    // 4. String attributes preserve string min/max values.
    let res_str = db
        .query(
            "SELECT model, min(attributes.tier), max(attributes.tier) \
             FROM spans GROUP BY model ORDER BY model",
        )
        .expect("min/max(attributes.tier) must stay within budget");
    assert_eq!(res_str.rows.len(), 4);
    for (mi, row) in res_str.rows.iter().enumerate() {
        assert_eq!(row[0], JsonValue::String(models[mi].into()));
        assert_eq!(row[1], JsonValue::String("alpha".into()));
        assert_eq!(row[2], JsonValue::String("omega".into()));
    }

    // 5. Mixed Int/Float attribute across segments merges cleanly.
    let res_mixed = db
        .query(
            "SELECT model, min(attributes.mixed_num), max(attributes.mixed_num) \
             FROM spans GROUP BY model ORDER BY model",
        )
        .expect("min/max(attributes.mixed_num) must stay within budget");
    assert_eq!(res_mixed.rows.len(), 4);
    for (mi, row) in res_mixed.rows.iter().enumerate() {
        assert_eq!(row[0], JsonValue::String(models[mi].into()));
        assert_ne!(row[1], JsonValue::Null);
        assert_ne!(row[2], JsonValue::Null);
        match (&row[1], &row[2]) {
            (JsonValue::Float(mn), JsonValue::Float(mx)) => {
                assert!(*mn >= 50.5 && *mn < 100.0, "unexpected mixed min {mn}");
                assert!(*mx > 200.0 && *mx <= 249.5, "unexpected mixed max {mx}");
            }
            other => panic!("expected Float min/max for mixed_num, got {other:?}"),
        }
    }

    // 6. Special float ordering matches row-path total_cmp (-Inf < finite < +Inf < NaN).
    let res_special = db
        .query(
            "SELECT model, min(attributes.special_f), max(attributes.special_f) \
             FROM spans GROUP BY model ORDER BY model",
        )
        .expect("min/max(attributes.special_f) must stay within budget");
    assert_eq!(res_special.rows.len(), 4);
    for (mi, row) in res_special.rows.iter().enumerate() {
        assert_eq!(row[0], JsonValue::String(models[mi].into()));
        assert_eq!(row[1], JsonValue::Float(f64::NEG_INFINITY));
        match row[2] {
            JsonValue::Float(v) => assert!(v.is_nan(), "expected NaN max, got {v}"),
            ref other => panic!("expected Float(NaN) max, got {other:?}"),
        }
    }

    // 7. All-NULL attribute yields NULL for every group.
    let res_null = db
        .query(
            "SELECT model, min(attributes.only_null), max(attributes.only_null) \
             FROM spans GROUP BY model ORDER BY model",
        )
        .expect("min/max(attributes.only_null) must stay within budget");
    assert_eq!(res_null.rows.len(), 4);
    for (mi, row) in res_null.rows.iter().enumerate() {
        assert_eq!(row[0], JsonValue::String(models[mi].into()));
        assert_eq!(row[1], JsonValue::Null);
        assert_eq!(row[2], JsonValue::Null);
    }
}
