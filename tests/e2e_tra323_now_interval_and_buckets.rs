//! E2E verification for TRA-323:
//! Relative `now() - INTERVAL` bounds fold once per query into literal bounds for zonemap
//! segment pruning and vectorized prefiltering; `toStartOfInterval`, `toStartOfTenMinutes`,
//! `toStartOfMonth`, and `toMonday` stay on the vectorized span aggregation path without
//! hitting the query memory budget; and full-span queries still enforce the memory budget
//! when genuinely materializing large payloads.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId, now_unix_nanos};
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
    let dir = std::env::temp_dir().join(format!("trajectdb_tra323_{prefix}_{pid}_{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn tra323_now_interval_pruning_and_vectorized_buckets_under_budget() {
    let g = DirGuard(temp_dir("now_interval"));
    // 2 MiB query budget: full-span decode charges >= 512 B/span (fails at 4,096 spans),
    // fast-row fallback charges 1 KiB/row (fails at 2,048 rows).
    let mut cfg = DbConfig::new(&g.0);
    cfg.max_query_memory_bytes = 2 * 1024 * 1024;
    let db = TrajectDb::open(cfg).unwrap();

    let now_ns = now_unix_nanos();
    let hour_ns = 3_600_000_000_000u64;
    let total_old = 6_000u64;
    let total_recent = 200u64;

    // Segment 1..3: 6,000 old spans spread across 48h..2h ago (outside the 1-hour window)
    let mut batch = Vec::with_capacity(2000);
    for i in 0..total_old {
        let age = 2 * hour_ns + ((i * 46 * hour_ns) / total_old);
        let start_ns = now_ns.saturating_sub(age);
        let mut sp = Span {
            trace_id: TraceId::new_random(),
            span_id: SpanId::new_random(),
            name: "old".into(),
            kind: SpanKind::Llm,
            status: SpanStatus::Ok,
            start_ns,
            end_ns: start_ns + 1_000_000,
            ..Span::default()
        };
        sp.attributes.insert(
            "project_id".into(),
            trajectdb::codec::json::JsonValue::String("acme_prod".into()),
        );
        batch.push(sp);
        if batch.len() == 2000 {
            db.ingest_spans(std::mem::take(&mut batch)).unwrap();
            db.flush().unwrap();
        }
    }
    if !batch.is_empty() {
        db.ingest_spans(std::mem::take(&mut batch)).unwrap();
        db.flush().unwrap();
    }

    // Recent segment: 200 spans in the last 30 minutes
    for i in 0..total_recent {
        let age = (i * (hour_ns / 2)) / total_recent + 1_000_000_000;
        let start_ns = now_ns.saturating_sub(age);
        let mut sp = Span {
            trace_id: TraceId::new_random(),
            span_id: SpanId::new_random(),
            name: "recent".into(),
            kind: SpanKind::Llm,
            status: SpanStatus::Ok,
            start_ns,
            end_ns: start_ns + 1_000_000,
            ..Span::default()
        };
        sp.attributes.insert(
            "project_id".into(),
            trajectdb::codec::json::JsonValue::String("acme_prod".into()),
        );
        batch.push(sp);
    }
    db.ingest_spans(batch).unwrap();

    // Check both before and after flushing the recent spans
    for flushed in [false, true] {
        if flushed {
            db.flush().unwrap();
        }

        // Check 1: relative `now() - INTERVAL 1 HOUR` matches literal bound without budget error
        let rel = db
            .query("SELECT count() FROM spans WHERE start_ns >= now() - INTERVAL 1 HOUR")
            .unwrap();
        assert_eq!(
            rel.rows[0][0].as_i64(),
            Some(total_recent as i64),
            "flushed={flushed}: relative now() - INTERVAL 1 HOUR count"
        );
        // Verify segments_pruned > 0 and EXPLAIN shows zonemap pruning
        assert!(
            rel.segments_pruned > 0,
            "flushed={flushed}: expected segments_pruned > 0 for relative now() - INTERVAL 1 HOUR, got {}",
            rel.segments_pruned
        );
        let expl = db
            .query("EXPLAIN SELECT count() FROM spans WHERE start_ns >= now() - INTERVAL 1 HOUR")
            .unwrap();
        let expl_txt = format!("{:?}", expl.rows);
        assert!(
            expl_txt.contains("zonemap=true") && !expl_txt.contains("pruned_by_zonemap_or_bloom=0"),
            "expected EXPLAIN to show zonemap pruning for now() - INTERVAL 1 HOUR, got: {expl_txt}"
        );

        // Check 2: toStartOfInterval(start_ns, INTERVAL 5 MINUTE) matches toStartOfFiveMinutes
        let iv5 = db
            .query("SELECT toStartOfInterval(start_ns, INTERVAL 5 MINUTE) AS bucket, COUNT(*) FROM spans GROUP BY bucket ORDER BY bucket DESC LIMIT 10")
            .unwrap();
        let fm5 = db
            .query("SELECT toStartOfFiveMinutes(start_ns) AS bucket, COUNT(*) FROM spans GROUP BY bucket ORDER BY bucket DESC LIMIT 10")
            .unwrap();
        assert_eq!(iv5.rows, fm5.rows, "flushed={flushed}: INTERVAL 5 MINUTE vs toStartOfFiveMinutes");
        assert_eq!(iv5.rows.len(), 10);

        // Check 3: cheat-sheet shape with project_id + now() - INTERVAL 6 HOUR + INTERVAL 15 MINUTE
        // Note: old spans span 2h..48h ago (`4/46 * 6000` fall inside 2h..6h) plus all 200 recent spans!
        let cutoff_6h = now_ns.saturating_sub(6 * hour_ns);
        let expected_old_in_6h = (0..total_old)
            .filter(|&i| {
                let age = 2 * hour_ns + ((i * 46 * hour_ns) / total_old);
                now_ns.saturating_sub(age) >= cutoff_6h
            })
            .count() as i64;
        let cs = db
            .query("SELECT toStartOfInterval(start_ns, INTERVAL 15 MINUTE) AS b, count() AS c FROM spans WHERE project_id = 'acme_prod' AND start_ns >= now() - INTERVAL 6 HOUR GROUP BY b ORDER BY b")
            .unwrap();
        let cs_sum: i64 = cs.rows.iter().map(|r| r[1].as_i64().unwrap()).sum();
        assert_eq!(
            cs_sum,
            expected_old_in_6h + total_recent as i64,
            "flushed={flushed}: cheat-sheet exact 6-hour sum"
        );

        // Check 3b: window-function query on full-span path with time bound + FROM alias under 2 MiB budget
        let win = db
            .query("SELECT s.name, row_number() OVER (ORDER BY s.start_ns DESC) AS rn FROM spans AS s WHERE s.start_ns >= now() - INTERVAL 1 HOUR LIMIT 5")
            .unwrap();
        assert_eq!(win.rows.len(), 5, "flushed={flushed}: aliased window query with time bound");

        // Check 4: toStartOfTenMinutes, toStartOfMonth, toMonday over ALL 6,200 spans (> 2,048 fast-row budget)
        for fn_name in ["toStartOfTenMinutes", "toStartOfMonth", "toMonday"] {
            let r = db
                .query(&format!(
                    "SELECT {fn_name}(start_ns) AS b, count() FROM spans GROUP BY b"
                ))
                .unwrap();
            let sum: i64 = r.rows.iter().map(|row| row[1].as_i64().unwrap()).sum();
            assert_eq!(
                sum,
                (total_old + total_recent) as i64,
                "flushed={flushed}: {fn_name} total count"
            );
        }
    }

    // Check 5 (positive control): genuinely heavy query still hits the 2 MiB budget error!
    let big_text = "x".repeat(4096);
    let mut big_batch = Vec::with_capacity(700);
    for _ in 0..700 {
        big_batch.push(Span {
            trace_id: TraceId::new_random(),
            span_id: SpanId::new_random(),
            name: "big".into(),
            kind: SpanKind::Llm,
            status: SpanStatus::Ok,
            start_ns: now_ns,
            end_ns: now_ns + 1000,
            output_text: big_text.clone(),
            ..Span::default()
        });
    }
    db.ingest_spans(big_batch).unwrap();
    db.flush().unwrap();
    let err = db
        .query("SELECT groupArray(output_text) FROM spans")
        .expect_err("genuinely memory-heavy query must still enforce max_query_memory_bytes");
    assert!(
        err.to_string().contains("max_query_memory_bytes"),
        "expected budget error, got: {err}"
    );
}
