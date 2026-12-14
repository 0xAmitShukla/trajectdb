//! Regression test for TRA-151:
//! `COUNT(DISTINCT x)` on `spans` must return the exact distinct count on the vectorized
//! fast path (matching `SELECT DISTINCT` row path and `uniqExact(x)`) even above the 512-item
//! HLL sparse limit, while `uniq(x)` continues using HLL++.

use std::path::PathBuf;
use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind};

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "trajectdb_tra151_{tag}_{}_{}",
            std::process::id(),
            trajectdb::model::ids::now_unix_nanos()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn test_tra151_count_distinct_exact_100k_vectorized_matches_row_path() {
    let dir = TempDir::new("100k");
    let mut cfg = DbConfig::new(&dir.0);
    cfg.enable_query_cache = false;
    cfg.auto_cost_estimation = false;
    cfg.auto_sketch_embeddings = false;
    cfg.async_secondary_indexing = false;
    let db = TrajectDb::open(cfg).unwrap();

    const K: usize = 100_000;
    let base: u64 = 1_760_000_000_000_000_000;
    let tid = TraceId::from_hex("0102030405060708090a0b0c0d0e0f10").unwrap();

    // Ingest 200,000 spans (K=100,000 distinct session_ids, each appearing with name='a' and name='b')
    // across 4 flushed segments so cross-segment merges are exercised.
    let chunk = 25_000usize;
    for seg in 0..4usize {
        let start = seg * chunk;
        let end = start + chunk;
        let mut batch = Vec::with_capacity(chunk * 2);
        for i in start..end {
            let sess = format!("s{i:06}");
            for (ni, name) in ["a", "b"].into_iter().enumerate() {
                let id_num = ((i * 2 + ni) as u64) + 1;
                let ts = base + id_num * 10;
                batch.push(Span {
                    trace_id: tid,
                    span_id: SpanId(id_num.to_be_bytes()),
                    name: name.into(),
                    kind: SpanKind::Llm,
                    session_id: sess.clone(),
                    start_ns: ts,
                    end_ns: ts + 1_000,
                    ..Span::default()
                });
            }
        }
        db.ingest_spans(batch).unwrap();
        db.flush().unwrap();
    }

    // 1. Ungrouped: vectorized fast path vs SELECT DISTINCT row path vs uniqExact
    let fast_all = db
        .query("SELECT count(DISTINCT session_id) AS c FROM spans")
        .unwrap();
    let row_all = db
        .query("SELECT DISTINCT count(DISTINCT session_id) AS c FROM spans")
        .unwrap();
    let uex_all = db
        .query("SELECT uniqExact(session_id) AS c FROM spans")
        .unwrap();
    assert_eq!(fast_all.rows, vec![vec![JsonValue::Int(K as i64)]], "vectorized COUNT(DISTINCT) must be exact {K}");
    assert_eq!(row_all.rows, fast_all.rows, "SELECT DISTINCT row path must match vectorized");
    assert_eq!(uex_all.rows, fast_all.rows, "uniqExact must match COUNT(DISTINCT)");

    // 2. GROUP BY name: each group has K = 100,000 distinct session_ids
    let fast_grp = db
        .query("SELECT name, count(DISTINCT session_id) AS c FROM spans GROUP BY name ORDER BY name ASC")
        .unwrap();
    let row_grp = db
        .query("SELECT DISTINCT name, count(DISTINCT session_id) AS c FROM spans GROUP BY name ORDER BY name ASC")
        .unwrap();
    assert_eq!(
        fast_grp.rows,
        vec![
            vec![JsonValue::String("a".into()), JsonValue::Int(K as i64)],
            vec![JsonValue::String("b".into()), JsonValue::Int(K as i64)],
        ],
        "grouped vectorized COUNT(DISTINCT) must be exact {K} per group"
    );
    assert_eq!(row_grp.rows, fast_grp.rows);

    // 3. WHERE name = 'a'
    let fast_where = db
        .query("SELECT count(DISTINCT session_id) AS c FROM spans WHERE name = 'a'")
        .unwrap();
    let row_where = db
        .query("SELECT DISTINCT count(DISTINCT session_id) AS c FROM spans WHERE name = 'a'")
        .unwrap();
    assert_eq!(fast_where.rows, vec![vec![JsonValue::Int(K as i64)]]);
    assert_eq!(row_where.rows, fast_where.rows);

    // 4. Positive control: uniq(session_id) still runs via HLL++ (within 3% of K)
    let hll = db.query("SELECT uniq(session_id) AS c FROM spans").unwrap();
    let hll_val = hll.rows[0][0].as_i64().unwrap();
    assert!(
        (hll_val - K as i64).abs() < 3_000,
        "uniq() HLL estimate should be within ~3% of {K}, got {hll_val}"
    );

    // 5. Transparent MV rewrite must NOT silently downgrade COUNT(DISTINCT) to an MV HLL state!
    db.query("CREATE MATERIALIZED VIEW mv_sess_uniq AS SELECT name, uniq(session_id) AS u FROM spans GROUP BY name")
        .unwrap();
    let after_mv = db
        .query("SELECT name, count(DISTINCT session_id) AS c FROM spans GROUP BY name ORDER BY name ASC")
        .unwrap();
    assert_eq!(
        after_mv.rows,
        vec![
            vec![JsonValue::String("a".into()), JsonValue::Int(K as i64)],
            vec![JsonValue::String("b".into()), JsonValue::Int(K as i64)],
        ],
        "COUNT(DISTINCT) with a matching uniq() MV present must remain exact {K}"
    );
}
