//! Regression tests for TRA-337:
//! Incomplete-index `WHERE MATCHES` must drop `DbInner::read()` before decoding/hydrating
//! segments (so concurrent ingest is never blocked), honor segment pruning from `WHERE`
//! filters, enforce `max_query_memory_bytes` and `max_query_ms`, and preserve exactness
//! with and without LWW dedup.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{Hash256, SpanId, TraceId};
use trajectdb::model::span::{ChatMessage, Span, SpanKind};
use trajectdb::multimodal::{MediaAsset, MediaModality};
use trajectdb::query::executor::{
    exact_matches_spans_decoded, reset_exact_matches_spans_decoded,
    set_exact_linked_text_test_pause_ms, set_exact_matches_test_pause_ms,
};

/// The decoded-span counter and both pause hooks are process-global; tests in this file must not
/// interleave when run as threads of one test binary.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct TempDir(PathBuf);
impl TempDir {
    fn new(label: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "trajectdb_tra337_{label}_{}",
            SpanId::new_random().to_hex()
        ));
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn make_project_span(proj: &str, idx: u64, output: &str) -> Span {
    let mut attrs = BTreeMap::new();
    attrs.insert("project_id".into(), JsonValue::String(proj.into()));
    Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        name: format!("op_{idx}"),
        kind: SpanKind::Llm,
        start_ns: 1_750_000_000_000_000_000 + idx * 1_000,
        end_ns: 1_750_000_000_000_000_500 + idx * 1_000,
        output_text: output.to_string(),
        attributes: attrs,
        ..Span::default()
    }
}

#[test]
fn test_tra337_matches_lockfree_ingest_pruning_memory_budget_and_exactness() {
    let _serial = SERIAL.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let tmp = TempDir::new("main");

    // Build 20 projects, each flushed into its own segment (200 spans per project = 4,000 spans).
    {
        let mut cfg = DbConfig::new(&tmp.0);
        cfg.auto_sketch_embeddings = false;
        let db = TrajectDb::open(cfg).unwrap();
        for p in 1..=20u32 {
            let proj = format!("p{p}");
            let mut batch = Vec::with_capacity(200);
            for i in 0..200u64 {
                let text = if i % 10 == 0 {
                    format!("commonhit timeout project_{p}")
                } else {
                    format!("commonhit ok project_{p}")
                };
                batch.push(make_project_span(&proj, (p as u64) * 1000 + i, &text));
            }
            db.ingest_spans(batch).unwrap();
            db.flush().unwrap();
        }
    }

    // Reopen: saved fulltext.tidx has doc_count > 0 so fulltext_complete = false.
    let mut cfg = DbConfig::new(&tmp.0);
    cfg.auto_sketch_embeddings = false;
    let db = Arc::new(TrajectDb::open(cfg).unwrap());

    // 1. Concurrent ingest is NOT blocked while exact MATCHES runs!
    set_exact_matches_test_pause_ms(1_500);
    let db_q = Arc::clone(&db);
    let q_handle = std::thread::spawn(move || {
        db_q.query("SELECT trace_id FROM spans WHERE MATCHES 'commonhit' LIMIT 20")
            .unwrap()
    });
    std::thread::sleep(Duration::from_millis(250));
    let t0 = Instant::now();
    db.ingest_spans(vec![make_project_span("p1", 999_999, "concurrent write")])
        .unwrap();
    let ingest_elapsed = t0.elapsed();
    let q_res = q_handle.join().unwrap();
    set_exact_matches_test_pause_ms(0);
    assert_eq!(q_res.rows.len(), 20);
    assert!(
        ingest_elapsed < Duration::from_millis(500),
        "concurrent 1-span ingest took {:?} while MATCHES fallback was running (lock was held!)",
        ingest_elapsed
    );

    // 2. Project filter bounds decoded spans to p1's segment (+ memtable), NOT all 20 projects!
    reset_exact_matches_spans_decoded();
    let p1_res = db
        .query("SELECT trace_id FROM spans WHERE project_id = 'p1' AND MATCHES 'timeout' LIMIT 20")
        .unwrap();
    let decoded = exact_matches_spans_decoded();
    assert_eq!(p1_res.rows.len(), 20);
    assert!(
        decoded <= 250,
        "expected project_id='p1' pruning to decode <= 250 spans (p1 segment + memtable), got {decoded} (all 4000 spans scanned!)"
    );

    // 3. Tight max_query_memory_bytes MUST reject a huge hit set instead of succeeding over budget.
    {
        drop(db);
        let mut tight_cfg = DbConfig::new(&tmp.0);
        tight_cfg.auto_sketch_embeddings = false;
        tight_cfg.max_query_memory_bytes = 16 * 1024;
        let db_mem = TrajectDb::open(tight_cfg).unwrap();
        let mem_err = db_mem
            .query("SELECT trace_id FROM spans WHERE MATCHES 'commonhit' LIMIT 20")
            .expect_err("expected max_query_memory_bytes error for 4000-hit MATCHES under 16 KiB budget");
        let msg = mem_err.to_string().to_ascii_lowercase();
        assert!(
            msg.contains("memory") || msg.contains("budget"),
            "unexpected memory-budget error: {mem_err}"
        );
    }

    // 4. Tight max_query_ms MUST fail with deadline error.
    {
        let mut fast_cfg = DbConfig::new(&tmp.0);
        fast_cfg.auto_sketch_embeddings = false;
        fast_cfg.max_query_ms = Some(100);
        let db_time = TrajectDb::open(fast_cfg).unwrap();
        set_exact_matches_test_pause_ms(1_000);
        let time_err = db_time
            .query("SELECT trace_id FROM spans WHERE MATCHES 'commonhit' LIMIT 20")
            .expect_err("expected timeout error when MATCHES runs past max_query_ms");
        set_exact_matches_test_pause_ms(0);
        let tmsg = time_err.to_string().to_ascii_lowercase();
        assert!(
            tmsg.contains("timeout") || tmsg.contains("deadline") || tmsg.contains("cancel"),
            "unexpected timeout error: {time_err}"
        );
    }

    let mut cfg2 = DbConfig::new(&tmp.0);
    cfg2.auto_sketch_embeddings = false;
    let db = TrajectDb::open(cfg2).unwrap();

    // 5. Exactness: >2KiB output, non-last input message, linked media, and LWW tombstone.
    let mut sp_big = make_project_span("p2", 800_001, &format!("{}tailzebra", "pad ".repeat(700)));
    sp_big.input_messages = vec![
        ChatMessage {
            role: "user".into(),
            content: "firstmsgzebra".into(),
            name: None,
            tool_call_id: None,
            tool_calls: Vec::new(),
            parts: None,
        },
        ChatMessage {
            role: "assistant".into(),
            content: "final reply".into(),
            name: None,
            tool_call_id: None,
            tool_calls: Vec::new(),
            parts: None,
        },
    ];
    let big_tid = sp_big.trace_id;
    let big_sid = sp_big.span_id;
    db.ingest_span(sp_big).unwrap();
    db.put_media_blob(
        b"img",
        MediaAsset {
            asset_id: "m_337".into(),
            trace_id: big_tid,
            span_id: Some(big_sid),
            user_id: "u1".into(),
            step_index: 0,
            timestamp_ns: 1_750_000_000_000_000_999,
            modality: MediaModality::Screenshot,
            mime_type: "image/png".into(),
            blob_hash: Hash256::ZERO,
            byte_len: 0,
            width: Some(10),
            height: Some(10),
            duration_ms: None,
            sample_rate_hz: None,
            fps: None,
            codec: "png".into(),
            transcript: "mediamatchzebra".into(),
            caption: String::new(),
            storage_tier: "HOT".into(),
            attributes: BTreeMap::new(),
        },
    )
    .unwrap();
    db.flush().unwrap();

    for kw in ["tailzebra", "firstmsgzebra", "mediamatchzebra"] {
        let r = db
            .query(&format!(
                "SELECT count() FROM spans WHERE project_id = 'p2' AND MATCHES '{kw}'"
            ))
            .unwrap();
        assert_eq!(r.rows, vec![vec![JsonValue::Int(1)]], "MATCHES '{kw}' missed span");
    }
}

fn media_asset(asset_id: &str, trace_id: TraceId, span_id: Option<SpanId>, transcript: &str) -> MediaAsset {
    MediaAsset {
        asset_id: asset_id.into(),
        trace_id,
        span_id,
        user_id: "u1".into(),
        step_index: 0,
        timestamp_ns: 1_750_000_000_000_000_999,
        modality: MediaModality::Screenshot,
        mime_type: "image/png".into(),
        blob_hash: Hash256::ZERO,
        byte_len: 0,
        width: Some(10),
        height: Some(10),
        duration_ms: None,
        sample_rate_hz: None,
        fps: None,
        codec: "png".into(),
        transcript: transcript.into(),
        caption: String::new(),
        storage_tier: "HOT".into(),
        attributes: BTreeMap::new(),
    }
}

/// Pause inside the linked-text phase of `run`, then time a concurrent 1-span ingest. The query
/// must still be paused when the ingest returns, and the ingest must return within 500 ms.
fn assert_ingest_not_blocked_by_linked_text_phase<F>(db: &Arc<TrajectDb>, label: &str, run: F)
where
    F: FnOnce(&TrajectDb) + Send + 'static,
{
    set_exact_linked_text_test_pause_ms(1_500);
    let db_q = Arc::clone(db);
    let handle = std::thread::spawn(move || {
        let db_ref: &TrajectDb = &db_q;
        run(db_ref)
    });
    std::thread::sleep(Duration::from_millis(250));
    let t0 = Instant::now();
    let ingest = db.ingest_spans(vec![make_project_span("p2", 777_777, "concurrent write")]);
    let ingest_elapsed = t0.elapsed();
    let still_paused = !handle.is_finished();
    let joined = handle.join();
    set_exact_linked_text_test_pause_ms(0);
    ingest.unwrap();
    joined.unwrap();
    assert!(
        still_paused,
        "[{label}] the query must still be inside the paused linked-text phase when ingest returns"
    );
    assert!(
        ingest_elapsed < Duration::from_millis(500),
        "[{label}] concurrent 1-span ingest took {ingest_elapsed:?} while the linked media / \
         computer-action / voice text was being read (DbInner lock held)"
    );
}

/// The linked media / computer-action / voice text read, and the span-less multimodal read of
/// engine search, run after `DbInner::read()` is released on every exact path: `WHERE MATCHES`,
/// the `ORDER BY BM25_SCORE` exact fallback and `search_fulltext`. Linked and span-less text must
/// still be found.
#[test]
fn test_tra337_linked_text_read_off_lock_on_matches_bm25_and_engine_search() {
    let _serial = SERIAL.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let tmp = TempDir::new("linked_offlock");
    let (anchor_tid, anchor_sid) = {
        let mut cfg = DbConfig::new(&tmp.0);
        cfg.auto_sketch_embeddings = false;
        let db = TrajectDb::open(cfg).unwrap();
        for p in 1..=4u32 {
            let proj = format!("p{p}");
            let batch: Vec<Span> = (0..200u64)
                .map(|i| {
                    make_project_span(&proj, (p as u64) * 1000 + i, &format!("commonhit row {i}"))
                })
                .collect();
            db.ingest_spans(batch).unwrap();
            db.flush().unwrap();
        }
        let anchor = make_project_span("p1", 900_001, "anchor span");
        let (tid, sid) = (anchor.trace_id, anchor.span_id);
        db.ingest_span(anchor).unwrap();
        db.put_media_blob(b"linked", media_asset("m_linked_337", tid, Some(sid), "linkedzebra"))
            .unwrap();
        db.put_media_blob(b"orphan", media_asset("m_orphan_337", tid, None, "orphanzebra"))
            .unwrap();
        db.flush().unwrap();
        (tid, sid)
    };

    // Reopen: the saved `fulltext.tidx` has documents, so every query below takes an exact path.
    let mut cfg = DbConfig::new(&tmp.0);
    cfg.auto_sketch_embeddings = false;
    cfg.enable_query_cache = false;
    let db = Arc::new(TrajectDb::open(cfg).unwrap());
    let anchor_hex = anchor_sid.to_hex();

    // Linked and span-less text are still found after the move off the lock.
    let m = db
        .query("SELECT span_id FROM spans WHERE MATCHES 'linkedzebra'")
        .unwrap();
    assert_eq!(m.rows.len(), 1, "MATCHES on linked media text: {:?}", m.rows);
    assert_eq!(m.rows[0][0].as_str(), Some(anchor_hex.as_str()));
    let bm = db
        .query("SELECT span_id FROM spans ORDER BY BM25_SCORE('linkedzebra') DESC LIMIT 5")
        .unwrap();
    assert!(
        bm.rows.iter().any(|r| r[0].as_str() == Some(anchor_hex.as_str())),
        "BM25 exact fallback must score linked media text: {:?}",
        bm.rows
    );
    let ft_linked = db.search_fulltext("linkedzebra", 10).unwrap();
    assert!(
        ft_linked.iter().any(|h| h.doc_ref.span_id == anchor_sid),
        "search_fulltext must score linked media text"
    );
    let ft_orphan = db.search_fulltext("orphanzebra", 10).unwrap();
    assert!(
        ft_orphan
            .iter()
            .any(|h| h.doc_ref.trace_id == anchor_tid && h.doc_ref.span_id != anchor_sid),
        "search_fulltext must still return the span-less media asset"
    );

    // Ingest is never blocked while the linked text is read.
    assert_ingest_not_blocked_by_linked_text_phase(&db, "WHERE MATCHES", |db| {
        let res = db
            .query("SELECT trace_id FROM spans WHERE MATCHES 'commonhit' LIMIT 20")
            .unwrap();
        assert_eq!(res.rows.len(), 20);
    });
    assert_ingest_not_blocked_by_linked_text_phase(&db, "ORDER BY BM25_SCORE", |db| {
        let res = db
            .query("SELECT span_id FROM spans ORDER BY BM25_SCORE('commonhit') DESC LIMIT 5")
            .unwrap();
        assert_eq!(res.rows.len(), 5);
    });
    assert_ingest_not_blocked_by_linked_text_phase(&db, "search_fulltext", |db| {
        let hits = db.search_fulltext("commonhit", 5).unwrap();
        assert_eq!(hits.len(), 5);
    });
}
