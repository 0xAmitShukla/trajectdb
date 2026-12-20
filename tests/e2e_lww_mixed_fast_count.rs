//! Bounded-memory, exact scalar `COUNT()` over mixed LWW + plain/OTLP segments.
//!
//! Verifies that once a plain (non-`_version`) write turns read-time LWW deduplication on
//! (`lww_unreconciled`), `SELECT count() FROM spans` and `SELECT count() FROM spans WHERE ...`
//! stay well under tight `max_query_memory_bytes` budgets (including across restart without
//! `OPTIMIZE TABLE spans FINAL`), while preserving exact duplicate suppression, tombstone hiding,
//! higher-version predicate hiding, cross-tenant RLS isolation, raw `span_id` disambiguation,
//! PeerDB alias precedence, memtable precedence, and honest budget rejection at 1 byte.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use trajectdb::codec::json::JsonValue;
use trajectdb::model::ids::{ATTR_RAW_SPAN_ID, SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};
use trajectdb::{DbConfig, TrajectDb};

const BASE_NS: u64 = 1_780_500_000_000_000_000;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let nonce = SpanId::new_random().to_hex();
        let dir = std::env::temp_dir().join(format!("trajectdb_lww_mixed_count_{tag}_{nonce}"));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn base_cfg(dir: &Path, max_query_memory_bytes: usize) -> DbConfig {
    let mut cfg = DbConfig::new(dir);
    cfg.auto_sketch_embeddings = false;
    cfg.auto_cost_estimation = false;
    cfg.async_secondary_indexing = false;
    cfg.enable_query_cache = false;
    cfg.max_query_memory_bytes = max_query_memory_bytes;
    cfg.span_memtable_flush_rows = 10_000_000;
    cfg.span_memtable_flush_bytes = usize::MAX;
    cfg
}

fn make_span(
    tid: TraceId,
    sid: SpanId,
    model: &str,
    project_id: Option<&str>,
    version: Option<JsonValue>,
    deleted: Option<JsonValue>,
    ts_offset: u64,
) -> Span {
    let mut attrs = BTreeMap::new();
    if let Some(pid) = project_id {
        attrs.insert("project_id".into(), JsonValue::String(pid.into()));
    }
    if let Some(v) = version {
        attrs.insert("_version".into(), v);
    }
    if let Some(d) = deleted {
        attrs.insert("is_deleted".into(), d);
    }
    Span {
        trace_id: tid,
        span_id: sid,
        name: "llm".into(),
        kind: SpanKind::Llm,
        model: model.into(),
        start_ns: BASE_NS + ts_offset,
        end_ns: BASE_NS + ts_offset + 1_000,
        status: SpanStatus::Ok,
        attributes: attrs,
        ..Span::default()
    }
}

fn scalar_count(db: &TrajectDb, sql: &str, role: Option<&str>) -> i64 {
    let res = db.query_as_role(sql, role).unwrap();
    assert_eq!(res.rows.len(), 1, "expected 1 row for {sql}");
    assert_eq!(res.rows[0].len(), 1, "expected 1 col for {sql}");
    match &res.rows[0][0] {
        JsonValue::Int(i) => *i,
        other => panic!("expected int count for {sql}, got {other:?}"),
    }
}

/// 2,000 LWW spans cost `2,000 * 512 = 1,024,000 B` on the full-span fallback, which fails
/// under a `256 KiB` budget before this fix. Mixing in one plain span turns `lww_unreconciled`
/// on, and both unfiltered and `WHERE model = ...` counts must succeed before and after restart.
#[test]
fn mixed_lww_and_plain_count_stays_under_tight_budget_and_survives_restart() {
    let tmp = TempDir::new("restart");
    // 256 KiB: strictly smaller than 2,000 * 512 B (1 MiB) so the old full-span fallback fails.
    let tight_budget = 256 * 1024;

    let mut keys: Vec<(TraceId, SpanId)> = Vec::new();
    let mut expected_total = 0i64;
    let mut expected_gpt41 = 0i64;
    let mut expected_other = 0i64;

    {
        let db = TrajectDb::open(base_cfg(tmp.path(), tight_budget)).unwrap();
        let mut lww_batch = Vec::with_capacity(2_000);
        for i in 0..2_000usize {
            let tid = TraceId::new_random();
            let sid = SpanId::new_random();
            keys.push((tid, sid));
            let model = if i < 1_500 { "gpt-4.1" } else { "other" };
            lww_batch.push(make_span(
                tid,
                sid,
                model,
                Some("proj_a"),
                Some(JsonValue::Int(1)),
                None,
                i as u64,
            ));
        }
        expected_total += 2_000;
        expected_gpt41 += 1_500;
        expected_other += 500;
        db.ingest_spans_lww(lww_batch).unwrap();
        db.flush().unwrap();

        // Mix in:
        // 1) 1 brand-new plain span (no `_version`), mirroring OTLP `/v1/traces` ingest.
        // 2) 1 stale plain duplicate of key[0] (`model='gpt-4.1'`, must NOT double-count or hide v1).
        // 3) 1 higher-version tombstone of key[1] (`model='gpt-4.1'`, must disappear from all counts).
        // 4) 1 higher-version update of key[2] changing `model` from `'gpt-4.1'` to `'other'`.
        let plain_new = make_span(
            TraceId::new_random(),
            SpanId::new_random(),
            "gpt-4.1",
            Some("proj_a"),
            None,
            None,
            10_000,
        );
        expected_total += 1;
        expected_gpt41 += 1;

        let stale_dup = make_span(
            keys[0].0,
            keys[0].1,
            "other",
            Some("proj_a"),
            None,
            None,
            10_001,
        );
        let tombstone_v2 = make_span(
            keys[1].0,
            keys[1].1,
            "gpt-4.1",
            Some("proj_a"),
            Some(JsonValue::Int(2)),
            Some(JsonValue::Bool(true)),
            10_002,
        );
        expected_total -= 1;
        expected_gpt41 -= 1;

        let model_change_v2 = make_span(
            keys[2].0,
            keys[2].1,
            "other",
            Some("proj_a"),
            Some(JsonValue::Int(2)),
            None,
            10_003,
        );
        expected_gpt41 -= 1;
        expected_other += 1;

        db.ingest_spans(vec![plain_new, stale_dup, tombstone_v2, model_change_v2])
            .unwrap();
        assert!(
            tmp.path().join("lww_unreconciled").exists(),
            "plain write into store with LWW rows must persist lww_unreconciled"
        );
        db.flush().unwrap();

        assert_eq!(scalar_count(&db, "SELECT count() FROM spans", None), expected_total);
        assert_eq!(scalar_count(&db, "SELECT count(*) FROM spans", None), expected_total);
        assert_eq!(scalar_count(&db, "SELECT count(1) FROM spans", None), expected_total);
        assert_eq!(
            scalar_count(&db, "SELECT count() FROM spans WHERE model = 'gpt-4.1'", None),
            expected_gpt41
        );
        assert_eq!(
            scalar_count(&db, "SELECT count() FROM spans WHERE model = 'other'", None),
            expected_other
        );
        assert_eq!(
            scalar_count(&db, "SELECT count() FROM spans WHERE model = 'nonexistent'", None),
            0
        );

        // Also verify memtable + flushed segment mixed precedence without flushing.
        let mem_new = make_span(
            TraceId::new_random(),
            SpanId::new_random(),
            "gpt-4.1",
            Some("proj_a"),
            None,
            None,
            20_000,
        );
        let mem_tombstone = make_span(
            keys[3].0,
            keys[3].1,
            "gpt-4.1",
            Some("proj_a"),
            Some(JsonValue::Int(3)),
            Some(JsonValue::Bool(true)),
            20_001,
        );
        let mem_dup = make_span(
            keys[4].0,
            keys[4].1,
            "gpt-4.1",
            Some("proj_a"),
            None,
            None,
            20_002,
        );
        db.ingest_spans(vec![mem_new, mem_tombstone, mem_dup])
            .unwrap();
        assert_eq!(scalar_count(&db, "SELECT count() FROM spans", None), expected_total);
        assert_eq!(
            scalar_count(&db, "SELECT count() FROM spans WHERE model = 'gpt-4.1'", None),
            expected_gpt41
        );
        db.flush().unwrap();
    }

    // Reopen under the same tight budget WITHOUT running `OPTIMIZE TABLE spans FINAL`.
    let db = TrajectDb::open(base_cfg(tmp.path(), tight_budget)).unwrap();
    assert!(
        tmp.path().join("lww_unreconciled").exists(),
        "lww_unreconciled must survive restart"
    );
    assert_eq!(scalar_count(&db, "SELECT count() FROM spans", None), expected_total);
    assert_eq!(
        scalar_count(&db, "SELECT count() FROM spans WHERE model = 'gpt-4.1'", None),
        expected_gpt41
    );
    assert_eq!(
        scalar_count(&db, "SELECT count() FROM spans WHERE model = 'other'", None),
        expected_other
    );
}

/// Forces multi-pass radix splitting under an ultra-tight `32 KiB` query budget over 1,500
/// distinct keys (`1,500 * 96 B = 144 KiB` >> `16 KiB` per-partition cap).
#[test]
fn mixed_lww_count_splits_partitions_when_keyset_exceeds_budget() {
    let tmp = TempDir::new("split");
    let db = TrajectDb::open(base_cfg(tmp.path(), 32 * 1024)).unwrap();

    let mut lww_batch = Vec::with_capacity(1_500);
    let mut first_key = None;
    for i in 0..1_500usize {
        let tid = TraceId::new_random();
        let sid = SpanId::new_random();
        if i == 0 {
            first_key = Some((tid, sid));
        }
        lww_batch.push(make_span(
            tid,
            sid,
            if i % 3 == 0 { "gpt-4.1" } else { "mini" },
            Some("proj_s"),
            Some(JsonValue::Int(1)),
            None,
            i as u64,
        ));
    }
    db.ingest_spans_lww(lww_batch).unwrap();
    db.flush().unwrap();

    let (tid0, sid0) = first_key.unwrap();
    let plain_dup = make_span(tid0, sid0, "mini", Some("proj_s"), None, None, 9_000);
    let plain_new = make_span(
        TraceId::new_random(),
        SpanId::new_random(),
        "gpt-4.1",
        Some("proj_s"),
        None,
        None,
        9_001,
    );
    db.ingest_spans(vec![plain_dup, plain_new]).unwrap();
    db.flush().unwrap();

    assert_eq!(scalar_count(&db, "SELECT count() FROM spans", None), 1_501);
    assert_eq!(
        scalar_count(&db, "SELECT count() FROM spans WHERE model = 'gpt-4.1'", None),
        501
    );
    assert_eq!(
        scalar_count(&db, "SELECT count() FROM spans WHERE model = 'mini'", None),
        1_000
    );
}

/// Checks tenant RLS isolation, cross-tenant same `(trace_id, span_id)` independence,
/// non-canonical `raw_span_id` disambiguation, and PeerDB alias precedence (`_version` malformed
/// string must override `_peerdb_version`).
#[test]
fn mixed_lww_count_preserves_rls_raw_ids_and_peerdb_precedence() {
    let tmp = TempDir::new("correctness");
    let db = TrajectDb::open(base_cfg(tmp.path(), 128 * 1024)).unwrap();

    db.query("CREATE ROLE role_alpha API_KEY 'key_alpha_lwwcnt'")
        .unwrap();
    db.query("GRANT SELECT ON spans TO role_alpha").unwrap();
    db.query("CREATE POLICY pol_alpha ON spans FOR role_alpha USING project_id = 'alpha'")
        .unwrap();

    let shared_tid = TraceId::new_random();
    let shared_sid = SpanId::new_random();

    // Alpha v1 live; Beta v2 tombstone on the exact same (trace_id, span_id).
    let alpha_live = make_span(
        shared_tid,
        shared_sid,
        "gpt-4.1",
        Some("alpha"),
        Some(JsonValue::Int(1)),
        None,
        1,
    );
    let beta_tomb = make_span(
        shared_tid,
        shared_sid,
        "gpt-4.1",
        Some("beta"),
        Some(JsonValue::Int(2)),
        Some(JsonValue::Bool(true)),
        2,
    );

    // Two spans sharing identical compact `(trace_id, span_id)` bytes but distinct raw span IDs.
    let raw_tid = TraceId::new_random();
    let raw_sid = SpanId::new_random();
    let mut raw_a = make_span(
        raw_tid,
        raw_sid,
        "gpt-4.1",
        Some("alpha"),
        Some(JsonValue::Int(1)),
        None,
        3,
    );
    raw_a
        .attributes
        .insert(ATTR_RAW_SPAN_ID.into(), JsonValue::String("ext-span-A".into()));
    let mut raw_b = make_span(
        raw_tid,
        raw_sid,
        "gpt-4.1",
        Some("alpha"),
        Some(JsonValue::Int(1)),
        None,
        4,
    );
    raw_b
        .attributes
        .insert(ATTR_RAW_SPAN_ID.into(), JsonValue::String("ext-span-B".into()));

    // Native malformed `_version: "bad"` overrides `_peerdb_version: 5` -> effective version 0.
    let peer_tid = TraceId::new_random();
    let peer_sid = SpanId::new_random();
    let mut peer_overridden = make_span(
        peer_tid,
        peer_sid,
        "old-model",
        Some("alpha"),
        Some(JsonValue::String("bad".into())),
        None,
        5,
    );
    peer_overridden
        .attributes
        .insert("_peerdb_version".into(), JsonValue::Int(5));

    db.ingest_spans_lww(vec![alpha_live, beta_tomb, raw_a, raw_b, peer_overridden])
        .unwrap();
    db.flush().unwrap();

    // Unreconciled plain write turns `lww_unreconciled` on.
    // A version-1 live span for `peer_tid/peer_sid` must beat `peer_overridden` (effective v0).
    let peer_winner = make_span(
        peer_tid,
        peer_sid,
        "new-model",
        Some("alpha"),
        Some(JsonValue::Int(1)),
        None,
        6,
    );
    let beta_plain = make_span(
        TraceId::new_random(),
        SpanId::new_random(),
        "gpt-4.1",
        Some("beta"),
        None,
        None,
        7,
    );
    db.ingest_spans(vec![peer_winner, beta_plain]).unwrap();
    db.flush().unwrap();

    // Total live: alpha_live (1) + raw_a (1) + raw_b (1) + peer_winner (1) + beta_plain (1) = 5.
    assert_eq!(scalar_count(&db, "SELECT count() FROM spans", None), 5);
    // Alpha-visible live: alpha_live + raw_a + raw_b + peer_winner = 4.
    assert_eq!(
        scalar_count(&db, "SELECT count() FROM spans", Some("role_alpha")),
        4
    );
    assert_eq!(
        scalar_count(
            &db,
            "SELECT count() FROM spans WHERE model = 'gpt-4.1'",
            Some("role_alpha"),
        ),
        3
    );
    assert_eq!(
        scalar_count(
            &db,
            "SELECT count() FROM spans WHERE model = 'old-model'",
            Some("role_alpha"),
        ),
        0
    );
    assert_eq!(
        scalar_count(
            &db,
            "SELECT count() FROM spans WHERE model = 'new-model'",
            Some("role_alpha"),
        ),
        1
    );
}

/// Ensures an impossibly small `max_query_memory_bytes = 1` cap is still strictly enforced.
#[test]
fn mixed_lww_count_still_enforces_one_byte_budget() {
    let tmp = TempDir::new("one_byte");
    {
        let db = TrajectDb::open(base_cfg(tmp.path(), 256 * 1024)).unwrap();
        let tid = TraceId::new_random();
        let sid = SpanId::new_random();
        db.ingest_spans_lww(vec![make_span(
            tid,
            sid,
            "gpt-4.1",
            Some("proj"),
            Some(JsonValue::Int(1)),
            None,
            1,
        )])
        .unwrap();
        db.flush().unwrap();
        db.ingest_spans(vec![make_span(
            TraceId::new_random(),
            SpanId::new_random(),
            "gpt-4.1",
            Some("proj"),
            None,
            None,
            2,
        )])
        .unwrap();
        db.flush().unwrap();
    }

    let db = TrajectDb::open(base_cfg(tmp.path(), 1)).unwrap();
    let err = db
        .query("SELECT count() FROM spans")
        .expect_err("1-byte budget must still fail");
    assert!(
        err.to_string().contains("max_query_memory_bytes"),
        "unexpected error: {err}"
    );
}
