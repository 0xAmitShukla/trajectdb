//! TRA-183: Verify ILIKE, CONTAINS, positionCaseInsensitive, and SEARCH_TEXT on bare columns
//! produce identical results before and after SYSTEM FLUSH when rows contain Unicode characters
//! whose `.to_lowercase()` folds into ASCII (Kelvin sign `\u{212A}`, Turkish `İ`, etc.),
//! while preserving Bloom segment pruning on ASCII-only segments.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};
use trajectdb::storage::bloom::BloomFilter;

static SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    let p = std::env::temp_dir().join(format!(
        "tdb_tra183_{tag}_{}_{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn make_span(id_num: u64, name: &str, output_text: &str, attr_note: Option<&str>) -> Span {
    let mut trace_bytes = [0u8; 16];
    trace_bytes[8..16].copy_from_slice(&id_num.to_be_bytes());
    let mut span_bytes = [0u8; 8];
    span_bytes.copy_from_slice(&id_num.to_be_bytes());
    let mut attributes = BTreeMap::new();
    if let Some(note) = attr_note {
        attributes.insert("note".to_string(), JsonValue::String(note.to_string()));
    }
    Span {
        trace_id: TraceId(trace_bytes),
        span_id: SpanId(span_bytes),
        parent_span_id: None,
        name: name.to_string(),
        kind: SpanKind::Llm,
        start_ns: 1_700_000_000_000_000_000 + id_num * 1_000_000,
        end_ns: 1_700_000_000_000_500_000 + id_num * 1_000_000,
        status: SpanStatus::Ok,
        status_message: String::new(),
        model: "gpt-4o".to_string(),
        provider: "openai".to_string(),
        input_tokens: 10,
        output_tokens: 10,
        cost_usd: 0.001,
        attributes,
        input_messages: Vec::new(),
        output_text: output_text.to_string(),
        tool_name: String::new(),
        tool_args: String::new(),
        tool_result: String::new(),
        events: Vec::new(),
        tags: Vec::new(),
        ..Default::default()
    }
}

fn query_count(db: &TrajectDb, sql: &str) -> (i64, usize) {
    let res = db.query(sql).unwrap_or_else(|e| panic!("SQL failed ({sql}): {e}"));
    let cnt = match res.rows.first().and_then(|r| r.first()) {
        Some(JsonValue::Int(i)) => *i,
        Some(JsonValue::Float(f)) => *f as i64,
        other => panic!("unexpected count cell for {sql}: {other:?}"),
    };
    (cnt, res.segments_pruned)
}

fn query_names(db: &TrajectDb, sql: &str) -> Vec<String> {
    let res = db.query(sql).unwrap_or_else(|e| panic!("SQL failed ({sql}): {e}"));
    let mut out: Vec<String> = res
        .rows
        .iter()
        .map(|r| match r.first() {
            Some(JsonValue::String(s)) => s.clone(),
            other => panic!("unexpected name cell for {sql}: {other:?}"),
        })
        .collect();
    out.sort();
    out
}

#[test]
fn test_tra183_kelvin_and_turkish_i_repros_before_and_after_flush() {
    let dir = temp_dir("repros");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    // Repro 1 (isolated segment): KELVIN SIGN (\u{212A}) + "ISS" lowercases to "kiss".
    // No ASCII "kis" exists anywhere in this segment!
    let s1 = make_span(1, "\u{212A}ISS_core", "\u{212A}ISS", Some("\u{212A}ISS_attr"));
    // Repro 2 (isolated segment): Turkish dotted capital İ (\u{0130}) lowercases to "i\u{0307}".
    let s2 = make_span(2, "dotted_bare", "\u{0130}", None);
    // Repro 2b (isolated segment): "AA\u{0130}BB" lowercases to "aai\u{0307}bb" -> ASCII 3-gram "aai".
    let s3 = make_span(3, "dotted_ascii3", "AA\u{0130}BB", Some("AA\u{0130}BB"));
    // Control row in its own segment.
    let s4 = make_span(4, "plain_control", "hello world", Some("plain"));

    // Verify memtable results BEFORE flush on a single DB, then flush each span into its
    // own isolated segment so cross-row trigrams cannot mask missing Bloom entries.
    db.ingest_spans(vec![s1.clone(), s2.clone(), s3.clone(), s4.clone()]).unwrap();

    let checks = [
        ("SELECT count() FROM spans WHERE output_text ILIKE '%kiss%'", 1i64),
        ("SELECT count() FROM spans WHERE positionCaseInsensitive(output_text, 'kiss') > 0", 1i64),
        ("SELECT count() FROM spans WHERE CONTAINS(output_text, 'kiss')", 1i64),
        ("SELECT count() FROM spans WHERE name ILIKE '%kiss%'", 1i64),
        ("SELECT count() FROM spans WHERE attributes->'note' ILIKE '%kiss%'", 1i64),
        ("SELECT count() FROM spans WHERE SEARCH_TEXT('kiss')", 1i64),
        ("SELECT count() FROM spans WHERE output_text ILIKE '%i\u{0307}%'", 2i64),
        ("SELECT count() FROM spans WHERE positionCaseInsensitive(output_text, 'i\u{0307}') > 0", 2i64),
        ("SELECT count() FROM spans WHERE CONTAINS(output_text, 'i\u{0307}')", 2i64),
        ("SELECT count() FROM spans WHERE output_text ILIKE '%aai%'", 1i64),
        ("SELECT count() FROM spans WHERE positionCaseInsensitive(output_text, 'aai') > 0", 1i64),
        ("SELECT count() FROM spans WHERE CONTAINS(output_text, 'aai')", 1i64),
        ("SELECT count() FROM spans WHERE attributes->'note' ILIKE '%aai%'", 1i64),
    ];

    for (sql, expected) in &checks {
        let (cnt, _) = query_count(&db, sql);
        assert_eq!(cnt, *expected, "BEFORE FLUSH mismatch for {sql}");
    }

    let dir_iso = temp_dir("repros_isolated");
    let db_iso = TrajectDb::open(DbConfig::new(&dir_iso)).unwrap();
    for sp in [s1, s2, s3, s4] {
        db_iso.ingest_spans(vec![sp]).unwrap();
        db_iso.query("SYSTEM FLUSH").unwrap();
    }

    for (sql, expected) in &checks {
        let (cnt, _) = query_count(&db_iso, sql);
        assert_eq!(cnt, *expected, "TRA-183: AFTER FLUSH mismatch for {sql}");
    }

    // Direct BloomFilter unit check for Unicode trigram insertion.
    let mut bf = BloomFilter::with_capacity(64, 12);
    bf.insert_trigrams("\u{212A}ISS", 256);
    bf.insert_trigrams("AA\u{0130}BB", 256);
    assert!(bf.may_contain_trigrams("kiss"), "BloomFilter must match 'kiss' for Kelvin sign");
    assert!(bf.may_contain_trigrams("aai"), "BloomFilter must match 'aai' for Turkish İ");
    assert!(!bf.may_contain_trigrams("zzzz_absent_ascii"), "BloomFilter must still prune absent ASCII");

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dir_iso);
}

#[test]
fn test_tra183_property_memtable_vs_flushed_unicode_and_ascii_pruning_control() {
    // 1. Property test: random strings with Kelvin sign (\u{212A}), İ (\u{0130}), ß (\u{00DF}),
    //    ſ (\u{017F}), ﬁ (\u{FB01}), and ASCII letters must return identical row sets before
    //    and after SYSTEM FLUSH for ILIKE, CONTAINS, and positionCaseInsensitive.
    let dir_prop = temp_dir("prop");
    let db_prop = TrajectDb::open(DbConfig::new(&dir_prop)).unwrap();

    let alphabet: &[&str] = &[
        "a", "i", "k", "s", "f", "l", "x", "A", "I", "K", "S",
        "\u{212A}", // KELVIN SIGN -> "k"
        "\u{0130}", // LATIN CAPITAL LETTER I WITH DOT ABOVE -> "i\u{0307}"
        "\u{00DF}", // LATIN SMALL LETTER SHARP S -> "ß"
        "\u{017F}", // LATIN SMALL LETTER LONG S -> "ſ"
        "\u{FB01}", // LATIN SMALL LIGATURE FI -> "ﬁ"
    ];

    let mut rng: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next_u64 = || -> u64 {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };

    let mut all_spans = Vec::with_capacity(30);
    for idx in 1..=30u64 {
        let len = 4 + (next_u64() as usize % 10);
        let mut s = String::new();
        for _ in 0..len {
            let pick = alphabet[(next_u64() as usize) % alphabet.len()];
            s.push_str(pick);
        }
        all_spans.push(make_span(idx, &format!("row_{idx:03}"), &s, Some(&s)));
    }
    db_prop.ingest_spans(all_spans.clone()).unwrap();

    let needles = [
        "kis", "kiss", "aai", "iss", "ksi", "aik", "ski", "ass", "fix", "fil",
        "kkk", "iii", "sss", "aki", "sik",
    ];

    let mut before_results: Vec<(String, Vec<String>)> = Vec::new();
    for needle in &needles {
        for sql in [
            format!("SELECT name FROM spans WHERE output_text ILIKE '%{needle}%'"),
            format!("SELECT name FROM spans WHERE CONTAINS(output_text, '{needle}')"),
            format!("SELECT name FROM spans WHERE positionCaseInsensitive(output_text, '{needle}') > 0"),
        ] {
            let rows = query_names(&db_prop, &sql);
            before_results.push((sql, rows));
        }
    }

    // Flush each span into its own segment so cross-row trigrams never mask Bloom bugs.
    let dir_flushed = temp_dir("prop_flushed");
    let db_flushed = TrajectDb::open(DbConfig::new(&dir_flushed)).unwrap();
    for sp in &all_spans {
        db_flushed.ingest_spans(vec![sp.clone()]).unwrap();
        db_flushed.query("SYSTEM FLUSH").unwrap();
    }

    let mut total_non_empty_queries = 0usize;
    for (sql, expected_rows) in &before_results {
        if !expected_rows.is_empty() {
            total_non_empty_queries += 1;
        }
        let after_rows = query_names(&db_flushed, sql);
        assert_eq!(
            &after_rows, expected_rows,
            "TRA-183 property mismatch (before vs after FLUSH) for {sql}"
        );
    }
    assert!(
        total_non_empty_queries >= 5,
        "property test should exercise matching needles (got {total_non_empty_queries})"
    );

    let _ = std::fs::remove_dir_all(&dir_prop);
    let _ = std::fs::remove_dir_all(&dir_flushed);

    // 2. Segment-pruning count control: ASCII-only segments MUST still be Bloom-pruned,
    //    even when the ASCII needle contains 'k', 'i', 's', 'f', 'l'.
    let dir_prune = temp_dir("prune_ctrl");
    let db_prune = TrajectDb::open(DbConfig::new(&dir_prune)).unwrap();

    for seg in 0..5u64 {
        let mut batch = Vec::new();
        for j in 0..10u64 {
            let id = seg * 100 + j + 1;
            let txt = if seg == 2 && j == 5 {
                "ascii_payload_with_target_needle_777_here".to_string()
            } else {
                format!("ordinary_alpha_segment_{seg}_row_{j}_omega")
            };
            batch.push(make_span(id, &format!("p_{id}"), &txt, Some("plain_meta")));
        }
        db_prune.ingest_spans(batch).unwrap();
        db_prune.query("SYSTEM FLUSH").unwrap();
    }

    let (hit_cnt, pruned_target) =
        query_count(&db_prune, "SELECT count() FROM spans WHERE output_text ILIKE '%target_needle_777%'");
    assert_eq!(hit_cnt, 1, "control ASCII target must match 1 row");
    assert!(
        pruned_target >= 4,
        "TRA-183: ASCII Bloom pruning regressed: expected >= 4 pruned segments out of 5, got {pruned_target}"
    );

    let (miss_cnt, pruned_kiss) =
        query_count(&db_prune, "SELECT count() FROM spans WHERE output_text ILIKE '%kiss%'");
    assert_eq!(miss_cnt, 0, "absent 'kiss' must match 0 rows");
    assert!(
        pruned_kiss >= 5,
        "TRA-183: ASCII Bloom pruning must remain active for 'kiss' (k/i/s): expected >= 5 pruned segments, got {pruned_kiss}"
    );

    let _ = std::fs::remove_dir_all(&dir_prune);
}
