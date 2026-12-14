//! Generic and specialized hybrid search must use the same ranks.
use std::sync::Arc;
use trajectdb::storage::object_store::{InMemoryObjectStore, ObjectStore};
use trajectdb::storage::stateless_ingest::{StatelessDurability, StatelessS3Config};
use trajectdb::{DbConfig, Span, SpanId, TraceId, TrajectDb};

const RRF: &str = "RRF(BM25_SCORE('timeout'), COSINE_DISTANCE(embedding,[1,0,0,0]))";
fn spans() -> Vec<Span> {
    (1..=22u64)
        .map(|i| {
            let (text, embedding) = match i {
                1 => ("timeout timeout timeout".to_owned(), vec![0., 1., 0., 0.]),
                2 => (
                    format!("timeout {}", "lorem ".repeat(600)),
                    vec![1., 0., 0., 0.],
                ),
                _ => ("ok".to_owned(), vec![0.9, 0.1, 0., 0.]),
            };
            Span {
                trace_id: TraceId((i as u128).to_be_bytes()),
                span_id: SpanId(i.to_be_bytes()),
                name: format!("d{i}"),
                output_text: text,
                embedding: Some(embedding),
                start_ns: 1_750_000_000_000_000_000 + i,
                end_ns: 1_750_000_000_000_000_900 + i,
                ..Default::default()
            }
        })
        .collect()
}

fn assert_ranks(db: &TrajectDb, sql: &str, ordered: bool) {
    let result = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let rows = result.rows;
    if ordered {
        assert_eq!(rows[0][0].as_str(), Some("d2"), "{sql}");
        assert_eq!(rows[1][0].as_str(), Some("d1"), "{sql}");
    }
    for (name, want) in [("d1", 1. / 61. + 1. / 82.), ("d2", 1. / 61. + 1. / 62.)] {
        let row = rows.iter().find(|r| r[0].as_str() == Some(name)).unwrap();
        let got = row[1].as_f64().unwrap();
        assert!(
            (got - want).abs() < 1e-9,
            "{sql}: {name} got {got}, expected {want}"
        );
    }
}
fn local(test: impl Fn(&TrajectDb)) {
    let path = std::env::temp_dir().join(format!("rrf_{}", SpanId::new_random().to_hex()));
    let mut cfg = DbConfig::new(&path);
    cfg.enable_query_cache = false;
    cfg.vector_dim = 4;
    let db = TrajectDb::open(cfg).unwrap();
    db.ingest_spans(spans()).unwrap();
    test(&db);
    db.flush().unwrap();
    test(&db);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
#[test]
fn cbo_and_numeric_controls() {
    local(|db| {
        let score = db.query("SELECT RRF(1,2,60)").unwrap().rows[0][0]
            .as_f64()
            .unwrap();
        assert!((score - (1. / 61. + 1. / 62.)).abs() < 1e-9);
        assert_ranks(
            db,
            &format!("SELECT name,{RRF} AS h FROM spans ORDER BY h DESC LIMIT 5"),
            true,
        );
    })
}
#[test]
fn alias() {
    local(|db| {
        assert_ranks(
            db,
            &format!("SELECT name,{RRF} AS h FROM spans AS s ORDER BY h DESC LIMIT 5"),
            true,
        )
    })
}
#[test]
fn second_key() {
    local(|db| {
        assert_ranks(
            db,
            &format!("SELECT name,{RRF} AS h FROM spans ORDER BY h DESC, span_id LIMIT 5"),
            true,
        )
    })
}
#[test]
fn no_limit() {
    local(|db| {
        assert_ranks(
            db,
            &format!("SELECT name,{RRF} AS h FROM spans ORDER BY h DESC"),
            true,
        )
    })
}
#[test]
fn ascending() {
    local(|db| {
        assert_ranks(
            db,
            &format!("SELECT name,{RRF} AS h FROM spans ORDER BY h ASC LIMIT 22"),
            false,
        )
    })
}
#[test]
fn projection_only_and_grouping() {
    local(|db| {
        for sql in [
            format!("SELECT name,{RRF} AS h FROM spans ORDER BY span_id LIMIT 2"),
            format!("SELECT DISTINCT name,{RRF} AS h FROM spans ORDER BY h DESC LIMIT 5"),
            format!("SELECT name,MAX({RRF}) AS h FROM spans GROUP BY name ORDER BY h DESC LIMIT 5"),
        ] {
            assert_ranks(db, &sql, !sql.ends_with("LIMIT 2"));
        }
    })
}
#[test]
fn where_before_rank_and_swapped_weights() {
    local(|db| {
        let rows=db.query("SELECT name, RRF(COSINE_DISTANCE(embedding,[1,0,0,0]),BM25_SCORE('timeout'),60,2,3) AS h FROM spans WHERE name IN ('d1','d2') ORDER BY name").unwrap().rows;
        assert_eq!(rows.len(), 2);
        for (r, expected) in rows.iter().zip([2. / 62. + 3. / 61., 2. / 61. + 3. / 62.]) {
            assert!((r[1].as_f64().unwrap() - expected).abs() < 1e-9, "{r:?}");
        }
    })
}
#[test]
fn stateless_manifest() {
    let dir = std::env::temp_dir().join(format!("rrf_s3_{}", SpanId::new_random().to_hex()));
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let open = |name: &str| {
        TrajectDb::open_stateless_s3(
            Arc::clone(&store),
            StatelessS3Config::new("rank-corpus", dir.join(name))
                .with_durability(StatelessDurability::Sync)
                .with_manifest_poll_ttl_ms(0),
            None,
        )
        .unwrap()
    };
    let db = open("writer");
    db.ingest_spans(spans()).unwrap();
    db.stateless_s3().unwrap().flush().unwrap();
    let reader = open("reader");
    assert_ranks(
        &reader,
        &format!("SELECT name,{RRF} AS h FROM spans ORDER BY h DESC LIMIT 5"),
        true,
    );
    drop((reader, db));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn other_vector_column_and_independent_order_expression() {
    local(|db| {
        assert_ranks(
            db,
            "SELECT name,RRF(BM25_SCORE(output_text,'timeout'), COSINE_DISTANCE(v,[1,0,0,0])) AS h FROM (SELECT trace_id,span_id,name,output_text,embedding AS v FROM spans) AS docs ORDER BY h DESC LIMIT 5",
            true,
        );
        let sql = format!(
            "SELECT name,{RRF} AS h,RRF(BM25_SCORE('timeout'),DOT_PRODUCT(embedding,[0,1,0,0])) AS flipped FROM spans ORDER BY h DESC LIMIT 2"
        );
        assert_ranks(db, &sql, true);
        let rows = db.query(&sql).unwrap().rows;
        assert!((rows[1][2].as_f64().unwrap() - 2. / 61.).abs() < 1e-9);
        let ordered = db
            .query(&format!(
                "SELECT name FROM spans ORDER BY {RRF} DESC, name LIMIT 2"
            ))
            .unwrap()
            .rows;
        assert_eq!(ordered[0][0].as_str(), Some("d2"));
        assert_eq!(ordered[1][0].as_str(), Some("d1"));
    })
}

/// Lexical and vector ranks run in opposite directions, so the best fused
/// rows sit outside one leg's first max(64, 4 x LIMIT) hits. The top-k plan
/// must still return the rows and values of the generic ranker.
#[test]
fn ranks_beyond_the_top_k_candidate_cap() {
    let n = 100u64;
    let path = std::env::temp_dir().join(format!("rrf_cap_{}", SpanId::new_random().to_hex()));
    let mut cfg = DbConfig::new(&path);
    cfg.enable_query_cache = false;
    cfg.vector_dim = 4;
    let db = TrajectDb::open(cfg).unwrap();
    db.ingest_spans(
        (0..n)
            .map(|i| {
                // Cosine distance to [1,0,0,0] falls as i rises, so r_i has
                // vector rank n - i. BM25 for 'timeout' falls as the text
                // grows with i, so r_i has BM25 rank i + 1; r98 and r99 do
                // not match. Names keep one length so only the text varies.
                let angle = (n - 1 - i) as f32 * 0.01;
                Span {
                    trace_id: TraceId(((i + 1) as u128).to_be_bytes()),
                    span_id: SpanId((i + 1).to_be_bytes()),
                    name: format!("r{i:02}"),
                    output_text: if i + 2 < n {
                        format!("timeout{}", " lorem".repeat(i as usize))
                    } else {
                        "ok".to_owned()
                    },
                    embedding: Some(vec![angle.cos(), angle.sin(), 0., 0.]),
                    start_ns: 1_750_000_000_000_000_000 + i,
                    end_ns: 1_750_000_000_000_000_900 + i,
                    ..Default::default()
                }
            })
            .collect(),
    )
    .unwrap();
    // r00: BM25 rank 1, vector rank 100. r01: BM25 rank 2, vector rank 99.
    let expected = [
        ("r00", 1. / 61. + 1. / 160.),
        ("r01", 1. / 62. + 1. / 159.),
    ];
    for phase in ["hot", "cold"] {
        if phase == "cold" {
            db.flush().unwrap();
        }
        for sql in [
            format!("SELECT name,{RRF} AS h FROM spans ORDER BY h DESC LIMIT 2"),
            format!("SELECT name,{RRF} AS h FROM spans AS s ORDER BY h DESC LIMIT 2"),
            format!("SELECT name,{RRF} AS h FROM spans ORDER BY h DESC, span_id LIMIT 2"),
            format!("SELECT name,{RRF} AS h FROM spans ORDER BY h DESC"),
        ] {
            let rows = db
                .query(&sql)
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
                .rows;
            assert!(rows.len() >= 2, "{phase} {sql}: {rows:?}");
            for (row, (name, want)) in rows.iter().zip(expected) {
                assert_eq!(row[0].as_str(), Some(name), "{phase} {sql}: {rows:?}");
                let got = row[1].as_f64().unwrap();
                assert!(
                    (got - want).abs() < 1e-9,
                    "{phase} {sql}: {name} got {got}, expected {want}"
                );
            }
        }
    }
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn generic_rrf_ranks_only_visible_rows_and_omits_missing_legs() {
    use trajectdb::security::{RlsPolicy, RoleDef};
    let dir = std::env::temp_dir().join(format!("rrf_rls_{}", SpanId::new_random().to_hex()));
    let mut cfg = DbConfig::new(&dir);
    cfg.auto_sketch_embeddings = false;
    let db = TrajectDb::open(cfg).unwrap();
    let mut rows = spans();
    for (i, s) in rows.iter_mut().enumerate() {
        s.user_id = if i < 3 { "one" } else { "two" }.into();
    }
    rows[0].embedding = None;
    db.ingest_spans(rows).unwrap();
    db.create_role(RoleDef {
        role_name: "reader".into(),
        is_superuser: false,
        can_write: false,
        can_admin: false,
        allowed_tables: std::collections::HashSet::from(["spans".into()]),
        api_key: None,
        created_ns: 1,
    })
    .unwrap();
    db.create_policy(RlsPolicy {
        role_name: "reader".into(),
        policy_name: "visible".into(),
        table_name: "spans".into(),
        filter_column: "user_id".into(),
        filter_value: "one".into(),
        created_ns: 1,
    })
    .unwrap();
    let result = db
        .query_as_role(
            &format!("SELECT name,{RRF} AS h FROM spans ORDER BY name"),
            Some("reader"),
        )
        .unwrap();
    assert_eq!(result.rows.len(), 3);
    for (r, expected) in result
        .rows
        .iter()
        .zip([1. / 61., 1. / 62. + 1. / 61., 1. / 62.])
    {
        assert!((r[1].as_f64().unwrap() - expected).abs() < 1e-9, "{r:?}");
    }
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn streaming_and_generic_rrf_agree_beyond_64_row_cap() {
    let dir = std::env::temp_dir().join(format!("rrf_large_{}", SpanId::new_random().to_hex()));
    let mut cfg = DbConfig::new(&dir);
    cfg.auto_sketch_embeddings = false;
    cfg.disable_inmem_secondary_indexes = true;
    let db = TrajectDb::open(cfg).unwrap();

    // Build 120 spans (> old 64-entry leg cap): one doc has BM25 rank 1 and vector rank ~100.
    let mut batch = Vec::with_capacity(120);
    for i in 0..120usize {
        let mut emb = vec![0.0f32; 4];
        if i == 100 {
            emb[0] = 0.01;
            emb[1] = 1.0;
        } else {
            let angle = (i as f32) * 0.005;
            emb[0] = angle.cos();
            emb[1] = angle.sin();
        }
        batch.push(Span {
            trace_id: TraceId([(i + 1) as u8; 16]),
            span_id: SpanId(((i + 1) as u64).to_be_bytes()),
            name: format!("d{i:03}"),
            output_text: if i == 100 {
                "targetneedle targetneedle".into()
            } else {
                format!("background filler {i}")
            },
            embedding: Some(emb),
            start_ns: 1_000 + i as u64,
            end_ns: 2_000 + i as u64,
            ..Span::default()
        });
    }
    db.ingest_spans(batch).unwrap();
    db.flush().unwrap();

    let rrf_expr = "RRF(BM25_SCORE('targetneedle'), COSINE_DISTANCE(embedding, [1.0, 0.0, 0.0, 0.0]), 60)";
    let q1 = db
        .query(&format!(
            "SELECT name, {rrf_expr} AS h FROM spans ORDER BY {rrf_expr} DESC LIMIT 5"
        ))
        .unwrap();
    let q3 = db
        .query(&format!(
            "SELECT name, {rrf_expr} AS h FROM spans ORDER BY h DESC"
        ))
        .unwrap();
    assert_eq!(q1.rows.len(), 5);
    for i in 0..5 {
        assert_eq!(q1.rows[i][0], q3.rows[i][0], "rank {i} name mismatch");
        let h1 = q1.rows[i][1].as_f64().unwrap();
        let h3 = q3.rows[i][1].as_f64().unwrap();
        assert!(
            (h1 - h3).abs() < 1e-9,
            "rank {i} score mismatch: streaming={h1} generic={h3}"
        );
    }
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}
