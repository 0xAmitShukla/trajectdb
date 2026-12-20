use std::path::PathBuf;

use trajectdb::codec::json::JsonValue;
use trajectdb::{Span, SpanId, SpanKind, TraceId, TrajectDb};

const TEXT: &str = "database connection pool exhausted";
const READER: Option<&str> = Some("acme_reader");
const ADMIN: Option<&str> = Some("ops");

fn open() -> (TrajectDb, PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "similar_filtered_{}",
        SpanId::new_random().to_hex()
    ));
    let db = TrajectDb::open_path(&dir).expect("open with default settings");
    db.query("CREATE ROLE ops SUPERUSER API_KEY 'adm'")
        .expect("create admin");
    for sql in [
        "CREATE ROLE acme_reader API_KEY 'ka'",
        "GRANT SELECT ON spans TO acme_reader",
        "GRANT SELECT ON traces TO acme_reader",
        "CREATE POLICY acme_rls ON spans FOR acme_reader USING (project_id = 'acme')",
    ] {
        db.query_as_role(sql, ADMIN).expect("configure reader");
    }
    (db, dir)
}

fn span(project: &str, output: &str) -> Span {
    let mut sp = Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        kind: SpanKind::Llm,
        start_ns: 1000,
        end_ns: 2000,
        output_text: output.into(),
        ..Span::default()
    };
    sp.attributes
        .insert("project_id".into(), JsonValue::String(project.into()));
    if project == "acme" {
        sp.attributes
            .insert("environment".into(), JsonValue::String("staging".into()));
    }
    sp
}

fn ingest_acme(db: &TrajectDb) {
    let output = format!("{TEXT} on replica db-7 during the nightly batch job");
    db.ingest_spans((0..50).map(|_| span("acme", &output)).collect())
        .expect("ingest reader's spans");
}

fn check_top(db: &TrajectDb, role: Option<&str>, filter: &str, project: &str) {
    let sql =
        format!("SELECT span_id, project_id FROM spans WHERE {filter} SIMILAR_TO '{TEXT}' TOP 20");
    let result = db.query_as_role(&sql, role).expect("query nearest spans");
    assert_eq!(result.rows.len(), 20, "{role:?}: {sql}");
    assert!(
        result.rows.iter().all(|r| r[1].as_str() == Some(project)),
        "{role:?}: {sql}"
    );
}

#[test]
fn top_k_is_scoped_by_rls_and_other_predicates() {
    let (db, dir) = open();
    ingest_acme(&db);
    check_top(&db, READER, "", "acme");
    db.ingest_spans((0..500).map(|_| span("other", TEXT)).collect())
        .expect("ingest closer spans");
    check_top(&db, ADMIN, "", "other");
    let count = db
        .query_as_role(
            "SELECT count(*) FROM spans WHERE project_id = 'acme'",
            ADMIN,
        )
        .expect("count acme");
    assert_eq!(count.rows[0][0].as_f64(), Some(50.0));
    check_top(&db, READER, "", "acme");
    check_top(&db, ADMIN, "project_id = 'acme' AND", "acme");
    check_top(&db, ADMIN, "environment = 'staging' AND", "acme");
    let split = db
        .query_as_role(
            &format!(
                "SELECT project_id FROM spans WHERE \
            (project_id = 'acme' AND SIMILAR_TO '{TEXT}' TOP 2) OR \
            (project_id = 'other' AND SIMILAR_TO '{TEXT}' TOP 3)"
            ),
            ADMIN,
        )
        .expect("independent branches with the same query text");
    assert_eq!(split.rows.len(), 5);
    assert_eq!(
        split
            .rows
            .iter()
            .filter(|r| r[0].as_str() == Some("acme"))
            .count(),
        2
    );
    let nested = db
        .query_as_role(
            &format!(
                "SELECT project_id FROM spans WHERE SIMILAR_TO '{TEXT}' TOP 5 \
            AND (project_id = 'acme' OR SIMILAR_TO '{TEXT}' TOP 2)"
            ),
            ADMIN,
        )
        .expect("a mixed OR sibling cannot restrict the first ranking");
    assert_eq!(nested.rows.len(), 2);
    assert!(nested.rows.iter().all(|r| r[0].as_str() == Some("other")));

    db.flush().expect("flush to columnar segments");
    // A function of a promoted column isn't a compiled vector predicate.
    check_top(&db, ADMIN, "LOWER(project_id) = 'acme' AND", "acme");
    let aggregate = db.query_as_role(
        &format!("SELECT count(*) FROM spans WHERE SIMILAR_TO '{TEXT}' TOP 11 AND environment = 'staging'"),
        READER,
    ).expect("filtered aggregate");
    assert_eq!(aggregate.rows[0][0].as_f64(), Some(11.0));
    let rows = db
        .query_as_role(
            &format!(
                "SELECT s.output_text FROM spans AS s WHERE SIMILAR_TO '{TEXT}' TOP 7 LIMIT 9"
            ),
            READER,
        )
        .expect("materialized spans");
    assert_eq!(rows.rows.len(), 7);
    assert!(
        rows.rows
            .iter()
            .all(|r| r[0].as_str().is_some_and(|s| s.contains("replica")))
    );
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn spans_beyond_the_auto_sketch_cap_compete_with_indexed_spans() {
    let (db, dir) = open();
    for _ in 0..25 {
        db.ingest_spans((0..1000).map(|_| span("other", "unrelated")).collect())
            .expect("fill hot vector index");
    }
    db.sync_secondary_indexes();
    assert_eq!(db.stats().expect("index size").vector_nodes, 25_000);
    ingest_acme(&db);
    check_top(&db, READER, "", "acme");
    assert_eq!(
        db.stats().expect("index remains capped").vector_nodes,
        25_000
    );
    // Even an already full top k must admit a closer, unindexed row.
    let (_, exact) = db
        .ingest_span(span("acme", TEXT))
        .expect("ingest exact match");
    let mut custom = span("acme", "scheduler timeout");
    custom.kind = SpanKind::Custom;
    let mut error = span("acme", "scheduler timeout");
    error.kind = SpanKind::Custom;
    error.status = trajectdb::SpanStatus::Error;
    let error_id = error.span_id.to_hex();
    db.ingest_spans(vec![custom, error])
        .expect("ingest custom spans above the cap");
    db.flush().expect("flush uncovered rows");
    for filter in ["", "project_id = 'acme' AND"] {
        let sql = format!("SELECT span_id FROM spans WHERE {filter} SIMILAR_TO '{TEXT}' TOP 1");
        let result = db
            .query_as_role(&sql, ADMIN)
            .expect("rank covered and uncovered rows together");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0].as_str(), Some(exact.to_hex().as_str()));
    }
    // Reuse the same physical rows for a different query vector, not the previous top set.
    let errors = db
        .query_as_role(
            "SELECT span_id FROM spans WHERE SIMILAR_TO 'scheduler timeout' TOP 1",
            READER,
        )
        .expect("include errors regardless of kind");
    assert_eq!(errors.rows.len(), 1);
    assert_eq!(errors.rows[0][0].as_str(), Some(error_id.as_str()));
    let custom = db.query_as_role(
        "SELECT span_id FROM spans WHERE kind = 'CUSTOM' AND SIMILAR_TO 'scheduler timeout' TOP 2", READER,
    ).expect("exclude non-sketchable custom spans");
    assert_eq!(custom.rows, errors.rows);
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn filtered_ranking_uses_explicit_vectors_before_order_and_limit() {
    use trajectdb::storage::vector::{DEFAULT_SKETCH_DIM, embed_text_sketch};

    let (db, dir) = open();
    let query = embed_text_sketch(TEXT, DEFAULT_SKETCH_DIM);
    let mut far = span("acme", TEXT);
    far.embedding = Some(query.iter().map(|x| -x).collect());
    let mut near = span("acme", "different output");
    // Orthogonal to the query: strictly better than the opposite vector but
    // strictly worse than the other project's exact match, regardless of ID order.
    let mut orthogonal = vec![0.0; query.len()];
    for (&[x, y], dst) in query
        .as_chunks::<2>()
        .0
        .iter()
        .zip(orthogonal.as_chunks_mut::<2>().0)
    {
        *dst = [-y, x];
    }
    near.embedding = Some(orthogonal);
    near.start_ns = 1500;
    let expected = near.span_id.to_hex();
    db.ingest_spans(vec![far, near, span("other", TEXT)])
        .expect("ingest explicit vectors");
    let global = db
        .query_as_role(
            &format!("SELECT project_id FROM spans WHERE SIMILAR_TO '{TEXT}' TOP 1"),
            ADMIN,
        )
        .expect("the global nearest is outside the reader policy");
    assert_eq!(global.rows.len(), 1);
    assert_eq!(global.rows[0][0].as_str(), Some("other"));
    for projection in ["span_id", "span_id, output_text"] {
        let sql = format!(
            "SELECT {projection} FROM spans WHERE SIMILAR_TO '{TEXT}' TOP 1 ORDER BY start_ns LIMIT 1"
        );
        let result = db
            .query_as_role(&sql, READER)
            .expect("rank explicit vectors");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0].as_str(), Some(expected.as_str()));
    }
    let hybrid = db.query_as_role(
        &format!("SELECT span_id FROM spans WHERE SIMILAR_TO '{TEXT}' TOP 1 \
            ORDER BY RRF(BM25_SCORE('database'), COSINE_DISTANCE(embedding, {query:?})) DESC LIMIT 1"),
        READER,
    ).expect("hybrid ordering must not bypass filtered membership");
    assert_eq!(hybrid.rows.len(), 1);
    assert_eq!(hybrid.rows[0][0].as_str(), Some(expected.as_str()));
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn retried_span_uses_one_top_slot_across_storage_tiers() {
    let (db, dir) = open();
    let best = span("acme", TEXT);
    let second = span("acme", "database connection pool exhausted on replica");
    let first_id = best.span_id.to_hex();
    let second_id = second.span_id.to_hex();
    db.ingest_spans(vec![best.clone(), second])
        .expect("ingest two distinct keys");
    db.flush().expect("persist first copy");
    db.ingest_span(best).expect("retry without a version");
    for source in ["spans", "spans AS s"] {
        let sql = format!("SELECT span_id FROM {source} WHERE SIMILAR_TO '{TEXT}' TOP 2");
        let result = db
            .query_as_role(&sql, READER)
            .expect("rank distinct span keys");
        for id in [&first_id, &second_id] {
            assert!(
                result
                    .rows
                    .iter()
                    .any(|r| r[0].as_str() == Some(id.as_str())),
                "{sql}: {id}"
            );
        }
    }
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn rank_after_join_and_sample() {
    let (db, dir) = open();
    let mut parent = span("acme", "");
    parent.kind = SpanKind::Chain;
    parent.start_ns = 1200;
    let mut child = span("acme", "connection pool");
    child.trace_id = parent.trace_id;
    child.parent_span_id = Some(parent.span_id);
    let expected = child.span_id.to_hex();
    let mut exact = span("acme", TEXT);
    exact.start_ns = 1100;
    let mut last = span("acme", "batch job");
    last.start_ns = 1300;
    db.ingest_spans(vec![child, exact, parent, last])
        .expect("ingest join and sample inputs");
    // The global best has no parent and is at position 1, outside the stride-2 sample.
    for (projection, source) in [
        (
            "s.span_id",
            "spans AS s INNER JOIN spans AS p ON s.parent_span_id = p.span_id",
        ),
        ("span_id", "spans SAMPLE 0.5"),
    ] {
        let sql = format!("SELECT {projection} FROM {source} WHERE SIMILAR_TO '{TEXT}' TOP 1");
        let result = db.query_as_role(&sql, ADMIN).expect("rank eligible inputs");
        assert_eq!(result.rows.len(), 1, "{sql}");
        assert_eq!(result.rows[0][0].as_str(), Some(expected.as_str()), "{sql}");
    }
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn lww_uses_winning_payload_not_stale_index_entry() {
    let (db, dir) = open();
    let mut stale = span("acme", TEXT);
    stale
        .attributes
        .insert("_version".into(), JsonValue::Int(1));
    let mut current = stale.clone();
    current
        .attributes
        .insert("_version".into(), JsonValue::Int(2));
    current.output_text = "unrelated".into();
    let best = span("acme", "database connection pool exhausted on replica");
    let expected = best.trace_id.to_hex();
    db.ingest_spans(vec![stale, best])
        .expect("ingest first versions");
    db.flush().expect("persist first versions");
    db.ingest_span(current).expect("supersede closest span");
    for table in ["spans", "traces"] {
        let sql = format!("SELECT trace_id FROM {table} WHERE SIMILAR_TO '{TEXT}' TOP 1");
        let result = db
            .query_as_role(&sql, READER)
            .expect("rank current versions");
        assert_eq!(result.rows.len(), 1, "{sql}");
        assert_eq!(result.rows[0][0].as_str(), Some(expected.as_str()), "{sql}");
    }
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn stateless_reader_ranks_inline_payloads_without_local_vectors() {
    use std::sync::Arc;
    use trajectdb::storage::object_store::{InMemoryObjectStore, ObjectStore};
    use trajectdb::storage::stateless_ingest::{StatelessDurability, StatelessS3Config};

    let dir =
        std::env::temp_dir().join(format!("similar_remote_{}", SpanId::new_random().to_hex()));
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let config = |pod: &str| {
        StatelessS3Config::new("similar", dir.join(pod))
            .with_durability(StatelessDurability::Sync)
            .with_manifest_poll_ttl_ms(0)
    };
    let writer = TrajectDb::open_stateless_s3(Arc::clone(&store), config("writer"), None)
        .expect("open writer");
    let best = span("acme", "database connection pool exhausted on replica");
    let expected = best.span_id.to_hex();
    writer
        .ingest_spans(vec![span("other", TEXT), span("acme", "unrelated"), best])
        .expect("publish spans");
    let reader = TrajectDb::open_stateless_s3(store, config("reader"), None).expect("open reader");
    let result = reader
        .query(&format!(
            "SELECT span_id FROM spans WHERE project_id = 'acme' AND SIMILAR_TO '{TEXT}' TOP 1"
        ))
        .expect("rank remote spans");
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][0].as_str(), Some(expected.as_str()));
    drop(reader);
    drop(writer);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn materialized_and_columnar_spans_share_rebuilt_vectors() {
    let (db, dir) = open();
    // Rebuild omits oversized offloaded blobs. The indexed name is an exact match,
    // whereas re-sketching this row's hydrated output would rank the other row first.
    let mut best = span("acme", &"unrelated ".repeat(500));
    best.name = TEXT.into();
    let expected = best.span_id.to_hex();
    db.ingest_spans(vec![
        best,
        span("acme", "database connection pool exhausted on replica"),
    ])
    .expect("ingest long text");
    db.flush().expect("offload text");
    db.rebuild_secondary_indexes()
        .expect("rebuild from segments");
    for source in ["spans", "spans AS s"] {
        let sql = format!("SELECT span_id FROM {source} WHERE SIMILAR_TO '{TEXT}' TOP 1");
        let result = db
            .query_as_role(&sql, READER)
            .expect("rank rebuilt vectors");
        assert_eq!(result.rows.len(), 1, "{sql}");
        assert_eq!(result.rows[0][0].as_str(), Some(expected.as_str()), "{sql}");
    }
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn projecting_a_large_blob_does_not_change_the_on_demand_sketch() {
    let dir = std::env::temp_dir().join(format!("similar_large_{}", SpanId::new_random().to_hex()));
    let mut config = trajectdb::DbConfig::new(&dir);
    config.disable_inmem_secondary_indexes = true;
    let db = TrajectDb::open(config).expect("open without a hot vector index");
    let large = "unrelated ".repeat(7000);
    let mut best = span("acme", &large);
    best.name = TEXT.into();
    let expected = best.span_id.to_hex();
    db.ingest_spans(vec![
        best,
        span("acme", "database connection pool exhausted on replica"),
    ])
    .expect("ingest offloaded fields");
    db.flush().expect("flush spans");
    assert_eq!(db.stats().expect("no stored vectors").vector_nodes, 0);
    let keys = db
        .query(&format!(
            "SELECT span_id FROM spans WHERE SIMILAR_TO '{TEXT}' TOP 1"
        ))
        .expect("omit the oversized sketch field");
    let projected = db
        .query(&format!(
            "SELECT s.span_id, s.output_text FROM spans AS s WHERE SIMILAR_TO '{TEXT}' TOP 1"
        ))
        .expect("hydrate the same field for projection only");
    assert_eq!(keys.rows.len(), 1);
    assert_eq!(keys.rows[0][0].as_str(), Some(expected.as_str()));
    assert_eq!(projected.rows.len(), 1);
    assert_eq!(projected.rows[0][0], keys.rows[0][0]);
    assert_eq!(projected.rows[0][1].as_str(), Some(large.as_str()));
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

/// A live span whose offloaded output reference has no stored payload has lost that payload: a
/// purge removes the rows of the spans it erases. The ranking fails instead of returning without
/// that candidate, and each failure is counted.
#[test]
fn missing_sketch_input_fails_the_ranking() {
    let (db, dir) = open();
    let mut missing = span("acme", "");
    missing.output_blob_ref = Some(trajectdb::Hash256([0x42; 32]));
    let best = span("acme", TEXT);
    db.ingest_spans(vec![best, missing])
        .expect("ingest with unavailable optional input");
    for source in ["spans", "spans AS s"] {
        let sql = format!("SELECT span_id FROM {source} WHERE SIMILAR_TO '{TEXT}' TOP 2");
        let err = db
            .query_as_role(&sql, READER)
            .expect_err("a lost sketch input must fail the ranking, not shorten it");
        assert!(
            err.to_string().contains("sketch payload"),
            "{sql}: the error must name the missing sketch payload: {err}"
        );
    }
    let metrics = db.prometheus_metrics().expect("read sketch error count");
    assert!(
        metrics
            .lines()
            .any(|line| line == "trajectdb_sketch_input_errors_total 2")
    );
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

/// A payload that is missing although no purge erased it fails the query by default; with
/// partial results allowed it is skipped and counted.
#[test]
fn missing_sketch_payload_fails_by_default_and_counts_as_a_partial_skip() {
    use trajectdb::query::executor::SimilarToPartialScope;

    let (db, dir) = open();
    let mut missing = span("acme", "");
    missing.output_blob_ref = Some(trajectdb::Hash256([0x43; 32]));
    let best = span("acme", TEXT);
    let expected = best.span_id.to_hex();
    db.ingest_spans(vec![best, missing])
        .expect("ingest with a missing optional input");
    let sql = format!("SELECT span_id FROM spans WHERE SIMILAR_TO '{TEXT}' TOP 2");
    let scope = SimilarToPartialScope::enter();
    let partial = db
        .query_as_role(&sql, READER)
        .expect("rank with partial results allowed");
    assert_eq!(scope.skipped(), 1, "a lost payload is skipped and counted");
    drop(scope);
    assert_eq!(partial.rows.len(), 1, "{sql}");
    assert_eq!(partial.rows[0][0].as_str(), Some(expected.as_str()), "{sql}");
    let err = db
        .query_as_role(&sql, READER)
        .expect_err("a lost payload fails the default ranking");
    assert!(err.to_string().contains("sketch payload"), "{err}");
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn disabling_sketches_keeps_explicit_vectors_for_non_sketchable_kinds() {
    use trajectdb::storage::vector::{DEFAULT_SKETCH_DIM, embed_text_sketch};

    let dir = std::env::temp_dir().join(format!(
        "similar_explicit_{}",
        SpanId::new_random().to_hex()
    ));
    let mut config = trajectdb::DbConfig::new(&dir);
    config.auto_sketch_embeddings = false;
    let db = TrajectDb::open(config).expect("open without automatic sketches");
    let mut explicit = span("acme", "");
    explicit.kind = SpanKind::Custom;
    explicit.embedding = Some(embed_text_sketch(TEXT, DEFAULT_SKETCH_DIM));
    let expected = explicit.span_id.to_hex();
    db.ingest_spans(vec![span("acme", TEXT), explicit])
        .expect("ingest text and vector");
    for top in [2, 3] {
        let sql = format!("SELECT span_id FROM spans WHERE SIMILAR_TO '{TEXT}' TOP {top}");
        let result = db.query(&sql).expect("explicit embeddings only");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0].as_str(), Some(expected.as_str()));
        db.flush().expect("flush spans");
    }
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn trace_top_k_counts_distinct_eligible_traces_by_best_visible_span() {
    let (db, dir) = open();
    let first = span("acme", TEXT);
    let mut sibling = span("acme", TEXT);
    sibling.trace_id = first.trace_id;
    sibling.parent_span_id = Some(first.span_id);
    let second = span("acme", "database connection pool exhausted on replica");
    let second_id = second.trace_id.to_hex();
    db.ingest_spans(vec![first, sibling, second, span("other", TEXT)])
        .expect("ingest traces");
    let sql = format!("SELECT trace_id FROM traces WHERE SIMILAR_TO '{TEXT}' TOP 2");
    let traces = db
        .query_as_role(&sql, READER)
        .expect("inherited span policy");
    assert_eq!(traces.rows.len(), 2);
    assert!(
        traces
            .rows
            .iter()
            .any(|r| r[0].as_str() == Some(second_id.as_str()))
    );
    let filtered = db.query_as_role(
        &format!("SELECT trace_id FROM traces WHERE project_id = 'acme' AND span_count = 1 AND SIMILAR_TO '{TEXT}' TOP 1"),
        ADMIN,
    ).expect("filter rolled up rows before ranking");
    assert_eq!(filtered.rows.len(), 1);
    assert_eq!(filtered.rows[0][0].as_str(), Some(second_id.as_str()));
    let joined = db
        .query_as_role(
            &format!(
                "SELECT t.trace_id, s.span_id FROM traces AS t INNER JOIN spans AS s \
            ON t.trace_id = s.trace_id WHERE t.span_count = 1 AND SIMILAR_TO '{TEXT}' TOP 1"
            ),
            READER,
        )
        .expect("a joined span_id does not change the source of the ranking");
    assert_eq!(joined.rows.len(), 1);
    assert_eq!(joined.rows[0][0].as_str(), Some(second_id.as_str()));
    db.query_as_role(
        "CREATE POLICY single_span ON traces FOR acme_reader USING (span_count = '1')",
        ADMIN,
    )
    .expect("add a policy on the rollup");
    let visible = db
        .query_as_role(
            &format!("SELECT trace_id FROM traces WHERE SIMILAR_TO '{TEXT}' TOP 1"),
            READER,
        )
        .expect("apply both span and trace policies");
    assert_eq!(visible.rows.len(), 1);
    assert_eq!(visible.rows[0][0].as_str(), Some(second_id.as_str()));
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn text_and_time_filters_choose_eligible_neighbors_across_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "similar_filtered_text_{}",
        SpanId::new_random().to_hex()
    ));
    let mut config = trajectdb::DbConfig::new(&dir);
    config.enable_query_cache = false;
    let mut db = TrajectDb::open(config.clone()).unwrap();
    let mut selected = span("acme", &format!("{TEXT} on failover01"));
    selected.start_ns = 1_760_000_000_000_000_200;
    selected.end_ns = selected.start_ns + 10;
    let expected = selected.span_id.to_hex();
    let mut outside = span("acme", TEXT);
    outside.name = "failover02".into();
    outside.start_ns = 1_760_000_000_000_000_100;
    outside.end_ns = outside.start_ns + 10;
    let mut no_term = span("acme", TEXT);
    no_term.start_ns = selected.start_ns;
    no_term.end_ns = selected.end_ns;
    let mut ignored = span("other", TEXT);
    ignored.name = "failover03".into();
    ignored.start_ns = selected.start_ns;
    ignored.end_ns = selected.end_ns;
    db.ingest_spans(vec![outside, selected, no_term, ignored])
        .unwrap();
    for phase in ["memory", "flushed", "reopened"] {
        if phase == "flushed" {
            db.flush().unwrap();
        }
        if phase == "reopened" {
            drop(db);
            db = TrajectDb::open(config.clone()).unwrap();
        }
        for test in [
            "MATCHES 'failover*'",
            "SEARCH_TEXT('failover01')",
            "output_text LIKE '%failover01%'",
        ] {
            let sql = format!(
                "SELECT span_id FROM spans WHERE {test} AND project_id='acme' AND start_ns>=1760000000000000200 AND SIMILAR_TO '{TEXT}' TOP 1"
            );
            let r = db.query(&sql).unwrap();
            assert_eq!(
                r.rows,
                vec![vec![JsonValue::String(expected.clone())]],
                "{phase}: {sql}"
            );
        }
    }
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}
