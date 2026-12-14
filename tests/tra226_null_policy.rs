//! TRA-226: an RLS policy value of NULL (any case) must never match a span
//! whose attribute is missing, JSON null, or literal `"null"`, on any read path
//! (fast path, vectorized aggregation, entity rollup, row path, or linked tables).
//! It also checks ordering for a restricted role: the RLS filter runs before the
//! user predicate, so a hidden row whose value cannot be compared never errors.

use std::path::PathBuf;
use trajectdb::codec::json::JsonValue;
use trajectdb::{DbConfig, EvalScore, ScoreSource, Span, SpanId, TraceId, TrajectDb};

struct Temp(PathBuf);
impl Temp {
    fn new(tag: &str) -> Self {
        Self(std::env::temp_dir().join(format!(
            "tra226-null-{tag}-{}",
            SpanId::new_random().to_hex()
        )))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn span(n: u8, project: Option<JsonValue>) -> Span {
    let start_ns = 1_700_000_000_000_000_000 + u64::from(n);
    let mut s = Span {
        trace_id: TraceId([n; 16]),
        span_id: SpanId([n; 8]),
        start_ns,
        end_ns: start_ns + 1,
        name: format!("span-{n}"),
        user_id: format!("user-{n}"),
        ..Default::default()
    };
    if let Some(v) = project {
        s.attributes.insert("project_id".into(), v);
    }
    s
}

fn score(n: u8) -> EvalScore {
    EvalScore {
        score_id: format!("score-{n}"),
        trace_id: TraceId([n; 16]),
        span_id: None,
        name: "quality".into(),
        value_num: Some(0.5),
        value_bool: None,
        value_cat: None,
        source: ScoreSource::Heuristic,
        evaluator_version: String::new(),
        rationale: String::new(),
        experiment_id: String::new(),
        dataset_item_id: String::new(),
        created_ns: u64::from(n),
        version_ns: u64::from(n),
    }
}

fn count(db: &TrajectDb, sql: &str, role: Option<&str>) -> JsonValue {
    db.query_as_role(sql, role).unwrap().rows[0][0].clone()
}

#[test]
fn null_policy_value_never_matches_missing_or_null_attributes() {
    for literal in ["NULL", "null", "Null"] {
        let dir = Temp::new(literal);
        let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
        db.query("CREATE ROLE nullrole").unwrap();
        db.query("GRANT SELECT ON spans TO nullrole").unwrap();
        db.query("GRANT SELECT ON scores TO nullrole").unwrap();
        db.query("GRANT SELECT ON users TO nullrole").unwrap();
        db.query(&format!(
            "CREATE POLICY null_pol ON spans FOR nullrole USING (project_id = '{literal}')"
        ))
        .unwrap();

        // Missing attribute, JSON null, literal "null" text, and a real value.
        db.ingest_spans(vec![
            span(1, None),
            span(2, Some(JsonValue::Null)),
            span(3, Some(JsonValue::String("null".into()))),
            span(4, Some(JsonValue::String("alpha".into()))),
        ])
        .unwrap();
        for n in 1..=4 {
            db.put_score(score(n)).unwrap();
        }

        let check = |db: &TrajectDb, stage: &str| {
            assert_eq!(
                count(db, "SELECT count() FROM spans", Some("nullrole")),
                JsonValue::Int(0),
                "{literal} {stage}: count() over spans"
            );
            assert!(
                db.query_as_role("SELECT * FROM spans", Some("nullrole"))
                    .unwrap()
                    .rows
                    .is_empty(),
                "{literal} {stage}: SELECT * over spans"
            );
            assert_eq!(
                count(db, "SELECT count() FROM users", Some("nullrole")),
                JsonValue::Int(0),
                "{literal} {stage}: vectorized users rollup"
            );
            assert_eq!(
                count(db, "SELECT count() FROM scores", Some("nullrole")),
                JsonValue::Int(0),
                "{literal} {stage}: linked scores"
            );
            // Positive control: unscoped reader sees all 4 spans.
            assert_eq!(count(db, "SELECT count() FROM spans", None), JsonValue::Int(4));
        };
        check(&db, "memtable");
        db.flush().unwrap();
        check(&db, "after flush");
    }
}

#[test]
fn hidden_non_numeric_value_does_not_error_for_restricted_role() {
    let dir = Temp::new("ordering");
    let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
    db.query("CREATE ROLE scoped").unwrap();
    db.query("GRANT SELECT ON spans TO scoped").unwrap();
    db.query("CREATE POLICY scoped_pol ON spans FOR scoped USING (project_id = 'alpha')")
        .unwrap();

    let mut a = span(1, Some(JsonValue::String("alpha".into())));
    a.model = "7".into();
    let mut b = span(2, Some(JsonValue::String("beta".into())));
    b.model = "gpt-4o".into();
    db.ingest_spans(vec![a, b]).unwrap();

    let check = |db: &TrajectDb, stage: &str| {
        assert_eq!(
            count(db, "SELECT count() FROM spans WHERE model > 5", Some("scoped")),
            JsonValue::Int(1),
            "{stage}: restricted count() must skip the hidden non-numeric row"
        );
        assert_eq!(
            db.query_as_role("SELECT name FROM spans WHERE model > 5", Some("scoped"))
                .unwrap()
                .rows
                .len(),
            1,
            "{stage}: restricted SELECT must skip the hidden non-numeric row"
        );
        // Control: the same predicate errors when the non-numeric row is visible.
        let err = db
            .query_as_role("SELECT count() FROM spans WHERE model > 5", None)
            .expect_err("visible non-numeric model compared to a number must error");
        assert!(
            err.to_string().contains("22P02"),
            "{stage}: expected 22P02, got {err}"
        );
    };
    check(&db, "memtable");
    db.flush().unwrap();
    check(&db, "after flush");
}
