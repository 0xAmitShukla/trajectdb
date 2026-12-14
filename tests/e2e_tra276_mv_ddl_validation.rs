use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let p = std::env::temp_dir().join(format!("{prefix}_{}", SpanId::new_random().to_hex()));
        let _ = fs::create_dir_all(&p);
        Self(p)
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn make_span(idx: u64, model: &str, team: &str, start_ns: u64) -> Span {
    let mut attrs = BTreeMap::new();
    attrs.insert("team".into(), JsonValue::String(team.into()));
    let mut tb = [0u8; 16];
    tb[0..8].copy_from_slice(&(idx + 1).to_be_bytes());
    let mut sb = [0u8; 8];
    sb.copy_from_slice(&(idx + 1).to_be_bytes());
    Span {
        trace_id: TraceId(tb),
        span_id: SpanId(sb),
        name: "llm".into(),
        kind: SpanKind::Llm,
        status: SpanStatus::Ok,
        model: model.into(),
        start_ns,
        end_ns: start_ns + 50_000_000,
        cost_usd: 1.0,
        attributes: attrs,
        ..Default::default()
    }
}

#[test]
fn tra276_rejects_unsupported_clauses_qualifiers_and_functions_at_create() {
    let dir = TempDirGuard::new("tdb_tra276");
    let db = TrajectDb::open(DbConfig::new(&dir.0)).expect("open db");

    db.query("CREATE TABLE model_owner (model String, team String, tier String) ENGINE = MergeTree ORDER BY model")
        .expect("create model_owner");
    db.query("INSERT INTO model_owner VALUES ('gpt-4o', 'search', 'paid')")
        .expect("insert model_owner");

    // 1. JOIN body (live and POPULATE) MUST error naming JOIN and not appear in SHOW VIEWS.
    let err_join = db
        .query(
            "CREATE MATERIALIZED VIEW mv_team TO mv_team_t \
             AS SELECT o.team AS team, countState() AS c \
             FROM spans AS s JOIN model_owner AS o ON s.model = o.model GROUP BY team",
        )
        .expect_err("JOIN in incremental MV must fail");
    assert!(
        err_join.to_string().to_ascii_uppercase().contains("JOIN"),
        "error should name JOIN, got: {err_join}"
    );
    let err_join_pop = db
        .query(
            "CREATE MATERIALIZED VIEW mv_team_p TO mv_team_pt POPULATE \
             AS SELECT o.team AS team, countState() AS c \
             FROM spans AS s JOIN model_owner AS o ON s.model = o.model GROUP BY team",
        )
        .expect_err("JOIN POPULATE in incremental MV must fail");
    assert!(err_join_pop.to_string().to_ascii_uppercase().contains("JOIN"));
    assert!(db.mv_catalog().get_mv("mv_team").unwrap().is_none());

    // 2. WHERE o.tier = 'paid' JOIN variant MUST error naming JOIN and create nothing.
    let err_paid = db
        .query(
            "CREATE MATERIALIZED VIEW mv_paid TO mv_paid_t \
             AS SELECT o.team AS team, countState() AS c \
             FROM spans AS s JOIN model_owner AS o ON s.model = o.model \
             WHERE o.tier = 'paid' GROUP BY team",
        )
        .expect_err("JOIN with WHERE on the joined table must fail");
    assert!(
        err_paid.to_string().to_ascii_uppercase().contains("JOIN"),
        "error should name JOIN, got: {err_paid}"
    );
    assert!(db.mv_catalog().get_mv("mv_paid").unwrap().is_none());
    assert!(db.mv_catalog().get_mv("mv_team_p").unwrap().is_none());

    // 3. HAVING, DISTINCT, ARRAY JOIN MUST error naming the clause.
    let err_having = db
        .query(
            "CREATE MATERIALIZED VIEW mv_hav TO mv_hav_t \
             AS SELECT model, countState() AS c FROM spans GROUP BY model HAVING count() > 5",
        )
        .expect_err("HAVING must fail");
    assert!(
        err_having.to_string().to_ascii_uppercase().contains("HAVING"),
        "got: {err_having}"
    );

    let err_distinct = db
        .query(
            "CREATE MATERIALIZED VIEW mv_dist TO mv_dist_t \
             AS SELECT DISTINCT model, countState() AS c FROM spans GROUP BY model",
        )
        .expect_err("DISTINCT must fail");
    assert!(
        err_distinct.to_string().to_ascii_uppercase().contains("DISTINCT"),
        "got: {err_distinct}"
    );

    let err_aj = db
        .query(
            "CREATE MATERIALIZED VIEW mv_aj TO mv_aj_t \
             AS SELECT model, countState() AS c FROM spans ARRAY JOIN tags AS t GROUP BY model",
        )
        .expect_err("ARRAY JOIN must fail");
    assert!(
        err_aj.to_string().to_ascii_uppercase().contains("ARRAY JOIN"),
        "got: {err_aj}"
    );

    // 4. Unsupported GROUP BY functions MUST error naming the function.
    for func in [
        "toStartOfFiveMinutes",
        "toDate",
        "toStartOfWeek",
        "toStartOfMonth",
    ] {
        let sql = format!(
            "CREATE MATERIALIZED VIEW mv_fn_{func} TO mv_fn_{func}_t \
             AS SELECT {func}(start_time) AS b, countState() AS c FROM spans GROUP BY b"
        );
        let err = db
            .query(&sql)
            .expect_err(&format!("unsupported function {func} must fail at CREATE"));
        assert!(
            err.to_string()
                .to_ascii_lowercase()
                .contains(&func.to_ascii_lowercase()),
            "error should name {func}, got: {err}"
        );
    }

    // 5. Foreign qualifier MUST be rejected.
    let err_qual = db
        .query(
            "CREATE MATERIALIZED VIEW mv_bad_q TO mv_bad_q_t \
             AS SELECT x.team AS team, countState() AS c FROM spans GROUP BY team",
        )
        .expect_err("foreign qualifier x.team must fail");
    let err_qual_s = err_qual.to_string();
    assert!(
        err_qual_s.contains("qualifier 'x'") && err_qual_s.contains("x.team"),
        "error should name qualifier 'x' and column x.team, got: {err_qual}"
    );
    assert!(db.mv_catalog().get_mv("mv_bad_q").unwrap().is_none());

    // 6. Positive controls:
    // 6a. Valid toStartOfHour + model MV matches base SELECT.
    db.query(
        "CREATE MATERIALIZED VIEW mv_ok TO mv_ok_t \
         AS SELECT toStartOfHour(start_time) AS h, model, countState() AS c \
         FROM spans GROUP BY h, model",
    )
    .expect("valid toStartOfHour MV must create");

    // 6b. Docs example shape (toStartOfInterval + coalesce + quantileTDigestState) still creates.
    db.query(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS mv_hourly_spend TO mv_target_hourly \
         AS SELECT project_id, toStartOfInterval(start_ns, INTERVAL 1 HOUR) AS hr, model, \
         countState() AS cnt, sumState(coalesce(cost_usd, 0.0)) AS spend, \
         quantileTDigestState(0.95)(duration_ms) AS p95 \
         FROM spans GROUP BY project_id, hr, model",
    )
    .expect("docs example MV must create");

    // 6c. Bare span attribute name (`team`) still creates and groups by that attribute.
    db.query(
        "CREATE MATERIALIZED VIEW mv_attr_team TO mv_attr_team_t \
         AS SELECT team, countState() AS c FROM spans GROUP BY team",
    )
    .expect("bare attribute MV must create");

    let base_ns = 1_765_533_600_000_000_000u64; // 2025-12-12 10:00:00 UTC
    db.ingest_spans(vec![
        make_span(1, "gpt-4o", "search", base_ns + 60_000_000_000),
        make_span(2, "gpt-4o", "search", base_ns + 120_000_000_000),
        make_span(3, "claude", "infra", base_ns + 3_700_000_000_000),
    ])
    .expect("ingest spans");

    let mv_ok = db
        .query("SELECT h, model, countMerge(c) FROM mv_ok_t GROUP BY h, model ORDER BY h, model")
        .expect("query mv_ok_t");
    let base_ok = db
        .query(
            "SELECT toStartOfHour(start_time) AS h, model, count() \
             FROM spans GROUP BY h, model ORDER BY h, model",
        )
        .expect("query base spans");
    assert_eq!(mv_ok.rows.len(), base_ok.rows.len());
    assert_eq!(mv_ok.rows.len(), 2);
    for (mr, br) in mv_ok.rows.iter().zip(base_ok.rows.iter()) {
        assert_eq!(mr[1], br[1]);
        assert_eq!(mr[2], br[2]);
    }

    let mv_team = db
        .query("SELECT team, countMerge(c) FROM mv_attr_team_t GROUP BY team ORDER BY team")
        .expect("query mv_attr_team_t");
    assert_eq!(mv_team.rows.len(), 2);
    assert_eq!(mv_team.rows[0][0], JsonValue::String("infra".into()));
    assert_eq!(mv_team.rows[0][1], JsonValue::Int(1));
    assert_eq!(mv_team.rows[1][0], JsonValue::String("search".into()));
    assert_eq!(mv_team.rows[1][1], JsonValue::Int(2));
}
