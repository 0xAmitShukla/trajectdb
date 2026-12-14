//! End-to-end verification for v0.10 ClickHouse & Postgres-style Schema Evolution SQL:
//! 1. Full custom table schema evolution lifecycle (`ADD COLUMN ... DEFAULT ... FIRST|AFTER`,
//!    `MODIFY COLUMN`, `RENAME COLUMN`, `CLEAR COLUMN`, `DROP COLUMN`, multi-action comma-separated
//!    `ALTER TABLE`, `ALTER TABLE ... UPDATE ... WHERE`, Postgres `UPDATE ... SET ... WHERE`,
//!    `ALTER TABLE ... DELETE WHERE`, `RENAME TABLE`, `TRUNCATE TABLE`, and restart persistence).
//! 2. Built-in `spans` and `scores` extension columns (`ADD`/`MODIFY`/`RENAME`/`CLEAR`/`DROP COLUMN`),
//!    first-class projection + `WHERE` filtering + `SELECT *` + `DESCRIBE` + typed 0-row metadata.
//! 3. Flexible `JSON` / `Object('json')` / `Dynamic` / `Variant(...)` columns, `SETTINGS allow_extra_columns`,
//!    dot-path nested JSON queries (`payload.user.tier`, `payload.items.0.name`), zone-map pruned scans,
//!    and promoting an undeclared extra column via `ALTER TABLE ADD COLUMN`.
//! 4. Strict RBAC & multi-tenant ownership enforcement (`PermissionDenied`) across every mutation statement.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::error::DbError;
use trajectdb::model::eval::{EvalScore, ScoreSource};
use trajectdb::model::ids::{now_unix_nanos, SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};
use trajectdb::server::http::{HttpRequest, HttpResponse};
use trajectdb::server::routes::handle_request;

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "tdb_v10_schema_evo_{}_{}",
            tag,
            SpanId::new_random().to_hex()
        ));
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn open_db(&self) -> TrajectDb {
        TrajectDb::open(DbConfig::new(&self.path)).unwrap()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn make_span_with_attrs(
    trace_id: TraceId,
    name: &str,
    start_ns: u64,
    attrs: BTreeMap<String, JsonValue>,
) -> Span {
    Span {
        trace_id,
        span_id: SpanId::new_random(),
        name: name.into(),
        kind: SpanKind::Llm,
        provider: "openai".into(),
        model: "gpt-4o".into(),
        user_id: "u1".into(),
        start_ns,
        end_ns: start_ns + 50_000_000,
        status: SpanStatus::Ok,
        input_tokens: 100,
        output_tokens: 50,
        cost_usd: 0.01,
        attributes: attrs,
        ..Span::default()
    }
}

#[test]
fn test_01_custom_table_full_schema_evolution_lifecycle() {
    let dir = TempDir::new("custom_lifecycle");
    {
        let db = dir.open_db();

        // 1. CREATE TABLE + initial INSERT
        db.query(
            "CREATE TABLE app_logs (\
                id String, \
                ts Int64, \
                msg String\
             ) ENGINE = MergeTree ORDER BY (ts, id)",
        )
        .expect("CREATE TABLE app_logs");

        db.query(
            "INSERT INTO app_logs (id, ts, msg) VALUES \
             ('r1', 100, 'boot'), \
             ('r2', 200, 'ready'), \
             ('r3', 300, 'serve')",
        )
        .expect("initial INSERT");

        // 2. Multi-action ClickHouse ALTER TABLE: ADD COLUMN ... DEFAULT ... AFTER / FIRST
        db.query(
            "ALTER TABLE app_logs \
             ADD COLUMN IF NOT EXISTS score Float64 DEFAULT 1.5 AFTER id, \
             ADD COLUMN label String DEFAULT 'init' FIRST",
        )
        .expect("multi-action ALTER TABLE ADD COLUMN");

        // Verify column order via DESCRIBE
        let desc = db.query("DESCRIBE app_logs").expect("DESCRIBE app_logs");
        let col_names: Vec<String> = desc
            .rows
            .iter()
            .map(|r| r[0].as_str().unwrap_or("").to_string())
            .collect();
        assert_eq!(
            col_names,
            vec!["label", "id", "score", "ts", "msg"],
            "FIRST and AFTER column positioning must be respected"
        );

        // Verify historical rows receive defaults automatically
        let r1 = db
            .query("SELECT label, id, score, msg FROM app_logs WHERE id = 'r1'")
            .expect("SELECT r1 after ADD COLUMN");
        assert_eq!(r1.rows.len(), 1);
        assert_eq!(r1.rows[0][0], JsonValue::String("init".into()));
        assert_eq!(r1.rows[0][1], JsonValue::String("r1".into()));
        assert_eq!(r1.rows[0][2], JsonValue::Float(1.5));
        assert_eq!(r1.rows[0][3], JsonValue::String("boot".into()));

        // Duplicate ADD COLUMN IF NOT EXISTS must be idempotent
        db.query("ALTER TABLE app_logs ADD COLUMN IF NOT EXISTS score Float64 DEFAULT 9.9")
            .expect("ADD COLUMN IF NOT EXISTS must succeed idempotently");

        // 3. MODIFY COLUMN (Float64 -> String with new default)
        db.query("ALTER TABLE app_logs MODIFY COLUMN score String DEFAULT '0'")
            .expect("MODIFY COLUMN score -> String");
        let desc_mod = db.query("DESCRIBE app_logs").expect("DESCRIBE after MODIFY");
        let score_type = desc_mod
            .rows
            .iter()
            .find(|r| r[0].as_str() == Some("score"))
            .and_then(|r| r[1].as_str())
            .unwrap_or("");
        assert_eq!(score_type, "String");

        // 4. RENAME COLUMN label -> tag
        db.query("ALTER TABLE app_logs RENAME COLUMN label TO tag")
            .expect("RENAME COLUMN label TO tag");
        let q_tag = db
            .query("SELECT id, tag FROM app_logs WHERE id = 'r1'")
            .expect("SELECT renamed column tag");
        assert_eq!(q_tag.rows.len(), 1);
        assert_eq!(q_tag.rows[0][1], JsonValue::String("init".into()));

        // 5. ClickHouse ALTER TABLE ... UPDATE ... WHERE
        db.query("ALTER TABLE app_logs UPDATE tag = 'promoted', score = '99' WHERE id = 'r1'")
            .expect("ALTER TABLE UPDATE");
        let q_upd1 = db
            .query("SELECT tag, score FROM app_logs WHERE id = 'r1'")
            .expect("SELECT after CH UPDATE");
        assert_eq!(q_upd1.rows[0][0], JsonValue::String("promoted".into()));
        assert_eq!(q_upd1.rows[0][1], JsonValue::String("99".into()));

        // 6. Postgres-style UPDATE ... SET ... WHERE
        db.query("UPDATE app_logs SET tag = 'pg_updated', msg = 'ready_v2' WHERE id = 'r2'")
            .expect("Postgres UPDATE SET");
        let q_upd2 = db
            .query("SELECT tag, msg FROM app_logs WHERE id = 'r2'")
            .expect("SELECT after PG UPDATE");
        assert_eq!(q_upd2.rows[0][0], JsonValue::String("pg_updated".into()));
        assert_eq!(q_upd2.rows[0][1], JsonValue::String("ready_v2".into()));

        // 7. Zone-map pruned range query (`WHERE ts BETWEEN 150 AND 350`)
        let q_range = db
            .query("SELECT id FROM app_logs WHERE ts BETWEEN 150 AND 350 ORDER BY ts ASC")
            .expect("SELECT BETWEEN");
        let range_ids: Vec<&str> = q_range
            .rows
            .iter()
            .filter_map(|r| r[0].as_str())
            .collect();
        assert_eq!(range_ids, vec!["r2", "r3"]);

        // 8. CLEAR COLUMN tag (resets all rows to default 'init')
        db.query("ALTER TABLE app_logs CLEAR COLUMN tag")
            .expect("CLEAR COLUMN tag");
        let q_cleared = db
            .query("SELECT id, tag FROM app_logs ORDER BY id ASC")
            .expect("SELECT after CLEAR COLUMN");
        assert_eq!(q_cleared.rows.len(), 3);
        for row in &q_cleared.rows {
            assert_eq!(
                row[1],
                JsonValue::String("init".into()),
                "cleared column must revert to column default"
            );
        }

        // 9. DROP COLUMN score
        db.query("ALTER TABLE app_logs DROP COLUMN score")
            .expect("DROP COLUMN score");
        let desc_drop = db.query("DESCRIBE app_logs").expect("DESCRIBE after DROP");
        assert!(
            !desc_drop.rows.iter().any(|r| r[0].as_str() == Some("score")),
            "dropped column 'score' must not appear in DESCRIBE"
        );
        let q_star = db.query("SELECT * FROM app_logs ORDER BY id ASC").expect("SELECT *");
        assert!(!q_star.columns.iter().any(|c| c == "score"));

        // 10. ALTER TABLE ... DELETE WHERE
        db.query("ALTER TABLE app_logs DELETE WHERE id = 'r3'")
            .expect("ALTER TABLE DELETE WHERE");
        let q_after_del = db
            .query("SELECT id FROM app_logs ORDER BY id ASC")
            .expect("SELECT after DELETE");
        assert_eq!(q_after_del.rows.len(), 2);

        // 11. RENAME TABLE app_logs TO service_logs
        db.query("RENAME TABLE app_logs TO service_logs")
            .expect("RENAME TABLE");
        assert!(
            db.query("SELECT * FROM app_logs").is_err(),
            "old table name must no longer exist"
        );
        let q_renamed = db
            .query("SELECT id, msg FROM service_logs ORDER BY id ASC")
            .expect("SELECT from renamed table");
        assert_eq!(q_renamed.rows.len(), 2);
        assert_eq!(q_renamed.rows[1][1], JsonValue::String("ready_v2".into()));
    }

    // 12. Reopen DB from disk and verify durability + TRUNCATE TABLE!
    {
        let db = dir.open_db();
        let q_reopened = db
            .query("SELECT id, tag, msg FROM service_logs ORDER BY id ASC")
            .expect("SELECT after restart");
        assert_eq!(q_reopened.rows.len(), 2);
        assert_eq!(q_reopened.rows[0][0], JsonValue::String("r1".into()));
        assert_eq!(q_reopened.rows[1][2], JsonValue::String("ready_v2".into()));

        db.query("TRUNCATE TABLE IF EXISTS service_logs")
            .expect("TRUNCATE TABLE");
        let q_empty = db
            .query("SELECT id FROM service_logs")
            .expect("SELECT after TRUNCATE");
        assert_eq!(q_empty.rows.len(), 0);

        // Schema remains usable after TRUNCATE
        db.query("INSERT INTO service_logs (tag, id, ts, msg) VALUES ('fresh', 'r9', 900, 'new')")
            .expect("INSERT after TRUNCATE");
        let q_new = db
            .query("SELECT id, tag, msg FROM service_logs")
            .expect("SELECT new row after TRUNCATE");
        assert_eq!(q_new.rows.len(), 1);
        assert_eq!(q_new.rows[0][0], JsonValue::String("r9".into()));
        assert_eq!(q_new.rows[0][1], JsonValue::String("fresh".into()));
    }
}

#[test]
fn test_02_builtin_spans_and_scores_extension_columns() {
    let dir = TempDir::new("builtin_ext");
    let tid = TraceId::new_random();
    let t0 = now_unix_nanos().saturating_sub(10_000_000_000);

    {
        let db = dir.open_db();

        // 1. Ingest an old span WITHOUT prompt_version or custom_score
        let old_span = make_span_with_attrs(tid, "old_call", t0, BTreeMap::new());
        db.ingest_span(old_span).expect("ingest old span");
        db.flush().expect("flush old span");

        // 2. ALTER TABLE spans ADD COLUMN prompt_version String DEFAULT 'v1' + custom_score Float64 DEFAULT 0.5
        db.query(
            "ALTER TABLE spans \
             ADD COLUMN prompt_version String DEFAULT 'v1', \
             ADD COLUMN custom_score Float64 DEFAULT 0.5",
        )
        .expect("ALTER TABLE spans ADD COLUMN");

        // Old span reads default 'v1' and 0.5
        let q_old = db
            .query("SELECT name, prompt_version, custom_score FROM spans WHERE name = 'old_call'")
            .expect("SELECT old span ext cols");
        assert_eq!(q_old.rows.len(), 1);
        assert_eq!(q_old.rows[0][1], JsonValue::String("v1".into()));
        assert_eq!(q_old.rows[0][2], JsonValue::Float(0.5));

        // SELECT * includes registered extension columns
        let q_star = db.query("SELECT * FROM spans").expect("SELECT * FROM spans");
        assert!(q_star.columns.iter().any(|c| c == "prompt_version"));
        assert!(q_star.columns.iter().any(|c| c == "custom_score"));

        // 3. Ingest new span WITH prompt_version='v2' and custom_score="9.25" (coerced to Float64!)
        let mut new_attrs = BTreeMap::new();
        new_attrs.insert("prompt_version".into(), JsonValue::String("v2".into()));
        new_attrs.insert("custom_score".into(), JsonValue::String("9.25".into()));
        let new_span = make_span_with_attrs(tid, "new_call", t0 + 1_000_000_000, new_attrs);
        db.ingest_span(new_span).expect("ingest new span");

        // WHERE prompt_version = 'v2' matches ONLY new_call
        let q_v2 = db
            .query("SELECT name, prompt_version, custom_score FROM spans WHERE prompt_version = 'v2'")
            .expect("SELECT WHERE prompt_version = 'v2'");
        assert_eq!(q_v2.rows.len(), 1);
        assert_eq!(q_v2.rows[0][0], JsonValue::String("new_call".into()));
        assert_eq!(q_v2.rows[0][1], JsonValue::String("v2".into()));
        assert_eq!(q_v2.rows[0][2], JsonValue::Float(9.25));

        // DESCRIBE spans includes custom_score Float64 and does not duplicate prompt_version
        let desc = db.query("DESCRIBE spans").expect("DESCRIBE spans");
        let pv_rows: Vec<_> = desc
            .rows
            .iter()
            .filter(|r| r[0].as_str() == Some("prompt_version"))
            .collect();
        assert_eq!(pv_rows.len(), 1, "prompt_version must not be duplicated in DESCRIBE spans");
        let cs_type = desc
            .rows
            .iter()
            .find(|r| r[0].as_str() == Some("custom_score"))
            .and_then(|r| r[1].as_str());
        assert_eq!(cs_type, Some("Float64"));

        // clickhouse_column_types_with_db returns exact declared type even on 0-row result
        let zero_res = db
            .query("SELECT prompt_version, custom_score FROM spans WHERE name = 'nonexistent'")
            .expect("0-row spans query");
        assert_eq!(zero_res.rows.len(), 0);
        let types = zero_res.clickhouse_column_types_with_db(
            &db,
            Some("SELECT prompt_version, custom_score FROM spans WHERE name = 'nonexistent'"),
        );
        assert_eq!(types, vec!["String", "Float64"]);

        // 4. RENAME COLUMN prompt_version TO prompt_rev
        db.query("ALTER TABLE spans RENAME COLUMN prompt_version TO prompt_rev")
            .expect("RENAME COLUMN prompt_version TO prompt_rev");
        let q_rev = db
            .query("SELECT name, prompt_rev FROM spans WHERE prompt_rev = 'v2'")
            .expect("SELECT renamed prompt_rev");
        assert_eq!(q_rev.rows.len(), 1);
        assert_eq!(q_rev.rows[0][0], JsonValue::String("new_call".into()));

        let desc_rev = db.query("DESCRIBE spans").expect("DESCRIBE after rename");
        assert!(desc_rev.rows.iter().any(|r| r[0].as_str() == Some("prompt_rev")));

        // 5. CLEAR COLUMN prompt_rev -> historical rows before clear revert to default 'v1';
        //    newer spans written after clear keep their value!
        db.query("ALTER TABLE spans CLEAR COLUMN prompt_rev")
            .expect("CLEAR COLUMN prompt_rev");
        let q_cleared = db
            .query("SELECT name, prompt_rev FROM spans WHERE name = 'new_call'")
            .expect("SELECT after CLEAR COLUMN");
        assert_eq!(q_cleared.rows.len(), 1);
        assert_eq!(
            q_cleared.rows[0][1],
            JsonValue::String("v1".into()),
            "pre-clear span must revert to default 'v1'"
        );

        let mut after_attrs = BTreeMap::new();
        after_attrs.insert("prompt_version".into(), JsonValue::String("v3".into()));
        let post_clear_ts = now_unix_nanos() + 5_000_000_000;
        let post_span = make_span_with_attrs(tid, "post_clear_call", post_clear_ts, after_attrs);
        db.ingest_span(post_span).expect("ingest post-clear span");
        let q_post = db
            .query("SELECT name, prompt_rev FROM spans WHERE prompt_rev = 'v3'")
            .expect("SELECT post-clear span");
        assert_eq!(q_post.rows.len(), 1);
        assert_eq!(q_post.rows[0][0], JsonValue::String("post_clear_call".into()));

        // 6. MODIFY COLUMN custom_score -> String
        db.query("ALTER TABLE spans MODIFY COLUMN custom_score String DEFAULT '0'")
            .expect("MODIFY COLUMN custom_score");
        let desc_mod = db.query("DESCRIBE spans").expect("DESCRIBE after MODIFY");
        let cs_mod = desc_mod
            .rows
            .iter()
            .find(|r| r[0].as_str() == Some("custom_score"))
            .and_then(|r| r[1].as_str());
        assert_eq!(cs_mod, Some("String"));

        // 7. Built-in scores extension column
        let old_score = EvalScore {
            score_id: "sc_1".into(),
            trace_id: tid,
            span_id: None,
            name: "accuracy".into(),
            value_num: Some(0.9),
            value_bool: Some(true),
            value_cat: Some("pass".into()),
            source: ScoreSource::LlmJudge,
            evaluator_version: "eval-1".into(),
            rationale: "ok".into(),
            experiment_id: String::new(),
            dataset_item_id: String::new(),
            created_ns: t0,
            version_ns: t0,
        };
        let new_score = EvalScore {
            score_id: "sc_2".into(),
            trace_id: tid,
            span_id: None,
            name: "accuracy".into(),
            value_num: Some(0.99),
            value_bool: Some(true),
            value_cat: Some("pass".into()),
            source: ScoreSource::Human,
            evaluator_version: "eval-2".into(),
            rationale: r#"{"eval_tier":"gold","comment":"verified"}"#.into(),
            experiment_id: String::new(),
            dataset_item_id: String::new(),
            created_ns: t0 + 2_000_000_000,
            version_ns: t0 + 2_000_000_000,
        };
        db.put_scores(vec![old_score, new_score])
            .expect("put scores");

        db.query("ALTER TABLE scores ADD COLUMN eval_tier String DEFAULT 'standard'")
            .expect("ALTER TABLE scores ADD COLUMN");
        let q_scores = db
            .query("SELECT score_id, eval_tier FROM scores ORDER BY score_id ASC")
            .expect("SELECT scores ext col");
        assert_eq!(q_scores.rows.len(), 2);
        assert_eq!(q_scores.rows[0][1], JsonValue::String("standard".into()));
        assert_eq!(q_scores.rows[1][1], JsonValue::String("gold".into()));

        let desc_scores = db.query("DESCRIBE scores").expect("DESCRIBE scores");
        assert!(desc_scores.rows.iter().any(|r| r[0].as_str() == Some("eval_tier")));
    }

    // 8. Restart persistence + DROP COLUMN on spans
    {
        let db = dir.open_db();
        let desc = db.query("DESCRIBE spans").expect("DESCRIBE spans after restart");
        assert!(desc.rows.iter().any(|r| r[0].as_str() == Some("prompt_rev")));
        assert!(desc.rows.iter().any(|r| r[0].as_str() == Some("custom_score")));

        db.query("ALTER TABLE spans DROP COLUMN prompt_rev, DROP COLUMN custom_score")
            .expect("DROP COLUMN on spans");
        let desc_after = db.query("DESCRIBE spans").expect("DESCRIBE spans after drop");
        assert!(!desc_after.rows.iter().any(|r| r[0].as_str() == Some("prompt_rev")));
        assert!(!desc_after.rows.iter().any(|r| r[0].as_str() == Some("custom_score")));
    }
}

#[test]
fn test_03_flexible_json_dynamic_extra_columns_and_promotion() {
    let dir = TempDir::new("flex_json");
    let db = dir.open_db();

    // 1. CREATE TABLE with JSON, Object('json'), Dynamic, Variant(...) + SETTINGS allow_extra_columns = 1
    db.query(
        "CREATE TABLE flex_events (\
            id String, \
            ts Int64, \
            payload JSON, \
            meta Object('json'), \
            dyn Dynamic, \
            tag Variant(String, Int64)\
         ) ENGINE = MergeTree ORDER BY (ts, id) \
         SETTINGS allow_extra_columns = 1",
    )
    .expect("CREATE TABLE flex_events");

    // Verify DESCRIBE & clickhouse_column_types_with_db report JSON / Dynamic accurately
    let desc = db.query("DESCRIBE flex_events").expect("DESCRIBE flex_events");
    let col_types: BTreeMap<String, String> = desc
        .rows
        .iter()
        .map(|r| {
            (
                r[0].as_str().unwrap_or("").to_string(),
                r[1].as_str().unwrap_or("").to_string(),
            )
        })
        .collect();
    assert_eq!(col_types.get("payload").map(String::as_str), Some("JSON"));
    assert_eq!(col_types.get("meta").map(String::as_str), Some("JSON"));
    assert_eq!(col_types.get("dyn").map(String::as_str), Some("Dynamic"));
    assert_eq!(
        col_types.get("tag").map(String::as_str),
        Some("Variant(String, Int64)")
    );

    let empty_q = db
        .query("SELECT payload, dyn FROM flex_events WHERE id = 'missing'")
        .expect("0-row flex query");
    let ch_types = empty_q.clickhouse_column_types_with_db(
        &db,
        Some("SELECT payload, dyn FROM flex_events WHERE id = 'missing'"),
    );
    assert_eq!(ch_types, vec!["JSON", "Dynamic"]);

    // 2. INSERT rows with nested JSON + heterogeneous Dynamic values + undeclared extra columns!
    db.query(
        "INSERT INTO flex_events (id, ts, payload, meta, dyn, tag, extra_region, extra_hits) VALUES \
         ('e1', 100, '{\"user\":{\"tier\":\"pro\",\"age\":30},\"items\":[{\"name\":\"alpha\"}]}', '{\"env\":\"prod\"}', 42, 'hot', 'us-east', '7'), \
         ('e2', 200, '{\"user\":{\"tier\":\"free\",\"age\":22},\"items\":[{\"name\":\"beta\"}]}', '{\"env\":\"staging\"}', 'hello', 101, 'eu-west', '3')",
    )
    .expect("INSERT flex_events with extra columns");

    // 3. Dot-path JSON extraction + undeclared extra column projection + zone-map range WHERE!
    let q_dot = db
        .query(
            "SELECT id, payload.user.tier, payload.items.0.name, meta.env, dyn, extra_region, extra_hits \
             FROM flex_events \
             WHERE payload.user.tier = 'pro' AND ts >= 50 AND ts <= 150",
        )
        .expect("dot-path JSON + extra column query");
    assert_eq!(q_dot.rows.len(), 1);
    assert_eq!(q_dot.rows[0][0], JsonValue::String("e1".into()));
    assert_eq!(q_dot.rows[0][1], JsonValue::String("pro".into()));
    assert_eq!(q_dot.rows[0][2], JsonValue::String("alpha".into()));
    assert_eq!(q_dot.rows[0][3], JsonValue::String("prod".into()));
    assert_eq!(q_dot.rows[0][4], JsonValue::Int(42));
    assert_eq!(q_dot.rows[0][5], JsonValue::String("us-east".into()));
    assert_eq!(q_dot.rows[0][6], JsonValue::String("7".into()));

    // 4. Promote undeclared extra column `extra_hits` to first-class Int64 column via ALTER TABLE ADD COLUMN!
    db.query("ALTER TABLE flex_events ADD COLUMN extra_hits Int64 DEFAULT 0")
        .expect("promote extra_hits column");
    let desc_promoted = db
        .query("DESCRIBE flex_events")
        .expect("DESCRIBE after promotion");
    assert!(desc_promoted
        .rows
        .iter()
        .any(|r| r[0].as_str() == Some("extra_hits") && r[1].as_str() == Some("Int64")));

    // Existing rows retain their values (coerced to Int64!), and new rows omitting extra_hits get default 0
    db.query(
        "INSERT INTO flex_events (id, ts, payload, meta, dyn, tag) VALUES \
         ('e3', 300, '{\"user\":{\"tier\":\"pro\"}}', '{}', true, 'new')",
    )
    .expect("INSERT e3 without extra_hits");

    let q_promoted = db
        .query("SELECT id, extra_hits FROM flex_events ORDER BY ts ASC")
        .expect("SELECT promoted extra_hits");
    assert_eq!(q_promoted.rows.len(), 3);
    assert_eq!(q_promoted.rows[0][1], JsonValue::Int(7));
    assert_eq!(q_promoted.rows[1][1], JsonValue::Int(3));
    assert_eq!(q_promoted.rows[2][1], JsonValue::Int(0));

    // 5. Strict table (`SETTINGS allow_extra_columns = 0`) rejects or strips undeclared extra columns cleanly
    db.query(
        "CREATE TABLE strict_tbl (id String, v Int64) ENGINE = MergeTree ORDER BY id \
         SETTINGS allow_extra_columns = 0",
    )
    .expect("CREATE TABLE strict_tbl");
    let ins_res = db.query("INSERT INTO strict_tbl (id, v, surprise) VALUES ('s1', 1, 'nope')");
    if ins_res.is_ok() {
        let q = db
            .query("SELECT id, surprise FROM strict_tbl")
            .expect("SELECT strict_tbl");
        assert_eq!(
            q.rows[0][1],
            JsonValue::Null,
            "allow_extra_columns = 0 must not expose undeclared extra columns"
        );
    }
}

fn post_sql(db: &TrajectDb, sql: &str, (header, value): (&str, &str)) -> HttpResponse {
    handle_request(
        db,
        &HttpRequest {
            method: "POST".into(),
            path: "/api/v1/query".into(),
            query: String::new(),
            headers: [(header.into(), value.into())].into(),
            body: sql.as_bytes().to_vec(),
        },
    )
}

#[test]
fn custom_table_create_only_retries_in_the_original_scope() {
    let dir = TempDir::new("create_scope");
    let db = dir.open_db();
    for sql in [
        "CREATE ROLE writer_a WRITE API_KEY 'test_writer_a'",
        "CREATE ROLE writer_b WRITE API_KEY 'test_writer_b'",
        "GRANT ALL ON eval_runs TO writer_a",
        "GRANT ALL ON eval_runs TO writer_b",
        "CREATE POLICY pol_a ON spans FOR writer_a USING (project_id = 'tenant_a')",
        "CREATE POLICY pol_b ON spans FOR writer_b USING (project_id = 'tenant_b')",
    ] {
        db.query(sql).expect("set up writers");
    }
    let ddl = "CREATE TABLE IF NOT EXISTS eval_runs (project_id String, run_id String) \
               ENGINE = MergeTree ORDER BY run_id";
    let owner = Some("writer_a");
    db.query_as_role(ddl, owner).expect("initial create");
    db.query_as_role("INSERT INTO eval_runs VALUES ('tenant_a', 'r1')", owner)
        .expect("owner insert");

    let denied = |sql: &str, role: &str| {
        let err = db.query_as_role(sql, Some(role)).expect_err("scope conflict");
        assert!(matches!(err, DbError::PermissionDenied(_)), "{sql}: {err}");
        let msg = err.to_string();
        assert!(!msg.contains("writer_a") && !msg.contains("tenant_a"), "{msg}");
        // Replicated CREATE treats ordinary duplicate-name errors as applied.
        assert!(!msg.contains("already exists"), "{msg}");
        let res = post_sql(&db, sql, ("x-api-key", &format!("test_{role}")));
        let body = String::from_utf8(res.body).expect("HTTP error JSON");
        assert_eq!(res.status, 403, "{sql}: {body}");
        assert!(!body.contains("writer_a") && !body.contains("tenant_a"), "{body}");
    };
    let qualified = ddl.replace("eval_runs", "analytics.eval_runs");
    let plain = ddl.replace("IF NOT EXISTS ", "");
    denied(ddl, "writer_b");
    denied(&plain, "writer_b");
    denied(&qualified, "writer_b");
    denied("INSERT INTO eval_runs VALUES ('tenant_b', 'r2')", "writer_b");
    denied("SELECT * FROM eval_runs", "writer_b");

    // Admin access to the rows does not make an unowned CREATE a matching retry.
    assert!(matches!(db.query(ddl), Err(DbError::PermissionDenied(_))));
    assert_eq!(post_sql(&db, ddl, ("x-api-key", "test_writer_a")).status, 200);
    db.query_as_role(ddl, owner).expect("same owner retry");
    for sql in [&plain, &qualified] {
        assert!(matches!(
            db.query_as_role(sql, owner),
            Err(DbError::InvalidArgument(_))
        ));
    }
    db.query_as_role("INSERT INTO eval_runs VALUES ('tenant_a', 'r3')", owner)
        .expect("owner insert after retry");
    let result = db
        .query_as_role("SELECT run_id FROM eval_runs ORDER BY run_id", owner)
        .expect("owner read");
    assert_eq!(
        result.rows,
        vec![
            vec![JsonValue::String("r1".into())],
            vec![JsonValue::String("r3".into())],
        ]
    );
    let list = "SELECT name, database FROM system.tables WHERE name = 'eval_runs'";
    let hidden = db.query_as_role(list, Some("writer_b")).expect("filtered catalog");
    assert!(hidden.rows.is_empty());
    let res = post_sql(&db, list, ("x-api-key", "test_writer_b"));
    let body = String::from_utf8(res.body).expect("HTTP catalog JSON");
    assert_eq!(res.status, 200, "{body}");
    assert!(!body.contains("writer_a") && !body.contains("tenant_a"), "{body}");
    assert_eq!(
        db.query(list).expect("admin catalog").rows,
        vec![vec![
            JsonValue::String("eval_runs".into()),
            JsonValue::String("default".into()),
        ]]
    );

    // Changing only the tenant must fail even when the role still matches.
    db.query("DROP POLICY pol_a").expect("remove original scope");
    db.query("CREATE POLICY next_a ON spans FOR writer_a USING (project_id = 'tenant_b')")
        .expect("change writer scope");
    denied(ddl, "writer_a");
    denied("SELECT * FROM eval_runs", "writer_a");
}

#[test]
fn granted_writer_can_retry_shared_table_without_taking_ownership() {
    let dir = TempDir::new("shared_retry");
    let db = dir.open_db();
    let ddl = "CREATE TABLE IF NOT EXISTS shared_runs (id String) ENGINE = MergeTree ORDER BY id";
    db.query(ddl).expect("admin create");
    db.query("INSERT INTO shared_runs VALUES ('r1')").expect("seed row");
    db.query("CREATE ROLE migrator WRITE").expect("writer");
    db.query("CREATE POLICY scoped ON spans FOR migrator USING (project_id = 'tenant_b')")
        .expect("tenant policy");
    let writer = Some("migrator");
    assert!(matches!(
        db.query_as_role(ddl, writer),
        Err(DbError::PermissionDenied(_))
    ));
    db.query("GRANT ALL ON shared_runs TO migrator").expect("table grant");
    db.query_as_role(ddl, writer).expect("shared table retry");
    let schema = db.custom_tables().describe_table("shared_runs").expect("schema");
    assert!(schema.owner_role.is_none() && schema.tenant_scope.is_none());
    let qualified = ddl.replace("shared_runs", "analytics.shared_runs");
    assert!(matches!(
        db.query_as_role(&qualified, writer),
        Err(DbError::InvalidArgument(_))
    ));
    db.query_as_role("INSERT INTO shared_runs VALUES ('r2')", writer)
        .expect("shared insert");
    assert_eq!(
        db.query_as_role("SELECT id FROM shared_runs ORDER BY id", writer)
            .expect("shared read")
            .rows,
        vec![
            vec![JsonValue::String("r1".into())],
            vec![JsonValue::String("r2".into())],
        ]
    );
}

#[test]
fn local_mirror_and_bulk_companions_require_unowned_default_targets() {
    use std::sync::Arc;
    use trajectdb::storage::bulk_convert::{bulk_convert, BulkConvertConfig, CompanionTableInput};
    use trajectdb::streaming::pg_cdc::{LocalTrajectDbSink, PgCdcSink};

    let dir = TempDir::new("internal_create_scope");
    let ddl = |name: &str| {
        format!("CREATE TABLE IF NOT EXISTS {name} (id String) ENGINE = MergeTree ORDER BY id")
    };
    {
        let config = DbConfig::new(dir.path.join("shard_0"));
        let db = Arc::new(TrajectDb::open(config).expect("shard"));
        db.query("CREATE DATABASE analytics").expect("database");
        let res = post_sql(
            &db,
            &ddl("trajectory_items"),
            ("x-clickhouse-database", "analytics"),
        );
        assert_eq!(res.status, 200, "{}", String::from_utf8_lossy(&res.body));
        db.query("CREATE ROLE writer WRITE").expect("writer");
        db.query_as_role(&ddl("tracer_trace"), Some("writer"))
            .expect("owned table");
        let sink = LocalTrajectDbSink::new(Arc::clone(&db));
        sink.execute_ddl(&ddl("traces")).expect("new mirror");
        sink.execute_ddl(&ddl("traces")).expect("mirror retry");
        assert!(matches!(
            sink.execute_ddl(&ddl("trajectory_items")),
            Err(DbError::InvalidArgument(_))
        ));
        assert!(matches!(
            sink.execute_ddl(&ddl("tracer_trace")),
            Err(DbError::PermissionDenied(_))
        ));
    }

    // Even empty companion exports run schema setup on each output shard.
    let path = dir.path.join("companions.jsonl");
    fs::write(&path, b"").expect("empty export");
    let convert = |table: &str, num_shards| {
        bulk_convert(&BulkConvertConfig {
            companion_files: vec![CompanionTableInput {
                table: table.into(),
                path: path.clone(),
            }],
            num_shards,
            parse_batch_lines: 1,
            out_dir: Some(dir.path.clone()),
            ..BulkConvertConfig::default()
        })
    };
    convert("traces", 1).expect("unowned default companion");
    assert!(matches!(
        convert("trajectory_items", 1),
        Err(DbError::InvalidArgument(_))
    ));
    assert!(matches!(
        convert("tracer_trace", 1),
        Err(DbError::PermissionDenied(_))
    ));

    // Keyless rows route to shard 0. More batches than the four channel slots
    // force a send after that writer rejects setup, regardless of scheduling.
    fs::write(&path, "{}\n".repeat(8)).expect("multi-batch export");
    let err = convert("trajectory_items", 2).expect_err("database conflict");
    assert!(
        matches!(&err, DbError::InvalidArgument(msg) if msg.contains("another database")),
        "{err}"
    );
    let err = convert("tracer_trace", 2).expect_err("owner conflict");
    assert!(
        matches!(&err, DbError::PermissionDenied(msg) if msg.contains("tracer_trace")),
        "{err}"
    );
}

#[test]
fn physical_traces_views_and_dictionaries_check_create_ownership() {
    let dir = TempDir::new("related_create_scope");
    let db = dir.open_db();
    for sql in [
        "CREATE ROLE writer_a WRITE",
        "CREATE ROLE writer_b WRITE",
        "GRANT WRITE ON * TO writer_a",
        "GRANT WRITE ON * TO writer_b",
    ] {
        db.query(sql).expect("set up unscoped writers");
    }
    let statements = [
        "CREATE TABLE IF NOT EXISTS traces (id String) ENGINE = MergeTree ORDER BY id",
        "CREATE MATERIALIZED VIEW IF NOT EXISTS by_project ENGINE = AggregatingMergeTree \
         AS SELECT project_id, countState() AS cnt FROM spans GROUP BY project_id",
        "CREATE DICTIONARY IF NOT EXISTS labels (id UInt64, label String) \
         PRIMARY KEY id LAYOUT(HASHED())",
    ];
    // Live views persist only a role, not a tenant scope.
    let live = "CREATE VIEW IF NOT EXISTS projects AS SELECT project_id FROM spans";
    for sql in statements.into_iter().chain([live]) {
        db.query_as_role(sql, Some("writer_a")).expect("create");
        db.query_as_role(sql, Some("writer_a")).expect("owner retry");
        let plain = sql.replace("IF NOT EXISTS ", "");
        for ddl in [sql, plain.as_str()] {
            let err = db
                .query_as_role(ddl, Some("writer_b"))
                .expect_err("different role");
            assert!(matches!(err, DbError::PermissionDenied(_)), "{ddl}: {err}");
            assert!(!err.to_string().contains("writer_a"));
        }
    }
    // A wildcard table grant does not authorize retries of admin-created
    // views or dictionaries, unlike the shared custom table case.
    let [_, incremental, dictionary] = statements;
    for sql in [incremental, dictionary, live] {
        let shared = sql.replacen("IF NOT EXISTS ", "IF NOT EXISTS shared_", 1);
        db.query(&shared).expect("admin create");
        db.query(&shared).expect("admin retry");
        assert!(matches!(
            db.query_as_role(&shared, Some("writer_b")),
            Err(DbError::PermissionDenied(_))
        ));
    }
    db.query("CREATE POLICY scoped ON spans FOR writer_a USING (project_id = 'tenant_a')")
        .expect("scope the original role");
    for sql in statements {
        assert!(matches!(
            db.query_as_role(sql, Some("writer_a")),
            Err(DbError::PermissionDenied(_))
        ));
    }
}

#[test]
fn test_04_rbac_and_tenant_ownership_enforcement() {
    let dir = TempDir::new("rbac_schema_evo");
    let db = dir.open_db();

    db.query("CREATE ROLE admin_role SUPERUSER WRITE API_KEY 'k_admin'")
        .expect("admin role");
    db.query("CREATE ROLE tenant_a WRITE API_KEY 'k_ta'")
        .expect("tenant_a role");
    db.query("GRANT WRITE ON * TO tenant_a")
        .expect("grant tenant_a");
    db.query("CREATE ROLE tenant_b WRITE API_KEY 'k_tb'")
        .expect("tenant_b role");
    db.query("GRANT WRITE ON * TO tenant_b")
        .expect("grant tenant_b");
    db.query("CREATE ROLE readonly_role API_KEY 'k_ro'")
        .expect("readonly role");
    db.query("GRANT SELECT ON * TO readonly_role")
        .expect("grant readonly_role");
    db.query("CREATE POLICY pol_ta ON spans FOR tenant_a USING project_id = 'proj_a'")
        .expect("pol_ta");
    db.query("CREATE POLICY pol_tb ON spans FOR tenant_b USING project_id = 'proj_b'")
        .expect("pol_tb");

    // tenant_a creates its own custom table and inserts a row
    db.query_as_role(
        "CREATE TABLE ta_logs (id String, project_id String, msg String) ENGINE = MergeTree ORDER BY id",
        Some("tenant_a"),
    )
    .expect("tenant_a CREATE TABLE ta_logs");
    db.query_as_role(
        "INSERT INTO ta_logs VALUES ('1', 'proj_a', 'hello')",
        Some("tenant_a"),
    )
    .expect("tenant_a INSERT");

    // Non-owner tenant_b MUST receive PermissionDenied on EVERY schema evolution / mutation SQL!
    let forbidden_queries = [
        "ALTER TABLE ta_logs ADD COLUMN extra String DEFAULT ''",
        "ALTER TABLE ta_logs DROP COLUMN msg",
        "ALTER TABLE ta_logs MODIFY COLUMN msg String DEFAULT 'x'",
        "ALTER TABLE ta_logs RENAME COLUMN msg TO body",
        "ALTER TABLE ta_logs CLEAR COLUMN msg",
        "ALTER TABLE ta_logs UPDATE msg = 'pwned' WHERE id = '1'",
        "ALTER TABLE ta_logs DELETE WHERE id = '1'",
        "UPDATE ta_logs SET msg = 'pwned' WHERE id = '1'",
        "RENAME TABLE ta_logs TO ta_stolen",
        "TRUNCATE TABLE ta_logs",
    ];
    for sql in forbidden_queries {
        let err = db
            .query_as_role(sql, Some("tenant_b"))
            .expect_err(&format!("tenant_b MUST be denied for: {sql}"));
        assert!(
            matches!(err, DbError::PermissionDenied(_)),
            "expected PermissionDenied for `{sql}`, got: {err:?}"
        );
    }

    // Read-only role must also be rejected on DDL/DML
    assert!(
        db.query_as_role("ALTER TABLE ta_logs ADD COLUMN x String", Some("readonly_role"))
            .is_err(),
        "readonly_role must be denied ALTER TABLE"
    );
    assert!(
        db.query_as_role("TRUNCATE TABLE ta_logs", Some("readonly_role"))
            .is_err(),
        "readonly_role must be denied TRUNCATE TABLE"
    );

    // Non-admin tenant_a MUST be denied ALTER TABLE on built-in `spans` / `scores`!
    let builtin_err = db
        .query_as_role(
            "ALTER TABLE spans ADD COLUMN sneaky String DEFAULT ''",
            Some("tenant_a"),
        )
        .expect_err("non-admin must be denied ALTER TABLE spans");
    assert!(
        matches!(builtin_err, DbError::PermissionDenied(_)),
        "expected PermissionDenied on built-in spans ALTER, got: {builtin_err:?}"
    );

    // Admin CAN alter built-in `spans`
    db.query_as_role(
        "ALTER TABLE spans ADD COLUMN admin_tag String DEFAULT 'ok'",
        Some("admin_role"),
    )
    .expect("admin_role can ALTER TABLE spans");

    // Owner tenant_a CAN evolve, update, truncate, and rename its own table!
    db.query_as_role(
        "ALTER TABLE ta_logs ADD COLUMN level String DEFAULT 'info'",
        Some("tenant_a"),
    )
    .expect("owner tenant_a can ADD COLUMN");
    db.query_as_role(
        "UPDATE ta_logs SET level = 'warn' WHERE id = '1'",
        Some("tenant_a"),
    )
    .expect("owner tenant_a can UPDATE");
    db.query_as_role("RENAME TABLE ta_logs TO ta_logs_v2", Some("tenant_a"))
        .expect("owner tenant_a can RENAME TABLE");
    db.query_as_role("TRUNCATE TABLE ta_logs_v2", Some("tenant_a"))
        .expect("owner tenant_a can TRUNCATE TABLE");
}
