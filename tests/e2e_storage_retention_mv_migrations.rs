//! End-to-end regression tests for:
//! 1. Migration SQL splitter nested block comments (offline, online, and lexer/parser).
//! 2. Incremental custom-table materialized view crash recovery across WAL commit and `.ctseg` flush.
//! 3. Span retention expiry on main when copy-on-write branches pin expired segments.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use trajectdb::cluster::apply_level::ApplyLevelScope;
use trajectdb::codec::json::{self, JsonValue};
use trajectdb::crypto::aead::KeyRing;
use trajectdb::engine::TrajectDb;
use trajectdb::model::ids::{now_unix_nanos, SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};
use trajectdb::security::{RlsPolicy, RoleDef};
use trajectdb::server::http::HttpRequest;
use trajectdb::server::routes::handle_request;
use trajectdb::storage::migrations::{split_sql_statements, split_sql_statements_checked};
use trajectdb::storage::tiering::RetentionPolicy;
use trajectdb::DbConfig;

static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

fn temp_dir(label: &str) -> PathBuf {
    let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "tdb_storage_ret_mv_mig_{label}_{}_{}_{}",
        std::process::id(),
        now_unix_nanos(),
        seq
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn make_span(project_id: &str, output_text: &str, start_ns: u64) -> Span {
    let mut attrs = BTreeMap::new();
    attrs.insert("project_id".into(), JsonValue::String(project_id.into()));
    attrs.insert("output_text".into(), JsonValue::String(output_text.into()));
    Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        kind: SpanKind::Llm,
        name: format!("span_{project_id}"),
        start_ns,
        end_ns: start_ns + 1_000_000,
        status: SpanStatus::Ok,
        attributes: attrs,
        ..Span::default()
    }
}

fn http_req(method: &str, path: &str, api_key: &str, body: Vec<u8>) -> HttpRequest {
    let mut headers = HashMap::new();
    headers.insert("authorization".into(), format!("Bearer {api_key}"));
    headers.insert("content-type".into(), "application/json".into());
    HttpRequest {
        method: method.into(),
        path: path.into(),
        query: String::new(),
        headers,
        body,
    }
}

fn add_tenant_write_role(db: &TrajectDb, role_name: &str, api_key: &str, project_id: &str) {
    db.create_role(RoleDef {
        role_name: role_name.into(),
        is_superuser: false,
        can_write: true,
        can_admin: false,
        allowed_tables: HashSet::from(["*".into()]),
        api_key: None,
        created_ns: now_unix_nanos(),
    })
    .unwrap();
    db.set_role_api_key(role_name, Some(api_key)).unwrap();
    db.create_policy(RlsPolicy {
        policy_name: format!("pol_{role_name}"),
        table_name: "spans".into(),
        role_name: role_name.into(),
        filter_column: "project_id".into(),
        filter_value: project_id.into(),
        created_ns: now_unix_nanos(),
    })
    .unwrap();
}

// =================================================================================================
// 1. Migration SQL Splitter Nested Block Comments (Offline, Online, and SQL Lexer)
// =================================================================================================

#[test]
fn migration_nested_block_comments_preserve_commented_out_ddl_offline_and_online() {
    let data_dir = temp_dir("mig_nested_data");
    let mig_dir = temp_dir("mig_nested_files");

    // 001: create and populate `keep`.
    fs::write(
        mig_dir.join("001_keep.sql"),
        "CREATE TABLE keep (id UInt64) ENGINE = MergeTree ORDER BY id;\n\
         INSERT INTO keep VALUES (1), (2), (3);\n",
    )
    .unwrap();

    // 002: dashdash-prefixed closing delimiter inside nested block comment.
    let sql_002 = "\
CREATE TABLE note (id UInt64) ENGINE = MergeTree ORDER BY id;
/* disabled: /* old */ DROP TABLE keep;
-- */
INSERT INTO note VALUES (1);
";
    fs::write(mig_dir.join("002_note.sql"), sql_002).unwrap();

    // 003: multiline nested block comment wrapping a DROP TABLE statement.
    let sql_003 = "\
CREATE TABLE note2 (id UInt64) ENGINE = MergeTree ORDER BY id;
/* disabled for now:
 /* old: rebuild keep */
 DROP TABLE keep;
*/
INSERT INTO note2 VALUES (2);
";
    fs::write(mig_dir.join("003_note2.sql"), sql_003).unwrap();

    assert_eq!(split_sql_statements_checked(sql_002).unwrap().len(), 2);
    assert_eq!(split_sql_statements_checked(sql_003).unwrap().len(), 2);

    let mut cfg = DbConfig::new(&data_dir);
    cfg.api_keys = vec!["admin_mig_key".into()];
    let db = TrajectDb::open(cfg).unwrap();

    let applied = db.apply_migrations_dir(&mig_dir, None).unwrap();
    assert_eq!(applied.len(), 3);
    assert_eq!(applied[1].statements_count, 2);
    assert_eq!(applied[2].statements_count, 2);

    // `keep` must remain intact with all 3 rows, and general queries with `/*` globs inside
    // standard flat block comments continue to work identically.
    let keep_cnt = db.query("SELECT count() FROM keep").unwrap();
    assert_eq!(keep_cnt.rows[0][0], JsonValue::Int(3));
    let glob_query = db.query("SELECT 1 /* logs/*.json */").unwrap();
    assert_eq!(glob_query.rows[0][0], JsonValue::Int(1));
    assert_eq!(
        split_sql_statements("SELECT 1; /* logs/*.json */ SELECT 2;"),
        vec!["SELECT 1".to_string(), "SELECT 2".to_string()]
    );
    let note_cnt = db.query("SELECT count() FROM note").unwrap();
    assert_eq!(note_cnt.rows[0][0], JsonValue::Int(1));
    let note2_cnt = db.query("SELECT count() FROM note2").unwrap();
    assert_eq!(note2_cnt.rows[0][0], JsonValue::Int(1));

    // Inline nested comment inside a migration statement executes cleanly.
    let inline_nested_sql = "CREATE TABLE /* outer /* inner */ */ inline_note (id UInt64) ENGINE = MergeTree ORDER BY id;\nINSERT INTO inline_note VALUES (9);";
    fs::write(mig_dir.join("003b_inline_nested.sql"), inline_nested_sql).unwrap();
    db.apply_migrations_dir(&mig_dir, None).unwrap();
    assert_eq!(
        db.query("SELECT count() FROM inline_note").unwrap().rows[0][0],
        JsonValue::Int(1)
    );

    // Online HTTP route must also preserve `keep` when applying nested block comments.
    let online_sql = "\
CREATE TABLE note_online (id UInt64) ENGINE = MergeTree ORDER BY id;
/* disabled: /* old */ DROP TABLE keep;
-- */
INSERT INTO note_online VALUES (7);
";
    fs::write(mig_dir.join("004_online.sql"), online_sql).unwrap();
    let mut payload = BTreeMap::new();
    payload.insert("version".into(), JsonValue::String("004_online".into()));
    payload.insert("name".into(), JsonValue::String("online".into()));
    payload.insert("sql".into(), JsonValue::String(online_sql.into()));
    let resp = handle_request(
        &db,
        &http_req(
            "POST",
            "/api/v1/admin/migrations/record",
            "admin_mig_key",
            JsonValue::Object(payload).to_canonical_string().into_bytes(),
        ),
    );
    assert_eq!(resp.status, 200, "online nested-comment migration failed: {:?}", String::from_utf8_lossy(&resp.body));
    let keep_after_online = db.query("SELECT count() FROM keep").unwrap();
    assert_eq!(keep_after_online.rows[0][0], JsonValue::Int(3));
    let online_cnt = db.query("SELECT count() FROM note_online").unwrap();
    assert_eq!(online_cnt.rows[0][0], JsonValue::Int(1));

    // Unterminated nested block comment must fail BEFORE any statement in the file executes
    // (both offline and online).
    let bad_sql = "\
CREATE TABLE should_not_exist (id UInt64) ENGINE = MergeTree ORDER BY id;
/* outer /* inner */
INSERT INTO should_not_exist VALUES (1);
";
    fs::write(mig_dir.join("005_unterminated.sql"), bad_sql).unwrap();
    let err = db.apply_migrations_dir(&mig_dir, None).unwrap_err();
    assert!(
        err.to_string().contains("unterminated block comment"),
        "expected unterminated block comment error, got: {err}"
    );
    assert!(
        db.query("SELECT count() FROM should_not_exist").is_err(),
        "no statement from a migration with an unterminated comment may execute"
    );

    let mut bad_payload = BTreeMap::new();
    bad_payload.insert("version".into(), JsonValue::String("005_online_bad".into()));
    bad_payload.insert("name".into(), JsonValue::String("online_bad".into()));
    bad_payload.insert("sql".into(), JsonValue::String(bad_sql.into()));
    let bad_resp = handle_request(
        &db,
        &http_req(
            "POST",
            "/api/v1/admin/migrations/record",
            "admin_mig_key",
            JsonValue::Object(bad_payload)
                .to_canonical_string()
                .into_bytes(),
        ),
    );
    assert_eq!(
        bad_resp.status,
        400,
        "online migration with unterminated nested comment must return 400, got {}: {}",
        bad_resp.status,
        String::from_utf8_lossy(&bad_resp.body)
    );
    assert!(db.query("SELECT count() FROM should_not_exist").is_err());

    // Apply-level gate: level 1 keeps legacy non-nested splitting in replicated apply, while
    // level 2 enforces nested block-comment depth and unterminated-comment rejection.
    {
        let _lvl2 = ApplyLevelScope::enter(2);
        let mut bad_lvl2 = BTreeMap::new();
        bad_lvl2.insert("version".into(), JsonValue::String("006_lvl2_bad".into()));
        bad_lvl2.insert("name".into(), JsonValue::String("lvl2_bad".into()));
        bad_lvl2.insert("sql".into(), JsonValue::String(bad_sql.into()));
        let r2 = handle_request(
            &db,
            &http_req(
                "POST",
                "/api/v1/admin/migrations/record",
                "admin_mig_key",
                JsonValue::Object(bad_lvl2).to_canonical_string().into_bytes(),
            ),
        );
        assert_eq!(r2.status, 400, "level 2 must reject unterminated nested comment");
    }

    drop(db);
    let _ = fs::remove_dir_all(&data_dir);
    let _ = fs::remove_dir_all(&mig_dir);
}

// =================================================================================================
// 2. Custom-Table INSERT + Incremental MV Crash Recovery (WAL + Flushed .ctseg + Idempotency + TDE)
// =================================================================================================

fn make_ct_batch(start_id: i64, count: i64) -> Vec<BTreeMap<String, JsonValue>> {
    (start_id..start_id + count)
        .map(|id| {
            let mut row = BTreeMap::new();
            row.insert("id".into(), JsonValue::Int(id));
            row.insert("bucket".into(), JsonValue::Int(id % 7));
            row.insert("marker".into(), JsonValue::String(format!("m_{id}")));
            row.insert("secret".into(), JsonValue::String(format!("s_{id}")));
            row
        })
        .collect()
}

fn assert_mv_equals_base(db: &TrajectDb, expected_total: i64) {
    let base = db
        .query("SELECT bucket, count() FROM ct GROUP BY bucket ORDER BY bucket")
        .unwrap();
    let mv = db
        .query("SELECT bucket, countMerge(c) FROM mv_ct GROUP BY bucket ORDER BY bucket")
        .unwrap();
    assert_eq!(
        mv.rows, base.rows,
        "incremental MV diverged from base custom table: mv={:?}, base={:?}",
        mv.rows, base.rows
    );
    let total: i64 = base
        .rows
        .iter()
        .map(|r| r[1].as_i64().unwrap_or(0))
        .sum();
    assert_eq!(total, expected_total);
}

fn run_custom_mv_crash_recovery_scenario(with_tde: bool) {
    let label = if with_tde { "mv_crash_tde" } else { "mv_crash_plain" };
    let dir = temp_dir(label);
    let master_key = [0x5Au8; 32];

    let open_db = || {
        let mut cfg = DbConfig::new(&dir);
        if with_tde {
            cfg.key_ring = Some(KeyRing::new(1, master_key));
        }
        TrajectDb::open(cfg).unwrap()
    };

    {
        let db = open_db();
        let create_sql = if with_tde {
            "CREATE TABLE ct (id UInt64, bucket UInt8, marker String, secret String ENCRYPTED) ENGINE = MergeTree ORDER BY id"
        } else {
            "CREATE TABLE ct (id UInt64, bucket UInt8, marker String, secret String) ENGINE = MergeTree ORDER BY id"
        };
        db.query(create_sql).unwrap();
        db.query(
            "CREATE MATERIALIZED VIEW mv_ct ENGINE = AggregatingMergeTree ORDER BY bucket POPULATE AS \
             SELECT bucket, countState() AS c FROM ct GROUP BY bucket",
        )
        .unwrap();

        // Batch 1 (1..=10): normal acknowledged insert.
        let (n1, rep1) = db
            .insert_custom_rows_idempotent("ct", make_ct_batch(1, 10), Some("op_normal_1"))
            .unwrap();
        assert_eq!((n1, rep1), (10, false));
        assert_mv_equals_base(&db, 10);

        // Batch 2 (11..=20): inject crash right AFTER base-table WAL commit and BEFORE MV feed,
        // with an Idempotency-Key so we can verify client retry after recovery does not double-count.
        let (n2, rep2) = db
            .custom_tables()
            .insert_rows_idempotent("ct", make_ct_batch(11, 10), Some("op_interrupted_2"))
            .unwrap();
        assert_eq!((n2, rep2), (10, false));

        // Batch 3 (21..=30): inject crash AFTER base-table flush to `.ctseg` and BEFORE MV feed.
        db.custom_tables()
            .insert_rows("ct", make_ct_batch(21, 10))
            .unwrap();
        db.custom_tables().flush_table("ct").unwrap();

        // Batch 4 (31..=40): another unflushed WAL batch after the flushed segment, also missing from MV.
        db.custom_tables()
            .insert_rows("ct", make_ct_batch(31, 10))
            .unwrap();
        // Simulate abrupt process loss (no MV feed for batches 2, 3, and 4).
    }

    // Restart 1: startup recovery must reconcile batches 2, 3, and 4 into `mv_ct`.
    {
        let db = open_db();
        assert_mv_equals_base(&db, 40);

        // Client retries the interrupted batch with the same Idempotency-Key: MUST NOT double-count.
        let (n_retry, replayed) = db
            .insert_custom_rows_idempotent("ct", make_ct_batch(11, 10), Some("op_interrupted_2"))
            .unwrap();
        assert_eq!((n_retry, replayed), (10, true));
        assert_mv_equals_base(&db, 40);

        // Normal post-recovery insert continues advancing both base table and MV identically.
        let (n5, rep5) = db
            .insert_custom_rows_idempotent("ct", make_ct_batch(41, 10), Some("op_after_5"))
            .unwrap();
        assert_eq!((n5, rep5), (10, false));
        assert_mv_equals_base(&db, 50);

        db.query("OPTIMIZE TABLE ct FINAL").unwrap();
        assert_mv_equals_base(&db, 50);
    }

    // Restart 2: clean restart keeps exact equality (no duplicate replay on subsequent open).
    {
        let db = open_db();
        assert_mv_equals_base(&db, 50);
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn custom_table_mv_reconciles_crash_between_table_wal_and_mv_wal_plain() {
    run_custom_mv_crash_recovery_scenario(false);
}

#[test]
fn custom_table_mv_reconciles_crash_between_table_wal_and_mv_wal_with_tde() {
    run_custom_mv_crash_recovery_scenario(true);
}

#[test]
fn custom_table_non_populate_mv_does_not_replay_pre_creation_rows_on_restart() {
    let dir = temp_dir("mv_non_populate_seq");
    {
        let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
        db.query(
            "CREATE TABLE ct (id UInt64, bucket UInt8, marker String, secret String) ENGINE = MergeTree ORDER BY id",
        )
        .unwrap();
        // 5 rows exist BEFORE the non-POPULATE MV is created.
        db.insert_custom_rows("ct", make_ct_batch(1, 5)).unwrap();

        db.query(
            "CREATE MATERIALIZED VIEW mv_after ENGINE = AggregatingMergeTree ORDER BY bucket AS \
             SELECT bucket, countState() AS c FROM ct GROUP BY bucket",
        )
        .unwrap();

        // 3 rows inserted normally after creation.
        db.insert_custom_rows("ct", make_ct_batch(6, 3)).unwrap();
        // 4 rows committed to table WAL before simulated crash (missed MV feed).
        db.custom_tables()
            .insert_rows("ct", make_ct_batch(9, 4))
            .unwrap();
    }

    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
    let mv_total: i64 = db
        .query("SELECT bucket, countMerge(c) FROM mv_after GROUP BY bucket")
        .unwrap()
        .rows
        .iter()
        .map(|r| r[1].as_i64().unwrap_or(0))
        .sum();
    assert_eq!(
        mv_total, 7,
        "non-POPULATE MV must reconcile only post-creation rows (3 + 4 = 7), not pre-creation rows"
    );
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn custom_table_mv_upgrade_from_pre_cursor_checkpoint_does_not_double_count() {
    let dir = temp_dir("mv_upgrade_no_double_count");
    {
        let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
        db.query(
            "CREATE TABLE ct (id UInt64, bucket UInt8, marker String, secret String) ENGINE = MergeTree ORDER BY id",
        )
        .unwrap();
        db.insert_custom_rows("ct", make_ct_batch(1, 20)).unwrap();
        db.query(
            "CREATE MATERIALIZED VIEW mv_ct ENGINE = AggregatingMergeTree ORDER BY bucket POPULATE AS \
             SELECT bucket, countState() AS c FROM ct GROUP BY bucket",
        )
        .unwrap();
        assert_mv_equals_base(&db, 20);
    }

    // Rewrite the MV state file to strip `applied_custom_seq`, simulating a pre-upgrade checkpoint.
    let state_path = dir.join("mv_states").join("mv_ct.bin");
    let raw = fs::read(&state_path).unwrap();
    assert_eq!(&raw[0..4], b"TMVS");
    let version = u32::from_le_bytes(raw[4..8].try_into().unwrap());
    let hdr_len = if version >= 2 { 28usize } else { 20usize };
    let payload_str = std::str::from_utf8(&raw[hdr_len..]).unwrap();
    let mut parsed = json::parse(payload_str).unwrap();
    if let JsonValue::Object(ref mut m) = parsed {
        m.remove("applied_custom_seq");
        m.remove("applied_custom_ranges");
    }
    let new_payload = parsed.to_canonical_string().into_bytes();
    let new_crc = trajectdb::crypto::crc32c::crc32c(&new_payload);
    let mut rebuilt = Vec::with_capacity(hdr_len + new_payload.len());
    rebuilt.extend_from_slice(&raw[..16]);
    if version >= 2 {
        rebuilt.extend_from_slice(&(new_payload.len() as u64).to_le_bytes());
    }
    rebuilt.extend_from_slice(&new_crc.to_le_bytes());
    rebuilt.extend_from_slice(&new_payload);
    fs::write(&state_path, &rebuilt).unwrap();

    // Open upgraded DB, insert 10 new rows, then restart again: pre-upgrade 20 rows must NOT be replayed.
    {
        let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
        assert_mv_equals_base(&db, 20);
        db.insert_custom_rows("ct", make_ct_batch(21, 10)).unwrap();
        assert_mv_equals_base(&db, 30);
    }
    {
        let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
        assert_mv_equals_base(&db, 30);
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn custom_table_mv_alter_table_update_does_not_inflate_across_restart() {
    for (label, engine_ddl) in [
        ("mergetree", "ENGINE = MergeTree ORDER BY id"),
        ("replacing", "ENGINE = ReplacingMergeTree ORDER BY id"),
    ] {
        let dir = temp_dir(&format!("mv_update_{label}"));
        {
            let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
            db.query(&format!(
                "CREATE TABLE ct (id UInt64, bucket UInt8, marker String, secret String) {engine_ddl}"
            ))
            .unwrap();
            db.query(
                "CREATE MATERIALIZED VIEW mv_ct ENGINE = AggregatingMergeTree ORDER BY bucket POPULATE AS \
                 SELECT bucket, countState() AS c FROM ct GROUP BY bucket",
            )
            .unwrap();
            db.insert_custom_rows("ct", make_ct_batch(1, 20)).unwrap();
            assert_mv_equals_base(&db, 20);

            // In-place UPDATE rewrites rows with fresh write_seq values; MV must not inflate on restart.
            db.query("ALTER TABLE ct UPDATE marker = 'edited' WHERE id <= 5")
                .unwrap();
        }
        {
            let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
            assert_mv_equals_base(&db, 20);

            // A subsequent crash-interrupted insert after UPDATE still reconciles accurately.
            db.custom_tables()
                .insert_rows("ct", make_ct_batch(21, 5))
                .unwrap();
        }
        {
            let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
            assert_mv_equals_base(&db, 25);
        }
        let _ = fs::remove_dir_all(&dir);
    }
}

#[test]
fn custom_table_mv_reconcile_projects_columns_and_never_bricks_open() {
    let dir = temp_dir("mv_open_avail");
    let master_key = [0x6Bu8; 32];
    {
        let mut cfg = DbConfig::new(&dir);
        cfg.key_ring = Some(KeyRing::new(1, master_key));
        let db = TrajectDb::open(cfg).unwrap();
        db.query("CREATE ENCRYPTION KEY 'k1'").unwrap();
        db.query(
            "CREATE TABLE ct (id UInt64, bucket UInt8, marker String, secret String ENCRYPTED WITH KEY 'k1') \
             ENGINE = MergeTree ORDER BY id",
        )
        .unwrap();
        db.query(
            "CREATE MATERIALIZED VIEW mv_ct ENGINE = AggregatingMergeTree ORDER BY bucket POPULATE AS \
             SELECT bucket, countState() AS c FROM ct GROUP BY bucket",
        )
        .unwrap();
        db.insert_custom_rows("ct", make_ct_batch(1, 10)).unwrap();
        // Inject an un-reconciled batch and flush, then shred 'k1' (which MV does not read).
        db.custom_tables()
            .insert_rows("ct", make_ct_batch(11, 5))
            .unwrap();
        db.custom_tables().flush_table("ct").unwrap();
        db.query("SHRED ENCRYPTION KEY 'k1'").unwrap();
    }

    // Opening WITH master key succeeds AND reconciles `bucket` via column projection even though
    // `secret`'s named key 'k1' is shredded.
    {
        let mut cfg = DbConfig::new(&dir);
        cfg.key_ring = Some(KeyRing::new(1, master_key));
        let db = TrajectDb::open(cfg).unwrap();
        let mv_total: i64 = db
            .query("SELECT bucket, countMerge(c) FROM mv_ct GROUP BY bucket")
            .unwrap()
            .rows
            .iter()
            .map(|r| r[1].as_i64().unwrap_or(0))
            .sum();
        assert_eq!(mv_total, 15);
    }

    // Even when an MV directly references a column whose key is shredded (so reconciling that MV
    // cannot decrypt the column), TrajectDb::open MUST still succeed instead of bricking startup.
    let dir2 = temp_dir("mv_open_avail_shredded_mv_col");
    {
        let mut cfg = DbConfig::new(&dir2);
        cfg.key_ring = Some(KeyRing::new(1, master_key));
        let db = TrajectDb::open(cfg).unwrap();
        db.query("CREATE ENCRYPTION KEY 'k2'").unwrap();
        db.query(
            "CREATE TABLE ct2 (id UInt64, bucket UInt8, marker String, secret String ENCRYPTED WITH KEY 'k2') \
             ENGINE = MergeTree ORDER BY id",
        )
        .unwrap();
        db.query(
            "CREATE MATERIALIZED VIEW mv_secret ENGINE = AggregatingMergeTree ORDER BY secret POPULATE AS \
             SELECT secret, countState() AS c FROM ct2 GROUP BY secret",
        )
        .unwrap();
        db.insert_custom_rows("ct2", make_ct_batch(1, 5)).unwrap();
        db.custom_tables()
            .insert_rows("ct2", make_ct_batch(6, 5))
            .unwrap();
        db.custom_tables().flush_table("ct2").unwrap();
        db.query("SHRED ENCRYPTION KEY 'k2'").unwrap();
    }
    {
        let mut cfg = DbConfig::new(&dir2);
        cfg.key_ring = Some(KeyRing::new(1, master_key));
        let db = TrajectDb::open(cfg).unwrap();
        // Base table non-shredded column remains readable and database opened cleanly.
        let cnt = db.query("SELECT count(id) FROM ct2").unwrap();
        assert_eq!(cnt.rows[0][0], JsonValue::Int(10));
    }

    let _ = fs::remove_dir_all(&dir);
    let _ = fs::remove_dir_all(&dir2);
}

// =================================================================================================
// 3. Branch-Pinned Segments Do Not Suspend Span Retention Expiry on Main
// =================================================================================================

#[test]
fn branch_pinned_expired_segments_hide_rows_on_main_and_report_pinned_retention() {
    let dir = temp_dir("branch_retention_main");
    let now = now_unix_nanos();
    let day_ns = 86_400u64 * 1_000_000_000;
    let old_ns = now.saturating_sub(400 * day_ns);
    let recent_ns = now.saturating_sub(day_ns);
    let cutoff_ns = now.saturating_sub(365 * day_ns);

    let open_db = || {
        let mut cfg = DbConfig::new(&dir);
        cfg.api_keys = vec!["admin_ret_key".into()];
        TrajectDb::open(cfg).unwrap()
    };

    let expired_seg_path: PathBuf;
    {
        let db = open_db();
        add_tenant_write_role(&db, "ta", "key_ta", "t-A");
        add_tenant_write_role(&db, "tb", "key_tb", "t-B");

        // Segment 1: expired spans (400 days old) for both tenants t-A and t-B.
        let mut old_spans = Vec::with_capacity(200);
        for i in 0..100 {
            old_spans.push(make_span("t-A", &format!("OLDA_{i}"), old_ns + i as u64));
            old_spans.push(make_span("t-B", &format!("OLDB_{i}"), old_ns + 1000 + i as u64));
        }
        db.ingest_spans(old_spans).unwrap();
        db.flush().unwrap();

        // Segment 2: recent spans (1 day old) for both tenants t-A and t-B.
        let mut new_spans = Vec::with_capacity(40);
        for i in 0..20 {
            new_spans.push(make_span("t-A", &format!("NEWA_{i}"), recent_ns + i as u64));
            new_spans.push(make_span("t-B", &format!("NEWB_{i}"), recent_ns + 1000 + i as u64));
        }
        db.ingest_spans(new_spans).unwrap();
        db.flush().unwrap();

        // Tenant role `ta` creates branch `a1` pinning segments [1, 2].
        let br_meta = db.create_branch("a1", None, "t-A", "tenant branch").unwrap();
        assert_eq!(br_meta.base_segment_ids.len(), 2);
        let expired_sid = br_meta.base_segment_ids[0];
        expired_seg_path = dir
            .join("segments")
            .join(format!("seg_{expired_sid:08}.tseg"));
        assert!(expired_seg_path.exists());

        // Set 365-day retention expiry policy.
        db.set_retention_policy(RetentionPolicy {
            policy_id: "default_retention".into(),
            warm_after_secs: Some(7 * 86_400),
            cold_after_secs: Some(30 * 86_400),
            tape_after_secs: Some(90 * 86_400),
            expire_after_secs: Some(365 * 86_400),
            keep_eval_scores_forever: true,
            rules: Vec::new(),
            created_ns: now,
        })
        .unwrap();

        // Run SQL APPLY RETENTION, OPTIMIZE TABLE spans FINAL, and VACUUM.
        let ret_sql = db.query("APPLY RETENTION").unwrap();
        let ret_extra = ret_sql.extra_json.as_ref().unwrap();
        assert_eq!(
            ret_extra.get("expired").and_then(JsonValue::as_i64),
            Some(1),
            "expected expired=1 on first APPLY RETENTION, got {ret_extra:?}"
        );
        assert_eq!(
            ret_extra
                .get("pinned_expired_segments")
                .and_then(JsonValue::as_i64),
            Some(1),
            "expected pinned_expired_segments=1, got {ret_extra:?}"
        );
        assert!(
            ret_extra
                .get("pinned_expired_bytes")
                .and_then(JsonValue::as_i64)
                .unwrap_or(0)
                > 0,
            "expected pinned_expired_bytes > 0, got {ret_extra:?}"
        );
        assert!(
            expired_seg_path.exists(),
            "pinned .tseg file must remain intact on disk while branch exists"
        );

        db.query("OPTIMIZE TABLE spans FINAL").unwrap();
        db.query("VACUUM").unwrap();

        // Main must return 0 expired rows for admin AND for every tenant role (`ta`, `tb`).
        let admin_old = db
            .query(&format!(
                "SELECT count() FROM spans WHERE start_ns < {cutoff_ns}"
            ))
            .unwrap();
        assert_eq!(admin_old.rows[0][0], JsonValue::Int(0));

        let tb_old = db
            .query_as_role(
                "SELECT count() FROM spans WHERE output_text LIKE 'OLDB%'",
                Some("tb"),
            )
            .unwrap();
        assert_eq!(tb_old.rows[0][0], JsonValue::Int(0));

        let ta_old = db
            .query_as_role(
                "SELECT count() FROM spans WHERE output_text LIKE 'OLDA%'",
                Some("ta"),
            )
            .unwrap();
        assert_eq!(ta_old.rows[0][0], JsonValue::Int(0));

        // Recent spans remain queryable for every tenant.
        let tb_new = db
            .query_as_role("SELECT count() FROM spans", Some("tb"))
            .unwrap();
        assert_eq!(tb_new.rows[0][0], JsonValue::Int(20));
        let ta_new = db
            .query_as_role("SELECT count() FROM spans", Some("ta"))
            .unwrap();
        assert_eq!(ta_new.rows[0][0], JsonValue::Int(20));
    }

    // Restart and re-verify via REST `POST /api/v1/admin/retention` and SQL queries.
    {
        let db = open_db();
        let rest_resp = handle_request(
            &db,
            &http_req("POST", "/api/v1/admin/retention", "admin_ret_key", Vec::new()),
        );
        assert_eq!(rest_resp.status, 200);
        let rest_json = json::parse(std::str::from_utf8(&rest_resp.body).unwrap()).unwrap();
        assert_eq!(
            rest_json
                .get("pinned_expired_segments")
                .and_then(JsonValue::as_i64),
            Some(1),
            "REST retention must report pinned_expired_segments=1 after restart: {rest_json:?}"
        );
        assert!(
            rest_json
                .get("pinned_expired_bytes")
                .and_then(JsonValue::as_i64)
                .unwrap_or(0)
                > 0
        );

        let admin_old = db
            .query(&format!(
                "SELECT count() FROM spans WHERE start_ns < {cutoff_ns}"
            ))
            .unwrap();
        assert_eq!(admin_old.rows[0][0], JsonValue::Int(0));
        let tb_old = db
            .query_as_role(
                "SELECT count() FROM spans WHERE output_text LIKE 'OLDB%'",
                Some("tb"),
            )
            .unwrap();
        assert_eq!(tb_old.rows[0][0], JsonValue::Int(0));

        // Drop the tenant branch and re-run APPLY RETENTION -> pinned segment is now unlinked.
        db.drop_branch("a1", "t-A").unwrap();
        let after_drop = db.apply_retention(None, None, Some(now)).unwrap();
        assert_eq!(
            after_drop
                .get("pinned_expired_segments")
                .and_then(JsonValue::as_i64),
            Some(0)
        );
        assert_eq!(
            after_drop
                .get("pinned_expired_bytes")
                .and_then(JsonValue::as_i64),
            Some(0)
        );
        assert!(
            !expired_seg_path.exists(),
            "expired segment must be unlinked once the last pinning branch is dropped"
        );
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn branch_pinned_retention_respects_apply_level_gate() {
    let dir = temp_dir("branch_retention_apply_level");
    let now = now_unix_nanos();
    let day_ns = 86_400u64 * 1_000_000_000;
    let old_ns = now.saturating_sub(400 * day_ns);
    let cutoff_ns = now.saturating_sub(365 * day_ns);

    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
    db.ingest_spans(vec![make_span("t-A", "OLDA", old_ns)]).unwrap();
    db.flush().unwrap();
    db.create_branch("pin1", None, "t-A", "pin").unwrap();
    db.set_retention_policy(RetentionPolicy {
        policy_id: "default_retention".into(),
        warm_after_secs: Some(7 * 86_400),
        cold_after_secs: Some(30 * 86_400),
        tape_after_secs: Some(90 * 86_400),
        expire_after_secs: Some(365 * 86_400),
        keep_eval_scores_forever: true,
        rules: Vec::new(),
        created_ns: now,
    })
    .unwrap();

    // Level-1 replicated apply preserves pre-level-2 skip of pinned expired segments.
    {
        let _lvl1 = ApplyLevelScope::enter(1);
        let r1 = db.apply_retention(None, None, Some(now)).unwrap();
        assert_eq!(r1.get("expired").and_then(JsonValue::as_i64), Some(0));
        let cnt = db
            .query(&format!("SELECT count() FROM spans WHERE start_ns < {cutoff_ns}"))
            .unwrap();
        assert_eq!(cnt.rows[0][0], JsonValue::Int(1));
    }

    // Level-2 replicated apply activates pinned-segment soft-deletion on main.
    {
        let _lvl2 = ApplyLevelScope::enter(2);
        let r2 = db.apply_retention(None, None, Some(now)).unwrap();
        assert_eq!(r2.get("expired").and_then(JsonValue::as_i64), Some(1));
        assert_eq!(
            r2.get("pinned_expired_segments").and_then(JsonValue::as_i64),
            Some(1)
        );
        let cnt = db
            .query(&format!("SELECT count() FROM spans WHERE start_ns < {cutoff_ns}"))
            .unwrap();
        assert_eq!(cnt.rows[0][0], JsonValue::Int(0));
    }

    drop(db);
    let _ = fs::remove_dir_all(&dir);
}
