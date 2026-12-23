//! `ReplacingMergeTree(ver, is_deleted)` delete rows under `OPTIMIZE TABLE ... FINAL` and
//! `VACUUM TABLE`, which keep the winning delete row of each key as ClickHouse merges do, and
//! under `OPTIMIZE TABLE ... FINAL CLEANUP`, which drops it and needs the table setting
//! `allow_experimental_replacing_merge_with_cleanup = 1`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};

static COUNTER: AtomicU64 = AtomicU64::new(1);

struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(prefix: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("trajectdb_delete_rows_{prefix}_{pid}_{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn final_ids(db: &TrajectDb, table: &str) -> Vec<i64> {
    db.query(&format!("SELECT id FROM {table} FINAL ORDER BY id"))
        .unwrap()
        .rows
        .iter()
        .map(|r| r[0].as_i64().unwrap())
        .collect()
}

fn stored_rows(db: &TrajectDb, table: &str) -> usize {
    db.custom_tables().scan_rows(table, false).unwrap().len()
}

/// Key 1 is live at version 9, then deleted at version 10; key 2 is live.
fn create_cdc_table(db: &TrajectDb, table: &str, cleanup_setting: bool) {
    let settings = if cleanup_setting {
        " SETTINGS allow_experimental_replacing_merge_with_cleanup = 1"
    } else {
        ""
    };
    db.query(&format!(
        "CREATE TABLE {table} (id Int64, ver UInt64, is_deleted UInt8) \
         ENGINE = ReplacingMergeTree(ver, is_deleted) ORDER BY id{settings}"
    ))
    .unwrap();
    db.query(&format!("INSERT INTO {table} VALUES (1, 9, 0), (2, 1, 0)")).unwrap();
    db.query(&format!("INSERT INTO {table} VALUES (1, 10, 1)")).unwrap();
}

/// A CDC stream can deliver an older version of a row after its delete. Explicit compaction
/// keeps the delete row, so that late row stays hidden under FINAL, as in ClickHouse.
#[test]
fn optimize_final_and_vacuum_keep_delete_rows_so_late_lower_versions_stay_deleted() {
    for stmt in ["OPTIMIZE TABLE cdc FINAL", "VACUUM TABLE cdc"] {
        let g = DirGuard(temp_dir("keep"));
        let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();
        create_cdc_table(&db, "cdc", false);
        assert_eq!(final_ids(&db, "cdc"), vec![2], "{stmt}");

        db.query(stmt).unwrap();
        assert_eq!(stored_rows(&db, "cdc"), 2, "{stmt}: the delete row of key 1 is kept");
        assert_eq!(final_ids(&db, "cdc"), vec![2], "{stmt}");

        // The late lower-version row of the deleted key.
        db.query("INSERT INTO cdc VALUES (1, 9, 0)").unwrap();
        assert_eq!(final_ids(&db, "cdc"), vec![2], "{stmt}: key 1 must stay deleted");
        db.query(stmt).unwrap();
        assert_eq!(final_ids(&db, "cdc"), vec![2], "{stmt}: key 1 must stay deleted");
        drop(db);

        let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();
        assert_eq!(final_ids(&db, "cdc"), vec![2], "{stmt}: after a restart");
    }
}

/// The statement result reports what the compaction did with delete rows.
#[test]
fn optimize_reports_kept_and_purged_delete_rows() {
    let g = DirGuard(temp_dir("report"));
    let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();
    create_cdc_table(&db, "cdc", true);
    let res = db.query("OPTIMIZE TABLE cdc FINAL").unwrap();
    let extra = res.extra_json.expect("OPTIMIZE reports its counts");
    assert_eq!(extra.get("delete_rows_kept"), Some(&JsonValue::Int(1)));
    assert_eq!(extra.get("delete_rows_purged"), Some(&JsonValue::Int(0)));
    assert_eq!(extra.get("versions_collapsed"), Some(&JsonValue::Int(1)));

    let res = db.query("OPTIMIZE TABLE cdc FINAL CLEANUP").unwrap();
    let extra = res.extra_json.expect("OPTIMIZE reports its counts");
    assert_eq!(extra.get("delete_rows_kept"), Some(&JsonValue::Int(0)));
    assert_eq!(extra.get("delete_rows_purged"), Some(&JsonValue::Int(1)));
}

/// `VACUUM TABLE`, `VACUUM` and `SYSTEM COMPACT` report the same counts as `OPTIMIZE`: for one
/// table directly, for every custom table under `custom_tables`, keyed by table name.
#[test]
fn vacuum_and_system_compact_report_delete_row_counts() {
    let per_table = |extra: &JsonValue| -> JsonValue {
        extra
            .get("custom_tables")
            .and_then(|t| t.get("cdc"))
            .cloned()
            .expect("counts for table cdc")
    };
    for stmt in ["VACUUM TABLE cdc", "SYSTEM COMPACT cdc", "VACUUM", "SYSTEM COMPACT"] {
        let g = DirGuard(temp_dir("vacuum_report"));
        let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();
        create_cdc_table(&db, "cdc", false);
        let res = db.query(stmt).unwrap();
        let extra = res.extra_json.unwrap_or_else(|| panic!("{stmt} reports its counts"));
        let counts = if stmt.ends_with("cdc") { extra } else { per_table(&extra) };
        assert_eq!(counts.get("delete_rows_kept"), Some(&JsonValue::Int(1)), "{stmt}");
        assert_eq!(counts.get("delete_rows_purged"), Some(&JsonValue::Int(0)), "{stmt}");
        assert_eq!(counts.get("versions_collapsed"), Some(&JsonValue::Int(1)), "{stmt}");
        assert_eq!(counts.get("rows_after"), Some(&JsonValue::Int(2)), "{stmt}");
    }
}

/// `FINAL CLEANUP` drops delete rows. As in ClickHouse it needs the table setting, `FINAL`, and
/// a `ReplacingMergeTree` with a delete column; after it, a late lower-version row of a deleted
/// key is visible again, which is the documented limit of `CLEANUP`.
#[test]
fn optimize_final_cleanup_needs_the_setting_and_drops_delete_rows() {
    let g = DirGuard(temp_dir("cleanup"));
    let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();
    create_cdc_table(&db, "no_setting", false);
    let err = db
        .query("OPTIMIZE TABLE no_setting FINAL CLEANUP")
        .expect_err("CLEANUP without the table setting must be refused")
        .to_string();
    assert!(err.contains("allow_experimental_replacing_merge_with_cleanup"), "{err}");
    assert_eq!(stored_rows(&db, "no_setting"), 3, "a refused CLEANUP must not compact");

    db.query("CREATE TABLE plain (id Int64) ENGINE = MergeTree ORDER BY id SETTINGS allow_experimental_replacing_merge_with_cleanup = 1")
        .unwrap();
    let err = db
        .query("OPTIMIZE TABLE plain FINAL CLEANUP")
        .expect_err("CLEANUP on MergeTree must be refused")
        .to_string();
    assert!(err.contains("only for ReplacingMergeTree"), "{err}");

    // As in ClickHouse, the other merge engines refuse CLEANUP too, even with the setting and an
    // `is_deleted` column.
    for (table, ddl) in [
        (
            "summing",
            "CREATE TABLE summing (id Int64, amount Int64, is_deleted UInt8) \
             ENGINE = SummingMergeTree(amount) ORDER BY id",
        ),
        (
            "aggregating",
            "CREATE TABLE aggregating (id Int64, c AggregateFunction(count), is_deleted UInt8) \
             ENGINE = AggregatingMergeTree() ORDER BY id",
        ),
    ] {
        db.query(&format!("{ddl} SETTINGS allow_experimental_replacing_merge_with_cleanup = 1"))
            .unwrap_or_else(|e| panic!("{table}: {e}"));
        let err = db
            .query(&format!("OPTIMIZE TABLE {table} FINAL CLEANUP"))
            .expect_err("CLEANUP on a non-ReplacingMergeTree engine must be refused")
            .to_string();
        assert!(err.contains("only for ReplacingMergeTree"), "{table}: {err}");
    }

    create_cdc_table(&db, "cdc", true);
    let err = db
        .query("OPTIMIZE TABLE cdc CLEANUP")
        .expect_err("CLEANUP without FINAL must be refused")
        .to_string();
    assert!(err.contains("requires FINAL"), "{err}");

    db.query("OPTIMIZE TABLE cdc FINAL CLEANUP").unwrap();
    assert_eq!(stored_rows(&db, "cdc"), 1, "CLEANUP drops the delete row of key 1");
    assert_eq!(final_ids(&db, "cdc"), vec![2]);
    db.query("INSERT INTO cdc VALUES (1, 9, 0)").unwrap();
    assert_eq!(final_ids(&db, "cdc"), vec![1, 2], "the documented limit of CLEANUP");
}

/// `(uid, ver, is_deleted)` rows of `sql`.
fn uid_rows(db: &TrajectDb, sql: &str) -> Vec<(String, i64, i64)> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("`{sql}`: {e}"))
        .rows
        .iter()
        .map(|r| {
            (
                r[0].as_str().unwrap_or_default().to_string(),
                r[1].as_i64().unwrap_or(-1),
                r[2].as_i64().unwrap_or(-1),
            )
        })
        .collect()
}

/// `(uid, ver, is_deleted)` of every row stored in `table`, sorted, read through the storage API
/// without version resolution. SQL reads of a `ReplacingMergeTree` resolve versions with or
/// without `FINAL`, so they never show the delete rows a compaction keeps.
fn stored_uid_rows(db: &TrajectDb, table: &str) -> Vec<(String, i64, i64)> {
    let int = |v: Option<&JsonValue>| match v {
        Some(JsonValue::Bool(b)) => i64::from(*b),
        Some(v) => v.as_i64().unwrap_or(-1),
        None => -1,
    };
    let mut rows: Vec<(String, i64, i64)> = db
        .custom_tables()
        .scan_rows(table, false)
        .unwrap_or_else(|e| panic!("scan {table}: {e}"))
        .iter()
        .map(|r| {
            (
                r.get("uid").and_then(JsonValue::as_str).unwrap_or_default().to_string(),
                int(r.get("ver")),
                int(r.get("is_deleted")),
            )
        })
        .collect();
    rows.sort();
    rows
}

/// Default `ReplacingMergeTree(ver, is_deleted)` semantics, as ClickHouse documents them, on keys
/// with several live and delete versions inserted out of order: `FINAL` returns each key's
/// highest version unless it is a delete row; `OPTIMIZE ... FINAL` keeps that delete row, so a
/// later lower version stays hidden; `FINAL CLEANUP` needs the table setting and then drops it.
/// The ClickHouse table setting `clean_deleted_rows` is not implemented and is not covered.
///
/// The inserted rows are shaped like those of ClickHouse's stateless test
/// `02490_replacing_merge_tree_is_deleted_column`, but this is not a port of that test: the
/// expected rows here are derived from the documented rules above, not copied from its
/// `.reference` file. Its `SELECT` results without `FINAL`
/// cannot match by design, because SQL reads of a `ReplacingMergeTree` here always resolve
/// versions (the `SELECT without FINAL` assertion below).
#[test]
fn replacing_merge_tree_delete_rows_match_clickhouse_defaults() {
    let g = DirGuard(temp_dir("ch_defaults"));
    let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();
    for (table, settings) in [
        ("rmt_default", ""),
        ("rmt_cleanup", " SETTINGS allow_experimental_replacing_merge_with_cleanup = 1"),
    ] {
        db.query(&format!(
            "CREATE TABLE {table} (uid String, ver UInt32, is_deleted UInt8) \
             ENGINE = ReplacingMergeTree(ver, is_deleted) ORDER BY uid{settings}"
        ))
        .unwrap();
        db.query(&format!(
            "INSERT INTO {table} VALUES ('d1', 1, 0), ('d2', 1, 0), ('d6', 1, 0), ('d4', 1, 0), \
             ('d6', 2, 1), ('d3', 1, 0), ('d1', 2, 1), ('d5', 1, 0), ('d4', 2, 1), ('d1', 3, 0), \
             ('d1', 4, 1), ('d4', 3, 0), ('d1', 5, 0)"
        ))
        .unwrap();
    }
    let live: Vec<(String, i64, i64)> = vec![
        ("d1".to_string(), 5, 0),
        ("d2".to_string(), 1, 0),
        ("d3".to_string(), 1, 0),
        ("d4".to_string(), 3, 0),
        ("d5".to_string(), 1, 0),
    ];
    let final_sql = |t: &str| format!("SELECT uid, ver, is_deleted FROM {t} FINAL ORDER BY uid");
    let raw_sql = |t: &str| format!("SELECT uid, ver, is_deleted FROM {t} ORDER BY uid, ver");

    for table in ["rmt_default", "rmt_cleanup"] {
        assert_eq!(uid_rows(&db, &final_sql(table)), live, "{table}: FINAL before compaction");
    }

    // OPTIMIZE ... FINAL keeps one row per key, including the delete row of d6.
    db.query("OPTIMIZE TABLE rmt_default FINAL").unwrap();
    let mut with_delete = live.clone();
    with_delete.push(("d6".to_string(), 2, 1));
    assert_eq!(stored_uid_rows(&db, "rmt_default"), with_delete, "the delete row of d6 is stored");
    assert_eq!(uid_rows(&db, &final_sql("rmt_default")), live);
    // SQL reads resolve versions without FINAL too, so the kept delete row is never returned.
    assert_eq!(uid_rows(&db, &raw_sql("rmt_default")), live, "SELECT without FINAL");
    // A late lower version of d6 stays hidden.
    db.query("INSERT INTO rmt_default VALUES ('d6', 1, 0)").unwrap();
    assert_eq!(uid_rows(&db, &final_sql("rmt_default")), live);

    // CLEANUP without the table setting is refused and changes nothing.
    let err = db
        .query("OPTIMIZE TABLE rmt_default FINAL CLEANUP")
        .expect_err("CLEANUP without the table setting must be refused")
        .to_string();
    assert!(err.contains("allow_experimental_replacing_merge_with_cleanup"), "{err}");
    assert_eq!(uid_rows(&db, &final_sql("rmt_default")), live);

    // With the setting, CLEANUP leaves only the live rows; a late lower version of the deleted
    // key is then visible again, the limit ClickHouse documents for CLEANUP.
    db.query("OPTIMIZE TABLE rmt_cleanup FINAL CLEANUP").unwrap();
    assert_eq!(stored_uid_rows(&db, "rmt_cleanup"), live, "CLEANUP stores only the live rows");
    assert_eq!(uid_rows(&db, &final_sql("rmt_cleanup")), live);
    db.query("INSERT INTO rmt_cleanup VALUES ('d6', 1, 0)").unwrap();
    let mut revived = live.clone();
    revived.push(("d6".to_string(), 1, 0));
    assert_eq!(uid_rows(&db, &final_sql("rmt_cleanup")), revived);
}
