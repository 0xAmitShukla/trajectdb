//! Permanent CI Regression Suite for SQLancer Correctness, SQL Completeness,
//! TLP + CTIX1 V3 Indexed-vs-Unindexed Differential Parity, and ClickBench DDL + Q0–Q42.
//!
//! Locks in:
//! 1. All 9 SQLancer P0 correctness regressions (`test_sqlancer_p0_1_through_p0_9`):
//!    - P0-1: Positional projections preserving duplicate aliases & repeated expressions
//!    - P0-2: Query cache invalidation across INSERT/UPDATE/DELETE/ALTER/TRUNCATE/DROP/CREATE
//!    - P0-3: Unaliased table & CTE qualification + mixed aliased/unaliased & self joins
//!    - P0-4: Correlated EXISTS, NOT EXISTS, and ScalarSubquery (incl. NULL / empty 3VL)
//!    - P0-5: UNION, UNION ALL, INTERSECT, EXCEPT with top-level ORDER BY / LIMIT / OFFSET
//!    - P0-6: IEEE-754 `-0.0` normalization in equality, GROUP BY, IN, and ORDER BY stability
//!    - P0-7: Exact `i128` `SUM(Int64)` beyond `2^53` across global, grouped, and window SUM
//!    - P0-8: Custom-table 32-hex string case preservation (NOT case-folded like OTel `trace_id`)
//!    - P0-9: Window functions (`LAST_VALUE` default RANGE peer-group frame, explicit ROWS/RANGE
//!      frames, `FIRST_VALUE`, `LAG`, `LEAD`, `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE(n)`,
//!      and aggregate expressions inside `OVER (ORDER BY SUM(v) DESC)`)
//! 2. All 10 SQLancer P1 SQL completeness regressions (`test_sqlancer_p1_sql_completeness`):
//!    - `DELETE FROM <custom_table> WHERE ...` + post-delete compaction & `CHECK TABLE`
//!    - Simple `CASE x WHEN ...` (including `CASE NULL WHEN NULL` 3VL -> ELSE)
//!    - `ORDER BY col ASC/DESC NULLS FIRST/LAST` (full & Top-K)
//!    - `SUM(DISTINCT x)` & `AVG(DISTINCT x)` (global + grouped)
//!    - `JOIN ... USING (id)` (INNER & LEFT)
//!    - `IS DISTINCT FROM` & `IS NOT DISTINCT FROM`
//!    - `POSITION(sub IN str)` (NULL propagation, empty needle, missing, 1-based match)
//!    - `SUBSTR(str, start, len)` with negative & zero start indices
//!    - `EXTRACT(YEAR/MONTH/DAY/HOUR/MINUTE/SECOND FROM ts)` on Unix sec, Unix ns, and ISO strings
//!    - `REGEXP_REPLACE` `\1` backreferences, `STRLEN`/`LENGTH` vs `CHAR_LENGTH` on Cyrillic/UTF-8,
//!      and `DATE_TRUNC('minute', ts)` across Unix sec/ns and ISO strings
//! 3. Deterministic SQLancer TLP + Join TLP + CTIX1 V3 differential parity
//!    (`test_sqlancer_tlp_and_ctix1_v3_parity`):
//!    - 40 TLP 3VL predicates over NULLs, negatives, empty strings, UTF-8, and `> 2^53` Int64s
//!    - INNER & LEFT JOIN TLP partitioning invariants
//!    - `logs_idx` (`INDEX body_idx Body TYPE text` compacted to `.ctseg` + `.ctidx` V3) vs
//!      `logs_plain` bit-exact parity across 23 term/AND/OR/phrase/proximity/NOT/BM25/facet queries
//! 4. ClickBench verbatim DDL & representative `Q0–Q42` multi-segment end-to-end verification
//!    (`test_clickbench_ddl_and_queries_end_to_end`).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use trajectdb::codec::json::JsonValue;
use trajectdb::storage::custom_tables::CustomColType;
use trajectdb::{DbConfig, TrajectDb};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "trajectdb_v114_reg_{tag}_{}_{nanos}_{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn open_db(tag: &str, enable_query_cache: bool) -> (TrajectDb, TempDirGuard) {
    let guard = TempDirGuard::new(tag);
    let mut cfg = DbConfig::new(guard.path());
    cfg.enable_query_cache = enable_query_cache;
    let db = TrajectDb::open(cfg).expect("open TrajectDb");
    (db, guard)
}

fn query_i64(db: &TrajectDb, sql: &str) -> i64 {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("SQL failed: `{sql}`: {e}"));
    assert_eq!(
        res.rows.len(),
        1,
        "expected 1 row from `{sql}`, got {:?}",
        res.rows
    );
    match &res.rows[0][0] {
        JsonValue::Int(v) => *v,
        other => panic!("expected Int from `{sql}`, got {other:?}"),
    }
}

fn assert_f64_close(actual: &JsonValue, expected: f64, eps: f64, ctx: &str) {
    let got = actual
        .as_f64()
        .unwrap_or_else(|| panic!("{ctx}: expected numeric JsonValue, got {actual:?}"));
    assert!(
        (got - expected).abs() <= eps,
        "{ctx}: expected {expected} (+/- {eps}), got {got}"
    );
}

// =============================================================================
// 1. All 9 SQLancer P0 Correctness Bug Regressions
// =============================================================================

#[test]
fn test_sqlancer_p0_1_through_p0_9() {
    let (db, _tmp) = open_db("sqlancer_p0", true);

    // -------------------------------------------------------------------------
    // P0-1: Duplicate projection aliases & repeated expressions
    // -------------------------------------------------------------------------
    db.query(
        "CREATE TABLE p01 ( \
            id Int64, a Int64, x Int64, y Int64, v Int64, ClientIP Int64 \
         ) ENGINE = MergeTree ORDER BY id",
    )
    .unwrap();
    db.query(
        "INSERT INTO p01 VALUES \
            (1, 10, 100, 200, 5, 500), \
            (2, 20, 300, 400, 7, 500), \
            (3, 30, 500, 600, 8, 600)",
    )
    .unwrap();

    let r_rep = db.query("SELECT a, a FROM p01 ORDER BY id").unwrap();
    assert_eq!(r_rep.columns.len(), 2);
    assert_eq!(
        r_rep.rows,
        vec![
            vec![JsonValue::Int(10), JsonValue::Int(10)],
            vec![JsonValue::Int(20), JsonValue::Int(20)],
            vec![JsonValue::Int(30), JsonValue::Int(30)],
        ]
    );

    let r_dup = db
        .query("SELECT x AS dup, y AS dup FROM p01 ORDER BY id")
        .unwrap();
    assert_eq!(r_dup.columns, vec!["dup", "dup"]);
    assert_eq!(
        r_dup.rows,
        vec![
            vec![JsonValue::Int(100), JsonValue::Int(200)],
            vec![JsonValue::Int(300), JsonValue::Int(400)],
            vec![JsonValue::Int(500), JsonValue::Int(600)],
        ]
    );

    let r_sum_rep = db.query("SELECT SUM(v), SUM(v) FROM p01").unwrap();
    assert_eq!(
        r_sum_rep.rows,
        vec![vec![JsonValue::Int(20), JsonValue::Int(20)]]
    );

    let r_ip_bijection = db
        .query(
            "SELECT ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, COUNT(*) AS c \
             FROM p01 \
             GROUP BY ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3 \
             ORDER BY c DESC, ClientIP ASC",
        )
        .unwrap();
    assert_eq!(
        r_ip_bijection.rows,
        vec![
            vec![
                JsonValue::Int(500),
                JsonValue::Int(499),
                JsonValue::Int(498),
                JsonValue::Int(497),
                JsonValue::Int(2),
            ],
            vec![
                JsonValue::Int(600),
                JsonValue::Int(599),
                JsonValue::Int(598),
                JsonValue::Int(597),
                JsonValue::Int(1),
            ],
        ]
    );

    let r_anon = db
        .query("SELECT 1 + 2, 3 + 4, ABS(-42), ABS(NULL)")
        .unwrap();
    assert_eq!(
        r_anon.rows,
        vec![vec![
            JsonValue::Int(3),
            JsonValue::Int(7),
            JsonValue::Int(42),
            JsonValue::Null,
        ]]
    );

    // -------------------------------------------------------------------------
    // P0-2: Query cache invalidation across ALL mutations & DDL
    // -------------------------------------------------------------------------
    db.query("CREATE TABLE c_mut (id Int64, v Int64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query("INSERT INTO c_mut VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();

    let probe_cnt = "SELECT COUNT(*) FROM c_mut";
    let probe_sum = "SELECT SUM(v) FROM c_mut";
    let probe_row2 = "SELECT v FROM c_mut WHERE id = 2";

    // Prime & hit cache
    for _ in 0..2 {
        assert_eq!(
            db.query(probe_cnt).unwrap().rows,
            vec![vec![JsonValue::Int(3)]]
        );
        assert_eq!(
            db.query(probe_sum).unwrap().rows,
            vec![vec![JsonValue::Int(60)]]
        );
        assert_eq!(
            db.query(probe_row2).unwrap().rows,
            vec![vec![JsonValue::Int(20)]]
        );
    }

    // INSERT invalidates cache
    db.query("INSERT INTO c_mut VALUES (4, 40)").unwrap();
    assert_eq!(
        db.query(probe_cnt).unwrap().rows,
        vec![vec![JsonValue::Int(4)]]
    );
    assert_eq!(
        db.query(probe_sum).unwrap().rows,
        vec![vec![JsonValue::Int(100)]]
    );

    // UPDATE invalidates cache
    db.query("UPDATE c_mut SET v = 99 WHERE id = 2").unwrap();
    assert_eq!(
        db.query(probe_row2).unwrap().rows,
        vec![vec![JsonValue::Int(99)]]
    );
    assert_eq!(
        db.query(probe_sum).unwrap().rows,
        vec![vec![JsonValue::Int(179)]]
    );

    // ALTER TABLE UPDATE invalidates cache
    db.query("ALTER TABLE c_mut UPDATE v = 100 WHERE id = 2")
        .unwrap();
    assert_eq!(
        db.query(probe_row2).unwrap().rows,
        vec![vec![JsonValue::Int(100)]]
    );
    assert_eq!(
        db.query(probe_sum).unwrap().rows,
        vec![vec![JsonValue::Int(180)]]
    );

    // DELETE invalidates cache
    db.query("DELETE FROM c_mut WHERE id = 4").unwrap();
    assert_eq!(
        db.query(probe_cnt).unwrap().rows,
        vec![vec![JsonValue::Int(3)]]
    );
    assert_eq!(
        db.query(probe_sum).unwrap().rows,
        vec![vec![JsonValue::Int(140)]]
    );

    // ALTER TABLE ADD COLUMN & ALTER TABLE DELETE invalidate cache
    let probe_all = "SELECT id, v FROM c_mut ORDER BY id";
    assert_eq!(db.query(probe_all).unwrap().rows.len(), 3);
    db.query("ALTER TABLE c_mut ADD COLUMN tag String DEFAULT 'init'")
        .unwrap();
    assert_eq!(
        db.query("SELECT id, tag FROM c_mut WHERE id = 1")
            .unwrap()
            .rows,
        vec![vec![JsonValue::Int(1), JsonValue::String("init".into())]]
    );
    db.query("ALTER TABLE c_mut DELETE WHERE id = 3").unwrap();
    assert_eq!(
        db.query(probe_cnt).unwrap().rows,
        vec![vec![JsonValue::Int(2)]]
    );
    assert_eq!(
        db.query(probe_sum).unwrap().rows,
        vec![vec![JsonValue::Int(110)]]
    );
    assert_eq!(db.query(probe_all).unwrap().rows.len(), 2);

    // TRUNCATE TABLE invalidates cache
    db.query("TRUNCATE TABLE c_mut").unwrap();
    assert_eq!(
        db.query(probe_cnt).unwrap().rows,
        vec![vec![JsonValue::Int(0)]]
    );
    assert_eq!(
        db.query(probe_sum).unwrap().rows,
        vec![vec![JsonValue::Null]]
    );

    // DROP TABLE invalidates cache (must error, not serve stale cached 0!)
    db.query("DROP TABLE c_mut").unwrap();
    assert!(
        db.query(probe_cnt).is_err(),
        "SELECT after DROP TABLE must not serve stale cached result"
    );

    // CREATE TABLE + INSERT invalidates cache
    db.query("CREATE TABLE c_mut (id Int64, v Int64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    assert_eq!(
        db.query(probe_cnt).unwrap().rows,
        vec![vec![JsonValue::Int(0)]]
    );
    db.query("INSERT INTO c_mut VALUES (10, 500)").unwrap();
    assert_eq!(
        db.query(probe_cnt).unwrap().rows,
        vec![vec![JsonValue::Int(1)]]
    );
    assert_eq!(
        db.query(probe_sum).unwrap().rows,
        vec![vec![JsonValue::Int(500)]]
    );

    // -------------------------------------------------------------------------
    // P0-3: Unaliased table & CTE qualification + aliased/unaliased joins
    // -------------------------------------------------------------------------
    db.query(
        "CREATE TABLE tbl_q (id Int64, k Int64, a String, v Int64) ENGINE = MergeTree ORDER BY id",
    )
    .unwrap();
    db.query("CREATE TABLE tbl_r (id Int64, k Int64, label String) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query(
        "INSERT INTO tbl_q VALUES (1, 10, 'alpha', 5), (2, 10, 'beta', -3), (3, 20, 'gamma', 8)",
    )
    .unwrap();
    db.query("INSERT INTO tbl_r VALUES (100, 10, 'match10'), (200, 30, 'match30')")
        .unwrap();

    let r_unaliased = db
        .query("SELECT tbl_q.a FROM tbl_q WHERE tbl_q.v > 0 ORDER BY tbl_q.id")
        .unwrap();
    assert_eq!(
        r_unaliased.rows,
        vec![
            vec![JsonValue::String("alpha".into())],
            vec![JsonValue::String("gamma".into())],
        ]
    );

    let r_cte = db
        .query(
            "WITH c AS (SELECT id, v FROM tbl_q) \
             SELECT c.id, c.v FROM c WHERE c.v > 0 ORDER BY c.id",
        )
        .unwrap();
    assert_eq!(
        r_cte.rows,
        vec![
            vec![JsonValue::Int(1), JsonValue::Int(5)],
            vec![JsonValue::Int(3), JsonValue::Int(8)],
        ]
    );

    let r_join_unaliased = db
        .query(
            "SELECT tbl_q.id, tbl_r.id, tbl_r.label \
             FROM tbl_q INNER JOIN tbl_r ON tbl_q.k = tbl_r.k \
             ORDER BY tbl_q.id",
        )
        .unwrap();
    assert_eq!(
        r_join_unaliased.rows,
        vec![
            vec![
                JsonValue::Int(1),
                JsonValue::Int(100),
                JsonValue::String("match10".into()),
            ],
            vec![
                JsonValue::Int(2),
                JsonValue::Int(100),
                JsonValue::String("match10".into()),
            ],
        ]
    );

    let r_join_mixed = db
        .query(
            "SELECT tbl_q.id, r.id \
             FROM tbl_q INNER JOIN tbl_r AS r ON tbl_q.k = r.k \
             ORDER BY tbl_q.id",
        )
        .unwrap();
    assert_eq!(
        r_join_mixed.rows,
        vec![
            vec![JsonValue::Int(1), JsonValue::Int(100)],
            vec![JsonValue::Int(2), JsonValue::Int(100)],
        ]
    );

    let r_self_aliased = db
        .query(
            "SELECT a.id, b.id \
             FROM tbl_q AS a INNER JOIN tbl_q AS b ON a.k = b.k \
             WHERE a.id < b.id ORDER BY a.id, b.id",
        )
        .unwrap();
    assert_eq!(
        r_self_aliased.rows,
        vec![vec![JsonValue::Int(1), JsonValue::Int(2)]]
    );

    let r_self_mixed = db
        .query(
            "SELECT tbl_q.id, b.id \
             FROM tbl_q INNER JOIN tbl_q AS b ON tbl_q.k = b.k \
             WHERE tbl_q.id < b.id ORDER BY tbl_q.id, b.id",
        )
        .unwrap();
    assert_eq!(
        r_self_mixed.rows,
        vec![vec![JsonValue::Int(1), JsonValue::Int(2)]]
    );

    // -------------------------------------------------------------------------
    // P0-4: Correlated EXISTS, NOT EXISTS, and ScalarSubquery (incl. 3VL NULL)
    // -------------------------------------------------------------------------
    db.query("CREATE TABLE t1 (rid Int64, id Nullable(Int64)) ENGINE = MergeTree ORDER BY rid")
        .unwrap();
    db.query(
        "CREATE TABLE t2 (rid Int64, k Nullable(Int64), v Nullable(Int64)) ENGINE = MergeTree ORDER BY rid",
    )
    .unwrap();
    db.query("INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30), (4, NULL)")
        .unwrap();
    db.query("INSERT INTO t2 VALUES (1, 10, 5), (2, 10, 15), (3, 20, NULL), (4, NULL, 99)")
        .unwrap();

    let r_exists = db
        .query(
            "SELECT id FROM t1 \
             WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.k = t1.id) \
             ORDER BY id",
        )
        .unwrap();
    assert_eq!(
        r_exists.rows,
        vec![vec![JsonValue::Int(10)], vec![JsonValue::Int(20)]]
    );

    let r_not_exists = db
        .query(
            "SELECT rid, id FROM t1 \
             WHERE NOT EXISTS (SELECT 1 FROM t2 WHERE t2.k = t1.id) \
             ORDER BY rid",
        )
        .unwrap();
    assert_eq!(
        r_not_exists.rows,
        vec![
            vec![JsonValue::Int(3), JsonValue::Int(30)],
            vec![JsonValue::Int(4), JsonValue::Null],
        ]
    );

    let r_scalar_corr = db
        .query(
            "SELECT rid, id, (SELECT MAX(v) FROM t2 WHERE t2.k = t1.id) AS max_v \
             FROM t1 ORDER BY rid",
        )
        .unwrap();
    assert_eq!(
        r_scalar_corr.rows,
        vec![
            vec![JsonValue::Int(1), JsonValue::Int(10), JsonValue::Int(15)],
            vec![JsonValue::Int(2), JsonValue::Int(20), JsonValue::Null],
            vec![JsonValue::Int(3), JsonValue::Int(30), JsonValue::Null],
            vec![JsonValue::Int(4), JsonValue::Null, JsonValue::Null],
        ]
    );

    assert_eq!(
        db.query("SELECT (SELECT v FROM t2 WHERE k = 999)")
            .unwrap()
            .rows,
        vec![vec![JsonValue::Null]]
    );
    assert_eq!(
        db.query("SELECT (SELECT v FROM t2 WHERE rid = 2)")
            .unwrap()
            .rows,
        vec![vec![JsonValue::Int(15)]]
    );
    assert!(
        db.query("SELECT (SELECT v FROM t2)").is_err(),
        "scalar subquery yielding >1 row must error"
    );

    // -------------------------------------------------------------------------
    // P0-5: UNION, UNION ALL, INTERSECT, EXCEPT with top-level ORDER/LIMIT/OFFSET
    // -------------------------------------------------------------------------
    db.query("CREATE TABLE s_a (x Int64) ENGINE = MergeTree ORDER BY x")
        .unwrap();
    db.query("CREATE TABLE s_b (x Int64) ENGINE = MergeTree ORDER BY x")
        .unwrap();
    db.query("INSERT INTO s_a VALUES (1), (2), (3), (4)")
        .unwrap();
    db.query("INSERT INTO s_b VALUES (3), (4), (5), (6)")
        .unwrap();

    assert_eq!(
        db.query(
            "SELECT x FROM s_a UNION SELECT x FROM s_b \
             ORDER BY x DESC LIMIT 3 OFFSET 1",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::Int(5)],
            vec![JsonValue::Int(4)],
            vec![JsonValue::Int(3)],
        ]
    );

    assert_eq!(
        db.query(
            "SELECT x FROM s_a UNION ALL SELECT x FROM s_b \
             ORDER BY x DESC LIMIT 4 OFFSET 2",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::Int(4)],
            vec![JsonValue::Int(4)],
            vec![JsonValue::Int(3)],
            vec![JsonValue::Int(3)],
        ]
    );

    assert_eq!(
        db.query(
            "SELECT x FROM s_a INTERSECT SELECT x FROM s_b \
             ORDER BY x ASC LIMIT 1 OFFSET 1",
        )
        .unwrap()
        .rows,
        vec![vec![JsonValue::Int(4)]]
    );

    assert_eq!(
        db.query(
            "SELECT x FROM s_a EXCEPT SELECT x FROM s_b \
             ORDER BY x DESC LIMIT 1 OFFSET 1",
        )
        .unwrap()
        .rows,
        vec![vec![JsonValue::Int(1)]]
    );

    // -------------------------------------------------------------------------
    // P0-6: Signed `-0.0` normalization (equality, GROUP BY, IN, ORDER BY)
    // -------------------------------------------------------------------------
    db.query("CREATE TABLE f_zero (id Int64, f Float64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query("INSERT INTO f_zero VALUES (1, 0.0), (2, -0.0), (3, -1.5), (4, 2.5)")
        .unwrap();

    assert_eq!(
        db.query("SELECT -0.0 = 0.0, -0.0 <= 0.0, -0.0 < 0.0, -0.0 <> 0.0")
            .unwrap()
            .rows,
        vec![vec![
            JsonValue::Bool(true),
            JsonValue::Bool(true),
            JsonValue::Bool(false),
            JsonValue::Bool(false),
        ]]
    );

    let r_gb_zero = db
        .query("SELECT f, COUNT(*) AS c FROM f_zero GROUP BY f ORDER BY f ASC")
        .unwrap();
    assert_eq!(
        r_gb_zero.rows.len(),
        3,
        "-0.0 and +0.0 must coalesce into one GROUP BY bucket, got {:?}",
        r_gb_zero.rows
    );
    assert_f64_close(&r_gb_zero.rows[0][0], -1.5, 1e-12, "group -1.5");
    assert_eq!(r_gb_zero.rows[0][1], JsonValue::Int(1));
    assert_f64_close(&r_gb_zero.rows[1][0], 0.0, 1e-12, "group 0.0");
    assert_eq!(r_gb_zero.rows[1][1], JsonValue::Int(2));
    assert_f64_close(&r_gb_zero.rows[2][0], 2.5, 1e-12, "group 2.5");
    assert_eq!(r_gb_zero.rows[2][1], JsonValue::Int(1));

    assert_eq!(
        db.query("SELECT id FROM f_zero WHERE f IN (-0.0) ORDER BY id")
            .unwrap()
            .rows,
        vec![vec![JsonValue::Int(1)], vec![JsonValue::Int(2)]]
    );
    assert_eq!(
        db.query("SELECT id FROM f_zero WHERE f IN (0.0) ORDER BY id")
            .unwrap()
            .rows,
        vec![vec![JsonValue::Int(1)], vec![JsonValue::Int(2)]]
    );

    // Since `+0.0` (id=1) and `-0.0` (id=2) compare equal, secondary key `id ASC` keeps id=1 < id=2!
    assert_eq!(
        db.query("SELECT id FROM f_zero ORDER BY f ASC, id ASC")
            .unwrap()
            .rows,
        vec![
            vec![JsonValue::Int(3)],
            vec![JsonValue::Int(1)],
            vec![JsonValue::Int(2)],
            vec![JsonValue::Int(4)],
        ]
    );

    // -------------------------------------------------------------------------
    // P0-7: Exact `i128` `SUM(Int64)` beyond IEEE-754 `2^53` precision
    // -------------------------------------------------------------------------
    db.query("CREATE TABLE big_sum (id Int64, g Int64, v Int64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query(
        "INSERT INTO big_sum VALUES \
            (1, 1, 9007199254740992), \
            (2, 1, 1), \
            (3, 1, 1), \
            (4, 2, 9007199254740992), \
            (5, 2, 3)",
    )
    .unwrap();
    db.custom_tables().flush_table("big_sum").unwrap();

    assert_eq!(
        db.query("SELECT SUM(v) FROM big_sum WHERE g = 1")
            .unwrap()
            .rows,
        vec![vec![JsonValue::Int(9_007_199_254_740_994)]]
    );
    assert_eq!(
        db.query("SELECT SUM(v) FROM big_sum").unwrap().rows,
        vec![vec![JsonValue::Int(18_014_398_509_481_989)]]
    );
    assert_eq!(
        db.query("SELECT g, SUM(v) FROM big_sum GROUP BY g ORDER BY g")
            .unwrap()
            .rows,
        vec![
            vec![JsonValue::Int(1), JsonValue::Int(9_007_199_254_740_994)],
            vec![JsonValue::Int(2), JsonValue::Int(9_007_199_254_740_995)],
        ]
    );
    assert_eq!(
        db.query("SELECT id, SUM(v) OVER (PARTITION BY g ORDER BY id) FROM big_sum ORDER BY id")
            .unwrap()
            .rows,
        vec![
            vec![JsonValue::Int(1), JsonValue::Int(9_007_199_254_740_992)],
            vec![JsonValue::Int(2), JsonValue::Int(9_007_199_254_740_993)],
            vec![JsonValue::Int(3), JsonValue::Int(9_007_199_254_740_994)],
            vec![JsonValue::Int(4), JsonValue::Int(9_007_199_254_740_992)],
            vec![JsonValue::Int(5), JsonValue::Int(9_007_199_254_740_995)],
        ]
    );

    // -------------------------------------------------------------------------
    // P0-8: Custom-table 32-hex string case preservation
    // -------------------------------------------------------------------------
    db.query("CREATE TABLE hex_tbl (id Int64, trace_id String) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query(
        "INSERT INTO hex_tbl VALUES \
            (1, 'ABCDEF0123456789ABCDEF0123456789'), \
            (2, 'abcdef0123456789abcdef0123456789')",
    )
    .unwrap();
    db.custom_tables().flush_table("hex_tbl").unwrap();

    assert_eq!(
        db.query(
            "SELECT 'ABCDEF0123456789ABCDEF0123456789' <> 'abcdef0123456789abcdef0123456789'",
        )
        .unwrap()
        .rows,
        vec![vec![JsonValue::Bool(true)]]
    );
    assert_eq!(
        db.query(
            "SELECT id, trace_id FROM hex_tbl \
             WHERE trace_id = 'ABCDEF0123456789ABCDEF0123456789'",
        )
        .unwrap()
        .rows,
        vec![vec![
            JsonValue::Int(1),
            JsonValue::String("ABCDEF0123456789ABCDEF0123456789".into()),
        ]]
    );
    assert_eq!(
        db.query(
            "SELECT id, trace_id FROM hex_tbl \
             WHERE trace_id = 'abcdef0123456789abcdef0123456789'",
        )
        .unwrap()
        .rows,
        vec![vec![
            JsonValue::Int(2),
            JsonValue::String("abcdef0123456789abcdef0123456789".into()),
        ]]
    );
    assert_eq!(
        db.query("SELECT COUNT(DISTINCT trace_id) FROM hex_tbl")
            .unwrap()
            .rows,
        vec![vec![JsonValue::Int(2)]]
    );
    assert_eq!(
        db.query(
            "SELECT a.id, b.id FROM hex_tbl a INNER JOIN hex_tbl b \
             ON a.trace_id = b.trace_id ORDER BY a.id, b.id",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::Int(1), JsonValue::Int(1)],
            vec![JsonValue::Int(2), JsonValue::Int(2)],
        ]
    );

    // -------------------------------------------------------------------------
    // P0-9: Window functions (default peer-group RANGE, explicit ROWS/RANGE,
    //       FIRST_VALUE, LAST_VALUE, LAG, LEAD, ROW_NUMBER, RANK, DENSE_RANK,
    //       NTILE(n), and post-GROUP BY aggregate expressions inside OVER)
    // -------------------------------------------------------------------------
    db.query(
        "CREATE TABLE w_tbl (id Int64, grp String, k Int64, v Int64) ENGINE = MergeTree ORDER BY id",
    )
    .unwrap();
    db.query(
        "INSERT INTO w_tbl VALUES \
            (1, 'a', 10, 100), \
            (2, 'a', 10, 200), \
            (3, 'a', 20, 300), \
            (4, 'b', 10, 400), \
            (5, 'b', 30, 500)",
    )
    .unwrap();

    // Default frame with ORDER BY: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW (peer group!)
    let r_peer = db
        .query(
            "SELECT id, SUM(v) OVER (ORDER BY k), LAST_VALUE(v) OVER (ORDER BY k) \
             FROM w_tbl WHERE grp = 'a' ORDER BY id",
        )
        .unwrap();
    assert_eq!(
        r_peer.rows,
        vec![
            vec![JsonValue::Int(1), JsonValue::Int(300), JsonValue::Int(200)],
            vec![JsonValue::Int(2), JsonValue::Int(300), JsonValue::Int(200)],
            vec![JsonValue::Int(3), JsonValue::Int(600), JsonValue::Int(300)],
        ]
    );

    // Explicit ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING + RANGE UNBOUNDED..UNBOUNDED + FIRST_VALUE
    let r_frames = db
        .query(
            "SELECT id, \
                FIRST_VALUE(v) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
                LAST_VALUE(v) OVER (PARTITION BY grp ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), \
                SUM(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) \
             FROM w_tbl ORDER BY id",
        )
        .unwrap();
    assert_eq!(
        r_frames.rows,
        vec![
            vec![
                JsonValue::Int(1),
                JsonValue::Int(100),
                JsonValue::Int(300),
                JsonValue::Int(300),
            ],
            vec![
                JsonValue::Int(2),
                JsonValue::Int(100),
                JsonValue::Int(300),
                JsonValue::Int(600),
            ],
            vec![
                JsonValue::Int(3),
                JsonValue::Int(200),
                JsonValue::Int(300),
                JsonValue::Int(900),
            ],
            vec![
                JsonValue::Int(4),
                JsonValue::Int(400),
                JsonValue::Int(500),
                JsonValue::Int(1200),
            ],
            vec![
                JsonValue::Int(5),
                JsonValue::Int(400),
                JsonValue::Int(500),
                JsonValue::Int(900),
            ],
        ]
    );

    // LAG, LEAD, ROW_NUMBER, RANK, DENSE_RANK, NTILE(3)
    let r_rank = db
        .query(
            "SELECT id, \
                LAG(v, 1, -1) OVER (ORDER BY id), \
                LEAD(v, 1, -9) OVER (ORDER BY id), \
                ROW_NUMBER() OVER (ORDER BY k, id), \
                RANK() OVER (ORDER BY k), \
                DENSE_RANK() OVER (ORDER BY k), \
                NTILE(3) OVER (ORDER BY id) \
             FROM w_tbl ORDER BY id",
        )
        .unwrap();
    assert_eq!(
        r_rank.rows,
        vec![
            vec![
                JsonValue::Int(1),
                JsonValue::Int(-1),
                JsonValue::Int(200),
                JsonValue::Int(1),
                JsonValue::Int(1),
                JsonValue::Int(1),
                JsonValue::Int(1),
            ],
            vec![
                JsonValue::Int(2),
                JsonValue::Int(100),
                JsonValue::Int(300),
                JsonValue::Int(2),
                JsonValue::Int(1),
                JsonValue::Int(1),
                JsonValue::Int(1),
            ],
            vec![
                JsonValue::Int(3),
                JsonValue::Int(200),
                JsonValue::Int(400),
                JsonValue::Int(4),
                JsonValue::Int(4),
                JsonValue::Int(2),
                JsonValue::Int(2),
            ],
            vec![
                JsonValue::Int(4),
                JsonValue::Int(300),
                JsonValue::Int(500),
                JsonValue::Int(3),
                JsonValue::Int(1),
                JsonValue::Int(1),
                JsonValue::Int(2),
            ],
            vec![
                JsonValue::Int(5),
                JsonValue::Int(400),
                JsonValue::Int(-9),
                JsonValue::Int(5),
                JsonValue::Int(5),
                JsonValue::Int(3),
                JsonValue::Int(3),
            ],
        ]
    );

    // Aggregate expression inside OVER (ORDER BY SUM(v) DESC)
    db.query("CREATE TABLE w_agg (id Int64, grp String, v Int64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query(
        "INSERT INTO w_agg VALUES \
            (1, 'a', 200), (2, 'a', 400), \
            (3, 'b', 900), \
            (4, 'c', 600), \
            (5, 'd', 100)",
    )
    .unwrap();
    let r_over_agg = db
        .query(
            "SELECT grp, SUM(v) AS sv, \
                RANK() OVER (ORDER BY SUM(v) DESC) AS rnk, \
                DENSE_RANK() OVER (ORDER BY SUM(v) DESC) AS drnk \
             FROM w_agg GROUP BY grp ORDER BY rnk ASC, grp ASC",
        )
        .unwrap();
    assert_eq!(
        r_over_agg.rows,
        vec![
            vec![
                JsonValue::String("b".into()),
                JsonValue::Int(900),
                JsonValue::Int(1),
                JsonValue::Int(1),
            ],
            vec![
                JsonValue::String("a".into()),
                JsonValue::Int(600),
                JsonValue::Int(2),
                JsonValue::Int(2),
            ],
            vec![
                JsonValue::String("c".into()),
                JsonValue::Int(600),
                JsonValue::Int(2),
                JsonValue::Int(2),
            ],
            vec![
                JsonValue::String("d".into()),
                JsonValue::Int(100),
                JsonValue::Int(4),
                JsonValue::Int(3),
            ],
        ]
    );
}

// =============================================================================
// 2. All 10 SQLancer P1 SQL Completeness Regressions
// =============================================================================

#[test]
fn test_sqlancer_p1_sql_completeness() {
    let (db, _tmp) = open_db("sqlancer_p1", false);

    // -------------------------------------------------------------------------
    // P1-1: DELETE FROM <custom_table> WHERE ... + post-delete compaction safety
    // -------------------------------------------------------------------------
    db.query("CREATE TABLE del_t (id Int64, grp String, v Int64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query("INSERT INTO del_t VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)")
        .unwrap();
    db.custom_tables().flush_table("del_t").unwrap();
    db.query("INSERT INTO del_t VALUES (4, 'b', 40), (5, 'a', 50)")
        .unwrap();
    db.custom_tables().flush_table("del_t").unwrap();
    db.query("INSERT INTO del_t VALUES (6, 'c', 60)").unwrap();

    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM del_t"), 6);

    db.query("DELETE FROM del_t WHERE grp = 'b'").unwrap();
    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM del_t"), 4);
    assert_eq!(
        db.query("SELECT id FROM del_t ORDER BY id").unwrap().rows,
        vec![
            vec![JsonValue::Int(1)],
            vec![JsonValue::Int(3)],
            vec![JsonValue::Int(5)],
            vec![JsonValue::Int(6)],
        ]
    );

    // Delete un-flushed memtable row, then compact and verify tombstones survive compaction
    db.query("DELETE FROM del_t WHERE id = 6").unwrap();
    db.query("OPTIMIZE TABLE del_t FINAL").unwrap();
    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM del_t"), 3);
    assert_eq!(query_i64(&db, "SELECT SUM(v) FROM del_t"), 90);
    assert_eq!(
        db.query("SELECT id FROM del_t ORDER BY id").unwrap().rows,
        vec![
            vec![JsonValue::Int(1)],
            vec![JsonValue::Int(3)],
            vec![JsonValue::Int(5)],
        ]
    );
    assert!(!db.query("CHECK TABLE del_t").unwrap().rows.is_empty());

    // -------------------------------------------------------------------------
    // P1-2: Simple CASE x WHEN ... (incl. CASE NULL WHEN NULL -> ELSE 3VL)
    // -------------------------------------------------------------------------
    assert_eq!(
        db.query(
            "SELECT \
                CASE 1 WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END, \
                CASE 2 WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END, \
                CASE 9 WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END, \
                CASE NULL WHEN NULL THEN 'bad' ELSE 'else_ok' END, \
                CASE -0.0 WHEN 0.0 THEN 'zero' ELSE 'no' END",
        )
        .unwrap()
        .rows,
        vec![vec![
            JsonValue::String("a".into()),
            JsonValue::String("b".into()),
            JsonValue::String("c".into()),
            JsonValue::String("else_ok".into()),
            JsonValue::String("zero".into()),
        ]]
    );

    db.query("CREATE TABLE case_t (id Int64, x Nullable(Int64)) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query("INSERT INTO case_t VALUES (1, 1), (2, 2), (3, 3), (4, NULL)")
        .unwrap();
    assert_eq!(
        db.query(
            "SELECT id, CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' WHEN NULL THEN 'bad' ELSE 'c' END \
             FROM case_t ORDER BY id",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::Int(1), JsonValue::String("a".into())],
            vec![JsonValue::Int(2), JsonValue::String("b".into())],
            vec![JsonValue::Int(3), JsonValue::String("c".into())],
            vec![JsonValue::Int(4), JsonValue::String("c".into())],
        ]
    );

    // -------------------------------------------------------------------------
    // P1-3: ORDER BY ASC/DESC NULLS FIRST / NULLS LAST
    // -------------------------------------------------------------------------
    db.query("CREATE TABLE null_ord (id Int64, v Nullable(Int64)) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query("INSERT INTO null_ord VALUES (1, NULL), (2, 20), (3, 10), (4, NULL), (5, 30)")
        .unwrap();
    db.custom_tables().flush_table("null_ord").unwrap();

    assert_eq!(
        db.query("SELECT v FROM null_ord ORDER BY v ASC NULLS FIRST")
            .unwrap()
            .rows,
        vec![
            vec![JsonValue::Null],
            vec![JsonValue::Null],
            vec![JsonValue::Int(10)],
            vec![JsonValue::Int(20)],
            vec![JsonValue::Int(30)],
        ]
    );
    assert_eq!(
        db.query("SELECT v FROM null_ord ORDER BY v ASC NULLS LAST")
            .unwrap()
            .rows,
        vec![
            vec![JsonValue::Int(10)],
            vec![JsonValue::Int(20)],
            vec![JsonValue::Int(30)],
            vec![JsonValue::Null],
            vec![JsonValue::Null],
        ]
    );
    assert_eq!(
        db.query("SELECT v FROM null_ord ORDER BY v DESC NULLS FIRST")
            .unwrap()
            .rows,
        vec![
            vec![JsonValue::Null],
            vec![JsonValue::Null],
            vec![JsonValue::Int(30)],
            vec![JsonValue::Int(20)],
            vec![JsonValue::Int(10)],
        ]
    );
    assert_eq!(
        db.query("SELECT v FROM null_ord ORDER BY v DESC NULLS LAST")
            .unwrap()
            .rows,
        vec![
            vec![JsonValue::Int(30)],
            vec![JsonValue::Int(20)],
            vec![JsonValue::Int(10)],
            vec![JsonValue::Null],
            vec![JsonValue::Null],
        ]
    );
    // Top-K limit path must preserve NULLS FIRST/LAST
    assert_eq!(
        db.query("SELECT v FROM null_ord ORDER BY v ASC NULLS LAST LIMIT 3")
            .unwrap()
            .rows,
        vec![
            vec![JsonValue::Int(10)],
            vec![JsonValue::Int(20)],
            vec![JsonValue::Int(30)],
        ]
    );
    assert_eq!(
        db.query("SELECT v FROM null_ord ORDER BY v DESC NULLS FIRST LIMIT 3")
            .unwrap()
            .rows,
        vec![
            vec![JsonValue::Null],
            vec![JsonValue::Null],
            vec![JsonValue::Int(30)],
        ]
    );

    // -------------------------------------------------------------------------
    // P1-4: SUM(DISTINCT x) and AVG(DISTINCT x) (global + grouped)
    // -------------------------------------------------------------------------
    db.query(
        "CREATE TABLE dist_agg (id Int64, grp String, x Nullable(Int64)) ENGINE = MergeTree ORDER BY id",
    )
    .unwrap();
    db.query(
        "INSERT INTO dist_agg VALUES \
            (1, 'g1', 10), (2, 'g1', 10), (3, 'g1', 20), (4, 'g1', NULL), \
            (5, 'g2', 5),  (6, 'g2', 15), (7, 'g2', 15), (8, 'g2', 25), \
            (9, 'g3', NULL)",
    )
    .unwrap();

    // Global distinct values = {5, 10, 15, 20, 25} -> SUM = 75, AVG = 15.0
    let r_da_glob = db
        .query("SELECT SUM(DISTINCT x), AVG(DISTINCT x) FROM dist_agg")
        .unwrap();
    assert_eq!(r_da_glob.rows[0][0], JsonValue::Int(75));
    assert_f64_close(&r_da_glob.rows[0][1], 15.0, 1e-12, "global AVG(DISTINCT x)");

    // Grouped distinct aggregates
    let r_da_grp = db
        .query("SELECT grp, SUM(DISTINCT x), AVG(DISTINCT x) FROM dist_agg GROUP BY grp ORDER BY grp")
        .unwrap();
    assert_eq!(r_da_grp.rows.len(), 3);
    assert_eq!(r_da_grp.rows[0][0], JsonValue::String("g1".into()));
    assert_eq!(r_da_grp.rows[0][1], JsonValue::Int(30));
    assert_f64_close(&r_da_grp.rows[0][2], 15.0, 1e-12, "g1 AVG(DISTINCT x)");
    assert_eq!(r_da_grp.rows[1][0], JsonValue::String("g2".into()));
    assert_eq!(r_da_grp.rows[1][1], JsonValue::Int(45));
    assert_f64_close(&r_da_grp.rows[1][2], 15.0, 1e-12, "g2 AVG(DISTINCT x)");
    assert_eq!(
        r_da_grp.rows[2],
        vec![
            JsonValue::String("g3".into()),
            JsonValue::Null,
            JsonValue::Null,
        ]
    );

    // -------------------------------------------------------------------------
    // P1-5: JOIN ... USING (id) (INNER & LEFT)
    // -------------------------------------------------------------------------
    db.query("CREATE TABLE uj_l (id Nullable(Int64), lv String) ENGINE = MergeTree ORDER BY lv")
        .unwrap();
    db.query("CREATE TABLE uj_r (id Nullable(Int64), rv String) ENGINE = MergeTree ORDER BY rv")
        .unwrap();
    db.query("INSERT INTO uj_l VALUES (1, 'l1'), (2, 'l2'), (NULL, 'lnull')")
        .unwrap();
    db.query("INSERT INTO uj_r VALUES (1, 'r1'), (3, 'r3'), (NULL, 'rnull')")
        .unwrap();

    let r_using_inner = db
        .query("SELECT * FROM uj_l INNER JOIN uj_r USING (id)")
        .unwrap();
    assert_eq!(r_using_inner.columns, vec!["id", "lv", "rv"]);
    assert_eq!(
        r_using_inner.rows,
        vec![vec![
            JsonValue::Int(1),
            JsonValue::String("l1".into()),
            JsonValue::String("r1".into()),
        ]]
    );

    let r_using_left = db
        .query(
            "SELECT id, lv, rv FROM uj_l LEFT JOIN uj_r USING (id) \
             ORDER BY id ASC NULLS LAST, lv ASC",
        )
        .unwrap();
    assert_eq!(
        r_using_left.rows,
        vec![
            vec![
                JsonValue::Int(1),
                JsonValue::String("l1".into()),
                JsonValue::String("r1".into()),
            ],
            vec![
                JsonValue::Int(2),
                JsonValue::String("l2".into()),
                JsonValue::Null,
            ],
            vec![
                JsonValue::Null,
                JsonValue::String("lnull".into()),
                JsonValue::Null,
            ],
        ]
    );

    // -------------------------------------------------------------------------
    // P1-6: IS DISTINCT FROM & IS NOT DISTINCT FROM
    // -------------------------------------------------------------------------
    assert_eq!(
        db.query(
            "SELECT \
                NULL IS NOT DISTINCT FROM NULL, \
                NULL IS DISTINCT FROM NULL, \
                NULL IS DISTINCT FROM 1, \
                NULL IS NOT DISTINCT FROM 1, \
                1 IS DISTINCT FROM 1, \
                1 IS NOT DISTINCT FROM 1, \
                1 IS DISTINCT FROM 2, \
                -0.0 IS DISTINCT FROM 0.0, \
                -0.0 IS NOT DISTINCT FROM 0.0",
        )
        .unwrap()
        .rows,
        vec![vec![
            JsonValue::Bool(true),
            JsonValue::Bool(false),
            JsonValue::Bool(true),
            JsonValue::Bool(false),
            JsonValue::Bool(false),
            JsonValue::Bool(true),
            JsonValue::Bool(true),
            JsonValue::Bool(false),
            JsonValue::Bool(true),
        ]]
    );
    assert_eq!(
        db.query("SELECT id FROM null_ord WHERE v IS NOT DISTINCT FROM NULL ORDER BY id")
            .unwrap()
            .rows,
        vec![vec![JsonValue::Int(1)], vec![JsonValue::Int(4)]]
    );
    assert_eq!(
        db.query("SELECT id FROM null_ord WHERE v IS DISTINCT FROM 20 ORDER BY id")
            .unwrap()
            .rows,
        vec![
            vec![JsonValue::Int(1)],
            vec![JsonValue::Int(3)],
            vec![JsonValue::Int(4)],
            vec![JsonValue::Int(5)],
        ]
    );

    // -------------------------------------------------------------------------
    // P1-7: POSITION(sub IN str)
    // -------------------------------------------------------------------------
    assert_eq!(
        db.query(
            "SELECT \
                POSITION(NULL IN 'abc'), \
                POSITION('a' IN NULL), \
                POSITION('' IN 'abc'), \
                POSITION('z' IN 'abc'), \
                POSITION('bc' IN 'abc'), \
                POSITION('abc' IN 'abc')",
        )
        .unwrap()
        .rows,
        vec![vec![
            JsonValue::Null,
            JsonValue::Null,
            JsonValue::Int(1),
            JsonValue::Int(0),
            JsonValue::Int(2),
            JsonValue::Int(1),
        ]]
    );

    // -------------------------------------------------------------------------
    // P1-8: SUBSTR(str, start, len) with negative & zero start indices
    // -------------------------------------------------------------------------
    assert_eq!(
        db.query(
            "SELECT \
                SUBSTR('abcdef', 2, 3), \
                SUBSTR('abcdef', -2), \
                SUBSTR('abcdef', -4, 2), \
                SUBSTR('abcdef', 0, 3), \
                SUBSTR('abcdef', -10, 12), \
                SUBSTR('abcdef', 0, 1)",
        )
        .unwrap()
        .rows,
        vec![vec![
            JsonValue::String("bcd".into()),
            JsonValue::String("ef".into()),
            JsonValue::String("cd".into()),
            JsonValue::String("ab".into()),
            JsonValue::String("abcdef".into()),
            JsonValue::String(String::new()),
        ]]
    );

    // -------------------------------------------------------------------------
    // P1-9: EXTRACT(YEAR/MONTH/DAY/HOUR/MINUTE/SECOND FROM ts) on sec/ns/ISO
    // -------------------------------------------------------------------------
    // 2013-07-15 12:40:05 UTC == 1_373_892_005 Unix sec == 1_373_892_005_000_000_000 Unix ns
    let expected_parts = vec![vec![
        JsonValue::Int(2013),
        JsonValue::Int(7),
        JsonValue::Int(15),
        JsonValue::Int(12),
        JsonValue::Int(40),
        JsonValue::Int(5),
    ]];
    for ts_lit in [
        "'2013-07-15 12:40:05'",
        "1373892005",
        "1373892005000000000",
    ] {
        let sql = format!(
            "SELECT \
                EXTRACT(YEAR FROM {ts_lit}), \
                EXTRACT(MONTH FROM {ts_lit}), \
                EXTRACT(DAY FROM {ts_lit}), \
                EXTRACT(HOUR FROM {ts_lit}), \
                EXTRACT(MINUTE FROM {ts_lit}), \
                EXTRACT(SECOND FROM {ts_lit})"
        );
        assert_eq!(
            db.query(&sql).unwrap().rows,
            expected_parts,
            "EXTRACT parts mismatch for {ts_lit}"
        );
    }

    // -------------------------------------------------------------------------
    // P1-10: REGEXP_REPLACE `\1`, STRLEN/LENGTH vs CHAR_LENGTH, DATE_TRUNC('minute')
    // -------------------------------------------------------------------------
    let expected_min_ns = JsonValue::Int(1_373_892_000_000_000_000);
    assert_eq!(
        db.query(
            "SELECT \
                REGEXP_REPLACE('https://www.google.com/search?q=1', '^https?://(?:www\\.)?([^/]+)/.*$', '\\1'), \
                REGEXP_REPLACE('http://яндекс.рф/поиск?text=rust', '^https?://(?:www\\.)?([^/]+)/.*$', '\\1'), \
                REGEXP_REPLACE('not_a_url', '^https?://(?:www\\.)?([^/]+)/.*$', '\\1'), \
                STRLEN('Привет'), \
                LENGTH('Привет'), \
                CHAR_LENGTH('Привет'), \
                STRLEN('café'), \
                LENGTH('café'), \
                CHAR_LENGTH('café'), \
                DATE_TRUNC('minute', '2013-07-15 12:40:05'), \
                DATE_TRUNC('minute', 1373892005), \
                DATE_TRUNC('minute', 1373892005000000000)",
        )
        .unwrap()
        .rows,
        vec![vec![
            JsonValue::String("google.com".into()),
            JsonValue::String("яндекс.рф".into()),
            JsonValue::String("not_a_url".into()),
            JsonValue::Int(12),
            JsonValue::Int(12),
            JsonValue::Int(6),
            JsonValue::Int(5),
            JsonValue::Int(5),
            JsonValue::Int(4),
            expected_min_ns.clone(),
            expected_min_ns.clone(),
            expected_min_ns,
        ]]
    );
}

// =============================================================================
// 3. Deterministic SQLancer TLP + Join TLP + CTIX1 V3 Differential Parity
// =============================================================================

#[test]
fn test_sqlancer_tlp_and_ctix1_v3_parity() {
    let (db, _tmp) = open_db("tlp_and_ctix1_v3", false);

    // -------------------------------------------------------------------------
    // Part A: 40 Deterministic TLP (Ternary Logic Partitioning) Checks
    // -------------------------------------------------------------------------
    db.query(
        "CREATE TABLE tlp_t ( \
            id Int64, \
            a Nullable(Int64), \
            b Nullable(Int64), \
            f Nullable(Float64), \
            s Nullable(String), \
            big Nullable(Int64) \
         ) ENGINE = MergeTree ORDER BY id",
    )
    .unwrap();

    // Segment 1 (flushed)
    db.query(
        "INSERT INTO tlp_t VALUES \
            (1,  -100, -50,  -2.5,  '',             9007199254740992), \
            (2,  -1,    0,   -0.0,  'alpha',        9007199254740993), \
            (3,   0,    0,    0.0,  'alpha_beta',   9007199254740994), \
            (4,   1,    1,    1.5,  'Beta',        -9007199254740993), \
            (5,  10,    5,    0.0,  'café',         9007199254740993), \
            (6,  42,   42,   -0.0,  'Привет',       NULL), \
            (7,  NULL,  5,    1.0,  'яндекс.рф',    9007199254740995), \
            (8,   5,   NULL, -1.0,  'поиск_данных', 9007199254740992), \
            (9,  NULL, NULL, NULL,  NULL,           NULL), \
            (10, 10,  -10,    3.25, 'foo%bar',      0)",
    )
    .unwrap();
    db.custom_tables().flush_table("tlp_t").unwrap();

    // Segment 2 (flushed)
    db.query(
        "INSERT INTO tlp_t VALUES \
            (11,  0,   NULL,  0.0,  '',             9007199254740993), \
            (12, NULL,  0,   -0.0,  'alpha',        9007199254740992), \
            (13,  7,    7,    2.0,  NULL,           9007199254740994), \
            (14, -5,   10,   NULL,  'Привет',      -9007199254740992), \
            (15, 25,   20,   -0.5,  'gamma_beta',   NULL), \
            (16,  1,   NULL,  0.0,  'delta',        9007199254740996)",
    )
    .unwrap();
    db.custom_tables().flush_table("tlp_t").unwrap();

    // Unflushed memtable rows (multi-segment + memtable coverage!)
    db.query(
        "INSERT INTO tlp_t VALUES \
            (17,  2,    2,   -0.0,  'alpha_end',    9007199254740993), \
            (18, NULL, 99,    9.5,  NULL,           9007199254740992), \
            (19, -3,   -3,    0.0,  'Привет_мир',   12345), \
            (20, 10,   10,   NULL,  '',             NULL)",
    )
    .unwrap();

    let total = query_i64(&db, "SELECT COUNT(*) FROM tlp_t");
    assert_eq!(total, 20);

    let tlp_predicates = [
        // Numeric comparisons & arithmetic
        "a > 0",
        "a <= 0",
        "a = b",
        "a <> b",
        "a < b",
        "a >= b",
        "a + b > 5",
        "a - b = 0",
        "big > 9007199254740992",
        "big = 9007199254740993",
        "f = 0.0",
        "f = -0.0",
        "f < 0.0",
        "f >= -0.0",
        // String & UTF-8 predicates
        "s = ''",
        "s <> ''",
        "s > 'a'",
        "s = 'Привет'",
        "STRLEN(s) > 5",
        "CHAR_LENGTH(s) = 6",
        // LIKE / NOT LIKE / ILIKE
        "s LIKE 'alpha%'",
        "s NOT LIKE '%beta%'",
        "s ILIKE '%BETA%'",
        "s LIKE 'Пр%'",
        // BETWEEN / NOT BETWEEN
        "a BETWEEN -1 AND 10",
        "a NOT BETWEEN 0 AND 10",
        "a BETWEEN b AND 50",
        "big BETWEEN 9007199254740992 AND 9007199254740994",
        // IN / NOT IN (including NULL inside list)
        "a IN (0, 1, 10)",
        "a IN (0, 1, NULL)",
        "a NOT IN (1, 10)",
        "s IN ('', 'alpha', 'Привет')",
        // IS [NOT] DISTINCT FROM (must have 0 NULL partition!)
        "a IS DISTINCT FROM b",
        "a IS NOT DISTINCT FROM b",
        "f IS DISTINCT FROM 0.0",
        "s IS NOT DISTINCT FROM NULL",
        // Compound AND / OR / NOT
        "(a > 0) AND (b > 0)",
        "(a > 0) OR (b > 0)",
        "(a > 0 AND s LIKE 'a%') OR (big > 9007199254740992)",
        "NOT (a = b OR s = '')",
    ];
    let mut tlp_checked = 0usize;
    for pred in tlp_predicates {
        tlp_checked += 1;
        let c_true = query_i64(&db, &format!("SELECT COUNT(*) FROM tlp_t WHERE ({pred})"));
        let c_false = query_i64(
            &db,
            &format!("SELECT COUNT(*) FROM tlp_t WHERE NOT ({pred})"),
        );
        let c_null = query_i64(
            &db,
            &format!("SELECT COUNT(*) FROM tlp_t WHERE ({pred}) IS NULL"),
        );
        assert_eq!(
            c_true + c_false + c_null,
            total,
            "TLP COUNT partition violation for `{pred}`: T={c_true} F={c_false} N={c_null} total={total}"
        );
        if pred.contains("DISTINCT FROM") {
            assert_eq!(
                c_null, 0,
                "`IS [NOT] DISTINCT FROM` must never yield NULL for `{pred}`"
            );
        }
    }
    assert_eq!(tlp_checked, 40);

    // Aggregate TLP SUM invariant check
    let total_sum_a = query_i64(&db, "SELECT COALESCE(SUM(a), 0) FROM tlp_t");
    for pred in [
        "a > 0",
        "a = b",
        "s LIKE 'alpha%'",
        "a BETWEEN -1 AND 10",
        "a IS DISTINCT FROM b",
        "(a > 0) OR (b > 0)",
    ] {
        let s_t = query_i64(
            &db,
            &format!("SELECT COALESCE(SUM(a), 0) FROM tlp_t WHERE ({pred})"),
        );
        let s_f = query_i64(
            &db,
            &format!("SELECT COALESCE(SUM(a), 0) FROM tlp_t WHERE NOT ({pred})"),
        );
        let s_n = query_i64(
            &db,
            &format!("SELECT COALESCE(SUM(a), 0) FROM tlp_t WHERE ({pred}) IS NULL"),
        );
        assert_eq!(
            s_t + s_f + s_n,
            total_sum_a,
            "TLP SUM(a) partition violation for `{pred}`: {s_t} + {s_f} + {s_n} != {total_sum_a}"
        );
    }

    // -------------------------------------------------------------------------
    // Part B: Join TLP Partitioning Invariant (INNER & LEFT JOIN)
    // -------------------------------------------------------------------------
    db.query(
        "CREATE TABLE tlp_r (rid Int64, rk Nullable(Int64), rtag Nullable(String)) ENGINE = MergeTree ORDER BY rid",
    )
    .unwrap();
    db.query(
        "INSERT INTO tlp_r VALUES \
            (1, 0, 'z'), (2, 1, 'one'), (3, 10, NULL), (4, NULL, 'nullk'), (5, 7, 'seven')",
    )
    .unwrap();

    for join_kw in ["INNER JOIN", "LEFT JOIN"] {
        let base_from = format!("FROM tlp_t l {join_kw} tlp_r r ON l.a = r.rk");
        let j_total = query_i64(&db, &format!("SELECT COUNT(*) {base_from}"));
        for jpred in [
            "r.rtag IS NOT NULL AND l.b > 0",
            "l.s LIKE 'alpha%' OR r.rk = 10",
            "l.a IS DISTINCT FROM r.rk",
            "r.rk BETWEEN 0 AND 10",
        ] {
            let jt = query_i64(&db, &format!("SELECT COUNT(*) {base_from} WHERE ({jpred})"));
            let jf = query_i64(
                &db,
                &format!("SELECT COUNT(*) {base_from} WHERE NOT ({jpred})"),
            );
            let jn = query_i64(
                &db,
                &format!("SELECT COUNT(*) {base_from} WHERE ({jpred}) IS NULL"),
            );
            assert_eq!(
                jt + jf + jn,
                j_total,
                "Join TLP violation ({join_kw}) for `{jpred}`: T={jt} F={jf} N={jn} total={j_total}"
            );
        }
    }

    // -------------------------------------------------------------------------
    // Part C: CTIX1 V3 Indexed (`logs_idx`) vs Unindexed (`logs_plain`) Parity
    // -------------------------------------------------------------------------
    db.query(
        "CREATE TABLE logs_idx ( \
            Timestamp DateTime64(9), \
            Id Int64, \
            SeverityText LowCardinality(String), \
            ServiceName LowCardinality(String), \
            Region LowCardinality(String), \
            Body Nullable(String), \
            INDEX body_idx Body TYPE text \
         ) ENGINE = MergeTree \
         ORDER BY (ServiceName, Timestamp)",
    )
    .unwrap();
    db.query(
        "CREATE TABLE logs_plain ( \
            Timestamp DateTime64(9), \
            Id Int64, \
            SeverityText LowCardinality(String), \
            ServiceName LowCardinality(String), \
            Region LowCardinality(String), \
            Body Nullable(String) \
         ) ENGINE = MergeTree \
         ORDER BY (ServiceName, Timestamp)",
    )
    .unwrap();

    // Build 1,200 diverse realistic log rows (>= 1,000 rows so CTIX1 V3 auto-mined
    // template phrases, doc bitsets, BMW impact fast-lane, facet histograms/sketches,
    // and Section 7 minute runs ALL activate on the compacted `.ctidx`!).
    let services = ["frontend", "checkout", "payment", "inventory", "auth"];
    let severities = ["ERROR", "WARN", "INFO", "DEBUG"];
    let regions = ["us-east", "eu-west", "ap-south"];
    // 10 distinct templates (~115–120 docs each: inside [25, 1200/7 = 171] for V3 template mining!)
    // while high-frequency words ("error", "request", "timeout") exceed df >= 512 for BMW fast-lane.
    let templates = [
        "error request failed to place order during checkout card charge",
        "error request timeout waiting for upstream database connection pool",
        "error request payment gateway declined authorization token retry",
        "error request deadlock detected while updating inventory ledger",
        "error request circuitbreaker tripped on downstream timeout response",
        "warning request cache miss while serving product catalog item",
        "warning request ratelimit quota exceeded for api client connection",
        "warning conection retry backoff to charging worker node",
        "info health check heartbeat completed ok latency nominal",
        "debug metrics snapshot flushed successfully to storage backend",
    ];
    let suffixes = [
        "alpha",
        "beta shard",
        "gamma shard replica",
        "delta shard replica primary",
        "epsilon shard replica primary active",
        "zeta shard replica primary active warm",
    ];

    let total_log_rows = 1_200usize;
    let mut all_logs: Vec<BTreeMap<String, JsonValue>> = Vec::with_capacity(total_log_rows);
    for i in 0..total_log_rows {
        let minute = (i / 40) % 30;
        let second = i % 60;
        let ts = format!("2025-09-23 01:{minute:02}:{second:02}.000000000");
        let svc = services[i % services.len()];
        let sev = severities[(i / 3) % severities.len()];
        let reg = regions[(i / 7) % regions.len()];
        let body_val = if i % 120 == 119 {
            // 10 NULL Body rows across corpus to test NULL safety in `.ctidx` vs plain!
            JsonValue::Null
        } else {
            let tpl = templates[i % templates.len()];
            let pad = suffixes[(i / 11) % suffixes.len()];
            // Give selected docs extra term repetitions so BM25 scores vary richly.
            let extra = if i % 37 == 0 {
                " error deadlock charge"
            } else if i % 29 == 0 {
                " timeout connection"
            } else {
                ""
            };
            JsonValue::String(format!("{tpl} {pad} req{i}{extra}"))
        };

        let mut row = BTreeMap::new();
        row.insert("Timestamp".into(), JsonValue::String(ts));
        row.insert("Id".into(), JsonValue::Int(i as i64));
        row.insert("SeverityText".into(), JsonValue::String(sev.into()));
        row.insert("ServiceName".into(), JsonValue::String(svc.into()));
        row.insert("Region".into(), JsonValue::String(reg.into()));
        row.insert("Body".into(), body_val);
        all_logs.push(row);
    }

    // Ingest in 2 flushed batches, then compact both to a single `.ctseg` (+ `.ctidx` V3 for logs_idx).
    for tbl in ["logs_idx", "logs_plain"] {
        db.custom_tables()
            .insert_rows(tbl, all_logs[..600].to_vec())
            .unwrap();
        db.custom_tables().flush_table(tbl).unwrap();
        db.custom_tables()
            .insert_rows(tbl, all_logs[600..].to_vec())
            .unwrap();
        db.custom_tables().flush_table(tbl).unwrap();
        db.query(&format!("OPTIMIZE TABLE {tbl} FINAL")).unwrap();
    }

    // Verify CTIX1 V3 index was built and all V3 accelerators are live!
    assert_eq!(
        db.custom_tables()
            .table_text_indexed_segments("logs_idx")
            .unwrap(),
        1
    );
    assert_eq!(
        db.custom_tables()
            .table_text_indexed_segments("logs_plain")
            .unwrap(),
        0
    );
    let readers = db
        .custom_tables()
        .table_text_index_readers("logs_idx", "Body")
        .unwrap();
    assert_eq!(readers.len(), 1);
    assert_eq!(readers[0].row_count(), total_log_rows as u32);
    assert!(readers[0].pos_enabled(), "positions must be enabled");
    assert!(
        readers[0].has_minute_runs(),
        "Section 7 minute runs must be built on non-null Timestamp"
    );
    assert!(
        readers[0].has_template_phrases(),
        "CTIX1 V3 template phrases must be built on 1,200-row templated log segment"
    );
    assert!(
        readers[0].has_impact_fastlane(),
        "CTIX1 V3 BMW impact fast-lane must be built for high-DF terms"
    );

    db.custom_tables()
        .reset_table_ctidx_io_stats("logs_idx")
        .unwrap();

    // 17 exact row/count/group queries (bit-identical Vec<Vec<JsonValue>>)
    let exact_parity_queries = [
        // 1. High-freq single term COUNT(*)
        "SELECT COUNT(*) FROM {T} WHERE hasToken(Body, 'error')",
        // 2. Ultra-high-freq term COUNT(*)
        "SELECT COUNT(*) FROM {T} WHERE hasToken(Body, 'request')",
        // 3. Rare term COUNT(*)
        "SELECT COUNT(*) FROM {T} WHERE hasToken(Body, 'deadlock')",
        // 4. AND (2-term)
        "SELECT COUNT(*) FROM {T} WHERE hasAllTokens(Body, ['error', 'order'])",
        // 5. AND (3-term)
        "SELECT COUNT(*) FROM {T} WHERE hasAllTokens(Body, ['timeout', 'database', 'connection'])",
        // 6. OR (rare terms)
        "SELECT COUNT(*) FROM {T} WHERE hasAnyTokens(Body, ['deadlock', 'ratelimit', 'circuitbreaker'])",
        // 7. OR (high-freq terms)
        "SELECT COUNT(*) FROM {T} WHERE hasAnyTokens(Body, ['error', 'warning'])",
        // 8. Template phrase (4 words)
        "SELECT COUNT(*) FROM {T} WHERE matchPhrase(Body, 'failed to place order')",
        // 9. Template phrase (3 words)
        "SELECT COUNT(*) FROM {T} WHERE matchPhrase(Body, 'database connection pool')",
        // 10. Proximity search
        "SELECT COUNT(*) FROM {T} WHERE matchProximity(Body, 'payment declined', 3)",
        // 11. Phrase OR Term
        "SELECT COUNT(*) FROM {T} WHERE matchPhrase(Body, 'failed to place order') OR hasToken(Body, 'deadlock')",
        // 12. Negation AND NOT
        "SELECT COUNT(*) FROM {T} WHERE hasToken(Body, 'error') AND NOT hasToken(Body, 'payment')",
        // 13. Multi-negation
        "SELECT COUNT(*) FROM {T} WHERE hasToken(Body, 'request') AND NOT hasToken(Body, 'cache') AND NOT hasToken(Body, 'ratelimit')",
        // 14. Faceted filter + term
        "SELECT COUNT(*) FROM {T} WHERE ServiceName = 'checkout' AND hasToken(Body, 'error')",
        // 15. Faceted GROUP BY SeverityText
        "SELECT SeverityText, COUNT(*) AS c FROM {T} WHERE hasToken(Body, 'error') GROUP BY SeverityText ORDER BY c DESC, SeverityText ASC",
        // 16. Two-column faceted GROUP BY (ServiceName, Region)
        "SELECT ServiceName, Region, COUNT(*) AS c FROM {T} WHERE hasAnyTokens(Body, ['timeout', 'deadlock']) GROUP BY ServiceName, Region ORDER BY c DESC, ServiceName ASC, Region ASC",
        // 17. Minute-bucketed GROUP BY toStartOfMinute(Timestamp)
        "SELECT toStartOfMinute(Timestamp) AS m, COUNT(*) AS c FROM {T} WHERE matchPhrase(Body, 'failed to place order') GROUP BY m ORDER BY m ASC",
    ];

    for tmpl in exact_parity_queries {
        let q_idx = tmpl.replace("{T}", "logs_idx");
        let q_pln = tmpl.replace("{T}", "logs_plain");
        let r_idx = db
            .query(&q_idx)
            .unwrap_or_else(|e| panic!("indexed query failed: `{q_idx}`: {e}"));
        let r_pln = db
            .query(&q_pln)
            .unwrap_or_else(|e| panic!("plain query failed: `{q_pln}`: {e}"));
        assert_eq!(
            r_idx.rows, r_pln.rows,
            "CTIX1 V3 vs plain mismatch for `{tmpl}`"
        );
    }

    // 6 BM25 Top-10 queries using `bm25(...)` (exercising BMW Impact Fast-Lane, phrases,
    // negations, facets, and prefix expansion!) -> total 23 parity queries (>= 20).
    let bm25_parity_queries = [
        // 18. BM25 rare single term
        "SELECT Id, bm25(Body, 'deadlock') AS sc FROM {T} WHERE hasToken(Body, 'deadlock') ORDER BY bm25(Body, 'deadlock') DESC LIMIT 10",
        // 19. BM25 high-freq single term (BMW Impact Fast-Lane!)
        "SELECT Id, bm25(Body, 'error') AS sc FROM {T} WHERE hasToken(Body, 'error') ORDER BY bm25(Body, 'error') DESC LIMIT 10",
        // 20. BM25 multi-term AND
        "SELECT Id, bm25(Body, 'failed order charge') AS sc FROM {T} WHERE hasAllTokens(Body, ['failed', 'order']) ORDER BY bm25(Body, 'failed order charge') DESC LIMIT 10",
        // 21. BM25 template phrase
        "SELECT Id, bm25(Body, '\"failed to place order\"') AS sc FROM {T} WHERE matchPhrase(Body, 'failed to place order') ORDER BY bm25(Body, '\"failed to place order\"') DESC LIMIT 10",
        // 22. BM25 faceted AND NOT
        "SELECT Id, bm25(Body, 'timeout connection') AS sc FROM {T} WHERE ServiceName = 'checkout' AND hasToken(Body, 'timeout') AND NOT hasToken(Body, 'cache') ORDER BY bm25(Body, 'timeout connection') DESC LIMIT 10",
        // 23. BM25 prefix wildcard
        "SELECT Id, bm25(Body, 'charg*') AS sc FROM {T} WHERE arrayExists(x -> startsWith(x, 'charg'), tokens(lower(Body), 'splitByNonAlpha')) ORDER BY bm25(Body, 'charg*') DESC LIMIT 10",
    ];

    for tmpl in bm25_parity_queries {
        let q_idx = tmpl.replace("{T}", "logs_idx");
        let q_pln = tmpl.replace("{T}", "logs_plain");
        let r_idx = db
            .query(&q_idx)
            .unwrap_or_else(|e| panic!("indexed BM25 failed: `{q_idx}`: {e}"));
        let r_pln = db
            .query(&q_pln)
            .unwrap_or_else(|e| panic!("plain BM25 failed: `{q_pln}`: {e}"));
        assert_eq!(
            r_idx.rows.len(),
            r_pln.rows.len(),
            "BM25 row count mismatch for `{tmpl}`"
        );
        assert!(
            !r_idx.rows.is_empty(),
            "BM25 query should match at least 1 row: `{tmpl}`"
        );
        for (rank, (a, b)) in r_idx.rows.iter().zip(r_pln.rows.iter()).enumerate() {
            assert_eq!(
                a[0], b[0],
                "BM25 Id mismatch at rank {rank} for `{tmpl}`: idx={a:?} vs plain={b:?}"
            );
            let sa = a[1].as_f64().unwrap();
            let sb = b[1].as_f64().unwrap();
            assert!(
                (sa - sb).abs() < 1e-9,
                "BM25 score mismatch at rank {rank} for `{tmpl}`: idx={sa} vs plain={sb}"
            );
        }
    }

    let io_stats = db.custom_tables().table_ctidx_io_stats("logs_idx").unwrap();
    assert!(
        io_stats.range_gets > 0,
        "expected CTIX1 V3 Range-GETs to be exercised across parity queries, got {io_stats:?}"
    );
}

// =============================================================================
// 4. ClickBench Verbatim DDL & Representative Q0–Q42 End-to-End Test
// =============================================================================

struct HitRowSpec<'a> {
    watch_id: i64,
    counter_id: i64,
    event_date: &'a str,
    event_time: &'a str,
    user_id: i64,
    region_id: i64,
    client_ip: i64,
    adv_engine_id: i64,
    search_engine_id: i64,
    trafic_source_id: i64,
    is_refresh: i64,
    dont_count_hits: i64,
    resolution_width: i64,
    window_client_width: i64,
    window_client_height: i64,
    search_phrase: &'a str,
    title: &'a str,
    url: &'a str,
    referer: &'a str,
    url_hash: i64,
    referer_hash: i64,
}

impl HitRowSpec<'_> {
    fn to_row(&self) -> BTreeMap<String, JsonValue> {
        let mut r = BTreeMap::new();
        r.insert("WatchID".into(), JsonValue::Int(self.watch_id));
        r.insert("JavaEnable".into(), JsonValue::Int(1));
        r.insert("Title".into(), JsonValue::String(self.title.into()));
        r.insert("GoodEvent".into(), JsonValue::Int(1));
        r.insert(
            "EventTime".into(),
            JsonValue::String(self.event_time.into()),
        );
        r.insert(
            "EventDate".into(),
            JsonValue::String(self.event_date.into()),
        );
        r.insert("CounterID".into(), JsonValue::Int(self.counter_id));
        r.insert("ClientIP".into(), JsonValue::Int(self.client_ip));
        r.insert("RegionID".into(), JsonValue::Int(self.region_id));
        r.insert("UserID".into(), JsonValue::Int(self.user_id));
        r.insert("CounterClass".into(), JsonValue::Int(0));
        r.insert("OS".into(), JsonValue::Int(42));
        r.insert("UserAgent".into(), JsonValue::Int(7));
        r.insert("URL".into(), JsonValue::String(self.url.into()));
        r.insert("Referer".into(), JsonValue::String(self.referer.into()));
        r.insert("IsRefresh".into(), JsonValue::Int(self.is_refresh));
        r.insert("RefererCategoryID".into(), JsonValue::Int(0));
        r.insert("RefererRegionID".into(), JsonValue::Int(self.region_id));
        r.insert("URLCategoryID".into(), JsonValue::Int(0));
        r.insert("URLRegionID".into(), JsonValue::Int(self.region_id));
        r.insert(
            "ResolutionWidth".into(),
            JsonValue::Int(self.resolution_width),
        );
        r.insert("ResolutionHeight".into(), JsonValue::Int(1080));
        r.insert("ResolutionDepth".into(), JsonValue::Int(24));
        r.insert("FlashMajor".into(), JsonValue::Int(11));
        r.insert("FlashMinor".into(), JsonValue::Int(0));
        r.insert("FlashMinor2".into(), JsonValue::String(String::new()));
        r.insert("NetMajor".into(), JsonValue::Int(0));
        r.insert("NetMinor".into(), JsonValue::Int(0));
        r.insert("UserAgentMajor".into(), JsonValue::Int(28));
        r.insert("UserAgentMinor".into(), JsonValue::String("0".into()));
        r.insert("CookieEnable".into(), JsonValue::Int(1));
        r.insert("JavascriptEnable".into(), JsonValue::Int(1));
        r.insert("IsMobile".into(), JsonValue::Int(0));
        r.insert("MobilePhone".into(), JsonValue::Int(0));
        r.insert("MobilePhoneModel".into(), JsonValue::String(String::new()));
        r.insert("Params".into(), JsonValue::String(String::new()));
        r.insert("IPNetworkID".into(), JsonValue::Int(0));
        r.insert(
            "TraficSourceID".into(),
            JsonValue::Int(self.trafic_source_id),
        );
        r.insert(
            "SearchEngineID".into(),
            JsonValue::Int(self.search_engine_id),
        );
        r.insert(
            "SearchPhrase".into(),
            JsonValue::String(self.search_phrase.into()),
        );
        r.insert("AdvEngineID".into(), JsonValue::Int(self.adv_engine_id));
        r.insert("IsArtifical".into(), JsonValue::Int(0));
        r.insert(
            "WindowClientWidth".into(),
            JsonValue::Int(self.window_client_width),
        );
        r.insert(
            "WindowClientHeight".into(),
            JsonValue::Int(self.window_client_height),
        );
        r.insert("ClientTimeZone".into(), JsonValue::Int(240));
        r.insert(
            "ClientEventTime".into(),
            JsonValue::String(self.event_time.into()),
        );
        r.insert("SilverlightVersion1".into(), JsonValue::Int(0));
        r.insert("SilverlightVersion2".into(), JsonValue::Int(0));
        r.insert("SilverlightVersion3".into(), JsonValue::Int(0));
        r.insert("SilverlightVersion4".into(), JsonValue::Int(0));
        r.insert("PageCharset".into(), JsonValue::String("utf-8".into()));
        r.insert("CodeVersion".into(), JsonValue::Int(1));
        r.insert("IsLink".into(), JsonValue::Int(0));
        r.insert("IsDownload".into(), JsonValue::Int(0));
        r.insert("IsNotBounce".into(), JsonValue::Int(1));
        r.insert("FUniqID".into(), JsonValue::Int(self.watch_id));
        r.insert("OriginalURL".into(), JsonValue::String(self.url.into()));
        r.insert("HID".into(), JsonValue::Int(1));
        r.insert("IsOldCounter".into(), JsonValue::Int(0));
        r.insert("IsEvent".into(), JsonValue::Int(0));
        r.insert("IsParameter".into(), JsonValue::Int(0));
        r.insert(
            "DontCountHits".into(),
            JsonValue::Int(self.dont_count_hits),
        );
        r.insert("WithHash".into(), JsonValue::Int(0));
        r.insert("HitColor".into(), JsonValue::String("R".into()));
        r.insert(
            "LocalEventTime".into(),
            JsonValue::String(self.event_time.into()),
        );
        r.insert("Age".into(), JsonValue::Int(30));
        r.insert("Sex".into(), JsonValue::Int(0));
        r.insert("Income".into(), JsonValue::Int(0));
        r.insert("Interests".into(), JsonValue::Int(0));
        r.insert("Robotness".into(), JsonValue::Int(0));
        r.insert("RemoteIP".into(), JsonValue::Int(self.client_ip));
        r.insert("WindowName".into(), JsonValue::Int(0));
        r.insert("OpenerName".into(), JsonValue::Int(0));
        r.insert("HistoryLength".into(), JsonValue::Int(1));
        r.insert("BrowserLanguage".into(), JsonValue::String("ru".into()));
        r.insert("BrowserCountry".into(), JsonValue::String("RU".into()));
        r.insert("SocialNetwork".into(), JsonValue::String(String::new()));
        r.insert("SocialAction".into(), JsonValue::String(String::new()));
        r.insert("HTTPError".into(), JsonValue::Int(200));
        r.insert("SendTiming".into(), JsonValue::Int(0));
        r.insert("DNSTiming".into(), JsonValue::Int(0));
        r.insert("ConnectTiming".into(), JsonValue::Int(0));
        r.insert("ResponseStartTiming".into(), JsonValue::Int(0));
        r.insert("ResponseEndTiming".into(), JsonValue::Int(0));
        r.insert("FetchTiming".into(), JsonValue::Int(0));
        r.insert("SocialSourceNetworkID".into(), JsonValue::Int(0));
        r.insert("SocialSourcePage".into(), JsonValue::String(String::new()));
        r.insert("ParamPrice".into(), JsonValue::Int(0));
        r.insert("ParamOrderID".into(), JsonValue::String(String::new()));
        r.insert("ParamCurrency".into(), JsonValue::String(String::new()));
        r.insert("ParamCurrencyID".into(), JsonValue::Int(0));
        r.insert(
            "OpenstatServiceName".into(),
            JsonValue::String(String::new()),
        );
        r.insert(
            "OpenstatCampaignID".into(),
            JsonValue::String(String::new()),
        );
        r.insert("OpenstatAdID".into(), JsonValue::String(String::new()));
        r.insert("OpenstatSourceID".into(), JsonValue::String(String::new()));
        r.insert("UTMSource".into(), JsonValue::String(String::new()));
        r.insert("UTMMedium".into(), JsonValue::String(String::new()));
        r.insert("UTMCampaign".into(), JsonValue::String(String::new()));
        r.insert("UTMContent".into(), JsonValue::String(String::new()));
        r.insert("UTMTerm".into(), JsonValue::String(String::new()));
        r.insert("FromTag".into(), JsonValue::String(String::new()));
        r.insert("HasGCLID".into(), JsonValue::Int(0));
        r.insert("RefererHash".into(), JsonValue::Int(self.referer_hash));
        r.insert("URLHash".into(), JsonValue::Int(self.url_hash));
        r.insert("CLID".into(), JsonValue::Int(0));
        r
    }
}

#[test]
fn test_clickbench_ddl_and_queries_end_to_end() {
    let (db, _tmp) = open_db("clickbench_e2e", false);

    // Verbatim ClickBench 105-column DDL with TIMESTAMP, bare CHAR, SMALLINT, INTEGER, BIGINT,
    // DATE, TEXT, VARCHAR(255), and inline PRIMARY KEY without explicit ORDER BY or ENGINE.
    db.query(
        "CREATE TABLE hits ( \
            WatchID BIGINT NOT NULL, \
            JavaEnable SMALLINT NOT NULL, \
            Title TEXT NOT NULL, \
            GoodEvent SMALLINT NOT NULL, \
            EventTime TIMESTAMP NOT NULL, \
            EventDate DATE NOT NULL, \
            CounterID INTEGER NOT NULL, \
            ClientIP INTEGER NOT NULL, \
            RegionID INTEGER NOT NULL, \
            UserID BIGINT NOT NULL, \
            CounterClass SMALLINT NOT NULL, \
            OS SMALLINT NOT NULL, \
            UserAgent SMALLINT NOT NULL, \
            URL TEXT NOT NULL, \
            Referer TEXT NOT NULL, \
            IsRefresh SMALLINT NOT NULL, \
            RefererCategoryID SMALLINT NOT NULL, \
            RefererRegionID INTEGER NOT NULL, \
            URLCategoryID SMALLINT NOT NULL, \
            URLRegionID INTEGER NOT NULL, \
            ResolutionWidth SMALLINT NOT NULL, \
            ResolutionHeight SMALLINT NOT NULL, \
            ResolutionDepth SMALLINT NOT NULL, \
            FlashMajor SMALLINT NOT NULL, \
            FlashMinor SMALLINT NOT NULL, \
            FlashMinor2 TEXT NOT NULL, \
            NetMajor SMALLINT NOT NULL, \
            NetMinor SMALLINT NOT NULL, \
            UserAgentMajor SMALLINT NOT NULL, \
            UserAgentMinor VARCHAR(255) NOT NULL, \
            CookieEnable SMALLINT NOT NULL, \
            JavascriptEnable SMALLINT NOT NULL, \
            IsMobile SMALLINT NOT NULL, \
            MobilePhone SMALLINT NOT NULL, \
            MobilePhoneModel TEXT NOT NULL, \
            Params TEXT NOT NULL, \
            IPNetworkID INTEGER NOT NULL, \
            TraficSourceID SMALLINT NOT NULL, \
            SearchEngineID SMALLINT NOT NULL, \
            SearchPhrase TEXT NOT NULL, \
            AdvEngineID SMALLINT NOT NULL, \
            IsArtifical SMALLINT NOT NULL, \
            WindowClientWidth SMALLINT NOT NULL, \
            WindowClientHeight SMALLINT NOT NULL, \
            ClientTimeZone SMALLINT NOT NULL, \
            ClientEventTime TIMESTAMP NOT NULL, \
            SilverlightVersion1 SMALLINT NOT NULL, \
            SilverlightVersion2 SMALLINT NOT NULL, \
            SilverlightVersion3 INTEGER NOT NULL, \
            SilverlightVersion4 SMALLINT NOT NULL, \
            PageCharset TEXT NOT NULL, \
            CodeVersion INTEGER NOT NULL, \
            IsLink SMALLINT NOT NULL, \
            IsDownload SMALLINT NOT NULL, \
            IsNotBounce SMALLINT NOT NULL, \
            FUniqID BIGINT NOT NULL, \
            OriginalURL TEXT NOT NULL, \
            HID INTEGER NOT NULL, \
            IsOldCounter SMALLINT NOT NULL, \
            IsEvent SMALLINT NOT NULL, \
            IsParameter SMALLINT NOT NULL, \
            DontCountHits SMALLINT NOT NULL, \
            WithHash SMALLINT NOT NULL, \
            HitColor CHAR NOT NULL, \
            LocalEventTime TIMESTAMP NOT NULL, \
            Age SMALLINT NOT NULL, \
            Sex SMALLINT NOT NULL, \
            Income SMALLINT NOT NULL, \
            Interests SMALLINT NOT NULL, \
            Robotness SMALLINT NOT NULL, \
            RemoteIP INTEGER NOT NULL, \
            WindowName INTEGER NOT NULL, \
            OpenerName INTEGER NOT NULL, \
            HistoryLength SMALLINT NOT NULL, \
            BrowserLanguage TEXT NOT NULL, \
            BrowserCountry TEXT NOT NULL, \
            SocialNetwork TEXT NOT NULL, \
            SocialAction TEXT NOT NULL, \
            HTTPError SMALLINT NOT NULL, \
            SendTiming INTEGER NOT NULL, \
            DNSTiming INTEGER NOT NULL, \
            ConnectTiming INTEGER NOT NULL, \
            ResponseStartTiming INTEGER NOT NULL, \
            ResponseEndTiming INTEGER NOT NULL, \
            FetchTiming INTEGER NOT NULL, \
            SocialSourceNetworkID SMALLINT NOT NULL, \
            SocialSourcePage TEXT NOT NULL, \
            ParamPrice BIGINT NOT NULL, \
            ParamOrderID TEXT NOT NULL, \
            ParamCurrency TEXT NOT NULL, \
            ParamCurrencyID SMALLINT NOT NULL, \
            OpenstatServiceName TEXT NOT NULL, \
            OpenstatCampaignID TEXT NOT NULL, \
            OpenstatAdID TEXT NOT NULL, \
            OpenstatSourceID TEXT NOT NULL, \
            UTMSource TEXT NOT NULL, \
            UTMMedium TEXT NOT NULL, \
            UTMCampaign TEXT NOT NULL, \
            UTMContent TEXT NOT NULL, \
            UTMTerm TEXT NOT NULL, \
            FromTag TEXT NOT NULL, \
            HasGCLID SMALLINT NOT NULL, \
            RefererHash BIGINT NOT NULL, \
            URLHash BIGINT NOT NULL, \
            CLID INTEGER NOT NULL, \
            PRIMARY KEY (CounterID, EventDate, UserID, EventTime, WatchID) \
        )",
    )
    .expect("verbatim ClickBench DDL must parse & create custom MergeTree table");

    // Verify describe_table promoted inline PRIMARY KEY into order_by and mapped SQL types!
    let schema = db.custom_tables().describe_table("hits").unwrap();
    assert_eq!(schema.columns.len(), 105);
    assert_eq!(
        schema.order_by,
        vec!["CounterID", "EventDate", "UserID", "EventTime", "WatchID"]
    );
    assert_eq!(
        schema.primary_key,
        vec!["CounterID", "EventDate", "UserID", "EventTime", "WatchID"]
    );
    let col_ty = |name: &str| {
        schema
            .columns
            .iter()
            .find(|c| c.name == name)
            .unwrap_or_else(|| panic!("missing column {name}"))
            .col_type
            .clone()
    };
    assert_eq!(col_ty("EventTime"), CustomColType::DateTime64(6));
    assert_eq!(col_ty("EventDate"), CustomColType::Date);
    assert_eq!(col_ty("HitColor"), CustomColType::String);
    assert_eq!(col_ty("ResolutionWidth"), CustomColType::Int16);
    assert_eq!(col_ty("CounterID"), CustomColType::Int64);
    assert_eq!(col_ty("WatchID"), CustomColType::Int64);

    // > 2^53 identifiers so IEEE-754 precision pitfalls are also tested end-to-end.
    const BIG_U1: i64 = 9_007_199_254_740_993;
    const BIG_U2: i64 = 9_007_199_254_740_995;
    const BIG_U3: i64 = 9_007_199_254_740_997;
    const BIG_U4: i64 = 9_007_199_254_740_999;
    const BIG_URL_H1: i64 = 9_100_000_000_000_001;
    const BIG_URL_H2: i64 = 9_100_000_000_000_002;
    const BIG_REF_H1: i64 = 9_200_000_000_000_001;
    const BIG_REF_H2: i64 = 9_200_000_000_000_002;
    const BIG_WBASE: i64 = 9_300_000_000_000_000;

    let specs = [
        // Segment 1 (rows 0..5)
        HitRowSpec {
            watch_id: BIG_WBASE + 1,
            counter_id: 62,
            event_date: "2013-07-14",
            event_time: "2013-07-14 20:38:05",
            user_id: BIG_U1,
            region_id: 229,
            client_ip: 500,
            adv_engine_id: 0,
            search_engine_id: 0,
            trafic_source_id: -1,
            is_refresh: 0,
            dont_count_hits: 0,
            resolution_width: 1920,
            window_client_width: 1200,
            window_client_height: 800,
            search_phrase: "rust",
            title: "Google Новости",
            url: "https://news.example.org/главная",
            referer: "https://www.google.com/search?q=1",
            url_hash: BIG_URL_H1,
            referer_hash: BIG_REF_H1,
        },
        HitRowSpec {
            watch_id: BIG_WBASE + 2,
            counter_id: 62,
            event_date: "2013-07-14",
            event_time: "2013-07-14 20:38:20",
            user_id: BIG_U1,
            region_id: 229,
            client_ip: 500,
            adv_engine_id: 0,
            search_engine_id: 0,
            trafic_source_id: -1,
            is_refresh: 0,
            dont_count_hits: 0,
            resolution_width: 1920,
            window_client_width: 1200,
            window_client_height: 800,
            search_phrase: "rust",
            title: "Google Поиск",
            url: "https://news.example.org/главная",
            referer: "http://google.com/other",
            url_hash: BIG_URL_H1,
            referer_hash: BIG_REF_H1,
        },
        HitRowSpec {
            watch_id: BIG_WBASE + 3,
            counter_id: 62,
            event_date: "2013-07-14",
            event_time: "2013-07-14 20:38:40",
            user_id: BIG_U1,
            region_id: 229,
            client_ip: 500,
            adv_engine_id: 0,
            search_engine_id: 0,
            trafic_source_id: 6,
            is_refresh: 0,
            dont_count_hits: 0,
            resolution_width: 1920,
            window_client_width: 1200,
            window_client_height: 800,
            search_phrase: "rust",
            title: "Google Docs",
            url: "https://docs.google.com/sheet",
            referer: "https://www.google.com/search?q=2",
            url_hash: BIG_URL_H1,
            referer_hash: BIG_REF_H1,
        },
        HitRowSpec {
            watch_id: BIG_WBASE + 4,
            counter_id: 62,
            event_date: "2013-07-14",
            event_time: "2013-07-14 20:39:05",
            user_id: BIG_U2,
            region_id: 229,
            client_ip: 500,
            adv_engine_id: 0,
            search_engine_id: 1,
            trafic_source_id: 6,
            is_refresh: 0,
            dont_count_hits: 0,
            resolution_width: 1280,
            window_client_width: 1024,
            window_client_height: 768,
            search_phrase: "поиск",
            title: "Яндекс Поиск",
            url: "https://яндекс.рф/каталог",
            referer: "https://яндекс.рф/поиск?q=1",
            url_hash: BIG_URL_H1,
            referer_hash: BIG_REF_H1,
        },
        HitRowSpec {
            watch_id: BIG_WBASE + 5,
            counter_id: 62,
            event_date: "2013-07-14",
            event_time: "2013-07-14 20:39:15",
            user_id: BIG_U2,
            region_id: 100,
            client_ip: 600,
            adv_engine_id: 2,
            search_engine_id: 0,
            trafic_source_id: -1,
            is_refresh: 0,
            dont_count_hits: 0,
            resolution_width: 1280,
            window_client_width: 1024,
            window_client_height: 768,
            search_phrase: "поиск",
            title: "Google Карты",
            url: "https://maps.example.org/m",
            referer: "http://яндекс.рф/поиск?q=2",
            url_hash: BIG_URL_H2,
            referer_hash: BIG_REF_H2,
        },
        // Segment 2 (rows 5..10) — note r5 shares EventTime 20:39:15 with r4 to exercise Q26 tie-break!
        HitRowSpec {
            watch_id: BIG_WBASE + 6,
            counter_id: 62,
            event_date: "2013-07-14",
            event_time: "2013-07-14 20:39:15",
            user_id: BIG_U2,
            region_id: 100,
            client_ip: 600,
            adv_engine_id: 0,
            search_engine_id: 0,
            trafic_source_id: -1,
            is_refresh: 0,
            dont_count_hits: 0,
            resolution_width: 1024,
            window_client_width: 800,
            window_client_height: 600,
            search_phrase: "db",
            title: "TrajectDB",
            url: "https://news.example.org/главная",
            referer: "https://www.google.com/search?q=1",
            url_hash: BIG_URL_H1,
            referer_hash: BIG_REF_H1,
        },
        HitRowSpec {
            watch_id: BIG_WBASE + 7,
            counter_id: 62,
            event_date: "2013-07-14",
            event_time: "2013-07-14 20:39:45",
            user_id: BIG_U3,
            region_id: 100,
            client_ip: 600,
            adv_engine_id: 0,
            search_engine_id: 0,
            trafic_source_id: 6,
            is_refresh: 0,
            dont_count_hits: 0,
            resolution_width: 1024,
            window_client_width: 800,
            window_client_height: 600,
            search_phrase: "",
            title: "Empty Query",
            url: "https://site.org/google/page",
            referer: "http://www./edge",
            url_hash: BIG_URL_H2,
            referer_hash: BIG_REF_H1,
        },
        HitRowSpec {
            watch_id: BIG_WBASE + 8,
            counter_id: 62,
            event_date: "2013-07-14",
            event_time: "2013-07-14 20:40:10",
            user_id: BIG_U3,
            region_id: 300,
            client_ip: 700,
            adv_engine_id: 1,
            search_engine_id: 0,
            trafic_source_id: 3,
            is_refresh: 0,
            dont_count_hits: 0,
            resolution_width: 800,
            window_client_width: 800,
            window_client_height: 600,
            search_phrase: "db",
            title: "Google Cloud",
            url: "https://cloud.example.org/google",
            referer: "https://яндекс.рф/поиск?q=3",
            url_hash: BIG_URL_H1,
            referer_hash: BIG_REF_H2,
        },
        HitRowSpec {
            watch_id: BIG_WBASE + 9,
            counter_id: 62,
            event_date: "2013-07-15",
            event_time: "2013-07-15 12:41:05",
            user_id: BIG_U1,
            region_id: 229,
            client_ip: 500,
            adv_engine_id: 0,
            search_engine_id: 0,
            trafic_source_id: -1,
            is_refresh: 1,
            dont_count_hits: 0,
            resolution_width: 1920,
            window_client_width: 1200,
            window_client_height: 800,
            search_phrase: "rust",
            title: "Refresh Hit",
            url: "https://news.example.org/главная",
            referer: "https://www.google.com/r",
            url_hash: BIG_URL_H1,
            referer_hash: BIG_REF_H1,
        },
        HitRowSpec {
            watch_id: BIG_WBASE + 10,
            counter_id: 62,
            event_date: "2013-07-15",
            event_time: "2013-07-15 12:41:20",
            user_id: BIG_U4,
            region_id: 300,
            client_ip: 800,
            adv_engine_id: 0,
            search_engine_id: 0,
            trafic_source_id: 6,
            is_refresh: 0,
            dont_count_hits: 1,
            resolution_width: 1600,
            window_client_width: 1440,
            window_client_height: 900,
            search_phrase: "",
            title: "DontCount",
            url: "https://example.org/skip",
            referer: "",
            url_hash: BIG_URL_H2,
            referer_hash: BIG_REF_H2,
        },
        // Unflushed memtable (rows 10..12)
        HitRowSpec {
            watch_id: BIG_WBASE + 11,
            counter_id: 99,
            event_date: "2013-07-01",
            event_time: "2013-07-14 20:40:25",
            user_id: BIG_U4,
            region_id: 100,
            client_ip: 700,
            adv_engine_id: 3,
            search_engine_id: 0,
            trafic_source_id: -1,
            is_refresh: 0,
            dont_count_hits: 0,
            resolution_width: 1440,
            window_client_width: 1280,
            window_client_height: 720,
            search_phrase: "click",
            title: "Other Counter",
            url: "https://other.org/a",
            referer: "not_a_url",
            url_hash: BIG_URL_H2,
            referer_hash: BIG_REF_H2,
        },
        HitRowSpec {
            watch_id: BIG_WBASE + 12,
            counter_id: 99,
            event_date: "2013-07-31",
            event_time: "2013-07-14 20:40:40",
            user_id: BIG_U1,
            region_id: 229,
            client_ip: 500,
            adv_engine_id: 0,
            search_engine_id: 0,
            trafic_source_id: 6,
            is_refresh: 0,
            dont_count_hits: 0,
            resolution_width: 1440,
            window_client_width: 1280,
            window_client_height: 720,
            search_phrase: "",
            title: "Month End",
            url: "https://other.org/b",
            referer: "",
            url_hash: BIG_URL_H2,
            referer_hash: BIG_REF_H2,
        },
    ];

    let rows: Vec<BTreeMap<String, JsonValue>> = specs.iter().map(HitRowSpec::to_row).collect();
    db.custom_tables()
        .insert_rows("hits", rows[..5].to_vec())
        .unwrap();
    db.custom_tables().flush_table("hits").unwrap();
    db.custom_tables()
        .insert_rows("hits", rows[5..10].to_vec())
        .unwrap();
    db.custom_tables().flush_table("hits").unwrap();
    db.custom_tables()
        .insert_rows("hits", rows[10..].to_vec())
        .unwrap();

    // Confirm multi-segment layout (2 flushed .ctseg segments + 2 memtable rows)!
    assert_eq!(
        db.custom_tables().table_disk_stats("hits").unwrap().segment_count,
        2
    );

    // Q0: SELECT COUNT(*) FROM hits
    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM hits"), 12);

    // Q3: SELECT AVG(UserID) FROM hits
    let q3 = db.query("SELECT AVG(UserID) FROM hits").unwrap();
    let expected_avg_uid = specs.iter().map(|s| s.user_id as i128).sum::<i128>() as f64 / 12.0;
    assert_f64_close(
        &q3.rows[0][0],
        expected_avg_uid,
        expected_avg_uid.abs() * 1e-12,
        "Q3 AVG(UserID)",
    );

    // Q4: SELECT COUNT(DISTINCT UserID) FROM hits
    assert_eq!(query_i64(&db, "SELECT COUNT(DISTINCT UserID) FROM hits"), 4);

    // Q5: SELECT COUNT(DISTINCT SearchPhrase) FROM hits
    assert_eq!(
        query_i64(&db, "SELECT COUNT(DISTINCT SearchPhrase) FROM hits"),
        5
    );

    // Q6: SELECT MIN(EventDate), MAX(EventDate) FROM hits
    assert_eq!(
        db.query("SELECT MIN(EventDate), MAX(EventDate) FROM hits")
            .unwrap()
            .rows,
        vec![vec![
            JsonValue::String("2013-07-01".into()),
            JsonValue::String("2013-07-31".into()),
        ]]
    );

    // Q8: SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID ORDER BY u DESC, RegionID ASC LIMIT 10
    assert_eq!(
        db.query(
            "SELECT RegionID, COUNT(DISTINCT UserID) AS u \
             FROM hits GROUP BY RegionID ORDER BY u DESC, RegionID ASC LIMIT 10",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::Int(100), JsonValue::Int(3)],
            vec![JsonValue::Int(229), JsonValue::Int(2)],
            vec![JsonValue::Int(300), JsonValue::Int(2)],
        ]
    );

    // Q9: RegionID multi-aggregate + COUNT(DISTINCT UserID)
    let q9 = db
        .query(
            "SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), COUNT(DISTINCT UserID) \
             FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10",
        )
        .unwrap();
    assert_eq!(q9.rows.len(), 3);
    assert_eq!(q9.rows[0][0], JsonValue::Int(229));
    assert_eq!(q9.rows[0][1], JsonValue::Int(0));
    assert_eq!(q9.rows[0][2], JsonValue::Int(6));
    assert_f64_close(&q9.rows[0][3], 10_400.0 / 6.0, 1e-9, "Q9 Region 229 AVG");
    assert_eq!(q9.rows[0][4], JsonValue::Int(2));
    assert_eq!(q9.rows[1][0], JsonValue::Int(100));
    assert_eq!(q9.rows[1][1], JsonValue::Int(5));
    assert_eq!(q9.rows[1][2], JsonValue::Int(4));
    assert_f64_close(&q9.rows[1][3], 1192.0, 1e-9, "Q9 Region 100 AVG");
    assert_eq!(q9.rows[1][4], JsonValue::Int(3));
    assert_eq!(q9.rows[2][0], JsonValue::Int(300));
    assert_eq!(q9.rows[2][1], JsonValue::Int(1));
    assert_eq!(q9.rows[2][2], JsonValue::Int(2));
    assert_f64_close(&q9.rows[2][3], 1200.0, 1e-9, "Q9 Region 300 AVG");
    assert_eq!(q9.rows[2][4], JsonValue::Int(2));

    // Q12: Top SearchPhrase
    assert_eq!(
        db.query(
            "SELECT SearchPhrase, COUNT(*) AS c FROM hits \
             WHERE SearchPhrase <> '' GROUP BY SearchPhrase \
             ORDER BY c DESC, SearchPhrase ASC LIMIT 10",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::String("rust".into()), JsonValue::Int(4)],
            vec![JsonValue::String("db".into()), JsonValue::Int(2)],
            vec![JsonValue::String("поиск".into()), JsonValue::Int(2)],
            vec![JsonValue::String("click".into()), JsonValue::Int(1)],
        ]
    );

    // Q16: Top UserID
    assert_eq!(
        db.query(
            "SELECT UserID, COUNT(*) AS c FROM hits \
             GROUP BY UserID ORDER BY c DESC, UserID ASC LIMIT 10",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::Int(BIG_U1), JsonValue::Int(5)],
            vec![JsonValue::Int(BIG_U2), JsonValue::Int(3)],
            vec![JsonValue::Int(BIG_U3), JsonValue::Int(2)],
            vec![JsonValue::Int(BIG_U4), JsonValue::Int(2)],
        ]
    );

    // Q17: Unordered GROUP BY + LIMIT & ordered 2-key GROUP BY
    let q17_unord = db
        .query("SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase LIMIT 3")
        .unwrap();
    assert_eq!(q17_unord.rows.len(), 3);
    assert_eq!(
        db.query(
            "SELECT UserID, SearchPhrase, COUNT(*) AS c FROM hits \
             GROUP BY UserID, SearchPhrase ORDER BY c DESC, UserID ASC, SearchPhrase ASC LIMIT 3",
        )
        .unwrap()
        .rows,
        vec![
            vec![
                JsonValue::Int(BIG_U1),
                JsonValue::String("rust".into()),
                JsonValue::Int(4),
            ],
            vec![
                JsonValue::Int(BIG_U2),
                JsonValue::String("поиск".into()),
                JsonValue::Int(2),
            ],
            vec![
                JsonValue::Int(BIG_U1),
                JsonValue::String(String::new()),
                JsonValue::Int(1),
            ],
        ]
    );

    // Q18: UserID + EXTRACT(MINUTE FROM EventTime) + SearchPhrase
    assert_eq!(
        db.query(
            "SELECT UserID, EXTRACT(MINUTE FROM EventTime) AS m, SearchPhrase, COUNT(*) AS c \
             FROM hits GROUP BY UserID, m, SearchPhrase \
             ORDER BY c DESC, UserID ASC, m ASC LIMIT 3",
        )
        .unwrap()
        .rows,
        vec![
            vec![
                JsonValue::Int(BIG_U1),
                JsonValue::Int(38),
                JsonValue::String("rust".into()),
                JsonValue::Int(3),
            ],
            vec![
                JsonValue::Int(BIG_U2),
                JsonValue::Int(39),
                JsonValue::String("поиск".into()),
                JsonValue::Int(2),
            ],
            vec![
                JsonValue::Int(BIG_U1),
                JsonValue::Int(40),
                JsonValue::String(String::new()),
                JsonValue::Int(1),
            ],
        ]
    );

    // Q19: Exact point lookup on > 2^53 UserID
    assert_eq!(
        db.query(&format!("SELECT UserID FROM hits WHERE UserID = {BIG_U2}"))
            .unwrap()
            .rows,
        vec![
            vec![JsonValue::Int(BIG_U2)],
            vec![JsonValue::Int(BIG_U2)],
            vec![JsonValue::Int(BIG_U2)],
        ]
    );

    // Q20: LIKE '%google%'
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%'"),
        3
    );

    // Q22: Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> ''
    assert_eq!(
        db.query(
            "SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c, COUNT(DISTINCT UserID) \
             FROM hits \
             WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '' \
             GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase ASC LIMIT 10",
        )
        .unwrap()
        .rows,
        vec![
            vec![
                JsonValue::String("rust".into()),
                JsonValue::String("https://news.example.org/главная".into()),
                JsonValue::String("Google Новости".into()),
                JsonValue::Int(2),
                JsonValue::Int(1),
            ],
            vec![
                JsonValue::String("db".into()),
                JsonValue::String("https://cloud.example.org/google".into()),
                JsonValue::String("Google Cloud".into()),
                JsonValue::Int(1),
                JsonValue::Int(1),
            ],
            vec![
                JsonValue::String("поиск".into()),
                JsonValue::String("https://maps.example.org/m".into()),
                JsonValue::String("Google Карты".into()),
                JsonValue::Int(1),
                JsonValue::Int(1),
            ],
        ]
    );

    // Q23: Wide 105-column SELECT * WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10
    let q23 = db
        .query("SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10")
        .unwrap();
    assert_eq!(q23.columns.len(), 105);
    assert_eq!(q23.rows.len(), 3);
    let q23_watch_ids: Vec<&JsonValue> = q23.rows.iter().map(|r| &r[0]).collect();
    assert_eq!(
        q23_watch_ids,
        vec![
            &JsonValue::Int(BIG_WBASE + 3),
            &JsonValue::Int(BIG_WBASE + 7),
            &JsonValue::Int(BIG_WBASE + 8),
        ]
    );

    // Q24: ORDER BY EventTime LIMIT 4
    assert_eq!(
        db.query(
            "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 4",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::String("rust".into())],
            vec![JsonValue::String("rust".into())],
            vec![JsonValue::String("rust".into())],
            vec![JsonValue::String("поиск".into())],
        ]
    );

    // Q25: ORDER BY SearchPhrase LIMIT 5
    assert_eq!(
        db.query(
            "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY SearchPhrase LIMIT 5",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::String("click".into())],
            vec![JsonValue::String("db".into())],
            vec![JsonValue::String("db".into())],
            vec![JsonValue::String("rust".into())],
            vec![JsonValue::String("rust".into())],
        ]
    );

    // Q26: Multi-column Top-K ORDER BY EventTime, SearchPhrase LIMIT 6 (breaks T4 tie: "db" < "поиск"!)
    assert_eq!(
        db.query(
            "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' \
             ORDER BY EventTime, SearchPhrase LIMIT 6",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::String("rust".into())],
            vec![JsonValue::String("rust".into())],
            vec![JsonValue::String("rust".into())],
            vec![JsonValue::String("поиск".into())],
            vec![JsonValue::String("db".into())],
            vec![JsonValue::String("поиск".into())],
        ]
    );

    // Q27: CounterID HAVING + AVG(STRLEN(URL)) with Cyrillic UTF-8 byte lengths
    let q27 = db
        .query(
            "SELECT CounterID, AVG(STRLEN(URL)) AS l, COUNT(*) AS c \
             FROM hits WHERE URL <> '' GROUP BY CounterID HAVING COUNT(*) > 5 \
             ORDER BY l DESC LIMIT 25",
        )
        .unwrap();
    let expected_c62_avg_url_bytes = specs
        .iter()
        .filter(|s| s.counter_id == 62)
        .map(|s| s.url.len())
        .sum::<usize>() as f64
        / 10.0;
    assert_eq!(q27.rows.len(), 1);
    assert_eq!(q27.rows[0][0], JsonValue::Int(62));
    assert_f64_close(
        &q27.rows[0][1],
        expected_c62_avg_url_bytes,
        1e-9,
        "Q27 AVG(STRLEN(URL))",
    );
    assert_f64_close(&q27.rows[0][1], 33.5, 1e-9, "Q27 exact 33.5");
    assert_eq!(q27.rows[0][2], JsonValue::Int(10));

    // Q28: REGEXP_REPLACE domain key + HAVING + AVG(STRLEN(Referer)) + MIN(Referer) (Cyrillic + ASCII)
    let q28 = db
        .query(
            "SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, \
                AVG(STRLEN(Referer)) AS l, COUNT(*) AS c, MIN(Referer) \
             FROM hits WHERE Referer <> '' GROUP BY k HAVING COUNT(*) > 1 \
             ORDER BY l DESC LIMIT 25",
        )
        .unwrap();
    assert_eq!(q28.rows.len(), 2);
    assert_eq!(q28.rows[0][0], JsonValue::String("яндекс.рф".into()));
    assert_f64_close(&q28.rows[0][1], 119.0 / 3.0, 1e-9, "Q28 yandex avg bytes");
    assert_eq!(q28.rows[0][2], JsonValue::Int(3));
    assert_eq!(
        q28.rows[0][3],
        JsonValue::String("http://яндекс.рф/поиск?q=2".into())
    );
    assert_eq!(q28.rows[1][0], JsonValue::String("google.com".into()));
    assert_f64_close(&q28.rows[1][1], 146.0 / 5.0, 1e-9, "Q28 google avg bytes");
    assert_eq!(q28.rows[1][2], JsonValue::Int(5));
    assert_eq!(
        q28.rows[1][3],
        JsonValue::String("http://google.com/other".into())
    );

    // Q29: 90x SUM(ResolutionWidth + 0..89)
    let q29_exprs: Vec<String> = (0..90)
        .map(|k| {
            if k == 0 {
                "SUM(ResolutionWidth)".to_string()
            } else {
                format!("SUM(ResolutionWidth + {k})")
            }
        })
        .collect();
    let q29 = db
        .query(&format!("SELECT {} FROM hits", q29_exprs.join(", ")))
        .unwrap();
    let base_res_sum: i64 = specs.iter().map(|s| s.resolution_width).sum();
    assert_eq!(base_res_sum, 17_568);
    assert_eq!(q29.rows.len(), 1);
    assert_eq!(q29.rows[0].len(), 90);
    for k in 0..90i64 {
        assert_eq!(
            q29.rows[0][k as usize],
            JsonValue::Int(base_res_sum + 12 * k),
            "Q29 SUM(ResolutionWidth + {k}) mismatch"
        );
    }

    // Q32: WatchID, ClientIP multi-agg
    let q32 = db
        .query(
            "SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) \
             FROM hits WHERE SearchPhrase <> '' \
             GROUP BY WatchID, ClientIP ORDER BY c DESC, WatchID ASC LIMIT 3",
        )
        .unwrap();
    assert_eq!(q32.rows.len(), 3);
    assert_eq!(q32.rows[0][0], JsonValue::Int(BIG_WBASE + 1));
    assert_eq!(q32.rows[0][1], JsonValue::Int(500));
    assert_eq!(q32.rows[0][2], JsonValue::Int(1));
    assert_eq!(q32.rows[0][3], JsonValue::Int(0));
    assert_f64_close(&q32.rows[0][4], 1920.0, 1e-9, "Q32 row0 avg");

    // Q33: Top URLs
    assert_eq!(
        db.query("SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC, URL ASC LIMIT 3")
            .unwrap()
            .rows,
        vec![
            vec![
                JsonValue::String("https://news.example.org/главная".into()),
                JsonValue::Int(4),
            ],
            vec![
                JsonValue::String("https://cloud.example.org/google".into()),
                JsonValue::Int(1),
            ],
            vec![
                JsonValue::String("https://docs.google.com/sheet".into()),
                JsonValue::Int(1),
            ],
        ]
    );

    // Q34: SELECT 1, URL, COUNT(*) GROUP BY 1, URL
    assert_eq!(
        db.query(
            "SELECT 1, URL, COUNT(*) AS c FROM hits \
             GROUP BY 1, URL ORDER BY c DESC, URL ASC LIMIT 2",
        )
        .unwrap()
        .rows,
        vec![
            vec![
                JsonValue::Int(1),
                JsonValue::String("https://news.example.org/главная".into()),
                JsonValue::Int(4),
            ],
            vec![
                JsonValue::Int(1),
                JsonValue::String("https://cloud.example.org/google".into()),
                JsonValue::Int(1),
            ],
        ]
    );

    // Q35: ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3
    assert_eq!(
        db.query(
            "SELECT ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, COUNT(*) AS c \
             FROM hits GROUP BY ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3 \
             ORDER BY c DESC, ClientIP ASC LIMIT 3",
        )
        .unwrap()
        .rows,
        vec![
            vec![
                JsonValue::Int(500),
                JsonValue::Int(499),
                JsonValue::Int(498),
                JsonValue::Int(497),
                JsonValue::Int(6),
            ],
            vec![
                JsonValue::Int(600),
                JsonValue::Int(599),
                JsonValue::Int(598),
                JsonValue::Int(597),
                JsonValue::Int(3),
            ],
            vec![
                JsonValue::Int(700),
                JsonValue::Int(699),
                JsonValue::Int(698),
                JsonValue::Int(697),
                JsonValue::Int(2),
            ],
        ]
    );

    // Q36: CounterID = 62 date-bounded PageViews
    assert_eq!(
        db.query(
            "SELECT URL, COUNT(*) AS PageViews FROM hits \
             WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' \
               AND DontCountHits = 0 AND IsRefresh = 0 AND URL <> '' \
             GROUP BY URL ORDER BY PageViews DESC, URL ASC LIMIT 3",
        )
        .unwrap()
        .rows,
        vec![
            vec![
                JsonValue::String("https://news.example.org/главная".into()),
                JsonValue::Int(3),
            ],
            vec![
                JsonValue::String("https://cloud.example.org/google".into()),
                JsonValue::Int(1),
            ],
            vec![
                JsonValue::String("https://docs.google.com/sheet".into()),
                JsonValue::Int(1),
            ],
        ]
    );

    // Q39: CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src
    let q39 = db
        .query(
            "SELECT TraficSourceID, SearchEngineID, AdvEngineID, \
                CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, \
                URL AS Dst, COUNT(*) AS PageViews \
             FROM hits \
             WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' \
               AND IsRefresh = 0 \
             GROUP BY TraficSourceID, SearchEngineID, AdvEngineID, Src, Dst \
             ORDER BY PageViews DESC, TraficSourceID ASC, Src ASC, Dst ASC",
        )
        .unwrap();
    // r0 and r5 collapse into PageViews = 2!
    assert_eq!(
        q39.rows[0],
        vec![
            JsonValue::Int(-1),
            JsonValue::Int(0),
            JsonValue::Int(0),
            JsonValue::String("https://www.google.com/search?q=1".into()),
            JsonValue::String("https://news.example.org/главная".into()),
            JsonValue::Int(2),
        ]
    );
    // Verify ELSE '' branch applied for non-zero SearchEngineID (r3) and AdvEngineID (r4, r7).
    assert!(
        q39.rows.iter().any(|r| {
            r[0] == JsonValue::Int(6)
                && r[1] == JsonValue::Int(1)
                && r[2] == JsonValue::Int(0)
                && r[3] == JsonValue::String(String::new())
                && r[4] == JsonValue::String("https://яндекс.рф/каталог".into())
                && r[5] == JsonValue::Int(1)
        }),
        "Q39 must produce empty Src when SearchEngineID != 0, got {:?}",
        q39.rows
    );

    // Q40: URLHash, EventDate with IN (-1, 6) and > 2^53 RefererHash filter
    assert_eq!(
        db.query(&format!(
            "SELECT URLHash, EventDate, COUNT(*) AS PageViews FROM hits \
             WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' \
               AND IsRefresh = 0 AND TraficSourceID IN (-1, 6) AND RefererHash = {BIG_REF_H1} \
             GROUP BY URLHash, EventDate ORDER BY PageViews DESC, URLHash ASC LIMIT 10"
        ))
        .unwrap()
        .rows,
        vec![
            vec![
                JsonValue::Int(BIG_URL_H1),
                JsonValue::String("2013-07-14".into()),
                JsonValue::Int(5),
            ],
            vec![
                JsonValue::Int(BIG_URL_H2),
                JsonValue::String("2013-07-14".into()),
                JsonValue::Int(1),
            ],
        ]
    );

    // Q41: WindowClientWidth, WindowClientHeight with > 2^53 URLHash + LIMIT + OFFSET
    assert_eq!(
        db.query(&format!(
            "SELECT WindowClientWidth, WindowClientHeight, COUNT(*) AS PageViews FROM hits \
             WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' \
               AND IsRefresh = 0 AND DontCountHits = 0 AND URLHash = {BIG_URL_H1} \
             GROUP BY WindowClientWidth, WindowClientHeight \
             ORDER BY PageViews DESC, WindowClientWidth ASC LIMIT 2 OFFSET 1"
        ))
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::Int(800), JsonValue::Int(600), JsonValue::Int(2)],
            vec![
                JsonValue::Int(1024),
                JsonValue::Int(768),
                JsonValue::Int(1),
            ],
        ]
    );

    // Q42: DATE_TRUNC('minute', EventTime) with repeated expression in GROUP BY & ORDER BY
    assert_eq!(
        db.query(
            "SELECT DATE_TRUNC('minute', EventTime) AS M, COUNT(*) AS PageViews FROM hits \
             WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' \
               AND IsRefresh = 0 AND DontCountHits = 0 \
             GROUP BY DATE_TRUNC('minute', EventTime) \
             ORDER BY DATE_TRUNC('minute', EventTime) ASC LIMIT 10",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::Int(1_373_834_280_000_000_000), JsonValue::Int(3)],
            vec![JsonValue::Int(1_373_834_340_000_000_000), JsonValue::Int(4)],
            vec![JsonValue::Int(1_373_834_400_000_000_000), JsonValue::Int(1)],
        ]
    );
    assert_eq!(
        db.query(
            "SELECT DATE_TRUNC('minute', EventTime) AS M, COUNT(*) AS PageViews FROM hits \
             WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' \
               AND IsRefresh = 0 AND DontCountHits = 0 \
             GROUP BY DATE_TRUNC('minute', EventTime) \
             ORDER BY DATE_TRUNC('minute', EventTime) ASC LIMIT 2 OFFSET 1",
        )
        .unwrap()
        .rows,
        vec![
            vec![JsonValue::Int(1_373_834_340_000_000_000), JsonValue::Int(4)],
            vec![JsonValue::Int(1_373_834_400_000_000_000), JsonValue::Int(1)],
        ]
    );
}
