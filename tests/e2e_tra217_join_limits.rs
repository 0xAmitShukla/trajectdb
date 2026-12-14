use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use trajectdb::cluster::shuffle::{ShuffleJoinConfig, execute_multiway_shuffle_select};
use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::query::ast::Statement;
use trajectdb::query::executor::{
    QueryExecutionContext, ShuffleTableMap, execute_select_over_table_rows_with_ctx,
};
use trajectdb::query::parser::parse_query;

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "trajectdb_tra217_{tag}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).expect("create temp dir");
        Self(p)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn parse_select(sql: &str) -> trajectdb::query::ast::SelectStmt {
    match parse_query(sql).expect("parse SQL") {
        Statement::Select(s) => s,
        other => panic!("expected Select, got {other:?}"),
    }
}

fn make_int_rows(n: usize, key_mod: i64) -> (Vec<String>, Vec<BTreeMap<String, JsonValue>>) {
    let cols = vec!["id".into(), "k".into(), "v".into(), "ts".into()];
    let mut rows = Vec::with_capacity(n);
    for i in 0..n {
        let mut m = BTreeMap::new();
        let key = (i as i64) % key_mod;
        m.insert("id".into(), JsonValue::Int(key));
        m.insert("k".into(), JsonValue::String(format!("k{key}")));
        m.insert("v".into(), JsonValue::Int(i as i64));
        m.insert("ts".into(), JsonValue::Int((i as i64) * 10));
        rows.push(m);
    }
    (cols, rows)
}

fn build_tables(l_n: usize, r_n: usize, key_mod: i64) -> ShuffleTableMap {
    let mut tables: ShuffleTableMap = HashMap::new();
    tables.insert("l".into(), make_int_rows(l_n, key_mod));
    tables.insert("r".into(), make_int_rows(r_n, key_mod));
    tables
}

fn assert_all_three_limits(sql: &str, tables: &ShuffleTableMap, label: &str) {
    let stmt = parse_select(sql);

    // (a) Cancel flag already set
    let cancel = Arc::new(AtomicBool::new(true));
    let qctx_cancel = QueryExecutionContext::new(None, 256 * 1024 * 1024, Some(cancel));
    let err = execute_select_over_table_rows_with_ctx(
        stmt.clone(),
        tables,
        Instant::now(),
        Some(&qctx_cancel),
    )
    .expect_err(&format!("{label}: expected cancel error"));
    assert!(
        err.to_string().contains("query cancelled by client request"),
        "{label}: unexpected cancel error: {err}"
    );

    // (b) Deadline already passed
    let qctx_dl = QueryExecutionContext::new(Some(0), 256 * 1024 * 1024, None);
    std::thread::sleep(Duration::from_millis(2));
    let err = execute_select_over_table_rows_with_ctx(
        stmt.clone(),
        tables,
        Instant::now(),
        Some(&qctx_dl),
    )
    .expect_err(&format!("{label}: expected deadline error"));
    assert!(
        err.to_string().contains("deadline during execution"),
        "{label}: unexpected deadline error: {err}"
    );

    // (c) Memory budget well below output size
    let qctx_mem = QueryExecutionContext::new(None, 4 * 1024, None);
    let err = execute_select_over_table_rows_with_ctx(
        stmt,
        tables,
        Instant::now(),
        Some(&qctx_mem),
    )
    .expect_err(&format!("{label}: expected memory budget error"));
    assert!(
        err.to_string().contains("exceeded max_query_memory_bytes budget"),
        "{label}: unexpected memory budget error: {err}"
    );
}

#[test]
fn test_tra217_execute_join_all_strategies_honor_limits() {
    // 1. Nested loop (range join)
    let nl_tables = build_tables(200, 100, 50);
    assert_all_three_limits(
        "SELECT l.id, r.id FROM l JOIN r ON l.v < r.v",
        &nl_tables,
        "nested_loop",
    );

    // 2. CROSS JOIN
    assert_all_three_limits(
        "SELECT l.id, r.id FROM l CROSS JOIN r",
        &nl_tables,
        "cross_join",
    );

    // 3. Morsel hash join (left >= 4096, right >= 1024, no residual)
    let morsel_tables = build_tables(4_200, 1_100, 1_000);
    assert_all_three_limits(
        "SELECT l.id, r.id FROM l INNER JOIN r ON l.id = r.id",
        &morsel_tables,
        "morsel_hash",
    );

    // 4. Single-int-key hash join (RIGHT JOIN on Int64)
    let small_tables = build_tables(2_000, 2_000, 1_000);
    assert_all_three_limits(
        "SELECT l.id, r.id FROM l RIGHT JOIN r ON l.id = r.id",
        &small_tables,
        "single_int_hash_right",
    );

    // 5. General hash join (String key + cross-side residual)
    assert_all_three_limits(
        "SELECT l.k, r.v FROM l INNER JOIN r ON l.k = r.k AND l.v <= r.v",
        &small_tables,
        "general_hash_residual",
    );

    // 6. LEFT SEMI and LEFT ANTI
    assert_all_three_limits(
        "SELECT l.id FROM l LEFT SEMI JOIN r ON l.k = r.k",
        &small_tables,
        "left_semi",
    );
    let anti_tables = {
        let mut t = HashMap::new();
        t.insert("l".into(), make_int_rows(2_000, 2_000));
        let mut r_rows = Vec::new();
        for i in 0..100 {
            let mut m = BTreeMap::new();
            m.insert("id".into(), JsonValue::Int(i + 50_000));
            m.insert("k".into(), JsonValue::String(format!("other{i}")));
            m.insert("v".into(), JsonValue::Int(i));
            m.insert("ts".into(), JsonValue::Int(i));
            r_rows.push(m);
        }
        t.insert(
            "r".into(),
            (vec!["id".into(), "k".into(), "v".into(), "ts".into()], r_rows),
        );
        t
    };
    assert_all_three_limits(
        "SELECT l.id FROM l LEFT ANTI JOIN r ON l.k = r.k",
        &anti_tables,
        "left_anti",
    );

    // 7. ASOF JOIN
    assert_all_three_limits(
        "SELECT l.k, r.ts FROM l ASOF JOIN r ON l.k = r.k AND l.ts >= r.ts",
        &small_tables,
        "asof_join",
    );

    // 8. FULL OUTER JOIN with unmatched right rows
    assert_all_three_limits(
        "SELECT l.k, r.k FROM l FULL OUTER JOIN r ON l.k = r.k",
        &anti_tables,
        "full_outer",
    );
}

#[test]
fn test_tra217_coordinator_shuffle_join_honors_limits() {
    let tables = build_tables(1_500, 1_500, 500);
    let cfg = ShuffleJoinConfig::default();

    for (label, sql) in [
        (
            "shuffle_hash",
            "SELECT l.k, r.v FROM l INNER JOIN r ON l.k = r.k",
        ),
        (
            "shuffle_nested_loop",
            "SELECT l.id, r.id FROM l JOIN r ON l.v < r.v",
        ),
    ] {
        let stmt = parse_select(sql);

        let cancel = Arc::new(AtomicBool::new(true));
        let qctx_cancel = QueryExecutionContext::new(None, 256 * 1024 * 1024, Some(cancel));
        let (_, msg) = execute_multiway_shuffle_select(
            &stmt,
            &tables,
            &cfg,
            Instant::now(),
            Some(&qctx_cancel),
        )
        .expect_err(&format!("{label}: expected cancel error"));
        assert!(
            msg.contains("query cancelled by client request"),
            "{label}: unexpected cancel error: {msg}"
        );

        let qctx_dl = QueryExecutionContext::new(Some(0), 256 * 1024 * 1024, None);
        std::thread::sleep(Duration::from_millis(2));
        let (_, msg) =
            execute_multiway_shuffle_select(&stmt, &tables, &cfg, Instant::now(), Some(&qctx_dl))
                .expect_err(&format!("{label}: expected deadline error"));
        assert!(
            msg.contains("deadline during execution"),
            "{label}: unexpected deadline error: {msg}"
        );

        let qctx_mem = QueryExecutionContext::new(None, 4 * 1024, None);
        let (_, msg) =
            execute_multiway_shuffle_select(&stmt, &tables, &cfg, Instant::now(), Some(&qctx_mem))
                .expect_err(&format!("{label}: expected memory budget error"));
        assert!(
            msg.contains("exceeded max_query_memory_bytes budget"),
            "{label}: unexpected memory budget error: {msg}"
        );
    }
}

#[test]
fn test_tra217_e2e_deadline_kill_and_memory_budget() {
    let dir = TempDirGuard::new("dl");
    {
        let mut seed_cfg = DbConfig::new(dir.path());
        seed_cfg.max_query_ms = None;
        let seed_db = TrajectDb::open(seed_cfg).unwrap();
        seed_db
            .query("CREATE TABLE lhs (id Int64, grp Int64, ts Int64) ENGINE = MergeTree ORDER BY id")
            .unwrap();
        seed_db
            .query("CREATE TABLE rhs (id Int64, grp Int64, start_ts Int64, end_ts Int64) ENGINE = MergeTree ORDER BY id")
            .unwrap();

        // Seed 2,000 lhs rows and 1,000 rhs rows -> 2M pairs in a range join
        let mut vals = Vec::with_capacity(200);
        for chunk in 0..10 {
            vals.clear();
            for i in 0..200 {
                let id = chunk * 200 + i;
                vals.push(format!("({id}, {}, {id})", id % 20));
            }
            seed_db
                .query(&format!("INSERT INTO lhs VALUES {}", vals.join(",")))
                .unwrap();
        }
        for chunk in 0..5 {
            vals.clear();
            for i in 0..200 {
                let id = chunk * 200 + i;
                vals.push(format!("({id}, {}, 0, 100000)", id % 20));
            }
            seed_db
                .query(&format!("INSERT INTO rhs VALUES {}", vals.join(",")))
                .unwrap();
        }
    }

    let mut cfg = DbConfig::new(dir.path());
    cfg.max_query_ms = Some(250);
    // The 2,000,000-row range-join output is charged 400 B/row by estimate_rowmap_bytes
    // (800,000,000 B total), so a 1 GiB budget cannot trip before the 250 ms deadline.
    // The memory budget is covered on its own by step 3 (2 MiB DB).
    cfg.max_query_memory_bytes = 1024 * 1024 * 1024;
    let db = Arc::new(TrajectDb::open(cfg).unwrap());

    // 1. Deadline enforcement on range join
    let t0 = Instant::now();
    let err = db
        .query("SELECT l.id, r.id FROM lhs l JOIN rhs r ON l.ts >= r.start_ts AND l.ts < r.end_ts")
        .expect_err("range join must abort at max_query_ms deadline");
    let elapsed = t0.elapsed();
    assert!(
        err.to_string().contains("deadline during execution"),
        "expected mid-execution deadline error, got: {err}"
    );
    assert!(
        elapsed >= Duration::from_millis(250),
        "deadline error before max_query_ms elapsed: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "range join took too long before aborting: {elapsed:?}"
    );

    // 2. Positive control: small join succeeds under both limits
    let ok = db
        .query("SELECT COUNT(*) FROM (SELECT * FROM lhs LIMIT 10) l JOIN (SELECT * FROM rhs LIMIT 5) r ON l.ts >= r.start_ts AND l.ts < r.end_ts")
        .expect("small range join must succeed");
    assert_eq!(ok.rows, vec![vec![JsonValue::Int(50)]]);

    // 3. Memory budget enforcement on fan-out equi-join
    let dir_mem = TempDirGuard::new("mem");
    let mut cfg_mem = DbConfig::new(dir_mem.path());
    cfg_mem.max_query_ms = Some(30_000);
    cfg_mem.max_query_memory_bytes = 2 * 1024 * 1024; // 2 MiB
    let db_mem = TrajectDb::open(cfg_mem).unwrap();
    db_mem
        .query("CREATE TABLE a (k Int64, pad String) ENGINE = MergeTree ORDER BY k")
        .unwrap();
    db_mem
        .query("CREATE TABLE b (k Int64, pad String) ENGINE = MergeTree ORDER BY k")
        .unwrap();
    let pad = "x".repeat(64);
    for chunk in 0..5 {
        let mut v = Vec::with_capacity(200);
        for i in 0..200 {
            let k = (chunk * 200 + i) % 10;
            v.push(format!("({k}, '{pad}')"));
        }
        db_mem
            .query(&format!("INSERT INTO a VALUES {}", v.join(",")))
            .unwrap();
        db_mem
            .query(&format!("INSERT INTO b VALUES {}", v.join(",")))
            .unwrap();
    }
    // 1000 x 1000 / 10 = 100,000 merged rows (~30+ MiB) vs 2 MiB budget
    let mem_err = db_mem
        .query("SELECT a.k, b.pad FROM a JOIN b ON a.k = b.k")
        .expect_err("fan-out equi-join must fail memory budget");
    assert!(
        mem_err
            .to_string()
            .contains("exceeded max_query_memory_bytes budget"),
        "expected memory budget error, got: {mem_err}"
    );

    // 4. KILL QUERY cancellation on range join with no deadline
    let dir_kill = TempDirGuard::new("kill");
    let mut cfg_kill = DbConfig::new(dir_kill.path());
    cfg_kill.max_query_ms = None;
    cfg_kill.max_query_memory_bytes = 256 * 1024 * 1024;
    let db_kill = Arc::new(TrajectDb::open(cfg_kill).unwrap());
    db_kill
        .query("CREATE TABLE lhs (id Int64, ts Int64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db_kill
        .query("CREATE TABLE rhs (id Int64, start_ts Int64, end_ts Int64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    for chunk in 0..10 {
        let mut v = Vec::with_capacity(200);
        for i in 0..200 {
            let id = chunk * 200 + i;
            v.push(format!("({id}, {id})"));
        }
        db_kill
            .query(&format!("INSERT INTO lhs VALUES {}", v.join(",")))
            .unwrap();
    }
    for chunk in 0..5 {
        let mut v = Vec::with_capacity(200);
        for i in 0..200 {
            let id = chunk * 200 + i;
            v.push(format!("({id}, 0, 100000)"));
        }
        db_kill
            .query(&format!("INSERT INTO rhs VALUES {}", v.join(",")))
            .unwrap();
    }

    let db_bg = Arc::clone(&db_kill);
    let started = Arc::new(AtomicBool::new(false));
    let started_bg = Arc::clone(&started);
    let handle = std::thread::spawn(move || {
        started_bg.store(true, Ordering::Release);
        db_bg.query(
            "SELECT COUNT(*) FROM lhs l JOIN rhs r ON l.ts >= r.start_ts AND l.ts < r.end_ts",
        )
    });

    while !started.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(5));
    }

    let mut killed = false;
    let kill_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < kill_deadline {
        let pl = db_kill.query("SHOW PROCESSLIST").unwrap();
        for row in &pl.rows {
            if let (Some(JsonValue::String(qid)), Some(JsonValue::String(qsql))) =
                (row.first(), row.get(2))
                && qsql.contains("lhs l JOIN rhs r")
            {
                db_kill.query(&format!("KILL QUERY '{qid}'")).unwrap();
                killed = true;
                break;
            }
        }
        if killed {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(killed, "failed to find running range join in SHOW PROCESSLIST");

    let kill_res = handle.join().expect("join worker panicked");
    let kill_err = kill_res.expect_err("range join must abort after KILL QUERY");
    assert!(
        kill_err
            .to_string()
            .contains("query cancelled by client request"),
        "expected cancellation error after KILL QUERY, got: {kill_err}"
    );
}

/// The morsel hash-join probe (execute_join's large Inner/Left equi-join path) must check the
/// query context while it builds pairs, not only before and after: a hot-key fan-out is charged
/// to the budget as its pair buffers grow, and cancel/deadline are seen between morsels.
#[test]
fn test_tra217_morsel_probe_charges_and_stops_hot_key_fan_out() {
    use std::sync::atomic::AtomicUsize;
    use trajectdb::error::{DbError, Result as DbResult};
    use trajectdb::query::morsel::{ParallelMorselHashJoin, PROBE_PAIR_BYTES};

    const CAP: usize = 1024 * 1024;
    // One hot key: 2,048 build rows x 8,192 probe rows is 16.7M pairs (128 MiB of pairs) if
    // the probe never stops.
    let hot_build = [7u64; 2_048];
    let hot_probe = [7u64; 8_192];
    let hot_join = ParallelMorselHashJoin::build(&hot_build, 4);
    // 12,288 keys that never match: three morsels with zero output.
    let miss_probe: Vec<u64> = (0..12_288u64).map(|i| 1_000_000 + i).collect();
    // Skewed positive control; 20,000 build keys also exercise the radix-partitioned build.
    let skew_build: Vec<u64> = (0..20_000u64).map(|i| i % 97).collect();
    let skew_probe: Vec<u64> = (0..6_000u64).map(|i| i % 131).collect();
    let skew_join = ParallelMorselHashJoin::build(&skew_build, 4);

    for threads in [1usize, 4] {
        // (a) A 1 MiB budget fails during the probe, long before the full fan-out exists.
        let charged = AtomicUsize::new(0);
        let budget = |bytes: usize| -> DbResult<()> {
            let total = charged.fetch_add(bytes, Ordering::Relaxed) + bytes;
            if total > CAP {
                return Err(DbError::ResourceExhausted(format!(
                    "probe budget exceeded ({total} > {CAP} bytes)"
                )));
            }
            Ok(())
        };
        let err = hot_join
            .try_probe_inner_partitioned(&hot_probe, threads, &budget)
            .expect_err("hot-key fan-out must fail the budget during the probe");
        assert!(
            matches!(err, DbError::ResourceExhausted(_)),
            "threads={threads}: unexpected error {err}"
        );
        let total = charged.load(Ordering::Relaxed);
        assert!(
            total < 8 * CAP,
            "threads={threads}: probe charged {total} bytes before stopping"
        );

        // (b) A check that fails on its first call (cancel flag already set) stops at once.
        let calls = AtomicUsize::new(0);
        let cancelled = |_bytes: usize| -> DbResult<()> {
            calls.fetch_add(1, Ordering::Relaxed);
            Err(DbError::QueryExec("query cancelled by client request".into()))
        };
        let err = hot_join
            .try_probe_inner_partitioned(&hot_probe, threads, &cancelled)
            .expect_err("cancelled probe must fail");
        assert!(
            err.to_string().contains("query cancelled by client request"),
            "threads={threads}: {err}"
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1, "threads={threads}");

        // (c) With no matches at all the probe still checks before every morsel, so a cancel
        // raised after the entry check is seen.
        let miss_calls = AtomicUsize::new(0);
        let cancel_after_entry = |_bytes: usize| -> DbResult<()> {
            if miss_calls.fetch_add(1, Ordering::Relaxed) == 0 {
                Ok(())
            } else {
                Err(DbError::QueryExec("query cancelled by client request".into()))
            }
        };
        let err = hot_join
            .try_probe_inner_partitioned(&miss_probe, threads, &cancel_after_entry)
            .expect_err("a cancel between morsels must stop a zero-match probe");
        assert!(
            err.to_string().contains("query cancelled by client request"),
            "threads={threads}: {err}"
        );

        // (d) Positive control: the same pairs as probe_inner, and every pair byte charged.
        let reserved = AtomicUsize::new(0);
        let unlimited = |bytes: usize| -> DbResult<()> {
            reserved.fetch_add(bytes, Ordering::Relaxed);
            Ok(())
        };
        let mut got: Vec<(u32, u32)> = skew_join
            .try_probe_inner_partitioned(&skew_probe, threads, &unlimited)
            .expect("unlimited probe")
            .into_iter()
            .flatten()
            .collect();
        got.sort_unstable();
        let want = skew_join.probe_inner_with_options(&skew_probe, threads, true);
        assert!(!want.is_empty(), "threads={threads}: control join matched nothing");
        assert_eq!(got, want, "threads={threads}: pair mismatch vs probe_inner");
        assert!(
            reserved.load(Ordering::Relaxed) >= want.len() * PROBE_PAIR_BYTES,
            "threads={threads}: pair buffers were not fully charged"
        );
    }
}
