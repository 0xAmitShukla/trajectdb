//! Regression tests: regex evaluation honors `max_query_ms` and `KILL QUERY`, `EXPLAIN` reports
//! real custom-table segment counts and logs the submitted SQL once, and invalid guardrail flags
//! and env vars fail closed at startup.

use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::Span;

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "trajectdb_regex_explain_{tag}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).expect("create temp dir");
        Self(p)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn ingest_output_text(db: &TrajectDb, text: String) {
    let span = Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        name: "regex_probe".into(),
        start_ns: 1_700_000_000_000_000_000,
        end_ns: 1_700_000_000_000_000_001,
        output_text: text,
        ..Span::default()
    };
    db.ingest_spans(vec![span]).unwrap();
    db.flush().unwrap();
}

#[test]
fn replace_regexp_all_and_extract_all_stop_near_max_query_ms() {
    let dir = Dir::new("deadline");
    let mut cfg = DbConfig::new(&dir.0);
    cfg.auto_sketch_embeddings = false;
    cfg.max_query_ms = Some(1_000);
    let db = TrajectDb::open(cfg).unwrap();
    ingest_output_text(&db, "a".repeat(30_000));

    for sql in [
        "SELECT replaceRegexpAll(output_text, 'a(?:.*z)?', 'b') FROM spans",
        "SELECT extractAll(output_text, 'a(?:.*z)?') FROM spans",
    ] {
        let t0 = Instant::now();
        let err = db
            .query(sql)
            .expect_err("30,000-char all-match regex must hit the query deadline");
        let elapsed = t0.elapsed();
        let low = err.to_string().to_ascii_lowercase();
        assert!(
            low.contains("deadline") || low.contains("timeout"),
            "{sql}: expected a deadline error, got: {err}"
        );
        assert!(
            elapsed < Duration::from_secs(8),
            "{sql}: regex ran far past max_query_ms: {elapsed:?}"
        );
    }
}

#[test]
fn regex_query_aborts_promptly_on_kill_query() {
    let dir = Dir::new("kill_regex");
    let mut cfg = DbConfig::new(&dir.0);
    cfg.auto_sketch_embeddings = false;
    cfg.max_query_ms = None;
    let db = Arc::new(TrajectDb::open(cfg).unwrap());
    ingest_output_text(&db, "a".repeat(30_000));

    let db_bg = Arc::clone(&db);
    let started = Arc::new(AtomicBool::new(false));
    let started_bg = Arc::clone(&started);
    let handle = std::thread::spawn(move || {
        started_bg.store(true, Ordering::Release);
        db_bg.query("SELECT replaceRegexpAll(output_text, 'a(?:.*z)?', 'b') FROM spans")
    });

    while !started.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(5));
    }

    let mut killed: Option<Instant> = None;
    let find_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < find_deadline {
        let pl = db.query("SHOW PROCESSLIST").unwrap();
        for row in &pl.rows {
            if let (Some(JsonValue::String(qid)), Some(JsonValue::String(qsql))) =
                (row.first(), row.get(2))
                && qsql.contains("replaceRegexpAll")
            {
                let at = Instant::now();
                db.query(&format!("KILL QUERY '{qid}'")).unwrap();
                killed = Some(at);
                break;
            }
        }
        if killed.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let kill_at = killed.expect("failed to find running regex query in SHOW PROCESSLIST");
    let res = handle.join().expect("regex worker thread panicked");
    let after_kill = kill_at.elapsed();
    let err = res.expect_err("regex query must abort after KILL QUERY");
    assert!(
        err.to_string().contains("query cancelled by client request"),
        "expected cancellation error after KILL QUERY, got: {err}"
    );
    assert!(
        after_kill < Duration::from_secs(3),
        "regex query took too long to abort after KILL QUERY: {after_kill:?}"
    );
}

#[test]
fn regex_control_without_pressure_is_unchanged() {
    let dir = Dir::new("control");
    let mut cfg = DbConfig::new(&dir.0);
    cfg.auto_sketch_embeddings = false;
    cfg.max_query_ms = Some(60_000);
    let db = TrajectDb::open(cfg).unwrap();
    ingest_output_text(&db, "a".repeat(2_000));
    let res = db
        .query("SELECT replaceRegexpAll(output_text, 'a(?:.*z)?', 'b') FROM spans")
        .unwrap();
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0][0], JsonValue::String("b".repeat(2_000)));
}

fn custom_table_db(dir: &Dir) -> TrajectDb {
    let mut cfg = DbConfig::new(&dir.0);
    cfg.auto_sketch_embeddings = false;
    let db = TrajectDb::open(cfg).unwrap();
    db.query("CREATE TABLE p (id Int64, v Int64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    for part in 0..5i64 {
        let vals: Vec<String> = (0..50i64)
            .map(|i| {
                let id = part * 1_000 + i;
                format!("({id}, {i})")
            })
            .collect();
        db.query(&format!("INSERT INTO p VALUES {}", vals.join(",")))
            .unwrap();
        db.custom_tables().flush_table("p").unwrap();
    }
    db
}

fn segments_line(text: &str) -> (usize, usize, usize) {
    let line = text
        .lines()
        .find(|l| l.contains("Segments: total="))
        .unwrap_or_else(|| panic!("no Segments line in:\n{text}"));
    let num = |key: &str| -> usize {
        let rest = line.split(key).nth(1).unwrap();
        rest.chars()
            .take_while(|c| c.is_ascii_digit())
            .collect::<String>()
            .parse()
            .unwrap()
    };
    (
        num("total="),
        num("pruned_by_zonemap_or_bloom="),
        num("scanned="),
    )
}

#[test]
fn explain_reports_real_custom_table_segments_matching_analyze() {
    let dir = Dir::new("explain");
    let db = custom_table_db(&dir);
    let sql = "SELECT count(*) FROM p WHERE id >= 4000";

    let plain = db.query(&format!("EXPLAIN {sql}")).unwrap();
    let plain_txt = plain.text_output.clone().unwrap();
    let (total, pruned, scanned) = segments_line(&plain_txt);
    assert_eq!(total, 5, "EXPLAIN must report all 5 custom-table segments:\n{plain_txt}");
    assert_eq!(pruned, 4, "EXPLAIN must report 4 zone-map pruned segments:\n{plain_txt}");
    assert_eq!(scanned, 1, "EXPLAIN must report 1 scanned segment:\n{plain_txt}");
    assert!(
        plain_txt.contains("zonemap=true"),
        "EXPLAIN must reflect zonemap pushdown when segments are pruned:\n{plain_txt}"
    );

    let analyze = db.query(&format!("EXPLAIN ANALYZE {sql}")).unwrap();
    let txt = analyze.text_output.clone().unwrap();
    assert_eq!(segments_line(&txt), (5, 4, 1));
    assert!(
        txt.contains("segments_scanned=1") && txt.contains("segments_pruned=4"),
        "EXPLAIN ANALYZE must match EXPLAIN segment counts:\n{txt}"
    );

    let direct_agg = db.query(sql).unwrap();
    assert_eq!(direct_agg.rows, vec![vec![JsonValue::Int(50)]]);
    assert_eq!(direct_agg.segments_scanned, 1);
    assert_eq!(direct_agg.segments_pruned, 4);

    let direct_scan = db.query("SELECT id FROM p WHERE id >= 4000").unwrap();
    assert_eq!(direct_scan.rows.len(), 50);
    assert_eq!(direct_scan.segments_scanned, 1);
    assert_eq!(direct_scan.segments_pruned, 4);
}

#[test]
fn query_log_records_explain_sql_once() {
    let dir = Dir::new("qlog");
    let db = custom_table_db(&dir);
    let q1 = "EXPLAIN SELECT count(*) FROM p WHERE id >= 4000";
    let q2 = "EXPLAIN ANALYZE SELECT count(*) FROM p WHERE id >= 4000";
    db.query(q1).unwrap();
    db.query(q2).unwrap();
    let log = db.query("SELECT query FROM system.query_log").unwrap();
    let queries: Vec<String> = log
        .rows
        .iter()
        .filter_map(|r| match &r[0] {
            JsonValue::String(s) => Some(s.clone()),
            _ => None,
        })
        .collect();
    assert!(
        queries.iter().any(|q| q == q1),
        "expected exact EXPLAIN SQL once in query_log: {queries:?}"
    );
    assert!(
        queries.iter().any(|q| q == q2),
        "expected exact EXPLAIN ANALYZE SQL once in query_log: {queries:?}"
    );
    for q in &queries {
        let up = q.to_ascii_uppercase();
        assert!(!up.contains("EXPLAIN EXPLAIN"), "duplicated prefix: {q}");
        assert!(
            !up.contains("EXPLAIN ANALYZE EXPLAIN ANALYZE"),
            "duplicated prefix: {q}"
        );
    }
}

fn subcmd_rejects(subcmd: &str, flag_args: &[&str], env: Option<(&str, &str)>, needle: &str) {
    let dir = Dir::new("flags");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_trajectdb"));
    cmd.arg(subcmd).arg("--bind").arg("127.0.0.1:0");
    if subcmd == "reader" {
        cmd.arg("--object-store-dir").arg(&dir.0);
    } else {
        cmd.arg("--data").arg(&dir.0);
    }
    cmd.env_remove("TRAJECTDB_MAX_QUERY_MS")
        .env_remove("TRAJECTDB_MAX_QUERY_MEMORY_MB")
        .env_remove("TRAJECTDB_RATE_LIMIT_RPS")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .args(flag_args);
    if let Some((k, v)) = env {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().expect("spawn trajectdb");
    let wait_deadline = Instant::now() + Duration::from_secs(4);
    let status = loop {
        match child.try_wait().expect("poll child status") {
            Some(st) => break st,
            None if Instant::now() >= wait_deadline => {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "{subcmd} kept running instead of failing closed on invalid guardrail {flag_args:?}/{env:?}"
                );
            }
            None => std::thread::sleep(Duration::from_millis(20)),
        }
    };
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        let _ = pipe.read_to_string(&mut stderr);
    }
    assert!(
        !status.success(),
        "invalid {subcmd} guardrail {flag_args:?}/{env:?} must exit nonzero; stderr: {stderr}"
    );
    assert!(
        stderr.contains(needle),
        "{subcmd} stderr must name {needle}; got: {stderr}"
    );
}

fn serve_rejects(flag_args: &[&str], env: Option<(&str, &str)>, needle: &str) {
    subcmd_rejects("serve", flag_args, env, needle);
}

#[test]
fn invalid_guardrail_flags_fail_closed() {
    for bad in ["2000ms", "2s", "5.0", "-1", "", "abc", "5/s"] {
        serve_rejects(&["--max-query-ms", bad], None, "--max-query-ms");
        serve_rejects(&["--max-query-memory-mb", bad], None, "--max-query-memory-mb");
        serve_rejects(&["--rate-limit-rps", bad], None, "--rate-limit-rps");
    }
    for bad in ["1MB", "1GiB", "1m", "5rps", "5req/s"] {
        serve_rejects(&["--max-query-memory-mb", bad], None, "--max-query-memory-mb");
        serve_rejects(&["--rate-limit-rps", bad], None, "--rate-limit-rps");
    }
    subcmd_rejects("reader", &["--max-query-ms", "2s"], None, "--max-query-ms");
    subcmd_rejects(
        "reader",
        &["--max-query-memory-mb", "1GiB"],
        None,
        "--max-query-memory-mb",
    );
    subcmd_rejects("reader", &["--rate-limit-rps", "5rps"], None, "--rate-limit-rps");
}

#[test]
fn invalid_guardrail_env_vars_fail_closed() {
    for bad in ["2000ms", "2s", "5m"] {
        serve_rejects(&[], Some(("TRAJECTDB_MAX_QUERY_MS", bad)), "--max-query-ms");
    }
    for bad in ["1MB", "1GiB", "1024KB"] {
        serve_rejects(
            &[],
            Some(("TRAJECTDB_MAX_QUERY_MEMORY_MB", bad)),
            "--max-query-memory-mb",
        );
    }
    for bad in ["5rps", "5req/s", "5/s"] {
        serve_rejects(&[], Some(("TRAJECTDB_RATE_LIMIT_RPS", bad)), "--rate-limit-rps");
    }
    subcmd_rejects(
        "reader",
        &[],
        Some(("TRAJECTDB_MAX_QUERY_MS", "2000ms")),
        "--max-query-ms",
    );
    subcmd_rejects(
        "reader",
        &[],
        Some(("TRAJECTDB_MAX_QUERY_MEMORY_MB", "1MB")),
        "--max-query-memory-mb",
    );
    subcmd_rejects(
        "reader",
        &[],
        Some(("TRAJECTDB_RATE_LIMIT_RPS", "5req/s")),
        "--rate-limit-rps",
    );
}
