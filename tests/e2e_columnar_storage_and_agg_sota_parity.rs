//! Strict end-to-end SQL parity, durability, and replicated-apply stand-down coverage for
//! columnar storage encoding (`DictStrFdbp` V2 superblocks/char-lens, `CTS1` segment integer
//! stats, `.ctb` split-block bloom filters), WAL-backed streaming `COPY ... FORMAT PARQUET`,
//! and vectorized multi-segment aggregation/Top-K fast paths.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use trajectdb::cluster::apply_level::ApplyLevelScope;
use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::storage::custom_tables::{
    ct_sota_fast_path_hits, with_ct_int_expr_legacy_for_test,
};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

fn temp_dir(tag: &str) -> PathBuf {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let p = std::env::temp_dir().join(format!(
        "tdb_col_sota_parity_{tag}_{}_{id}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&p);
    fs::create_dir_all(&p).unwrap();
    p
}

/// Strict JSON equality: `JsonValue::Int(n)` NEVER equals `JsonValue::Float(n as f64)`.
/// Floating-point cells compare within `1e-9` relative/absolute tolerance; all other variants
/// compare strictly equal.
fn assert_json_exact(label: &str, fast: &[Vec<JsonValue>], generic: &[Vec<JsonValue>]) {
    assert_eq!(
        fast.len(),
        generic.len(),
        "[{label}] row count mismatch: fast={} vs generic={}\nfast={fast:?}\ngeneric={generic:?}",
        fast.len(),
        generic.len()
    );
    for (ri, (fr, gr)) in fast.iter().zip(generic.iter()).enumerate() {
        assert_eq!(
            fr.len(),
            gr.len(),
            "[{label}] row {ri} column count mismatch: fast={fr:?} vs generic={gr:?}"
        );
        for (ci, (fv, gv)) in fr.iter().zip(gr.iter()).enumerate() {
            match (fv, gv) {
                (JsonValue::Float(a), JsonValue::Float(b)) => {
                    if a.is_nan() && b.is_nan() {
                        continue;
                    }
                    let tol = 1e-9_f64.max(a.abs().max(b.abs()) * 1e-9);
                    assert!(
                        (a - b).abs() <= tol,
                        "[{label}] row {ri} col {ci} float mismatch: fast={a} vs generic={b}"
                    );
                }
                _ => {
                    assert_eq!(
                        fv, gv,
                        "[{label}] row {ri} col {ci} exact typed mismatch: fast={fv:?} vs generic={gv:?}"
                    );
                }
            }
        }
    }
}

fn build_multi_segment_table(db: &TrajectDb, table: &str, with_memtable_tail: bool) {
    db.query(&format!(
        "CREATE TABLE {table} (\
            seg_k Int64, \
            grp_i Int64, \
            uid Int64, \
            val Int64, \
            opt_i Nullable(Int64), \
            phrase String, \
            url String, \
            referer String, \
            opt_s Nullable(String)\
        ) ENGINE = MergeTree() ORDER BY (seg_k, grp_i)"
    ))
    .unwrap();

    // Seed 5 flushed segments with skewed + flat + tied keys, negative ints, NULLs,
    // empty strings, UTF-8 multibyte strings (char_len != byte_len), and embedded newlines
    // so every DictStrFdbp V2 (superblocks + char-lens), CTS1, CTB1, and vectorized agg fast path
    // exercises real multi-segment state.
    let mut seq = 0i64;
    for seg in 0..5usize {
        let mut values = Vec::with_capacity(320);
        for i in 0..320usize {
            seq += 1;
            let seg_k = (seg as i64) * 10 + (i % 7) as i64;
            let grp_i = match i % 25 {
                0..=5 => 100,
                6..=9 => -42,
                10..=11 => 200, // intentional tie candidate
                12..=13 => 201, // intentional tie candidate
                other => (other as i64) * 3 - 20,
            };
            let uid = if i % 40 == 0 {
                9_000_000_000_000_i64 + (i % 7) as i64
            } else {
                ((seg * 97 + i * 13) % 180) as i64 - 50
            };
            let val = if i % 11 == 0 {
                -(seq * 7)
            } else {
                (seq * 3) + 17
            };
            let opt_i = if i % 9 == 0 {
                "NULL".to_string()
            } else {
                format!("{}", (i as i64) * 5 - 300)
            };
            let phrase = match i % 16 {
                0..=2 => "".to_string(),
                3 | 4 => "café needle alpha".to_string(),
                5 => "東京検索 needle".to_string(),
                6 => "beta_only".to_string(),
                7 => "gamma needle".to_string(),
                other => format!("phrase_{seg}_{other}_{}", i % 40),
            };
            let url = match i % 14 {
                0 | 1 => "".to_string(),
                2 | 3 => "https://www.café.example/über/search?q=needle".to_string(),
                4 => "https://example.org/docs/path".to_string(),
                5 => format!("https://unique{seg}.example/item/{i}?k=needle"),
                6 => "http://news.example/line1\nline2".to_string(),
                other => format!("https://site{}.example/page/{}", other % 5, i % 12),
            };
            let referer = match i % 10 {
                0 | 1 => "".to_string(),
                2 | 3 => "https://www.alpha.example/home/ref".to_string(),
                4 => "http://alpha.example/other/page".to_string(),
                5 => "https://café.example/path/über".to_string(),
                6 => "https://nl.example/a\nb".to_string(),
                other => format!("https://dom{other}.example/p/{}", i % 6),
            };
            let opt_s = if i % 8 == 0 {
                "NULL".to_string()
            } else if i % 8 == 1 {
                "''".to_string()
            } else {
                format!("'opt_{}'", i % 11)
            };
            let esc = |s: &str| s.replace('\'', "''");
            values.push(format!(
                "({seg_k}, {grp_i}, {uid}, {val}, {opt_i}, '{}', '{}', '{}', {opt_s})",
                esc(&phrase),
                esc(&url),
                esc(&referer)
            ));
        }
        db.query(&format!("INSERT INTO {table} VALUES {}", values.join(",")))
            .unwrap();
        db.custom_tables().flush_table(table).unwrap();
    }

    if with_memtable_tail {
        db.query(&format!(
            "INSERT INTO {table} VALUES \
            (99, 100, 777, 500, NULL, 'café needle alpha', 'https://www.café.example/über/search?q=needle', 'https://www.alpha.example/tail', NULL),\
            (99, -42, -999, -250, -10, '', 'https://tail.example/x', '', 'opt_1')"
        ))
        .unwrap();
    }
}

#[test]
fn columnar_sota_strict_cte_parity_engagement_and_replicated_stand_down() {
    let dir = temp_dir("strict_cte_parity");
    let cfg = DbConfig {
        enable_query_cache: false,
        ..DbConfig::new(&dir)
    };
    let db = TrajectDb::open(cfg).unwrap();
    build_multi_segment_table(&db, "events_sota", false);

    // Every query exercises one or more new columnar SOTA fast paths and is verified against:
    // 1. Generic CTE fallback (`WITH x AS (SELECT * FROM events_sota) ...`),
    // 2. Replicated-apply stand-down (`with_ct_int_expr_legacy_for_test(true)` + `ApplyLevelScope(1)`),
    // 3. Strict typed JSON equality (`Int != Float`).
    let cases: &[(&str, &str, &str, bool)] = &[
        (
            "cts1_ungrouped_meta",
            "SELECT COUNT(*), SUM(val), AVG(val), MIN(val), MAX(val), SUM(grp_i + 7), COUNT(opt_i) FROM events_sota",
            "WITH x AS (SELECT * FROM events_sota) SELECT COUNT(*), SUM(val), AVG(val), MIN(val), MAX(val), SUM(grp_i + 7), COUNT(opt_i) FROM x",
            true,
        ),
        (
            "count_distinct_int_ungrouped",
            "SELECT COUNT(DISTINCT uid), COUNT(DISTINCT opt_i) FROM events_sota",
            "WITH x AS (SELECT * FROM events_sota) SELECT COUNT(DISTINCT uid), COUNT(DISTINCT opt_i) FROM x",
            false,
        ),
        (
            "count_distinct_str_ungrouped",
            "SELECT COUNT(DISTINCT url) FROM events_sota",
            "WITH x AS (SELECT * FROM events_sota) SELECT COUNT(DISTINCT url) FROM x",
            true,
        ),
        (
            "1int_count_distinct_int_topk",
            "SELECT grp_i, COUNT(DISTINCT uid) AS u FROM events_sota GROUP BY grp_i ORDER BY u DESC, grp_i ASC LIMIT 8",
            "WITH x AS (SELECT * FROM events_sota) SELECT grp_i, COUNT(DISTINCT uid) AS u FROM x GROUP BY grp_i ORDER BY u DESC, grp_i ASC LIMIT 8",
            false,
        ),
        (
            "1int_count_distinct_int_non_dist_order",
            "SELECT grp_i, SUM(val) AS s, COUNT(*) AS c, COUNT(DISTINCT uid) AS u FROM events_sota GROUP BY grp_i ORDER BY c DESC, grp_i ASC LIMIT 8",
            "WITH x AS (SELECT * FROM events_sota) SELECT grp_i, SUM(val) AS s, COUNT(*) AS c, COUNT(DISTINCT uid) AS u FROM x GROUP BY grp_i ORDER BY c DESC, grp_i ASC LIMIT 8",
            true,
        ),
        (
            "1str_count_distinct_int_pigeonhole",
            "SELECT phrase, COUNT(DISTINCT uid) AS u FROM events_sota WHERE phrase <> '' GROUP BY phrase ORDER BY u DESC, phrase ASC LIMIT 8",
            "WITH x AS (SELECT * FROM events_sota) SELECT phrase, COUNT(DISTINCT uid) AS u FROM x WHERE phrase <> '' GROUP BY phrase ORDER BY u DESC, phrase ASC LIMIT 8",
            true,
        ),
        (
            "1str_topk_pigeonhole_and_const_key",
            "SELECT 1, url, COUNT(*) AS c FROM events_sota GROUP BY 1, url ORDER BY c DESC, url ASC LIMIT 10",
            "WITH x AS (SELECT * FROM events_sota) SELECT 1, url, COUNT(*) AS c FROM x GROUP BY 1, url ORDER BY c DESC, url ASC LIMIT 10",
            true,
        ),
        (
            "dict_counts_like_utf8_and_not_like",
            "SELECT COUNT(*) FROM events_sota WHERE phrase LIKE '%café%'",
            "WITH x AS (SELECT * FROM events_sota) SELECT COUNT(*) FROM x WHERE phrase LIKE '%café%'",
            true,
        ),
        (
            "dict_counts_not_like_needle",
            "SELECT COUNT(*) FROM events_sota WHERE url NOT LIKE '%needle%'",
            "WITH x AS (SELECT * FROM events_sota) SELECT COUNT(*) FROM x WHERE url NOT LIKE '%needle%'",
            true,
        ),
        (
            "1str_like_agg_utf8",
            "SELECT phrase, COUNT(*) AS c, SUM(val) AS s FROM events_sota WHERE phrase LIKE '%needle%' GROUP BY phrase ORDER BY c DESC, phrase ASC LIMIT 8",
            "WITH x AS (SELECT * FROM events_sota) SELECT phrase, COUNT(*) AS c, SUM(val) AS s FROM x WHERE phrase LIKE '%needle%' GROUP BY phrase ORDER BY c DESC, phrase ASC LIMIT 8",
            false,
        ),
        (
            "1int_1str_not_empty_topk",
            "SELECT grp_i, phrase, COUNT(*) AS c FROM events_sota WHERE phrase <> '' GROUP BY grp_i, phrase ORDER BY c DESC, grp_i ASC, phrase ASC LIMIT 10",
            "WITH x AS (SELECT * FROM events_sota) SELECT grp_i, phrase, COUNT(*) AS c FROM x WHERE phrase <> '' GROUP BY grp_i, phrase ORDER BY c DESC, grp_i ASC, phrase ASC LIMIT 10",
            true,
        ),
        (
            "shape_d_3key_with_empty_strings",
            "SELECT uid, phrase, grp_i, COUNT(*) AS c FROM events_sota GROUP BY uid, phrase, grp_i ORDER BY c DESC, uid ASC, phrase ASC, grp_i ASC LIMIT 10",
            "WITH x AS (SELECT * FROM events_sota) SELECT uid, phrase, grp_i, COUNT(*) AS c FROM x GROUP BY uid, phrase, grp_i ORDER BY c DESC, uid ASC, phrase ASC, grp_i ASC LIMIT 10",
            false,
        ),
        (
            "2int_high_card_topk_2pass_dup",
            "SELECT uid, grp_i, COUNT(*) AS c, SUM(val) AS s FROM events_sota GROUP BY uid, grp_i ORDER BY c DESC, uid ASC, grp_i ASC LIMIT 10",
            "WITH x AS (SELECT * FROM events_sota) SELECT uid, grp_i, COUNT(*) AS c, SUM(val) AS s FROM x GROUP BY uid, grp_i ORDER BY c DESC, uid ASC, grp_i ASC LIMIT 10",
            false,
        ),
        (
            "v2_char_len_utf8_having",
            "SELECT grp_i, AVG(STRLEN(url)) AS l, COUNT(*) AS c FROM events_sota WHERE url <> '' GROUP BY grp_i HAVING COUNT(*) > 5 ORDER BY l DESC, grp_i ASC LIMIT 10",
            "WITH x AS (SELECT * FROM events_sota) SELECT grp_i, AVG(STRLEN(url)) AS l, COUNT(*) AS c FROM x WHERE url <> '' GROUP BY grp_i HAVING COUNT(*) > 5 ORDER BY l DESC, grp_i ASC LIMIT 10",
            false,
        ),
        (
            "regexp_replace_having_with_newlines_and_utf8",
            "SELECT REGEXP_REPLACE(referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, AVG(STRLEN(referer)) AS l, COUNT(*) AS c, MIN(referer) FROM events_sota WHERE referer <> '' GROUP BY k HAVING COUNT(*) > 10 ORDER BY l DESC, k ASC LIMIT 10",
            "WITH x AS (SELECT * FROM events_sota) SELECT REGEXP_REPLACE(referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, AVG(STRLEN(referer)) AS l, COUNT(*) AS c, MIN(referer) FROM x WHERE referer <> '' GROUP BY k HAVING COUNT(*) > 10 ORDER BY l DESC, k ASC LIMIT 10",
            true,
        ),
        (
            "fd_group_by_key_elimination",
            "SELECT grp_i, grp_i - 1, grp_i - 2, COUNT(*) AS c FROM events_sota GROUP BY grp_i, grp_i - 1, grp_i - 2 ORDER BY c DESC, grp_i ASC LIMIT 8",
            "WITH x AS (SELECT * FROM events_sota) SELECT grp_i, grp_i - 1, grp_i - 2, COUNT(*) AS c FROM x GROUP BY grp_i, grp_i - 1, grp_i - 2 ORDER BY c DESC, grp_i ASC LIMIT 8",
            false,
        ),
        (
            "nullable_str_group_by_and_count_distinct",
            "SELECT opt_s, COUNT(*) AS c, COUNT(DISTINCT opt_i) AS d FROM events_sota GROUP BY opt_s ORDER BY c DESC, opt_s ASC LIMIT 10",
            "WITH x AS (SELECT * FROM events_sota) SELECT opt_s, COUNT(*) AS c, COUNT(DISTINCT opt_i) AS d FROM x GROUP BY opt_s ORDER BY c DESC, opt_s ASC LIMIT 10",
            false,
        ),
    ];

    let mut total_engaged = 0u64;
    for &(label, fast_sql, cte_sql, expect_engaged) in cases {
        let hits_before = ct_sota_fast_path_hits();
        let fast_res = db.query(fast_sql).unwrap();
        let hits_after = ct_sota_fast_path_hits();
        if expect_engaged {
            assert!(
                hits_after > hits_before,
                "[{label}] expected SOTA fast path to engage (non-vacuous check), hits stayed at {hits_before}"
            );
        }
        total_engaged += hits_after - hits_before;

        let cte_res = db.query(cte_sql).unwrap();
        assert_json_exact(label, &fast_res.rows, &cte_res.rows);

        // Replicated-apply stand-down check: under ApplyLevelScope(1) + legacy replicated apply,
        // ZERO SOTA fast paths may engage and output MUST match bit-for-bit!
        let repl_before = ct_sota_fast_path_hits();
        let repl_res = with_ct_int_expr_legacy_for_test(true, || {
            let _lvl = ApplyLevelScope::enter(1);
            db.query(fast_sql).unwrap()
        });
        let repl_after = ct_sota_fast_path_hits();
        assert_eq!(
            repl_after, repl_before,
            "[{label}] SOTA fast path must stand down during replicated apply"
        );
        assert_json_exact(&format!("{label}_replicated"), &repl_res.rows, &cte_res.rows);
    }
    assert!(
        total_engaged >= 8,
        "expected >= 8 distinct SOTA fast-path engagements, got {total_engaged}"
    );

    // Close and reopen: verify DictStrFdbp V2 (superblocks + char-lens), CTS1, and .ctb persist
    // cleanly across restart and produce identical exact results on cold reads.
    drop(db);
    let reopened = TrajectDb::open(DbConfig {
        enable_query_cache: false,
        ..DbConfig::new(&dir)
    })
    .unwrap();
    for &(label, fast_sql, cte_sql, _) in cases {
        let r_fast = reopened.query(fast_sql).unwrap();
        let r_cte = reopened.query(cte_sql).unwrap();
        assert_json_exact(&format!("{label}_reopen"), &r_fast.rows, &r_cte.rows);
    }

    // Add live memtable tail rows and verify mixed flushed + memtable parity!
    reopened
        .query(
            "INSERT INTO events_sota VALUES \
            (99, 100, 777, 500, NULL, 'café needle alpha', 'https://www.café.example/über/search?q=needle', 'https://www.alpha.example/tail', NULL),\
            (99, -42, -999, -250, -10, '', 'https://tail.example/x', '', 'opt_1')",
        )
        .unwrap();
    for &(label, fast_sql, cte_sql, _) in cases {
        let m_fast = reopened.query(fast_sql).unwrap();
        let m_cte = reopened.query(cte_sql).unwrap();
        assert_json_exact(&format!("{label}_with_memtable"), &m_fast.rows, &m_cte.rows);
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn copy_from_parquet_wal_durability_cte_parity_and_sandbox() {
    let dir = temp_dir("parquet_copy_e2e");
    let copy_dir = dir.join("imports");
    fs::create_dir_all(&copy_dir).unwrap();
    let pq_path = copy_dir.join("sample.parquet");

    // Write a multi-row-group Parquet file containing negative ints, empty strings, UTF-8, and ties.
    let schema = Arc::new(Schema::new(vec![
        Field::new("region", DataType::Int64, false),
        Field::new("uid", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("url", DataType::Utf8, false),
    ]));
    {
        let file = fs::File::create(&pq_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None).unwrap();
        for rg in 0..3i64 {
            let n = 250usize;
            let regions: Vec<i64> = (0..n).map(|i| (i % 9) as i64 - 2).collect();
            let uids: Vec<i64> = (0..n).map(|i| rg * 100 + (i % 60) as i64).collect();
            let amounts: Vec<i64> = (0..n)
                .map(|i| if i % 5 == 0 { -(i as i64) } else { (i as i64) * 11 })
                .collect();
            let urls: Vec<String> = (0..n)
                .map(|i| match i % 6 {
                    0 => String::new(),
                    1 => "https://café.example/über/needle".to_string(),
                    2 => "https://www.alpha.example/page".to_string(),
                    other => format!("https://host{other}.example/rg{rg}/{i}"),
                })
                .collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(regions)),
                    Arc::new(Int64Array::from(uids)),
                    Arc::new(Int64Array::from(amounts)),
                    Arc::new(StringArray::from(urls)),
                ],
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
    }

    let make_cfg = || DbConfig {
        copy_allowed_dir: Some(copy_dir.clone()),
        enable_query_cache: false,
        ..DbConfig::new(&dir)
    };

    let db = TrajectDb::open(make_cfg()).unwrap();
    db.query(
        "CREATE TABLE pq_hits (region Int64, uid Int64, amount Int64, url String) \
         ENGINE = MergeTree() ORDER BY (region, uid)",
    )
    .unwrap();

    // Path outside copy_allowed_dir must be rejected.
    let outside = dir.join("outside.parquet");
    fs::copy(&pq_path, &outside).unwrap();
    let bad = db.query(&format!(
        "COPY pq_hits FROM '{}' FORMAT PARQUET",
        outside.display()
    ));
    assert!(
        bad.is_err(),
        "COPY FROM PARQUET outside copy_allowed_dir must fail closed"
    );

    // Valid streaming COPY ... FORMAT PARQUET imports all 750 rows.
    let res = db
        .query(&format!(
            "COPY pq_hits FROM '{}' FORMAT PARQUET",
            pq_path.display()
        ))
        .unwrap();
    assert_eq!(res.rows[0][2], JsonValue::Int(750));

    let verify_queries = [
        (
            "pq_cts1_agg",
            "SELECT COUNT(*), SUM(amount), AVG(amount), MIN(region), MAX(region) FROM pq_hits",
            "WITH x AS (SELECT * FROM pq_hits) SELECT COUNT(*), SUM(amount), AVG(amount), MIN(region), MAX(region) FROM x",
        ),
        (
            "pq_like_utf8",
            "SELECT COUNT(*) FROM pq_hits WHERE url LIKE '%café%'",
            "WITH x AS (SELECT * FROM pq_hits) SELECT COUNT(*) FROM x WHERE url LIKE '%café%'",
        ),
        (
            "pq_group_distinct",
            "SELECT region, COUNT(DISTINCT uid) AS u, SUM(amount) AS s FROM pq_hits GROUP BY region ORDER BY u DESC, region ASC LIMIT 5",
            "WITH x AS (SELECT * FROM pq_hits) SELECT region, COUNT(DISTINCT uid) AS u, SUM(amount) AS s FROM x GROUP BY region ORDER BY u DESC, region ASC LIMIT 5",
        ),
    ];
    for &(label, fast_sql, cte_sql) in &verify_queries {
        let fast = db.query(fast_sql).unwrap();
        let cte = db.query(cte_sql).unwrap();
        assert_json_exact(label, &fast.rows, &cte.rows);
    }

    // Close and reopen without extra flush to verify WAL-backed segment durability!
    drop(db);
    let reopened = TrajectDb::open(make_cfg()).unwrap();
    for &(label, fast_sql, cte_sql) in &verify_queries {
        let fast = reopened.query(fast_sql).unwrap();
        let cte = reopened.query(cte_sql).unwrap();
        assert_json_exact(&format!("{label}_reopen"), &fast.rows, &cte.rows);
    }

    let _ = fs::remove_dir_all(&dir);
}
