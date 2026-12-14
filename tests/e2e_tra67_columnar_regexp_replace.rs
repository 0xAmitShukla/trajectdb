//! Regression tests for TRA-67:
//! Columnar `REGEXP_REPLACE(col, pat, repl)` GROUP BY keys must produce exact RE2 leftmost-greedy
//! capture results for `\0`-`\9`, `$0`-`$9`, `${N}`, optional greedy prefixes `(?:www\.)?`, and
//! unanchored patterns, both before and after `flush_table`, and when calling
//! `aggregate_columnar_fast_keys_topk` directly.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::SpanId;
use trajectdb::storage::custom_tables::{CustomFastAgg, CustomGroupKey};

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_tra67_{label}_{}",
        SpanId::new_random().to_hex()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn query_pairs(db: &TrajectDb, sql: &str) -> Vec<(String, i64)> {
    let res = db.query(sql).unwrap_or_else(|e| panic!("SQL failed: {sql}: {e}"));
    res.rows
        .iter()
        .map(|r| {
            (
                r[0].as_str().expect("group key string").to_string(),
                r[1].as_i64().expect("count integer"),
            )
        })
        .collect()
}

fn direct_topk_pairs(
    db: &TrajectDb,
    pattern: &str,
    replacement: &str,
) -> Option<Vec<(String, i64)>> {
    let keys = vec![CustomGroupKey::RegexpReplace {
        col: "Referer".to_string(),
        pattern: pattern.to_string(),
        replacement: replacement.to_string(),
    }];
    let aggs = vec![CustomFastAgg::CountStar];
    let opt = db
        .custom_tables()
        .aggregate_columnar_fast_keys_topk("rr", false, &[], &keys, &aggs, None)
        .unwrap();
    opt.map(|rows| {
        let mut pairs: Vec<(String, i64)> = rows
            .into_iter()
            .map(|(k, v)| {
                (
                    k[0].as_str().expect("group key string").to_string(),
                    v[0].as_i64().expect("count integer"),
                )
            })
            .collect();
        pairs.sort();
        pairs
    })
}

#[test]
fn test_tra67_columnar_regexp_replace_group_by_repro() {
    let dir = temp_dir("repro");
    let mut cfg = DbConfig::new(&dir);
    cfg.enable_query_cache = false;
    let db = TrajectDb::open(cfg).unwrap();

    db.query("CREATE TABLE rr (id Int64, Referer Nullable(String)) ENGINE = MergeTree() ORDER BY id")
        .unwrap();

    let urls = [
        "https://www.example.com/a",
        "https://example.com/b",
        "http://www.x.org/c",
    ];
    let rows: Vec<BTreeMap<String, JsonValue>> = urls
        .iter()
        .enumerate()
        .map(|(i, u)| {
            let mut m = BTreeMap::new();
            m.insert("id".to_string(), JsonValue::Int((i + 1) as i64));
            m.insert("Referer".to_string(), JsonValue::String((*u).to_string()));
            m
        })
        .collect();
    db.custom_tables().insert_rows("rr", rows).unwrap();

    let exp_host_with_www = vec![
        ("example.com".to_string(), 1),
        ("www.example.com".to_string(), 1),
        ("www.x.org".to_string(), 1),
    ];
    let exp_domain_stripped = vec![
        ("example.com".to_string(), 2),
        ("x.org".to_string(), 1),
    ];

    type RegexpCase<'a> = (&'a str, &'a str, &'a str, &'a [(String, i64)]);
    let cases: &[RegexpCase<'_>] = &[
        (
            "q1_backslash_2",
            r"^(https?)://([^/]+)/.*$",
            r"\2",
            &exp_host_with_www,
        ),
        (
            "q1_dollar_2",
            r"^(https?)://([^/]+)/.*$",
            "$2",
            &exp_host_with_www,
        ),
        (
            "q2_q28_braced_1",
            r"^https?://(?:www\.)?([^/]+)/.*$",
            "${1}",
            &exp_domain_stripped,
        ),
        (
            "q3_no_trailing_dollar",
            r"^https?://(?:www\.)?([^/]+)/.*",
            r"\1",
            &exp_domain_stripped,
        ),
        (
            "q3_noncap_scheme",
            r"^(?:https?)://(?:www\.)?([^/]+)/.*$",
            r"\1",
            &exp_domain_stripped,
        ),
        (
            "q28_exact_control",
            r"^https?://(?:www\.)?([^/]+)/.*$",
            r"\1",
            &exp_domain_stripped,
        ),
    ];

    for phase in ["pre_flush", "post_flush"] {
        for &(label, pat, repl, expected) in cases {
            let sql = format!(
                "SELECT REGEXP_REPLACE(Referer, '{pat}', '{repl}') AS k, COUNT(*) AS c \
                 FROM rr GROUP BY k ORDER BY k"
            );
            let got = query_pairs(&db, &sql);
            assert_eq!(
                got.as_slice(),
                expected,
                "[{phase}] SQL mismatch for `{label}` (pat=`{pat}`, repl=`{repl}`)"
            );

            if let Some(direct) = direct_topk_pairs(&db, pat, repl) {
                assert_eq!(
                    direct.as_slice(),
                    expected,
                    "[{phase}] direct aggregate_columnar_fast_keys_topk mismatch for `{label}`"
                );
            }
        }
        if phase == "pre_flush" {
            db.custom_tables().flush_table("rr").unwrap();
            let seg = dir.join("custom_tables").join("rr").join("seg_000001.ctseg");
            assert!(
                seg.exists(),
                "flush_table must write {seg:?} so post_flush reads a .ctseg segment"
            );
        }
    }

    let _ = fs::remove_dir_all(&dir);
}
