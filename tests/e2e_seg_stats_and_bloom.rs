//! E2E SQL verification for Columnar segment stats (CTS1) and split-block bloom (CTB1):
//! - `CTS1` additive `.ctseg` directory trailer (exact `(non_null_count, sum_i128)` metadata-only
//!   ungrouped aggregation for `Q02`, `Q03`, `Q29` (`90x SUM(ResolutionWidth + 0..89)`),
//!   `COUNT(*)`, `COUNT(col)`, `SUM(col)`, `SUM(col +/- k)`, `AVG(col)`, `MIN(col)`, `MAX(col)`).
//! - `CTB1` per-segment compact integer Split-Block Bloom filter (`<seg>.ctb`) for point lookups
//!   (`Q19`: `WHERE UserID = 435090932899640449`) and `IN (...)` queries.

use std::fs;
use std::path::PathBuf;
use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::storage::custom_tables::BulkColumnInput;

fn tmp_dir(tag: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_e2e_cts1_{tag}_{}_{}",
        std::process::id(),
        nanos
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn test_e2e_cts1_cts1_q02_q03_q29_nulls_empty_delete_and_replacing_fallback() {
    let dir = tmp_dir("cts1_sql");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    db.query(
        "CREATE TABLE hits_cts1 (
            CounterID Int64,
            UserID Int64,
            AdvEngineID Int16,
            ResolutionWidth Nullable(Int32)
        ) ENGINE = MergeTree() ORDER BY CounterID",
    )
    .unwrap();

    // 1. Empty table returns 0 for COUNT and NULL for SUM/AVG/MIN/MAX.
    let empty_q = db
        .query("SELECT COUNT(*), COUNT(ResolutionWidth), SUM(AdvEngineID), AVG(ResolutionWidth), MIN(ResolutionWidth), MAX(ResolutionWidth) FROM hits_cts1")
        .unwrap();
    assert_eq!(empty_q.rows.len(), 1);
    assert_eq!(empty_q.rows[0][0], JsonValue::Int(0));
    assert_eq!(empty_q.rows[0][1], JsonValue::Int(0));
    assert_eq!(empty_q.rows[0][2], JsonValue::Null);
    assert_eq!(empty_q.rows[0][3], JsonValue::Null);
    assert_eq!(empty_q.rows[0][4], JsonValue::Null);
    assert_eq!(empty_q.rows[0][5], JsonValue::Null);

    // 2. Populate 4 segments (2,000 rows total) with NULLs, negatives, and huge 64-bit UserIDs.
    let mut exp_adv_sum: i128 = 0;
    let mut exp_width_sum: i128 = 0;
    let mut exp_width_nn: i128 = 0;
    let mut exp_uid_sum: i128 = 0;
    let mut exp_width_min = i64::MAX;
    let mut exp_width_max = i64::MIN;
    let total_rows = 2000usize;
    for s in 0..4usize {
        let n = 500usize;
        let mut cids = Vec::with_capacity(n);
        let mut uids = Vec::with_capacity(n);
        let mut advs = Vec::with_capacity(n);
        let mut widths = Vec::with_capacity(n);
        let mut w_nulls = vec![0u8; n.div_ceil(8)];
        for i in 0..n {
            let g = (s * n + i) as i64;
            cids.push(g);
            let uid = if g % 2 == 0 {
                435_090_932_899_640_000i64 + g * 1_000_003
            } else {
                -210_000_000_000_000_000i64 - g * 997
            };
            uids.push(uid);
            exp_uid_sum += i128::from(uid);

            let adv = (g % 13) - 6;
            advs.push(adv);
            exp_adv_sum += i128::from(adv);

            if g % 7 == 0 {
                w_nulls[i >> 3] |= 1u8 << (i & 7);
                widths.push(0);
            } else {
                let w = 800 + (g % 1120) - 200;
                widths.push(w);
                exp_width_sum += i128::from(w);
                exp_width_nn += 1;
                exp_width_min = exp_width_min.min(w);
                exp_width_max = exp_width_max.max(w);
            }
        }
        db.custom_tables()
            .ingest_columnar_segment_no_wal(
                "hits_cts1",
                n,
                vec![
                    ("CounterID".into(), BulkColumnInput::Int64 { values: cids, null_bm: None }),
                    ("UserID".into(), BulkColumnInput::Int64 { values: uids, null_bm: None }),
                    ("AdvEngineID".into(), BulkColumnInput::Int64 { values: advs, null_bm: None }),
                    (
                        "ResolutionWidth".into(),
                        BulkColumnInput::Int64 {
                            values: widths,
                            null_bm: Some(w_nulls),
                        },
                    ),
                ],
            )
            .unwrap();
    }

    // Q02: SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth), MIN, MAX, COUNT(ResolutionWidth)
    let q02 = db
        .query("SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth), COUNT(ResolutionWidth), MIN(ResolutionWidth), MAX(ResolutionWidth) FROM hits_cts1")
        .unwrap();
    assert_eq!(
        db.custom_tables().last_scan_cts1_meta_hits("hits_cts1").unwrap(),
        1,
        "Q02 must hit CTS1 metadata-only path"
    );
    assert_eq!(q02.rows[0][0], JsonValue::Int(exp_adv_sum as i64));
    assert_eq!(q02.rows[0][1], JsonValue::Int(total_rows as i64));
    let got_avg = q02.rows[0][2].as_f64().unwrap();
    let exp_avg = (exp_width_sum as f64) / (exp_width_nn as f64);
    assert!((got_avg - exp_avg).abs() < 1e-9, "Q02 AVG mismatch: {got_avg} vs {exp_avg}");
    assert_eq!(q02.rows[0][3], JsonValue::Int(exp_width_nn as i64));
    assert_eq!(q02.rows[0][4], JsonValue::Int(exp_width_min));
    assert_eq!(q02.rows[0][5], JsonValue::Int(exp_width_max));

    // Q03: AVG(UserID) across huge positive + negative 64-bit integers
    let q03 = db.query("SELECT AVG(UserID) FROM hits_cts1").unwrap();
    assert_eq!(
        db.custom_tables().last_scan_cts1_meta_hits("hits_cts1").unwrap(),
        1,
        "Q03 must hit CTS1 metadata-only path"
    );
    let got_q03 = q03.rows[0][0].as_f64().unwrap();
    let exp_q03 = (exp_uid_sum as f64) / (total_rows as f64);
    assert!((got_q03 - exp_q03).abs() <= exp_q03.abs() * 1e-12);

    // Q29: 90x SUM(ResolutionWidth + 0..89) + SUM(ResolutionWidth - 5)
    let mut exprs: Vec<String> = (0..90)
        .map(|k| {
            if k == 0 {
                "SUM(ResolutionWidth)".to_string()
            } else {
                format!("SUM(ResolutionWidth + {k})")
            }
        })
        .collect();
    exprs.push("SUM(ResolutionWidth - 5)".to_string());
    let q29_sql = format!("SELECT {} FROM hits_cts1", exprs.join(", "));
    let q29 = db.query(&q29_sql).unwrap();
    assert_eq!(
        db.custom_tables().last_scan_cts1_meta_hits("hits_cts1").unwrap(),
        1,
        "Q29 must hit CTS1 metadata-only path"
    );
    for k in 0..90i128 {
        let want = (exp_width_sum + k * exp_width_nn) as i64;
        assert_eq!(q29.rows[0][k as usize], JsonValue::Int(want), "Q29 col +{k}");
    }
    assert_eq!(
        q29.rows[0][90],
        JsonValue::Int((exp_width_sum - 5 * exp_width_nn) as i64),
        "Q29 SUM(ResolutionWidth - 5)"
    );

    // 3. DELETE FROM rewrites segments cleanly and keeps CTS1 exact!
    db.query("DELETE FROM hits_cts1 WHERE CounterID < 100").unwrap();
    let after_del = db
        .query("SELECT COUNT(*), SUM(AdvEngineID) FROM hits_cts1")
        .unwrap();
    assert_eq!(after_del.rows[0][0], JsonValue::Int(1900));
    let expected_del_adv: i64 = (100..2000i64).map(|g| (g % 13) - 6).sum();
    assert_eq!(after_del.rows[0][1], JsonValue::Int(expected_del_adv));

    // 4. ReplacingMergeTree with uncompacted tombstone rows MUST fall back cleanly under FINAL!
    db.query(
        "CREATE TABLE rmt_cts1 (
            id Int64,
            v Int64,
            ver Int64,
            is_del Int8
        ) ENGINE = ReplacingMergeTree(ver, is_del) ORDER BY id",
    )
    .unwrap();
    let mut ins = String::from("INSERT INTO rmt_cts1 (id, v, ver, is_del) VALUES ");
    for i in 0..200i64 {
        if i > 0 {
            ins.push_str(", ");
        }
        ins.push_str(&format!("({i}, {}, 1, 0)", i * 10));
    }
    db.query(&ins).unwrap();
    db.custom_tables().flush_table("rmt_cts1").unwrap();
    // Insert tombstones for ids 0..50 into a second segment (uncompacted!)
    let mut tomb = String::from("INSERT INTO rmt_cts1 (id, v, ver, is_del) VALUES ");
    for i in 0..50i64 {
        if i > 0 {
            tomb.push_str(", ");
        }
        tomb.push_str(&format!("({i}, 999999, 2, 1)"));
    }
    db.query(&tomb).unwrap();
    db.custom_tables().flush_table("rmt_cts1").unwrap();

    let rmt_res = db
        .query("SELECT COUNT(*), SUM(v) FROM rmt_cts1 FINAL")
        .unwrap();
    let want_rmt_sum: i64 = (50..200i64).map(|i| i * 10).sum();
    assert_eq!(rmt_res.rows[0][0], JsonValue::Int(150));
    assert_eq!(rmt_res.rows[0][1], JsonValue::Int(want_rmt_sum));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_e2e_cts1_ctb1_q19_point_lookup_and_in_list_sql() {
    let dir = tmp_dir("ctb1_sql");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
    db.query(
        "CREATE TABLE hits_q19 (
            CounterID Int64,
            UserID Nullable(Int64),
            URL String
        ) ENGINE = MergeTree() ORDER BY CounterID",
    )
    .unwrap();

    let needle_64: i64 = 435_090_932_899_640_449;
    let needle_2: i64 = 8_765_432;
    let absent: i64 = 333_333_333_333_333_333;
    let n = 400usize;
    for s in 0..16usize {
        let mut cids = Vec::with_capacity(n);
        let mut uids = Vec::with_capacity(n);
        let mut null_bm = vec![0u8; n.div_ceil(8)];
        let mut urls = Vec::with_capacity(n);
        for i in 0..n {
            cids.push((s * n + i) as i64);
            if i == 0 {
                uids.push(1 + s as i64);
            } else if i == 1 {
                uids.push(i64::MAX - 50 - s as i64);
            } else if i % 40 == 5 {
                // Include NULLs to verify NULL semantics (never falsely matched or breaking Bloom)
                null_bm[i >> 3] |= 1u8 << (i & 7);
                uids.push(0);
            } else if s == 5 && i == 77 {
                uids.push(needle_64);
            } else if s == 11 && i == 88 {
                uids.push(needle_2);
            } else {
                uids.push(50_000_000_000i64 + (s as i64) * 5_000_000_000i64 + (i as i64) * 104_729);
            }
            urls.push(format!("https://example.com/s{s}/r{i}"));
        }
        db.custom_tables()
            .ingest_columnar_segment_no_wal(
                "hits_q19",
                n,
                vec![
                    ("CounterID".into(), BulkColumnInput::Int64 { values: cids, null_bm: None }),
                    (
                        "UserID".into(),
                        BulkColumnInput::Int64 {
                            values: uids,
                            null_bm: Some(null_bm),
                        },
                    ),
                    ("URL".into(), BulkColumnInput::Str { values: urls, null_bm: None }),
                ],
            )
            .unwrap();
    }

    // Q19 SQL point lookup (`> 2^53` integer constant!)
    let q19 = db
        .query(&format!(
            "SELECT UserID, URL FROM hits_q19 WHERE UserID = {needle_64}"
        ))
        .unwrap();
    assert_eq!(q19.rows.len(), 1);
    assert_eq!(q19.rows[0][0], JsonValue::Int(needle_64));
    assert_eq!(
        q19.rows[0][1],
        JsonValue::String("https://example.com/s5/r77".into())
    );
    let pruned_q19 = db
        .custom_tables()
        .table_disk_stats("hits_q19")
        .unwrap()
        .last_scan_segments_pruned;
    assert!(
        pruned_q19 >= 13,
        "Q19 SQL must prune >=13/16 overlapping segments via CTB1 Bloom, pruned={pruned_q19}"
    );

    // SQL IN (...) lookup mixing > 2^53, small int, and absent value
    let q_in = db
        .query(&format!(
            "SELECT UserID FROM hits_q19 WHERE UserID IN ({needle_64}, {needle_2}, {absent}) ORDER BY UserID"
        ))
        .unwrap();
    assert_eq!(q_in.rows.len(), 2);
    assert_eq!(q_in.rows[0][0], JsonValue::Int(needle_2));
    assert_eq!(q_in.rows[1][0], JsonValue::Int(needle_64));
    let pruned_in = db
        .custom_tables()
        .table_disk_stats("hits_q19")
        .unwrap()
        .last_scan_segments_pruned;
    assert!(
        pruned_in >= 12,
        "SQL IN (...) must prune >=12/16 overlapping segments via CTB1 Bloom, pruned={pruned_in}"
    );

    // NULL semantics: UserID = 0 must NOT match NULL rows!
    let q_zero = db
        .query("SELECT COUNT(*) FROM hits_q19 WHERE UserID = 0")
        .unwrap();
    assert_eq!(q_zero.rows[0][0], JsonValue::Int(0));

    let _ = fs::remove_dir_all(&dir);
}
