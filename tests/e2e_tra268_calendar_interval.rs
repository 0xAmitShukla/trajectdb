//! E2E verification for TRA-268:
//! Exact Gregorian calendar math for `± INTERVAL n MONTH|QUARTER|YEAR` across Int64
//! nanosecond timestamps, `toDateTime`/`toStartOfMonth`/`now()`, `TIMESTAMP '...'` literals,
//! scaled/negated/compound intervals, WHERE filters (memtable & flushed), and
//! `addMonths`/`subtractMonths`/`addYears`/`subtractYears`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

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
    let dir = std::env::temp_dir().join(format!("trajectdb_tra268_{prefix}_{pid}_{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn tra268_calendar_intervals_timestamps_compound_and_filters() {
    let g = DirGuard(temp_dir("cal_interval"));
    let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();

    // Check 1: Repros 1-5 on Int64 nanosecond timestamps
    let r = db
        .query(
            "SELECT \
                formatDateTime(toStartOfMonth(toDateTime('2026-08-15 10:00:00')) - INTERVAL 1 MONTH, '%F'), \
                formatDateTime(toDateTime('2026-03-01 00:00:00') - INTERVAL 1 MONTH, '%F'), \
                formatDateTime(toDateTime('2026-03-31 00:00:00') - INTERVAL 1 MONTH, '%F'), \
                formatDateTime(toDateTime('2026-01-31 00:00:00') + INTERVAL 1 MONTH, '%F'), \
                formatDateTime(toDateTime('2024-03-01 00:00:00') - INTERVAL 1 YEAR, '%F')",
        )
        .unwrap();
    assert_eq!(r.rows[0][0].as_str(), Some("2026-07-01"));
    assert_eq!(r.rows[0][1].as_str(), Some("2026-02-01"));
    assert_eq!(r.rows[0][2].as_str(), Some("2026-02-28"));
    assert_eq!(r.rows[0][3].as_str(), Some("2026-02-28"));
    assert_eq!(r.rows[0][4].as_str(), Some("2023-03-01"));

    // Check 2: Preserve time of day across month-end clamping
    let r2 = db
        .query("SELECT formatDateTime(toDateTime('2026-01-31 13:45:10') + INTERVAL 1 MONTH, '%F %T')")
        .unwrap();
    assert_eq!(r2.rows[0][0].as_str(), Some("2026-02-28 13:45:10"));

    // Check 3: Scaled, negated, and compound calendar intervals never fall back to 30-day steps
    let r3 = db
        .query(
            "SELECT \
                formatDateTime(toDateTime('2026-03-31 00:00:00') - 2 * INTERVAL 1 MONTH, '%F'), \
                formatDateTime(toDateTime('2026-03-31 00:00:00') + (-INTERVAL 1 MONTH), '%F'), \
                formatDateTime(toDateTime('2026-01-31 00:00:00') + (INTERVAL 1 MONTH + INTERVAL 1 DAY), '%F'), \
                formatDateTime(toDateTime('2026-01-31 00:00:00') + INTERVAL 1 QUARTER, '%F')",
        )
        .unwrap();
    assert_eq!(r3.rows[0][0].as_str(), Some("2026-01-31"));
    assert_eq!(r3.rows[0][1].as_str(), Some("2026-02-28"));
    assert_eq!(r3.rows[0][2].as_str(), Some("2026-03-01"));
    assert_eq!(r3.rows[0][3].as_str(), Some("2026-04-30"));

    // Check 4: TIMESTAMP literals with DAY and MONTH intervals
    let r4 = db
        .query(
            "SELECT \
                TIMESTAMP '2026-03-01 00:00:00' - INTERVAL 1 DAY, \
                TIMESTAMP '2026-03-31 00:00:00' - INTERVAL 1 MONTH",
        )
        .unwrap();
    assert_eq!(r4.rows[0][0].as_str(), Some("2026-02-28 00:00:00"));
    assert_eq!(r4.rows[0][1].as_str(), Some("2026-02-28 00:00:00"));

    // addMonths / subtractMonths / addYears / subtractYears helpers
    let helpers = db
        .query(
            "SELECT \
                formatDateTime(addMonths(toDateTime('2026-01-31 12:00:00'), 1), '%F %T'), \
                formatDateTime(subtractMonths(toDateTime('2026-08-01 00:00:00'), 1), '%F'), \
                formatDateTime(addYears(toDateTime('2024-02-29 06:00:00'), 1), '%F %T'), \
                formatDateTime(subtractYears(toDateTime('2024-03-01 00:00:00'), 1), '%F')",
        )
        .unwrap();
    assert_eq!(helpers.rows[0][0].as_str(), Some("2026-02-28 12:00:00"));
    assert_eq!(helpers.rows[0][1].as_str(), Some("2026-07-01"));
    assert_eq!(helpers.rows[0][2].as_str(), Some("2025-02-28 06:00:00"));
    assert_eq!(helpers.rows[0][3].as_str(), Some("2023-03-01"));

    // Check 5: Report filter on custom table (both before and after flush)
    db.query("CREATE TABLE r (id Int64, ts Int64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query("INSERT INTO r VALUES (1, 1782907200000000000), (2, 1784116800000000000)")
        .unwrap();
    let filter_sql = "SELECT count() FROM r WHERE ts >= toStartOfMonth(toDateTime('2026-08-15 10:00:00')) - INTERVAL 1 MONTH AND ts < toStartOfMonth(toDateTime('2026-08-15 10:00:00'))";
    assert_eq!(db.query(filter_sql).unwrap().rows[0][0].as_i64(), Some(2));
    db.flush().unwrap();
    assert_eq!(db.query(filter_sql).unwrap().rows[0][0].as_i64(), Some(2));

    // Check 6: Positive controls
    let pc = db
        .query(
            "SELECT \
                DATE '2023-01-31' + INTERVAL '1' MONTH, \
                toDateTime('2026-03-01 00:00:00') - (toDateTime('2026-03-01 00:00:00') - INTERVAL 1 DAY), \
                formatDateTime(toStartOfInterval(toDateTime('2026-08-15 10:00:00'), INTERVAL 1 MONTH), '%F')",
        )
        .unwrap();
    assert_eq!(pc.rows[0][0].as_str(), Some("2023-02-28"));
    assert_eq!(pc.rows[0][1].as_i64(), Some(86_400_000_000_000));
    assert_eq!(pc.rows[0][2].as_str(), Some("2026-08-01"));

    // Check 7: Fractional fixed-unit intervals are exact durations, not rounded counts
    let frac = db
        .query(
            "SELECT \
                toDateTime('2026-03-01 00:00:00') - (toDateTime('2026-03-01 00:00:00') - INTERVAL 1.5 HOUR), \
                toDateTime('2026-03-01 00:00:00') - (toDateTime('2026-03-01 00:00:00') - INTERVAL 0.5 HOUR), \
                TIMESTAMP '2026-03-01 00:00:00' - INTERVAL 1.5 HOUR",
        )
        .unwrap();
    assert_eq!(frac.rows[0][0].as_i64(), Some(5_400_000_000_000));
    assert_eq!(frac.rows[0][1].as_i64(), Some(1_800_000_000_000));
    assert_eq!(frac.rows[0][2].as_str(), Some("2026-02-28 22:30:00"));

    // A fractional calendar unit has no exact month count and must be rejected
    assert!(db
        .query("SELECT toDateTime('2026-03-01 00:00:00') - INTERVAL 1.5 MONTH")
        .is_err());
}
