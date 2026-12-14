//! Permanent CI end-to-end regression test for ALL 22 official TPC-H SQL queries (`Q01`–`Q22`)
//! on a deterministic multi-segment `.ctseg` dataset covering all 8 TPC-H tables
//! (`region`, `nation`, `supplier`, `customer`, `part`, `partsupp`, `orders`, `lineitem`).
//!
//! Exercises:
//! - Multi-segment `.ctseg` flushing (`orders` and `lineitem` across 2 segments each) so all
//!   multi-segment flat-tile, radix, BloomInt, and vectorized streaming join paths run.
//! - Multi-statement `Q15` (`CREATE VIEW revenue0 ...; SELECT ...; DROP VIEW revenue0;`).
//! - Correlated subquery decorrelation Patterns 1/2/3 (`Q02`, `Q04`, `Q17`, `Q20`, `Q21`, `Q22`).
//! - `LEFT OUTER JOIN` + `NOT LIKE` multi-needle SIMD (`Q13`), `COUNT(DISTINCT)` (`Q16`),
//!   `HAVING` (`Q11`, `Q18`), cyclic equi-joins (`Q05`), `EXTRACT(YEAR FROM ...)` (`Q07`/`Q08`/`Q09`),
//!   composite 2-int PK lookup (`Q09`), and `query_cache_hits == 0` with query cache disabled.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use trajectdb::codec::json::JsonValue;
use trajectdb::storage::custom_tables::{
    CustomColDef, CustomColType, CustomRow, CustomTableEngine, CustomTableSchema,
};
use trajectdb::{DbConfig, QueryResult, TrajectDb};

static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(1);

fn temp_test_dir(tag: &str) -> PathBuf {
    let id = TEST_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_v115_tpch22_{tag}_{}_{}",
        std::process::id(),
        id
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn col(name: &str, ct: CustomColType) -> CustomColDef {
    CustomColDef::new(name, ct)
}

fn row(pairs: &[(&str, JsonValue)]) -> CustomRow {
    let mut m = BTreeMap::new();
    for (k, v) in pairs {
        m.insert((*k).to_string(), v.clone());
    }
    m
}

fn i(v: i64) -> JsonValue {
    JsonValue::Int(v)
}

fn f(v: f64) -> JsonValue {
    JsonValue::Float(v)
}

fn s(v: &str) -> JsonValue {
    JsonValue::String(v.to_string())
}

fn assert_num_close(actual: &JsonValue, expected: f64, label: &str) {
    let av = match actual {
        JsonValue::Float(x) => *x,
        JsonValue::Int(x) => *x as f64,
        other => panic!("{label}: expected numeric value near {expected}, got {other:?}"),
    };
    let tol = 1e-6 * expected.abs().max(1.0);
    assert!(
        (av - expected).abs() <= tol,
        "{label}: actual={av} expected={expected} diff={}",
        (av - expected).abs()
    );
}

fn assert_int_eq(actual: &JsonValue, expected: i64, label: &str) {
    match actual {
        JsonValue::Int(x) => assert_eq!(*x, expected, "{label}"),
        JsonValue::Float(x) if (*x - expected as f64).abs() < 1e-9 => {}
        other => panic!("{label}: expected int {expected}, got {other:?}"),
    }
}

fn assert_str_eq(actual: &JsonValue, expected: &str, label: &str) {
    assert_eq!(actual, &JsonValue::String(expected.to_string()), "{label}");
}

fn create_and_populate_tpch_db(dir: &PathBuf) -> TrajectDb {
    let mut cfg = DbConfig::new(dir);
    cfg.enable_query_cache = false;
    cfg.query_cache_capacity = 0;
    let db = TrajectDb::open(cfg).unwrap();

    // 1. Register all 8 official TPC-H schemas with identical sort keys to `tpch_bench`.
    let schemas = vec![
        CustomTableSchema::new(
            "region",
            vec![
                col("r_regionkey", CustomColType::Int64),
                col("r_name", CustomColType::String),
                col("r_comment", CustomColType::String),
            ],
            CustomTableEngine::MergeTree,
            vec!["r_regionkey".into()],
        ),
        CustomTableSchema::new(
            "nation",
            vec![
                col("n_nationkey", CustomColType::Int64),
                col("n_name", CustomColType::String),
                col("n_regionkey", CustomColType::Int64),
                col("n_comment", CustomColType::String),
            ],
            CustomTableEngine::MergeTree,
            vec!["n_nationkey".into()],
        ),
        CustomTableSchema::new(
            "supplier",
            vec![
                col("s_suppkey", CustomColType::Int64),
                col("s_name", CustomColType::String),
                col("s_address", CustomColType::String),
                col("s_nationkey", CustomColType::Int64),
                col("s_phone", CustomColType::String),
                col("s_acctbal", CustomColType::Float64),
                col("s_comment", CustomColType::String),
            ],
            CustomTableEngine::MergeTree,
            vec!["s_suppkey".into()],
        ),
        CustomTableSchema::new(
            "customer",
            vec![
                col("c_custkey", CustomColType::Int64),
                col("c_name", CustomColType::String),
                col("c_address", CustomColType::String),
                col("c_nationkey", CustomColType::Int64),
                col("c_phone", CustomColType::String),
                col("c_acctbal", CustomColType::Float64),
                col("c_mktsegment", CustomColType::String),
                col("c_comment", CustomColType::String),
            ],
            CustomTableEngine::MergeTree,
            vec!["c_custkey".into()],
        ),
        CustomTableSchema::new(
            "part",
            vec![
                col("p_partkey", CustomColType::Int64),
                col("p_name", CustomColType::String),
                col("p_mfgr", CustomColType::String),
                col("p_brand", CustomColType::String),
                col("p_type", CustomColType::String),
                col("p_size", CustomColType::Int64),
                col("p_container", CustomColType::String),
                col("p_retailprice", CustomColType::Float64),
                col("p_comment", CustomColType::String),
            ],
            CustomTableEngine::MergeTree,
            vec!["p_partkey".into()],
        ),
        CustomTableSchema::new(
            "partsupp",
            vec![
                col("ps_partkey", CustomColType::Int64),
                col("ps_suppkey", CustomColType::Int64),
                col("ps_availqty", CustomColType::Int64),
                col("ps_supplycost", CustomColType::Float64),
                col("ps_comment", CustomColType::String),
            ],
            CustomTableEngine::MergeTree,
            vec!["ps_partkey".into(), "ps_suppkey".into()],
        ),
        CustomTableSchema::new(
            "orders",
            vec![
                col("o_orderkey", CustomColType::Int64),
                col("o_custkey", CustomColType::Int64),
                col("o_orderstatus", CustomColType::String),
                col("o_totalprice", CustomColType::Float64),
                col("o_orderdate", CustomColType::String),
                col("o_orderpriority", CustomColType::String),
                col("o_clerk", CustomColType::String),
                col("o_shippriority", CustomColType::Int64),
                col("o_comment", CustomColType::String),
            ],
            CustomTableEngine::MergeTree,
            vec!["o_orderdate".into(), "o_orderkey".into()],
        ),
        CustomTableSchema::new(
            "lineitem",
            vec![
                col("l_orderkey", CustomColType::Int64),
                col("l_partkey", CustomColType::Int64),
                col("l_suppkey", CustomColType::Int64),
                col("l_linenumber", CustomColType::Int64),
                col("l_quantity", CustomColType::Float64),
                col("l_extendedprice", CustomColType::Float64),
                col("l_discount", CustomColType::Float64),
                col("l_tax", CustomColType::Float64),
                col("l_returnflag", CustomColType::String),
                col("l_linestatus", CustomColType::String),
                col("l_shipdate", CustomColType::String),
                col("l_commitdate", CustomColType::String),
                col("l_receiptdate", CustomColType::String),
                col("l_shipinstruct", CustomColType::String),
                col("l_shipmode", CustomColType::String),
                col("l_comment", CustomColType::String),
            ],
            CustomTableEngine::MergeTree,
            vec!["l_shipdate".into(), "l_orderkey".into()],
        ),
    ];
    for sc in schemas {
        db.custom_tables().create_table(sc, false).unwrap();
    }

    // 2. Populate deterministic rows crafted so ALL 22 official TPC-H queries return non-empty exact results.
    let regions = vec![
        row(&[("r_regionkey", i(0)), ("r_name", s("AFRICA")), ("r_comment", s("r0"))]),
        row(&[("r_regionkey", i(1)), ("r_name", s("AMERICA")), ("r_comment", s("r1"))]),
        row(&[("r_regionkey", i(2)), ("r_name", s("ASIA")), ("r_comment", s("r2"))]),
        row(&[("r_regionkey", i(3)), ("r_name", s("EUROPE")), ("r_comment", s("r3"))]),
        row(&[("r_regionkey", i(4)), ("r_name", s("MIDDLE EAST")), ("r_comment", s("r4"))]),
    ];
    db.custom_tables().insert_rows("region", regions).unwrap();
    db.custom_tables().flush_table("region").unwrap();

    let nations = vec![
        row(&[("n_nationkey", i(1)), ("n_name", s("BRAZIL")), ("n_regionkey", i(1)), ("n_comment", s("n1"))]),
        row(&[("n_nationkey", i(2)), ("n_name", s("CANADA")), ("n_regionkey", i(1)), ("n_comment", s("n2"))]),
        row(&[("n_nationkey", i(3)), ("n_name", s("FRANCE")), ("n_regionkey", i(3)), ("n_comment", s("n3"))]),
        row(&[("n_nationkey", i(4)), ("n_name", s("GERMANY")), ("n_regionkey", i(3)), ("n_comment", s("n4"))]),
        row(&[("n_nationkey", i(5)), ("n_name", s("INDIA")), ("n_regionkey", i(2)), ("n_comment", s("n5"))]),
        row(&[("n_nationkey", i(6)), ("n_name", s("SAUDI ARABIA")), ("n_regionkey", i(4)), ("n_comment", s("n6"))]),
    ];
    db.custom_tables().insert_rows("nation", nations).unwrap();
    db.custom_tables().flush_table("nation").unwrap();

    let suppliers = vec![
        row(&[("s_suppkey", i(1)), ("s_name", s("Supp#001")), ("s_address", s("Addr1")), ("s_nationkey", i(3)), ("s_phone", s("13-111-1111")), ("s_acctbal", f(500.0)), ("s_comment", s("regular"))]),
        row(&[("s_suppkey", i(2)), ("s_name", s("Supp#002")), ("s_address", s("Addr2")), ("s_nationkey", i(4)), ("s_phone", s("14-222-2222")), ("s_acctbal", f(400.0)), ("s_comment", s("regular"))]),
        row(&[("s_suppkey", i(3)), ("s_name", s("Supp#003")), ("s_address", s("Addr3")), ("s_nationkey", i(5)), ("s_phone", s("15-333-3333")), ("s_acctbal", f(300.0)), ("s_comment", s("regular"))]),
        row(&[("s_suppkey", i(4)), ("s_name", s("Supp#004")), ("s_address", s("Addr4")), ("s_nationkey", i(1)), ("s_phone", s("16-444-4444")), ("s_acctbal", f(600.0)), ("s_comment", s("regular"))]),
        row(&[("s_suppkey", i(5)), ("s_name", s("Supp#005")), ("s_address", s("Addr5")), ("s_nationkey", i(2)), ("s_phone", s("17-555-5555")), ("s_acctbal", f(700.0)), ("s_comment", s("regular"))]),
        row(&[("s_suppkey", i(6)), ("s_name", s("Supp#006")), ("s_address", s("Addr6")), ("s_nationkey", i(6)), ("s_phone", s("18-666-6666")), ("s_acctbal", f(800.0)), ("s_comment", s("regular"))]),
        row(&[("s_suppkey", i(7)), ("s_name", s("Supp#007")), ("s_address", s("Addr7")), ("s_nationkey", i(6)), ("s_phone", s("19-777-7777")), ("s_acctbal", f(200.0)), ("s_comment", s("bad Customer with Complaints"))]),
    ];
    db.custom_tables().insert_rows("supplier", suppliers).unwrap();
    db.custom_tables().flush_table("supplier").unwrap();

    let customers = vec![
        row(&[("c_custkey", i(1)), ("c_name", s("Cust#1")), ("c_address", s("CAddr1")), ("c_nationkey", i(3)), ("c_phone", s("13-000-0001")), ("c_acctbal", f(100.0)), ("c_mktsegment", s("BUILDING")), ("c_comment", s("c1"))]),
        row(&[("c_custkey", i(2)), ("c_name", s("Cust#2")), ("c_address", s("CAddr2")), ("c_nationkey", i(4)), ("c_phone", s("14-000-0002")), ("c_acctbal", f(200.0)), ("c_mktsegment", s("AUTOMOBILE")), ("c_comment", s("c2"))]),
        row(&[("c_custkey", i(3)), ("c_name", s("Cust#3")), ("c_address", s("CAddr3")), ("c_nationkey", i(5)), ("c_phone", s("15-000-0003")), ("c_acctbal", f(300.0)), ("c_mktsegment", s("BUILDING")), ("c_comment", s("c3"))]),
        row(&[("c_custkey", i(4)), ("c_name", s("Cust#4")), ("c_address", s("CAddr4")), ("c_nationkey", i(1)), ("c_phone", s("16-000-0004")), ("c_acctbal", f(400.0)), ("c_mktsegment", s("MACHINERY")), ("c_comment", s("c4"))]),
        row(&[("c_custkey", i(5)), ("c_name", s("Cust#5")), ("c_address", s("CAddr5")), ("c_nationkey", i(2)), ("c_phone", s("13-000-0005")), ("c_acctbal", f(600.0)), ("c_mktsegment", s("HOUSEHOLD")), ("c_comment", s("c5"))]),
        row(&[("c_custkey", i(6)), ("c_name", s("Cust#6")), ("c_address", s("CAddr6")), ("c_nationkey", i(3)), ("c_phone", s("31-000-0006")), ("c_acctbal", f(900.0)), ("c_mktsegment", s("HOUSEHOLD")), ("c_comment", s("c6"))]),
    ];
    db.custom_tables().insert_rows("customer", customers).unwrap();
    db.custom_tables().flush_table("customer").unwrap();

    let parts = vec![
        row(&[("p_partkey", i(1)), ("p_name", s("forest green widget")), ("p_mfgr", s("Mfgr#1")), ("p_brand", s("Brand#12")), ("p_type", s("PROMO BRUSHED BRASS")), ("p_size", i(15)), ("p_container", s("SM CASE")), ("p_retailprice", f(100.0)), ("p_comment", s("p1"))]),
        row(&[("p_partkey", i(2)), ("p_name", s("shiny steel plate")), ("p_mfgr", s("Mfgr#2")), ("p_brand", s("Brand#23")), ("p_type", s("ECONOMY ANODIZED STEEL")), ("p_size", i(3)), ("p_container", s("MED BOX")), ("p_retailprice", f(200.0)), ("p_comment", s("p2"))]),
        row(&[("p_partkey", i(3)), ("p_name", s("small bolt")), ("p_mfgr", s("Mfgr#3")), ("p_brand", s("Brand#12")), ("p_type", s("STANDARD TIN")), ("p_size", i(3)), ("p_container", s("SM CASE")), ("p_retailprice", f(50.0)), ("p_comment", s("p3"))]),
        row(&[("p_partkey", i(4)), ("p_name", s("large pipe")), ("p_mfgr", s("Mfgr#4")), ("p_brand", s("Brand#34")), ("p_type", s("MEDIUM POLISHED COPPER")), ("p_size", i(9)), ("p_container", s("LG CASE")), ("p_retailprice", f(150.0)), ("p_comment", s("p4"))]),
    ];
    db.custom_tables().insert_rows("part", parts).unwrap();
    db.custom_tables().flush_table("part").unwrap();

    let partsupp = vec![
        row(&[("ps_partkey", i(1)), ("ps_suppkey", i(1)), ("ps_availqty", i(100)), ("ps_supplycost", f(10.0)), ("ps_comment", s("ps11"))]),
        row(&[("ps_partkey", i(1)), ("ps_suppkey", i(2)), ("ps_availqty", i(50)), ("ps_supplycost", f(20.0)), ("ps_comment", s("ps12"))]),
        row(&[("ps_partkey", i(1)), ("ps_suppkey", i(3)), ("ps_availqty", i(60)), ("ps_supplycost", f(12.0)), ("ps_comment", s("ps13"))]),
        row(&[("ps_partkey", i(1)), ("ps_suppkey", i(5)), ("ps_availqty", i(100)), ("ps_supplycost", f(15.0)), ("ps_comment", s("ps15"))]),
        row(&[("ps_partkey", i(1)), ("ps_suppkey", i(6)), ("ps_availqty", i(70)), ("ps_supplycost", f(8.0)), ("ps_comment", s("ps16"))]),
        row(&[("ps_partkey", i(1)), ("ps_suppkey", i(7)), ("ps_availqty", i(70)), ("ps_supplycost", f(9.0)), ("ps_comment", s("ps17"))]),
        row(&[("ps_partkey", i(2)), ("ps_suppkey", i(4)), ("ps_availqty", i(40)), ("ps_supplycost", f(12.0)), ("ps_comment", s("ps24"))]),
        row(&[("ps_partkey", i(2)), ("ps_suppkey", i(7)), ("ps_availqty", i(40)), ("ps_supplycost", f(12.0)), ("ps_comment", s("ps27"))]),
        row(&[("ps_partkey", i(3)), ("ps_suppkey", i(2)), ("ps_availqty", i(200)), ("ps_supplycost", f(30.0)), ("ps_comment", s("ps32"))]),
        row(&[("ps_partkey", i(3)), ("ps_suppkey", i(3)), ("ps_availqty", i(80)), ("ps_supplycost", f(5.0)), ("ps_comment", s("ps33"))]),
        row(&[("ps_partkey", i(4)), ("ps_suppkey", i(1)), ("ps_availqty", i(50)), ("ps_supplycost", f(15.0)), ("ps_comment", s("ps41"))]),
    ];
    db.custom_tables().insert_rows("partsupp", partsupp).unwrap();
    db.custom_tables().flush_table("partsupp").unwrap();

    // Flush `orders` across 2 `.ctseg` segments to exercise multi-segment joins & filters.
    let orders_seg1 = vec![
        row(&[("o_orderkey", i(101)), ("o_custkey", i(1)), ("o_orderstatus", s("O")), ("o_totalprice", f(1000.0)), ("o_orderdate", s("1993-08-01")), ("o_orderpriority", s("1-URGENT")), ("o_clerk", s("Clerk#1")), ("o_shippriority", i(0)), ("o_comment", s("regular order"))]),
        row(&[("o_orderkey", i(102)), ("o_custkey", i(1)), ("o_orderstatus", s("O")), ("o_totalprice", f(2000.0)), ("o_orderdate", s("1993-11-15")), ("o_orderpriority", s("2-HIGH")), ("o_clerk", s("Clerk#2")), ("o_shippriority", i(0)), ("o_comment", s("very special nice requests"))]),
        row(&[("o_orderkey", i(103)), ("o_custkey", i(3)), ("o_orderstatus", s("O")), ("o_totalprice", f(3000.0)), ("o_orderdate", s("1994-06-01")), ("o_orderpriority", s("3-MEDIUM")), ("o_clerk", s("Clerk#3")), ("o_shippriority", i(0)), ("o_comment", s("normal"))]),
        row(&[("o_orderkey", i(104)), ("o_custkey", i(2)), ("o_orderstatus", s("O")), ("o_totalprice", f(4000.0)), ("o_orderdate", s("1995-05-01")), ("o_orderpriority", s("1-URGENT")), ("o_clerk", s("Clerk#4")), ("o_shippriority", i(0)), ("o_comment", s("normal"))]),
    ];
    db.custom_tables().insert_rows("orders", orders_seg1).unwrap();
    db.custom_tables().flush_table("orders").unwrap();

    let orders_seg2 = vec![
        row(&[("o_orderkey", i(105)), ("o_custkey", i(4)), ("o_orderstatus", s("O")), ("o_totalprice", f(5000.0)), ("o_orderdate", s("1995-06-01")), ("o_orderpriority", s("2-HIGH")), ("o_clerk", s("Clerk#5")), ("o_shippriority", i(0)), ("o_comment", s("normal"))]),
        row(&[("o_orderkey", i(106)), ("o_custkey", i(1)), ("o_orderstatus", s("F")), ("o_totalprice", f(6000.0)), ("o_orderdate", s("1996-02-01")), ("o_orderpriority", s("5-LOW")), ("o_clerk", s("Clerk#6")), ("o_shippriority", i(0)), ("o_comment", s("normal"))]),
        row(&[("o_orderkey", i(107)), ("o_custkey", i(1)), ("o_orderstatus", s("F")), ("o_totalprice", f(7000.0)), ("o_orderdate", s("1996-03-01")), ("o_orderpriority", s("5-LOW")), ("o_clerk", s("Clerk#7")), ("o_shippriority", i(0)), ("o_comment", s("normal"))]),
        row(&[("o_orderkey", i(108)), ("o_custkey", i(1)), ("o_orderstatus", s("F")), ("o_totalprice", f(8000.0)), ("o_orderdate", s("1996-03-05")), ("o_orderpriority", s("5-LOW")), ("o_clerk", s("Clerk#8")), ("o_shippriority", i(0)), ("o_comment", s("normal"))]),
    ];
    db.custom_tables().insert_rows("orders", orders_seg2).unwrap();
    db.custom_tables().flush_table("orders").unwrap();

    // Flush `lineitem` across 2 `.ctseg` segments (with overlapping orderkey 106 across segments
    // to exercise cross-segment radix/HAVING aggregation!).
    #[allow(clippy::too_many_arguments)]
    fn li(
        ok: i64,
        pk: i64,
        sk: i64,
        ln: i64,
        qty: f64,
        ep: f64,
        disc: f64,
        tax: f64,
        rf: &str,
        ls: &str,
        sd: &str,
        cd: &str,
        rd: &str,
        si: &str,
        sm: &str,
    ) -> CustomRow {
        row(&[
            ("l_orderkey", i(ok)),
            ("l_partkey", i(pk)),
            ("l_suppkey", i(sk)),
            ("l_linenumber", i(ln)),
            ("l_quantity", f(qty)),
            ("l_extendedprice", f(ep)),
            ("l_discount", f(disc)),
            ("l_tax", f(tax)),
            ("l_returnflag", s(rf)),
            ("l_linestatus", s(ls)),
            ("l_shipdate", s(sd)),
            ("l_commitdate", s(cd)),
            ("l_receiptdate", s(rd)),
            ("l_shipinstruct", s(si)),
            ("l_shipmode", s(sm)),
            ("l_comment", s("li")),
        ])
    }

    let lineitem_seg1 = vec![
        // o101 (1993-08-01, c1 BUILDING, 1-URGENT): Q04, Q12 (MAIL, 1994 receiptdate), Q19 br1 (p3 Brand#12 SM CASE qty 5 AIR)
        li(101, 3, 2, 1, 5.0, 1000.0, 0.06, 0.05, "A", "F", "1994-03-01", "1994-03-10", "1994-03-20", "DELIVER IN PERSON", "MAIL"),
        // o102 (1993-11-15, c1 BUILDING): Q10 (returnflag='R'), Q06 (1994 shipdate, disc 0.06, qty 10 < 24), Q20 (p1 forest%, s5 CANADA, 1994 shipdate -> 0.5*20=10 < availqty 100)
        li(102, 1, 5, 1, 20.0, 2000.0, 0.06, 0.05, "R", "F", "1994-05-01", "1994-05-10", "1994-05-05", "NONE", "AIR"),
        // o103 (1994-06-01, c3 INDIA ASIA BUILDING, 3-MEDIUM): Q05 (ASIA c3=s3), Q03 (l_shipdate > 1995-03-15), Q09 (p1 green), Q14 (1995-09 shipdate, PROMO p1)
        li(103, 1, 3, 1, 10.0, 1500.0, 0.10, 0.05, "N", "O", "1995-09-10", "1995-09-01", "1995-09-15", "NONE", "TRUCK"),
        // o104 (1995-05-01, c2 GERMANY): Q07 (s1 FRANCE -> c2 GERMANY, 1995), Q14 (1995-09 non-PROMO p4), Q19 br3 (p4 Brand#34 LG CASE qty 25 AIR REG)
        li(104, 4, 1, 1, 25.0, 4000.0, 0.05, 0.05, "N", "O", "1995-09-15", "1995-09-10", "1995-09-20", "DELIVER IN PERSON", "AIR REG"),
        // o105 (1995-06-01, c4 BRAZIL AMERICA): Q08 (p2 ECONOMY ANODIZED STEEL, s4 BRAZIL), Q17 (p2 Brand#23 MED BOX: qty 2 < 0.2 * avg(2, 38) = 4.0!)
        li(105, 2, 4, 1, 2.0, 700.0, 0.00, 0.05, "N", "O", "1995-07-01", "1995-07-10", "1995-07-15", "DELIVER IN PERSON", "AIR"),
        // o106 part 1 (cross-segment Q18 order: qty 160 in seg1 + 160 in seg2 = 320 > 300!)
        li(106, 2, 4, 1, 160.0, 3800.0, 0.00, 0.05, "A", "F", "1996-02-05", "1996-02-10", "1996-02-08", "NONE", "TRUCK"),
    ];
    db.custom_tables()
        .insert_rows("lineitem", lineitem_seg1)
        .unwrap();
    db.custom_tables().flush_table("lineitem").unwrap();

    let lineitem_seg2 = vec![
        // o106 part 2 (cross-segment Q18 + Q15 top revenue in 1996-01..04 for s1!)
        li(106, 1, 1, 2, 160.0, 5000.0, 0.10, 0.05, "A", "F", "1996-02-15", "1996-02-20", "1996-02-18", "NONE", "SHIP"),
        // o107 (Q21 winner: o_orderstatus='F', s6 SAUDI ARABIA late, s7 on-time -> ONLY s6 late!)
        li(107, 1, 6, 1, 10.0, 1000.0, 0.00, 0.05, "A", "F", "1996-03-02", "1996-03-10", "1996-03-20", "NONE", "RAIL"),
        li(107, 1, 7, 2, 10.0, 1000.0, 0.00, 0.05, "A", "F", "1996-03-02", "1996-03-20", "1996-03-15", "NONE", "RAIL"),
        // o108 (Q21 disqualified: s6 late AND s1 ALSO late -> eliminated by NOT EXISTS l3!)
        li(108, 1, 6, 1, 10.0, 1000.0, 0.00, 0.05, "A", "F", "1996-03-06", "1996-03-10", "1996-03-25", "NONE", "RAIL"),
        li(108, 1, 1, 2, 10.0, 1000.0, 0.00, 0.05, "A", "F", "1996-03-06", "1996-03-10", "1996-03-25", "NONE", "RAIL"),
        // o101 extra row for Q19 br1 (p3 Brand#12 SM CASE qty 5 AIR) + Q12 (SHIP 1994 receiptdate, 1-URGENT)
        li(101, 3, 2, 2, 5.0, 500.0, 0.10, 0.05, "A", "F", "1994-04-01", "1994-04-10", "1994-04-20", "DELIVER IN PERSON", "AIR"),
        // o103 extra row for Q12 SHIP (3-MEDIUM -> low_line_count!)
        li(103, 3, 3, 2, 12.0, 600.0, 0.05, 0.05, "A", "F", "1994-06-10", "1994-06-20", "1994-06-25", "NONE", "SHIP"),
    ];
    db.custom_tables()
        .insert_rows("lineitem", lineitem_seg2)
        .unwrap();
    db.custom_tables().flush_table("lineitem").unwrap();

    // Verify multi-segment layout on `orders` and `lineitem`.
    assert_eq!(db.custom_tables().table_disk_stats("orders").unwrap().segment_count, 2);
    assert_eq!(db.custom_tables().table_disk_stats("lineitem").unwrap().segment_count, 2);
    db
}

fn run_q(db: &TrajectDb, sql: &str) -> QueryResult {
    db.query(sql).unwrap_or_else(|e| panic!("SQL failed:\n{sql}\nError: {e}"))
}

#[test]
fn e2e_v115_tpch_all_22_official_queries_exact_regression() {
    let dir = temp_test_dir("all22");
    let db = create_and_populate_tpch_db(&dir);

    // Q01: Pricing Summary Report (all 13 lineitems have l_shipdate <= 1998-09-02)
    let r01 = run_q(
        &db,
        r#"SELECT l_returnflag, l_linestatus,
               sum(l_quantity) AS sum_qty,
               sum(l_extendedprice) AS sum_base_price,
               sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
               sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
               avg(l_quantity) AS avg_qty,
               avg(l_extendedprice) AS avg_price,
               avg(l_discount) AS avg_disc,
               count(*) AS count_order
           FROM lineitem
           WHERE l_shipdate <= CAST('1998-09-02' AS date)
           GROUP BY l_returnflag, l_linestatus
           ORDER BY l_returnflag, l_linestatus"#,
    );
    assert_eq!(r01.rows.len(), 3, "Q01 groups: (A,F), (N,O), (R,F)");
    assert_str_eq(&r01.rows[0][0], "A", "Q01[0] rf");
    assert_str_eq(&r01.rows[0][1], "F", "Q01[0] ls");
    assert_num_close(&r01.rows[0][2], 382.0, "Q01[0] sum_qty");
    assert_int_eq(&r01.rows[0][9], 9, "Q01[0] count");
    assert_str_eq(&r01.rows[1][0], "N", "Q01[1] rf");
    assert_num_close(&r01.rows[1][2], 37.0, "Q01[1] sum_qty");
    assert_int_eq(&r01.rows[1][9], 3, "Q01[1] count");
    assert_str_eq(&r01.rows[2][0], "R", "Q01[2] rf");
    assert_num_close(&r01.rows[2][2], 20.0, "Q01[2] sum_qty");
    assert_int_eq(&r01.rows[2][9], 1, "Q01[2] count");

    // Q02: Minimum Cost Supplier (p1 size=15 '%BRASS', EUROPE min cost = 10.0 -> Supp#001 FRANCE)
    let r02 = run_q(
        &db,
        r#"SELECT s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment
           FROM part, supplier, partsupp, nation, region
           WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey
             AND p_size = 15 AND p_type LIKE '%BRASS'
             AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE'
             AND ps_supplycost = (
                 SELECT min(ps_supplycost) FROM partsupp, supplier, nation, region
                 WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey
                   AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE')
           ORDER BY s_acctbal DESC, n_name, s_name, p_partkey
           LIMIT 100"#,
    );
    assert_eq!(r02.rows.len(), 1, "Q02 row count");
    assert_str_eq(&r02.rows[0][1], "Supp#001", "Q02 supplier");
    assert_str_eq(&r02.rows[0][2], "FRANCE", "Q02 nation");
    assert_int_eq(&r02.rows[0][3], 1, "Q02 partkey");

    // Q03: Shipping Priority (c_mktsegment='BUILDING', o_orderdate < 1995-03-15, l_shipdate > 1995-03-15 -> o103)
    let r03 = run_q(
        &db,
        r#"SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate, o_shippriority
           FROM customer, orders, lineitem
           WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey
             AND o_orderdate < CAST('1995-03-15' AS date) AND l_shipdate > CAST('1995-03-15' AS date)
           GROUP BY l_orderkey, o_orderdate, o_shippriority
           ORDER BY revenue DESC, o_orderdate
           LIMIT 10"#,
    );
    assert_eq!(r03.rows.len(), 1, "Q03 row count");
    assert_int_eq(&r03.rows[0][0], 103, "Q03 orderkey");
    assert_num_close(&r03.rows[0][1], 1350.0, "Q03 revenue");

    // Q04: Order Priority Checking (1993-07..10 -> o101 '1-URGENT' with l_commitdate < l_receiptdate)
    let r04 = run_q(
        &db,
        r#"SELECT o_orderpriority, count(*) AS order_count
           FROM orders
           WHERE o_orderdate >= CAST('1993-07-01' AS date) AND o_orderdate < CAST('1993-10-01' AS date)
             AND EXISTS (SELECT * FROM lineitem WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate)
           GROUP BY o_orderpriority
           ORDER BY o_orderpriority"#,
    );
    assert_eq!(r04.rows.len(), 1, "Q04 row count");
    assert_str_eq(&r04.rows[0][0], "1-URGENT", "Q04 priority");
    assert_int_eq(&r04.rows[0][1], 1, "Q04 count");

    // Q05: Local Supplier Volume (ASIA 1994, cyclic c_nationkey = s_nationkey -> o103 INDIA: 1500*0.9 + 600*0.95 = 1920.0)
    let r05 = run_q(
        &db,
        r#"SELECT n_name, sum(l_extendedprice * (1 - l_discount)) AS revenue
           FROM customer, orders, lineitem, supplier, nation, region
           WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_suppkey = s_suppkey
             AND c_nationkey = s_nationkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey
             AND r_name = 'ASIA'
             AND o_orderdate >= CAST('1994-01-01' AS date) AND o_orderdate < CAST('1995-01-01' AS date)
           GROUP BY n_name
           ORDER BY revenue DESC"#,
    );
    assert_eq!(r05.rows.len(), 1, "Q05 row count");
    assert_str_eq(&r05.rows[0][0], "INDIA", "Q05 nation");
    assert_num_close(&r05.rows[0][1], 1920.0, "Q05 revenue");

    // Q06: Forecasting Revenue Change (1994 shipdate, disc 0.05..0.07, qty < 24 -> 1000*0.06 + 2000*0.06 + 600*0.05 = 210.0)
    let r06 = run_q(
        &db,
        r#"SELECT sum(l_extendedprice * l_discount) AS revenue
           FROM lineitem
           WHERE l_shipdate >= CAST('1994-01-01' AS date) AND l_shipdate < CAST('1995-01-01' AS date)
             AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"#,
    );
    assert_eq!(r06.rows.len(), 1, "Q06 row count");
    assert_num_close(&r06.rows[0][0], 210.0, "Q06 revenue");

    // Q07: Volume Shipping (FRANCE <-> GERMANY in 1995..1996 -> o104 s1(FRANCE) -> c2(GERMANY) 1995: 4000*0.95 = 3800.0)
    let r07 = run_q(
        &db,
        r#"SELECT supp_nation, cust_nation, l_year, sum(volume) AS revenue
           FROM (
               SELECT n1.n_name AS supp_nation, n2.n_name AS cust_nation,
                      extract(year FROM l_shipdate) AS l_year,
                      l_extendedprice * (1 - l_discount) AS volume
               FROM supplier, lineitem, orders, customer, nation n1, nation n2
               WHERE s_suppkey = l_suppkey AND o_orderkey = l_orderkey AND c_custkey = o_custkey
                 AND s_nationkey = n1.n_nationkey AND c_nationkey = n2.n_nationkey
                 AND ((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
                   OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE'))
                 AND l_shipdate BETWEEN CAST('1995-01-01' AS date) AND CAST('1996-12-31' AS date)
           ) AS shipping
           GROUP BY supp_nation, cust_nation, l_year
           ORDER BY supp_nation, cust_nation, l_year"#,
    );
    assert_eq!(r07.rows.len(), 1, "Q07 row count");
    assert_str_eq(&r07.rows[0][0], "FRANCE", "Q07 supp_nation");
    assert_str_eq(&r07.rows[0][1], "GERMANY", "Q07 cust_nation");
    assert_int_eq(&r07.rows[0][2], 1995, "Q07 year");
    assert_num_close(&r07.rows[0][3], 3800.0, "Q07 revenue");

    // Q08: National Market Share (AMERICA, p2 ECONOMY ANODIZED STEEL, 1995..1996 -> o105 s4 BRAZIL -> 1.0)
    let r08 = run_q(
        &db,
        r#"SELECT o_year,
                  sum(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / sum(volume) AS mkt_share
           FROM (
               SELECT extract(year FROM o_orderdate) AS o_year,
                      l_extendedprice * (1 - l_discount) AS volume,
                      n2.n_name AS nation
               FROM part, supplier, lineitem, orders, customer, nation n1, nation n2, region
               WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey AND l_orderkey = o_orderkey
                 AND o_custkey = c_custkey AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey
                 AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey
                 AND o_orderdate BETWEEN CAST('1995-01-01' AS date) AND CAST('1996-12-31' AS date)
                 AND p_type = 'ECONOMY ANODIZED STEEL'
           ) AS all_nations
           GROUP BY o_year
           ORDER BY o_year"#,
    );
    assert_eq!(r08.rows.len(), 1, "Q08 row count");
    assert_int_eq(&r08.rows[0][0], 1995, "Q08 year");
    assert_num_close(&r08.rows[0][1], 1.0, "Q08 mkt_share");

    // Q09: Product Type Profit Measure (p1 '%green%' with composite PK partsupp join)
    let r09 = run_q(
        &db,
        r#"SELECT nation, o_year, sum(amount) AS sum_profit
           FROM (
               SELECT n_name AS nation, extract(year FROM o_orderdate) AS o_year,
                      l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
               FROM part, supplier, lineitem, partsupp, orders, nation
               WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey
                 AND p_partkey = l_partkey AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey
                 AND p_name LIKE '%green%'
           ) AS profit
           GROUP BY nation, o_year
           ORDER BY nation, o_year DESC"#,
    );
    assert_eq!(r09.rows.len(), 4, "Q09 groups: CANADA/1993, FRANCE/1996, INDIA/1994, SAUDI ARABIA/1996");
    assert_str_eq(&r09.rows[0][0], "CANADA", "Q09[0] nation");
    assert_int_eq(&r09.rows[0][1], 1993, "Q09[0] year");
    assert_num_close(&r09.rows[0][2], 1580.0, "Q09[0] profit (2000*0.94 - 15*20)");
    assert_str_eq(&r09.rows[1][0], "FRANCE", "Q09[1] nation");
    assert_int_eq(&r09.rows[1][1], 1996, "Q09[1] year");
    assert_num_close(&r09.rows[1][2], 3800.0, "Q09[1] profit ((5000*0.9-1600)+(1000-100))");
    assert_str_eq(&r09.rows[2][0], "INDIA", "Q09[2] nation");
    assert_int_eq(&r09.rows[2][1], 1994, "Q09[2] year");
    assert_num_close(&r09.rows[2][2], 1230.0, "Q09[2] profit (1500*0.9 - 12*10)");
    assert_str_eq(&r09.rows[3][0], "SAUDI ARABIA", "Q09[3] nation");
    assert_int_eq(&r09.rows[3][1], 1996, "Q09[3] year");
    assert_num_close(&r09.rows[3][2], 2750.0, "Q09[3] profit (920 + 910 + 920)");

    // Q10: Returned Item Reporting (1993-10..1994-01, l_returnflag='R' -> c1 o102: 2000*0.94 = 1880.0)
    let r10 = run_q(
        &db,
        r#"SELECT c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) AS revenue,
                  c_acctbal, n_name, c_address, c_phone, c_comment
           FROM customer, orders, lineitem, nation
           WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey
             AND o_orderdate >= CAST('1993-10-01' AS date) AND o_orderdate < CAST('1994-01-01' AS date)
             AND l_returnflag = 'R' AND c_nationkey = n_nationkey
           GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
           ORDER BY revenue DESC
           LIMIT 20"#,
    );
    assert_eq!(r10.rows.len(), 1, "Q10 row count");
    assert_int_eq(&r10.rows[0][0], 1, "Q10 custkey");
    assert_num_close(&r10.rows[0][2], 1880.0, "Q10 revenue");

    // Q11: Important Stock Identification (GERMANY s2: p3=6000, p1=1000, threshold=0.7)
    let r11 = run_q(
        &db,
        r#"SELECT ps_partkey, sum(ps_supplycost * ps_availqty) AS value
           FROM partsupp, supplier, nation
           WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY'
           GROUP BY ps_partkey
           HAVING sum(ps_supplycost * ps_availqty) > (
               SELECT sum(ps_supplycost * ps_availqty) * 0.0001000000
               FROM partsupp, supplier, nation
               WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY')
           ORDER BY value DESC"#,
    );
    assert_eq!(r11.rows.len(), 2, "Q11 row count");
    assert_int_eq(&r11.rows[0][0], 3, "Q11[0] partkey");
    assert_num_close(&r11.rows[0][1], 6000.0, "Q11[0] value");
    assert_int_eq(&r11.rows[1][0], 1, "Q11[1] partkey");
    assert_num_close(&r11.rows[1][1], 1000.0, "Q11[1] value");

    // Q12: Shipping Modes & Order Priority (1994 receiptdate, ship<commit<receipt: MAIL=1 high/0 low, SHIP=0 high/1 low)
    let r12 = run_q(
        &db,
        r#"SELECT l_shipmode,
                  sum(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END) AS high_line_count,
                  sum(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END) AS low_line_count
           FROM orders, lineitem
           WHERE o_orderkey = l_orderkey AND l_shipmode IN ('MAIL', 'SHIP')
             AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate
             AND l_receiptdate >= CAST('1994-01-01' AS date) AND l_receiptdate < CAST('1995-01-01' AS date)
           GROUP BY l_shipmode
           ORDER BY l_shipmode"#,
    );
    assert_eq!(r12.rows.len(), 2, "Q12 row count");
    assert_str_eq(&r12.rows[0][0], "MAIL", "Q12[0] mode");
    assert_num_close(&r12.rows[0][1], 1.0, "Q12[0] high");
    assert_num_close(&r12.rows[0][2], 0.0, "Q12[0] low");
    assert_str_eq(&r12.rows[1][0], "SHIP", "Q12[1] mode");
    assert_num_close(&r12.rows[1][1], 0.0, "Q12[1] high");
    assert_num_close(&r12.rows[1][2], 1.0, "Q12[1] low");

    // Q13: Customer Distribution (c1 has 4 non-special orders: o101,o106,o107,o108; c2/c3/c4 have 1 each; c5/c6 have 0)
    let r13 = run_q(
        &db,
        r#"SELECT c_count, count(*) AS custdist
           FROM (
               SELECT c_custkey, count(o_orderkey)
               FROM customer
               LEFT OUTER JOIN orders ON c_custkey = o_custkey AND o_comment NOT LIKE '%special%requests%'
               GROUP BY c_custkey
           ) AS c_orders (c_custkey, c_count)
           GROUP BY c_count
           ORDER BY custdist DESC, c_count DESC"#,
    );
    assert_eq!(r13.rows.len(), 3, "Q13 groups: (1->3), (0->2), (4->1)");
    assert_int_eq(&r13.rows[0][0], 1, "Q13[0] c_count");
    assert_int_eq(&r13.rows[0][1], 3, "Q13[0] custdist");
    assert_int_eq(&r13.rows[1][0], 0, "Q13[1] c_count");
    assert_int_eq(&r13.rows[1][1], 2, "Q13[1] custdist");
    assert_int_eq(&r13.rows[2][0], 4, "Q13[2] c_count");
    assert_int_eq(&r13.rows[2][1], 1, "Q13[2] custdist");

    // Q14: Promotion Effect (1995-09: PROMO p1 = 1350, non-PROMO p4 = 3800 -> 100 * 1350 / 5150)
    let r14 = run_q(
        &db,
        r#"SELECT 100.00 * sum(CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount) ELSE 0 END)
                  / sum(l_extendedprice * (1 - l_discount)) AS promo_revenue
           FROM lineitem, part
           WHERE l_partkey = p_partkey
             AND l_shipdate >= date '1995-09-01' AND l_shipdate < CAST('1995-10-01' AS date)"#,
    );
    assert_eq!(r14.rows.len(), 1, "Q14 row count");
    assert_num_close(&r14.rows[0][0], 100.0 * 1350.0 / 5150.0, "Q14 promo_revenue");

    // Q15: Top Supplier (multi-statement CREATE VIEW / SELECT / DROP VIEW; 1996-01..04 s1 = 4500 + 1000 = 5500)
    run_q(
        &db,
        r#"CREATE VIEW revenue0 (supplier_no, total_revenue) AS
           SELECT l_suppkey, sum(l_extendedprice * (1 - l_discount))
           FROM lineitem
           WHERE l_shipdate >= CAST('1996-01-01' AS date) AND l_shipdate < CAST('1996-04-01' AS date)
           GROUP BY l_suppkey"#,
    );
    let r15 = run_q(
        &db,
        r#"SELECT s_suppkey, s_name, s_address, s_phone, total_revenue
           FROM supplier, revenue0
           WHERE s_suppkey = supplier_no
             AND total_revenue = (SELECT max(total_revenue) FROM revenue0)
           ORDER BY s_suppkey"#,
    );
    run_q(&db, "DROP VIEW revenue0");
    assert_eq!(r15.rows.len(), 1, "Q15 row count");
    assert_int_eq(&r15.rows[0][0], 1, "Q15 suppkey");
    assert_str_eq(&r15.rows[0][1], "Supp#001", "Q15 s_name");
    assert_num_close(&r15.rows[0][4], 5500.0, "Q15 total_revenue");

    // Q16: Parts/Supplier Relationship (p3 -> 2 suppliers s2,s3; p2 -> 1 supplier s4 since s7 excluded by Complaints)
    let r16 = run_q(
        &db,
        r#"SELECT p_brand, p_type, p_size, count(DISTINCT ps_suppkey) AS supplier_cnt
           FROM partsupp, part
           WHERE p_partkey = ps_partkey AND p_brand <> 'Brand#45'
             AND p_type NOT LIKE 'MEDIUM POLISHED%'
             AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
             AND ps_suppkey NOT IN (SELECT s_suppkey FROM supplier WHERE s_comment LIKE '%Customer%Complaints%')
           GROUP BY p_brand, p_type, p_size
           ORDER BY supplier_cnt DESC, p_brand, p_type, p_size"#,
    );
    assert_eq!(r16.rows.len(), 2, "Q16 row count");
    assert_str_eq(&r16.rows[0][0], "Brand#12", "Q16[0] brand");
    assert_int_eq(&r16.rows[0][3], 2, "Q16[0] cnt");
    assert_str_eq(&r16.rows[1][0], "Brand#23", "Q16[1] brand");
    assert_int_eq(&r16.rows[1][3], 1, "Q16[1] cnt");

    // Q17: Small-Quantity-Order Revenue (p2 Brand#23 MED BOX: qty 2 < 0.2 * avg(2, 160)=16.2 -> 700 / 7 = 100.0)
    let r17 = run_q(
        &db,
        r#"SELECT sum(l_extendedprice) / 7.0 AS avg_yearly
           FROM lineitem, part
           WHERE p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container = 'MED BOX'
             AND l_quantity < (SELECT 0.2 * avg(l_quantity) FROM lineitem WHERE l_partkey = p_partkey)"#,
    );
    assert_eq!(r17.rows.len(), 1, "Q17 row count");
    assert_num_close(&r17.rows[0][0], 100.0, "Q17 avg_yearly");

    // Q18: Large Volume Customer (cross-segment o106 sum(qty) = 160 + 160 = 320 > 300)
    let r18 = run_q(
        &db,
        r#"SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, sum(l_quantity)
           FROM customer, orders, lineitem
           WHERE o_orderkey IN (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING sum(l_quantity) > 300)
             AND c_custkey = o_custkey AND o_orderkey = l_orderkey
           GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
           ORDER BY o_totalprice DESC, o_orderdate
           LIMIT 100"#,
    );
    assert_eq!(r18.rows.len(), 1, "Q18 row count");
    assert_int_eq(&r18.rows[0][2], 106, "Q18 orderkey");
    assert_num_close(&r18.rows[0][5], 320.0, "Q18 sum_qty");

    // Q19: Discounted Revenue (br1: p3 qty=5 500*0.9=450; br3: p4 qty=25 4000*0.95=3800 -> total 4250.0)
    let r19 = run_q(
        &db,
        r#"SELECT sum(l_extendedprice * (1 - l_discount)) AS revenue
           FROM lineitem, part
           WHERE (p_partkey = l_partkey AND p_brand = 'Brand#12'
                  AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
                  AND l_quantity >= 1 AND l_quantity <= 1 + 10 AND p_size BETWEEN 1 AND 5
                  AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON')
              OR (p_partkey = l_partkey AND p_brand = 'Brand#23'
                  AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
                  AND l_quantity >= 10 AND l_quantity <= 10 + 10 AND p_size BETWEEN 1 AND 10
                  AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON')
              OR (p_partkey = l_partkey AND p_brand = 'Brand#34'
                  AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
                  AND l_quantity >= 20 AND l_quantity <= 20 + 10 AND p_size BETWEEN 1 AND 15
                  AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON')"#,
    );
    assert_eq!(r19.rows.len(), 1, "Q19 row count");
    assert_num_close(&r19.rows[0][0], 4250.0, "Q19 revenue");

    // Q20: Potential Part Promotion (CANADA s5, p1 'forest%', ps_availqty 100 > 0.5*20=10)
    let r20 = run_q(
        &db,
        r#"SELECT s_name, s_address
           FROM supplier, nation
           WHERE s_suppkey IN (
               SELECT ps_suppkey FROM partsupp
               WHERE ps_partkey IN (SELECT p_partkey FROM part WHERE p_name LIKE 'forest%')
                 AND ps_availqty > (
                     SELECT 0.5 * sum(l_quantity) FROM lineitem
                     WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey
                       AND l_shipdate >= CAST('1994-01-01' AS date) AND l_shipdate < CAST('1995-01-01' AS date)))
             AND s_nationkey = n_nationkey AND n_name = 'CANADA'
           ORDER BY s_name"#,
    );
    assert_eq!(r20.rows.len(), 1, "Q20 row count");
    assert_str_eq(&r20.rows[0][0], "Supp#005", "Q20 s_name");
    assert_str_eq(&r20.rows[0][1], "Addr5", "Q20 s_address");

    // Q21: Suppliers Who Kept Orders Waiting (SAUDI ARABIA s6 wins o107, disqualified on o108 -> numwait = 1)
    let r21 = run_q(
        &db,
        r#"SELECT s_name, count(*) AS numwait
           FROM supplier, lineitem l1, orders, nation
           WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey
             AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate
             AND EXISTS (SELECT * FROM lineitem l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey)
             AND NOT EXISTS (SELECT * FROM lineitem l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate)
             AND s_nationkey = n_nationkey AND n_name = 'SAUDI ARABIA'
           GROUP BY s_name
           ORDER BY numwait DESC, s_name
           LIMIT 100"#,
    );
    assert_eq!(r21.rows.len(), 1, "Q21 row count");
    assert_str_eq(&r21.rows[0][0], "Supp#006", "Q21 s_name");
    assert_int_eq(&r21.rows[0][1], 1, "Q21 numwait");

    // Q22: Global Sales Opportunity (avg over '13'/'31' = (100+600+900)/3 = 533.33 -> c5 '13' 600 & c6 '31' 900)
    let r22 = run_q(
        &db,
        r#"SELECT cntrycode, count(*) AS numcust, sum(c_acctbal) AS totacctbal
           FROM (
               SELECT substring(c_phone FROM 1 FOR 2) AS cntrycode, c_acctbal
               FROM customer
               WHERE substring(c_phone FROM 1 FOR 2) IN ('13', '31', '23', '29', '30', '18', '17')
                 AND c_acctbal > (
                     SELECT avg(c_acctbal) FROM customer
                     WHERE c_acctbal > 0.00
                       AND substring(c_phone FROM 1 FOR 2) IN ('13', '31', '23', '29', '30', '18', '17'))
                 AND NOT EXISTS (SELECT * FROM orders WHERE o_custkey = c_custkey)
           ) AS custsale
           GROUP BY cntrycode
           ORDER BY cntrycode"#,
    );
    assert_eq!(r22.rows.len(), 2, "Q22 row count");
    assert_str_eq(&r22.rows[0][0], "13", "Q22[0] code");
    assert_int_eq(&r22.rows[0][1], 1, "Q22[0] numcust");
    assert_num_close(&r22.rows[0][2], 600.0, "Q22[0] totacctbal");
    assert_str_eq(&r22.rows[1][0], "31", "Q22[1] code");
    assert_int_eq(&r22.rows[1][1], 1, "Q22[1] numcust");
    assert_num_close(&r22.rows[1][2], 900.0, "Q22[1] totacctbal");

    // Verify query cache stayed strictly OFF (0 hits across all 22 queries).
    assert_eq!(
        db.stats().unwrap().query_cache_hits,
        0,
        "query cache must remain disabled"
    );

    drop(db);
    let _ = fs::remove_dir_all(&dir);
}
