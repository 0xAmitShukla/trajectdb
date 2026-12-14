//! TrajectDB v1.12.0 Track 1 Benchmark:
//! **1M-Row `.ctseg` SQL Hot-Path Moat**
//!
//! Benchmarks:
//! 1. 1M-row TPC-H `lineitem`-like bulk columnar ingest (4 shuffled batches).
//! 2. `MergeTree ORDER BY (l_shipdate, l_orderkey)` sort-on-compact + `.ctseg` tags `9..=13`
//!    (`BP128`, `Delta-BP128 __write_seq`, `ALP`, `FDBP` + per-tile zone maps, `ZDF3`).
//! 3. Cold vs Warm CLOCK-LRU vectorized TPC-H Q06 (2-phase late materialization + FDBP tile
//!    pruning + 128-row L1 arithmetic agg kernel + persistent `ScopedWorkerPool`).
//! 4. Cold vs Warm TPC-H Q01 grouped aggregation.
//! 5. O(1) `MIN`/`MAX`/`COUNT(*)` and single-segment `COUNT(DISTINCT dict)` fast paths.
//! 6. Streaming `scan_segment_tiles_for_join` fact-table probe throughput.
//!
//! Usage:
//!   cargo run --release --example bench_v112_sql_hotpath
//!   cargo run --release --example bench_v112_sql_hotpath -- --rows 250000

use std::fmt::Write as FmtWrite;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use trajectdb::codec::compress::CompressionProfile;
use trajectdb::storage::custom_tables::{
    CtAggExpr, CtColPred, CtJoinTileBatch, CustomColDef, CustomColType, CustomFastAgg,
    CustomTableEngine, CustomTableSchema, CustomTableStore,
};

struct TempBenchDir(PathBuf);

impl TempBenchDir {
    fn new() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "trajectdb_bench_v112_hotpath_{}_{nanos}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp bench dir");
        Self(path)
    }
}

impl Drop for TempBenchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn parse_rows_arg() -> usize {
    let args: Vec<String> = std::env::args().collect();
    let mut i = 1usize;
    while i < args.len() {
        if args[i] == "--rows"
            && let Some(val) = args.get(i + 1)
            && let Ok(n) = val.parse::<usize>()
        {
            return n.max(1_000);
        }
        i += 1;
    }
    1_000_000
}

fn main() {
    let total_rows = parse_rows_arg();
    let tmp = TempBenchDir::new();

    println!("=== TrajectDB v1.12.0 `.ctseg` SQL Hot-Path Benchmark ({total_rows} rows) ===");

    let store = CustomTableStore::open_with_keyring_and_profile(
        &tmp.0,
        None,
        CompressionProfile::Balanced,
    )
    .expect("open CustomTableStore");

    let schema = CustomTableSchema::new(
        "lineitem",
        vec![
            CustomColDef::new("l_orderkey", CustomColType::Int64),
            CustomColDef::new("l_partkey", CustomColType::Int64),
            CustomColDef::new("l_quantity", CustomColType::Float64),
            CustomColDef::new("l_extendedprice", CustomColType::Float64),
            CustomColDef::new("l_discount", CustomColType::Float64),
            CustomColDef::new("l_tax", CustomColType::Float64),
            CustomColDef::new(
                "l_returnflag",
                CustomColType::LowCardinality(Box::new(CustomColType::String)),
            ),
            CustomColDef::new(
                "l_linestatus",
                CustomColType::LowCardinality(Box::new(CustomColType::String)),
            ),
            CustomColDef::new(
                "l_shipdate",
                CustomColType::LowCardinality(Box::new(CustomColType::String)),
            ),
            CustomColDef::new("l_comment", CustomColType::String),
        ],
        CustomTableEngine::MergeTree,
        vec!["l_shipdate".into(), "l_orderkey".into()],
    );
    store
        .create_table(schema, false)
        .expect("create lineitem table");

    // 1. Ingest 4 shuffled batches (simulating unsorted streaming ingestion).
    let batches = 4usize;
    let batch_rows = total_rows.div_ceil(batches);
    let mut raw_ndjson_bytes = 0usize;
    let t_ingest = Instant::now();
    let mut produced = 0usize;
    for b in 0..batches {
        let take = batch_rows.min(total_rows.saturating_sub(produced));
        if take == 0 {
            break;
        }
        let mut nd = String::with_capacity(take * 220);
        for j in 0..take {
            let i = produced + j;
            let scrambled = (i.wrapping_mul(2_654_435_761) >> 12) % total_rows;
            let year = 1992 + (scrambled % 7);
            let month = 1 + ((scrambled / 7) % 12);
            let day = 1 + ((scrambled / 84) % 28);
            let orderkey = (scrambled / 4 + 1) as i64;
            let partkey = ((scrambled.wrapping_mul(31) % 200_000) + 1) as i64;
            let qty = ((i % 50) + 1) as f64;
            let price = (qty * (900.0 + ((partkey % 1_000) as f64) * 0.95) * 100.0).round() / 100.0;
            let disc = ((i % 11) as f64) * 0.01;
            let tax = ((i % 9) as f64) * 0.01;
            let rf = match i % 3 {
                0 => "A",
                1 => "N",
                _ => "R",
            };
            let ls = if year <= 1995 { "F" } else { "O" };
            let _ = writeln!(
                nd,
                "{{\"l_orderkey\":{orderkey},\"l_partkey\":{partkey},\"l_quantity\":{qty:.1},\
                  \"l_extendedprice\":{price:.2},\"l_discount\":{disc:.2},\"l_tax\":{tax:.2},\
                  \"l_returnflag\":\"{rf}\",\"l_linestatus\":\"{ls}\",\
                  \"l_shipdate\":\"{year:04}-{month:02}-{day:02}\",\
                  \"l_comment\":\"regular shipping express tier_{:02} batch_{b} item_{:06}\"}}",
                i % 32,
                i % 100_000
            );
        }
        raw_ndjson_bytes += nd.len();
        store
            .insert_json_each_row_columnar("lineitem", nd.as_bytes())
            .expect("ingest batch");
        produced += take;
    }
    let ingest_ms = t_ingest.elapsed().as_secs_f64() * 1000.0;

    // 2. MergeTree ORDER BY (l_shipdate, l_orderkey) sort-on-compact!
    let t_compact = Instant::now();
    let compact_report = store.compact_table("lineitem").expect("compact lineitem");
    let compact_ms = t_compact.elapsed().as_secs_f64() * 1000.0;

    let disk = store.table_disk_stats("lineitem").expect("disk stats");
    let ctseg_mib = (disk.disk_bytes as f64) / (1024.0 * 1024.0);
    let raw_mib = (raw_ndjson_bytes as f64) / (1024.0 * 1024.0);
    let ratio = (raw_ndjson_bytes as f64) / (disk.disk_bytes.max(1) as f64);
    println!(
        "Ingest:  {ingest_ms:.1} ms ({:.0} rows/s) | Raw NDJSON: {raw_mib:.2} MiB",
        (total_rows as f64) / (ingest_ms / 1000.0)
    );
    println!(
        "Compact: {compact_ms:.1} ms (segs={}, rows {} -> {}) | .ctseg on disk: {ctseg_mib:.2} MiB ({ratio:.2}x vs NDJSON)",
        disk.segment_count, compact_report.rows_before, compact_report.rows_after
    );

    // 3. Cold vs Warm TPC-H Q06 (sorted FDBP tile pruning + 2-phase late mat + 128-row L1 arith agg).
    let q06_preds = vec![
        CtColPred::GteStr("l_shipdate".into(), "1994-01-01".into()),
        CtColPred::LtStr("l_shipdate".into(), "1995-01-01".into()),
        CtColPred::GteNum("l_discount".into(), 0.05),
        CtColPred::LteNum("l_discount".into(), 0.07),
        CtColPred::LtNum("l_quantity".into(), 24.0),
    ];
    let q06_aggs = vec![
        CustomFastAgg::CountStar,
        CustomFastAgg::SumExpr(CtAggExpr::Mul(
            Box::new(CtAggExpr::Col("l_extendedprice".into())),
            Box::new(CtAggExpr::Col("l_discount".into())),
        )),
    ];

    let t_q06_cold = Instant::now();
    let q06_res = store
        .aggregate_columnar_fast_multi_topk("lineitem", false, &q06_preds, &[], &q06_aggs, None)
        .expect("Q06 cold")
        .expect("Q06 vectorized");
    let q06_cold_ms = t_q06_cold.elapsed().as_secs_f64() * 1000.0;

    let warm_iters = 5usize;
    let t_q06_warm = Instant::now();
    for _ in 0..warm_iters {
        let _ = store
            .aggregate_columnar_fast_multi_topk("lineitem", false, &q06_preds, &[], &q06_aggs, None)
            .expect("Q06 warm")
            .expect("Q06 vectorized");
    }
    let q06_warm_ms = (t_q06_warm.elapsed().as_secs_f64() * 1000.0) / (warm_iters as f64);
    println!(
        "TPC-H Q06 (FDBP sorted prune + late mat): cold={q06_cold_ms:.2} ms | warm={q06_warm_ms:.2} ms | hits={:?} rev={:?}",
        q06_res[0].1[0], q06_res[0].1[1]
    );

    // 4. Cold vs Warm TPC-H Q01 grouped agg.
    let q01_preds = vec![CtColPred::LteStr("l_shipdate".into(), "1998-09-02".into())];
    let disc_price = CtAggExpr::Mul(
        Box::new(CtAggExpr::Col("l_extendedprice".into())),
        Box::new(CtAggExpr::Sub(
            Box::new(CtAggExpr::Const(1.0)),
            Box::new(CtAggExpr::Col("l_discount".into())),
        )),
    );
    let charge = CtAggExpr::Mul(
        Box::new(disc_price.clone()),
        Box::new(CtAggExpr::Add(
            Box::new(CtAggExpr::Const(1.0)),
            Box::new(CtAggExpr::Col("l_tax".into())),
        )),
    );
    let q01_groups = vec!["l_returnflag".into(), "l_linestatus".into()];
    let q01_aggs = vec![
        CustomFastAgg::CountStar,
        CustomFastAgg::SumCol("l_quantity".into()),
        CustomFastAgg::SumCol("l_extendedprice".into()),
        CustomFastAgg::SumExpr(disc_price),
        CustomFastAgg::SumExpr(charge),
        CustomFastAgg::AvgCol("l_discount".into()),
    ];

    let t_q01_cold = Instant::now();
    let q01_res = store
        .aggregate_columnar_fast_multi_topk(
            "lineitem",
            false,
            &q01_preds,
            &q01_groups,
            &q01_aggs,
            None,
        )
        .expect("Q01 cold")
        .expect("Q01 vectorized");
    let q01_cold_ms = t_q01_cold.elapsed().as_secs_f64() * 1000.0;

    let t_q01_warm = Instant::now();
    for _ in 0..warm_iters {
        let _ = store
            .aggregate_columnar_fast_multi_topk(
                "lineitem",
                false,
                &q01_preds,
                &q01_groups,
                &q01_aggs,
                None,
            )
            .expect("Q01 warm")
            .expect("Q01 vectorized");
    }
    let q01_warm_ms = (t_q01_warm.elapsed().as_secs_f64() * 1000.0) / (warm_iters as f64);
    println!(
        "TPC-H Q01 (6 aggs, {} groups):            cold={q01_cold_ms:.2} ms | warm={q01_warm_ms:.2} ms",
        q01_res.len()
    );

    // 5. O(1) metadata MIN/MAX/COUNT(*) & single-segment COUNT(DISTINCT dict).
    let t_o1 = Instant::now();
    let o1_mm = store
        .aggregate_columnar_fast_multi_topk(
            "lineitem",
            false,
            &[],
            &[],
            &[
                CustomFastAgg::CountStar,
                CustomFastAgg::MinCol("l_orderkey".into()),
                CustomFastAgg::MaxCol("l_orderkey".into()),
            ],
            None,
        )
        .expect("O(1) minmax")
        .expect("O(1)");
    let o1_mm_us = t_o1.elapsed().as_secs_f64() * 1_000_000.0;

    let t_o1d = Instant::now();
    let o1_dist = store
        .aggregate_columnar_fast_multi_topk(
            "lineitem",
            false,
            &[],
            &[],
            &[CustomFastAgg::CountDistinctCol("l_shipdate".into())],
            None,
        )
        .expect("O(1) count distinct")
        .expect("O(1) dict");
    let o1_dist_us = t_o1d.elapsed().as_secs_f64() * 1_000_000.0;
    println!(
        "O(1) Fast Paths: MIN/MAX/COUNT={o1_mm_us:.1} us ({:?}) | COUNT(DISTINCT l_shipdate)={o1_dist_us:.1} us ({:?})",
        o1_mm[0].1, o1_dist[0].1
    );

    // 6. Streaming fact-table join probe (`scan_segment_tiles_for_join`).
    let matched_rows = AtomicU64::new(0);
    let t_join = Instant::now();
    let streamed = store
        .scan_segment_tiles_for_join(
            "lineitem",
            false,
            &[
                CtColPred::GteStr("l_shipdate".into(), "1995-01-01".into()),
                CtColPred::LtStr("l_shipdate".into(), "1996-01-01".into()),
            ],
            &["l_orderkey", "l_extendedprice", "l_discount"],
            |batch: CtJoinTileBatch<'_>| {
                let mut local = 0u64;
                for r in 0..batch.row_count {
                    if let Some(ok) = batch.cols[0].i64_at(r)
                        && (ok & 3) == 0
                    {
                        local += 1;
                    }
                }
                matched_rows.fetch_add(local, Ordering::Relaxed);
                Ok(())
            },
        )
        .expect("streaming join probe");
    let join_ms = t_join.elapsed().as_secs_f64() * 1000.0;
    let (hits, misses, used_b, entries) = store.block_cache_stats();
    println!(
        "Streaming Join Probe (streamed={streamed}): {join_ms:.2} ms | matched={} rows",
        matched_rows.load(Ordering::Relaxed)
    );
    println!(
        "CLOCK-LRU Block Cache: hits={hits}, misses={misses}, used={:.2} MiB, entries={entries}",
        (used_b as f64) / (1024.0 * 1024.0)
    );
}
