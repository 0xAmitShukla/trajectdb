//! Native Official JSONBench (`ClickHouse/JSONBench`, 100M Bluesky Events) Bulk Loader &
//! 5-Query Benchmark Runner (`Q1`–`Q5`) for TrajectDB.
//!
//! Zero extra crates — built strictly on `std`, workspace `flate2` + `zstd`, and `trajectdb`.
//!
//! Capabilities:
//! 1. **Zero-AST Streaming Parallel NDJSON -> Shredded `.ctseg` Bulk Loader (`ingest_ndjson_json_column_no_wal`)**:
//!    - Streams `.json.gz` (`flate2::read::MultiGzDecoder`), `.json.zst` (`zstd::stream::read::Decoder`),
//!      or raw `.json`/`.ndjson` Bluesky event files into `CREATE TABLE bluesky (data JSON) ENGINE = MergeTree`.
//!    - Reads into reusable contiguous byte buffers with zero per-line `String` allocations.
//!    - Pipelines single-file chunks across `--workers` threads (so 1M single-file runs use all cores)
//!      and distributes multi-file datasets (e.g. 100M `file_0001..0100.json.gz`) across `--workers`.
//! 2. **Official 5-Query JSONBench Runner (`Q1`–`Q5`)**:
//!    - Embeds all 5 official ClickHouse/JSONBench queries verbatim.
//!    - Strictly disables the SQL query cache (`enable_query_cache = false`, `query_cache_capacity = 0`)
//!      and verifies `query_cache_hits == 0` in both stdout and `--out-json`.
//!    - Clears TrajectDB's internal block cache before run 0 of each query (`--clear-cache-per-query`),
//!      supports Linux `--drop-os-caches`, and writes full query results + timings to `--out-json`.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::Mutex;
use std::time::Instant;

use flate2::read::MultiGzDecoder;

use trajectdb::codec::compress::CompressionProfile;
use trajectdb::codec::json::JsonValue;
use trajectdb::error::{DbError, Result};
use trajectdb::storage::wal::SyncMode;
use trajectdb::{DbConfig, TrajectDb};

const TABLE_NAME: &str = "bluesky";
const JSON_COL_NAME: &str = "data";
const LARGE_TABLE_ROW_THRESHOLD: u64 = 10_000_000;
const DEFAULT_BLOCK_CACHE_LARGE_MB: usize = 16_384;
const DEFAULT_BLOCK_CACHE_SMALL_MB: usize = 512;
const DEFAULT_TIMEOUT_MS: u64 = 300_000;
const DEFAULT_MAX_QUERY_MEMORY_MB: usize = 16_384;
const DEFAULT_SMALL_DATASET_SEG_ROWS: usize = 250_000;
const DEFAULT_LARGE_DATASET_SEG_ROWS: usize = 500_000;

/// All 5 official ClickHouse/JSONBench queries (`Q1`..`Q5`), verbatim.
const JSONBENCH_QUERIES: [(usize, &str); 5] = [
    (
        1,
        "SELECT data.commit.collection AS event, count() AS count FROM bluesky GROUP BY event ORDER BY count DESC;",
    ),
    (
        2,
        "SELECT data.commit.collection AS event, count() AS count, uniqExact(data.did) AS users FROM bluesky WHERE data.kind = 'commit' AND data.commit.operation = 'create' GROUP BY event ORDER BY count DESC;",
    ),
    (
        3,
        "SELECT data.commit.collection AS event, toHour(fromUnixTimestamp64Micro(data.time_us)) AS hour_of_day, count() AS count FROM bluesky WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like') GROUP BY event, hour_of_day ORDER BY hour_of_day, event;",
    ),
    (
        4,
        "SELECT data.did::String AS user_id, min(fromUnixTimestamp64Micro(data.time_us)) AS first_post_ts FROM bluesky WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' GROUP BY user_id ORDER BY first_post_ts ASC LIMIT 3;",
    ),
    (
        5,
        "SELECT data.did::String AS user_id, date_diff('milliseconds', min(fromUnixTimestamp64Micro(data.time_us)), max(fromUnixTimestamp64Micro(data.time_us))) AS activity_span FROM bluesky WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' GROUP BY user_id ORDER BY activity_span DESC LIMIT 3;",
    ),
];

// =============================================================================
// CLI Configuration & Parsing
// =============================================================================

#[derive(Debug, Clone)]
struct CliConfig {
    input_dir: Option<PathBuf>,
    data_dir: PathBuf,
    max_files: Option<usize>,
    segment_rows: Option<usize>,
    workers: usize,
    compression: CompressionProfile,
    block_cache_mb: Option<usize>,
    skip_load: bool,
    load_only: bool,
    tries: usize,
    clear_cache_per_query: bool,
    drop_os_caches: bool,
    only_queries: Option<Vec<usize>>,
    out_json: Option<PathBuf>,
    timeout_ms: u64,
    max_query_memory_mb: usize,
}

fn default_workers() -> usize {
    let cpus = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(4);
    (cpus / 2).clamp(1, 16)
}

fn compression_name(profile: CompressionProfile) -> &'static str {
    match profile {
        CompressionProfile::Fast => "fast",
        CompressionProfile::Balanced => "balanced",
        CompressionProfile::MaxRatio => "max_ratio",
    }
}

fn parse_compression(s: &str) -> Result<CompressionProfile> {
    match s.trim().to_ascii_lowercase().as_str() {
        "fast" => Ok(CompressionProfile::Fast),
        "balanced" => Ok(CompressionProfile::Balanced),
        "max_ratio" | "max-ratio" | "maxratio" => Ok(CompressionProfile::MaxRatio),
        other => Err(DbError::InvalidArgument(format!(
            "invalid --compression '{other}' (expected fast | balanced | max_ratio)"
        ))),
    }
}

fn parse_only_queries(raw: &str) -> Result<Vec<usize>> {
    let mut selected = Vec::new();
    for token in raw.split(',') {
        let t = token.trim();
        if t.is_empty() {
            continue;
        }
        fn strip_q(s: &str) -> &str {
            let trimmed = s.trim();
            trimmed
                .strip_prefix('Q')
                .or_else(|| trimmed.strip_prefix('q'))
                .unwrap_or(trimmed)
        }
        if let Some((lo_s, hi_s)) = t.split_once('-') {
            let lo = strip_q(lo_s).parse::<usize>().map_err(|e| {
                DbError::InvalidArgument(format!("invalid query range '{t}': {e}"))
            })?;
            let hi = strip_q(hi_s).parse::<usize>().map_err(|e| {
                DbError::InvalidArgument(format!("invalid query range '{t}': {e}"))
            })?;
            if lo < 1 || lo > hi || hi > JSONBENCH_QUERIES.len() {
                return Err(DbError::InvalidArgument(format!(
                    "query range '{t}' out of bounds (valid 1..={})",
                    JSONBENCH_QUERIES.len()
                )));
            }
            for q in lo..=hi {
                selected.push(q);
            }
        } else {
            let q = strip_q(t).parse::<usize>().map_err(|e| {
                DbError::InvalidArgument(format!("invalid query index '{t}': {e}"))
            })?;
            if q < 1 || q > JSONBENCH_QUERIES.len() {
                return Err(DbError::InvalidArgument(format!(
                    "query index {q} out of bounds (valid 1..={})",
                    JSONBENCH_QUERIES.len()
                )));
            }
            selected.push(q);
        }
    }
    selected.sort_unstable();
    selected.dedup();
    if selected.is_empty() {
        return Err(DbError::InvalidArgument(
            "--only-queries must select at least one query (1..=5)".into(),
        ));
    }
    Ok(selected)
}

fn print_usage() {
    eprintln!(
        "Usage: jsonbench_100m --data-dir <dir> [--input-dir <dir|file>] [options]\n\n\
         Native JSONBench (ClickHouse/JSONBench, Bluesky Events) Bulk Loader & 5-Query Benchmark Runner (Q1..Q5)\n\n\
         Required:\n\
           --data-dir <path>              TrajectDB storage directory\n\
           --input-dir <path>             Directory of .json.gz / .json.zst / .json / .ndjson files (or single file); required unless --skip-load\n\n\
         Load options:\n\
           --max-files <N>                Limit number of input files loaded (e.g. 1 for 1M smoke test, 100 for 100M)\n\
           --segment-rows <N>             Target rows per .ctseg segment (default: 250000 for <workers files, 500000 otherwise)\n\
           --workers <W>                  Parallel loader threads (default: num_cpus/2 clamped 1..=16)\n\
           --compression <profile>        fast | balanced | max_ratio (default: balanced)\n\
           --load-only                    Ingest dataset, print stats (and write --out-json), then exit\n\
           --skip-load                    Reuse existing --data-dir without reloading\n\n\
         Query benchmark options:\n\
           --tries <N>                    Consecutive runs per query (default: 3; run 0 = cold, runs 1..N = warm/hot)\n\
           --block-cache-mb <M>           Block cache budget in MiB (default: 16384 for >=10M rows, 512 otherwise; 0 disables)\n\
           --clear-cache-per-query        Clear TrajectDB block cache before run 0 of each query (default: on)\n\
           --cold-first-run-only          Clear block cache only once before the first query\n\
           --no-clear-cache-per-query     Alias for --cold-first-run-only\n\
           --drop-os-caches               Linux root only: sync + write 3 to /proc/sys/vm/drop_caches before run 0 of each query\n\
           --only-queries <list>          Comma-separated query numbers or ranges (e.g. 1,2,5 or Q1-Q3)\n\
           --timeout-ms <ms>              Per-query timeout in milliseconds (default: 300000; 0 = unlimited)\n\
           --max-query-memory-mb <M>      Per-query memory budget in MiB (default: 16384)\n\
           --out-json <path>              Write structured JSON telemetry report (including exact query results)\n\
           -h, --help                     Show this help message"
    );
}

fn parse_cli(args: &[String]) -> Result<Option<CliConfig>> {
    if args.is_empty() || args.iter().any(|a| a == "-h" || a == "--help") {
        print_usage();
        return Ok(None);
    }

    let mut input_dir: Option<PathBuf> = None;
    let mut data_dir: Option<PathBuf> = None;
    let mut max_files: Option<usize> = None;
    let mut segment_rows: Option<usize> = None;
    let mut workers: usize = default_workers();
    let mut compression = CompressionProfile::Balanced;
    let mut block_cache_mb: Option<usize> = None;
    let mut skip_load = false;
    let mut load_only = false;
    let mut tries: usize = 3;
    let mut clear_cache_per_query = true;
    let mut drop_os_caches = false;
    let mut only_queries: Option<Vec<usize>> = None;
    let mut out_json: Option<PathBuf> = None;
    let mut timeout_ms: u64 = DEFAULT_TIMEOUT_MS;
    let mut max_query_memory_mb: usize = DEFAULT_MAX_QUERY_MEMORY_MB;

    let mut i = 0;
    while i < args.len() {
        let flag = args[i].as_str();
        let next_val = |idx: &mut usize, name: &str| -> Result<String> {
            *idx += 1;
            args.get(*idx).cloned().ok_or_else(|| {
                DbError::InvalidArgument(format!("missing value for {name}"))
            })
        };
        match flag {
            "--input-dir" => input_dir = Some(PathBuf::from(next_val(&mut i, "--input-dir")?)),
            "--data-dir" => data_dir = Some(PathBuf::from(next_val(&mut i, "--data-dir")?)),
            "--max-files" => {
                let v = next_val(&mut i, "--max-files")?;
                let n = v.parse::<usize>().map_err(|e| {
                    DbError::InvalidArgument(format!("invalid --max-files '{v}': {e}"))
                })?;
                if n == 0 {
                    return Err(DbError::InvalidArgument("--max-files must be >= 1".into()));
                }
                max_files = Some(n);
            }
            "--segment-rows" => {
                let v = next_val(&mut i, "--segment-rows")?;
                let n = v.parse::<usize>().map_err(|e| {
                    DbError::InvalidArgument(format!("invalid --segment-rows '{v}': {e}"))
                })?;
                if n == 0 {
                    return Err(DbError::InvalidArgument(
                        "--segment-rows must be >= 1".into(),
                    ));
                }
                segment_rows = Some(n);
            }
            "--workers" => {
                let v = next_val(&mut i, "--workers")?;
                workers = v.parse::<usize>().map_err(|e| {
                    DbError::InvalidArgument(format!("invalid --workers '{v}': {e}"))
                })?;
                if workers == 0 {
                    return Err(DbError::InvalidArgument("--workers must be >= 1".into()));
                }
            }
            "--compression" => {
                compression = parse_compression(&next_val(&mut i, "--compression")?)?;
            }
            "--block-cache-mb" => {
                let v = next_val(&mut i, "--block-cache-mb")?;
                block_cache_mb = Some(v.parse::<usize>().map_err(|e| {
                    DbError::InvalidArgument(format!("invalid --block-cache-mb '{v}': {e}"))
                })?);
            }
            "--skip-load" => skip_load = true,
            "--load-only" => load_only = true,
            "--tries" => {
                let v = next_val(&mut i, "--tries")?;
                tries = v.parse::<usize>().map_err(|e| {
                    DbError::InvalidArgument(format!("invalid --tries '{v}': {e}"))
                })?;
                if tries == 0 {
                    return Err(DbError::InvalidArgument("--tries must be >= 1".into()));
                }
            }
            "--clear-cache-per-query" | "--drop-block-cache-before-cold" => {
                clear_cache_per_query = true;
            }
            "--cold-first-run-only" | "--no-clear-cache-per-query" => {
                clear_cache_per_query = false;
            }
            "--drop-os-caches" => drop_os_caches = true,
            "--only-queries" => {
                only_queries = Some(parse_only_queries(&next_val(&mut i, "--only-queries")?)?);
            }
            "--out-json" => out_json = Some(PathBuf::from(next_val(&mut i, "--out-json")?)),
            "--timeout-ms" => {
                let v = next_val(&mut i, "--timeout-ms")?;
                timeout_ms = v.parse::<u64>().map_err(|e| {
                    DbError::InvalidArgument(format!("invalid --timeout-ms '{v}': {e}"))
                })?;
            }
            "--max-query-memory-mb" => {
                let v = next_val(&mut i, "--max-query-memory-mb")?;
                max_query_memory_mb = v.parse::<usize>().map_err(|e| {
                    DbError::InvalidArgument(format!("invalid --max-query-memory-mb '{v}': {e}"))
                })?;
            }
            other => {
                return Err(DbError::InvalidArgument(format!("unknown option '{other}'")));
            }
        }
        i += 1;
    }

    let data_dir = data_dir
        .ok_or_else(|| DbError::InvalidArgument("--data-dir <path> is required".into()))?;
    if !skip_load && input_dir.is_none() {
        return Err(DbError::InvalidArgument(
            "--input-dir <path> is required unless --skip-load is set".into(),
        ));
    }
    if skip_load && load_only {
        return Err(DbError::InvalidArgument(
            "--skip-load and --load-only cannot both be set".into(),
        ));
    }

    Ok(Some(CliConfig {
        input_dir,
        data_dir,
        max_files,
        segment_rows,
        workers,
        compression,
        block_cache_mb,
        skip_load,
        load_only,
        tries,
        clear_cache_per_query,
        drop_os_caches,
        only_queries,
        out_json,
        timeout_ms,
        max_query_memory_mb,
    }))
}

// =============================================================================
// Formatting, Disk Breakdown & OS Cache Helpers
// =============================================================================

#[derive(Debug, Clone, Default)]
struct DiskBreakdown {
    disk_bytes: u64,
    ctseg_bytes: u64,
    pgm_bytes: u64,
    other_bytes: u64,
}

fn measure_disk_breakdown(dir: &Path) -> Result<DiskBreakdown> {
    let mut out = DiskBreakdown::default();
    if !dir.exists() {
        return Ok(out);
    }
    let mut stack = vec![dir.to_path_buf()];
    while let Some(p) = stack.pop() {
        for entry in fs::read_dir(&p)? {
            let entry = entry?;
            let path = entry.path();
            let meta = entry.metadata()?;
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file() {
                let sz = meta.len();
                out.disk_bytes = out.disk_bytes.saturating_add(sz);
                match path.extension().and_then(|e| e.to_str()) {
                    Some("ctseg") => out.ctseg_bytes = out.ctseg_bytes.saturating_add(sz),
                    Some("pgm") => out.pgm_bytes = out.pgm_bytes.saturating_add(sz),
                    _ => out.other_bytes = out.other_bytes.saturating_add(sz),
                }
            }
        }
    }
    Ok(out)
}

fn format_bytes_human(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn format_u64_commas(n: u64) -> String {
    let s = n.to_string();
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (idx, &b) in bytes.iter().enumerate() {
        if idx > 0 && (bytes.len() - idx).is_multiple_of(3) {
            out.push(',');
        }
        out.push(b as char);
    }
    out
}

fn round3(v: f64) -> f64 {
    (v * 1_000.0).round() / 1_000.0
}

fn median_f64(vals: &[f64]) -> Option<f64> {
    if vals.is_empty() {
        return None;
    }
    let mut sorted = vals.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mid = sorted.len() / 2;
    if sorted.len().is_multiple_of(2) {
        Some((sorted[mid - 1] + sorted[mid]) * 0.5)
    } else {
        Some(sorted[mid])
    }
}

fn geomean_f64(vals: &[f64]) -> Option<f64> {
    if vals.is_empty() {
        return None;
    }
    let sum_ln: f64 = vals.iter().map(|&v| v.max(0.001).ln()).sum();
    Some((sum_ln / vals.len() as f64).exp())
}

fn format_opt_ms(v: Option<f64>) -> String {
    v.map_or_else(|| "        -".to_string(), |ms| format!("{ms:>9.2}"))
}

fn truncate_utf8(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max_chars.saturating_sub(3)).collect();
    out.push_str("...");
    out
}

fn format_sample_row_short(sample: &[Vec<JsonValue>]) -> String {
    let Some(first) = sample.first() else {
        return "[]".to_string();
    };
    let parts: Vec<String> = first.iter().map(ToString::to_string).collect();
    truncate_utf8(&format!("[{}]", parts.join(", ")), 52)
}

fn drop_linux_os_page_cache() -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        let _ = std::process::Command::new("sync").status();
        fs::write("/proc/sys/vm/drop_caches", b"3\n").map_err(|e| {
            DbError::Storage(format!(
                "--drop-os-caches failed writing /proc/sys/vm/drop_caches (need root): {e}"
            ))
        })?;
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        eprintln!(
            "WARNING: --drop-os-caches is only supported on Linux (skipped on non-Linux host)"
        );
        Ok(())
    }
}

// =============================================================================
// NDJSON File Discovery & Streaming Readers
// =============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InputFormat {
    Gzip,
    Zstd,
    Plain,
}

fn detect_input_format(path: &Path) -> Option<InputFormat> {
    let name = path.file_name()?.to_str()?.to_ascii_lowercase();
    if name.ends_with(".json.gz") || name.ends_with(".ndjson.gz") || name.ends_with(".jsonl.gz") {
        Some(InputFormat::Gzip)
    } else if name.ends_with(".json.zst")
        || name.ends_with(".ndjson.zst")
        || name.ends_with(".jsonl.zst")
    {
        Some(InputFormat::Zstd)
    } else if name.ends_with(".json") || name.ends_with(".ndjson") || name.ends_with(".jsonl") {
        Some(InputFormat::Plain)
    } else {
        None
    }
}

fn discover_input_files(path: &Path, max_files: Option<usize>) -> Result<Vec<(PathBuf, InputFormat)>> {
    if !path.exists() {
        return Err(DbError::InvalidArgument(format!(
            "--input-dir '{}' does not exist",
            path.display()
        )));
    }
    let mut files: Vec<(PathBuf, InputFormat)> = Vec::new();
    if path.is_file() {
        let fmt = detect_input_format(path).ok_or_else(|| {
            DbError::InvalidArgument(format!(
                "unsupported input file extension '{}' (expected .json.gz / .json.zst / .json / .ndjson)",
                path.display()
            ))
        })?;
        files.push((path.to_path_buf(), fmt));
    } else {
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let p = entry.path();
            if p.is_file()
                && let Some(fmt) = detect_input_format(&p)
            {
                files.push((p, fmt));
            }
        }
        files.sort_by(|a, b| a.0.cmp(&b.0));
    }
    if files.is_empty() {
        return Err(DbError::InvalidArgument(format!(
            "no .json.gz / .json.zst / .json / .ndjson files found in '{}'",
            path.display()
        )));
    }
    if let Some(limit) = max_files {
        files.truncate(limit);
    }
    Ok(files)
}

fn open_ndjson_reader(path: &Path, fmt: InputFormat) -> Result<Box<dyn BufRead>> {
    let f = File::open(path)?;
    let buffered = BufReader::with_capacity(1 << 20, f);
    match fmt {
        InputFormat::Gzip => Ok(Box::new(BufReader::with_capacity(
            1 << 20,
            MultiGzDecoder::new(buffered),
        ))),
        InputFormat::Zstd => {
            let dec = zstd::stream::read::Decoder::new(buffered).map_err(|e| {
                DbError::Storage(format!(
                    "failed opening zstd stream '{}': {e}",
                    path.display()
                ))
            })?;
            Ok(Box::new(BufReader::with_capacity(1 << 20, dec)))
        }
        InputFormat::Plain => Ok(Box::new(buffered)),
    }
}

struct NdjsonChunk {
    buf: Vec<u8>,
    ranges: Vec<(usize, usize)>,
}

/// Read up to `max_rows` non-empty NDJSON lines into one contiguous byte buffer (zero per-line allocs!).
fn read_ndjson_chunk(
    reader: &mut dyn BufRead,
    max_rows: usize,
) -> Result<Option<NdjsonChunk>> {
    let mut buf = Vec::with_capacity((max_rows.min(250_000)).saturating_mul(256));
    let mut ranges: Vec<(usize, usize)> = Vec::with_capacity(max_rows.min(262_144));
    while ranges.len() < max_rows {
        let start = buf.len();
        let n = reader.read_until(b'\n', &mut buf)?;
        if n == 0 {
            break;
        }
        let mut end = start + n;
        while end > start && matches!(buf[end - 1], b'\n' | b'\r' | b' ' | b'\t') {
            end -= 1;
        }
        let mut trim_start = start;
        while trim_start < end && matches!(buf[trim_start], b' ' | b'\t') {
            trim_start += 1;
        }
        if trim_start < end {
            ranges.push((trim_start, end));
        } else {
            buf.truncate(start);
        }
    }
    if ranges.is_empty() {
        return Ok(None);
    }
    Ok(Some(NdjsonChunk { buf, ranges }))
}

fn ingest_chunk(db: &TrajectDb, chunk: &NdjsonChunk) -> Result<usize> {
    let slices: Vec<&[u8]> = chunk
        .ranges
        .iter()
        .map(|&(s, e)| &chunk.buf[s..e])
        .collect();
    let n = slices.len();
    match db.ingest_ndjson_json_column_no_wal(TABLE_NAME, JSON_COL_NAME, &slices) {
        Ok(_) => Ok(n),
        Err(DbError::InvalidArgument(_)) => {
            // Official ClickHouse/JSONBench `load_data.sh` fallback (`input_format_allow_errors_num`):
            // 9 of the 100 upstream ClickHouse Bluesky files contain 32 physically broken lines
            // split mid-string at a 64 KiB boundary (`100,000,000 - 32 = 99,999,968` valid docs).
            let bounded: Vec<&[u8]> = slices
                .iter()
                .copied()
                .filter(|s| s.len() >= 2 && s[0] == b'{' && s[s.len() - 1] == b'}')
                .collect();
            if bounded.len() < n
                && db
                    .ingest_ndjson_json_column_no_wal(TABLE_NAME, JSON_COL_NAME, &bounded)
                    .is_ok()
            {
                eprintln!(
                    "  [warn] skipped {} malformed NDJSON line(s) in chunk (retained {} valid rows)",
                    n - bounded.len(),
                    bounded.len()
                );
                return Ok(bounded.len());
            }
            let valid: Vec<&[u8]> = slices
                .into_iter()
                .filter(|s| {
                    std::str::from_utf8(s)
                        .ok()
                        .and_then(|txt| trajectdb::codec::json::parse(txt).ok())
                        .is_some()
                })
                .collect();
            eprintln!(
                "  [warn] skipped {} malformed NDJSON line(s) in chunk via strict fallback (retained {} valid rows)",
                n.saturating_sub(valid.len()),
                valid.len()
            );
            if !valid.is_empty() {
                db.ingest_ndjson_json_column_no_wal(TABLE_NAME, JSON_COL_NAME, &valid)?;
            }
            Ok(valid.len())
        }
        Err(e) => Err(e),
    }
}

// =============================================================================
// Parallel Bulk Load Phase
// =============================================================================

#[derive(Debug, Clone)]
struct LoadSummary {
    load_secs: f64,
    total_rows: u64,
    files_loaded: usize,
    segments_ingested: usize,
    segment_rows: usize,
}

fn run_load_phase(cli: &CliConfig) -> Result<LoadSummary> {
    let input_path = cli.input_dir.as_ref().ok_or_else(|| {
        DbError::InvalidArgument("--input-dir is required for load phase".into())
    })?;
    let files = discover_input_files(input_path, cli.max_files)?;
    let segment_rows = cli.segment_rows.unwrap_or(if files.len() < cli.workers {
        DEFAULT_SMALL_DATASET_SEG_ROWS
    } else {
        DEFAULT_LARGE_DATASET_SEG_ROWS
    });

    if cli.data_dir.exists() {
        fs::remove_dir_all(&cli.data_dir)?;
    }
    fs::create_dir_all(&cli.data_dir)?;

    let mut cfg = DbConfig::new(&cli.data_dir);
    cfg.wal_sync_mode = SyncMode::Buffered;
    cfg.compression_profile = cli.compression;
    cfg.enable_query_cache = false;
    cfg.query_cache_capacity = 0;

    let db = TrajectDb::open(cfg)?;
    db.query(&format!(
        "CREATE TABLE {TABLE_NAME} ({JSON_COL_NAME} JSON) ENGINE = MergeTree"
    ))?;

    println!("=== TrajectDB JSONBench Bulk Load ===");
    println!(
        "  input={} ({} file{}) | data_dir={} | workers={} | seg_rows={} | compression={}",
        input_path.display(),
        files.len(),
        if files.len() == 1 { "" } else { "s" },
        cli.data_dir.display(),
        cli.workers,
        format_u64_commas(segment_rows as u64),
        compression_name(cli.compression),
    );

    let t0 = Instant::now();
    let total_rows = AtomicU64::new(0);
    let segments_ingested = AtomicUsize::new(0);
    let files_done = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let first_err: Mutex<Option<DbError>> = Mutex::new(None);

    let record_err = |err: DbError| {
        failed.store(true, Ordering::Relaxed);
        let mut g = first_err.lock().unwrap();
        if g.is_none() {
            *g = Some(err);
        }
    };

    if files.len() < cli.workers && cli.workers > 1 {
        // Pipelined chunk fan-out: stream-decompress input files and fan chunks out across all
        // worker threads so even a single 1M file (`file_0001.json.gz`) shreds + compresses in
        // parallel across every core!
        let (tx, rx) = mpsc::sync_channel::<NdjsonChunk>(cli.workers.max(2));
        let rx_shared = Mutex::new(rx);
        let db_ref = &db;
        let rx_ref = &rx_shared;
        let rows_ref = &total_rows;
        let segs_ref = &segments_ingested;
        let failed_ref = &failed;
        let err_ref = &record_err;
        let files_ref = &files;
        let files_done_ref = &files_done;

        std::thread::scope(|scope| {
            // Consumer workers
            for _ in 0..cli.workers {
                scope.spawn(move || loop {
                    if failed_ref.load(Ordering::Relaxed) {
                        break;
                    }
                    let chunk_opt = {
                        let g = rx_ref.lock().unwrap();
                        g.recv().ok()
                    };
                    let Some(chunk) = chunk_opt else {
                        break;
                    };
                    match ingest_chunk(db_ref, &chunk) {
                        Ok(n) => {
                            rows_ref.fetch_add(n as u64, Ordering::Relaxed);
                            segs_ref.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => {
                            err_ref(e);
                            break;
                        }
                    }
                });
            }

            // Producer: decompress files sequentially into bounded channel
            'outer: for (path, fmt) in files_ref {
                if failed_ref.load(Ordering::Relaxed) {
                    break;
                }
                let mut reader = match open_ndjson_reader(path, *fmt) {
                    Ok(r) => r,
                    Err(e) => {
                        err_ref(e);
                        break;
                    }
                };
                loop {
                    if failed_ref.load(Ordering::Relaxed) {
                        break 'outer;
                    }
                    match read_ndjson_chunk(reader.as_mut(), segment_rows) {
                        Ok(Some(chunk)) => {
                            if tx.send(chunk).is_err() {
                                break 'outer;
                            }
                        }
                        Ok(None) => break,
                        Err(e) => {
                            err_ref(e);
                            break 'outer;
                        }
                    }
                }
                files_done_ref.fetch_add(1, Ordering::Relaxed);
            }
            drop(tx);
        });
    } else {
        // Multi-file parallel pull queue: each worker owns its own file stream + zero-AST shredder.
        let next_file = AtomicUsize::new(0);
        let worker_cnt = cli.workers.min(files.len()).max(1);
        let db_ref = &db;
        let files_ref = &files;
        let next_ref = &next_file;
        let rows_ref = &total_rows;
        let segs_ref = &segments_ingested;
        let files_done_ref = &files_done;
        let failed_ref = &failed;
        let err_ref = &record_err;
        let total_files = files.len();

        std::thread::scope(|scope| {
            for _ in 0..worker_cnt {
                scope.spawn(move || loop {
                    if failed_ref.load(Ordering::Relaxed) {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, Ordering::Relaxed);
                    if idx >= files_ref.len() {
                        break;
                    }
                    let (ref path, fmt) = files_ref[idx];
                    let mut reader = match open_ndjson_reader(path, fmt) {
                        Ok(r) => r,
                        Err(e) => {
                            err_ref(e);
                            break;
                        }
                    };
                    loop {
                        if failed_ref.load(Ordering::Relaxed) {
                            break;
                        }
                        match read_ndjson_chunk(reader.as_mut(), segment_rows) {
                            Ok(Some(chunk)) => match ingest_chunk(db_ref, &chunk) {
                                Ok(n) => {
                                    rows_ref.fetch_add(n as u64, Ordering::Relaxed);
                                    segs_ref.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(e) => {
                                    err_ref(e);
                                    break;
                                }
                            },
                            Ok(None) => break,
                            Err(e) => {
                                err_ref(e);
                                break;
                            }
                        }
                    }
                    let done = files_done_ref.fetch_add(1, Ordering::Relaxed) + 1;
                    if done.is_multiple_of(10) || done == total_files {
                        let elapsed = t0.elapsed().as_secs_f64();
                        let r = rows_ref.load(Ordering::Relaxed);
                        println!(
                            "  progress: {done}/{total_files} files | {} rows | {:.2}s ({:.2}M rows/s)",
                            format_u64_commas(r),
                            elapsed,
                            (r as f64 / elapsed.max(1e-6)) / 1_000_000.0
                        );
                    }
                });
            }
        });
    }

    if let Some(err) = first_err.into_inner().unwrap() {
        return Err(err);
    }

    let load_secs = t0.elapsed().as_secs_f64();
    let total_rows_val = total_rows.load(Ordering::Relaxed);
    let segs_val = segments_ingested.load(Ordering::Relaxed);
    drop(db);

    let disk = measure_disk_breakdown(&cli.data_dir)?;
    println!(
        "  DONE: {} rows in {:.2}s ({:.2}M rows/s) | segments={} | disk={} (ctseg={})",
        format_u64_commas(total_rows_val),
        load_secs,
        (total_rows_val as f64 / load_secs.max(1e-6)) / 1_000_000.0,
        segs_val,
        format_bytes_human(disk.disk_bytes),
        format_bytes_human(disk.ctseg_bytes),
    );

    Ok(LoadSummary {
        load_secs,
        total_rows: total_rows_val,
        files_loaded: files.len(),
        segments_ingested: segs_val,
        segment_rows,
    })
}

// =============================================================================
// Query Benchmark Phase & JSON Telemetry Report
// =============================================================================

#[derive(Debug, Clone)]
struct QueryBenchRecord {
    query_num: usize,
    id: String,
    sql: String,
    runs_ms: Vec<f64>,
    cold_ms: Option<f64>,
    hot_min_ms: Option<f64>,
    warm_median_ms: Option<f64>,
    min_ms: Option<f64>,
    row_count: usize,
    columns: Vec<String>,
    rows: Vec<Vec<JsonValue>>,
    error: Option<String>,
}

struct ReportContext<'a> {
    cli: &'a CliConfig,
    load: Option<&'a LoadSummary>,
    disk: &'a DiskBreakdown,
    table_rows: u64,
    segment_count: usize,
    open_ms: Option<f64>,
    effective_block_cache_mb: usize,
    query_cache_hits: u64,
    block_cache_stats: Option<(u64, u64, usize, usize)>,
    queries: &'a [QueryBenchRecord],
    completed: bool,
}

fn write_json_report(path: &Path, ctx: &ReportContext<'_>) -> Result<()> {
    let mut root: BTreeMap<String, JsonValue> = BTreeMap::new();
    root.insert("benchmark".into(), JsonValue::String("jsonbench".into()));
    root.insert("completed".into(), JsonValue::Bool(ctx.completed));
    root.insert("table".into(), JsonValue::String(TABLE_NAME.into()));
    root.insert("rows".into(), JsonValue::Int(ctx.table_rows as i64));
    root.insert("segments".into(), JsonValue::Int(ctx.segment_count as i64));
    root.insert(
        "disk_bytes".into(),
        JsonValue::Int(ctx.disk.disk_bytes as i64),
    );
    root.insert(
        "ctseg_bytes".into(),
        JsonValue::Int(ctx.disk.ctseg_bytes as i64),
    );
    root.insert("pgm_bytes".into(), JsonValue::Int(ctx.disk.pgm_bytes as i64));
    root.insert(
        "other_bytes".into(),
        JsonValue::Int(ctx.disk.other_bytes as i64),
    );
    root.insert(
        "disk_mb".into(),
        JsonValue::Float(round3(ctx.disk.disk_bytes as f64 / (1024.0 * 1024.0))),
    );

    if let Some(load) = ctx.load {
        root.insert("load_secs".into(), JsonValue::Float(round3(load.load_secs)));
        root.insert(
            "load_rows_per_sec".into(),
            JsonValue::Float(round3(load.total_rows as f64 / load.load_secs.max(1e-6))),
        );
        root.insert(
            "files_loaded".into(),
            JsonValue::Int(load.files_loaded as i64),
        );
        root.insert(
            "segment_rows".into(),
            JsonValue::Int(load.segment_rows as i64),
        );
    } else {
        root.insert("load_secs".into(), JsonValue::Null);
    }

    root.insert(
        "open_ms".into(),
        ctx.open_ms
            .map_or(JsonValue::Null, |ms| JsonValue::Float(round3(ms))),
    );
    root.insert(
        "query_cache_hits".into(),
        JsonValue::Int(ctx.query_cache_hits as i64),
    );
    root.insert(
        "query_cache_hits_zero".into(),
        JsonValue::Bool(ctx.query_cache_hits == 0),
    );

    let mut cfg_obj: BTreeMap<String, JsonValue> = BTreeMap::new();
    cfg_obj.insert(
        "compression".into(),
        JsonValue::String(compression_name(ctx.cli.compression).to_string()),
    );
    cfg_obj.insert("workers".into(), JsonValue::Int(ctx.cli.workers as i64));
    cfg_obj.insert(
        "block_cache_mb".into(),
        JsonValue::Int(ctx.effective_block_cache_mb as i64),
    );
    cfg_obj.insert("tries".into(), JsonValue::Int(ctx.cli.tries as i64));
    cfg_obj.insert(
        "cache_clear_mode".into(),
        JsonValue::String(
            if ctx.cli.clear_cache_per_query {
                "per_query"
            } else {
                "first_run_only"
            }
            .to_string(),
        ),
    );
    cfg_obj.insert(
        "drop_os_caches".into(),
        JsonValue::Bool(ctx.cli.drop_os_caches),
    );
    cfg_obj.insert(
        "timeout_ms".into(),
        JsonValue::Int(ctx.cli.timeout_ms as i64),
    );
    cfg_obj.insert(
        "max_query_memory_mb".into(),
        JsonValue::Int(ctx.cli.max_query_memory_mb as i64),
    );
    cfg_obj.insert("enable_query_cache".into(), JsonValue::Bool(false));
    root.insert("config".into(), JsonValue::Object(cfg_obj));

    if let Some((hits, misses, used_bytes, entries)) = ctx.block_cache_stats {
        let mut bc_obj: BTreeMap<String, JsonValue> = BTreeMap::new();
        bc_obj.insert("hits".into(), JsonValue::Int(hits as i64));
        bc_obj.insert("misses".into(), JsonValue::Int(misses as i64));
        bc_obj.insert("used_bytes".into(), JsonValue::Int(used_bytes as i64));
        bc_obj.insert("entries".into(), JsonValue::Int(entries as i64));
        root.insert("block_cache_stats".into(), JsonValue::Object(bc_obj));
    }

    let mut ok_count: usize = 0;
    let mut err_count: usize = 0;
    let mut cold_vals: Vec<f64> = Vec::with_capacity(ctx.queries.len());
    let mut hot_min_vals: Vec<f64> = Vec::with_capacity(ctx.queries.len());
    let mut query_arr: Vec<JsonValue> = Vec::with_capacity(ctx.queries.len());

    for q in ctx.queries {
        if q.error.is_none() {
            ok_count += 1;
        } else {
            err_count += 1;
        }
        if let Some(c) = q.cold_ms {
            cold_vals.push(c);
        }
        if let Some(h) = q.hot_min_ms {
            hot_min_vals.push(h);
        }

        let mut qm: BTreeMap<String, JsonValue> = BTreeMap::new();
        qm.insert("query_num".into(), JsonValue::Int(q.query_num as i64));
        qm.insert("id".into(), JsonValue::String(q.id.clone()));
        qm.insert("sql".into(), JsonValue::String(q.sql.clone()));
        qm.insert(
            "status".into(),
            JsonValue::String(if q.error.is_none() { "OK" } else { "ERROR" }.to_string()),
        );
        if let Some(ref err) = q.error {
            qm.insert("error".into(), JsonValue::String(err.clone()));
        }
        qm.insert(
            "runs_ms".into(),
            JsonValue::Array(
                q.runs_ms
                    .iter()
                    .map(|&v| JsonValue::Float(round3(v)))
                    .collect(),
            ),
        );
        qm.insert(
            "cold_ms".into(),
            q.cold_ms
                .map_or(JsonValue::Null, |v| JsonValue::Float(round3(v))),
        );
        qm.insert(
            "hot_min_ms".into(),
            q.hot_min_ms
                .map_or(JsonValue::Null, |v| JsonValue::Float(round3(v))),
        );
        qm.insert(
            "warm_median_ms".into(),
            q.warm_median_ms
                .map_or(JsonValue::Null, |v| JsonValue::Float(round3(v))),
        );
        qm.insert(
            "min_ms".into(),
            q.min_ms
                .map_or(JsonValue::Null, |v| JsonValue::Float(round3(v))),
        );
        qm.insert("row_count".into(), JsonValue::Int(q.row_count as i64));
        qm.insert(
            "columns".into(),
            JsonValue::Array(
                q.columns
                    .iter()
                    .map(|c| JsonValue::String(c.clone()))
                    .collect(),
            ),
        );
        qm.insert(
            "rows".into(),
            JsonValue::Array(q.rows.iter().map(|r| JsonValue::Array(r.clone())).collect()),
        );
        query_arr.push(JsonValue::Object(qm));
    }

    let cold_sum_ms: f64 = cold_vals.iter().sum();
    let hot_min_sum_ms: f64 = hot_min_vals.iter().sum();
    let mut summary_obj: BTreeMap<String, JsonValue> = BTreeMap::new();
    summary_obj.insert("queries_run".into(), JsonValue::Int(ctx.queries.len() as i64));
    summary_obj.insert("queries_ok".into(), JsonValue::Int(ok_count as i64));
    summary_obj.insert("queries_err".into(), JsonValue::Int(err_count as i64));
    summary_obj.insert(
        "cold_sum_ms".into(),
        JsonValue::Float(round3(cold_sum_ms)),
    );
    summary_obj.insert(
        "hot_min_sum_ms".into(),
        JsonValue::Float(round3(hot_min_sum_ms)),
    );
    summary_obj.insert(
        "cold_sum_secs".into(),
        JsonValue::Float(round3(cold_sum_ms / 1_000.0)),
    );
    summary_obj.insert(
        "hot_min_sum_secs".into(),
        JsonValue::Float(round3(hot_min_sum_ms / 1_000.0)),
    );
    summary_obj.insert(
        "cold_geomean_ms".into(),
        geomean_f64(&cold_vals)
            .map_or(JsonValue::Null, |v| JsonValue::Float(round3(v))),
    );
    summary_obj.insert(
        "hot_min_geomean_ms".into(),
        geomean_f64(&hot_min_vals)
            .map_or(JsonValue::Null, |v| JsonValue::Float(round3(v))),
    );
    root.insert("summary".into(), JsonValue::Object(summary_obj));
    root.insert("queries".into(), JsonValue::Array(query_arr));

    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("json.tmp.{}", std::process::id()));
    let text = JsonValue::Object(root).to_pretty_string();
    fs::write(&tmp, text.as_bytes())?;
    fs::rename(&tmp, path)?;
    Ok(())
}

fn run_query_phase(cli: &CliConfig, load_summary: Option<&LoadSummary>) -> Result<()> {
    if !cli.data_dir.exists() {
        return Err(DbError::InvalidArgument(format!(
            "--data-dir '{}' does not exist",
            cli.data_dir.display()
        )));
    }

    let disk = measure_disk_breakdown(&cli.data_dir)?;

    let mut cfg = DbConfig::new(&cli.data_dir);
    cfg.enable_query_cache = false;
    cfg.query_cache_capacity = 0;
    cfg.compression_profile = cli.compression;
    cfg.max_query_ms = if cli.timeout_ms == 0 {
        None
    } else {
        Some(cli.timeout_ms)
    };
    cfg.max_query_memory_bytes = cli.max_query_memory_mb.saturating_mul(1024 * 1024);

    let t_open = Instant::now();
    let db = TrajectDb::open(cfg)?;
    let open_ms = t_open.elapsed().as_secs_f64() * 1_000.0;

    let table_stats = db.custom_tables().table_disk_stats(TABLE_NAME)?;
    let table_rows = table_stats
        .disk_rows
        .saturating_add(table_stats.memtable_rows as u64);
    let segment_count = table_stats.segment_count;

    let effective_block_cache_mb = cli.block_cache_mb.unwrap_or(
        if table_rows >= LARGE_TABLE_ROW_THRESHOLD {
            DEFAULT_BLOCK_CACHE_LARGE_MB
        } else {
            DEFAULT_BLOCK_CACHE_SMALL_MB
        },
    );
    db.custom_tables()
        .set_block_cache_bytes(effective_block_cache_mb.saturating_mul(1024 * 1024));
    db.custom_tables().clear_block_cache();

    let hits_before = db.stats()?.query_cache_hits;
    if hits_before != 0 {
        return Err(DbError::Storage(format!(
            "expected query_cache_hits == 0 before benchmark, got {hits_before}"
        )));
    }

    let selected: Vec<usize> = cli
        .only_queries
        .clone()
        .unwrap_or_else(|| (1..=JSONBENCH_QUERIES.len()).collect());

    println!("\n=== TrajectDB JSONBench 5-Query Benchmark ===");
    println!(
        "  rows={} | segments={} | open={:.2}ms | disk={} (ctseg={})",
        format_u64_commas(table_rows),
        segment_count,
        open_ms,
        format_bytes_human(disk.disk_bytes),
        format_bytes_human(disk.ctseg_bytes),
    );
    println!(
        "  queries={} | tries={} | block_cache={} MiB | cache_clear={} | drop_os_caches={} | query_cache=OFF",
        selected.len(),
        cli.tries,
        effective_block_cache_mb,
        if cli.clear_cache_per_query {
            "per_query"
        } else {
            "first_run_only"
        },
        cli.drop_os_caches,
    );
    println!(
        "\n{:<5} | {:>9} | {:>9} | {:>9} | {:>10} | {:>6} | {:<6} | Sample",
        "Query", "Cold(ms)", "Run1(ms)", "Run2(ms)", "HotMin(ms)", "Rows", "Status"
    );
    println!("{}", "-".repeat(104));

    let mut records: Vec<QueryBenchRecord> = Vec::with_capacity(selected.len());

    for &q_num in &selected {
        let (num, sql) = JSONBENCH_QUERIES[q_num - 1];
        let qid = format!("Q{num}");

        if cli.clear_cache_per_query {
            db.custom_tables().clear_block_cache();
        }
        if cli.drop_os_caches {
            drop_linux_os_page_cache()?;
        }

        let mut runs_ms: Vec<f64> = Vec::with_capacity(cli.tries);
        let mut row_count: usize = 0;
        let mut columns: Vec<String> = Vec::new();
        let mut rows: Vec<Vec<JsonValue>> = Vec::new();
        let mut err_msg: Option<String> = None;

        for _ in 0..cli.tries {
            let t0 = Instant::now();
            match db.query(sql) {
                Ok(res) => {
                    let ms = t0.elapsed().as_secs_f64() * 1_000.0;
                    runs_ms.push(ms);
                    row_count = res.rows.len();
                    if rows.is_empty() && columns.is_empty() {
                        columns = res.columns;
                        rows = res.rows;
                    }
                }
                Err(e) => {
                    err_msg = Some(e.to_string());
                    break;
                }
            }
        }

        let cold_ms = runs_ms.first().copied();
        let run1_ms = runs_ms.get(1).copied();
        let run2_ms = runs_ms.get(2).copied();
        let hot_min_ms = if runs_ms.len() >= 2 {
            runs_ms[1..].iter().copied().reduce(f64::min)
        } else {
            cold_ms
        };
        let warm_median_ms = if runs_ms.len() >= 2 {
            median_f64(&runs_ms[1..])
        } else {
            cold_ms
        };
        let min_ms = runs_ms.iter().copied().reduce(f64::min);

        if let Some(ref e) = err_msg {
            println!(
                "{:<5} | {} | {} | {} | {:>10} | {:>6} | {:<6} | {}",
                qid,
                format_opt_ms(cold_ms),
                format_opt_ms(run1_ms),
                format_opt_ms(run2_ms),
                "-",
                row_count,
                "ERROR",
                truncate_utf8(e, 72)
            );
        } else {
            let hot_col =
                hot_min_ms.map_or_else(|| "         -".to_string(), |v| format!("{v:>10.2}"));
            println!(
                "{:<5} | {} | {} | {} | {} | {:>6} | {:<6} | {}",
                qid,
                format_opt_ms(cold_ms),
                format_opt_ms(run1_ms),
                format_opt_ms(run2_ms),
                hot_col,
                row_count,
                "OK",
                format_sample_row_short(&rows)
            );
        }

        records.push(QueryBenchRecord {
            query_num: num,
            id: qid,
            sql: sql.to_string(),
            runs_ms,
            cold_ms,
            hot_min_ms,
            warm_median_ms,
            min_ms,
            row_count,
            columns,
            rows,
            error: err_msg,
        });

        if let Some(ref out_path) = cli.out_json {
            let qch = db.stats()?.query_cache_hits;
            let bc = db.custom_tables().block_cache_stats();
            let report_ctx = ReportContext {
                cli,
                load: load_summary,
                disk: &disk,
                table_rows,
                segment_count,
                open_ms: Some(open_ms),
                effective_block_cache_mb,
                query_cache_hits: qch,
                block_cache_stats: Some(bc),
                queries: &records,
                completed: false,
            };
            write_json_report(out_path, &report_ctx)?;
        }
    }

    let query_cache_hits = db.stats()?.query_cache_hits;
    let bc_stats = db.custom_tables().block_cache_stats();

    let ok_count = records.iter().filter(|r| r.error.is_none()).count();
    let err_count = records.len() - ok_count;
    let cold_vals: Vec<f64> = records.iter().filter_map(|r| r.cold_ms).collect();
    let hot_vals: Vec<f64> = records.iter().filter_map(|r| r.hot_min_ms).collect();
    let cold_sum_ms: f64 = cold_vals.iter().sum();
    let hot_sum_ms: f64 = hot_vals.iter().sum();

    println!("{}", "-".repeat(104));
    println!("=== JSONBench Summary ===");
    println!(
        "  Queries Passed : {ok_count}/{} (errors: {err_count})",
        records.len()
    );
    println!(
        "  Cold Sum       : {:.2} ms ({:.3} s) | Geomean: {:.2} ms",
        cold_sum_ms,
        cold_sum_ms / 1_000.0,
        geomean_f64(&cold_vals).unwrap_or(0.0)
    );
    println!(
        "  Hot Min Sum    : {:.2} ms ({:.3} s) | Geomean: {:.2} ms",
        hot_sum_ms,
        hot_sum_ms / 1_000.0,
        geomean_f64(&hot_vals).unwrap_or(0.0)
    );
    if let Some(load) = load_summary {
        println!(
            "  Load Time      : {:.2} s ({} rows, {:.2}M rows/s)",
            load.load_secs,
            format_u64_commas(load.total_rows),
            (load.total_rows as f64 / load.load_secs.max(1e-6)) / 1_000_000.0
        );
    }
    println!(
        "  Storage Size   : {} total (ctseg={}, segments={})",
        format_bytes_human(disk.disk_bytes),
        format_bytes_human(disk.ctseg_bytes),
        segment_count
    );
    println!(
        "  Block Cache    : hits={} misses={} used={} entries={}",
        bc_stats.0,
        bc_stats.1,
        format_bytes_human(bc_stats.2 as u64),
        bc_stats.3
    );
    println!(
        "  Query Cache    : query_cache_hits={} ({})",
        query_cache_hits,
        if query_cache_hits == 0 {
            "verified == 0"
        } else {
            "FAILED: must be 0"
        }
    );

    if let Some(ref out_path) = cli.out_json {
        let report_ctx = ReportContext {
            cli,
            load: load_summary,
            disk: &disk,
            table_rows,
            segment_count,
            open_ms: Some(open_ms),
            effective_block_cache_mb,
            query_cache_hits,
            block_cache_stats: Some(bc_stats),
            queries: &records,
            completed: true,
        };
        write_json_report(out_path, &report_ctx)?;
        println!("  JSON Report    : {}", out_path.display());
    }

    if query_cache_hits != 0 {
        return Err(DbError::Storage(format!(
            "benchmark integrity failure: query_cache_hits={query_cache_hits} (must be 0)"
        )));
    }
    if err_count > 0 {
        return Err(DbError::QueryExec(format!(
            "JSONBench finished with {err_count}/{} failed queries",
            records.len()
        )));
    }
    Ok(())
}

fn run(args: &[String]) -> Result<()> {
    let Some(cli) = parse_cli(args)? else {
        return Ok(());
    };

    let load_summary = if cli.skip_load {
        None
    } else {
        Some(run_load_phase(&cli)?)
    };

    if cli.load_only {
        if let Some(ref out_path) = cli.out_json
            && let Some(ref load) = load_summary
        {
            let disk = measure_disk_breakdown(&cli.data_dir)?;
            let effective_block_cache_mb = cli.block_cache_mb.unwrap_or(
                if load.total_rows >= LARGE_TABLE_ROW_THRESHOLD {
                    DEFAULT_BLOCK_CACHE_LARGE_MB
                } else {
                    DEFAULT_BLOCK_CACHE_SMALL_MB
                },
            );
            let report_ctx = ReportContext {
                cli: &cli,
                load: Some(load),
                disk: &disk,
                table_rows: load.total_rows,
                segment_count: load.segments_ingested,
                open_ms: None,
                effective_block_cache_mb,
                query_cache_hits: 0,
                block_cache_stats: None,
                queries: &[],
                completed: true,
            };
            write_json_report(out_path, &report_ctx)?;
            println!("  JSON Report    : {}", out_path.display());
        }
        return Ok(());
    }

    run_query_phase(&cli, load_summary.as_ref())
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Err(e) = run(&args) {
        eprintln!("ERROR: {e}");
        std::process::exit(1);
    }
}
