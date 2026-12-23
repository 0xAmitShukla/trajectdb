//! Production-Accurate 1B Google Cloud Storage (`gs://`) & Local `ObjectStore` (`file://`)
//! SearchBench Loader & Cold/Hot Query Benchmark Harness.
//!
//! Zero external crates — built strictly on `std` + `trajectdb`.
//!
//! Subcommands:
//! 1. `build-seg`:
//!    Streams NDJSON rows (from file or stdin) into a temporary local `TrajectDb` with the exact
//!    upstream ClickHouse 15-column `otel_logs` DDL + `text_idx(Body)`, compacts + sorts by
//!    `(ServiceName, Timestamp)` into ONE immutable `.ctseg` + `.pgm` + `.c8.ctidx` with exact
//!    `seg_id == --seg-id`, uploads ONLY that segment's objects directly to `ObjectStore`
//!    (`GcsHttpObjectStore` for `gs://`, `LocalFsObjectStore` for `file://`), writes `--meta-out`
//!    JSON, and cleans up its temporary directory.
//! 2. `publish-manifest`:
//!    Reads all `*.meta.json` segment metadata files from `--meta-dir` sorted by `seg_id`,
//!    publishes `CustomTablesRemoteManifest` v1 (`clean_deduped = true`) + `custom_tables/_latest`
//!    so `TrajectDb::open` with `object_store_primary = true` mounts it natively with zero glue.
//! 3. `bench-gcs`:
//!    Wraps `GcsHttpObjectStore` / `LocalFsObjectStore` in an atomic `CountingObjectStore`
//!    (preserving 16-way parallel coalesced Range-GETs!), mounts read-only `TrajectDb` with
//!    `enable_query_cache = false` and `block_cache_bytes = 0` (metadata/Tier-0/header cached,
//!    data blocks NOT cached), runs `Q01..Q92` across `--rounds` & `--tries`, optionally verifies
//!    against `--oracle`, and writes structured JSON telemetry incrementally and on completion.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use arrow_array::{Array, MapArray, RecordBatch, StringArray, TimestampNanosecondArray, UInt8Array};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use trajectdb::codec::json::{self, JsonValue};
use trajectdb::error::{DbError, Result};
use trajectdb::storage::custom_tables::{
    CustomRow, CustomTablesRemoteManifest, RemoteCtsegEntry, RemoteCustomTableEntry,
    advance_remote_latest_hint,
};
use trajectdb::storage::gcs_store::{GcsHttpConfig, GcsHttpObjectStore, parse_gcs_uri};
use trajectdb::storage::object_store::{
    ByteRange, CoalescedGetStats, LocalFsObjectStore, ObjectStore,
};
use trajectdb::{DbConfig, TrajectDb};

/// Exact upstream ClickHouse 15-column `otel_logs` DDL + `text_idx(Body)`.
const OTEL_LOGS_DDL: &str = r#"
CREATE TABLE otel_logs
(
    `Timestamp`          DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    `TraceId`            String CODEC(ZSTD(1)),
    `SpanId`             String CODEC(ZSTD(1)),
    `TraceFlags`         UInt8,
    `SeverityText`       LowCardinality(String) CODEC(ZSTD(1)),
    `SeverityNumber`     UInt8,
    `ServiceName`        LowCardinality(String) CODEC(ZSTD(1)),
    `Body`               String CODEC(ZSTD(1)),
    `ResourceSchemaUrl`  LowCardinality(String) CODEC(ZSTD(1)),
    `ResourceAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ScopeSchemaUrl`     LowCardinality(String) CODEC(ZSTD(1)),
    `ScopeName`          String CODEC(ZSTD(1)),
    `ScopeVersion`       LowCardinality(String) CODEC(ZSTD(1)),
    `ScopeAttributes`    Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `LogAttributes`      Map(LowCardinality(String), String) CODEC(ZSTD(1)),

    INDEX text_idx(Body) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(Body), support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY (ServiceName, Timestamp)
"#;

const DEFAULT_TABLE_UUID: &str = "otel_logs_searchbench_1b";
static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(base: Option<&Path>, tag: &str) -> Result<Self> {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let root = base
            .map(Path::to_path_buf)
            .unwrap_or_else(std::env::temp_dir);
        let dir = root.join(format!(
            "tdb_sb1b_{tag}_{}_{nanos}_{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir)?;
        Ok(Self(dir))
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

// =============================================================================
// ObjectStore URI Resolution (`gs://bucket[/prefix]` & `file:///path`)
// =============================================================================

fn open_object_store(
    uri: &str,
    prefix_override: Option<&str>,
) -> Result<(Arc<dyn ObjectStore>, String, String)> {
    let trimmed = uri.trim();
    if trimmed.starts_with("gs://") {
        let parsed = parse_gcs_uri(trimmed)?;
        let gcs = GcsHttpObjectStore::new(GcsHttpConfig::new(parsed.bucket.clone()))?;
        let prefix = merge_prefixes(parsed.prefix.as_deref(), prefix_override);
        let backend_label = format!("gcs(gs://{})", parsed.bucket);
        Ok((Arc::new(gcs), prefix, backend_label))
    } else if let Some(rest) = trimmed.strip_prefix("file://") {
        let path_str = if rest.is_empty() { "." } else { rest };
        let local = LocalFsObjectStore::new(Path::new(path_str))?;
        let prefix = merge_prefixes(None, prefix_override);
        let backend_label = format!("local_fs(file://{path_str})");
        Ok((Arc::new(local), prefix, backend_label))
    } else {
        let local = LocalFsObjectStore::new(Path::new(trimmed))?;
        let prefix = merge_prefixes(None, prefix_override);
        let backend_label = format!("local_fs({trimmed})");
        Ok((Arc::new(local), prefix, backend_label))
    }
}

fn merge_prefixes(uri_prefix: Option<&str>, extra: Option<&str>) -> String {
    let a = uri_prefix.unwrap_or("").trim_matches('/');
    let b = extra.unwrap_or("").trim_matches('/');
    match (a.is_empty(), b.is_empty()) {
        (true, true) => String::new(),
        (false, true) => a.to_string(),
        (true, false) => b.to_string(),
        (false, false) => format!("{a}/{b}"),
    }
}

fn join_prefix(prefix: &str, rel: &str) -> String {
    let clean = prefix.trim_matches('/');
    if clean.is_empty() {
        rel.to_string()
    } else {
        format!("{clean}/{rel}")
    }
}

// =============================================================================
// Atomic CountingObjectStore (Preserves 16-Way Parallel Coalesced Range-GETs!)
// =============================================================================

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct IoSnapshot {
    ctseg_gets: u64,
    ctseg_bytes: u64,
    ctidx_gets: u64,
    ctidx_bytes: u64,
    other_gets: u64,
    other_bytes: u64,
}

impl IoSnapshot {
    fn total_gets(&self) -> u64 {
        self.ctseg_gets + self.ctidx_gets + self.other_gets
    }

    fn total_bytes(&self) -> u64 {
        self.ctseg_bytes + self.ctidx_bytes + self.other_bytes
    }

    fn add(&mut self, rhs: IoSnapshot) {
        self.ctseg_gets += rhs.ctseg_gets;
        self.ctseg_bytes += rhs.ctseg_bytes;
        self.ctidx_gets += rhs.ctidx_gets;
        self.ctidx_bytes += rhs.ctidx_bytes;
        self.other_gets += rhs.other_gets;
        self.other_bytes += rhs.other_bytes;
    }

    fn to_json(self) -> JsonValue {
        let mut m = BTreeMap::new();
        m.insert("ctseg_gets".into(), JsonValue::Int(self.ctseg_gets as i64));
        m.insert("ctseg_bytes".into(), JsonValue::Int(self.ctseg_bytes as i64));
        m.insert("ctidx_gets".into(), JsonValue::Int(self.ctidx_gets as i64));
        m.insert("ctidx_bytes".into(), JsonValue::Int(self.ctidx_bytes as i64));
        m.insert("other_gets".into(), JsonValue::Int(self.other_gets as i64));
        m.insert("other_bytes".into(), JsonValue::Int(self.other_bytes as i64));
        m.insert("total_gets".into(), JsonValue::Int(self.total_gets() as i64));
        m.insert(
            "total_bytes".into(),
            JsonValue::Int(self.total_bytes() as i64),
        );
        m.insert(
            "ctseg_mib".into(),
            JsonValue::Float(round4(self.ctseg_bytes as f64 / (1024.0 * 1024.0))),
        );
        m.insert(
            "ctidx_mib".into(),
            JsonValue::Float(round4(self.ctidx_bytes as f64 / (1024.0 * 1024.0))),
        );
        m.insert(
            "total_mib".into(),
            JsonValue::Float(round4(self.total_bytes() as f64 / (1024.0 * 1024.0))),
        );
        JsonValue::Object(m)
    }
}

struct CountingObjectStore {
    inner: Arc<dyn ObjectStore>,
    ctseg_gets: AtomicU64,
    ctseg_bytes: AtomicU64,
    ctidx_gets: AtomicU64,
    ctidx_bytes: AtomicU64,
    other_gets: AtomicU64,
    other_bytes: AtomicU64,
}

impl CountingObjectStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            ctseg_gets: AtomicU64::new(0),
            ctseg_bytes: AtomicU64::new(0),
            ctidx_gets: AtomicU64::new(0),
            ctidx_bytes: AtomicU64::new(0),
            other_gets: AtomicU64::new(0),
            other_bytes: AtomicU64::new(0),
        }
    }

    fn reset(&self) {
        self.ctseg_gets.store(0, Ordering::SeqCst);
        self.ctseg_bytes.store(0, Ordering::SeqCst);
        self.ctidx_gets.store(0, Ordering::SeqCst);
        self.ctidx_bytes.store(0, Ordering::SeqCst);
        self.other_gets.store(0, Ordering::SeqCst);
        self.other_bytes.store(0, Ordering::SeqCst);
    }

    fn snapshot(&self) -> IoSnapshot {
        IoSnapshot {
            ctseg_gets: self.ctseg_gets.load(Ordering::SeqCst),
            ctseg_bytes: self.ctseg_bytes.load(Ordering::SeqCst),
            ctidx_gets: self.ctidx_gets.load(Ordering::SeqCst),
            ctidx_bytes: self.ctidx_bytes.load(Ordering::SeqCst),
            other_gets: self.other_gets.load(Ordering::SeqCst),
            other_bytes: self.other_bytes.load(Ordering::SeqCst),
        }
    }

    fn record_reads(&self, key: &str, gets: u64, bytes: u64) {
        if key.ends_with(".ctseg") {
            self.ctseg_gets.fetch_add(gets, Ordering::Relaxed);
            self.ctseg_bytes.fetch_add(bytes, Ordering::Relaxed);
        } else if key.ends_with(".ctidx") {
            self.ctidx_gets.fetch_add(gets, Ordering::Relaxed);
            self.ctidx_bytes.fetch_add(bytes, Ordering::Relaxed);
        } else {
            self.other_gets.fetch_add(gets, Ordering::Relaxed);
            self.other_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }
}

impl ObjectStore for CountingObjectStore {
    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        self.inner.put(key, data)
    }

    fn put_if_none_match(&self, key: &str, data: &[u8]) -> Result<bool> {
        self.inner.put_if_none_match(key, data)
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        let out = self.inner.get(key)?;
        self.record_reads(key, 1, out.len() as u64);
        Ok(out)
    }

    fn get_bounded(&self, key: &str, max_bytes: u64) -> Result<Vec<u8>> {
        let out = self.inner.get_bounded(key, max_bytes)?;
        self.record_reads(key, 1, out.len() as u64);
        Ok(out)
    }

    fn head_size(&self, key: &str) -> Result<Option<u64>> {
        self.inner.head_size(key)
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Vec<u8>> {
        let out = self.inner.get_range(key, start, end_inclusive)?;
        self.record_reads(key, 1, out.len() as u64);
        Ok(out)
    }

    fn get_ranges_coalesced_with_stats(
        &self,
        key: &str,
        ranges: &[ByteRange],
        max_gap_bytes: u64,
        max_merged_bytes: u64,
    ) -> Result<(Vec<Vec<u8>>, CoalescedGetStats)> {
        let (chunks, stats) = self.inner.get_ranges_coalesced_with_stats(
            key,
            ranges,
            max_gap_bytes,
            max_merged_bytes,
        )?;
        self.record_reads(key, stats.coalesced_get_calls as u64, stats.fetched_bytes);
        Ok((chunks, stats))
    }

    fn exists(&self, key: &str) -> Result<bool> {
        self.inner.exists(key)
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix)
    }
}

// =============================================================================
// Subcommand 1: `build-seg`
// =============================================================================

fn parse_ndjson_chunk_parallel(lines: &[String]) -> Result<Vec<CustomRow>> {
    let n = lines.len();
    if n == 0 {
        return Ok(Vec::new());
    }
    let workers = std::thread::available_parallelism()
        .map(|p| p.get())
        .unwrap_or(2)
        .min(4)
        .min(n.div_ceil(1_024).max(1));
    if workers <= 1 {
        let mut out = Vec::with_capacity(n);
        for (idx, line) in lines.iter().enumerate() {
            let v = json::parse(line).map_err(|e| {
                DbError::InvalidArgument(format!("NDJSON parse error at chunk line {idx}: {e}"))
            })?;
            match v {
                JsonValue::Object(map) => out.push(map),
                _ => {
                    return Err(DbError::InvalidArgument(format!(
                        "NDJSON line {idx} is not a JSON object"
                    )));
                }
            }
        }
        return Ok(out);
    }

    let chunk_sz = n.div_ceil(workers);
    let slices: Vec<&[String]> = lines.chunks(chunk_sz).collect();
    let results: Vec<Result<Vec<CustomRow>>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(slices.len());
        for (ci, slice) in slices.into_iter().enumerate() {
            handles.push(s.spawn(move || {
                let mut part = Vec::with_capacity(slice.len());
                for (li, line) in slice.iter().enumerate() {
                    let v = json::parse(line).map_err(|e| {
                        DbError::InvalidArgument(format!(
                            "NDJSON parse error at chunk slice {ci} line {li}: {e}"
                        ))
                    })?;
                    match v {
                        JsonValue::Object(map) => part.push(map),
                        _ => {
                            return Err(DbError::InvalidArgument(format!(
                                "NDJSON slice {ci} line {li} is not a JSON object"
                            )));
                        }
                    }
                }
                Ok(part)
            }));
        }
        handles
            .into_iter()
            .map(|h| {
                h.join().map_err(|_| {
                    DbError::Storage("NDJSON parallel parser thread panicked".into())
                })?
            })
            .collect()
    });
    let mut out = Vec::with_capacity(n);
    for r in results {
        out.extend(r?);
    }
    Ok(out)
}

fn format_epoch_ns_utc(ns: i64, sec_cache: &mut HashMap<i64, String>) -> String {
    let sec = ns.div_euclid(1_000_000_000);
    let rem = ns.rem_euclid(1_000_000_000);
    let sec_str = if let Some(s) = sec_cache.get(&sec) {
        s.as_str()
    } else {
        if sec_cache.len() > 4096 {
            sec_cache.clear();
        }
        let days = sec.div_euclid(86_400);
        let sod = sec.rem_euclid(86_400);
        let hh = sod / 3_600;
        let mm = (sod % 3_600) / 60;
        let ss = sod % 60;
        let z = days + 719_468;
        let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
        let doe = (z - era * 146_097) as u64;
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
        let y0 = (yoe as i64) + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let dd = doy - (153 * mp + 2) / 5 + 1;
        let mo = if mp < 10 { mp + 3 } else { mp - 9 };
        let yy = y0 + if mo <= 2 { 1 } else { 0 };
        let formatted = format!("{yy:04}-{mo:02}-{dd:02} {hh:02}:{mm:02}:{ss:02}");
        sec_cache.entry(sec).or_insert(formatted).as_str()
    };
    format!("{sec_str}.{rem:09}")
}

fn arrow_batch_to_otel_rows(batch: &RecordBatch) -> Result<Vec<CustomRow>> {
    let n = batch.num_rows();
    if n == 0 {
        return Ok(Vec::new());
    }
    let get_str = |name: &str| -> Result<&StringArray> {
        let col = batch
            .column_by_name(name)
            .ok_or_else(|| DbError::InvalidArgument(format!("parquet missing column '{name}'")))?;
        col.as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DbError::InvalidArgument(format!("column '{name}' is not Utf8")))
    };
    let get_u8 = |name: &str| -> Result<&UInt8Array> {
        let col = batch
            .column_by_name(name)
            .ok_or_else(|| DbError::InvalidArgument(format!("parquet missing column '{name}'")))?;
        col.as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| DbError::InvalidArgument(format!("column '{name}' is not UInt8")))
    };
    let get_map = |name: &str| -> Result<(&MapArray, &StringArray, &StringArray)> {
        let col = batch
            .column_by_name(name)
            .ok_or_else(|| DbError::InvalidArgument(format!("parquet missing column '{name}'")))?;
        let ma = col
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or_else(|| DbError::InvalidArgument(format!("column '{name}' is not Map")))?;
        let entries = ma.entries();
        let ks = entries
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DbError::InvalidArgument(format!("map '{name}' keys not Utf8")))?;
        let vs = entries
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DbError::InvalidArgument(format!("map '{name}' values not Utf8")))?;
        Ok((ma, ks, vs))
    };

    let ts_arr = batch
        .column_by_name("Timestamp")
        .ok_or_else(|| DbError::InvalidArgument("parquet missing column 'Timestamp'".into()))?
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .ok_or_else(|| {
            DbError::InvalidArgument("column 'Timestamp' is not TimestampNanosecond".into())
        })?;
    let trace_id = get_str("TraceId")?;
    let span_id = get_str("SpanId")?;
    let trace_flags = get_u8("TraceFlags")?;
    let sev_text = get_str("SeverityText")?;
    let sev_num = get_u8("SeverityNumber")?;
    let svc_name = get_str("ServiceName")?;
    let body = get_str("Body")?;
    let res_url = get_str("ResourceSchemaUrl")?;
    let (res_map, res_k, res_v) = get_map("ResourceAttributes")?;
    let scope_url = get_str("ScopeSchemaUrl")?;
    let scope_name = get_str("ScopeName")?;
    let scope_ver = get_str("ScopeVersion")?;
    let (scope_map, scope_k, scope_v) = get_map("ScopeAttributes")?;
    let (log_map, log_k, log_v) = get_map("LogAttributes")?;

    let read_map_row = |ma: &MapArray, ks: &StringArray, vs: &StringArray, row: usize| -> JsonValue {
        let mut obj = BTreeMap::new();
        if !ma.is_null(row) {
            let offs = ma.value_offsets();
            let s = offs[row] as usize;
            let e = offs[row + 1] as usize;
            for j in s..e {
                let k = if ks.is_null(j) { "" } else { ks.value(j) };
                let v = if vs.is_null(j) { "" } else { vs.value(j) };
                obj.insert(k.to_string(), JsonValue::String(v.to_string()));
            }
        }
        JsonValue::Object(obj)
    };
    let str_val = |arr: &StringArray, row: usize| -> JsonValue {
        if arr.is_null(row) {
            JsonValue::String(String::new())
        } else {
            JsonValue::String(arr.value(row).to_string())
        }
    };

    let mut sec_cache: HashMap<i64, String> = HashMap::with_capacity(256);
    let mut rows = Vec::with_capacity(n);
    for i in 0..n {
        let mut row: CustomRow = BTreeMap::new();
        row.insert(
            "Timestamp".into(),
            JsonValue::String(format_epoch_ns_utc(ts_arr.value(i), &mut sec_cache)),
        );
        row.insert("TraceId".into(), str_val(trace_id, i));
        row.insert("SpanId".into(), str_val(span_id, i));
        row.insert(
            "TraceFlags".into(),
            JsonValue::Int(if trace_flags.is_null(i) {
                0
            } else {
                trace_flags.value(i) as i64
            }),
        );
        row.insert("SeverityText".into(), str_val(sev_text, i));
        row.insert(
            "SeverityNumber".into(),
            JsonValue::Int(if sev_num.is_null(i) {
                0
            } else {
                sev_num.value(i) as i64
            }),
        );
        row.insert("ServiceName".into(), str_val(svc_name, i));
        row.insert("Body".into(), str_val(body, i));
        row.insert("ResourceSchemaUrl".into(), str_val(res_url, i));
        row.insert(
            "ResourceAttributes".into(),
            read_map_row(res_map, res_k, res_v, i),
        );
        row.insert("ScopeSchemaUrl".into(), str_val(scope_url, i));
        row.insert("ScopeName".into(), str_val(scope_name, i));
        row.insert("ScopeVersion".into(), str_val(scope_ver, i));
        row.insert(
            "ScopeAttributes".into(),
            read_map_row(scope_map, scope_k, scope_v, i),
        );
        row.insert("LogAttributes".into(), read_map_row(log_map, log_k, log_v, i));
        rows.push(row);
    }
    Ok(rows)
}

fn cmd_build_seg(args: &[String]) -> Result<()> {
    let mut seg_id: Option<u64> = None;
    let mut table = "otel_logs".to_string();
    let mut ndjson: Option<String> = None;
    let mut parquet_path: Option<PathBuf> = None;
    let mut rg_start: Option<usize> = None;
    let mut rg_end: Option<usize> = None;
    let mut object_store_uri: Option<String> = None;
    let mut meta_out: Option<PathBuf> = None;
    let mut table_uuid = DEFAULT_TABLE_UUID.to_string();
    let mut prefix_override: Option<String> = None;
    let mut chunk_rows: usize = 100_000;
    let mut tmp_dir: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--seg-id" => {
                i += 1;
                seg_id = Some(
                    args.get(i)
                        .ok_or_else(|| DbError::InvalidArgument("--seg-id requires a value".into()))?
                        .parse::<u64>()
                        .map_err(|e| DbError::InvalidArgument(format!("invalid --seg-id: {e}")))?,
                );
            }
            "--table" => {
                i += 1;
                table = args
                    .get(i)
                    .ok_or_else(|| DbError::InvalidArgument("--table requires a value".into()))?
                    .clone();
            }
            "--ndjson" => {
                i += 1;
                ndjson = Some(
                    args.get(i)
                        .ok_or_else(|| DbError::InvalidArgument("--ndjson requires a value".into()))?
                        .clone(),
                );
            }
            "--parquet" => {
                i += 1;
                parquet_path = Some(PathBuf::from(args.get(i).ok_or_else(|| {
                    DbError::InvalidArgument("--parquet requires a value".into())
                })?));
            }
            "--rg-start" => {
                i += 1;
                rg_start = Some(
                    args.get(i)
                        .ok_or_else(|| {
                            DbError::InvalidArgument("--rg-start requires a value".into())
                        })?
                        .parse::<usize>()
                        .map_err(|e| {
                            DbError::InvalidArgument(format!("invalid --rg-start: {e}"))
                        })?,
                );
            }
            "--rg-end" => {
                i += 1;
                rg_end = Some(
                    args.get(i)
                        .ok_or_else(|| DbError::InvalidArgument("--rg-end requires a value".into()))?
                        .parse::<usize>()
                        .map_err(|e| DbError::InvalidArgument(format!("invalid --rg-end: {e}")))?,
                );
            }
            "--object-store" => {
                i += 1;
                object_store_uri = Some(
                    args.get(i)
                        .ok_or_else(|| {
                            DbError::InvalidArgument("--object-store requires a value".into())
                        })?
                        .clone(),
                );
            }
            "--meta-out" => {
                i += 1;
                meta_out = Some(PathBuf::from(args.get(i).ok_or_else(|| {
                    DbError::InvalidArgument("--meta-out requires a value".into())
                })?));
            }
            "--table-uuid" => {
                i += 1;
                table_uuid = args
                    .get(i)
                    .ok_or_else(|| DbError::InvalidArgument("--table-uuid requires a value".into()))?
                    .clone();
            }
            "--prefix" => {
                i += 1;
                prefix_override = Some(
                    args.get(i)
                        .ok_or_else(|| DbError::InvalidArgument("--prefix requires a value".into()))?
                        .clone(),
                );
            }
            "--chunk-rows" => {
                i += 1;
                chunk_rows = args
                    .get(i)
                    .ok_or_else(|| DbError::InvalidArgument("--chunk-rows requires a value".into()))?
                    .parse::<usize>()
                    .map_err(|e| DbError::InvalidArgument(format!("invalid --chunk-rows: {e}")))?
                    .max(1_000);
            }
            "--tmp-dir" => {
                i += 1;
                tmp_dir = Some(PathBuf::from(args.get(i).ok_or_else(|| {
                    DbError::InvalidArgument("--tmp-dir requires a value".into())
                })?));
            }
            other => {
                return Err(DbError::InvalidArgument(format!(
                    "unknown build-seg flag '{other}'"
                )));
            }
        }
        i += 1;
    }

    let seg_id = seg_id
        .ok_or_else(|| DbError::InvalidArgument("build-seg requires --seg-id <u64>".into()))?;
    if seg_id == 0 {
        return Err(DbError::InvalidArgument(
            "build-seg --seg-id must be >= 1".into(),
        ));
    }
    if ndjson.is_none() && parquet_path.is_none() {
        return Err(DbError::InvalidArgument(
            "build-seg requires either --parquet <path> or --ndjson <path-or-stdin>".into(),
        ));
    }
    let object_store_uri = object_store_uri.ok_or_else(|| {
        DbError::InvalidArgument("build-seg requires --object-store <gs://...|file://...>".into())
    })?;
    let meta_out = meta_out.ok_or_else(|| {
        DbError::InvalidArgument("build-seg requires --meta-out <path>".into())
    })?;

    let t_total = Instant::now();
    let (store, prefix, backend_label) =
        open_object_store(&object_store_uri, prefix_override.as_deref())?;
    let tmp = TempDirGuard::new(tmp_dir.as_deref(), &format!("seg{seg_id}"))?;

    let mut cfg = DbConfig::new(tmp.path());
    cfg.enable_query_cache = false;
    let db = TrajectDb::open(cfg)?;

    let ddl = if table == "otel_logs" {
        OTEL_LOGS_DDL.to_string()
    } else {
        OTEL_LOGS_DDL.replacen("CREATE TABLE otel_logs", &format!("CREATE TABLE {table}"), 1)
    };
    db.query(&ddl)?;

    // Use a high temporary seg_id range during chunked ingest so the final compacted segment
    // cleanly receives exact `seg_id` with zero collision, and defer `.ctidx` building until
    // the final single compacted & sorted `.ctseg`!
    let temp_start_seg_id = 10_000_000u64.saturating_add(seg_id.saturating_mul(100_000));
    db.custom_tables().set_memtable_max_rows(chunk_rows);
    let stashed_indexes = db.custom_tables().set_table_build_config(
        &table,
        &table_uuid,
        temp_start_seg_id,
        true,
    )?;

    let t_ingest = Instant::now();
    let mut total_rows: u64 = 0;

    if let Some(ref pq_path) = parquet_path {
        let pq_file = File::open(pq_path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(pq_file)
            .map_err(|e| DbError::Storage(format!("open parquet '{}': {e}", pq_path.display())))?;
        let num_rgs = builder.metadata().num_row_groups();
        let lo = rg_start.unwrap_or(0);
        let hi = rg_end.unwrap_or(num_rgs).min(num_rgs);
        if lo >= hi {
            return Err(DbError::InvalidArgument(format!(
                "invalid row-group range {lo}..{hi} for parquet with {num_rgs} row groups"
            )));
        }
        const OTEL_COLS: &[&str] = &[
            "Timestamp",
            "TraceId",
            "SpanId",
            "TraceFlags",
            "SeverityText",
            "SeverityNumber",
            "ServiceName",
            "Body",
            "ResourceSchemaUrl",
            "ResourceAttributes",
            "ScopeSchemaUrl",
            "ScopeName",
            "ScopeVersion",
            "ScopeAttributes",
            "LogAttributes",
        ];
        let arrow_schema = builder.schema();
        let mut root_indices: Vec<usize> = Vec::with_capacity(OTEL_COLS.len());
        for &col_name in OTEL_COLS {
            let idx = arrow_schema.index_of(col_name).map_err(|e| {
                DbError::InvalidArgument(format!("parquet missing '{col_name}': {e}"))
            })?;
            root_indices.push(idx);
        }
        let mask = ProjectionMask::roots(builder.parquet_schema(), root_indices);
        let reader = builder
            .with_projection(mask)
            .with_row_groups((lo..hi).collect())
            .with_batch_size(chunk_rows.min(65_536))
            .build()
            .map_err(|e| DbError::Storage(format!("build parquet reader: {e}")))?;

        for batch_res in reader {
            let batch = batch_res.map_err(|e| DbError::Storage(format!("read parquet batch: {e}")))?;
            if batch.num_rows() == 0 {
                continue;
            }
            let rows = arrow_batch_to_otel_rows(&batch)?;
            let n = db.custom_tables().insert_rows_bulk_no_wal(&table, rows)? as u64;
            db.custom_tables().flush_table(&table)?;
            total_rows += n;
        }
    } else {
        let ndjson = ndjson.as_deref().unwrap();
        let mut reader: Box<dyn BufRead> = if ndjson == "-" || ndjson.eq_ignore_ascii_case("stdin")
        {
            Box::new(BufReader::with_capacity(4 * 1024 * 1024, io::stdin()))
        } else {
            let f = File::open(ndjson)?;
            Box::new(BufReader::with_capacity(4 * 1024 * 1024, f))
        };

        let mut line_buf = String::with_capacity(4096);
        let mut chunk_lines: Vec<String> = Vec::with_capacity(chunk_rows);

        loop {
            line_buf.clear();
            let nbytes = reader.read_line(&mut line_buf)?;
            if nbytes == 0 {
                break;
            }
            let trimmed = line_buf.trim();
            if trimmed.is_empty() {
                continue;
            }
            chunk_lines.push(trimmed.to_string());
            if chunk_lines.len() >= chunk_rows {
                let rows = parse_ndjson_chunk_parallel(&chunk_lines)?;
                let n = db.custom_tables().insert_rows_bulk_no_wal(&table, rows)? as u64;
                db.custom_tables().flush_table(&table)?;
                total_rows += n;
                chunk_lines.clear();
            }
        }
        if !chunk_lines.is_empty() {
            let rows = parse_ndjson_chunk_parallel(&chunk_lines)?;
            let n = db.custom_tables().insert_rows_bulk_no_wal(&table, rows)? as u64;
            db.custom_tables().flush_table(&table)?;
            total_rows += n;
            chunk_lines.clear();
        }
        drop(reader);
    }

    if total_rows == 0 {
        return Err(DbError::InvalidArgument(format!(
            "build-seg --seg-id {seg_id}: 0 rows read"
        )));
    }
    let ingest_secs = t_ingest.elapsed().as_secs_f64();

    let t_compact = Instant::now();
    let published = db.custom_tables().compact_and_publish_single_segment(
        &table,
        seg_id,
        stashed_indexes,
        store.as_ref(),
        &prefix,
    )?;
    let compact_pub_secs = t_compact.elapsed().as_secs_f64();

    // Write atomic meta JSON (temp file + rename) containing all RemoteCtsegEntry fields
    // plus `ctidx_bytes`, `min_ts`, `max_ts`, `table`, `table_uuid`.
    let mut meta_obj = match published.entry.to_json() {
        JsonValue::Object(m) => m,
        _ => BTreeMap::new(),
    };
    meta_obj.insert(
        "ctidx_bytes".into(),
        JsonValue::Int(published.ctidx_bytes as i64),
    );
    if let Some(min_ts) = published.min_ts {
        meta_obj.insert("min_ts".into(), JsonValue::Int(min_ts));
    }
    if let Some(max_ts) = published.max_ts {
        meta_obj.insert("max_ts".into(), JsonValue::Int(max_ts));
    }
    meta_obj.insert("table".into(), JsonValue::String(table.clone()));
    meta_obj.insert("table_uuid".into(), JsonValue::String(table_uuid.clone()));

    if let Some(parent) = meta_out.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let tmp_meta = meta_out.with_extension(format!("meta.tmp.{}", std::process::id()));
    let meta_json = JsonValue::Object(meta_obj).to_canonical_string();
    fs::write(&tmp_meta, meta_json.as_bytes())?;
    fs::rename(&tmp_meta, &meta_out)?;

    drop(db);
    drop(tmp);

    println!(
        "[build-seg {:04}] rows={} ctseg={:.2} MiB ctidx={:.2} MiB ingest={:.1}s compact+upload={:.1}s total={:.1}s backend={} key={}",
        seg_id,
        published.entry.row_count,
        published.entry.file_len as f64 / (1024.0 * 1024.0),
        published.ctidx_bytes as f64 / (1024.0 * 1024.0),
        ingest_secs,
        compact_pub_secs,
        t_total.elapsed().as_secs_f64(),
        backend_label,
        published.entry.object_key,
    );
    Ok(())
}

// =============================================================================
// Subcommand 2: `publish-manifest`
// =============================================================================

fn cmd_publish_manifest(args: &[String]) -> Result<()> {
    let mut meta_dir: Option<PathBuf> = None;
    let mut table_uuid: Option<String> = None;
    let mut object_store_uri: Option<String> = None;
    let mut table = "otel_logs".to_string();
    let mut prefix_override: Option<String> = None;
    let mut epoch: u64 = 1;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--meta-dir" => {
                i += 1;
                meta_dir = Some(PathBuf::from(args.get(i).ok_or_else(|| {
                    DbError::InvalidArgument("--meta-dir requires a value".into())
                })?));
            }
            "--table-uuid" => {
                i += 1;
                table_uuid = Some(
                    args.get(i)
                        .ok_or_else(|| DbError::InvalidArgument("--table-uuid requires a value".into()))?
                        .clone(),
                );
            }
            "--object-store" => {
                i += 1;
                object_store_uri = Some(
                    args.get(i)
                        .ok_or_else(|| {
                            DbError::InvalidArgument("--object-store requires a value".into())
                        })?
                        .clone(),
                );
            }
            "--table" => {
                i += 1;
                table = args
                    .get(i)
                    .ok_or_else(|| DbError::InvalidArgument("--table requires a value".into()))?
                    .clone();
            }
            "--prefix" => {
                i += 1;
                prefix_override = Some(
                    args.get(i)
                        .ok_or_else(|| DbError::InvalidArgument("--prefix requires a value".into()))?
                        .clone(),
                );
            }
            "--epoch" => {
                i += 1;
                epoch = args
                    .get(i)
                    .ok_or_else(|| DbError::InvalidArgument("--epoch requires a value".into()))?
                    .parse::<u64>()
                    .map_err(|e| DbError::InvalidArgument(format!("invalid --epoch: {e}")))?
                    .max(1);
            }
            other => {
                return Err(DbError::InvalidArgument(format!(
                    "unknown publish-manifest flag '{other}'"
                )));
            }
        }
        i += 1;
    }

    let meta_dir = meta_dir.ok_or_else(|| {
        DbError::InvalidArgument("publish-manifest requires --meta-dir <dir>".into())
    })?;
    let table_uuid = table_uuid.ok_or_else(|| {
        DbError::InvalidArgument("publish-manifest requires --table-uuid <uuid>".into())
    })?;
    let object_store_uri = object_store_uri.ok_or_else(|| {
        DbError::InvalidArgument(
            "publish-manifest requires --object-store <gs://...|file://...>".into(),
        )
    })?;

    let (store, prefix, backend_label) =
        open_object_store(&object_store_uri, prefix_override.as_deref())?;

    let mut meta_paths: Vec<PathBuf> = Vec::new();
    for ent in fs::read_dir(&meta_dir)? {
        let ent = ent?;
        let p = ent.path();
        if p.is_file()
            && p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".meta.json"))
        {
            meta_paths.push(p);
        }
    }
    meta_paths.sort();
    if meta_paths.is_empty() {
        return Err(DbError::InvalidArgument(format!(
            "no *.meta.json files found in '{}'",
            meta_dir.display()
        )));
    }

    let mut segments: Vec<RemoteCtsegEntry> = Vec::with_capacity(meta_paths.len());
    let mut total_rows: u64 = 0;
    let mut total_ctseg_bytes: u64 = 0;
    let mut total_ctidx_bytes: u64 = 0;
    let mut seen_seg_ids: HashSet<u64> = HashSet::with_capacity(meta_paths.len());

    for path in &meta_paths {
        let raw = fs::read_to_string(path)?;
        let v = json::parse(&raw)?;
        let entry = RemoteCtsegEntry::from_json(&v)?;
        if !seen_seg_ids.insert(entry.seg_id) {
            return Err(DbError::InvalidArgument(format!(
                "duplicate seg_id {} in '{}'",
                entry.seg_id,
                path.display()
            )));
        }
        let ctidx_b = v.get("ctidx_bytes").and_then(|x| x.as_u64()).unwrap_or(0);
        total_rows = total_rows.saturating_add(entry.row_count);
        total_ctseg_bytes = total_ctseg_bytes.saturating_add(entry.file_len);
        total_ctidx_bytes = total_ctidx_bytes.saturating_add(ctidx_b);
        segments.push(entry);
    }
    segments.sort_unstable_by_key(|s| s.seg_id);
    let max_seg_id = segments.last().map(|s| s.seg_id).unwrap_or(0);

    // Build exact SearchBench `otel_logs` schema via `TrajectDb::query(OTEL_LOGS_DDL)` so
    // every column type, codec, col_id, and text index matches native TrajectDB 100%.
    let tmp = TempDirGuard::new(None, "pub_schema")?;
    let mut cfg = DbConfig::new(tmp.path());
    cfg.enable_query_cache = false;
    let db = TrajectDb::open(cfg)?;
    let ddl = if table == "otel_logs" {
        OTEL_LOGS_DDL.to_string()
    } else {
        OTEL_LOGS_DDL.replacen("CREATE TABLE otel_logs", &format!("CREATE TABLE {table}"), 1)
    };
    db.query(&ddl)?;
    let mut schema = db.custom_tables().describe_table(&table)?;
    schema.table_uuid = table_uuid;
    schema.ensure_col_ids();
    drop(db);
    drop(tmp);

    let manifest = CustomTablesRemoteManifest {
        version: CustomTablesRemoteManifest::CURRENT_VERSION,
        epoch,
        tables: vec![RemoteCustomTableEntry {
            schema,
            next_seg_id: max_seg_id.saturating_add(1).max(1),
            next_seq: total_rows.saturating_add(1).max(1),
            flushed_through_seq: total_rows.saturating_add(1).max(1),
            clean_deduped: true,
            segments,
        }],
    };
    let plain_bytes = manifest.to_json_bytes();
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
        ^ (std::process::id() as u64).rotate_left(17);
    let manifest_key = join_prefix(
        &prefix,
        &format!("custom_tables/manifest_e{epoch:016}_{nonce:016x}.json"),
    );
    store.put(&manifest_key, &plain_bytes)?;
    advance_remote_latest_hint(&store, &prefix, epoch, &manifest_key)?;

    let combined_bytes = total_ctseg_bytes.saturating_add(total_ctidx_bytes);
    let gib = 1024.0 * 1024.0 * 1024.0;
    let mib = 1024.0 * 1024.0;
    let b_per_row = if total_rows > 0 {
        combined_bytes as f64 / total_rows as f64
    } else {
        0.0
    };
    println!("=== PUBLISHED REMOTE CUSTOM TABLES MANIFEST ===");
    println!("  backend       : {backend_label}");
    println!("  manifest_key  : {manifest_key}");
    println!("  latest_key    : {}", join_prefix(&prefix, "custom_tables/_latest"));
    println!("  epoch         : {epoch}");
    println!("  segments      : {}", manifest.tables[0].segments.len());
    println!("  total_rows    : {total_rows}");
    println!(
        "  total_ctseg   : {:.3} GiB ({:.2} MiB, {} B)",
        total_ctseg_bytes as f64 / gib,
        total_ctseg_bytes as f64 / mib,
        total_ctseg_bytes
    );
    println!(
        "  total_ctidx   : {:.3} GiB ({:.2} MiB, {} B)",
        total_ctidx_bytes as f64 / gib,
        total_ctidx_bytes as f64 / mib,
        total_ctidx_bytes
    );
    println!(
        "  combined      : {:.3} GiB ({:.2} MiB, {:.2} B/row)",
        combined_bytes as f64 / gib,
        combined_bytes as f64 / mib,
        b_per_row
    );
    Ok(())
}

// =============================================================================
// Subcommand 3: `bench-gcs`
// =============================================================================

#[derive(Debug, Clone)]
struct QuerySpec {
    id: String,
    task: String,
    filter: String,
    sql: String,
}

fn parse_queries_sql(path: &Path) -> Result<Vec<QuerySpec>> {
    let raw = fs::read_to_string(path)?;
    let mut out = Vec::new();
    let mut cur: Option<(String, String, String)> = None;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("--") {
            let rest = rest.trim();
            if rest.starts_with('Q')
                && let Some(first_tok) = rest.split_whitespace().next()
                && first_tok[1..].bytes().all(|b| b.is_ascii_digit())
                && first_tok.len() >= 2
            {
                let qid = first_tok.to_ascii_uppercase();
                let mut task = String::new();
                let mut filter = String::new();
                for tok in rest.split_whitespace().skip(1) {
                    if let Some(v) = tok.strip_prefix("task=") {
                        task = v.to_string();
                    } else if let Some(v) = tok.strip_prefix("filter=") {
                        filter = v.to_string();
                    }
                }
                cur = Some((qid, task, filter));
            }
            continue;
        }
        if let Some((id, task, filter)) = cur.take() {
            let sql = trimmed.trim_end_matches(';').to_string();
            out.push(QuerySpec {
                id,
                task,
                filter,
                sql,
            });
        }
    }
    Ok(out)
}

fn is_shared_57(qid: &str) -> bool {
    let Some(num_str) = qid.strip_prefix('Q') else {
        return false;
    };
    let Ok(n) = num_str.parse::<u32>() else {
        return false;
    };
    matches!(
        n,
        1..=12 | 14..=21 | 25..=32 | 54..=58 | 60..=83
    )
}

fn json_val_to_i64(v: &JsonValue) -> Option<i64> {
    match v {
        JsonValue::Int(i) => Some(*i),
        JsonValue::Float(f) => Some(*f as i64),
        JsonValue::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn sb_days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m_adj = if m > 2 { m as i64 - 3 } else { m as i64 + 9 };
    let doy = (153 * m_adj + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn sb_parse_ts_ns(val: &JsonValue) -> Option<i64> {
    match val {
        JsonValue::Int(i) => Some(*i),
        JsonValue::Float(f) => Some(*f as i64),
        JsonValue::String(raw) => {
            let s = raw.trim();
            if s.is_empty() {
                return None;
            }
            if let Ok(i) = s.parse::<i64>() {
                return Some(i);
            }
            let s = s.strip_suffix('Z').or_else(|| s.strip_suffix("+00:00")).unwrap_or(s);
            let sep = s.find(['T', ' '])?;
            let date = &s[..sep];
            let time = &s[sep + 1..];
            let mut dp = date.split('-');
            let year: i64 = dp.next()?.parse().ok()?;
            let month: u32 = dp.next()?.parse().ok()?;
            let day: u32 = dp.next()?.parse().ok()?;
            let (hms, frac) = match time.split_once('.') {
                Some((h, f)) => (h, f),
                None => (time, ""),
            };
            let mut tp = hms.split(':');
            let hour: i64 = tp.next()?.parse().ok()?;
            let min: i64 = tp.next()?.parse().ok()?;
            let sec: i64 = tp.next()?.parse().ok()?;
            let mut ns_digits = [b'0'; 9];
            for (idx, b) in frac.bytes().take_while(|b| b.is_ascii_digit()).take(9).enumerate() {
                ns_digits[idx] = b;
            }
            let sub_ns: i64 = std::str::from_utf8(&ns_digits).ok()?.parse().ok()?;
            let total_secs = sb_days_from_civil(year, month, day) * 86_400 + hour * 3600 + min * 60 + sec;
            Some(total_secs * 1_000_000_000 + sub_ns)
        }
        _ => None,
    }
}

fn sb_norm_group_part(v: &JsonValue) -> String {
    match v {
        JsonValue::Int(i) if i.abs() >= 1_000_000_000_000_000 => format!("ts:{i}"),
        JsonValue::String(s) => {
            if s.len() >= 19
                && s.as_bytes().get(4) == Some(&b'-')
                && s.as_bytes().get(7) == Some(&b'-')
                && let Some(ns) = sb_parse_ts_ns(v)
            {
                return format!("ts:{ns}");
            }
            s.clone()
        }
        other => other.to_string(),
    }
}

fn sb_cell_str(row: &[JsonValue], idx: usize) -> Option<&str> {
    match row.get(idx) {
        Some(JsonValue::String(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// Compares every top_k row with the oracle's `ranked_rows`, position by
/// position: exact `timestamp_ns`, `service` and `body`. The oracle ranks by
/// (BM25 desc, row_id asc). The text index breaks BM25 ties by doc_id ascending
/// (`TopKHeap` in src/storage/ct_text_index.rs), so positions agree when segment doc
/// order equals the source parquet row order, as in an unsorted 1M load. A positional
/// difference inside a run of equal scores therefore points at load order or tie
/// handling, and is reported as MISMATCH rather than accepted.
/// Query columns: Timestamp, ServiceName, Body.
/// Returns the first difference, or `None` when every row agrees.
fn sb_compare_ranked_top_k(rows: &[Vec<JsonValue>], ranked: &[JsonValue]) -> Option<String> {
    if rows.len() != ranked.len() {
        return Some(format!(
            "got_rows={} oracle_ranked_rows={}",
            rows.len(),
            ranked.len()
        ));
    }
    for (i, (r, exp)) in rows.iter().zip(ranked).enumerate() {
        let Some(got_ns) = r.first().and_then(sb_parse_ts_ns) else {
            return Some(format!("bad top_k timestamp at {i}"));
        };
        let Some(exp_ns) = exp.get("timestamp_ns").and_then(json_val_to_i64) else {
            return Some(format!("missing oracle ranked_rows[{i}].timestamp_ns"));
        };
        let (Some(exp_svc), Some(exp_body)) = (
            exp.get("service").and_then(JsonValue::as_str),
            exp.get("body").and_then(JsonValue::as_str),
        ) else {
            return Some(format!("missing oracle ranked_rows[{i}] service/body"));
        };
        let got_svc = sb_cell_str(r, 1);
        let got_body = sb_cell_str(r, 2);
        if got_ns != exp_ns || got_svc != Some(exp_svc) || got_body != Some(exp_body) {
            return Some(format!(
                "top_k ranked_rows[{i}] mismatch got=({got_ns}, {got_svc:?}) exp=({exp_ns}, {exp_svc})"
            ));
        }
    }
    None
}

/// Compares every `ORDER BY Timestamp DESC` row with the oracle's `ranked_rows`.
/// Timestamps must match position by position, at microsecond precision because the
/// DuckDB oracle stores TIMESTAMP values. Rows that share a timestamp may be returned
/// in any order, so (service, body) is compared as a multiset within each run of equal
/// timestamps. In the last run, when the oracle sets `limit_tie_straddles` (more rows
/// share that timestamp than fit under the LIMIT), SQL does not specify which tied
/// rows are returned, so only their timestamps are compared there.
/// Query columns: Timestamp, ServiceName, SeverityText, Body.
fn sb_compare_ranked_recent(
    rows: &[Vec<JsonValue>],
    ranked: &[JsonValue],
    limit_tie_straddles: bool,
) -> Option<String> {
    if rows.len() != ranked.len() {
        return Some(format!(
            "got_rows={} oracle_ranked_rows={}",
            rows.len(),
            ranked.len()
        ));
    }
    let mut exp_us: Vec<i64> = Vec::with_capacity(ranked.len());
    for (i, (r, exp)) in rows.iter().zip(ranked).enumerate() {
        let Some(got_ns) = r.first().and_then(sb_parse_ts_ns) else {
            return Some(format!("bad recent timestamp at {i}"));
        };
        let Some(exp_ns) = exp.get("timestamp").and_then(sb_parse_ts_ns) else {
            return Some(format!("missing oracle ranked_rows[{i}].timestamp"));
        };
        if got_ns / 1000 != exp_ns / 1000 {
            return Some(format!(
                "recent ranked_rows[{i}] timestamp got={got_ns} exp={exp_ns}"
            ));
        }
        exp_us.push(exp_ns / 1000);
    }
    let mut start = 0usize;
    while start < ranked.len() {
        let mut end = start + 1;
        while end < ranked.len() && exp_us[end] == exp_us[start] {
            end += 1;
        }
        let tie_cut_by_limit = end == ranked.len() && limit_tie_straddles;
        if !tie_cut_by_limit {
            let mut got: Vec<(Option<&str>, Option<&str>)> = rows[start..end]
                .iter()
                .map(|r| (sb_cell_str(r, 1), sb_cell_str(r, 3)))
                .collect();
            let mut exp: Vec<(Option<&str>, Option<&str>)> = ranked[start..end]
                .iter()
                .map(|e| {
                    (
                        e.get("service").and_then(JsonValue::as_str),
                        e.get("body").and_then(JsonValue::as_str),
                    )
                })
                .collect();
            got.sort_unstable();
            exp.sort_unstable();
            if got != exp {
                return Some(format!(
                    "recent ranked_rows[{start}..{end}] (timestamp_us={}) service/body mismatch",
                    exp_us[start]
                ));
            }
        }
        start = end;
    }
    None
}

fn verify_against_oracle(
    task: &str,
    rows: &[Vec<JsonValue>],
    oracle_entry: Option<&JsonValue>,
) -> (String, String) {
    let Some(ent) = oracle_entry else {
        return ("NO_ORACLE".to_string(), String::new());
    };
    match task {
        "count" | "join" => {
            let exp = ent.get("count").and_then(json_val_to_i64);
            let got = rows.first().and_then(|r| r.first()).and_then(json_val_to_i64);
            match (got, exp) {
                (Some(g), Some(e)) if g == e => ("EXACT_MATCH".into(), format!("count={g}")),
                (g, e) => ("MISMATCH".into(), format!("got={g:?} expected={e:?}")),
            }
        }
        "group_by" => {
            let Some(exp_obj) = ent.get("groups").and_then(|g| g.as_object()) else {
                return ("MISMATCH".into(), "missing oracle groups".into());
            };
            let mut exp_map: BTreeMap<String, i64> = BTreeMap::new();
            for (raw_k, raw_v) in exp_obj {
                let parts: Vec<String> = if raw_k.contains('|') {
                    raw_k
                        .split('|')
                        .map(|p| sb_norm_group_part(&JsonValue::String(p.to_string())))
                        .collect()
                } else {
                    vec![sb_norm_group_part(&JsonValue::String(raw_k.clone()))]
                };
                if let Some(cnt) = json_val_to_i64(raw_v) {
                    exp_map.insert(parts.join("|"), cnt);
                }
            }
            let mut got_map: BTreeMap<String, i64> = BTreeMap::new();
            let mut got_seq: Vec<(String, i64)> = Vec::with_capacity(rows.len());
            for r in rows {
                if r.len() < 2 {
                    return ("MISMATCH".into(), "malformed group_by row".into());
                }
                let nk = r[..r.len() - 1]
                    .iter()
                    .map(sb_norm_group_part)
                    .collect::<Vec<_>>()
                    .join("|");
                let Some(cnt) = r.last().and_then(json_val_to_i64) else {
                    return ("MISMATCH".into(), "non-integer group_by count".into());
                };
                if got_map.insert(nk.clone(), cnt).is_some() {
                    return ("MISMATCH".into(), format!("duplicate group key {nk}"));
                }
                got_seq.push((nk, cnt));
            }
            if got_map != exp_map {
                return (
                    "MISMATCH".into(),
                    format!("group map mismatch got={got_map:?} exp={exp_map:?}"),
                );
            }
            let desc = ent
                .get("description")
                .and_then(|d| match d {
                    JsonValue::String(s) => Some(s.as_str()),
                    _ => None,
                })
                .unwrap_or("");
            if !desc.to_ascii_lowercase().contains("no order by")
                && let Some(JsonValue::Array(ord)) = ent.get("ordered_rows")
            {
                let mut exp_seq: Vec<(String, i64)> = Vec::with_capacity(ord.len());
                for item in ord {
                    let Some(JsonValue::Array(ks)) = item.get("keys") else {
                        return ("MISMATCH".into(), "malformed ordered_rows entry".into());
                    };
                    let Some(cnt) = item.get("count").and_then(json_val_to_i64) else {
                        return ("MISMATCH".into(), "malformed ordered_rows count".into());
                    };
                    let keys = ks
                        .iter()
                        .map(sb_norm_group_part)
                        .collect::<Vec<_>>()
                        .join("|");
                    exp_seq.push((keys, cnt));
                }
                if got_seq.iter().map(|x| x.1).collect::<Vec<_>>()
                    != exp_seq.iter().map(|x| x.1).collect::<Vec<_>>()
                {
                    return ("MISMATCH".into(), "ordered_rows count order mismatch".into());
                }
                let mut idx = 0;
                while idx < exp_seq.len() {
                    let mut j = idx + 1;
                    while j < exp_seq.len() && exp_seq[j].1 == exp_seq[idx].1 {
                        j += 1;
                    }
                    let mut gset: Vec<&str> = got_seq[idx..j].iter().map(|x| x.0.as_str()).collect();
                    let mut eset: Vec<&str> = exp_seq[idx..j].iter().map(|x| x.0.as_str()).collect();
                    gset.sort_unstable();
                    eset.sort_unstable();
                    if gset != eset {
                        return ("MISMATCH".into(), "ordered_rows key order mismatch".into());
                    }
                    idx = j;
                }
            }
            ("EXACT_MATCH".into(), format!("groups={}", rows.len()))
        }
        "top_k" => {
            let exp_rows = ent.get("rows").and_then(|x| x.as_u64()).unwrap_or(0) as usize;
            if rows.len() != exp_rows {
                return (
                    "MISMATCH".into(),
                    format!("got_rows={} expected_rows={exp_rows}", rows.len()),
                );
            }
            if let Some(JsonValue::Array(top5)) = ent.get("top5") {
                if rows.len() < top5.len() {
                    return ("MISMATCH".into(), "fewer rows than oracle top5".into());
                }
                for (i, exp_item) in top5.iter().enumerate() {
                    let r = &rows[i];
                    if r.len() < 3 {
                        return ("MISMATCH".into(), format!("row {i} has <3 columns"));
                    }
                    let Some(got_ns) = sb_parse_ts_ns(&r[0]) else {
                        return ("MISMATCH".into(), format!("bad top5 ts at {i}"));
                    };
                    let Some(exp_ns) = exp_item.get("timestamp_ns").and_then(json_val_to_i64) else {
                        return ("MISMATCH".into(), "missing oracle top5 timestamp_ns".into());
                    };
                    let got_svc = match &r[1] {
                        JsonValue::String(s) => s.as_str(),
                        _ => "",
                    };
                    let exp_svc = match exp_item.get("service") {
                        Some(JsonValue::String(s)) => s.as_str(),
                        _ => "",
                    };
                    if got_ns != exp_ns || got_svc != exp_svc {
                        return (
                            "MISMATCH".into(),
                            format!("top5[{i}] mismatch got=({got_ns}, {got_svc}) exp=({exp_ns}, {exp_svc})"),
                        );
                    }
                }
            }
            // EXACT_MATCH requires every ranked row to match. An oracle without
            // `ranked_rows` (written before they were recorded) only supports the checks
            // above, so the query is TOP5_MATCH or ROWCOUNT_ONLY (the statuses
            // used by run_searchbench.py), never EXACT_MATCH.
            match ent.get("ranked_rows") {
                Some(JsonValue::Array(ranked)) => {
                    if let Some(msg) = sb_compare_ranked_top_k(rows, ranked) {
                        return ("MISMATCH".into(), msg);
                    }
                    ("EXACT_MATCH".into(), format!("rows={} ranked", rows.len()))
                }
                Some(_) => ("MISMATCH".into(), "malformed oracle ranked_rows".into()),
                None if matches!(ent.get("top5"), Some(JsonValue::Array(t)) if !t.is_empty()) => (
                    "TOP5_MATCH".into(),
                    format!("rows={} (oracle has no ranked_rows; rows after top5 not verified)", rows.len()),
                ),
                None => (
                    "ROWCOUNT_ONLY".into(),
                    format!("rows={} (oracle has no row-level values; rows not verified)", rows.len()),
                ),
            }
        }
        "recent" => {
            let exp_rows = ent.get("rows").and_then(|x| x.as_u64()).unwrap_or(0) as usize;
            if rows.len() != exp_rows {
                return (
                    "MISMATCH".into(),
                    format!("got_rows={} expected_rows={exp_rows}", rows.len()),
                );
            }
            if let Some(JsonValue::Array(ts_arr)) = ent.get("top5_timestamps") {
                let svc_arr = ent.get("top5_services").and_then(|v| match v {
                    JsonValue::Array(a) => Some(a),
                    _ => None,
                });
                for (i, exp_ts_v) in ts_arr.iter().enumerate() {
                    let r = &rows[i];
                    let (Some(got_ns), Some(exp_ns)) =
                        (sb_parse_ts_ns(&r[0]), sb_parse_ts_ns(exp_ts_v))
                    else {
                        return ("MISMATCH".into(), format!("bad recent timestamp at {i}"));
                    };
                    if got_ns / 1000 != exp_ns / 1000 {
                        return (
                            "MISMATCH".into(),
                            format!("recent top5_ts[{i}] got={} exp={}", r[0], exp_ts_v),
                        );
                    }
                    if let Some(svcs) = svc_arr
                        && let Some(JsonValue::String(exp_svc)) = svcs.get(i)
                    {
                        let got_svc = match &r[1] {
                            JsonValue::String(s) => s.as_str(),
                            _ => "",
                        };
                        if got_svc != exp_svc.as_str() {
                            return (
                                "MISMATCH".into(),
                                format!("recent top5_svc[{i}] got={got_svc} exp={exp_svc}"),
                            );
                        }
                    }
                }
            }
            if let Some(exp_last_v) = ent.get("last_timestamp")
                && let Some(last_row) = rows.last()
            {
                let (Some(got_last), Some(exp_last)) =
                    (sb_parse_ts_ns(&last_row[0]), sb_parse_ts_ns(exp_last_v))
                else {
                    return ("MISMATCH".into(), "bad recent last_timestamp".into());
                };
                if got_last / 1000 != exp_last / 1000 {
                    return (
                        "MISMATCH".into(),
                        format!("recent last_timestamp got={} exp={}", last_row[0], exp_last_v),
                    );
                }
            }
            // EXACT_MATCH requires every ranked row to match. Without
            // `ranked_rows` (older oracle, or a LIMIT query with no ORDER BY) only the
            // checks above ran, so the query is TOP5_MATCH or ROWCOUNT_ONLY.
            match ent.get("ranked_rows") {
                Some(JsonValue::Array(ranked)) => {
                    let straddles =
                        matches!(ent.get("limit_tie_straddles"), Some(JsonValue::Bool(true)));
                    if let Some(msg) = sb_compare_ranked_recent(rows, ranked, straddles) {
                        return ("MISMATCH".into(), msg);
                    }
                    ("EXACT_MATCH".into(), format!("rows={} ranked", rows.len()))
                }
                Some(_) => ("MISMATCH".into(), "malformed oracle ranked_rows".into()),
                None if ent.get("top5_timestamps").is_some() || ent.get("last_timestamp").is_some() => (
                    "TOP5_MATCH".into(),
                    format!(
                        "rows={} (oracle has no ranked_rows; middle rows not verified)",
                        rows.len()
                    ),
                ),
                None => (
                    "ROWCOUNT_ONLY".into(),
                    format!("rows={} (oracle has no row-level values; rows not verified)", rows.len()),
                ),
            }
        }
        _ => ("OK".into(), format!("rows={}", rows.len())),
    }
}

fn open_cold_remote_db(
    scratch_dir: &Path,
    counting: &Arc<CountingObjectStore>,
    prefix: &str,
    timeout_ms: u64,
) -> Result<(TrajectDb, IoSnapshot, f64)> {
    counting.reset();
    let t0 = Instant::now();
    let mut cfg = DbConfig::new(scratch_dir);
    cfg.read_only = true;
    cfg.object_store_primary = true;
    cfg.cold_store = Some(Arc::clone(counting) as Arc<dyn ObjectStore>);
    cfg.object_store_prefix = prefix.to_string();
    cfg.enable_query_cache = false;
    cfg.block_cache_bytes = 0;
    cfg.max_query_ms = Some(timeout_ms);
    let db = TrajectDb::open(cfg)?;
    // Belt-and-suspenders: explicitly disable `.ctseg` data block cache so Hot tries still
    // fetch data blocks from GCS (matching Datadog BYOC / ClickHouse SearchBench rules!).
    db.custom_tables().set_block_cache_capacity_bytes(0);
    let mount_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let mount_io = counting.snapshot();
    counting.reset();
    Ok((db, mount_io, mount_ms))
}

fn median_f64(vals: &[f64]) -> Option<f64> {
    if vals.is_empty() {
        return None;
    }
    let mut s = vals.to_vec();
    s.sort_by(|a, b| a.total_cmp(b));
    let mid = s.len() / 2;
    if s.len() % 2 == 1 {
        Some(s[mid])
    } else {
        Some((s[mid - 1] + s[mid]) * 0.5)
    }
}

fn geomean_f64(vals: &[f64]) -> Option<f64> {
    let pos: Vec<f64> = vals.iter().copied().filter(|&v| v > 0.0).collect();
    if pos.is_empty() {
        return None;
    }
    let sum_ln: f64 = pos.iter().map(|v| v.ln()).sum();
    Some((sum_ln / pos.len() as f64).exp())
}

#[inline]
fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

#[inline]
fn round4(v: f64) -> f64 {
    (v * 10_000.0).round() / 10_000.0
}

/// Pairs each round's cold metadata mount with the first try that ran on that mount.
///
/// `mount_ms_vals[i]` and `rounds_timings_ms[i]` are recorded in the same round, so they pair
/// by index. A round whose first try did not complete (the query failed) is left out. Returns
/// the `(mount_ms, try0_ms)` pairs in round order and the true cold time: the median over
/// rounds of `mount_ms + try0_ms`. Summing a median mount time and a median first-try time
/// instead would mix values from different rounds.
fn paired_mount_try0(
    mount_ms_vals: &[f64],
    rounds_timings_ms: &[Vec<f64>],
) -> (Vec<(f64, f64)>, Option<f64>) {
    let pairs: Vec<(f64, f64)> = mount_ms_vals
        .iter()
        .zip(rounds_timings_ms)
        .filter_map(|(&mount, tries)| tries.first().map(|&try0| (mount, try0)))
        .collect();
    let sums: Vec<f64> = pairs.iter().map(|&(mount, try0)| mount + try0).collect();
    (pairs, median_f64(&sums))
}

fn format_bytes_human(b: u64) -> String {
    if b >= 1024 * 1024 {
        format!("{:.2}MiB", b as f64 / (1024.0 * 1024.0))
    } else if b >= 1024 {
        format!("{:.1}KiB", b as f64 / 1024.0)
    } else {
        format!("{b}B")
    }
}

fn format_cell_short(v: &JsonValue) -> String {
    match v {
        JsonValue::Int(i) => i.to_string(),
        JsonValue::Float(f) => format!("{f:.4}"),
        JsonValue::String(s) => {
            if s.len() > 40 {
                format!("{}...", &s[..40])
            } else {
                s.clone()
            }
        }
        other => other.to_canonical_string(),
    }
}

#[derive(Clone)]
struct QueryRunAccum {
    spec: QuerySpec,
    rounds_timings_ms: Vec<Vec<f64>>,
    cold_io: IoSnapshot,
    hot_io: Option<IoSnapshot>,
    mount_io: IoSnapshot,
    mount_ms_vals: Vec<f64>,
    status: String,
    detail: String,
    error: String,
    returned_rows: usize,
    sample_row: Option<Vec<JsonValue>>,
    group_rows: Option<Vec<Vec<JsonValue>>>,
    top5_rows: Option<Vec<Vec<JsonValue>>>,
}

/// `arg` with each object-store bucket (`gs://<bucket>`, `s3://<bucket>`) and home directory
/// (`/home/<user>`, `/Users/<user>`) hidden, so the recorded argv names neither.
fn redact_arg(arg: &str) -> String {
    let mut out = arg.to_string();
    for (prefix, replacement) in [
        ("gs://", "gs://<bucket>"),
        ("s3://", "s3://<bucket>"),
        ("/home/", "~"),
        ("/Users/", "~"),
    ] {
        let mut from = 0;
        while let Some(found) = out[from..].find(prefix) {
            let start = from + found;
            let name_start = start + prefix.len();
            let name_end = out[name_start..]
                .find(|c: char| c == '/' || c == ',' || c.is_whitespace())
                .map_or(out.len(), |i| name_start + i);
            out.replace_range(start..name_end, replacement);
            from = start + replacement.len();
        }
    }
    out
}

/// Lower-case hex SHA-256 of the file at `path`, or None when it cannot be read.
fn file_sha256_hex(path: &Path) -> Option<String> {
    use std::fmt::Write as _;
    let digest = trajectdb::crypto::blake3::sha256(&fs::read(path).ok()?);
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    Some(hex)
}

/// The `invocation` block of the report: this process's argv (buckets and home directories
/// hidden), the file name and sha256 of the running binary, the commit and Cargo profile it was
/// built with (both set by `build.rs`) and whether debug assertions were on, so a run can be tied
/// to the exact build that produced it. It is not the `provenance` block of
/// `benchmarks/schema/bench_result_v2.json`: host facts, the cold protocol, result-cache counters
/// and dataset hashes are not recorded here. Other report fields (`object_store_uri`,
/// `storage_backend`, `prefix`) still name the bucket.
/// A fact this process cannot read is null, never a placeholder. The binary is hashed once per
/// process, the first time this is called (`main` does so before any timed work).
fn invocation_json() -> JsonValue {
    static INVOCATION: std::sync::OnceLock<JsonValue> = std::sync::OnceLock::new();
    INVOCATION.get_or_init(build_invocation_json).clone()
}

fn build_invocation_json() -> JsonValue {
    let argv: Vec<JsonValue> = std::env::args()
        .map(|a| JsonValue::String(redact_arg(&a)))
        .collect();
    let exe = std::env::current_exe().ok();
    let opt_string = |v: Option<String>| v.map_or(JsonValue::Null, JsonValue::String);
    let git_sha = match trajectdb::engine::BUILD_GIT_SHA {
        "unknown" | "" => None,
        sha => Some(sha.to_string()),
    };
    let mut o: BTreeMap<String, JsonValue> = BTreeMap::new();
    o.insert("argv".into(), JsonValue::Array(argv));
    o.insert(
        "binary_name".into(),
        opt_string(
            exe.as_deref()
                .and_then(Path::file_name)
                .map(|n| n.to_string_lossy().into_owned()),
        ),
    );
    o.insert(
        "binary_sha256".into(),
        opt_string(exe.as_deref().and_then(file_sha256_hex)),
    );
    o.insert("git_sha".into(), opt_string(git_sha));
    o.insert(
        "build_profile".into(),
        opt_string(option_env!("TRAJECTDB_BUILD_PROFILE").map(str::to_string)),
    );
    o.insert(
        "debug_assertions".into(),
        JsonValue::Bool(cfg!(debug_assertions)),
    );
    JsonValue::Object(o)
}

#[allow(clippy::too_many_arguments)]
fn write_bench_report(
    out_path: &Path,
    backend_label: &str,
    object_store_uri: &str,
    prefix: &str,
    rounds: usize,
    tries: usize,
    cold_mount_per_query: bool,
    num_segments: usize,
    total_rows: u64,
    records: &[QueryRunAccum],
    completed: bool,
) -> Result<()> {
    let mut summary: BTreeMap<String, i64> = BTreeMap::new();
    let mut cold_vals_all: Vec<f64> = Vec::new();
    let mut true_cold_vals_all: Vec<f64> = Vec::new();
    let mut hot_vals_all: Vec<f64> = Vec::new();
    let mut cold_vals_57: Vec<f64> = Vec::new();
    let mut true_cold_vals_57: Vec<f64> = Vec::new();
    let mut hot_vals_57: Vec<f64> = Vec::new();
    let mut cold_io_all = IoSnapshot::default();
    let mut cold_io_57 = IoSnapshot::default();
    let mut hot_io_all = IoSnapshot::default();
    let mut hot_io_57 = IoSnapshot::default();
    let mut zero_ctseg_all = 0i64;
    let mut zero_ctseg_57 = 0i64;
    let mut zero_get_all = 0i64;
    let mut zero_get_57 = 0i64;
    let mut all_mount_ms: Vec<f64> = Vec::new();

    let mut results_obj: BTreeMap<String, JsonValue> = BTreeMap::new();

    for rec in records {
        if rec.rounds_timings_ms.is_empty() && rec.error.is_empty() {
            continue;
        }
        *summary.entry(rec.status.clone()).or_insert(0) += 1;
        let max_t = rec
            .rounds_timings_ms
            .iter()
            .map(Vec::len)
            .max()
            .unwrap_or(0);
        let mut med_timings: Vec<f64> = Vec::with_capacity(max_t);
        for ti in 0..max_t {
            let vals: Vec<f64> = rec
                .rounds_timings_ms
                .iter()
                .filter_map(|rl| rl.get(ti).copied())
                .collect();
            if let Some(m) = median_f64(&vals) {
                med_timings.push(round2(m));
            }
        }
        let cold_ms = med_timings.first().copied();
        let hot_ms = if med_timings.len() >= 2 {
            med_timings[1..]
                .iter()
                .copied()
                .reduce(f64::min)
                .map(round2)
        } else {
            None
        };
        let shared57 = is_shared_57(&rec.spec.id);
        let mount_med_ms = median_f64(&rec.mount_ms_vals);
        // With one mount per query, each round's mount is paired with the first try that ran
        // on it. Without it, one mount serves a whole round, so no per-query pair exists.
        let (mount_try0_pairs, true_cold_ms) = if cold_mount_per_query {
            // Pair the values as `rounds[]` stores them (rounded to 0.01 ms), so the stored
            // true cold time is the median of the stored per-round sums.
            let mounts: Vec<f64> = rec.mount_ms_vals.iter().map(|&m| round2(m)).collect();
            let tries: Vec<Vec<f64>> = rec
                .rounds_timings_ms
                .iter()
                .map(|r| r.iter().map(|&t| round2(t)).collect())
                .collect();
            let (pairs, med) = paired_mount_try0(&mounts, &tries);
            (pairs, med.map(round2))
        } else {
            (Vec::new(), None)
        };
        if let Some(c) = cold_ms {
            cold_vals_all.push(c);
            if shared57 {
                cold_vals_57.push(c);
            }
        }
        if let Some(tc) = true_cold_ms {
            true_cold_vals_all.push(tc);
            if shared57 {
                true_cold_vals_57.push(tc);
            }
        }
        if let Some(h) = hot_ms {
            hot_vals_all.push(h);
            if shared57 {
                hot_vals_57.push(h);
            }
        }
        cold_io_all.add(rec.cold_io);
        if let Some(hio) = rec.hot_io {
            hot_io_all.add(hio);
        }
        if rec.cold_io.ctseg_gets == 0 {
            zero_ctseg_all += 1;
        }
        if rec.cold_io.total_gets() == 0 {
            zero_get_all += 1;
        }
        if shared57 {
            cold_io_57.add(rec.cold_io);
            if let Some(hio) = rec.hot_io {
                hot_io_57.add(hio);
            }
            if rec.cold_io.ctseg_gets == 0 {
                zero_ctseg_57 += 1;
            }
            if rec.cold_io.total_gets() == 0 {
                zero_get_57 += 1;
            }
        }
        all_mount_ms.extend_from_slice(&rec.mount_ms_vals);

        let mut qm: BTreeMap<String, JsonValue> = BTreeMap::new();
        qm.insert("id".into(), JsonValue::String(rec.spec.id.clone()));
        qm.insert("task".into(), JsonValue::String(rec.spec.task.clone()));
        qm.insert("filter".into(), JsonValue::String(rec.spec.filter.clone()));
        qm.insert("shared_57".into(), JsonValue::Bool(shared57));
        qm.insert("status".into(), JsonValue::String(rec.status.clone()));
        qm.insert("detail".into(), JsonValue::String(rec.detail.clone()));
        if !rec.error.is_empty() {
            qm.insert("error".into(), JsonValue::String(rec.error.clone()));
        }
        qm.insert(
            "returned_rows".into(),
            JsonValue::Int(rec.returned_rows as i64),
        );
        if let Some(ref sr) = rec.sample_row {
            qm.insert("sample_row".into(), JsonValue::Array(sr.clone()));
        }
        if let Some(ref gr) = rec.group_rows {
            qm.insert(
                "group_rows".into(),
                JsonValue::Array(gr.iter().map(|r| JsonValue::Array(r.clone())).collect()),
            );
        }
        if let Some(ref tr) = rec.top5_rows {
            qm.insert(
                "top5_rows".into(),
                JsonValue::Array(tr.iter().map(|r| JsonValue::Array(r.clone())).collect()),
            );
        }
        qm.insert(
            "timings_ms".into(),
            JsonValue::Array(med_timings.iter().map(|&x| JsonValue::Float(x)).collect()),
        );
        qm.insert(
            "cold_ms".into(),
            cold_ms.map_or(JsonValue::Null, JsonValue::Float),
        );
        qm.insert(
            "hot_ms".into(),
            hot_ms.map_or(JsonValue::Null, JsonValue::Float),
        );
        qm.insert("cold_io".into(), rec.cold_io.to_json());
        if let Some(hio) = rec.hot_io {
            qm.insert("hot_io".into(), hio.to_json());
        }
        qm.insert("mount_io".into(), rec.mount_io.to_json());
        qm.insert(
            "mount_ms".into(),
            mount_med_ms
                .map(round2)
                .map_or(JsonValue::Null, JsonValue::Float),
        );
        if cold_mount_per_query {
            // One entry per round that completed its first try: that round's mount time and
            // the first try that ran on that mount, so the true cold time can be recomputed.
            qm.insert(
                "rounds".into(),
                JsonValue::Array(
                    mount_try0_pairs
                        .iter()
                        .map(|&(mount, try0)| {
                            let mut rm = BTreeMap::new();
                            rm.insert("mount_ms".to_string(), JsonValue::Float(round2(mount)));
                            rm.insert("try0_ms".to_string(), JsonValue::Float(round2(try0)));
                            JsonValue::Object(rm)
                        })
                        .collect(),
                ),
            );
            qm.insert(
                "true_cold_ms".into(),
                true_cold_ms.map_or(JsonValue::Null, JsonValue::Float),
            );
        }
        qm.insert(
            "rounds_timings_ms".into(),
            JsonValue::Array(
                rec.rounds_timings_ms
                    .iter()
                    .map(|rl| {
                        JsonValue::Array(rl.iter().map(|&x| JsonValue::Float(round2(x))).collect())
                    })
                    .collect(),
            ),
        );
        results_obj.insert(rec.spec.id.clone(), JsonValue::Object(qm));
    }

    let mut report: BTreeMap<String, JsonValue> = BTreeMap::new();
    report.insert("completed".into(), JsonValue::Bool(completed));
    report.insert("invocation".into(), invocation_json());
    report.insert(
        "storage_backend".into(),
        JsonValue::String(backend_label.to_string()),
    );
    report.insert(
        "object_store_uri".into(),
        JsonValue::String(object_store_uri.to_string()),
    );
    report.insert("prefix".into(), JsonValue::String(prefix.to_string()));
    report.insert("num_segments".into(), JsonValue::Int(num_segments as i64));
    report.insert("row_count".into(), JsonValue::Int(total_rows as i64));

    let mut bcfg = BTreeMap::new();
    bcfg.insert("rounds".into(), JsonValue::Int(rounds as i64));
    bcfg.insert("tries".into(), JsonValue::Int(tries as i64));
    bcfg.insert(
        "cold_mount_per_query".into(),
        JsonValue::Bool(cold_mount_per_query),
    );
    bcfg.insert("enable_query_cache".into(), JsonValue::Bool(false));
    bcfg.insert("block_cache_bytes".into(), JsonValue::Int(0));
    bcfg.insert(
        "median_mount_ms".into(),
        median_f64(&all_mount_ms)
            .map(round2)
            .map_or(JsonValue::Null, JsonValue::Float),
    );
    report.insert("benchmark_config".into(), JsonValue::Object(bcfg));

    let mut gm = BTreeMap::new();
    gm.insert(
        "shared_57_cold".into(),
        geomean_f64(&cold_vals_57)
            .map(round2)
            .map_or(JsonValue::Null, JsonValue::Float),
    );
    gm.insert(
        "shared_57_hot".into(),
        geomean_f64(&hot_vals_57)
            .map(round2)
            .map_or(JsonValue::Null, JsonValue::Float),
    );
    gm.insert(
        "all_cold".into(),
        geomean_f64(&cold_vals_all)
            .map(round2)
            .map_or(JsonValue::Null, JsonValue::Float),
    );
    gm.insert(
        "all_hot".into(),
        geomean_f64(&hot_vals_all)
            .map(round2)
            .map_or(JsonValue::Null, JsonValue::Float),
    );
    if cold_mount_per_query {
        // Geomeans of the per-query true cold times (mount paired with its own first try).
        gm.insert(
            "shared_57_true_cold".into(),
            geomean_f64(&true_cold_vals_57)
                .map(round2)
                .map_or(JsonValue::Null, JsonValue::Float),
        );
        gm.insert(
            "all_true_cold".into(),
            geomean_f64(&true_cold_vals_all)
                .map(round2)
                .map_or(JsonValue::Null, JsonValue::Float),
        );
    }
    report.insert("geomean_ms".into(), JsonValue::Object(gm));

    let mut totals_57 = BTreeMap::new();
    totals_57.insert("cold_io".into(), cold_io_57.to_json());
    totals_57.insert("hot_io".into(), hot_io_57.to_json());
    totals_57.insert("zero_ctseg_queries".into(), JsonValue::Int(zero_ctseg_57));
    totals_57.insert("zero_get_queries".into(), JsonValue::Int(zero_get_57));
    report.insert("totals_57_shared".into(), JsonValue::Object(totals_57));

    let mut totals_all = BTreeMap::new();
    totals_all.insert("cold_io".into(), cold_io_all.to_json());
    totals_all.insert("hot_io".into(), hot_io_all.to_json());
    totals_all.insert("zero_ctseg_queries".into(), JsonValue::Int(zero_ctseg_all));
    totals_all.insert("zero_get_queries".into(), JsonValue::Int(zero_get_all));
    report.insert("totals_all".into(), JsonValue::Object(totals_all));

    let summary_obj: BTreeMap<String, JsonValue> = summary
        .into_iter()
        .map(|(k, v)| (k, JsonValue::Int(v)))
        .collect();
    report.insert("summary".into(), JsonValue::Object(summary_obj));
    report.insert("results".into(), JsonValue::Object(results_obj));

    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let tmp = out_path.with_extension(format!("json.tmp.{}", std::process::id()));
    let text = JsonValue::Object(report).to_canonical_string();
    fs::write(&tmp, text.as_bytes())?;
    fs::rename(&tmp, out_path)?;
    Ok(())
}

fn cmd_bench_gcs(args: &[String]) -> Result<()> {
    let mut object_store_uri: Option<String> = None;
    let mut queries_path: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut oracle_path: Option<PathBuf> = None;
    let mut prefix_override: Option<String> = None;
    let mut rounds: usize = 3;
    let mut tries: usize = 3;
    let mut cold_mount_per_query = false;
    let mut filter_set: Option<HashSet<String>> = None;
    let mut timeout_ms: u64 = 120_000;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--object-store" => {
                i += 1;
                object_store_uri = Some(
                    args.get(i)
                        .ok_or_else(|| {
                            DbError::InvalidArgument("--object-store requires a value".into())
                        })?
                        .clone(),
                );
            }
            "--queries" => {
                i += 1;
                queries_path = Some(PathBuf::from(args.get(i).ok_or_else(|| {
                    DbError::InvalidArgument("--queries requires a value".into())
                })?));
            }
            "--out" => {
                i += 1;
                out_path = Some(PathBuf::from(args.get(i).ok_or_else(|| {
                    DbError::InvalidArgument("--out requires a value".into())
                })?));
            }
            "--oracle" => {
                i += 1;
                oracle_path = Some(PathBuf::from(args.get(i).ok_or_else(|| {
                    DbError::InvalidArgument("--oracle requires a value".into())
                })?));
            }
            "--prefix" => {
                i += 1;
                prefix_override = Some(
                    args.get(i)
                        .ok_or_else(|| DbError::InvalidArgument("--prefix requires a value".into()))?
                        .clone(),
                );
            }
            "--rounds" => {
                i += 1;
                rounds = args
                    .get(i)
                    .ok_or_else(|| DbError::InvalidArgument("--rounds requires a value".into()))?
                    .parse::<usize>()
                    .map_err(|e| DbError::InvalidArgument(format!("invalid --rounds: {e}")))?
                    .max(1);
            }
            "--tries" => {
                i += 1;
                tries = args
                    .get(i)
                    .ok_or_else(|| DbError::InvalidArgument("--tries requires a value".into()))?
                    .parse::<usize>()
                    .map_err(|e| DbError::InvalidArgument(format!("invalid --tries: {e}")))?
                    .max(1);
            }
            "--cold-mount-per-query" => {
                cold_mount_per_query = true;
            }
            "--filter" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| DbError::InvalidArgument("--filter requires a value".into()))?;
                let set: HashSet<String> = raw
                    .split(',')
                    .map(|s| s.trim().to_ascii_uppercase())
                    .filter(|s| !s.is_empty())
                    .collect();
                filter_set = Some(set);
            }
            "--timeout-ms" => {
                i += 1;
                timeout_ms = args
                    .get(i)
                    .ok_or_else(|| DbError::InvalidArgument("--timeout-ms requires a value".into()))?
                    .parse::<u64>()
                    .map_err(|e| DbError::InvalidArgument(format!("invalid --timeout-ms: {e}")))?
                    .max(1_000);
            }
            other => {
                return Err(DbError::InvalidArgument(format!(
                    "unknown bench-gcs flag '{other}'"
                )));
            }
        }
        i += 1;
    }

    let object_store_uri = object_store_uri.ok_or_else(|| {
        DbError::InvalidArgument("bench-gcs requires --object-store <gs://...|file://...>".into())
    })?;
    let queries_path = queries_path.ok_or_else(|| {
        DbError::InvalidArgument("bench-gcs requires --queries <queries_trajectdb.sql>".into())
    })?;
    let out_path = out_path.ok_or_else(|| {
        DbError::InvalidArgument("bench-gcs requires --out <results.json>".into())
    })?;

    let mut queries = parse_queries_sql(&queries_path)?;
    if let Some(ref fset) = filter_set {
        queries.retain(|q| fset.contains(&q.id));
    }
    if queries.is_empty() {
        return Err(DbError::InvalidArgument(
            "no queries matched in queries file".into(),
        ));
    }

    let oracle_root: Option<JsonValue> = if let Some(ref op) = oracle_path {
        let txt = fs::read_to_string(op)?;
        Some(json::parse(&txt)?)
    } else {
        None
    };

    let (raw_store, prefix, backend_label) =
        open_object_store(&object_store_uri, prefix_override.as_deref())?;
    let counting = Arc::new(CountingObjectStore::new(raw_store));
    let scratch = TempDirGuard::new(None, "bench_reader")?;

    // Probe mount once to report exact mounted segments & row count.
    let (probe_db, probe_mount_io, probe_mount_ms) =
        open_cold_remote_db(scratch.path(), &counting, &prefix, timeout_ms)?;
    let disk_stats = probe_db.custom_tables().table_disk_stats("otel_logs")?;
    let idx_segs = probe_db
        .custom_tables()
        .table_text_indexed_segments("otel_logs")?;
    let cnt_res = probe_db.query("SELECT count() FROM otel_logs")?;
    let total_rows = cnt_res
        .rows
        .first()
        .and_then(|r| r.first())
        .and_then(json_val_to_i64)
        .unwrap_or(0) as u64;
    drop(probe_db);

    println!("=== TrajectDB SearchBench Remote ObjectStore Benchmark ===");
    println!(
        "  backend={} | prefix='{}' | segments={} (ctidx={}) | rows={}",
        backend_label, prefix, disk_stats.segment_count, idx_segs, total_rows
    );
    println!(
        "  probe_mount={:.2}ms ({} GETs / {}) | queries={} | rounds={} | tries={} | cold_mount_per_query={} | query_cache=OFF | block_cache=0B",
        probe_mount_ms,
        probe_mount_io.total_gets(),
        format_bytes_human(probe_mount_io.total_bytes()),
        queries.len(),
        rounds,
        tries,
        cold_mount_per_query
    );

    let mut accums: Vec<QueryRunAccum> = queries
        .iter()
        .cloned()
        .map(|spec| QueryRunAccum {
            spec,
            rounds_timings_ms: Vec::with_capacity(rounds),
            cold_io: IoSnapshot::default(),
            hot_io: None,
            mount_io: IoSnapshot::default(),
            mount_ms_vals: Vec::new(),
            status: String::new(),
            detail: String::new(),
            error: String::new(),
            returned_rows: 0,
            sample_row: None,
            group_rows: None,
            top5_rows: None,
        })
        .collect();

    for r_idx in 0..rounds {
        println!("\n--- Round {}/{} ---", r_idx + 1, rounds);
        let round_db: Option<(TrajectDb, IoSnapshot, f64)> = if !cold_mount_per_query {
            Some(open_cold_remote_db(
                scratch.path(),
                &counting,
                &prefix,
                timeout_ms,
            )?)
        } else {
            None
        };

        for q_idx in 0..accums.len() {
            let (qid, task, sql) = {
                let s = &accums[q_idx].spec;
                (s.id.clone(), s.task.clone(), s.sql.clone())
            };

            let mut per_query_db: Option<TrajectDb> = None;
            let (mount_io, mount_ms) = if cold_mount_per_query {
                let (db, mio, mms) =
                    open_cold_remote_db(scratch.path(), &counting, &prefix, timeout_ms)?;
                per_query_db = Some(db);
                (mio, mms)
            } else {
                let (_, mio, mms) = round_db.as_ref().unwrap();
                (*mio, *mms)
            };

            let db_ref: &TrajectDb = if let Some(ref d) = per_query_db {
                d
            } else {
                &round_db.as_ref().unwrap().0
            };

            let mut try_timings: Vec<f64> = Vec::with_capacity(tries);
            let mut try1_io = IoSnapshot::default();
            let mut last_hot_io: Option<IoSnapshot> = None;
            let mut last_rows: Option<Vec<Vec<JsonValue>>> = None;
            let mut err_msg = String::new();

            for t_idx in 0..tries {
                counting.reset();
                let t0 = Instant::now();
                match db_ref.query(&sql) {
                    Ok(res) => {
                        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
                        let snap = counting.snapshot();
                        try_timings.push(elapsed_ms);
                        if t_idx == 0 {
                            try1_io = snap;
                        } else {
                            last_hot_io = Some(snap);
                        }
                        last_rows = Some(res.rows);
                    }
                    Err(e) => {
                        err_msg = e.to_string();
                        break;
                    }
                }
            }
            drop(per_query_db);

            let oracle_ent = oracle_root
                .as_ref()
                .and_then(|root| root.get("queries"))
                .and_then(|qs| qs.get(&qid));
            let (status, detail) = if !err_msg.is_empty() {
                ("EXEC_ERROR".to_string(), err_msg.clone())
            } else if let Some(ref rows) = last_rows {
                verify_against_oracle(&task, rows, oracle_ent)
            } else {
                ("EXEC_ERROR".to_string(), "no result".to_string())
            };

            let sample_str = last_rows
                .as_ref()
                .and_then(|rows| rows.first())
                .map(|r| {
                    let parts: Vec<String> = r.iter().take(3).map(format_cell_short).collect();
                    format!("[{}]", parts.join(", "))
                })
                .unwrap_or_else(|| "[]".to_string());

            let cold_ms_s = try_timings
                .first()
                .map(|&v| format!("{v:.2}ms"))
                .unwrap_or_else(|| "ERR".into());
            let hot_ms_s = if try_timings.len() >= 2 {
                let h = try_timings[1..].iter().copied().reduce(f64::min).unwrap();
                format!("{h:.2}ms")
            } else {
                "N/A".into()
            };
            println!(
                "  {qid} [{task:<8}] cold={cold_ms_s:<9} hot={hot_ms_s:<9} gets={:<4} (seg={} idx={}) bytes={:<9} rows={:<4} {sample_str} | {status} {detail}",
                try1_io.total_gets(),
                try1_io.ctseg_gets,
                try1_io.ctidx_gets,
                format_bytes_human(try1_io.total_bytes()),
                last_rows.as_ref().map_or(0, Vec::len),
            );

            let acc = &mut accums[q_idx];
            acc.rounds_timings_ms.push(try_timings);
            if r_idx == 0 {
                acc.cold_io = try1_io;
                acc.hot_io = last_hot_io;
                acc.mount_io = mount_io;
            }
            acc.mount_ms_vals.push(mount_ms);
            // MISMATCH/EXEC_ERROR from an earlier round stay sticky; weaker statuses are
            // overwritten so a later round's failure is never hidden.
            if acc.status.is_empty()
                || acc.status == "EXACT_MATCH"
                || acc.status == "NO_ORACLE"
                || acc.status == "TOP5_MATCH"
                || acc.status == "ROWCOUNT_ONLY"
            {
                acc.status = status;
                acc.detail = detail;
                acc.error = err_msg;
                if let Some(rows) = last_rows {
                    acc.returned_rows = rows.len();
                    if task == "group_by" {
                        acc.group_rows = Some(rows.iter().take(5000).cloned().collect());
                    } else if task == "recent" || task == "top_k" {
                        acc.top5_rows = Some(rows.iter().take(5).cloned().collect());
                    }
                    acc.sample_row = rows.into_iter().next();
                }
            }

            // Persist incrementally after each query so partial runs are always preserved!
            write_bench_report(
                &out_path,
                &backend_label,
                &object_store_uri,
                &prefix,
                rounds,
                tries,
                cold_mount_per_query,
                disk_stats.segment_count,
                total_rows,
                &accums,
                false,
            )?;
        }
        drop(round_db);
    }

    write_bench_report(
        &out_path,
        &backend_label,
        &object_store_uri,
        &prefix,
        rounds,
        tries,
        cold_mount_per_query,
        disk_stats.segment_count,
        total_rows,
        &accums,
        true,
    )?;

    // Print concise final summary
    let mut exact = 0usize;
    let mut partial = 0usize;
    let mut mismatch = 0usize;
    let mut errors = 0usize;
    let mut cold_57 = Vec::new();
    let mut true_cold_57 = Vec::new();
    let mut hot_57 = Vec::new();
    let mut cold_all = Vec::new();
    let mut true_cold_all = Vec::new();
    let mut hot_all = Vec::new();
    let mut tot_gets = 0u64;
    let mut tot_bytes = 0u64;

    for acc in &accums {
        match acc.status.as_str() {
            "EXACT_MATCH" => exact += 1,
            "TOP5_MATCH" | "ROWCOUNT_ONLY" => partial += 1,
            "MISMATCH" => mismatch += 1,
            "EXEC_ERROR" => errors += 1,
            _ => {}
        }
        tot_gets += acc.cold_io.total_gets();
        tot_bytes += acc.cold_io.total_bytes();
        let max_t = acc
            .rounds_timings_ms
            .iter()
            .map(Vec::len)
            .max()
            .unwrap_or(0);
        let mut meds = Vec::with_capacity(max_t);
        for ti in 0..max_t {
            let vals: Vec<f64> = acc
                .rounds_timings_ms
                .iter()
                .filter_map(|rl| rl.get(ti).copied())
                .collect();
            if let Some(m) = median_f64(&vals) {
                meds.push(m);
            }
        }
        if let Some(&c) = meds.first() {
            cold_all.push(c);
            if is_shared_57(&acc.spec.id) {
                cold_57.push(c);
            }
        }
        if cold_mount_per_query
            && let (_, Some(tc)) = paired_mount_try0(&acc.mount_ms_vals, &acc.rounds_timings_ms)
        {
            true_cold_all.push(tc);
            if is_shared_57(&acc.spec.id) {
                true_cold_57.push(tc);
            }
        }
        if meds.len() >= 2 {
            let h = meds[1..].iter().copied().reduce(f64::min).unwrap();
            hot_all.push(h);
            if is_shared_57(&acc.spec.id) {
                hot_57.push(h);
            }
        }
    }

    println!("\n=== BENCH-GCS COMPLETE ({}) ===", out_path.display());
    println!(
        "  queries={} | EXACT_MATCH={} | TOP5_MATCH+ROWCOUNT_ONLY={} | MISMATCH={} | ERRORS={}",
        accums.len(),
        exact,
        partial,
        mismatch,
        errors
    );
    println!(
        "  57-shared geomean: cold={:.2} ms | hot={:.2} ms{}",
        geomean_f64(&cold_57).unwrap_or(0.0),
        geomean_f64(&hot_57).unwrap_or(0.0),
        if cold_mount_per_query {
            format!(
                " | true cold (mount + first try, paired per round)={:.2} ms",
                geomean_f64(&true_cold_57).unwrap_or(0.0)
            )
        } else {
            String::new()
        }
    );
    println!(
        "  all-{} geomean    : cold={:.2} ms | hot={:.2} ms{}",
        accums.len(),
        geomean_f64(&cold_all).unwrap_or(0.0),
        geomean_f64(&hot_all).unwrap_or(0.0),
        if cold_mount_per_query {
            format!(
                " | true cold (mount + first try, paired per round)={:.2} ms",
                geomean_f64(&true_cold_all).unwrap_or(0.0)
            )
        } else {
            String::new()
        }
    );
    println!(
        "  cold query I/O    : {} GETs / {} (excl. mount)",
        tot_gets,
        format_bytes_human(tot_bytes)
    );

    if mismatch > 0 || errors > 0 {
        return Err(DbError::Storage(format!(
            "bench-gcs finished with {mismatch} mismatches and {errors} errors"
        )));
    }
    Ok(())
}

fn print_usage() {
    eprintln!(
        "Usage: searchbench_1b_gcs <subcommand> [options]\n\n\
         Subcommands:\n\
           build-seg        --seg-id <u64> --table <name> --ndjson <path|-> --object-store <gs://...|file://...> --meta-out <path> [--table-uuid <uuid>] [--prefix <p>] [--chunk-rows <n>] [--tmp-dir <dir>]\n\
           publish-manifest --meta-dir <dir> --table-uuid <uuid> --object-store <gs://...|file://...> [--table <name>] [--prefix <p>] [--epoch <u64>]\n\
           bench-gcs        --object-store <gs://...|file://...> --queries <sql> --out <json> [--rounds 3] [--tries 3] [--cold-mount-per-query] [--filter Q01,Q02] [--oracle <json>] [--prefix <p>] [--timeout-ms 120000]"
    );
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() || matches!(args[0].as_str(), "-h" | "--help" | "help") {
        print_usage();
        return;
    }
    let res = match args[0].as_str() {
        "build-seg" => cmd_build_seg(&args[1..]),
        "publish-manifest" => cmd_publish_manifest(&args[1..]),
        "bench-gcs" => {
            // Hash the binary for the report's `invocation` block before any timed work.
            let _ = invocation_json();
            cmd_bench_gcs(&args[1..])
        }
        other => {
            eprintln!("Unknown subcommand '{other}'");
            print_usage();
            std::process::exit(2);
        }
    };
    if let Err(e) = res {
        eprintln!("ERROR: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tra69_verify_oracle_catches_group_swap_and_top5_mutation() {
        let oracle_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("benchmarks/searchbench/oracle_1m.json");
        let raw = fs::read_to_string(&oracle_path).expect("read oracle_1m.json");
        let root = trajectdb::codec::json::parse(&raw).expect("parse oracle_1m.json");
        let queries = root.get("queries").unwrap();

        let q54 = queries.get("Q54").unwrap();
        let bad_swap = vec![
            vec![JsonValue::String("info".into()), JsonValue::Int(125916)],
            vec![JsonValue::String("error".into()), JsonValue::Int(10102)],
            vec![JsonValue::String("warn".into()), JsonValue::Int(1083)],
            vec![JsonValue::String("trace".into()), JsonValue::Int(15)],
        ];
        assert_eq!(verify_against_oracle("group_by", &bad_swap, Some(q54)).0, "MISMATCH");

        let q61 = queries.get("Q61").unwrap();
        assert_eq!(
            verify_against_oracle(
                "group_by",
                &[vec![JsonValue::Int(1758585600000000000), JsonValue::Int(101481)]],
                Some(q61)
            )
            .0,
            "EXACT_MATCH"
        );
    }

    fn tra135_obj(pairs: Vec<(&str, JsonValue)>) -> JsonValue {
        JsonValue::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    }

    const TRA135_BASE_NS: i64 = 1_758_585_600_000_000_000;

    /// 100 ranked top_k rows (Timestamp, ServiceName, Body) and a matching oracle entry.
    fn tra135_top_k_fixture() -> (JsonValue, Vec<Vec<JsonValue>>) {
        let mut ranked = Vec::with_capacity(100);
        let mut rows = Vec::with_capacity(100);
        for i in 0..100i64 {
            let ts = TRA135_BASE_NS + i * 1_000_000;
            let svc = format!("svc{}", i % 3);
            let body = format!("charge attempt {i}");
            ranked.push(tra135_obj(vec![
                ("row_id", JsonValue::Int(i)),
                ("timestamp_ns", JsonValue::Int(ts)),
                ("service", JsonValue::String(svc.clone())),
                ("body", JsonValue::String(body.clone())),
            ]));
            rows.push(vec![
                JsonValue::Int(ts),
                JsonValue::String(svc),
                JsonValue::String(body),
            ]);
        }
        let top5: Vec<JsonValue> = ranked[..5].to_vec();
        let ent = tra135_obj(vec![
            ("rows", JsonValue::Int(100)),
            ("top5", JsonValue::Array(top5)),
            ("ranked_rows", JsonValue::Array(ranked)),
        ]);
        (ent, rows)
    }

    #[test]
    fn tra135_top_k_compares_every_ranked_row() {
        let (ent, rows) = tra135_top_k_fixture();
        assert_eq!(verify_against_oracle("top_k", &rows, Some(&ent)).0, "EXACT_MATCH");

        // Rows 6-100 wrong while the row count and top5 still match.
        let mut tail_wrong = rows.clone();
        for r in tail_wrong.iter_mut().skip(5) {
            r[2] = JsonValue::String("unrelated body".into());
        }
        assert_eq!(verify_against_oracle("top_k", &tail_wrong, Some(&ent)).0, "MISMATCH");

        // Only the 100th row wrong.
        let mut last_wrong = rows.clone();
        last_wrong[99][0] = JsonValue::Int(TRA135_BASE_NS - 1);
        assert_eq!(verify_against_oracle("top_k", &last_wrong, Some(&ent)).0, "MISMATCH");

        // Two rows past top5 swapped.
        let mut swapped = rows.clone();
        swapped.swap(10, 11);
        assert_eq!(verify_against_oracle("top_k", &swapped, Some(&ent)).0, "MISMATCH");

        // 100 wrong rows.
        let all_wrong: Vec<Vec<JsonValue>> = (0..100)
            .map(|_| {
                vec![
                    JsonValue::Int(1),
                    JsonValue::String("x".into()),
                    JsonValue::String("y".into()),
                ]
            })
            .collect();
        assert_eq!(verify_against_oracle("top_k", &all_wrong, Some(&ent)).0, "MISMATCH");

        // An oracle that stores only top5 can no longer report EXACT_MATCH for a wrong tail.
        let top5_only = tra135_obj(vec![
            ("rows", JsonValue::Int(100)),
            ("top5", ent.get("top5").cloned().unwrap()),
        ]);
        assert_eq!(verify_against_oracle("top_k", &tail_wrong, Some(&top5_only)).0, "TOP5_MATCH");
        let count_only = tra135_obj(vec![("rows", JsonValue::Int(100))]);
        assert_eq!(verify_against_oracle("top_k", &all_wrong, Some(&count_only)).0, "ROWCOUNT_ONLY");
    }

    /// Ten `ORDER BY Timestamp DESC` rows (Timestamp, ServiceName, SeverityText, Body).
    /// Rows 3-5 share one timestamp, and the last two rows share another.
    fn tra135_recent_fixture(limit_tie_straddles: bool) -> (JsonValue, Vec<Vec<JsonValue>>) {
        let ts_us: [i64; 10] = [900, 800, 700, 600, 600, 600, 500, 400, 300, 300];
        let mut ranked = Vec::with_capacity(ts_us.len());
        let mut rows = Vec::with_capacity(ts_us.len());
        for (i, us) in ts_us.iter().enumerate() {
            let ns = TRA135_BASE_NS + *us * 1_000;
            let svc = format!("svc{}", i % 2);
            let body = format!("log line {i}");
            ranked.push(tra135_obj(vec![
                ("timestamp", JsonValue::Int(ns)),
                ("service", JsonValue::String(svc.clone())),
                ("body", JsonValue::String(body.clone())),
            ]));
            rows.push(vec![
                JsonValue::Int(ns),
                JsonValue::String(svc),
                JsonValue::String("warn".into()),
                JsonValue::String(body),
            ]);
        }
        let ent = tra135_obj(vec![
            ("rows", JsonValue::Int(10)),
            ("ranked_rows", JsonValue::Array(ranked)),
            ("limit_tie_straddles", JsonValue::Bool(limit_tie_straddles)),
        ]);
        (ent, rows)
    }

    #[test]
    fn tra135_recent_compares_every_row_and_allows_tie_order() {
        let (ent, rows) = tra135_recent_fixture(false);
        assert_eq!(verify_against_oracle("recent", &rows, Some(&ent)).0, "EXACT_MATCH");

        // Rows that share a timestamp may come back in any order.
        let mut tie_permuted = rows.clone();
        tie_permuted.swap(3, 5);
        assert_eq!(verify_against_oracle("recent", &tie_permuted, Some(&ent)).0, "EXACT_MATCH");

        // A wrong body past the first five rows is caught.
        let mut body_wrong = rows.clone();
        body_wrong[6][3] = JsonValue::String("unrelated".into());
        assert_eq!(verify_against_oracle("recent", &body_wrong, Some(&ent)).0, "MISMATCH");

        // Rows with different timestamps swapped are caught.
        let mut order_wrong = rows.clone();
        order_wrong.swap(6, 7);
        assert_eq!(verify_against_oracle("recent", &order_wrong, Some(&ent)).0, "MISMATCH");

        // A different row in the last tie run fails unless the oracle records that the
        // LIMIT cut through that tie run.
        let mut tail_other = rows.clone();
        tail_other[9][3] = JsonValue::String("another tied row".into());
        assert_eq!(verify_against_oracle("recent", &tail_other, Some(&ent)).0, "MISMATCH");
        let (ent_straddle, _) = tra135_recent_fixture(true);
        assert_eq!(
            verify_against_oracle("recent", &tail_other, Some(&ent_straddle)).0,
            "EXACT_MATCH"
        );
        // Timestamps in that tie run are still compared.
        let mut tail_ts_wrong = rows.clone();
        tail_ts_wrong[9][0] = JsonValue::Int(TRA135_BASE_NS + 200_000);
        assert_eq!(
            verify_against_oracle("recent", &tail_ts_wrong, Some(&ent_straddle)).0,
            "MISMATCH"
        );

        // Without ranked_rows a recent query is never EXACT_MATCH.
        let count_only = tra135_obj(vec![("rows", JsonValue::Int(10))]);
        assert_eq!(verify_against_oracle("recent", &rows, Some(&count_only)).0, "ROWCOUNT_ONLY");
    }

    #[test]
    fn tra135_committed_oracle_never_yields_exact_for_arbitrary_ranked_rows() {
        let oracle_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("benchmarks/searchbench/oracle_1m.json");
        let raw = fs::read_to_string(&oracle_path).expect("read oracle_1m.json");
        let root = trajectdb::codec::json::parse(&raw).expect("parse oracle_1m.json");
        let queries = root.get("queries").and_then(JsonValue::as_object).unwrap();

        // Q33 with the oracle's own top5 followed by 95 arbitrary rows.
        let q33 = queries.get("Q33").unwrap();
        let Some(JsonValue::Array(top5)) = q33.get("top5") else {
            panic!("Q33 top5 missing");
        };
        let mut rows: Vec<Vec<JsonValue>> = top5
            .iter()
            .map(|t| {
                vec![
                    t.get("timestamp_ns").cloned().unwrap(),
                    t.get("service").cloned().unwrap(),
                    JsonValue::String("Charge request received.".into()),
                ]
            })
            .collect();
        while rows.len() < 100 {
            rows.push(vec![
                JsonValue::Int(1),
                JsonValue::String("x".into()),
                JsonValue::String("y".into()),
            ]);
        }
        let st = verify_against_oracle("top_k", &rows, Some(q33)).0;
        if q33.get("ranked_rows").is_some() {
            assert_eq!(st, "MISMATCH");
        } else {
            assert_eq!(st, "TOP5_MATCH");
        }

        for (qid, ent) in queries {
            let task = match ent.get("task") {
                Some(JsonValue::String(t)) if t == "top_k" || t == "recent" => t.as_str(),
                _ => continue,
            };
            let n = ent.get("rows").and_then(JsonValue::as_u64).unwrap_or(0) as usize;
            let arbitrary: Vec<Vec<JsonValue>> = (0..n)
                .map(|_| {
                    vec![
                        JsonValue::String("1".into()),
                        JsonValue::String("x".into()),
                        JsonValue::String("y".into()),
                        JsonValue::String("z".into()),
                    ]
                })
                .collect();
            let st = verify_against_oracle(task, &arbitrary, Some(ent)).0;
            assert_ne!(st, "EXACT_MATCH", "{qid}: arbitrary rows must not be EXACT_MATCH");
        }
    }

    #[test]
    fn paired_mount_try0_takes_median_over_per_round_sums() {
        // Round order: (mount, first try) = (100, 50), (300, 10), (200, 400).
        let mounts = [100.0, 300.0, 200.0];
        let rounds = vec![
            vec![50.0, 5.0, 5.0],
            vec![10.0, 5.0, 5.0],
            vec![400.0, 5.0, 5.0],
        ];
        let (pairs, true_cold) = paired_mount_try0(&mounts, &rounds);
        assert_eq!(pairs, vec![(100.0, 50.0), (300.0, 10.0), (200.0, 400.0)]);
        // Per-round sums 150, 310 and 600: the median is 310.
        assert_eq!(true_cold, Some(310.0));
        // Median mount (200) plus median first try (50) is 250, which no round measured.
        let unpaired = median_f64(&mounts).unwrap() + median_f64(&[50.0, 10.0, 400.0]).unwrap();
        assert_eq!(unpaired, 250.0);
        assert_ne!(true_cold, Some(unpaired));
    }

    #[test]
    fn paired_mount_try0_skips_rounds_without_a_first_try() {
        let mounts = [100.0, 300.0, 200.0];
        let rounds = vec![vec![50.0], Vec::new(), vec![70.0, 6.0]];
        let (pairs, true_cold) = paired_mount_try0(&mounts, &rounds);
        // The failed round's mount (300) is not paired with any other round's try.
        assert_eq!(pairs, vec![(100.0, 50.0), (200.0, 70.0)]);
        // Sums 150 and 270: the median of an even count is their mean.
        assert_eq!(true_cold, Some(210.0));
        assert_eq!(paired_mount_try0(&[], &[]), (Vec::new(), None));
    }

    #[test]
    fn bench_report_records_per_round_mount_pairs_and_true_cold() {
        let scratch = TempDirGuard::new(None, "report_pairs").expect("scratch dir");
        let out = scratch.path().join("report.json");
        let rec = QueryRunAccum {
            spec: QuerySpec {
                id: "Q01".into(),
                task: "count".into(),
                filter: "term".into(),
                sql: "SELECT count() FROM otel_logs".into(),
            },
            rounds_timings_ms: vec![
                vec![50.0, 5.0, 5.0],
                vec![10.0, 5.0, 5.0],
                vec![400.0, 5.0, 5.0],
            ],
            cold_io: IoSnapshot::default(),
            hot_io: None,
            mount_io: IoSnapshot::default(),
            mount_ms_vals: vec![100.0, 300.0, 200.0],
            status: "NO_ORACLE".into(),
            detail: String::new(),
            error: String::new(),
            returned_rows: 1,
            sample_row: None,
            group_rows: None,
            top5_rows: None,
        };
        write_bench_report(
            &out,
            "local",
            "file:///bench",
            "p",
            3,
            3,
            true,
            1,
            1,
            std::slice::from_ref(&rec),
            true,
        )
        .expect("write report");
        let root = json::parse(&fs::read_to_string(&out).expect("read report")).expect("parse");
        let q = root.get("results").and_then(|r| r.get("Q01")).expect("Q01");
        let rounds = q.get("rounds").and_then(JsonValue::as_array).expect("rounds");
        let got: Vec<(f64, f64)> = rounds
            .iter()
            .map(|r| {
                (
                    r.get("mount_ms").and_then(JsonValue::as_f64).unwrap(),
                    r.get("try0_ms").and_then(JsonValue::as_f64).unwrap(),
                )
            })
            .collect();
        assert_eq!(got, vec![(100.0, 50.0), (300.0, 10.0), (200.0, 400.0)]);
        assert_eq!(q.get("true_cold_ms").and_then(JsonValue::as_f64), Some(310.0));
        assert!(q.get("cold_incl_mount_ms").is_none());
        let gm = root.get("geomean_ms").expect("geomean_ms");
        // Q01 is one of the 57 shared queries, so both geomeans are its own true cold time.
        assert_eq!(gm.get("shared_57_true_cold").and_then(JsonValue::as_f64), Some(310.0));
        assert_eq!(gm.get("all_true_cold").and_then(JsonValue::as_f64), Some(310.0));
        assert!(gm.get("shared_57_cold_incl_mount").is_none());

        // With one mount per round instead of per query, no per-query pair is reported.
        write_bench_report(
            &out,
            "local",
            "file:///bench",
            "p",
            3,
            3,
            false,
            1,
            1,
            std::slice::from_ref(&rec),
            true,
        )
        .expect("write report");
        let root = json::parse(&fs::read_to_string(&out).expect("read report")).expect("parse");
        let q = root.get("results").and_then(|r| r.get("Q01")).expect("Q01");
        assert!(q.get("rounds").is_none());
        assert!(q.get("true_cold_ms").is_none());
        assert!(root.get("geomean_ms").and_then(|g| g.get("all_true_cold")).is_none());
    }

    #[test]
    fn bench_report_true_cold_is_the_median_of_the_stored_round_sums() {
        // Two rounds whose unrounded sums (150.008, 260.008) have the median 205.008, which
        // rounds to 205.01. The stored pairs are (100.0, 50.0) and (200.0, 60.0), whose sums
        // have the median 205.0; the stored true cold time must be recomputable from them.
        let scratch = TempDirGuard::new(None, "report_rounding").expect("scratch dir");
        let out = scratch.path().join("report.json");
        let rec = QueryRunAccum {
            spec: QuerySpec {
                id: "Q01".into(),
                task: "count".into(),
                filter: "term".into(),
                sql: "SELECT count() FROM otel_logs".into(),
            },
            rounds_timings_ms: vec![vec![50.004, 5.0, 5.0], vec![60.004, 5.0, 5.0]],
            cold_io: IoSnapshot::default(),
            hot_io: None,
            mount_io: IoSnapshot::default(),
            mount_ms_vals: vec![100.004, 200.004],
            status: "NO_ORACLE".into(),
            detail: String::new(),
            error: String::new(),
            returned_rows: 1,
            sample_row: None,
            group_rows: None,
            top5_rows: None,
        };
        write_bench_report(
            &out,
            "local",
            "file:///bench",
            "p",
            2,
            3,
            true,
            1,
            1,
            std::slice::from_ref(&rec),
            true,
        )
        .expect("write report");
        let root = json::parse(&fs::read_to_string(&out).expect("read report")).expect("parse");
        let q = root.get("results").and_then(|r| r.get("Q01")).expect("Q01");
        let sums: Vec<f64> = q
            .get("rounds")
            .and_then(JsonValue::as_array)
            .expect("rounds")
            .iter()
            .map(|r| {
                r.get("mount_ms").and_then(JsonValue::as_f64).unwrap()
                    + r.get("try0_ms").and_then(JsonValue::as_f64).unwrap()
            })
            .collect();
        assert_eq!(sums, vec![150.0, 260.0]);
        let stored = q.get("true_cold_ms").and_then(JsonValue::as_f64);
        assert_eq!(stored, median_f64(&sums).map(round2));
        assert_eq!(stored, Some(205.0));
    }

    /// The report's `invocation` block names the build that produced the run (binary sha256
    /// and commit) and its argv, with bucket names and home directories hidden.
    #[test]
    fn bench_report_records_invocation_without_buckets_or_homes() {
        assert_eq!(
            redact_arg("--object-store=gs://acme-logs/searchbench/v3,s3://b2/x"),
            "--object-store=gs://<bucket>/searchbench/v3,s3://<bucket>/x"
        );
        assert_eq!(redact_arg("gs://acme-logs"), "gs://<bucket>");
        assert_eq!(redact_arg("/Users/alice/data /home/bob"), "~/data ~");

        let scratch = TempDirGuard::new(None, "report_invocation").expect("scratch dir");
        let out = scratch.path().join("report.json");
        write_bench_report(
            &out,
            "local",
            "file:///bench",
            "p",
            1,
            1,
            false,
            0,
            0,
            &[],
            true,
        )
        .expect("write report");
        let root = json::parse(&fs::read_to_string(&out).expect("read report")).expect("parse");
        let inv = root.get("invocation").expect("invocation");
        assert!(
            inv.get("argv")
                .and_then(JsonValue::as_array)
                .is_some_and(|a| !a.is_empty())
        );
        let sha = inv
            .get("binary_sha256")
            .and_then(JsonValue::as_str)
            .expect("binary_sha256");
        assert_eq!(sha.len(), 64);
        let exe = std::env::current_exe().expect("current_exe");
        assert_eq!(file_sha256_hex(&exe).as_deref(), Some(sha));
        match inv.get("git_sha") {
            Some(JsonValue::Null) => {}
            Some(JsonValue::String(s)) => assert_eq!(s.len(), 40, "{s}"),
            _ => panic!("invocation.git_sha must be a string or null"),
        }
        // build.rs records the Cargo profile, so a cargo-built binary always names it.
        let profile = inv
            .get("build_profile")
            .and_then(JsonValue::as_str)
            .expect("build_profile");
        assert!(profile.contains("opt-level"), "{profile}");
    }
}
