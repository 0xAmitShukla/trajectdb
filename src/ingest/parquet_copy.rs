//! General-purpose WAL-backed streaming Parquet bulk loader for `COPY <table> FROM '<path>' FORMAT PARQUET`.
//!
//! Honors the target table's already-created schema and `ORDER BY` sort key, validates paths
//! strictly inside `copy_allowed_dir`, streams Parquet row groups in bounded-RSS chunks across
//! worker threads, and commits every `.ctseg` segment through the WAL-backed
//! `CustomTableStore::ingest_columnar_segment` path.

use std::collections::HashMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    FixedSizeBinaryArray, Float16Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, RecordBatch, StringArray,
    StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_schema::{DataType, Schema, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::engine::TrajectDb;
use crate::error::{DbError, Result};
use crate::security::validate_copy_path;
use crate::storage::custom_tables::{BulkColumnInput, CustomColType, CustomTableSchema};

const PARQUET_READ_BATCH_ROWS: usize = 65_536;
const SPLIT_THRESHOLD_ROWS: usize = 2_000_000;
const TARGET_SEGMENT_ROWS: usize = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetColKind {
    Int64,
    Float64,
    Bool,
    DateStr,
    DateTimeNs,
    Str,
}

#[derive(Debug, Clone)]
struct ColPlan {
    /// Target column name as declared in `CREATE TABLE`.
    table_col: String,
    kind: TargetColKind,
}

#[derive(Debug, Clone)]
struct LoadTask {
    path: PathBuf,
    row_groups: Vec<usize>,
    expected_rows: usize,
}

fn target_kind_for_col_type(ct: &CustomColType) -> TargetColKind {
    match ct {
        CustomColType::Nullable(inner) | CustomColType::LowCardinality(inner) => {
            target_kind_for_col_type(inner)
        }
        CustomColType::Date | CustomColType::Date32 => TargetColKind::DateStr,
        CustomColType::DateTime(_)
        | CustomColType::DateTime64(_)
        | CustomColType::DateTime64Tz(_, _) => TargetColKind::DateTimeNs,
        CustomColType::Int8
        | CustomColType::Int16
        | CustomColType::Int32
        | CustomColType::Int64
        | CustomColType::Int128
        | CustomColType::UInt8
        | CustomColType::UInt16
        | CustomColType::UInt32
        | CustomColType::UInt64
        | CustomColType::UInt128 => TargetColKind::Int64,
        CustomColType::Float32 | CustomColType::Float64 | CustomColType::Decimal { .. } => {
            TargetColKind::Float64
        }
        CustomColType::Bool => TargetColKind::Bool,
        _ => TargetColKind::Str,
    }
}

fn build_col_plans(schema: &CustomTableSchema) -> Vec<ColPlan> {
    schema
        .columns
        .iter()
        .map(|col| ColPlan {
            table_col: col.name.clone(),
            kind: target_kind_for_col_type(&col.col_type),
        })
        .collect()
}

fn extract_parquet_numeric_key(path: &Path) -> (u8, u64, String) {
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("")
        .to_string();
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    let digits = stem
        .rsplit('_')
        .next()
        .filter(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
        .or_else(|| {
            let tail = stem.trim_start_matches(|c: char| !c.is_ascii_digit());
            (!tail.is_empty() && tail.bytes().all(|b| b.is_ascii_digit())).then_some(tail)
        });
    if let Some(d) = digits
        && let Ok(idx) = d.parse::<u64>()
    {
        return (0, idx, file_name);
    }
    (1, u64::MAX, file_name)
}

fn discover_parquet_files(path: &Path, allowed_dir: &Path) -> Result<Vec<PathBuf>> {
    let safe_path = validate_copy_path(path, allowed_dir)?;
    let meta = fs::symlink_metadata(&safe_path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            DbError::NotFound(format!("COPY Parquet path '{}' not found", path.display()))
        } else {
            DbError::Io(e)
        }
    })?;

    if meta.is_file() {
        return Ok(vec![safe_path]);
    }

    if meta.is_dir() {
        let mut found = Vec::new();
        for ent in fs::read_dir(&safe_path)? {
            let ent = ent?;
            let p = ent.path();
            if let Some(fname) = p.file_name().and_then(|n| n.to_str())
                && fname.starts_with('.')
            {
                continue;
            }
            let emeta = fs::symlink_metadata(&p)?;
            if emeta.file_type().is_symlink() {
                return Err(DbError::InvalidArgument(format!(
                    "COPY cannot follow symlink '{}' inside directory",
                    p.display()
                )));
            }
            if emeta.is_file()
                && p.extension()
                    .and_then(|e| e.to_str())
                    .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
            {
                found.push(p);
            }
        }
        found.sort_by_key(|p| extract_parquet_numeric_key(p));
        if found.is_empty() {
            return Err(DbError::InvalidArgument(format!(
                "no .parquet files found in '{}'",
                safe_path.display()
            )));
        }
        return Ok(found);
    }

    Err(DbError::InvalidArgument(format!(
        "COPY Parquet path '{}' is neither a file nor a directory",
        safe_path.display()
    )))
}

fn build_load_tasks(files: &[PathBuf]) -> Result<Vec<LoadTask>> {
    let mut tasks = Vec::with_capacity(files.len());
    for path in files {
        let f = File::open(path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(f).map_err(|e| {
            DbError::Storage(format!("open parquet '{}': {e}", path.display()))
        })?;
        let meta = builder.metadata();
        let num_rgs = meta.num_row_groups();
        let mut rg_rows = Vec::with_capacity(num_rgs);
        let mut total_file_rows: usize = 0;
        for rg_idx in 0..num_rgs {
            let n = meta.row_group(rg_idx).num_rows().max(0) as usize;
            rg_rows.push(n);
            total_file_rows = total_file_rows.saturating_add(n);
        }
        if total_file_rows == 0 {
            continue;
        }

        if total_file_rows <= SPLIT_THRESHOLD_ROWS {
            tasks.push(LoadTask {
                path: path.clone(),
                row_groups: (0..num_rgs).collect(),
                expected_rows: total_file_rows,
            });
        } else {
            let mut cur_rgs = Vec::new();
            let mut cur_rows: usize = 0;
            for (rg_idx, &n) in rg_rows.iter().enumerate() {
                if !cur_rgs.is_empty() && cur_rows.saturating_add(n) > TARGET_SEGMENT_ROWS {
                    tasks.push(LoadTask {
                        path: path.clone(),
                        row_groups: std::mem::take(&mut cur_rgs),
                        expected_rows: cur_rows,
                    });
                    cur_rows = 0;
                }
                cur_rgs.push(rg_idx);
                cur_rows = cur_rows.saturating_add(n);
            }
            if !cur_rgs.is_empty() {
                tasks.push(LoadTask {
                    path: path.clone(),
                    row_groups: cur_rgs,
                    expected_rows: cur_rows,
                });
            }
        }
    }
    Ok(tasks)
}

/// O(1) civil-from-days conversion (Howard Hinnant's algorithm) formatting days since
/// `1970-01-01` into `YYYY-MM-DD`.
#[inline]
fn format_days_since_epoch(days: i64) -> String {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y0 = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let dd = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let yy = y0 + i64::from(mo <= 2);
    format!("{yy:04}-{mo:02}-{dd:02}")
}

#[inline]
fn format_days_cached(days: i64, cache: &mut HashMap<i64, String>) -> String {
    if let Some(s) = cache.get(&days) {
        return s.clone();
    }
    if cache.len() > 8_192 {
        cache.clear();
    }
    let formatted = format_days_since_epoch(days);
    cache.insert(days, formatted.clone());
    formatted
}

#[inline]
fn raw_ts_int_to_unix_ns(v: i64) -> i64 {
    let abs = v.unsigned_abs();
    if abs <= 9_000_000_000 {
        v.saturating_mul(1_000_000_000)
    } else if abs <= 9_000_000_000_000 {
        v.saturating_mul(1_000_000)
    } else if abs <= 9_000_000_000_000_000 {
        v.saturating_mul(1_000)
    } else {
        v
    }
}

enum ColAccumulator {
    Int64 {
        values: Vec<i64>,
        null_bm: Option<Vec<u8>>,
    },
    Float64 {
        values: Vec<f64>,
        null_bm: Option<Vec<u8>>,
    },
    Bool {
        values: Vec<bool>,
        null_bm: Option<Vec<u8>>,
    },
    Str {
        values: Vec<String>,
        null_bm: Option<Vec<u8>>,
    },
}

impl ColAccumulator {
    fn with_capacity(kind: TargetColKind, cap: usize) -> Self {
        match kind {
            TargetColKind::Int64 | TargetColKind::DateTimeNs => Self::Int64 {
                values: Vec::with_capacity(cap),
                null_bm: None,
            },
            TargetColKind::Float64 => Self::Float64 {
                values: Vec::with_capacity(cap),
                null_bm: None,
            },
            TargetColKind::Bool => Self::Bool {
                values: Vec::with_capacity(cap),
                null_bm: None,
            },
            TargetColKind::DateStr | TargetColKind::Str => Self::Str {
                values: Vec::with_capacity(cap),
                null_bm: None,
            },
        }
    }

    fn into_bulk_input(self) -> BulkColumnInput {
        match self {
            Self::Int64 { values, null_bm } => BulkColumnInput::Int64 { values, null_bm },
            Self::Float64 { values, null_bm } => BulkColumnInput::Float64 { values, null_bm },
            Self::Bool { values, null_bm } => BulkColumnInput::Bool { values, null_bm },
            Self::Str { values, null_bm } => BulkColumnInput::Str { values, null_bm },
        }
    }
}

fn mark_nulls(null_bm: &mut Option<Vec<u8>>, base_row: usize, arr: &dyn Array) {
    let n = arr.len();
    let needed = (base_row + n).div_ceil(8);
    if arr.null_count() == 0 {
        if let Some(bm) = null_bm.as_mut()
            && bm.len() < needed
        {
            bm.resize(needed, 0);
        }
        return;
    }
    let bm = null_bm.get_or_insert_with(|| vec![0u8; needed]);
    if bm.len() < needed {
        bm.resize(needed, 0);
    }
    for i in 0..n {
        if arr.is_null(i) {
            let row = base_row + i;
            bm[row >> 3] |= 1u8 << (row & 7);
        }
    }
}

fn zero_null_i64_slots(values: &mut [i64], base_row: usize, arr: &dyn Array) {
    if arr.null_count() == 0 {
        return;
    }
    for i in 0..arr.len() {
        if arr.is_null(i) {
            values[base_row + i] = 0;
        }
    }
}

fn zero_null_f64_slots(values: &mut [f64], base_row: usize, arr: &dyn Array) {
    if arr.null_count() == 0 {
        return;
    }
    for i in 0..arr.len() {
        if arr.is_null(i) {
            values[base_row + i] = 0.0;
        }
    }
}

fn append_date_days<I>(
    values: &mut Vec<String>,
    null_bm: &mut Option<Vec<u8>>,
    base_row: usize,
    arr: &dyn Array,
    iter: I,
    date_cache: &mut HashMap<i64, String>,
) where
    I: Iterator<Item = i64>,
{
    mark_nulls(null_bm, base_row, arr);
    if arr.null_count() == 0 {
        for days in iter {
            values.push(format_days_cached(days, date_cache));
        }
    } else {
        for (i, days) in iter.enumerate() {
            if arr.is_null(i) {
                values.push(String::new());
            } else {
                values.push(format_days_cached(days, date_cache));
            }
        }
    }
}

fn append_arrow_str_or_bin(
    values: &mut Vec<String>,
    null_bm: &mut Option<Vec<u8>>,
    base_row: usize,
    col_name: &str,
    arr: &dyn Array,
) -> Result<()> {
    mark_nulls(null_bm, base_row, arr);
    let n = arr.len();
    let has_nulls = arr.null_count() > 0;
    match arr.data_type() {
        DataType::Utf8 => {
            let a = arr
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| DbError::Codec(format!("'{col_name}' StringArray downcast")))?;
            if !has_nulls {
                for i in 0..n {
                    values.push(a.value(i).to_owned());
                }
            } else {
                for i in 0..n {
                    values.push(if a.is_null(i) {
                        String::new()
                    } else {
                        a.value(i).to_owned()
                    });
                }
            }
        }
        DataType::LargeUtf8 => {
            let a = arr
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| {
                    DbError::Codec(format!("'{col_name}' LargeStringArray downcast"))
                })?;
            if !has_nulls {
                for i in 0..n {
                    values.push(a.value(i).to_owned());
                }
            } else {
                for i in 0..n {
                    values.push(if a.is_null(i) {
                        String::new()
                    } else {
                        a.value(i).to_owned()
                    });
                }
            }
        }
        DataType::Utf8View => {
            let a = arr
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| DbError::Codec(format!("'{col_name}' StringViewArray downcast")))?;
            if !has_nulls {
                for i in 0..n {
                    values.push(a.value(i).to_owned());
                }
            } else {
                for i in 0..n {
                    values.push(if a.is_null(i) {
                        String::new()
                    } else {
                        a.value(i).to_owned()
                    });
                }
            }
        }
        DataType::Binary => {
            let a = arr
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| DbError::Codec(format!("'{col_name}' BinaryArray downcast")))?;
            if !has_nulls {
                for i in 0..n {
                    values.push(String::from_utf8_lossy(a.value(i)).into_owned());
                }
            } else {
                for i in 0..n {
                    values.push(if a.is_null(i) {
                        String::new()
                    } else {
                        String::from_utf8_lossy(a.value(i)).into_owned()
                    });
                }
            }
        }
        DataType::LargeBinary => {
            let a = arr
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| {
                    DbError::Codec(format!("'{col_name}' LargeBinaryArray downcast"))
                })?;
            if !has_nulls {
                for i in 0..n {
                    values.push(String::from_utf8_lossy(a.value(i)).into_owned());
                }
            } else {
                for i in 0..n {
                    values.push(if a.is_null(i) {
                        String::new()
                    } else {
                        String::from_utf8_lossy(a.value(i)).into_owned()
                    });
                }
            }
        }
        DataType::BinaryView => {
            let a = arr
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or_else(|| DbError::Codec(format!("'{col_name}' BinaryViewArray downcast")))?;
            if !has_nulls {
                for i in 0..n {
                    values.push(String::from_utf8_lossy(a.value(i)).into_owned());
                }
            } else {
                for i in 0..n {
                    values.push(if a.is_null(i) {
                        String::new()
                    } else {
                        String::from_utf8_lossy(a.value(i)).into_owned()
                    });
                }
            }
        }
        DataType::FixedSizeBinary(_) => {
            let a = arr
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| {
                    DbError::Codec(format!("'{col_name}' FixedSizeBinaryArray downcast"))
                })?;
            if !has_nulls {
                for i in 0..n {
                    values.push(String::from_utf8_lossy(a.value(i)).into_owned());
                }
            } else {
                for i in 0..n {
                    values.push(if a.is_null(i) {
                        String::new()
                    } else {
                        String::from_utf8_lossy(a.value(i)).into_owned()
                    });
                }
            }
        }
        DataType::Int8 => {
            let a = arr.as_any().downcast_ref::<Int8Array>().unwrap();
            for i in 0..n {
                values.push(if a.is_null(i) { String::new() } else { a.value(i).to_string() });
            }
        }
        DataType::Int16 => {
            let a = arr.as_any().downcast_ref::<Int16Array>().unwrap();
            for i in 0..n {
                values.push(if a.is_null(i) { String::new() } else { a.value(i).to_string() });
            }
        }
        DataType::Int32 => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            for i in 0..n {
                values.push(if a.is_null(i) { String::new() } else { a.value(i).to_string() });
            }
        }
        DataType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..n {
                values.push(if a.is_null(i) { String::new() } else { a.value(i).to_string() });
            }
        }
        DataType::UInt8 => {
            let a = arr.as_any().downcast_ref::<UInt8Array>().unwrap();
            for i in 0..n {
                values.push(if a.is_null(i) { String::new() } else { a.value(i).to_string() });
            }
        }
        DataType::UInt16 => {
            let a = arr.as_any().downcast_ref::<UInt16Array>().unwrap();
            for i in 0..n {
                values.push(if a.is_null(i) { String::new() } else { a.value(i).to_string() });
            }
        }
        DataType::UInt32 => {
            let a = arr.as_any().downcast_ref::<UInt32Array>().unwrap();
            for i in 0..n {
                values.push(if a.is_null(i) { String::new() } else { a.value(i).to_string() });
            }
        }
        DataType::UInt64 => {
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            for i in 0..n {
                values.push(if a.is_null(i) { String::new() } else { a.value(i).to_string() });
            }
        }
        DataType::Float32 => {
            let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            for i in 0..n {
                values.push(if a.is_null(i) { String::new() } else { a.value(i).to_string() });
            }
        }
        DataType::Float64 => {
            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..n {
                values.push(if a.is_null(i) { String::new() } else { a.value(i).to_string() });
            }
        }
        DataType::Boolean => {
            let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
            for i in 0..n {
                values.push(if a.is_null(i) {
                    String::new()
                } else if a.value(i) {
                    "true".to_owned()
                } else {
                    "false".to_owned()
                });
            }
        }
        other => {
            return Err(DbError::InvalidArgument(format!(
                "unsupported Arrow type {other:?} for string column '{col_name}'"
            )));
        }
    }
    Ok(())
}

fn append_column_batch(
    plan: &ColPlan,
    acc: &mut ColAccumulator,
    arr: &dyn Array,
    base_row: usize,
    date_cache: &mut HashMap<i64, String>,
) -> Result<()> {
    let col_name = plan.table_col.as_str();
    match (plan.kind, acc) {
        (TargetColKind::DateStr, ColAccumulator::Str { values, null_bm }) => match arr.data_type() {
            DataType::UInt16 => {
                let a = arr
                    .as_any()
                    .downcast_ref::<UInt16Array>()
                    .ok_or_else(|| DbError::Codec(format!("'{col_name}' UInt16Array downcast")))?;
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().map(|&d| d as i64),
                    date_cache,
                );
            }
            DataType::Int16 => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Int16Array>()
                    .ok_or_else(|| DbError::Codec(format!("'{col_name}' Int16Array downcast")))?;
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().map(|&d| d as i64),
                    date_cache,
                );
            }
            DataType::Int32 => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| DbError::Codec(format!("'{col_name}' Int32Array downcast")))?;
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().map(|&d| d as i64),
                    date_cache,
                );
            }
            DataType::UInt32 => {
                let a = arr
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .ok_or_else(|| DbError::Codec(format!("'{col_name}' UInt32Array downcast")))?;
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().map(|&d| d as i64),
                    date_cache,
                );
            }
            DataType::Int64 => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| DbError::Codec(format!("'{col_name}' Int64Array downcast")))?;
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().copied(),
                    date_cache,
                );
            }
            DataType::UInt64 => {
                let a = arr
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| DbError::Codec(format!("'{col_name}' UInt64Array downcast")))?;
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().map(|&d| d as i64),
                    date_cache,
                );
            }
            DataType::Date32 => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or_else(|| DbError::Codec(format!("'{col_name}' Date32Array downcast")))?;
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().map(|&d| d as i64),
                    date_cache,
                );
            }
            DataType::Date64 => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Date64Array>()
                    .ok_or_else(|| DbError::Codec(format!("'{col_name}' Date64Array downcast")))?;
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().map(|&ms| ms.div_euclid(86_400_000)),
                    date_cache,
                );
            }
            DataType::Timestamp(TimeUnit::Second, _) => {
                let a = arr.as_any().downcast_ref::<TimestampSecondArray>().unwrap();
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().map(|&s| s.div_euclid(86_400)),
                    date_cache,
                );
            }
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                let a = arr.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().map(|&ms| ms.div_euclid(86_400_000)),
                    date_cache,
                );
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                let a = arr.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().map(|&us| us.div_euclid(86_400_000_000)),
                    date_cache,
                );
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                let a = arr.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
                append_date_days(
                    values,
                    null_bm,
                    base_row,
                    arr,
                    a.values().iter().map(|&ns| ns.div_euclid(86_400_000_000_000)),
                    date_cache,
                );
            }
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => {
                append_arrow_str_or_bin(values, null_bm, base_row, col_name, arr)?;
            }
            other => {
                return Err(DbError::InvalidArgument(format!(
                    "unsupported Arrow type {other:?} for Date column '{col_name}'"
                )));
            }
        },
        (TargetColKind::DateTimeNs, ColAccumulator::Int64 { values, null_bm }) => {
            mark_nulls(null_bm, base_row, arr);
            match arr.data_type() {
                DataType::Timestamp(TimeUnit::Second, _) => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<TimestampSecondArray>()
                        .ok_or_else(|| {
                            DbError::Codec(format!("'{col_name}' TimestampSecondArray downcast"))
                        })?;
                    values.extend(a.values().iter().map(|&s| s.saturating_mul(1_000_000_000)));
                }
                DataType::Timestamp(TimeUnit::Millisecond, _) => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .ok_or_else(|| {
                            DbError::Codec(format!(
                                "'{col_name}' TimestampMillisecondArray downcast"
                            ))
                        })?;
                    values.extend(a.values().iter().map(|&ms| ms.saturating_mul(1_000_000)));
                }
                DataType::Timestamp(TimeUnit::Microsecond, _) => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .ok_or_else(|| {
                            DbError::Codec(format!(
                                "'{col_name}' TimestampMicrosecondArray downcast"
                            ))
                        })?;
                    values.extend(a.values().iter().map(|&us| us.saturating_mul(1_000)));
                }
                DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .ok_or_else(|| {
                            DbError::Codec(format!(
                                "'{col_name}' TimestampNanosecondArray downcast"
                            ))
                        })?;
                    values.extend_from_slice(a.values());
                }
                DataType::Date32 => {
                    let a = arr.as_any().downcast_ref::<Date32Array>().unwrap();
                    values.extend(
                        a.values()
                            .iter()
                            .map(|&d| (d as i64).saturating_mul(86_400_000_000_000)),
                    );
                }
                DataType::Date64 => {
                    let a = arr.as_any().downcast_ref::<Date64Array>().unwrap();
                    values.extend(a.values().iter().map(|&ms| ms.saturating_mul(1_000_000)));
                }
                DataType::Int64 => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| DbError::Codec(format!("'{col_name}' Int64Array downcast")))?;
                    values.extend(a.values().iter().map(|&v| raw_ts_int_to_unix_ns(v)));
                }
                DataType::Int32 => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| DbError::Codec(format!("'{col_name}' Int32Array downcast")))?;
                    values.extend(
                        a.values()
                            .iter()
                            .map(|&s| (s as i64).saturating_mul(1_000_000_000)),
                    );
                }
                DataType::UInt32 => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<UInt32Array>()
                        .ok_or_else(|| {
                            DbError::Codec(format!("'{col_name}' UInt32Array downcast"))
                        })?;
                    values.extend(
                        a.values()
                            .iter()
                            .map(|&s| (s as i64).saturating_mul(1_000_000_000)),
                    );
                }
                DataType::UInt64 => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .ok_or_else(|| {
                            DbError::Codec(format!("'{col_name}' UInt64Array downcast"))
                        })?;
                    values.extend(a.values().iter().map(|&v| raw_ts_int_to_unix_ns(v as i64)));
                }
                other => {
                    return Err(DbError::InvalidArgument(format!(
                        "unsupported Arrow type {other:?} for DateTime column '{col_name}'"
                    )));
                }
            }
            zero_null_i64_slots(values, base_row, arr);
        }
        (TargetColKind::Int64, ColAccumulator::Int64 { values, null_bm }) => {
            mark_nulls(null_bm, base_row, arr);
            match arr.data_type() {
                DataType::Int8 => {
                    let a = arr.as_any().downcast_ref::<Int8Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as i64));
                }
                DataType::Int16 => {
                    let a = arr.as_any().downcast_ref::<Int16Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as i64));
                }
                DataType::Int32 => {
                    let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as i64));
                }
                DataType::Int64 => {
                    let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                    values.extend_from_slice(a.values());
                }
                DataType::UInt8 => {
                    let a = arr.as_any().downcast_ref::<UInt8Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as i64));
                }
                DataType::UInt16 => {
                    let a = arr.as_any().downcast_ref::<UInt16Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as i64));
                }
                DataType::UInt32 => {
                    let a = arr.as_any().downcast_ref::<UInt32Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as i64));
                }
                DataType::UInt64 => {
                    let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as i64));
                }
                DataType::Boolean => {
                    let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
                    for i in 0..a.len() {
                        values.push(if !a.is_null(i) && a.value(i) { 1 } else { 0 });
                    }
                }
                other => {
                    return Err(DbError::InvalidArgument(format!(
                        "unsupported Arrow type {other:?} for integer column '{col_name}'"
                    )));
                }
            }
            zero_null_i64_slots(values, base_row, arr);
        }
        (TargetColKind::Float64, ColAccumulator::Float64 { values, null_bm }) => {
            mark_nulls(null_bm, base_row, arr);
            match arr.data_type() {
                DataType::Float16 => {
                    let a = arr.as_any().downcast_ref::<Float16Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v.to_f64()));
                }
                DataType::Float32 => {
                    let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as f64));
                }
                DataType::Float64 => {
                    let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                    values.extend_from_slice(a.values());
                }
                DataType::Int8 => {
                    let a = arr.as_any().downcast_ref::<Int8Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as f64));
                }
                DataType::Int16 => {
                    let a = arr.as_any().downcast_ref::<Int16Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as f64));
                }
                DataType::Int32 => {
                    let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as f64));
                }
                DataType::Int64 => {
                    let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as f64));
                }
                DataType::UInt8 => {
                    let a = arr.as_any().downcast_ref::<UInt8Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as f64));
                }
                DataType::UInt16 => {
                    let a = arr.as_any().downcast_ref::<UInt16Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as f64));
                }
                DataType::UInt32 => {
                    let a = arr.as_any().downcast_ref::<UInt32Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as f64));
                }
                DataType::UInt64 => {
                    let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
                    values.extend(a.values().iter().map(|&v| v as f64));
                }
                DataType::Decimal128(_, scale) => {
                    let a = arr.as_any().downcast_ref::<Decimal128Array>().unwrap();
                    let factor = 10f64.powi(i32::from(*scale));
                    values.extend(a.values().iter().map(|&v| (v as f64) / factor));
                }
                other => {
                    return Err(DbError::InvalidArgument(format!(
                        "unsupported Arrow type {other:?} for float column '{col_name}'"
                    )));
                }
            }
            zero_null_f64_slots(values, base_row, arr);
        }
        (TargetColKind::Bool, ColAccumulator::Bool { values, null_bm }) => {
            mark_nulls(null_bm, base_row, arr);
            match arr.data_type() {
                DataType::Boolean => {
                    let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
                    if a.null_count() == 0 {
                        for i in 0..a.len() {
                            values.push(a.value(i));
                        }
                    } else {
                        for i in 0..a.len() {
                            values.push(!a.is_null(i) && a.value(i));
                        }
                    }
                }
                DataType::Int8 => {
                    let a = arr.as_any().downcast_ref::<Int8Array>().unwrap();
                    for i in 0..a.len() {
                        values.push(!a.is_null(i) && a.value(i) != 0);
                    }
                }
                DataType::Int16 => {
                    let a = arr.as_any().downcast_ref::<Int16Array>().unwrap();
                    for i in 0..a.len() {
                        values.push(!a.is_null(i) && a.value(i) != 0);
                    }
                }
                DataType::Int32 => {
                    let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
                    for i in 0..a.len() {
                        values.push(!a.is_null(i) && a.value(i) != 0);
                    }
                }
                DataType::Int64 => {
                    let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                    for i in 0..a.len() {
                        values.push(!a.is_null(i) && a.value(i) != 0);
                    }
                }
                DataType::UInt8 => {
                    let a = arr.as_any().downcast_ref::<UInt8Array>().unwrap();
                    for i in 0..a.len() {
                        values.push(!a.is_null(i) && a.value(i) != 0);
                    }
                }
                other => {
                    return Err(DbError::InvalidArgument(format!(
                        "unsupported Arrow type {other:?} for bool column '{col_name}'"
                    )));
                }
            }
        }
        (TargetColKind::Str, ColAccumulator::Str { values, null_bm }) => {
            append_arrow_str_or_bin(values, null_bm, base_row, col_name, arr)?;
        }
        _ => {
            return Err(DbError::Storage(format!(
                "internal accumulator mismatch for column '{col_name}'"
            )));
        }
    }
    Ok(())
}

fn resolve_arrow_col_index(arrow_schema: &Schema, col_name: &str) -> Option<usize> {
    if let Ok(idx) = arrow_schema.index_of(col_name) {
        return Some(idx);
    }
    arrow_schema
        .fields()
        .iter()
        .position(|f| f.name().eq_ignore_ascii_case(col_name))
}

fn read_task_to_columns(
    task: &LoadTask,
    plans: &[ColPlan],
) -> Result<(usize, Vec<(String, BulkColumnInput)>)> {
    let file = File::open(&task.path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| {
        DbError::Storage(format!("open parquet '{}': {e}", task.path.display()))
    })?;
    let arrow_schema = builder.schema();

    let mut matched: Vec<(usize, &ColPlan)> = Vec::with_capacity(plans.len());
    for plan in plans {
        if let Some(idx) = resolve_arrow_col_index(arrow_schema, &plan.table_col) {
            matched.push((idx, plan));
        }
    }
    if matched.is_empty() {
        return Err(DbError::InvalidArgument(format!(
            "parquet '{}' has no columns matching the target table schema",
            task.path.display()
        )));
    }

    let reader = builder
        .with_row_groups(task.row_groups.clone())
        .with_batch_size(PARQUET_READ_BATCH_ROWS)
        .build()
        .map_err(|e| {
            DbError::Storage(format!(
                "build parquet reader '{}': {e}",
                task.path.display()
            ))
        })?;

    let mut accs: Vec<ColAccumulator> = matched
        .iter()
        .map(|(_, p)| ColAccumulator::with_capacity(p.kind, task.expected_rows))
        .collect();
    let mut date_cache: HashMap<i64, String> = HashMap::with_capacity(64);
    let mut row_count: usize = 0;

    for batch_res in reader {
        let batch: RecordBatch = batch_res.map_err(|e| {
            DbError::Storage(format!("read parquet batch '{}': {e}", task.path.display()))
        })?;
        let n = batch.num_rows();
        if n == 0 {
            continue;
        }
        for (&(col_idx, plan), acc) in matched.iter().zip(accs.iter_mut()) {
            let arr = batch.column(col_idx).as_ref();
            append_column_batch(plan, acc, arr, row_count, &mut date_cache)?;
        }
        row_count += n;
    }

    let columns: Vec<(String, BulkColumnInput)> = matched
        .into_iter()
        .zip(accs)
        .map(|((_, p), acc)| (p.table_col.clone(), acc.into_bulk_input()))
        .collect();
    Ok((row_count, columns))
}

/// Stream one or more Parquet files inside `allowed_dir` into an existing custom table
/// using WAL-backed `.ctseg` segment commits and bounded worker RSS.
pub fn copy_parquet_into_table(
    db: &TrajectDb,
    table: &str,
    path: &str,
    allowed_dir: &Path,
) -> Result<usize> {
    let files = discover_parquet_files(Path::new(path), allowed_dir)?;

    let actual_table = db
        .custom_tables()
        .resolve_table_name(table)
        .ok_or_else(|| DbError::NotFound(format!("custom table '{table}' not found")))?;
    let schema = db.custom_tables().describe_table(&actual_table)?;
    let plans = build_col_plans(&schema);

    let tasks = build_load_tasks(&files)?;
    if tasks.is_empty() {
        return Ok(0);
    }

    let default_workers = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(4);
    let workers = (default_workers / 2).clamp(1, 8).min(tasks.len());

    let total_rows = AtomicUsize::new(0);
    if workers <= 1 {
        for task in &tasks {
            let (rc, cols) = read_task_to_columns(task, &plans)?;
            if rc == 0 {
                continue;
            }
            db.custom_tables()
                .ingest_columnar_segment(&actual_table, rc, cols)?;
            total_rows.fetch_add(rc, Ordering::Relaxed);
        }
    } else {
        let next_idx = AtomicUsize::new(0);
        let abort = AtomicBool::new(false);
        let first_err: Mutex<Option<DbError>> = Mutex::new(None);

        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| loop {
                    if abort.load(Ordering::Relaxed) {
                        break;
                    }
                    let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                    if idx >= tasks.len() {
                        break;
                    }
                    let task = &tasks[idx];
                    match read_task_to_columns(task, &plans) {
                        Ok((0, _)) => {}
                        Ok((rc, cols)) => {
                            if let Err(err) = db
                                .custom_tables()
                                .ingest_columnar_segment(&actual_table, rc, cols)
                            {
                                abort.store(true, Ordering::Relaxed);
                                let mut g = first_err.lock().unwrap();
                                if g.is_none() {
                                    *g = Some(err);
                                }
                                break;
                            }
                            total_rows.fetch_add(rc, Ordering::Relaxed);
                        }
                        Err(err) => {
                            abort.store(true, Ordering::Relaxed);
                            let mut g = first_err.lock().unwrap();
                            if g.is_none() {
                                *g = Some(err);
                            }
                            break;
                        }
                    }
                });
            }
        });

        if let Some(err) = first_err.into_inner().unwrap() {
            db.bump_data_generation();
            return Err(err);
        }
    }

    db.bump_data_generation();
    Ok(total_rows.load(Ordering::Relaxed))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        BooleanArray, Date32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
        TimestampSecondArray,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::arrow::ArrowWriter;

    use crate::codec::json::JsonValue;
    use crate::{DbConfig, TrajectDb};

    fn unique_temp_dir(tag: &str) -> std::path::PathBuf {
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "trajectdb_parquet_copy_{tag}_{}_{ts}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_sample_parquet(path: &std::path::Path) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("grp", DataType::Int32, false),
            Field::new("event_date", DataType::Date32, false),
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Second, None),
                false,
            ),
            Field::new("score", DataType::Float64, true),
            Field::new("active", DataType::Boolean, false),
            Field::new("label", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![30, 10, 20, 40])),
                Arc::new(Int32Array::from(vec![2, 1, 1, 2])),
                // 2013-07-01 = 15887 days since 1970-01-01
                Arc::new(Date32Array::from(vec![15887, 15887, 15888, 15889])),
                Arc::new(TimestampSecondArray::from(vec![
                    1_372_636_800,
                    1_372_636_860,
                    1_372_723_200,
                    1_372_809_600,
                ])),
                Arc::new(Float64Array::from(vec![Some(1.5), None, Some(3.25), Some(4.0)])),
                Arc::new(BooleanArray::from(vec![true, false, true, false])),
                Arc::new(StringArray::from(vec![
                    Some("gamma"),
                    Some("alpha"),
                    None,
                    Some("delta"),
                ])),
            ],
        )
        .unwrap();
        let f = std::fs::File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(f, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn copy_parquet_honors_ddl_wal_and_survives_restart() {
        let root = unique_temp_dir("restart");
        let data_dir = root.join("data");
        let copy_dir = root.join("imports");
        std::fs::create_dir_all(&copy_dir).unwrap();
        let pq_path = copy_dir.join("events.parquet");
        write_sample_parquet(&pq_path);

        let mut cfg = DbConfig::new(&data_dir);
        cfg.copy_allowed_dir = Some(copy_dir.clone());

        {
            let db = TrajectDb::open(cfg.clone()).unwrap();
            db.query(
                "CREATE TABLE events ( \
                    id BIGINT NOT NULL, \
                    grp INTEGER NOT NULL, \
                    event_date DATE NOT NULL, \
                    event_time TIMESTAMP NOT NULL, \
                    score DOUBLE, \
                    active BOOLEAN NOT NULL, \
                    label TEXT \
                ) ENGINE = MergeTree ORDER BY (grp, id)",
            )
            .unwrap();

            // Both `FORMAT PARQUET` and `(FORMAT PARQUET)` syntax must work.
            let res = db
                .query(&format!(
                    "COPY events FROM '{}' FORMAT PARQUET",
                    pq_path.display()
                ))
                .unwrap();
            assert_eq!(res.rows.len(), 1);
            assert_eq!(res.rows[0][2], JsonValue::Int(4));

            let res2 = db
                .query(&format!(
                    "COPY events FROM '{}' (FORMAT PARQUET)",
                    pq_path.display()
                ))
                .unwrap();
            assert_eq!(res2.rows[0][2], JsonValue::Int(4));

            // WAL file must exist and contain WAL_OP_COMMIT_SEGMENT frames!
            let wal_path = data_dir.join("custom_tables").join("events.wal");
            assert!(wal_path.exists(), "WAL file must be written on COPY PARQUET");
            assert!(
                std::fs::metadata(&wal_path).unwrap().len() > 8,
                "WAL file must contain segment-commit frames"
            );

            let cnt = db.query("SELECT COUNT(*) FROM events").unwrap();
            assert_eq!(cnt.rows[0][0], JsonValue::Int(8));
        }

        // Reopen fresh from disk: prove WAL + segment durability!
        {
            let db = TrajectDb::open(cfg).unwrap();
            let cnt = db.query("SELECT COUNT(*) FROM events").unwrap();
            assert_eq!(cnt.rows[0][0], JsonValue::Int(8));

            let agg = db
                .query("SELECT MIN(event_date), MAX(event_date), SUM(id) FROM events")
                .unwrap();
            assert_eq!(agg.rows[0][0], JsonValue::String("2013-07-01".into()));
            assert_eq!(agg.rows[0][1], JsonValue::String("2013-07-03".into()));
            assert_eq!(agg.rows[0][2], JsonValue::Int(200));

            let filtered = db
                .query("SELECT COUNT(*) FROM events WHERE grp = 1 AND label = 'alpha'")
                .unwrap();
            assert_eq!(filtered.rows[0][0], JsonValue::Int(2));
        }

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn copy_parquet_wal_crash_recovery_rebuilds_missing_manifest_entry() {
        let root = unique_temp_dir("wal_crash");
        let data_dir = root.join("data");
        let copy_dir = root.join("imports");
        std::fs::create_dir_all(&copy_dir).unwrap();
        let pq_path = copy_dir.join("events.parquet");
        write_sample_parquet(&pq_path);

        let mut cfg = DbConfig::new(&data_dir);
        cfg.copy_allowed_dir = Some(copy_dir.clone());

        {
            let db = TrajectDb::open(cfg.clone()).unwrap();
            db.query(
                "CREATE TABLE events ( \
                    id BIGINT NOT NULL, \
                    grp INTEGER NOT NULL, \
                    event_date DATE NOT NULL, \
                    event_time TIMESTAMP NOT NULL, \
                    score DOUBLE, \
                    active BOOLEAN NOT NULL, \
                    label TEXT \
                ) ENGINE = MergeTree ORDER BY (grp, id)",
            )
            .unwrap();
            db.query(&format!(
                "COPY events FROM '{}' FORMAT PARQUET",
                pq_path.display()
            ))
            .unwrap();
        }

        // Simulate a crash right AFTER `.ctseg` + WAL commit frame were fsynced,
        // BEFORE `manifest.json` was updated with seg_id=1: overwrite manifest.json with empty active_seg_ids.
        let manifest_path = data_dir
            .join("custom_tables")
            .join("events")
            .join("manifest.json");
        std::fs::write(
            &manifest_path,
            r#"{"active_seg_ids":[],"next_seg_id":1,"flushed_through_seq":1,"clean_deduped":true}"#,
        )
        .unwrap();

        // Reopen: WAL replay must recover seg_id=1 from `events.wal` instead of deleting it as an orphan!
        {
            let db = TrajectDb::open(cfg).unwrap();
            let cnt = db.query("SELECT COUNT(*) FROM events").unwrap();
            assert_eq!(cnt.rows[0][0], JsonValue::Int(4));
        }

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn copy_parquet_rejects_path_outside_allowed_dir() {
        let root = unique_temp_dir("sandbox");
        let data_dir = root.join("data");
        let copy_dir = root.join("allowed");
        let outside_dir = root.join("outside");
        std::fs::create_dir_all(&copy_dir).unwrap();
        std::fs::create_dir_all(&outside_dir).unwrap();
        let outside_pq = outside_dir.join("secret.parquet");
        write_sample_parquet(&outside_pq);

        let mut cfg = DbConfig::new(&data_dir);
        cfg.copy_allowed_dir = Some(copy_dir);
        let db = TrajectDb::open(cfg).unwrap();
        db.query("CREATE TABLE events (id BIGINT NOT NULL) ENGINE = MergeTree ORDER BY (id)")
            .unwrap();

        let err = db
            .query(&format!(
                "COPY events FROM '{}' FORMAT PARQUET",
                outside_pq.display()
            ))
            .unwrap_err();
        assert!(
            err.to_string().contains("outside allowed"),
            "unexpected error: {err}"
        );

        let _ = std::fs::remove_dir_all(&root);
    }
}
