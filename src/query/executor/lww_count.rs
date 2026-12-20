//! Bounded-memory, columnar scalar `COUNT()` executor for read-time LWW dedup.
//!
//! When read-time LWW deduplication is active (`lww_read_dedup_needed == true`), routing
//! `SELECT count() FROM spans [WHERE ...]` through the full-span fallback decodes every row
//! payload and charges `512 B + output_text.len()` per span, exhausting the default 256 MiB
//! `max_query_memory_bytes` budget just past 524,288 rows even when the query only needs the
//! winning count.
//!
//! This module computes the exact same LWW-deduplicated count directly from projected columns
//! and shredded attributes (`SA02`), with:
//! - Zero `Span::decode_bin` and zero payload hydration.
//! - Compact copy keys (`(trace_id, span_id, scope_id, raw_sid_id)` — 32 B, zero per-row heap
//!   allocations) with canonical `Span::lww_tenant_scope()`, `_version`/`_peerdb_version`,
//!   `is_deleted`/`_peerdb_is_deleted`, and `Span::raw_span_id()` semantics.
//! - Adaptive radix-partitioned hashing on `(trace_id, span_id)`: runs in a single pass whenever
//!   the distinct key set fits inside half the query memory budget, and splits the hash space on
//!   demand when a tight `max_query_memory_bytes` cap is configured so memory stays strictly
//!   bounded without ever dropping a competing version or double-counting a key.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::time::Instant;

use crate::codec::json::JsonValue;
use crate::engine::BuiltinColumnExtension;
use crate::error::{DbError, Result};
use crate::model::ids::{ATTR_RAW_SPAN_ID, ATTR_RLS_TENANT_SCOPE, SpanId, TraceId};
use crate::model::span::{
    Span, lww_deleted_from_fields, lww_version_from_fields, parse_flexible_bool,
};
use crate::query::ast::{Expr, Literal, SelectItem, SelectStmt};
use crate::query::planner::QueryPlan;
use crate::storage::attr_store::{DecodedAttrColRepr, DecodedAttrColumn};
use crate::storage::columnar_seg::{ColMask, ColumnarSegment};

use super::{
    EvalContext, LWW_ATTR_KEYS, QueryExecutionContext, QueryResult, collect_vec_pred_col_mask,
    compile_vec_pred, default_expr_name, eval_bool, eval_vec_pred_bitmask,
    seg_may_have_raw_id_attrs_fast, span_to_row_with_exts, stmt_references_raw_id_cols,
};

const MEMTABLE_RANK: u32 = u32::MAX;
const SCOPE_KEYS: [&str; 5] = [
    ATTR_RLS_TENANT_SCOPE,
    "project_id",
    "tenant_id",
    "org_id",
    "workspace_id",
];

const FLAG_DELETED: u8 = 1;
const FLAG_KEEP: u8 = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct CompactLwwKey {
    trace_id: TraceId,
    span_id: SpanId,
    scope_id: u32,
    raw_sid_id: u32,
}

#[derive(Clone, Copy)]
struct CompactLwwVal {
    version: u64,
    rank: u32,
    flags: u8,
}

impl CompactLwwVal {
    #[inline]
    fn new(version: u64, deleted: bool, rank: u32, keep: bool) -> Self {
        let mut flags = 0u8;
        if deleted {
            flags |= FLAG_DELETED;
        }
        if keep {
            flags |= FLAG_KEEP;
        }
        Self {
            version,
            rank,
            flags,
        }
    }

    #[inline]
    fn deleted(self) -> bool {
        (self.flags & FLAG_DELETED) != 0
    }

    #[inline]
    fn is_live_match(self) -> bool {
        (self.flags & (FLAG_DELETED | FLAG_KEEP)) == FLAG_KEEP
    }

    #[inline]
    fn replaced_by(self, incoming_ver: u64, incoming_del: bool, incoming_rank: u32) -> bool {
        (incoming_ver, incoming_del, incoming_rank) >= (self.version, self.deleted(), self.rank)
    }
}

/// Conservative accounting per unique key in `dedup` (covers 2x hash table growth overhead).
const ENTRY_ACCOUNT_BYTES: usize = 2 * std::mem::size_of::<(CompactLwwKey, CompactLwwVal)>();

/// Deterministic avalanche hash over `(trace_id, span_id)` alone so every version of a
/// `SpanLwwKey` maps to the same partition regardless of per-partition string interner IDs.
#[inline]
fn hash_trace_span(tid: &TraceId, sid: &SpanId) -> u64 {
    let a = u64::from_le_bytes(tid.0[0..8].try_into().unwrap());
    let b = u64::from_le_bytes(tid.0[8..16].try_into().unwrap());
    let c = u64::from_le_bytes(sid.0);
    let mut x = a ^ b.rotate_left(17) ^ c.rotate_left(31);
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    x
}

/// Per-partition string interner where ID `0` is always reserved for empty / `None`.
struct CompactStringInterner {
    list: Vec<String>,
    map: HashMap<String, u32>,
    bytes: usize,
}

impl CompactStringInterner {
    fn new() -> Self {
        Self {
            list: Vec::new(),
            map: HashMap::new(),
            bytes: 0,
        }
    }

    #[inline]
    fn entry_bytes(s: &str) -> usize {
        2 * s.len() + 2 * std::mem::size_of::<(String, u32)>()
    }

    #[inline]
    fn lookup(&self, s: &str) -> Option<u32> {
        if s.is_empty() {
            return Some(0);
        }
        self.map.get(s).copied()
    }

    #[inline]
    fn extra_bytes_if_new(&self, s: &str) -> usize {
        if s.is_empty() || self.map.contains_key(s) {
            0
        } else {
            Self::entry_bytes(s)
        }
    }

    fn intern_existing_or_new(&mut self, s: &str) -> Result<(u32, usize)> {
        if s.is_empty() {
            return Ok((0, 0));
        }
        if let Some(&id) = self.map.get(s) {
            return Ok((id, 0));
        }
        if self.list.len() >= u32::MAX as usize {
            return Err(DbError::ResourceExhausted(
                "lww count string interner exhausted u32 id space".into(),
            ));
        }
        let id = (self.list.len() as u32) + 1;
        let added = Self::entry_bytes(s);
        let owned = s.to_string();
        self.list.push(owned.clone());
        self.map.insert(owned, id);
        self.bytes = self.bytes.saturating_add(added);
        Ok((id, added))
    }

    #[inline]
    fn get_str(&self, id: u32) -> &str {
        if id == 0 {
            ""
        } else {
            self.list[(id - 1) as usize].as_str()
        }
    }

    fn clear(&mut self) -> usize {
        let freed = self.bytes;
        self.list.clear();
        self.map.clear();
        self.bytes = 0;
        freed
    }
}

/// Segment-local string table where ID `0` is always reserved for empty / `None`.
struct LocalStringTable {
    list: Vec<String>,
    map: HashMap<String, u32>,
}

impl LocalStringTable {
    fn new() -> Self {
        Self {
            list: Vec::new(),
            map: HashMap::new(),
        }
    }

    #[inline]
    fn intern(&mut self, s: &str) -> u32 {
        if s.is_empty() {
            return 0;
        }
        if let Some(&id) = self.map.get(s) {
            return id;
        }
        let id = (self.list.len() as u32) + 1;
        let owned = s.to_string();
        self.list.push(owned.clone());
        self.map.insert(owned, id);
        id
    }

    #[inline]
    fn get(&self, id: u32) -> &str {
        if id == 0 {
            ""
        } else {
            self.list[(id - 1) as usize].as_str()
        }
    }
}

/// RAII guard tracking bytes reserved against `qctx` for this operator.
struct MemReservation<'a> {
    qctx: &'a QueryExecutionContext,
    reserved: usize,
}

impl<'a> MemReservation<'a> {
    fn new(qctx: &'a QueryExecutionContext) -> Self {
        Self { qctx, reserved: 0 }
    }

    #[inline]
    fn reserve(&mut self, bytes: usize) -> Result<()> {
        if bytes > 0 {
            self.qctx.reserve_memory(bytes)?;
            self.reserved = self.reserved.saturating_add(bytes);
        }
        Ok(())
    }

    #[inline]
    fn release(&mut self, bytes: usize) {
        let rel = bytes.min(self.reserved);
        if rel > 0 {
            self.qctx.release_memory(rel);
            self.reserved -= rel;
        }
    }
}

impl Drop for MemReservation<'_> {
    fn drop(&mut self) {
        if self.reserved > 0 {
            self.qctx.release_memory(self.reserved);
            self.reserved = 0;
        }
    }
}

fn compact_interners(
    dedup: &mut HashMap<CompactLwwKey, CompactLwwVal>,
    scope_interner: &mut CompactStringInterner,
    raw_interner: &mut CompactStringInterner,
) -> Result<usize> {
    let mut scope_remap = vec![0u32; scope_interner.list.len() + 1];
    let mut raw_remap = vec![0u32; raw_interner.list.len() + 1];
    let mut new_scope = CompactStringInterner::new();
    let mut new_raw = CompactStringInterner::new();
    let mut new_dedup = HashMap::with_capacity(dedup.len());

    for (mut k, v) in dedup.drain() {
        if k.scope_id != 0 {
            let slot = &mut scope_remap[k.scope_id as usize];
            if *slot == 0 {
                let s = scope_interner.get_str(k.scope_id);
                *slot = new_scope.intern_existing_or_new(s)?.0;
            }
            k.scope_id = *slot;
        }
        if k.raw_sid_id != 0 {
            let slot = &mut raw_remap[k.raw_sid_id as usize];
            if *slot == 0 {
                let s = raw_interner.get_str(k.raw_sid_id);
                *slot = new_raw.intern_existing_or_new(s)?.0;
            }
            k.raw_sid_id = *slot;
        }
        new_dedup.insert(k, v);
    }

    let freed = scope_interner.bytes.saturating_sub(new_scope.bytes)
        + raw_interner.bytes.saturating_sub(new_raw.bytes);
    *dedup = new_dedup;
    *scope_interner = new_scope;
    *raw_interner = new_raw;
    Ok(freed)
}

struct PartitionState<'a> {
    dedup: HashMap<CompactLwwKey, CompactLwwVal>,
    scope_interner: CompactStringInterner,
    raw_interner: CompactStringInterner,
    mem: MemReservation<'a>,
    dedup_bytes: usize,
    part_budget: usize,
    cur_prefix: u64,
    cur_mask: u64,
    queue: VecDeque<(u64, u64)>,
}

impl<'a> PartitionState<'a> {
    fn new(qctx: &'a QueryExecutionContext, part_budget: usize) -> Self {
        Self {
            dedup: HashMap::new(),
            scope_interner: CompactStringInterner::new(),
            raw_interner: CompactStringInterner::new(),
            mem: MemReservation::new(qctx),
            dedup_bytes: 0,
            part_budget,
            cur_prefix: 0,
            cur_mask: 0,
            queue: VecDeque::new(),
        }
    }

    #[inline]
    fn used_bytes(&self) -> usize {
        self.dedup_bytes
            .saturating_add(self.scope_interner.bytes)
            .saturating_add(self.raw_interner.bytes)
    }

    fn clear_partition(&mut self) {
        self.dedup.clear();
        let freed_scope = self.scope_interner.clear();
        let freed_raw = self.raw_interner.clear();
        let total_freed = self
            .dedup_bytes
            .saturating_add(freed_scope)
            .saturating_add(freed_raw);
        self.dedup_bytes = 0;
        self.mem.release(total_freed);
    }

    /// Shrink the active partition by one hash bit, moving the upper half onto `self.queue`.
    /// Returns `false` if the incoming hash `h` moved to the deferred half (caller skips it).
    fn split_one_bit(&mut self, h: u64) -> Result<bool> {
        let Some(new_bit) = self.cur_mask.checked_add(1) else {
            return Err(DbError::ResourceExhausted(format!(
                "query exceeded max_query_memory_bytes budget ({} bytes)",
                self.mem.qctx.max_memory_bytes
            )));
        };
        if new_bit == 0 {
            return Err(DbError::ResourceExhausted(format!(
                "query exceeded max_query_memory_bytes budget ({} bytes)",
                self.mem.qctx.max_memory_bytes
            )));
        }
        let new_mask = self.cur_mask | new_bit;
        self.queue.push_back((self.cur_prefix | new_bit, new_mask));
        self.cur_mask = new_mask;

        let before = self.dedup.len();
        let keep_prefix = self.cur_prefix;
        let keep_mask = self.cur_mask;
        self.dedup
            .retain(|k, _| (hash_trace_span(&k.trace_id, &k.span_id) & keep_mask) == keep_prefix);
        let dropped = before.saturating_sub(self.dedup.len());
        if dropped > 0 {
            let freed = dropped.saturating_mul(ENTRY_ACCOUNT_BYTES);
            self.dedup_bytes = self.dedup_bytes.saturating_sub(freed);
            self.mem.release(freed);
            self.dedup.shrink_to_fit();
        }
        if self.part_budget > 0
            && self.scope_interner.bytes.saturating_add(self.raw_interner.bytes)
                > self.part_budget / 4
        {
            let freed_intern = compact_interners(
                &mut self.dedup,
                &mut self.scope_interner,
                &mut self.raw_interner,
            )?;
            self.mem.release(freed_intern);
        }
        Ok((h & self.cur_mask) == self.cur_prefix)
    }

    #[allow(clippy::too_many_arguments)]
    fn insert(
        &mut self,
        tid: TraceId,
        sid: SpanId,
        h: u64,
        scope_str: &str,
        raw_str: &str,
        version: u64,
        deleted: bool,
        rank: u32,
        keep: bool,
    ) -> Result<()> {
        if (h & self.cur_mask) != self.cur_prefix {
            return Ok(());
        }

        // Fast update path when both strings and the full key already exist (zero allocations).
        if let (Some(scope_id), Some(raw_sid_id)) = (
            self.scope_interner.lookup(scope_str),
            self.raw_interner.lookup(raw_str),
        ) {
            let key = CompactLwwKey {
                trace_id: tid,
                span_id: sid,
                scope_id,
                raw_sid_id,
            };
            if let Some(cur) = self.dedup.get_mut(&key) {
                if cur.replaced_by(version, deleted, rank) {
                    *cur = CompactLwwVal::new(version, deleted, rank, keep);
                }
                return Ok(());
            }
        }

        // A new key (and possibly new interned strings) is needed: split while over partition cap.
        let enforce_part_cap = self.mem.qctx.max_memory_bytes > 0;
        if enforce_part_cap {
            loop {
                let extra_scope = self.scope_interner.extra_bytes_if_new(scope_str);
                let extra_raw = self.raw_interner.extra_bytes_if_new(raw_str);
                let needed = ENTRY_ACCOUNT_BYTES
                    .saturating_add(extra_scope)
                    .saturating_add(extra_raw);
                if self.dedup.is_empty() || self.used_bytes().saturating_add(needed) <= self.part_budget
                {
                    break;
                }
                if !self.split_one_bit(h)? {
                    return Ok(());
                }
            }
        }

        // Check if this single key+strings can fit in the query budget at all (e.g. budget = 1 B).
        let extra_scope = self.scope_interner.extra_bytes_if_new(scope_str);
        let extra_raw = self.raw_interner.extra_bytes_if_new(raw_str);
        let needed = ENTRY_ACCOUNT_BYTES
            .saturating_add(extra_scope)
            .saturating_add(extra_raw);
        self.mem.reserve(needed)?;

        // Re-intern after any potential split/compaction.
        let (scope_id, actual_scope) = self.scope_interner.intern_existing_or_new(scope_str)?;
        let (raw_sid_id, actual_raw) = self.raw_interner.intern_existing_or_new(raw_str)?;
        let key = CompactLwwKey {
            trace_id: tid,
            span_id: sid,
            scope_id,
            raw_sid_id,
        };
        if let Some(cur) = self.dedup.get_mut(&key) {
            if cur.replaced_by(version, deleted, rank) {
                *cur = CompactLwwVal::new(version, deleted, rank, keep);
            }
            // Key was already present; release the speculative reservation.
            let unused = needed
                .saturating_sub(actual_scope)
                .saturating_sub(actual_raw);
            self.mem.release(unused);
        } else {
            self.dedup
                .insert(key, CompactLwwVal::new(version, deleted, rank, keep));
            self.dedup_bytes = self.dedup_bytes.saturating_add(ENTRY_ACCOUNT_BYTES);
            let actual_total = ENTRY_ACCOUNT_BYTES
                .saturating_add(actual_scope)
                .saturating_add(actual_raw);
            if needed > actual_total {
                self.mem.release(needed - actual_total);
            }
        }
        Ok(())
    }
}

/// Returns the output column label when `stmt` is a plain scalar `COUNT()` / `COUNT(*)` /
/// `COUNT(<non-null literal>)` with no grouping, ordering, HAVING, DISTINCT, LIMIT 0, or OFFSET.
fn is_scalar_lww_count_stmt(stmt: &SelectStmt) -> Option<String> {
    if !stmt.group_by.is_empty()
        || !stmt.group_by_exprs.is_empty()
        || stmt.having.is_some()
        || stmt.distinct
        || stmt.with_rollup
        || stmt.limit_by.is_some()
        || !stmt.order_by.is_empty()
        || stmt.offset != 0
        || stmt.limit.is_some_and(|l| l == 0)
        || stmt.projections.len() != 1
    {
        return None;
    }
    let SelectItem::Expr { expr, alias } = &stmt.projections[0] else {
        return None;
    };
    let Expr::Function { name, args } = expr else {
        return None;
    };
    if !name.eq_ignore_ascii_case("COUNT") {
        return None;
    }
    let counts_all_rows = args.is_empty()
        || (args.len() == 1
            && (matches!(&args[0], Expr::Column(c) if c == "*")
                || matches!(&args[0], Expr::Literal(l) if !matches!(l, Literal::Null))));
    if !counts_all_rows {
        return None;
    }
    Some(alias.clone().unwrap_or_else(|| default_expr_name(expr)))
}

fn fill_scope_col(
    col: &DecodedAttrColumn,
    allow_int: bool,
    n: usize,
    seg: &ColumnarSegment,
    has_del: bool,
    table: &mut LocalStringTable,
    out: &mut [u32],
) {
    match &col.repr {
        DecodedAttrColRepr::Empty => {}
        DecodedAttrColRepr::DictStr {
            row_ids,
            dict,
            val_ids,
        } => {
            let mapped: Vec<u32> = dict.iter().map(|s| table.intern(s.trim())).collect();
            for (&r, &vid) in row_ids.iter().zip(val_ids.iter()) {
                let ri = r as usize;
                if ri < n && out[ri] == 0 && !(has_del && seg.is_row_deleted(ri)) {
                    let id = mapped.get(vid as usize).copied().unwrap_or(0);
                    if id != 0 {
                        out[ri] = id;
                    }
                }
            }
        }
        DecodedAttrColRepr::DictStrRle {
            row_ids,
            dict,
            run_ids,
            run_ends,
        } => {
            let mapped: Vec<u32> = dict.iter().map(|s| table.intern(s.trim())).collect();
            let mut ps = 0usize;
            for (&vid, &pe_u32) in run_ids.iter().zip(run_ends.iter()) {
                let pe = (pe_u32 as usize).min(row_ids.len());
                let id = mapped.get(vid as usize).copied().unwrap_or(0);
                if id != 0 {
                    for &r in &row_ids[ps..pe] {
                        let ri = r as usize;
                        if ri < n && out[ri] == 0 && !(has_del && seg.is_row_deleted(ri)) {
                            out[ri] = id;
                        }
                    }
                }
                ps = pe;
            }
        }
        DecodedAttrColRepr::DirectStr { row_ids, vals } => {
            for (&r, val) in row_ids.iter().zip(vals.iter()) {
                let ri = r as usize;
                if ri < n && out[ri] == 0 && !(has_del && seg.is_row_deleted(ri)) {
                    let trimmed = val.trim();
                    if !trimmed.is_empty() {
                        out[ri] = table.intern(trimmed);
                    }
                }
            }
        }
        DecodedAttrColRepr::FsstStr { row_ids, col: fcol } => {
            for (pos, &r) in row_ids.iter().enumerate() {
                let ri = r as usize;
                if ri < n && out[ri] == 0 && !(has_del && seg.is_row_deleted(ri)) {
                    let s = fcol.decompress_slice_to_string(fcol.compressed_slice(pos));
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        out[ri] = table.intern(trimmed);
                    }
                }
            }
        }
        DecodedAttrColRepr::Ints { row_ids, vals } if allow_int => {
            for (&r, &val) in row_ids.iter().zip(vals.iter()) {
                let ri = r as usize;
                if ri < n && out[ri] == 0 && !(has_del && seg.is_row_deleted(ri)) {
                    out[ri] = table.intern(&val.to_string());
                }
            }
        }
        DecodedAttrColRepr::Ints { .. }
        | DecodedAttrColRepr::Floats { .. }
        | DecodedAttrColRepr::Bools { .. } => {}
        DecodedAttrColRepr::Map(map) => {
            for (&r, v) in map {
                let ri = r as usize;
                if ri < n && out[ri] == 0 && !(has_del && seg.is_row_deleted(ri)) {
                    match v {
                        JsonValue::String(s) => {
                            let trimmed = s.trim();
                            if !trimmed.is_empty() {
                                out[ri] = table.intern(trimmed);
                            }
                        }
                        JsonValue::Int(i) if allow_int => {
                            out[ri] = table.intern(&i.to_string());
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

fn fill_raw_sid_col(
    col: &DecodedAttrColumn,
    n: usize,
    seg: &ColumnarSegment,
    has_del: bool,
    table: &mut LocalStringTable,
    out: &mut [u32],
) {
    match &col.repr {
        DecodedAttrColRepr::DictStr {
            row_ids,
            dict,
            val_ids,
        } => {
            let mapped: Vec<u32> = dict.iter().map(|s| table.intern(s)).collect();
            for (&r, &vid) in row_ids.iter().zip(val_ids.iter()) {
                let ri = r as usize;
                if ri < n && !(has_del && seg.is_row_deleted(ri)) {
                    out[ri] = mapped.get(vid as usize).copied().unwrap_or(0);
                }
            }
        }
        DecodedAttrColRepr::DictStrRle {
            row_ids,
            dict,
            run_ids,
            run_ends,
        } => {
            let mapped: Vec<u32> = dict.iter().map(|s| table.intern(s)).collect();
            let mut ps = 0usize;
            for (&vid, &pe_u32) in run_ids.iter().zip(run_ends.iter()) {
                let pe = (pe_u32 as usize).min(row_ids.len());
                let id = mapped.get(vid as usize).copied().unwrap_or(0);
                if id != 0 {
                    for &r in &row_ids[ps..pe] {
                        let ri = r as usize;
                        if ri < n && !(has_del && seg.is_row_deleted(ri)) {
                            out[ri] = id;
                        }
                    }
                }
                ps = pe;
            }
        }
        DecodedAttrColRepr::DirectStr { row_ids, vals } => {
            for (&r, val) in row_ids.iter().zip(vals.iter()) {
                let ri = r as usize;
                if ri < n && !val.is_empty() && !(has_del && seg.is_row_deleted(ri)) {
                    out[ri] = table.intern(val);
                }
            }
        }
        DecodedAttrColRepr::FsstStr { row_ids, col: fcol } => {
            for (pos, &r) in row_ids.iter().enumerate() {
                let ri = r as usize;
                if ri < n && !(has_del && seg.is_row_deleted(ri)) {
                    let s = fcol.decompress_slice_to_string(fcol.compressed_slice(pos));
                    if !s.is_empty() {
                        out[ri] = table.intern(&s);
                    }
                }
            }
        }
        DecodedAttrColRepr::Map(map) => {
            for (&r, v) in map {
                let ri = r as usize;
                if ri < n
                    && !(has_del && seg.is_row_deleted(ri))
                    && let JsonValue::String(s) = v
                    && !s.is_empty()
                {
                    out[ri] = table.intern(s);
                }
            }
        }
        DecodedAttrColRepr::Empty
        | DecodedAttrColRepr::Ints { .. }
        | DecodedAttrColRepr::Floats { .. }
        | DecodedAttrColRepr::Bools { .. } => {}
    }
}

fn fill_version_col(col: &DecodedAttrColumn, n: usize, out: &mut [u64]) {
    match &col.repr {
        DecodedAttrColRepr::Empty => {}
        DecodedAttrColRepr::Ints { row_ids, vals } => {
            for (&r, &v) in row_ids.iter().zip(vals.iter()) {
                let ri = r as usize;
                if ri < n {
                    out[ri] = if v >= 0 { v as u64 } else { 0 };
                }
            }
        }
        DecodedAttrColRepr::Floats { row_ids, vals } => {
            for (&r, &v) in row_ids.iter().zip(vals.iter()) {
                let ri = r as usize;
                if ri < n {
                    out[ri] = if v.is_finite() && v >= 0.0 {
                        v as u64
                    } else {
                        0
                    };
                }
            }
        }
        DecodedAttrColRepr::DictStr {
            row_ids,
            dict,
            val_ids,
        } => {
            let parsed: Vec<u64> = dict
                .iter()
                .map(|s| s.trim().parse::<u64>().unwrap_or(0))
                .collect();
            for (&r, &vid) in row_ids.iter().zip(val_ids.iter()) {
                let ri = r as usize;
                if ri < n {
                    out[ri] = parsed.get(vid as usize).copied().unwrap_or(0);
                }
            }
        }
        DecodedAttrColRepr::DictStrRle {
            row_ids,
            dict,
            run_ids,
            run_ends,
        } => {
            let parsed: Vec<u64> = dict
                .iter()
                .map(|s| s.trim().parse::<u64>().unwrap_or(0))
                .collect();
            let mut ps = 0usize;
            for (&vid, &pe_u32) in run_ids.iter().zip(run_ends.iter()) {
                let pe = (pe_u32 as usize).min(row_ids.len());
                let v = parsed.get(vid as usize).copied().unwrap_or(0);
                for &r in &row_ids[ps..pe] {
                    let ri = r as usize;
                    if ri < n {
                        out[ri] = v;
                    }
                }
                ps = pe;
            }
        }
        DecodedAttrColRepr::DirectStr { row_ids, vals } => {
            for (&r, s) in row_ids.iter().zip(vals.iter()) {
                let ri = r as usize;
                if ri < n {
                    out[ri] = s.trim().parse::<u64>().unwrap_or(0);
                }
            }
        }
        DecodedAttrColRepr::FsstStr { row_ids, col: fcol } => {
            for (pos, &r) in row_ids.iter().enumerate() {
                let ri = r as usize;
                if ri < n {
                    let s = fcol.decompress_slice_to_string(fcol.compressed_slice(pos));
                    out[ri] = s.trim().parse::<u64>().unwrap_or(0);
                }
            }
        }
        DecodedAttrColRepr::Bools { row_ids, .. } => {
            for &r in row_ids {
                let ri = r as usize;
                if ri < n {
                    out[ri] = 0;
                }
            }
        }
        DecodedAttrColRepr::Map(map) => {
            for (&r, v) in map {
                let ri = r as usize;
                if ri < n && !matches!(v, JsonValue::Null) {
                    out[ri] = lww_version_from_fields(Some(v), None);
                }
            }
        }
    }
}

fn fill_deleted_col(col: &DecodedAttrColumn, n: usize, out: &mut [bool]) {
    match &col.repr {
        DecodedAttrColRepr::Empty => {}
        DecodedAttrColRepr::Bools { row_ids, vals } => {
            for (&r, &v) in row_ids.iter().zip(vals.iter()) {
                let ri = r as usize;
                if ri < n {
                    out[ri] = v;
                }
            }
        }
        DecodedAttrColRepr::Ints { row_ids, vals } => {
            for (&r, &v) in row_ids.iter().zip(vals.iter()) {
                let ri = r as usize;
                if ri < n {
                    out[ri] = v != 0;
                }
            }
        }
        DecodedAttrColRepr::Floats { row_ids, vals } => {
            for (&r, &v) in row_ids.iter().zip(vals.iter()) {
                let ri = r as usize;
                if ri < n {
                    out[ri] = v.is_finite() && v != 0.0;
                }
            }
        }
        DecodedAttrColRepr::DictStr {
            row_ids,
            dict,
            val_ids,
        } => {
            let parsed: Vec<bool> = dict
                .iter()
                .map(|s| {
                    parse_flexible_bool(&JsonValue::String(s.clone())).unwrap_or(false)
                })
                .collect();
            for (&r, &vid) in row_ids.iter().zip(val_ids.iter()) {
                let ri = r as usize;
                if ri < n {
                    out[ri] = parsed.get(vid as usize).copied().unwrap_or(false);
                }
            }
        }
        DecodedAttrColRepr::DictStrRle {
            row_ids,
            dict,
            run_ids,
            run_ends,
        } => {
            let parsed: Vec<bool> = dict
                .iter()
                .map(|s| {
                    parse_flexible_bool(&JsonValue::String(s.clone())).unwrap_or(false)
                })
                .collect();
            let mut ps = 0usize;
            for (&vid, &pe_u32) in run_ids.iter().zip(run_ends.iter()) {
                let pe = (pe_u32 as usize).min(row_ids.len());
                let v = parsed.get(vid as usize).copied().unwrap_or(false);
                for &r in &row_ids[ps..pe] {
                    let ri = r as usize;
                    if ri < n {
                        out[ri] = v;
                    }
                }
                ps = pe;
            }
        }
        DecodedAttrColRepr::DirectStr { row_ids, vals } => {
            for (&r, s) in row_ids.iter().zip(vals.iter()) {
                let ri = r as usize;
                if ri < n {
                    out[ri] = lww_deleted_from_fields(Some(&JsonValue::String(s.clone())), None);
                }
            }
        }
        DecodedAttrColRepr::FsstStr { row_ids, col: fcol } => {
            for (pos, &r) in row_ids.iter().enumerate() {
                let ri = r as usize;
                if ri < n {
                    let s = fcol.decompress_slice_to_string(fcol.compressed_slice(pos));
                    out[ri] = lww_deleted_from_fields(Some(&JsonValue::String(s)), None);
                }
            }
        }
        DecodedAttrColRepr::Map(map) => {
            for (&r, v) in map {
                let ri = r as usize;
                if ri < n && !matches!(v, JsonValue::Null) {
                    out[ri] = lww_deleted_from_fields(Some(v), None);
                }
            }
        }
    }
}

/// Exact bounded-memory columnar executor for scalar `COUNT()` / `COUNT(*)` / `COUNT(1)` on
/// `spans` when read-time LWW deduplication is active. Returns `Ok(None)` when the query must
/// fall back to the full-span path.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_lww_fast_count(
    stmt: &SelectStmt,
    segs: &[Arc<ColumnarSegment>],
    memtable: &[Arc<Span>],
    span_extensions: &[BuiltinColumnExtension],
    raw_id_bloom_hit: bool,
    ctx: &EvalContext,
    plan: &QueryPlan,
    start: Instant,
    qctx: &QueryExecutionContext,
) -> Result<Option<QueryResult>> {
    let Some(col_name) = is_scalar_lww_count_stmt(stmt) else {
        return Ok(None);
    };
    if segs.len() >= MEMTABLE_RANK as usize || segs.iter().any(|s| s.is_cold_remote()) {
        return Ok(None);
    }
    if stmt.where_clause.is_some() && raw_id_bloom_hit && stmt_references_raw_id_cols(stmt) {
        return Ok(None);
    }

    let mut filter_attrs = Vec::new();
    let pred = if let Some(ref w) = stmt.where_clause {
        let Some(p) = compile_vec_pred(w, &mut filter_attrs, Some(ctx)) else {
            if let Some(err) = ctx.take_eval_error() {
                return Err(err);
            }
            return Ok(None);
        };
        if let Some(err) = ctx.take_eval_error() {
            return Err(err);
        }
        Some(p)
    } else {
        None
    };

    // Bail out if any WHERE attribute may require full-span hydration on any segment.
    if !filter_attrs.is_empty()
        && segs.iter().any(|seg| {
            filter_attrs
                .iter()
                .any(|k| seg.attr_requires_fast_path_fallback(k))
        })
    {
        return Ok(None);
    }

    let mut col_mask = ColMask::default();
    col_mask.add(ColMask::TRACE_ID);
    col_mask.add(ColMask::SPAN_ID);
    if let Some(ref p) = pred {
        collect_vec_pred_col_mask(p, &mut col_mask);
    }

    // Sort segments by `segment_id ASC` so `seg_rank` matches `insert_span_lww` tie-breaking.
    let mut ordered_segs: Vec<&ColumnarSegment> = segs.iter().map(Arc::as_ref).collect();
    ordered_segs.sort_by_key(|s| s.zonemap.segment_id);

    let lww_key_vec: Vec<String> = LWW_ATTR_KEYS.iter().map(|s| (*s).to_string()).collect();
    let scope_key_vec: Vec<String> = SCOPE_KEYS.iter().map(|s| (*s).to_string()).collect();
    let raw_key_vec: Vec<String> = vec![ATTR_RAW_SPAN_ID.to_string()];

    // Reserve at most half of the remaining query memory budget for the dedup table + interners.
    let part_budget = if qctx.max_memory_bytes > 0 {
        let used = qctx.used_bytes.load(AtomicOrdering::Relaxed);
        qctx.max_memory_bytes.saturating_sub(used) / 2
    } else {
        0
    };

    let mut state = PartitionState::new(qctx, part_budget);
    state.queue.push_back((0, 0));
    let mut total_count = 0u64;

    while let Some((prefix, mask)) = state.queue.pop_front() {
        state.clear_partition();
        state.cur_prefix = prefix;
        state.cur_mask = mask;

        for (seg_idx, &seg) in ordered_segs.iter().enumerate() {
            qctx.check()?;
            let n = seg.zonemap.row_count as usize;
            if n == 0 || seg.live_row_count() == 0 {
                continue;
            }
            let has_del = seg.deleted_row_count() > 0;
            let seg_rank = seg_idx as u32;

            let proj = seg.read_projected_columns(col_mask)?;
            let (Some(tids), Some(sids)) = (proj.trace_ids.as_deref(), proj.span_ids.as_deref())
            else {
                return Ok(None);
            };
            let n = n.min(tids.len()).min(sids.len());

            // Pre-skip segments with zero live rows in the active hash partition.
            if state.cur_mask != 0 {
                let mut any_in_part = false;
                for ri in 0..n {
                    if has_del && seg.is_row_deleted(ri) {
                        continue;
                    }
                    if (hash_trace_span(&tids[ri], &sids[ri]) & state.cur_mask) == state.cur_prefix
                    {
                        any_in_part = true;
                        break;
                    }
                }
                if !any_in_part {
                    continue;
                }
            }

            let keep_mask: Option<Vec<u64>> = if let Some(ref vp) = pred {
                let shredded = if filter_attrs.is_empty() {
                    HashMap::new()
                } else {
                    seg.read_shredded_attributes_cached(&filter_attrs)?
                };
                Some(eval_vec_pred_bitmask(vp, seg, &proj, &shredded, n))
            } else {
                None
            };

            let seg_has_lww = super::seg_may_have_lww_attrs_fast(seg)
                && !matches!(seg.has_any_shredded_attr_key(&LWW_ATTR_KEYS), Ok(Some(false)));
            let mut versions: Option<Vec<u64>> = None;
            let mut deleted: Option<Vec<bool>> = None;
            if seg_has_lww {
                let lww_cols = seg.read_shredded_attributes_cached(&lww_key_vec)?;
                if lww_cols.contains_key("_version") || lww_cols.contains_key("_peerdb_version") {
                    let mut vs = vec![0u64; n];
                    if let Some(col_pver) = lww_cols.get("_peerdb_version") {
                        fill_version_col(col_pver, n, &mut vs);
                    }
                    if let Some(col_ver) = lww_cols.get("_version") {
                        fill_version_col(col_ver, n, &mut vs);
                    }
                    versions = Some(vs);
                }
                if lww_cols.contains_key("is_deleted")
                    || lww_cols.contains_key("_peerdb_is_deleted")
                {
                    let mut ds = vec![false; n];
                    if let Some(col_pdel) = lww_cols.get("_peerdb_is_deleted") {
                        fill_deleted_col(col_pdel, n, &mut ds);
                    }
                    if let Some(col_del) = lww_cols.get("is_deleted") {
                        fill_deleted_col(col_del, n, &mut ds);
                    }
                    deleted = Some(ds);
                }
            }

            let mut seg_scopes = LocalStringTable::new();
            let mut row_scope_ids: Option<Vec<u32>> = None;
            if !matches!(seg.has_any_shredded_attr_key(&SCOPE_KEYS), Ok(Some(false))) {
                let scope_cols = seg.read_shredded_attributes_cached(&scope_key_vec)?;
                if !scope_cols.is_empty() {
                    let mut ids = vec![0u32; n];
                    for &k in &SCOPE_KEYS {
                        if let Some(col) = scope_cols.get(k) {
                            fill_scope_col(
                                col,
                                k != ATTR_RLS_TENANT_SCOPE,
                                n,
                                seg,
                                has_del,
                                &mut seg_scopes,
                                &mut ids,
                            );
                        }
                    }
                    row_scope_ids = Some(ids);
                }
            }

            let mut seg_raws = LocalStringTable::new();
            let mut row_raw_ids: Option<Vec<u32>> = None;
            if seg_may_have_raw_id_attrs_fast(seg)
                && !matches!(
                    seg.has_any_shredded_attr_key(&[ATTR_RAW_SPAN_ID]),
                    Ok(Some(false))
                )
            {
                let raw_cols = seg.read_shredded_attributes_cached(&raw_key_vec)?;
                if let Some(col) = raw_cols.get(ATTR_RAW_SPAN_ID) {
                    let mut ids = vec![0u32; n];
                    fill_raw_sid_col(col, n, seg, has_del, &mut seg_raws, &mut ids);
                    row_raw_ids = Some(ids);
                }
            }

            for ri in 0..n {
                if (ri & 4095) == 0 {
                    qctx.check()?;
                }
                if has_del && seg.is_row_deleted(ri) {
                    continue;
                }
                let tid = tids[ri];
                let sid = sids[ri];
                let h = hash_trace_span(&tid, &sid);
                if (h & state.cur_mask) != state.cur_prefix {
                    continue;
                }
                let keep = keep_mask
                    .as_deref()
                    .is_none_or(|m| ((m[ri >> 6] >> (ri & 63)) & 1) != 0);
                let ver = versions.as_deref().map_or(0, |v| v[ri]);
                let del = deleted.as_deref().is_some_and(|d| d[ri]);
                let scope_str = row_scope_ids
                    .as_deref()
                    .map_or("", |ids| seg_scopes.get(ids[ri]));
                let raw_str = row_raw_ids
                    .as_deref()
                    .map_or("", |ids| seg_raws.get(ids[ri]));
                state.insert(tid, sid, h, scope_str, raw_str, ver, del, seg_rank, keep)?;
            }
        }

        for sp in memtable {
            qctx.check()?;
            if let Some(ref tid) = plan.hints.trace_id
                && sp.trace_id != *tid
            {
                continue;
            }
            let h = hash_trace_span(&sp.trace_id, &sp.span_id);
            if (h & state.cur_mask) != state.cur_prefix {
                continue;
            }
            let keep = stmt.where_clause.as_ref().is_none_or(|w| {
                eval_bool(w, &span_to_row_with_exts(sp, span_extensions), ctx)
            });
            if let Some(err) = ctx.take_eval_error() {
                return Err(err);
            }
            let scope = sp.lww_tenant_scope();
            let raw_sid = sp.raw_span_id().unwrap_or("");
            state.insert(
                sp.trace_id,
                sp.span_id,
                h,
                &scope,
                raw_sid,
                sp.lww_version(),
                sp.is_lww_deleted(),
                MEMTABLE_RANK,
                keep,
            )?;
        }

        total_count += state.dedup.values().filter(|v| v.is_live_match()).count() as u64;
        state.clear_partition();
    }

    Ok(Some(QueryResult {
        columns: vec![col_name],
        rows: vec![vec![JsonValue::Int(total_count as i64)]],
        elapsed_ms: start.elapsed().as_secs_f64() * 1000.0,
        segments_scanned: ordered_segs.len(),
        segments_pruned: plan.segments_total.saturating_sub(ordered_segs.len()),
        text_output: None,
        extra_json: None,
    }))
}
