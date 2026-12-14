//! Resolve SIMILAR_TO against the same snapshot and predicate scope as the SELECT.

use std::collections::BinaryHeap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::{
    BuiltinColumnExtension, EvalContext, FastHashMap, QueryExecutionContext, RlsPolicy, RowMap,
    VecPred, collect_col_refs_deep_expr, collect_vec_pred_col_mask, compile_vec_pred, eval_bool,
    eval_vec_pred_bitmask, eval_vec_pred_span, row_satisfies_rls, span_to_row_with_exts,
    vec_pred_has_unindexed_attr,
};
use crate::codec::json::JsonValue;
use crate::engine::{sketchable_kind, span_sketch_text};
use crate::error::{DbError, Result};
use crate::model::ids::{SpanId, TraceId};
use crate::model::span::Span;
use crate::query::ast::{BinOp, Expr};
use crate::query::simd::simd_dot_f32;
use crate::storage::columnar_seg::{ColMask, ColumnarSegment};
use crate::storage::merkle_dag::MerkleReadHandle;
use crate::storage::vector::{embed_text_sketch, embed_text_sketch_into};

mod sketch_cache;
use sketch_cache::Source;

// Internal only. Never qualify this field or include it in SQL projections.
pub(super) const ROW_SCORES: &str = "__tdb_\0similarity_scores";

type Key = (TraceId, SpanId);
// Key, distance, bucket padding and hash table control bytes.
const DISTANCE_ENTRY_BYTES: usize = 48;

struct Predicate {
    query: Vec<f32>,
    k: usize,
    filter: Option<Expr>,
    best: BinaryHeap<(u32, Key)>,
    // Span top-k keeps only keys in the heap. Trace rollups collect one
    // minimum per trace before filtering the aggregate rows.
    distances: FastHashMap<Key, u32>,
}

impl Predicate {
    fn distance(&self, vector: &[f32]) -> u32 {
        // The query sketch is normalized; explicit span embeddings need not be.
        let norm = simd_dot_f32(vector, vector).sqrt();
        let cosine = if norm > 0.0 && norm.is_finite() {
            (simd_dot_f32(&self.query, vector) / norm).clamp(-1.0, 1.0)
        } else {
            0.0
        };
        // Non-negative finite cosine distances have the same ordering as their bits.
        (1.0 - cosine).to_bits()
    }

    fn record(&mut self, key: Key, vector: &[f32], qctx: &QueryExecutionContext) -> Result<()> {
        let d = self.distance(vector);
        let before = self.distances.capacity();
        let best = self.distances.entry(key).or_insert(d);
        *best = (*best).min(d);
        let growth = self.distances.capacity() - before;
        if growth != 0 {
            qctx.reserve_memory(growth * DISTANCE_ENTRY_BYTES)?;
        }
        Ok(())
    }

    fn offer(&mut self, key: Key, distance: u32) {
        // The cutoff only improves, so evicted keys do not need a seen set.
        if self.best.len() == self.k && self.best.peek().is_some_and(|&w| (distance, key) >= w) {
            return;
        }
        if let Some(&old) = self.distances.get(&key) {
            if old <= distance {
                return;
            }
            // Only a repeated key with a different, closer payload needs repair.
            self.best.retain(|&(_, k)| k != key);
        } else if self.best.len() == self.k
            && let Some(&(_, worst)) = self.best.peek()
        {
            self.distances.remove(&worst);
        }
        self.distances.insert(key, distance);
        self.offer_unique(key, distance);
    }

    fn offer_unique(&mut self, key: Key, distance: u32) {
        let hit = (distance, key);
        if self.best.len() < self.k {
            self.best.push(hit);
        } else if let Some(mut worst) = self.best.peek_mut()
            && hit < *worst
        {
            *worst = hit;
        }
    }
}

pub(super) struct Ranking {
    predicates: Vec<Predicate>,
    prefilter: Option<Expr>,
    pending_bytes: usize,
    scratch: Scratch,
}

struct Scratch {
    auto_sketch: bool,
    input_errors: Arc<AtomicU64>,
    cache_budget: usize,
    sketch: Vec<f32>,
    text: String,
    bigram: String,
}

impl Ranking {
    pub(super) fn new(w: &mut Expr, db: &crate::engine::DbInner) -> Result<Self> {
        let dim = db
            .indexes
            .read()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?
            .vector
            .dim();
        let mut predicates = Vec::new();
        let prefilter = bind(w, dim, &mut predicates);
        Ok(Self {
            predicates,
            prefilter,
            pending_bytes: 0,
            scratch: Scratch {
                auto_sketch: db.config.auto_sketch_embeddings,
                input_errors: Arc::clone(&db.sketch_input_errors_total),
                cache_budget: sketch_cache::SCAN_BUDGET,
                sketch: vec![0.0; dim],
                text: String::new(),
                bigram: String::new(),
            },
        })
    }

    /// Keep the original boolean expression for the final membership test. Only
    /// independent, necessary conjuncts may be pushed down while hits are unknown.
    pub(super) fn defer(&mut self, clause: &mut Option<Expr>) -> Option<Expr> {
        std::mem::replace(clause, self.prefilter.take())
    }
}

impl Scratch {
    fn vector<'a>(
        &'a mut self,
        sp: &'a Span,
        mh: Option<&MerkleReadHandle>,
        dest: Option<&'a mut [f32]>,
        qctx: &QueryExecutionContext,
    ) -> Result<Option<&'a [f32]>> {
        if let Some(v) = &sp.embedding {
            if v.len() != self.sketch.len() {
                return Ok(None);
            }
            if let Some(out) = dest {
                out.copy_from_slice(v);
            }
            return Ok(Some(v));
        }
        if !self.auto_sketch {
            return Ok(None);
        }
        // A broken optional reference invalidates only this candidate, but a
        // budget, cancellation or deadline error must abort the query.
        match span_sketch_text(sp, mh, &mut self.text, qctx) {
            Ok(true) => {}
            Ok(false) => return Ok(None),
            Err(
                e @ (DbError::QueryExec(_) | DbError::Timeout(_) | DbError::ResourceExhausted(_)),
            ) => {
                return Err(e);
            }
            Err(_) => {
                self.input_errors.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
        }
        let out = dest.unwrap_or(&mut self.sketch);
        embed_text_sketch_into(&self.text, out, &mut self.bigram);
        Ok(Some(out))
    }

    fn score_rows(
        &mut self,
        source: Source<'_>,
        missing: &mut [u32],
        key: impl Fn(usize) -> Key,
        p: &mut Predicate,
        mh: &MerkleReadHandle,
        qctx: &QueryExecutionContext,
    ) -> Result<()> {
        let dim = self.sketch.len();
        let cacheable = (1..=1024).contains(&dim);
        // Bound each fill buffer to 1 MiB. Never read or sketch rows outside
        // the filter in order to fill a cache block.
        let batch = if cacheable {
            (256 * 1024 / dim).min(1024)
        } else {
            1024
        };
        for chunk in missing.chunks_mut(batch) {
            qctx.check()?;
            let (rows, admit) = if cacheable {
                let bytes = source.bytes(chunk.len(), chunk.len() * dim);
                let admit = bytes <= self.cache_budget;
                self.cache_budget = self.cache_budget.saturating_sub(bytes);
                let count = source.misses(chunk, dim, |i, v| p.offer(key(i), p.distance(v)));
                (&mut chunk[..count], admit)
            } else {
                (chunk, false)
            };
            if rows.is_empty() {
                continue;
            }
            let decoded = match source {
                Source::Segment(seg) => {
                    let spans = seg.read_spans_at_rows(rows)?;
                    if spans.len() != rows.len() {
                        return Err(DbError::Corruption("short sketch row read".into()));
                    }
                    spans
                }
                Source::Memtable(_) => Vec::new(),
            };
            let mut vectors = if admit {
                vec![0.0; rows.len() * dim]
            } else {
                Vec::new()
            };
            let mut saved = 0;
            for i in 0..rows.len() {
                let row = rows[i];
                let sp = match source {
                    Source::Segment(_) => &decoded[i],
                    Source::Memtable(spans) => spans[row as usize].as_ref(),
                };
                let dest = if admit {
                    Some(&mut vectors[saved * dim..(saved + 1) * dim])
                } else {
                    None
                };
                if let Some(v) = self.vector(sp, Some(mh), dest, qctx)? {
                    p.offer((sp.trace_id, sp.span_id), p.distance(v));
                    if admit {
                        rows[saved] = row;
                        saved += 1;
                    }
                }
            }
            if saved > 0 {
                vectors.truncate(saved * dim);
                source.insert(&rows[..saved], vectors, dim);
            }
        }
        Ok(())
    }
}

impl Ranking {
    /// Keep SIMD predicates and late materialization for the common span scan.
    /// HNSW keys lack the physical row and its scope. A retried ID can
    /// point to a different payload, so reuse only physical-row cache hits.
    pub(super) fn try_columnar(
        &mut self,
        segments: &[Arc<ColumnarSegment>],
        memtable: &[Arc<Span>],
        mh: &MerkleReadHandle,
        ctx: &mut EvalContext,
        qctx: &QueryExecutionContext,
    ) -> Result<bool> {
        let [p] = self.predicates.as_slice() else {
            return Ok(false);
        };
        let mut attrs = Vec::new();
        let pred = match &p.filter {
            Some(filter) => match compile_vec_pred(filter, &mut attrs, Some(&*ctx)) {
                Some(pred) => pred,
                None => return Ok(false),
            },
            None => VecPred::AlwaysTrue,
        };
        if segments
            .iter()
            .any(|seg| vec_pred_has_unindexed_attr(&pred, seg))
        {
            return Ok(false);
        }
        let mut cols = ColMask::default();
        cols.add(ColMask::TRACE_ID);
        cols.add(ColMask::SPAN_ID);
        collect_vec_pred_col_mask(&pred, &mut cols);
        let mut selected = Vec::with_capacity(1024);
        let p = &mut self.predicates[0];
        p.distances.reserve(p.k);
        let reserved = p.distances.capacity() * DISTANCE_ENTRY_BYTES;
        qctx.reserve_memory(reserved)?;
        for seg in segments {
            qctx.check()?;
            let n = seg.zonemap.row_count as usize;
            if n == 0 || seg.live_row_count() == 0 {
                continue;
            }
            let proj = seg.read_projected_columns(cols)?;
            let (Some(tids), Some(sids)) = (&proj.trace_ids, &proj.span_ids) else {
                return Err(DbError::Corruption("missing projected span keys".into()));
            };
            if tids.len() < n || sids.len() < n {
                return Err(DbError::Corruption("short projected span keys".into()));
            }
            let shredded = seg.read_shredded_attributes_cached(&attrs)?;
            let mut mask = eval_vec_pred_bitmask(&pred, seg, &proj, &shredded, n);
            seg.mask_live_rows(0, n, &mut mask);
            // A segment can carry explicit vectors for any kind, even with
            // automatic sketches disabled. Read only the selected live rows.
            for (group, words) in mask.chunks(16).enumerate() {
                qctx.check()?;
                selected.clear();
                for (word, mut bits) in words.iter().copied().enumerate() {
                    while bits != 0 {
                        let i = group * 1024 + word * 64 + bits.trailing_zeros() as usize;
                        if i >= n {
                            break;
                        }
                        bits &= bits - 1;
                        selected.push(i as u32);
                    }
                }
                self.scratch.score_rows(
                    Source::Segment(seg),
                    &mut selected,
                    |i| (tids[i], sids[i]),
                    p,
                    mh,
                    qctx,
                )?;
            }
        }
        for batch in memtable.chunks(1024) {
            qctx.check()?;
            selected.clear();
            for (i, sp) in batch.iter().enumerate() {
                if !eval_vec_pred_span(&pred, sp) {
                    continue;
                }
                if let Some(v) = &sp.embedding {
                    if v.len() == p.query.len() {
                        p.offer((sp.trace_id, sp.span_id), p.distance(v));
                    }
                } else if self.scratch.auto_sketch && sketchable_kind(sp.kind, sp.status) {
                    selected.push(i as u32);
                }
            }
            self.scratch.score_rows(
                Source::Memtable(batch),
                &mut selected,
                |i| (batch[i].trace_id, batch[i].span_id),
                p,
                mh,
                qctx,
            )?;
        }
        p.distances = FastHashMap::default();
        qctx.release_memory(reserved);
        self.install(ctx, false);
        Ok(true)
    }

    /// The executor has already selected the visible span versions. A
    /// trace competes using its best such span, after trace-level filters.
    pub(super) fn record_trace_spans(
        &mut self,
        spans: &[Span],
        mh: Option<&MerkleReadHandle>,
        qctx: &QueryExecutionContext,
    ) -> Result<()> {
        for batch in spans.chunks(1024) {
            qctx.check()?;
            for sp in batch {
                if let Some(v) = self.scratch.vector(sp, mh, None, qctx)? {
                    for p in &mut self.predicates {
                        p.record((sp.trace_id, SpanId::ZERO), v, qctx)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Preserve the score of this physical row until JOIN, SAMPLE and each
    /// ranking predicate have selected their inputs. Taking a per-key minimum
    /// here would let a filtered-out retry contribute a better distance.
    pub(super) fn record_span(
        &mut self,
        sp: &Span,
        row: &mut RowMap,
        mh: Option<&MerkleReadHandle>,
        qctx: &QueryExecutionContext,
    ) -> Result<()> {
        let Some(v) = self.scratch.vector(sp, mh, None, qctx)? else {
            return Ok(());
        };
        let extra = if self.predicates.len() > 1 {
            self.predicates.len() * size_of::<JsonValue>()
        } else {
            0
        };
        let bytes = size_of::<(String, JsonValue)>() + ROW_SCORES.len() + extra;
        qctx.reserve_memory(bytes)?;
        self.pending_bytes += bytes;
        let score = |p: &Predicate| JsonValue::Int(p.distance(v) as i64);
        let scores = if let [p] = self.predicates.as_slice() {
            score(p)
        } else {
            JsonValue::Array(self.predicates.iter().map(score).collect())
        };
        row.insert(ROW_SCORES.into(), scores);
        Ok(())
    }

    pub(super) fn rank_rows(
        &mut self,
        rows: &mut [RowMap],
        trace: bool,
        ctx: &mut EvalContext,
        qctx: &QueryExecutionContext,
    ) -> Result<()> {
        if !trace {
            for p in &mut self.predicates {
                p.distances.reserve(p.k.min(rows.len()));
                qctx.reserve_memory(p.distances.capacity() * DISTANCE_ENTRY_BYTES)?;
            }
        }
        let reserved: usize = self
            .predicates
            .iter()
            .map(|p| p.distances.capacity() * DISTANCE_ENTRY_BYTES)
            .sum();
        for (i, row) in rows.iter_mut().enumerate() {
            if i.is_multiple_of(1024) {
                qctx.check()?;
            }
            let scores = if trace { None } else { row.remove(ROW_SCORES) };
            let Some(tid) = row.get("trace_id").and_then(|v| v.as_str()) else {
                continue;
            };
            let sid = if trace {
                SpanId::ZERO
            } else if let Some(s) = row.get("span_id").and_then(|v| v.as_str()) {
                SpanId::parse_flexible(s)?
            } else {
                continue;
            };
            let key = (TraceId::parse_flexible(tid)?, sid);
            for (j, p) in self.predicates.iter_mut().enumerate() {
                if p.filter.as_ref().is_some_and(|f| !eval_bool(f, row, ctx)) {
                    continue;
                }
                if trace {
                    if let Some(d) = p.distances.remove(&key) {
                        p.offer_unique(key, d);
                    }
                } else if let Some(value) = &scores {
                    let score = match value {
                        JsonValue::Array(all) => all.get(j),
                        v => Some(v),
                    };
                    if let Some(JsonValue::Int(distance)) = score {
                        p.offer(key, *distance as u32);
                    }
                }
            }
        }
        for p in &mut self.predicates {
            p.distances = FastHashMap::default();
        }
        qctx.release_memory(reserved + std::mem::take(&mut self.pending_bytes));
        self.install(ctx, trace);
        Ok(())
    }

    fn install(&mut self, ctx: &mut EvalContext, trace: bool) {
        for (i, p) in self.predicates.iter_mut().enumerate() {
            let hits = p.best.drain().map(|(_, key)| key);
            if trace {
                ctx.vector_traces
                    .insert(i.to_string(), hits.map(|key| key.0).collect());
            } else {
                ctx.vector_hits.insert(i.to_string(), hits.collect());
            }
        }
    }
}

/// Keep plain materialized scans in physical row order. In particular, never
/// recover payloads from a map keyed by IDs that another project can reuse.
pub(super) fn projection_candidates(
    spans: &mut Vec<Span>,
    full_where: &Expr,
    extensions: &[BuiltinColumnExtension],
    policies: &[RlsPolicy],
    mh: &MerkleReadHandle,
    qctx: &QueryExecutionContext,
    prefilter: impl Fn(&mut RowMap, bool) -> bool,
) -> Result<Vec<RowMap>> {
    // Promoted attributes and extensions may be offloaded even when the
    // independent filters don't reference a payload column directly.
    let mut attrs = Vec::new();
    collect_col_refs_deep_expr(full_where, &mut attrs);
    let qualified = attrs.iter().any(|c| c.contains('.'));
    attrs.extend(policies.iter().map(|p| p.filter_column.clone()));
    for attr in &mut attrs {
        *attr = attr.rsplit('.').next().unwrap_or(attr).to_ascii_lowercase();
    }
    for ext in extensions {
        if attrs.iter().any(|a| a.eq_ignore_ascii_case(&ext.name)) {
            attrs.push(ext.attr_key.clone());
        }
    }
    attrs.sort_unstable();
    attrs.dedup();

    let mut rows = Vec::with_capacity(spans.len());
    for i in 0..spans.len() {
        qctx.check()?;
        let sp = &mut spans[i];
        let mut bytes = 0;
        for attr in &attrs {
            if let Some(v) = sp.attributes.get_mut(attr) {
                let added = crate::engine::hydrate_attr_value(v, mh)?;
                if added != 0 {
                    qctx.reserve_memory(added)?;
                    bytes += added;
                }
            }
        }
        let mut row = span_to_row_with_exts(sp, extensions);
        if !row_satisfies_rls(&row, policies) || !prefilter(&mut row, qualified) {
            qctx.release_memory(bytes);
            continue;
        }
        spans.swap(rows.len(), i);
        rows.push(row);
    }
    spans.truncate(rows.len());
    Ok(rows)
}

/// Give each occurrence its own membership set (even for identical text with
/// different TOPs). Only independent AND conjuncts narrow the pool. An OR
/// containing another ranking cannot be evaluated until all sets are known.
fn bind(expr: &mut Expr, dim: usize, out: &mut Vec<Predicate>) -> Option<Expr> {
    let start = out.len();
    match expr {
        Expr::SimilarTo { text, top_k } => {
            let query = embed_text_sketch(text, dim);
            *text = start.to_string();
            out.push(Predicate {
                query,
                k: *top_k,
                filter: None,
                best: BinaryHeap::with_capacity(*top_k),
                distances: FastHashMap::default(),
            });
        }
        Expr::Binary { left, op, right } => {
            let lhs = bind(left, dim, out);
            let mid = out.len();
            let rhs = bind(right, dim, out);
            if *op == BinOp::And {
                for p in &mut out[start..mid] {
                    p.filter = and(p.filter.take(), rhs.clone());
                }
                for p in &mut out[mid..] {
                    p.filter = and(p.filter.take(), lhs.clone());
                }
                return and(lhs, rhs);
            }
        }
        Expr::Not(inner) => {
            let _ = bind(inner, dim, out);
        }
        _ => {}
    }
    (start == out.len()).then(|| expr.clone())
}

fn and(a: Option<Expr>, b: Option<Expr>) -> Option<Expr> {
    match (a, b) {
        (Some(a), Some(b)) => Some(Expr::Binary {
            left: Box::new(a),
            op: BinOp::And,
            right: Box::new(b),
        }),
        (a, b) => a.or(b),
    }
}
