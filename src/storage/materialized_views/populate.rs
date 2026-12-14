//! A private build, a pinned source snapshot and a bounded catch-up queue.
//! Only the snapshot cut and publication exclude writers of the same source.
use super::*;
use crate::query::executor::QueryExecutionContext;
use crate::storage::stateless_ingest::span_memory_bytes;
use std::sync::{Condvar, Mutex, MutexGuard};

#[derive(Default)]
struct GateCounters {
    readers: usize,
    writer: bool,
}

#[derive(Default)]
pub(super) struct Populations {
    serial: Mutex<()>,
    gates: Mutex<HashMap<MvSourceTable, GateCounters>>,
    gate_cv: Condvar,
    active: AtomicBool,
    queue: Mutex<Option<Queue>>,
}

pub(crate) struct SourceWriteGuard<'a> {
    populations: &'a Populations,
    source: MvSourceTable,
}

impl Drop for SourceWriteGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut map) = self.populations.gates.lock()
            && let Some(c) = map.get_mut(&self.source)
        {
            c.readers = c.readers.saturating_sub(1);
            if c.readers == 0 && !c.writer {
                map.remove(&self.source);
            }
            self.populations.gate_cv.notify_all();
        }
    }
}

pub(crate) struct SourceCutGuard<'a> {
    populations: &'a Populations,
    source: MvSourceTable,
}

impl Drop for SourceCutGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut map) = self.populations.gates.lock()
            && let Some(c) = map.get_mut(&self.source)
        {
            c.writer = false;
            if c.readers == 0 {
                map.remove(&self.source);
            }
            self.populations.gate_cv.notify_all();
        }
    }
}

enum Delta {
    Spans(Vec<Span>),
    Scores(Vec<EvalScore>),
    ScoreDeletes(Vec<(String, u64)>),
    Rows(Vec<CustomRow>),
}

struct Queue {
    source: MvSourceTable,
    ctx: QueryExecutionContext,
    bytes: usize,
    changes: Vec<Delta>,
    error: Option<DbError>,
}

impl Drop for Queue {
    fn drop(&mut self) {
        self.ctx.release_memory(self.bytes);
    }
}

impl Populations {
    pub(super) fn any(&self) -> bool {
        self.active.load(AtomicOrdering::Acquire)
    }

    fn normalize_source(source: &MvSourceTable) -> MvSourceTable {
        match source {
            MvSourceTable::Custom(t) => MvSourceTable::Custom(t.to_ascii_lowercase()),
            other => other.clone(),
        }
    }

    fn acquire_read(&self, source: &MvSourceTable) -> Result<SourceWriteGuard<'_>> {
        let key = Self::normalize_source(source);
        let mut map = self
            .gates
            .lock()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
        while map.get(&key).is_some_and(|c| c.writer) {
            map = self
                .gate_cv
                .wait(map)
                .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
        }
        map.entry(key.clone()).or_default().readers += 1;
        Ok(SourceWriteGuard {
            populations: self,
            source: key,
        })
    }

    fn acquire_write(&self, source: &MvSourceTable) -> Result<SourceCutGuard<'_>> {
        let key = Self::normalize_source(source);
        let mut map = self
            .gates
            .lock()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
        while map
            .get(&key)
            .is_some_and(|c| c.writer || c.readers > 0)
        {
            map = self
                .gate_cv
                .wait(map)
                .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
        }
        map.entry(key.clone()).or_default().writer = true;
        Ok(SourceCutGuard {
            populations: self,
            source: key,
        })
    }

    pub(super) fn active(&self, source: &MvSourceTable) -> bool {
        self.active.load(AtomicOrdering::Acquire)
            && self
                .queue
                .lock()
                .is_ok_and(|q| q.as_ref().is_some_and(|p| p.source == *source))
    }

    fn capture(
        &self,
        source: &MvSourceTable,
        size: impl FnOnce() -> usize,
        capture: impl FnOnce() -> Delta,
    ) {
        if !self.active.load(AtomicOrdering::Acquire) {
            return;
        }
        let Ok(mut guard) = self.queue.lock() else {
            return;
        };
        let Some(queue) = guard.as_mut() else { return };
        if queue.source != *source || queue.error.is_some() {
            return;
        }
        let bytes = size();
        // A cancelled or over-budget DDL never fails a committed source write.
        match queue.ctx.reserve_memory(bytes) {
            Ok(()) => {
                queue.bytes += bytes;
                queue.changes.push(capture());
            }
            Err(e) => queue.error = Some(e),
        }
    }

    pub(super) fn capture_spans(&self, spans: &[Span]) {
        self.capture(
            &MvSourceTable::Spans,
            || spans.iter().map(span_memory_bytes).sum(),
            || Delta::Spans(spans.to_vec()),
        );
    }

    pub(super) fn capture_scores(&self, scores: &[EvalScore]) {
        self.capture(
            &MvSourceTable::Scores,
            || {
                scores
                    .iter()
                    .map(|r| std::mem::size_of::<EvalScore>() + r.encode_bin().len())
                    .sum()
            },
            || Delta::Scores(scores.to_vec()),
        );
    }

    pub(super) fn capture_score_deletes(&self, deletes: &[(String, u64)]) {
        if deletes.is_empty() {
            return;
        }
        self.capture(
            &MvSourceTable::Scores,
            || deletes.iter().map(|(k, _)| 40 + k.len()).sum(),
            || Delta::ScoreDeletes(deletes.to_vec()),
        );
    }

    pub(super) fn capture_rows<R: std::borrow::Borrow<CustomRow>>(&self, table: &str, rows: &[R]) {
        if self.active.load(AtomicOrdering::Acquire) {
            self.capture(
                &MvSourceTable::Custom(table.into()),
                || {
                    rows.iter()
                        .map(|r| {
                            r.borrow()
                                .iter()
                                .map(|(k, v)| 96 + k.len() + v.to_canonical_string().len())
                                .sum::<usize>()
                        })
                        .sum()
                },
                || Delta::Rows(rows.iter().map(|r| r.borrow().clone()).collect()),
            );
        }
    }
}

pub(crate) struct Population<'a> {
    catalog: &'a MaterializedViewCatalog,
    _serial: MutexGuard<'a, ()>,
    previous: Option<u64>,
    staging: PathBuf,
    mv: Option<LoadedMv>,
    ctx: &'a QueryExecutionContext,
    kr: Option<KeyRing>,
    buffer_bytes: usize,
}

impl MaterializedViewCatalog {
    pub(crate) fn source_write(&self, source: &MvSourceTable) -> Result<SourceWriteGuard<'_>> {
        self.populations.acquire_read(source)
    }
    pub(crate) fn begin_population_at_step<'a>(
        &'a self,
        def: MaterializedViewDef,
        replace: bool,
        ctx: &'a QueryExecutionContext,
        raft_step: Option<(u32, u64, u32)>,
    ) -> Result<Population<'a>> {
        Self::validate_definition(&def)?;
        let serial = self
            .populations
            .serial
            .lock()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
        ctx.check()?;
        let previous = self
            .mvs
            .read()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?
            .views
            .get(&def.name)
            .map(|m| m.generation);
        if previous.is_some() && !replace {
            return Err(DbError::InvalidArgument(format!(
                "materialized view '{}' already exists",
                def.name
            )));
        }
        let staging = self
            .states_dir
            .join(format!(".populate-{}.tmp", SpanId::new_random().to_hex()));
        fs::create_dir(&staging)?;
        let mut mv = LoadedMv::new(def);
        if let Some((sid, ridx, step)) = raft_step {
            mv.record_raft_step(sid, ridx, step);
        }
        mv.wal_seq = now_unix_nanos();
        Ok(Population {
            catalog: self,
            _serial: serial,
            previous,
            staging,
            mv: Some(mv),
            ctx,
            kr: self.active_master_key_ring(),
            buffer_bytes: 0,
        })
    }
}

impl<'a> Population<'a> {
    pub(crate) fn cut(&self) -> Result<SourceCutGuard<'a>> {
        let source = self.mv.as_ref().unwrap().def.source_table.clone();
        let p = &self.catalog.populations;
        let guard = p.acquire_write(&source)?;
        *p.queue
            .lock()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))? = Some(Queue {
            source,
            ctx: self.ctx.clone(),
            changes: Vec::new(),
            bytes: 0,
            error: None,
        });
        p.active.store(true, AtomicOrdering::Release);
        Ok(guard)
    }

    fn spill(&mut self) -> Result<()> {
        let mv = self.mv.as_mut().unwrap();
        mv.wal_seq = mv.wal_seq.saturating_add(1);
        for old in mv
            .seen_store
            .spill(&self.staging, &mv.def.name, mv.wal_seq, self.kr.as_ref())?
        {
            remove_file_if_exists(&old)?;
        }
        self.ctx
            .release_memory(std::mem::take(&mut self.buffer_bytes));
        self.ctx.check()
    }

    pub(crate) fn spans(&mut self, spans: &[Span], winners: bool) -> Result<usize> {
        #[cfg(test)]
        fold_hook(self.ctx);
        let mut matched = 0;
        let mut remaining = spans;
        let mut groups = HashSet::new();
        let mut seen = Vec::new();
        while !remaining.is_empty() {
            self.ctx.check()?;
            let mv = self.mv.as_mut().unwrap();
            let n = remaining
                .len()
                .min(256)
                .min(SEEN_MEM_SPILL_THRESHOLD - mv.seen_store.mem_len());
            let (chunk, tail) = remaining.split_at(n);
            remaining = tail;
            let previous = if winners {
                HashMap::new()
            } else {
                mv.seen_store
                    .lookup_for_mv(chunk, mv.def.const_array_join_expansion_count())
                    .read(self.kr.as_ref())
                    .map_err(|(_, e)| e)?
            };
            for sp in chunk {
                if mv.ingest_span_tracked(sp, &previous, &mut groups, &mut seen) {
                    matched += 1;
                }
                for (k, r) in seen.drain(..) {
                    let bytes = 192 + k.len() + r.group_key.len() + r.contribs.len() * 16;
                    self.ctx.reserve_memory(bytes)?;
                    self.buffer_bytes += bytes;
                }
                groups.clear();
            }
            let budget = self.ctx.max_memory_bytes;
            if mv.seen_store.mem_len() >= SEEN_MEM_SPILL_THRESHOLD
                || (budget > 0 && self.buffer_bytes >= budget / 4)
            {
                self.spill()?;
            }
        }
        Ok(matched)
    }

    pub(crate) fn scores(&mut self, scores: &[EvalScore]) -> Result<usize> {
        #[cfg(test)]
        fold_hook(self.ctx);
        let mut matched = 0;
        let mut remaining = scores;
        let mut groups = HashSet::new();
        let mut seen = Vec::new();
        while !remaining.is_empty() {
            self.ctx.check()?;
            if self.mv.as_ref().unwrap().seen_store.mem_len() >= SEEN_MEM_SPILL_THRESHOLD {
                self.spill()?;
            }
            let mv = self.mv.as_mut().unwrap();
            let n = remaining
                .len()
                .min(256)
                .min(SEEN_MEM_SPILL_THRESHOLD - mv.seen_store.mem_len());
            let (chunk, tail) = remaining.split_at(n);
            remaining = tail;
            let keys: Vec<Vec<u8>> = chunk
                .iter()
                .filter(|s| mv.def.score_matches_live_scope(s))
                .map(|s| s.lsm_key().into_bytes())
                .collect();
            let previous = mv
                .seen_store
                .lookup_keys(&keys)
                .read(self.kr.as_ref())
                .map_err(|(_, e)| e)?;
            for score in chunk {
                if mv.ingest_score_tracked(score, &previous, &mut groups, &mut seen) {
                    matched += 1;
                }
                for (k, r) in seen.drain(..) {
                    let bytes = 192 + k.len() + r.group_key.len() + r.contribs.len() * 16;
                    self.ctx.reserve_memory(bytes)?;
                    self.buffer_bytes += bytes;
                }
                groups.clear();
            }
            let budget = self.ctx.max_memory_bytes;
            if mv.seen_store.mem_len() >= SEEN_MEM_SPILL_THRESHOLD
                || (budget > 0 && self.buffer_bytes >= budget / 4)
            {
                self.spill()?;
            }
        }
        Ok(matched)
    }

    pub(crate) fn score_deletes(&mut self, deletes: &[(String, u64)]) -> Result<usize> {
        let mut matched = 0;
        let mut remaining = deletes;
        let mut groups = HashSet::new();
        let mut seen = Vec::new();
        while !remaining.is_empty() {
            self.ctx.check()?;
            if self.mv.as_ref().unwrap().seen_store.mem_len() >= SEEN_MEM_SPILL_THRESHOLD {
                self.spill()?;
            }
            let mv = self.mv.as_mut().unwrap();
            let n = remaining
                .len()
                .min(256)
                .min(SEEN_MEM_SPILL_THRESHOLD - mv.seen_store.mem_len());
            let (chunk, tail) = remaining.split_at(n);
            remaining = tail;
            let keys: Vec<Vec<u8>> = chunk.iter().map(|(k, _)| k.as_bytes().to_vec()).collect();
            let previous = mv
                .seen_store
                .lookup_keys(&keys)
                .read(self.kr.as_ref())
                .map_err(|(_, e)| e)?;
            for (lsm_key, ver) in chunk {
                if mv.retract_score_tombstone(lsm_key, *ver, &previous, &mut groups, &mut seen) {
                    matched += 1;
                }
                for (k, r) in seen.drain(..) {
                    let bytes = 192 + k.len() + r.group_key.len() + r.contribs.len() * 16;
                    self.ctx.reserve_memory(bytes)?;
                    self.buffer_bytes += bytes;
                }
                groups.clear();
            }
        }
        Ok(matched)
    }

    pub(crate) fn rows(&mut self, rows: &[CustomRow]) -> Result<usize> {
        #[cfg(test)]
        fold_hook(self.ctx);
        let mut count = 0;
        let mv = self.mv.as_mut().unwrap();
        for chunk in rows.chunks(256) {
            self.ctx.check()?;
            for row in chunk {
                count += usize::from(
                    mv.ingest_row_returning_key(&CustomRowAccessor(row))
                        .is_some(),
                );
            }
        }
        Ok(count)
    }

    pub(crate) fn publish(mut self) -> Result<()> {
        self.spill()?;
        let catalog = self.catalog;
        let p = &catalog.populations;
        let _cut = p.acquire_write(&self.mv.as_ref().unwrap().def.source_table)?;
        p.active.store(false, AtomicOrdering::Release);
        let mut queue = p
            .queue
            .lock()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?
            .take()
            .expect("registered population");
        if let Some(e) = queue.error.take() {
            return Err(e);
        }
        for delta in queue.changes.drain(..) {
            match delta {
                Delta::Spans(rows) => self.spans(&rows, false)?,
                Delta::Scores(rows) => self.scores(&rows)?,
                Delta::ScoreDeletes(deletes) => self.score_deletes(&deletes)?,
                Delta::Rows(rows) => self.rows(&rows)?,
            };
        }
        self.spill()?;
        let mut mv = self.mv.take().unwrap();
        let name = mv.def.name.clone();
        let _io = catalog
            .io_lock
            .lock()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
        let _scores = catalog
            .score_io
            .lock()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
        {
            let guard = catalog
                .mvs
                .read()
                .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
            match (self.previous.as_ref(), guard.views.get(&name)) {
                (None, None) => {}
                (Some(old), Some(current)) if *old == current.generation => {
                    mv.wal_seq = mv.wal_seq.max(current.wal_seq.saturating_add(1));
                }
                _ => {
                    return Err(DbError::Conflict(
                        "materialized view changed during POPULATE".into(),
                    ));
                }
            }
        }
        mv.checkpoint_wal_seq = mv.wal_seq;
        let state = mv.encode_state_bin();
        self.ctx.check()?;
        let old = [catalog.state_path(&name), catalog.wal_path(&name)];
        for path in &old {
            if path.try_exists()? {
                fs::hard_link(path, self.staging.join(path.file_name().unwrap()))?;
            }
        }
        let mut installed = Vec::new();
        let publish = (|| -> Result<()> {
            for handle in &mut mv.seen_store.runs {
                let run = Arc::make_mut(handle);
                let path = mv_seen_sst_path(&catalog.states_dir, &name, run.seq);
                fs::hard_link(&run.path, &path)?;
                installed.push(path.clone());
                run.path = path;
            }
            catalog.write_mv_state_file(&name, &state)?;
            catalog.reset_wal(&name)?;
            catalog.persist_definition(&mv)
        })();
        if let Err(e) = publish {
            for path in &old {
                let saved = self.staging.join(path.file_name().unwrap());
                if saved.try_exists()? {
                    fs::rename(saved, path)?;
                } else {
                    remove_file_if_exists(path)?;
                }
            }
            for path in installed {
                remove_file_if_exists(&path)?;
            }
            return Err(e);
        }
        let _ = cleanup_mv_seen_sst_files(&catalog.states_dir, &name, &mv.seen_store.runs);
        let mut guard = catalog
            .mvs
            .write()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
        guard.remove(&name);
        if mv.def.source_table == MvSourceTable::Spans {
            catalog
                .span_coverage_valid
                .store(true, AtomicOrdering::Release);
        }
        guard.insert(mv);
        catalog.update_source_counts(&guard);
        Ok(())
    }
}

impl Drop for Population<'_> {
    fn drop(&mut self) {
        let p = &self.catalog.populations;
        p.active.store(false, AtomicOrdering::Release);
        if let Ok(mut queue) = p.queue.lock() {
            queue.take();
        }
        self.ctx.release_memory(self.buffer_bytes);
        let _ = fs::remove_dir_all(&self.staging);
    }
}

#[cfg(test)]
type FoldHook = Box<dyn FnOnce(usize)>;

#[cfg(test)]
thread_local! {
    static FOLD_HOOK: std::cell::RefCell<Option<FoldHook>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn fold_hook(ctx: &QueryExecutionContext) {
    if let Some(hook) = FOLD_HOOK.with(|slot| slot.borrow_mut().take()) {
        hook(ctx.used_bytes.load(AtomicOrdering::Relaxed));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DbConfig, TrajectDb};
    use std::{sync::mpsc, thread, time::Duration};

    fn populate_concurrently(source: &str) {
        let dir = std::env::temp_dir().join(format!("tra281-{}", SpanId::new_random().to_hex()));
        let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
        db.query("CREATE TABLE events (id Int64, kind String) ENGINE=MergeTree ORDER BY id")
            .unwrap();
        let insert = |n: u8| {
            db.ingest_spans(vec![Span {
                trace_id: TraceId([n; 16]),
                span_id: SpanId([n; 8]),
                start_ns: 1,
                end_ns: 2,
                model: "m".into(),
                ..Default::default()
            }])
            .unwrap();
            db.query(&format!("INSERT INTO events VALUES ({n},'a')"))
                .unwrap();
            let score=json::parse(&format!(r#"{{"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","score_id":"s{n}","name":"grade","version_ns":1,"value":1}}"#)).unwrap();
            db.ingest_score_json_as_role(&[score], None).unwrap();
        };
        insert(1);
        insert(2);
        let field = match source {
            "events" => "kind",
            "spans" => "model",
            _ => "name",
        };
        let sql = format!(
            "CREATE MATERIALIZED VIEW m TO m_t POPULATE AS SELECT {field}, countState() AS c FROM {source} GROUP BY {field}"
        );
        let (paused, wait) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let (done, finished) = mpsc::channel();
        thread::scope(|scope| {
            let db = &db;
            let worker = scope.spawn(move || {
                FOLD_HOOK.with(|slot| {
                    slot.replace(Some(Box::new(move |used| {
                        paused.send(used).unwrap();
                        let _ = resume.recv_timeout(Duration::from_secs(10));
                    })))
                });
                db.query(&sql)
            });
            let used = wait.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(used > 0);
            assert!(db.mv_catalog().get_mv("m").unwrap().is_none());
            scope.spawn(move || {
                insert(3);
                done.send(()).unwrap();
            });
            let completed = finished.recv_timeout(Duration::from_secs(2));
            release.send(()).unwrap();
            completed.unwrap();
            worker.join().unwrap().unwrap();
        });
        for sql in [
            "SELECT countMerge(c) FROM m_t",
            &format!("SELECT count() FROM {source}"),
        ] {
            assert_eq!(
                db.query(sql).unwrap().rows[0][0].as_u64(),
                Some(3),
                "{source}: {sql}"
            );
        }
        drop(db);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn tra281_cancelled_population_keeps_prior_definition() {
        use crate::query::{executor::execute_statement_with_ctx, parser::parse_query};
        let dir =
            std::env::temp_dir().join(format!("tra281-cancel-{}", SpanId::new_random().to_hex()));
        let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
        let ddl = "CREATE MATERIALIZED VIEW IF NOT EXISTS m TO m_t POPULATE AS SELECT model, countState() AS c FROM spans GROUP BY model";
        db.ingest_spans(vec![Span {
            trace_id: TraceId([1; 16]),
            span_id: SpanId([1; 8]),
            model: "m".into(),
            start_ns: 1,
            end_ns: 2,
            ..Default::default()
        }])
        .unwrap();
        db.flush().unwrap();
        let cancel = |sql: &str| {
            let ctx = QueryExecutionContext::default();
            let signal = ctx.cancel.clone();
            FOLD_HOOK.with(|slot| {
                slot.replace(Some(Box::new(move |_| {
                    signal.store(true, AtomicOrdering::Release)
                })))
            });
            let error =
                execute_statement_with_ctx(&db, parse_query(sql).unwrap(), None, "test", &ctx)
                    .unwrap_err();
            assert!(error.to_string().contains("cancelled"), "{error}");
        };
        cancel(ddl);
        assert!(db.mv_catalog().get_mv("m").unwrap().is_none());
        db.query(ddl).unwrap();
        let replacement = ddl
            .replace(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS",
                "CREATE OR REPLACE MATERIALIZED VIEW",
            )
            .replace("m_t", "new_target");
        cancel(&replacement);
        assert_eq!(
            db.mv_catalog().get_mv("m").unwrap().unwrap().target_table.as_deref(),
            Some("m_t")
        );
        assert_eq!(
            db.query("SELECT countMerge(c) FROM m_t").unwrap().rows[0][0].as_u64(),
            Some(1)
        );
        drop(db);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn tra281_writes_during_backfill() {
        for source in ["events", "scores", "spans"] {
            populate_concurrently(source);
        }
    }

    /// A paused POPULATE must not hold the memtable flush gate: an ingest that
    /// crosses the flush threshold still flushes, and an erasure queued behind the
    /// POPULATE neither finishes early nor stops span ingest while it waits.
    fn populate_paused_under_flush_and_erasure(source: &str) {
        const HANG: Duration = Duration::from_secs(30);
        let dir =
            std::env::temp_dir().join(format!("tra281-gate-{}", SpanId::new_random().to_hex()));
        let mut cfg = DbConfig::new(&dir);
        cfg.span_memtable_flush_rows = 8;
        let db = TrajectDb::open(cfg).unwrap();
        let batch = |from: u8, to: u8| -> Vec<Span> {
            (from..to)
                .map(|n| Span {
                    trace_id: TraceId([n; 16]),
                    span_id: SpanId([n; 8]),
                    start_ns: 1,
                    end_ns: 2,
                    model: "m".into(),
                    ..Default::default()
                })
                .collect()
        };
        let segments = |db: &TrajectDb| db.inner.read().unwrap().columnar.segments.len();
        db.ingest_spans(batch(1, 5)).unwrap();
        db.flush().unwrap();
        db.ingest_spans(batch(5, 7)).unwrap();
        for n in 1..=3 {
            let score = json::parse(&format!(r#"{{"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","score_id":"s{n}","name":"grade","version_ns":1,"value":1}}"#)).unwrap();
            db.ingest_score_json_as_role(&[score], None).unwrap();
        }
        let field = if source == "spans" { "model" } else { "name" };
        let sql = format!(
            "CREATE MATERIALIZED VIEW m TO m_t POPULATE AS SELECT {field}, countState() AS c FROM {source} GROUP BY {field}"
        );
        let (paused, wait) = mpsc::channel();
        let (release, resume) = mpsc::channel::<()>();
        let (entered, flushed, ingested, erased_early) = thread::scope(|scope| {
            let db = &db;
            let worker = scope.spawn(move || {
                FOLD_HOOK.with(|slot| {
                    slot.replace(Some(Box::new(move |_| {
                        paused.send(()).unwrap();
                        let _ = resume.recv_timeout(HANG + HANG);
                    })))
                });
                db.query(&sql)
            });
            let entered = wait.recv_timeout(HANG);
            let before = segments(db);
            // Ten more spans cross the 8-row threshold, so this ingest runs the
            // inline auto-flush, which takes the memtable flush gate exclusively.
            let (done, finished) = mpsc::channel();
            scope.spawn(move || {
                db.ingest_spans(batch(7, 17)).unwrap();
                db.ingest_spans(batch(17, 19)).unwrap();
                done.send(segments(db)).unwrap();
            });
            let flushed = finished.recv_timeout(HANG).map(|after| after > before);
            // A span erasure waits for the POPULATE. Give it time to queue.
            let (purged, purge_done) = mpsc::channel();
            scope.spawn(move || {
                purged
                    .send(db.purge_trace_spans_only(&TraceId([1; 16])))
                    .unwrap();
            });
            thread::sleep(Duration::from_millis(200));
            let (done, finished) = mpsc::channel();
            scope.spawn(move || {
                db.ingest_spans(batch(19, 21)).unwrap();
                done.send(()).unwrap();
            });
            let ingested = finished.recv_timeout(HANG);
            let erased_early = purge_done.try_recv().is_ok();
            release.send(()).unwrap();
            worker.join().unwrap().unwrap();
            purge_done.recv_timeout(HANG).unwrap().unwrap();
            (entered, flushed, ingested, erased_early)
        });
        entered.unwrap();
        assert_eq!(flushed, Ok(true), "{source}: auto-flush must run while POPULATE is paused");
        assert_eq!(ingested, Ok(()), "{source}: span ingest must not queue behind the erasure");
        assert!(!erased_early, "{source}: erasure must wait for the POPULATE to publish");
        let expected = if source == "spans" { 19 } else { 3 };
        for sql in [
            "SELECT countMerge(c) FROM m_t".to_string(),
            format!("SELECT count() FROM {source}"),
        ] {
            assert_eq!(
                db.query(&sql).unwrap().rows[0][0].as_u64(),
                Some(expected),
                "{source}: {sql}"
            );
        }
        drop(db);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn tra281_paused_populate_leaves_flush_gate_free() {
        for source in ["spans", "scores"] {
            populate_paused_under_flush_and_erasure(source);
        }
    }
}
