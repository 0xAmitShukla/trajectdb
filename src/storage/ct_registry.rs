//! A catalog lookup returns a handle, not a lock on the catalog. Writers
//! serialize per table. Readers pin an immutable state across callbacks and
//! disk I/O. Only whole-store replacements, key changes and backups need a
//! maintenance barrier. Lock order: maintenance, DDL, writer, publication.
use super::{DbError, HashMap, HashSet, PathBuf, Result, TableState, remove_ctseg_and_sidecars};
use std::{
    ops::{Deref, DerefMut},
    sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

fn poison<T>(e: std::sync::PoisonError<T>) -> DbError {
    DbError::LockPoisoned(e.to_string())
}
fn missing(name: &str) -> DbError {
    DbError::NotFound(format!("custom table '{name}' not found"))
}

#[derive(Default)]
struct Pins {
    count: usize,
    retired: Vec<PathBuf>,
}

pub(super) struct Slot {
    // Rewrites and schema changes exclude one another. Appends may proceed
    // while a flush or compaction builds its immutable files.
    rewrite: Mutex<()>,
    building: std::sync::atomic::AtomicBool,
    writer: Mutex<()>,
    published: RwLock<Option<Arc<TableState>>>,
    pins: Mutex<Pins>,
    drained: Condvar,
}

impl Slot {
    fn new(state: TableState) -> Self {
        Self {
            rewrite: Mutex::new(()),
            building: std::sync::atomic::AtomicBool::new(false),
            writer: Mutex::new(()),
            published: RwLock::new(Some(Arc::new(state))),
            pins: Mutex::default(),
            drained: Condvar::new(),
        }
    }

    fn snapshot(self: &Arc<Self>) -> Result<Option<Snapshot>> {
        let published = self.published.read().map_err(poison)?;
        let Some(state) = published.as_ref() else {
            return Ok(None);
        };
        self.pins.lock().map_err(poison)?.count += 1;
        Ok(Some(Snapshot {
            slot: self.clone(),
            state: state.clone(),
        }))
    }

    // Caller has the DDL latch and this slot's writer lock. Stop new pins
    // before reusing directory paths. Never wait while holding the name map.
    fn drain(&self) {
        let mut pins = self.pins.lock().unwrap_or_else(|e| e.into_inner());
        while pins.count > 0 {
            pins = self.drained.wait(pins).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn publish(&self, mut state: TableState) {
        let retired = std::mem::take(&mut state.retired_files);
        *self.published.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(state));
        if !retired.is_empty() {
            let mut pins = self.pins.lock().unwrap_or_else(|e| e.into_inner());
            if pins.count > 0 {
                pins.retired.extend(retired);
            } else {
                drop(pins);
                for p in retired {
                    remove_ctseg_and_sidecars(&p);
                }
            }
        }
    }
}

pub(super) struct Snapshot {
    slot: Arc<Slot>,
    state: Arc<TableState>,
}
impl Deref for Snapshot {
    type Target = TableState;
    fn deref(&self) -> &TableState {
        &self.state
    }
}
impl Drop for Snapshot {
    fn drop(&mut self) {
        let mut pins = self.slot.pins.lock().unwrap_or_else(|e| e.into_inner());
        pins.count -= 1;
        if pins.count == 0 {
            for p in pins.retired.drain(..) {
                remove_ctseg_and_sidecars(&p);
            }
            self.slot.drained.notify_all();
        }
    }
}

#[derive(Default)]
struct Index {
    exact: HashMap<String, Arc<Slot>>,
    folded: HashMap<String, HashSet<String>>,
}
impl Index {
    fn insert(&mut self, name: String, state: TableState) {
        self.folded
            .entry(name.to_ascii_lowercase())
            .or_default()
            .insert(name.clone());
        self.exact.insert(name, Arc::new(Slot::new(state)));
    }
    fn remove(&mut self, name: &str) {
        let key = name.to_ascii_lowercase();
        if let Some(names) = self.folded.get_mut(&key) {
            names.remove(name);
            if names.is_empty() {
                self.folded.remove(&key);
            }
        }
        self.exact.remove(name);
    }
    fn find(&self, name: &str, fold: bool) -> Option<&Arc<Slot>> {
        self.exact.get(name).or_else(|| {
            if !fold {
                return None;
            }
            self.exact
                .get(self.folded.get(&name.to_ascii_lowercase())?.iter().next()?)
        })
    }
}

pub(super) struct Registry {
    names: RwLock<Index>,
    maintenance: RwLock<()>,
    ddl: Mutex<()>,
}

impl Registry {
    pub fn new(tables: HashMap<String, TableState>) -> Self {
        let mut names = Index::default();
        for (name, state) in tables {
            names.insert(name, state);
        }
        Self {
            names: RwLock::new(names),
            maintenance: RwLock::new(()),
            ddl: Mutex::new(()),
        }
    }

    pub fn lookup(&self, name: &str, fold: bool) -> Result<Option<Snapshot>> {
        let _gate = self.maintenance.read().map_err(poison)?;
        let slot = self.names.read().map_err(poison)?.find(name, fold).cloned();
        slot.map(|s| s.snapshot()).transpose().map(Option::flatten)
    }

    pub fn get(&self, name: &str) -> Result<Snapshot> {
        self.lookup(name, false)?.ok_or_else(|| missing(name))
    }

    pub fn read(&self) -> Result<HashMap<String, Snapshot>> {
        let _gate = self.maintenance.read().map_err(poison)?;
        let entries = self.names.read().map_err(poison)?.exact.clone();
        let mut out = HashMap::with_capacity(entries.len());
        for (name, slot) in entries {
            if let Some(snap) = slot.snapshot()? {
                out.insert(name.clone(), snap);
            }
        }
        Ok(out)
    }

    pub fn lease(&self, name: &str, fold: bool) -> Result<Lease<'_>> {
        let gate = self.maintenance.read().map_err(poison)?;
        let slot = self
            .names
            .read()
            .map_err(poison)?
            .find(name, fold)
            .cloned()
            .ok_or_else(|| missing(name))?;
        Ok(Lease { _gate: gate, slot })
    }

    pub fn ddl(&self) -> Result<Ddl<'_>> {
        Ok(Ddl {
            registry: self,
            _gate: self.maintenance.read().map_err(poison)?,
            _ddl: self.ddl.lock().map_err(poison)?,
        })
    }

    pub fn approx_len(&self) -> usize {
        self.names.read().map(|n| n.exact.len()).unwrap_or(0)
    }

    pub fn flush_all(&self, mut flush: impl FnMut(&str, &Slot) -> Result<()>) -> Result<()> {
        let _gate = self.maintenance.read().map_err(poison)?;
        let entries = self.names.read().map_err(poison)?.exact.clone();
        for (name, slot) in entries {
            // A table dropped after this snapshot no longer needs a flush.
            if let Err(e) = flush(&name, &slot)
                && !matches!(e, DbError::NotFound(_))
            {
                return Err(e);
            }
        }
        Ok(())
    }

    // Explicit whole-store operation. Do not retain a guard on the name
    // index while waiting for snapshots or calling any I/O routine.
    pub fn write(&self) -> Result<Maintenance<'_>> {
        let gate = self.maintenance.write().map_err(poison)?;
        let entries = self.names.read().map_err(poison)?.exact.clone();
        let mut states = HashMap::with_capacity(entries.len());
        for (name, slot) in entries {
            slot.drain();
            let mut current = slot.published.write().map_err(poison)?;
            let state = current.take().ok_or_else(|| missing(&name))?;
            states.insert(name, Arc::unwrap_or_clone(state));
        }
        Ok(Maintenance {
            registry: self,
            _gate: gate,
            states,
        })
    }
}

pub(super) struct Maintenance<'a> {
    registry: &'a Registry,
    _gate: RwLockWriteGuard<'a, ()>,
    states: HashMap<String, TableState>,
}
impl Deref for Maintenance<'_> {
    type Target = HashMap<String, TableState>;
    fn deref(&self) -> &Self::Target {
        &self.states
    }
}
impl DerefMut for Maintenance<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.states
    }
}
impl Drop for Maintenance<'_> {
    fn drop(&mut self) {
        let mut names = Index::default();
        for (name, mut state) in self.states.drain() {
            for p in state.retired_files.drain(..) {
                remove_ctseg_and_sidecars(&p);
            }
            names.insert(name, state);
        }
        *self
            .registry
            .names
            .write()
            .unwrap_or_else(|e| e.into_inner()) = names;
    }
}

pub(super) struct Ddl<'a> {
    registry: &'a Registry,
    _gate: RwLockReadGuard<'a, ()>,
    _ddl: MutexGuard<'a, ()>,
}
impl Ddl<'_> {
    pub fn find(&self, name: &str, fold: bool) -> Result<Option<Arc<Slot>>> {
        Ok(self
            .registry
            .names
            .read()
            .map_err(poison)?
            .find(name, fold)
            .cloned())
    }
    pub fn insert(&self, name: String, state: TableState) -> Result<()> {
        self.registry
            .names
            .write()
            .map_err(poison)?
            .insert(name, state);
        Ok(())
    }
    pub fn replace(&self, name: &str, old: &Slot, replacement: Option<TableState>) -> Result<()> {
        {
            let mut index = self.registry.names.write().map_err(poison)?;
            *old.published.write().map_err(poison)? = None;
            index.remove(name);
            if let Some(st) = replacement {
                index.insert(st.schema.name.clone(), st);
            }
        }
        old.drain();
        Ok(())
    }
}
pub(super) struct Lease<'a> {
    _gate: RwLockReadGuard<'a, ()>,
    slot: Arc<Slot>,
}
impl Deref for Lease<'_> {
    type Target = Slot;
    fn deref(&self) -> &Slot {
        &self.slot
    }
}
impl Slot {
    pub fn lock(&self, name: &str) -> Result<(MutexGuard<'_, ()>, MutexGuard<'_, ()>)> {
        let rewrite = self.rewrite.lock().map_err(poison)?;
        let writer = self.lock_append(name)?;
        Ok((rewrite, writer))
    }

    pub fn lock_append(&self, name: &str) -> Result<MutexGuard<'_, ()>> {
        let writer = self.writer.lock().map_err(poison)?;
        if self.published.read().map_err(poison)?.is_none() {
            return Err(missing(name));
        }
        Ok(writer)
    }
    pub fn current(&self) -> Result<Arc<TableState>> {
        self.published
            .read()
            .map_err(poison)?
            .clone()
            .ok_or_else(|| DbError::NotFound("table removed".into()))
    }
    pub fn edit(&self, name: &str) -> Result<Edit<'_>> {
        let writer = self.lock(name)?;
        Ok(Edit {
            slot: self,
            _lock: writer,
            state: Some((*self.current()?).clone()),
        })
    }
    pub fn rewrite<T>(
        &self,
        name: &str,
        build: impl FnOnce(&mut TableState) -> Result<T>,
        reset_wal: impl FnOnce() -> Result<()>,
    ) -> Result<T> {
        use std::sync::atomic::Ordering;
        struct BuildingGuard<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for BuildingGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _rewrite = self.rewrite.lock().map_err(poison)?;
        let writer = self.lock_append(name)?;
        let snapshot = self.current()?;
        let start = snapshot.next_seq;
        self.building.store(true, Ordering::Release);
        let building_guard = BuildingGuard(&self.building);
        drop(writer);

        // No writer or publication latch while cloning, sorting, decoding or
        // persisting segments. New ordinary appends keep their own WAL frames.
        let mut staged = (*snapshot).clone();
        drop(snapshot);
        staged.defer_wal_reset = true;
        #[cfg(test)]
        super::REWRITE_STARTED.with(|hook| {
            if let Some(callback) = hook.take() {
                callback();
            }
        });
        let result = build(&mut staged);
        let _writer = self.writer.lock().map_err(poison)?;
        drop(building_guard);
        let value = result?;
        let current = self.current()?;
        staged.defer_wal_reset = false;
        let mut reset_result = Ok(());
        if current.next_seq > start {
            // A durable manifest may cover only rows below the snapshot's
            // next sequence. Keep the complete WAL; replay skips its prefix.
            let offset = current.memtable.partition_point(|r| r.write_seq < start);
            staged
                .memtable
                .extend_from_slice(&current.memtable[offset..]);
            staged.next_seq = current.next_seq;
            staged.clean_deduped = false;
            staged.tde_encrypted_memtable |= current.tde_encrypted_memtable;
            staged.applied_raft_indices = current.applied_raft_indices.clone();
            staged.applied_raft_steps = current.applied_raft_steps.clone();
            // The op_id ledger must cover every batch published so far, or
            // a retry of an op_id appended during the build would insert
            // its rows a second time.
            staged.applied_op_ids = current.applied_op_ids.clone();
            staged.applied_op_id_order = current.applied_op_id_order.clone();
            staged.wal_frames = current.wal_frames;
            staged.wal_bytes = current.wal_bytes;
        } else if staged.wal_reset_pending {
            reset_result = reset_wal();
        }
        staged.wal_reset_pending = false;
        self.publish(staged);
        reset_result?;
        Ok(value)
    }

    pub fn append(
        &self,
        apply: impl FnOnce(&mut TableState) -> bool,
        flush: impl FnOnce(&mut TableState) -> Result<()>,
    ) -> Result<()> {
        let mut published = self.published.write().map_err(poison)?;
        let st = published.as_mut().expect("append holds the table writer");
        if apply(Arc::make_mut(st)) && !self.building.load(std::sync::atomic::Ordering::Acquire) {
            let mut staged = (**st).clone();
            drop(published);
            flush(&mut staged)?;
            self.publish(staged);
        }
        Ok(())
    }
}

pub(super) struct Edit<'a> {
    slot: &'a Slot,
    _lock: (MutexGuard<'a, ()>, MutexGuard<'a, ()>),
    state: Option<TableState>,
}
impl Deref for Edit<'_> {
    type Target = TableState;
    fn deref(&self) -> &TableState {
        self.state.as_ref().unwrap()
    }
}
impl DerefMut for Edit<'_> {
    fn deref_mut(&mut self) -> &mut TableState {
        self.state.as_mut().unwrap()
    }
}
impl Drop for Edit<'_> {
    fn drop(&mut self) {
        self.slot.publish(self.state.take().unwrap());
    }
}

#[cfg(test)]
mod tests {
    use super::super::{CustomColDef, CustomColType, CustomTableEngine, CustomTableSchema};
    use super::*;
    use std::sync::atomic::Ordering;

    #[test]
    fn slot_rewrite_error_and_panic_do_not_publish_or_wedge_building() {
        let schema = CustomTableSchema::new(
            "t_err",
            vec![CustomColDef::new("id", CustomColType::Int64)],
            CustomTableEngine::MergeTree,
            vec!["id".into()],
        );
        let state = TableState::new(schema, Vec::new(), Vec::new(), 1, 1, 0, true, 0, 0);
        let slot = Slot::new(state);

        // 1. Error inside build must NOT publish partial mutations to staged state and MUST clear `building`.
        let err = slot.rewrite(
            "t_err",
            |staged| {
                staged.next_seq = 999;
                staged.wal_reset_pending = true;
                Err::<(), DbError>(DbError::Storage("simulated build I/O failure".into()))
            },
            || panic!("reset_wal must not run when build fails"),
        );
        assert!(err.is_err());
        assert!(!slot.building.load(Ordering::Acquire));
        assert_eq!(slot.current().unwrap().next_seq, 1);

        // 2. Panic inside build must clear `building` via RAII guard and keep published state intact.
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = slot.rewrite::<()>(
                "t_err",
                |staged| {
                    staged.next_seq = 777;
                    panic!("simulated panic in build");
                },
                || Ok(()),
            );
        }));
        assert!(panicked.is_err());
        assert!(!slot.building.load(Ordering::Acquire));
        assert_eq!(slot.current().unwrap().next_seq, 1);
    }
}
