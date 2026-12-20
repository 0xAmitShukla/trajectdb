//! Stateless manifests in the queued format. After a prefix is switched, compaction queues the
//! segments it retires, orphan GC keeps them until the grace period has passed since their
//! retirement and removes them from the queue by a manifest compare-and-swap before deleting
//! anything, and a late compaction commit is rolled back instead of kept. A prefix that is not
//! switched keeps writing the legacy format.

use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Barrier, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use trajectdb::codec::json;
use trajectdb::error::Result;
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::Span;
use trajectdb::storage::compactor::StatelessCompactor;
use trajectdb::storage::object_store::{InMemoryObjectStore, LocalFsObjectStore, ObjectStore};
use trajectdb::storage::stateless_ingest::{
    ResolvedManifestState, STATELESS_MANIFEST_FORMAT_DELTA_QUEUED,
    STATELESS_MANIFEST_FORMAT_FULL_QUEUED, StatelessDurability, StatelessManifestEntry,
    StatelessS3Config, StatelessS3ServerEngine, gc_orphan_segments,
    gc_orphan_segments_with_last_modified, load_latest_stateless_manifest_incremental,
    stateless_manifest_key, stateless_manifest_retired_queue,
};

struct TempDirGuard(PathBuf);
impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let p = std::env::temp_dir().join(format!(
            "trajectdb_retired_queue_{prefix}_{}_{}",
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn make_span(name: &str, ts_offset: u64) -> Span {
    Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        name: name.to_string(),
        start_ns: 1_700_000_000_000_000_000 + ts_offset,
        end_ns: 1_700_000_000_000_000_001 + ts_offset,
        ..Span::default()
    }
}

fn config(prefix: &str, cache: PathBuf) -> StatelessS3Config {
    StatelessS3Config::new(prefix, cache)
        .with_durability(StatelessDurability::Sync)
        .with_gc_grace_secs(60)
        .with_manifest_poll_ttl_ms(0)
}

fn engine(store: Arc<dyn ObjectStore>, prefix: &str, cache: PathBuf) -> StatelessS3ServerEngine {
    StatelessS3ServerEngine::new(store, config(prefix, cache), None).unwrap()
}

fn latest(store: &dyn ObjectStore, prefix: &str) -> ResolvedManifestState {
    load_latest_stateless_manifest_incremental(store, prefix, None, 0)
        .unwrap()
        .expect("manifest must exist")
}

fn live_keys(state: &ResolvedManifestState) -> Vec<String> {
    state
        .manifest
        .segments
        .iter()
        .map(|s| s.object_key.clone())
        .collect()
}

/// Every segment object the latest manifest or its `last_full_version..=latest` chain lists that
/// is missing from `store`.
fn missing_chain_keys(store: &dyn ObjectStore, prefix: &str) -> Vec<String> {
    use trajectdb::storage::stateless_ingest::ManifestFormat;
    let resolved = latest(store, prefix);
    let mut segs = resolved.manifest.segments.clone();
    for ver in resolved.last_full_version.max(1)..=resolved.manifest.version {
        let raw = store.get(&stateless_manifest_key(prefix, ver)).unwrap();
        segs.extend(match StatelessManifestEntry::from_json_bytes(&raw).unwrap().format {
            ManifestFormat::Full { segments } => segments,
            ManifestFormat::Delta { added_segments, .. } => added_segments,
        });
    }
    let mut missing = Vec::new();
    for seg in segs {
        if !store.exists(&seg.object_key).unwrap() {
            missing.push(seg.object_key.clone());
        }
        if let Some(tk) = seg.tidx_object_key
            && !store.exists(&tk).unwrap()
        {
            missing.push(tk);
        }
    }
    missing
}

fn read_ids(store: Arc<dyn ObjectStore>, prefix: &str, cache: PathBuf) -> HashSet<SpanId> {
    engine(store, prefix, cache)
        .read_all_spans(None, None)
        .unwrap()
        .into_iter()
        .map(|s| s.span_id)
        .collect()
}

/// The key prefix shared by a segment's `.tseg` and `.tidx` objects.
fn stem(segment_key: &str) -> String {
    segment_key
        .strip_suffix(".tseg")
        .unwrap_or(segment_key)
        .to_string()
}

fn format_tag(raw: &[u8]) -> Option<String> {
    json::parse(std::str::from_utf8(raw).unwrap())
        .unwrap()
        .get("format")
        .and_then(|x| x.as_str())
        .map(str::to_string)
}

type Gate = (String, Arc<Barrier>, Arc<Barrier>);

/// Hold the caller at `gate` when `key` matches it: the test thread meets it at the first
/// barrier and lets it go at the second. The gate fires once.
fn wait_at(gate: &Mutex<Option<Gate>>, key: &str, matches: fn(&str, &str) -> bool) {
    let hit = {
        let mut slot = gate.lock().unwrap();
        if slot.as_ref().is_some_and(|(k, _, _)| matches(key, k.as_str())) {
            slot.take()
        } else {
            None
        }
    };
    if let Some((_, reached, release)) = hit {
        reached.wait();
        release.wait();
    }
}

/// Object store wrapper that can hold one manifest compare-and-swap and one delete, and can make
/// the segment uploaded last look older than it is.
struct QueueTestStore {
    inner: Arc<dyn ObjectStore>,
    last_segment: Mutex<Option<String>>,
    age_on_cas: Mutex<Option<(String, u64)>>,
    aged: Mutex<Vec<(String, u64)>>,
    cas_gate: Mutex<Option<Gate>>,
    delete_gate: Mutex<Option<Gate>>,
}

impl QueueTestStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            last_segment: Mutex::new(None),
            age_on_cas: Mutex::new(None),
            aged: Mutex::new(Vec::new()),
            cas_gate: Mutex::new(None),
            delete_gate: Mutex::new(None),
        }
    }

    /// When the conditional create of `manifest_key` starts, the segment uploaded last (its
    /// `.tseg` and `.tidx`) reports a Last-Modified time `secs` seconds ago from then on.
    fn age_last_segment_on_cas(&self, manifest_key: String, secs: u64) {
        *self.age_on_cas.lock().unwrap() = Some((manifest_key, secs));
    }

    fn gate_cas(&self, manifest_key: String) -> (Arc<Barrier>, Arc<Barrier>) {
        let (reached, release) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
        *self.cas_gate.lock().unwrap() =
            Some((manifest_key, Arc::clone(&reached), Arc::clone(&release)));
        (reached, release)
    }

    fn gate_delete(&self, key_prefix: String) -> (Arc<Barrier>, Arc<Barrier>) {
        let (reached, release) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
        *self.delete_gate.lock().unwrap() =
            Some((key_prefix, Arc::clone(&reached), Arc::clone(&release)));
        (reached, release)
    }

    fn last_segment(&self) -> String {
        self.last_segment
            .lock()
            .unwrap()
            .clone()
            .expect("a segment was uploaded")
    }

    fn note_upload(&self, key: &str) {
        if key.ends_with(".tseg") {
            *self.last_segment.lock().unwrap() = Some(key.to_string());
        }
    }
}

impl ObjectStore for QueueTestStore {
    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        self.note_upload(key);
        self.inner.put(key, data)
    }
    fn put_if_none_match(&self, key: &str, data: &[u8]) -> Result<bool> {
        self.note_upload(key);
        let age = {
            let mut slot = self.age_on_cas.lock().unwrap();
            if slot.as_ref().is_some_and(|(k, _)| k.as_str() == key) {
                slot.take()
            } else {
                None
            }
        };
        if let Some((_, secs)) = age {
            let seg = self.last_segment();
            self.aged
                .lock()
                .unwrap()
                .push((stem(&seg), now_secs().saturating_sub(secs)));
        }
        wait_at(&self.cas_gate, key, |key, gate| key == gate);
        self.inner.put_if_none_match(key, data)
    }
    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.inner.get(key)
    }
    fn head_size(&self, key: &str) -> Result<Option<u64>> {
        self.inner.head_size(key)
    }
    fn last_modified_secs(&self, key: &str) -> Result<Option<u64>> {
        let aged = self
            .aged
            .lock()
            .unwrap()
            .iter()
            .find(|(s, _)| key.starts_with(s.as_str()))
            .map(|(_, ts)| *ts);
        match aged {
            Some(ts) => Ok(Some(ts)),
            None => self.inner.last_modified_secs(key),
        }
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, start, end_inclusive)
    }
    fn exists(&self, key: &str) -> Result<bool> {
        self.inner.exists(key)
    }
    fn delete(&self, key: &str) -> Result<()> {
        wait_at(&self.delete_gate, key, |key, gate| key.starts_with(gate));
        self.inner.delete(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix)
    }
}

/// A prefix that is not switched keeps writing legacy manifests, compaction queues nothing and
/// orphan GC writes no clock probe.
#[test]
fn unswitched_prefix_keeps_the_legacy_manifest_format() {
    let dir = TempDirGuard::new("legacy");
    let prefix = "rsq/legacy";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let eng = engine(Arc::clone(&store), prefix, dir.0.join("cache"));
    eng.ingest_sync(vec![make_span("legacy_1", 1)]).unwrap();
    eng.ingest_sync(vec![make_span("legacy_2", 2)]).unwrap();
    let stats = eng.compact_segments(2).unwrap().expect("compaction");
    for ver in 1..=stats.manifest_version {
        let raw = store.get(&stateless_manifest_key(prefix, ver)).unwrap();
        let tag = format_tag(&raw);
        assert!(
            matches!(tag.as_deref(), Some("full") | Some("delta")),
            "v{ver} must keep a legacy format tag, got {tag:?}"
        );
        let parsed = json::parse(std::str::from_utf8(&raw).unwrap()).unwrap();
        assert!(parsed.get("retired_segments").is_none(), "v{ver}");
        assert!(parsed.get("gc_grace_secs").is_none(), "v{ver}");
        assert_eq!(stateless_manifest_retired_queue(&raw).unwrap(), None, "v{ver}");
    }
    assert!(latest(store.as_ref(), prefix).retired_queue.is_none());
    gc_orphan_segments(store.as_ref(), prefix, 60).unwrap();
    assert!(
        !store.exists(&format!("{prefix}/stateless_gc/clock")).unwrap(),
        "orphan GC on a legacy prefix must write nothing new"
    );
}

/// The format check of the release before the queued format, copied unchanged: it rejects any
/// other `format` tag.
fn previous_release_format_is_delta(bytes: &[u8]) -> std::result::Result<bool, String> {
    let v = json::parse(std::str::from_utf8(bytes).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    let format_tag = v.get("format").and_then(|x| x.as_str());
    match format_tag {
        Some("delta") => Ok(true),
        Some("full") => Ok(false),
        Some(other) => Err(format!("unsupported stateless manifest format '{other}'")),
        None => Ok(v.get("segments").is_none() && v.get("base_version").is_some()),
    }
}

/// After the switch every manifest, Full or Delta, carries a tag the previous release refuses,
/// so a pod on that release can neither drop the queue nor delete queued segments. The switch
/// is written once.
#[test]
fn previous_release_parser_refuses_switched_manifests() {
    let dir = TempDirGuard::new("old_parser");
    let prefix = "rsq/old_parser";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let eng = engine(Arc::clone(&store), prefix, dir.0.join("cache"));
    eng.ingest_sync(vec![make_span("before", 1)]).unwrap();
    let raw1 = store.get(&stateless_manifest_key(prefix, 1)).unwrap();
    assert_eq!(previous_release_format_is_delta(&raw1), Ok(false));

    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 2);
    eng.ingest_sync(vec![make_span("after", 2)]).unwrap();
    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 3, "switching again writes nothing");
    assert!(!store.exists(&stateless_manifest_key(prefix, 4)).unwrap());

    let raw2 = store.get(&stateless_manifest_key(prefix, 2)).unwrap();
    let raw3 = store.get(&stateless_manifest_key(prefix, 3)).unwrap();
    assert_eq!(format_tag(&raw2).as_deref(), Some(STATELESS_MANIFEST_FORMAT_FULL_QUEUED));
    assert_eq!(format_tag(&raw3).as_deref(), Some(STATELESS_MANIFEST_FORMAT_DELTA_QUEUED));
    for raw in [&raw2, &raw3] {
        let err = previous_release_format_is_delta(raw).expect_err("the previous release must refuse it");
        assert!(err.contains("unsupported stateless manifest format"), "{err}");
        assert!(StatelessManifestEntry::from_json_bytes(raw).is_ok());
        let queue = stateless_manifest_retired_queue(raw).unwrap().expect("queued format");
        assert!(queue.entries.is_empty());
        assert!(queue.gc_grace_secs >= 60);
    }
    let resolved = latest(store.as_ref(), prefix);
    assert_eq!(resolved.manifest.version, 3);
    assert_eq!(resolved.manifest.segments.len(), 2);
    assert!(resolved.retired_queue.is_some());
}

/// Compaction queues its inputs with the output that replaced them. Orphan GC keeps them while
/// the grace runs from their retirement, even when their objects are old, then removes them from
/// the queue and deletes them.
#[test]
fn compaction_queues_inputs_and_gc_deletes_them_after_the_grace() {
    let dir = TempDirGuard::new("queue_and_drain");
    let prefix = "rsq/queue_and_drain";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let eng = engine(Arc::clone(&store), prefix, dir.0.join("cache"));
    let s1 = make_span("drain_1", 1);
    let s2 = make_span("drain_2", 2);
    let (sid1, sid2) = (s1.span_id, s2.span_id);
    let k1 = eng.ingest_sync(vec![s1]).unwrap().segment_key.unwrap();
    let k2 = eng.ingest_sync(vec![s2]).unwrap().segment_key.unwrap();
    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 3);
    let stats = eng.compact_segments(2).unwrap().expect("compaction");
    let out = stats.compacted_segment_key.clone().expect("compaction output");

    let resolved = latest(store.as_ref(), prefix);
    assert_eq!(live_keys(&resolved), vec![out.clone()]);
    let queue = resolved.retired_queue.clone().expect("queued format");
    let queued: HashSet<String> = queue
        .entries
        .iter()
        .map(|e| e.segment.object_key.clone())
        .collect();
    assert_eq!(queued, HashSet::from([k1.clone(), k2.clone()]));
    for e in &queue.entries {
        assert_eq!(e.retired_at_version, stats.manifest_version);
        assert_eq!(e.replaced_by.as_deref(), Some(out.as_str()));
    }

    // The inputs' objects look a day old, but they were retired just now.
    let now = now_secs();
    let (stem1, stem2) = (stem(&k1), stem(&k2));
    let day_old = |k: &str| {
        (k.starts_with(stem1.as_str()) || k.starts_with(stem2.as_str())).then_some(now - 86_400)
    };
    let kept = gc_orphan_segments_with_last_modified(store.as_ref(), prefix, 60, now + 30, day_old)
        .unwrap();
    assert_eq!(kept.retired_kept, 2, "{kept:?}");
    assert_eq!(kept.orphans_deleted, 0, "{kept:?}");
    assert!(store.exists(&k1).unwrap() && store.exists(&k2).unwrap());

    let swept =
        gc_orphan_segments_with_last_modified(store.as_ref(), prefix, 60, now + 120, |_| None)
            .unwrap();
    assert_eq!(swept.retired_kept, 0, "{swept:?}");
    assert!(swept.retired_deleted >= 4, "both objects of both inputs: {swept:?}");
    assert_eq!(swept.retired_restored, 0, "{swept:?}");
    assert!(!store.exists(&k1).unwrap() && !store.exists(&k2).unwrap());
    let after = latest(store.as_ref(), prefix);
    assert_eq!(after.manifest.version, swept.manifest_version);
    assert_eq!(live_keys(&after), vec![out]);
    assert!(after.retired_queue.as_ref().is_some_and(|q| q.entries.is_empty()));
    assert!(missing_chain_keys(store.as_ref(), prefix).is_empty());
    assert_eq!(
        read_ids(Arc::clone(&store), prefix, dir.0.join("cache_r")),
        HashSet::from([sid1, sid2])
    );
}

/// A periodic Full manifest written after a compaction still lists the queue; the Deltas between
/// them carry the queued format and no entries.
#[test]
fn full_snapshot_after_compaction_carries_the_queue() {
    let dir = TempDirGuard::new("carry");
    let prefix = "rsq/carry";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let eng = StatelessS3ServerEngine::new(
        Arc::clone(&store),
        config(prefix, dir.0.join("cache")).with_snapshot_every(4),
        None,
    )
    .unwrap();
    eng.ingest_sync(vec![make_span("carry_1", 1)]).unwrap();
    eng.ingest_sync(vec![make_span("carry_2", 2)]).unwrap();
    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 3);
    assert_eq!(eng.compact_segments(2).unwrap().expect("compaction").manifest_version, 4);
    for i in 0..4u64 {
        eng.ingest_sync(vec![make_span("carry_more", 10 + i)]).unwrap();
    }
    let resolved = latest(store.as_ref(), prefix);
    assert_eq!(resolved.manifest.version, 8);
    assert_eq!(resolved.last_full_version, 8, "v8 is a periodic Full snapshot");
    let raw8 = store.get(&stateless_manifest_key(prefix, 8)).unwrap();
    assert_eq!(format_tag(&raw8).as_deref(), Some(STATELESS_MANIFEST_FORMAT_FULL_QUEUED));
    let queue = stateless_manifest_retired_queue(&raw8).unwrap().expect("queued Full");
    assert_eq!(queue.entries.len(), 2);
    assert!(queue.entries.iter().all(|e| e.retired_at_version == 4));
    assert_eq!(resolved.retired_queue.as_deref(), Some(&queue));
    for ver in 5..8 {
        let raw = store.get(&stateless_manifest_key(prefix, ver)).unwrap();
        assert_eq!(format_tag(&raw).as_deref(), Some(STATELESS_MANIFEST_FORMAT_DELTA_QUEUED));
        assert!(stateless_manifest_retired_queue(&raw).unwrap().is_some_and(|q| q.entries.is_empty()));
    }
}

/// Every Full manifest repeats the queue, so a queue entry leaves out the TraceId Bloom filter
/// (up to about 2,700 bytes of base64) that its segment carried while it was live. After several
/// compaction passes over segments with many traces, each entry stays under 1 KiB and the Full
/// manifest grows by at most that much per retired segment.
#[test]
fn queued_entries_leave_out_trace_bloom_filters() {
    let dir = TempDirGuard::new("entry_size");
    let prefix = "rsq/entry_size";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let eng = engine(Arc::clone(&store), prefix, dir.0.join("cache"));
    // 1,600 distinct traces per batch give each segment the largest inline filter.
    let batch = |tag: u64| -> Vec<Span> {
        (0..1_600u64)
            .map(|i| make_span("entry_size", tag * 10_000 + i))
            .collect()
    };
    eng.ingest_sync(batch(0)).unwrap();
    eng.ingest_sync(batch(1)).unwrap();
    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 3);
    let mut last = 0;
    let mut retired = 0usize;
    for pass in 0..3u64 {
        if pass > 0 {
            eng.ingest_sync(batch(2 * pass)).unwrap();
            eng.ingest_sync(batch(2 * pass + 1)).unwrap();
        }
        let stats = eng.compact_segments(2).unwrap().expect("compaction");
        last = stats.manifest_version;
        retired += stats.input_segments;
    }
    // Each later pass also retires the previous pass's output.
    assert!(retired >= 8, "{retired} segments retired");

    let raw = store.get(&stateless_manifest_key(prefix, last)).unwrap();
    assert_eq!(format_tag(&raw).as_deref(), Some(STATELESS_MANIFEST_FORMAT_FULL_QUEUED));
    let parsed = json::parse(std::str::from_utf8(&raw).unwrap()).unwrap();
    let live = parsed
        .get("segments")
        .and_then(|x| x.as_array())
        .expect("segments");
    assert_eq!(live.len(), 1);
    assert!(
        live.iter().all(|s| s.get("trace_bloom_b64").is_some()),
        "a live segment keeps its filter"
    );
    let queued = parsed
        .get("retired_segments")
        .and_then(|x| x.as_array())
        .expect("retired_segments");
    // No GC ran, so every segment the passes retired is still queued.
    assert_eq!(queued.len(), retired);
    for entry in queued {
        let encoded = entry.to_canonical_string();
        let seg = entry.get("segment").expect("segment");
        assert!(seg.get("object_key").is_some(), "{encoded}");
        assert!(seg.get("trace_bloom_b64").is_none(), "{encoded}");
        assert!(encoded.len() <= 1_024, "a queue entry takes {} bytes", encoded.len());
    }
    let live_bytes: usize = live.iter().map(|s| s.to_canonical_string().len()).sum();
    assert!(
        raw.len() <= live_bytes + queued.len() * 1_024 + 512,
        "Full manifest of {} bytes with {} live bytes and {} queue entries",
        raw.len(),
        live_bytes,
        queued.len()
    );

    // The decoded queue matches the manifest, and the segments read back in full.
    let resolved = latest(store.as_ref(), prefix);
    let queue = resolved.retired_queue.clone().expect("queued format");
    assert_eq!(queue.entries.len(), retired);
    assert!(queue.entries.iter().all(|e| e.segment.trace_bloom_b64.is_none()));
    // Six batches were ingested.
    assert_eq!(
        read_ids(Arc::clone(&store), prefix, dir.0.join("cache_r")).len(),
        6 * 1_600
    );
}

/// A GC pass on another pod reads the manifest before a late compaction commit and is about to
/// delete the compaction output as an old orphan. The commit then lands while the output still
/// exists. The writer rolls the commit back (the legacy format keeps it), so when the pass
/// deletes the output no listed object is missing and no row is lost.
#[test]
fn late_compaction_commit_rolls_back_before_a_pre_commit_gc_pass_deletes_its_output() {
    let dir = TempDirGuard::new("pre_commit_gc");
    let prefix = "rsq/pre_commit_gc";
    let backing: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let store = Arc::new(QueueTestStore::new(Arc::clone(&backing)));
    let eng = Arc::new(engine(
        store.clone() as Arc<dyn ObjectStore>,
        prefix,
        dir.0.join("cache"),
    ));
    let s1 = make_span("pre_commit_1", 1);
    let s2 = make_span("pre_commit_2", 2);
    let (sid1, sid2) = (s1.span_id, s2.span_id);
    let k1 = eng.ingest_sync(vec![s1]).unwrap().segment_key.unwrap();
    let k2 = eng.ingest_sync(vec![s2]).unwrap().segment_key.unwrap();
    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 3);

    // The compaction commit (v4) lands 120 s after its output was uploaded: past the 30 s commit
    // deadline and the 60 s grace.
    let v4 = stateless_manifest_key(prefix, 4);
    store.age_last_segment_on_cas(v4.clone(), 120);
    let (cas_reached, cas_release) = store.gate_cas(v4);
    let eng_c = Arc::clone(&eng);
    let compaction = std::thread::spawn(move || eng_c.compact_segments(2));
    cas_reached.wait();
    let out = store.last_segment();

    // The other pod's pass reads v3, where the output is an old orphan, and is held at its
    // first delete of the output's objects.
    let (del_reached, del_release) = store.gate_delete(stem(&out));
    let gc_store = Arc::clone(&store);
    let gc_prefix = prefix.to_string();
    let gc = std::thread::spawn(move || gc_orphan_segments(gc_store.as_ref(), &gc_prefix, 60));
    del_reached.wait();

    cas_release.wait();
    let err = compaction
        .join()
        .unwrap()
        .expect_err("a late compaction commit must not be acknowledged");
    assert!(
        err.to_string().contains("rolled back") && !err.to_string().contains("is still present"),
        "the late commit must be rolled back, not kept: {err}"
    );

    del_release.wait();
    let gc_stats = gc.join().unwrap().unwrap();
    assert_eq!(gc_stats.manifest_version, 3, "{gc_stats:?}");
    assert!(gc_stats.orphans_deleted >= 1, "{gc_stats:?}");
    assert!(!backing.exists(&out).unwrap());

    let resolved = latest(backing.as_ref(), prefix);
    let live = live_keys(&resolved);
    assert!(live.contains(&k1) && live.contains(&k2), "{live:?}");
    assert!(!live.contains(&out), "{live:?}");
    let queue = resolved.retired_queue.expect("queued format");
    assert!(
        queue
            .entries
            .iter()
            .any(|e| e.segment.object_key == out && e.replaced_by.is_none()),
        "the rolled-back output is queued: {queue:?}"
    );
    assert!(
        !queue
            .entries
            .iter()
            .any(|e| e.segment.object_key == k1 || e.segment.object_key == k2),
        "restored inputs leave the queue: {queue:?}"
    );
    assert!(missing_chain_keys(backing.as_ref(), prefix).is_empty());
    assert_eq!(
        read_ids(Arc::clone(&backing), prefix, dir.0.join("cache_r")),
        HashSet::from([sid1, sid2])
    );
}

/// GC's queue removal commits before the writer's rollback. The rollback finds an input that
/// is neither listed nor queued and keeps the compaction, whose output is listed and present.
#[test]
fn gc_queue_removal_before_the_rollback_keeps_the_compaction() {
    let dir = TempDirGuard::new("gc_first");
    let prefix = "rsq/gc_first";
    let backing: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let store = Arc::new(QueueTestStore::new(Arc::clone(&backing)));
    let eng = Arc::new(engine(
        store.clone() as Arc<dyn ObjectStore>,
        prefix,
        dir.0.join("cache"),
    ));
    let s1 = make_span("gc_first_1", 1);
    let s2 = make_span("gc_first_2", 2);
    let (sid1, sid2) = (s1.span_id, s2.span_id);
    let k1 = eng.ingest_sync(vec![s1]).unwrap().segment_key.unwrap();
    let k2 = eng.ingest_sync(vec![s2]).unwrap().segment_key.unwrap();
    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 3);

    // v4 lands 35 s after the output upload: past the commit deadline, inside the grace. The
    // writer's rollback (v5) is held.
    store.age_last_segment_on_cas(stateless_manifest_key(prefix, 4), 35);
    let (rb_reached, rb_release) = store.gate_cas(stateless_manifest_key(prefix, 5));
    let eng_c = Arc::clone(&eng);
    let compaction = std::thread::spawn(move || eng_c.compact_segments(2));
    rb_reached.wait();
    let out = store.last_segment();

    // A GC pass after the grace: the output is listed and present, so the inputs leave the queue
    // (v5) and are deleted.
    let stats = gc_orphan_segments_with_last_modified(
        store.as_ref(),
        prefix,
        60,
        now_secs() + 3_600,
        |_| None,
    )
    .unwrap();
    assert_eq!(stats.manifest_version, 5, "{stats:?}");
    assert_eq!(stats.retired_restored, 0, "{stats:?}");
    assert!(stats.retired_deleted >= 4, "{stats:?}");
    assert!(!backing.exists(&k1).unwrap() && !backing.exists(&k2).unwrap());

    rb_release.wait();
    let err = compaction
        .join()
        .unwrap()
        .expect_err("a compaction past its commit deadline must not be acknowledged");
    assert!(
        err.to_string().contains("compaction kept")
            && err.to_string().contains("left the retired-segment queue"),
        "the rollback must keep the compaction: {err}"
    );
    assert!(
        !err.to_string().contains("CRITICAL") && !err.to_string().contains("ALSO failed"),
        "keeping the compaction is not a failed rollback: {err}"
    );
    let resolved = latest(backing.as_ref(), prefix);
    assert_eq!(resolved.manifest.version, 5, "the refused rollback writes nothing");
    assert_eq!(live_keys(&resolved), vec![out.clone()]);
    assert!(backing.exists(&out).unwrap());
    assert!(missing_chain_keys(backing.as_ref(), prefix).is_empty());
    assert_eq!(
        read_ids(Arc::clone(&backing), prefix, dir.0.join("cache_r")),
        HashSet::from([sid1, sid2])
    );
}

/// The writer's rollback commits before GC's queue removal. The inputs are listed again, and GC
/// later removes the queued output and deletes only it.
#[test]
fn rollback_before_gc_queue_removal_restores_the_inputs() {
    let dir = TempDirGuard::new("rollback_first");
    let prefix = "rsq/rollback_first";
    let backing: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let store = Arc::new(QueueTestStore::new(Arc::clone(&backing)));
    let eng = engine(store.clone() as Arc<dyn ObjectStore>, prefix, dir.0.join("cache"));
    let s1 = make_span("rollback_first_1", 1);
    let s2 = make_span("rollback_first_2", 2);
    let (sid1, sid2) = (s1.span_id, s2.span_id);
    let k1 = eng.ingest_sync(vec![s1]).unwrap().segment_key.unwrap();
    let k2 = eng.ingest_sync(vec![s2]).unwrap().segment_key.unwrap();
    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 3);

    store.age_last_segment_on_cas(stateless_manifest_key(prefix, 4), 35);
    let err = eng
        .compact_segments(2)
        .expect_err("a compaction past its commit deadline must not be acknowledged");
    assert!(
        err.to_string().contains("rolled back") && !err.to_string().contains("is still present"),
        "the output is still present, but the queued format rolls the commit back: {err}"
    );
    let out = store.last_segment();
    let rolled_back = latest(backing.as_ref(), prefix);
    assert_eq!(rolled_back.manifest.version, 5);
    assert_eq!(live_keys(&rolled_back), vec![k1.clone(), k2.clone()]);
    let queue = rolled_back.retired_queue.clone().expect("queued format");
    assert_eq!(queue.entries.len(), 1, "{queue:?}");
    assert_eq!(queue.entries[0].segment.object_key, out);

    let stats = gc_orphan_segments_with_last_modified(
        store.as_ref(),
        prefix,
        60,
        now_secs() + 3_600,
        |_| None,
    )
    .unwrap();
    assert_eq!(stats.manifest_version, 6, "{stats:?}");
    assert!(stats.retired_deleted >= 2, "{stats:?}");
    assert!(!backing.exists(&out).unwrap());
    assert!(backing.exists(&k1).unwrap() && backing.exists(&k2).unwrap());
    assert!(missing_chain_keys(backing.as_ref(), prefix).is_empty());
    assert_eq!(
        read_ids(Arc::clone(&backing), prefix, dir.0.join("cache_r")),
        HashSet::from([sid1, sid2])
    );
}

/// The compaction output is listed but missing, as when a writer stopped after a late commit
/// whose output a pre-commit GC pass deleted. Once the inputs' grace has passed, GC puts them
/// back at the output's rank instead of deleting them.
#[test]
fn gc_restores_the_inputs_of_a_listed_output_that_is_missing() {
    let dir = TempDirGuard::new("restore");
    let prefix = "rsq/restore";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let eng = engine(Arc::clone(&store), prefix, dir.0.join("cache"));
    let s1 = make_span("restore_1", 1);
    let s2 = make_span("restore_2", 2);
    let (sid1, sid2) = (s1.span_id, s2.span_id);
    let (tid1, tid2) = (s1.trace_id, s2.trace_id);
    let k1 = eng.ingest_sync(vec![s1]).unwrap().segment_key.unwrap();
    let k2 = eng.ingest_sync(vec![s2]).unwrap().segment_key.unwrap();
    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 3);
    eng.compact_segments(2).unwrap().expect("compaction");
    let compacted = latest(store.as_ref(), prefix);
    let out_seg = compacted.manifest.segments[0].clone();
    store.delete(&out_seg.object_key).unwrap();
    if let Some(ref tk) = out_seg.tidx_object_key {
        store.delete(tk).unwrap();
    }

    let stats =
        gc_orphan_segments_with_last_modified(store.as_ref(), prefix, 60, now_secs() + 120, |_| {
            None
        })
        .unwrap();
    assert_eq!(stats.retired_restored, 2, "{stats:?}");
    assert_eq!(stats.retired_deleted, 0, "{stats:?}");
    let restored = latest(store.as_ref(), prefix);
    assert_eq!(restored.manifest.version, 5);
    assert_eq!(live_keys(&restored), vec![k1, k2]);
    assert!(restored.retired_queue.as_ref().is_some_and(|q| q.entries.is_empty()));
    assert!(missing_chain_keys(store.as_ref(), prefix).is_empty());
    assert_eq!(
        read_ids(Arc::clone(&store), prefix, dir.0.join("cache_r")),
        HashSet::from([sid1, sid2])
    );
    // The queue kept no TraceId Bloom filters, so the restored segments carry none and a trace
    // lookup reads them instead of skipping them.
    assert!(
        restored
            .manifest
            .segments
            .iter()
            .all(|s| s.trace_bloom_b64.is_none())
    );
    let reader = engine(Arc::clone(&store), prefix, dir.0.join("cache_t"));
    for (tid, sid) in [(tid1, sid1), (tid2, sid2)] {
        let found: Vec<SpanId> = reader
            .read_trace_spans(tid)
            .unwrap()
            .into_iter()
            .map(|s| s.span_id)
            .collect();
        assert_eq!(found, vec![sid], "trace lookup after the restore");
    }
}

/// When the listed output and one of its inputs are both missing, GC can restore nothing: it
/// keeps the inputs queued, writes no manifest and deletes neither the other input nor anything
/// else.
#[test]
fn gc_keeps_the_queue_when_an_output_and_an_input_are_missing() {
    let dir = TempDirGuard::new("hold");
    let prefix = "rsq/hold";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let eng = engine(Arc::clone(&store), prefix, dir.0.join("cache"));
    let k1 = eng
        .ingest_sync(vec![make_span("hold_1", 1)])
        .unwrap()
        .segment_key
        .unwrap();
    let k2 = eng
        .ingest_sync(vec![make_span("hold_2", 2)])
        .unwrap()
        .segment_key
        .unwrap();
    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 3);
    eng.compact_segments(2).unwrap().expect("compaction");
    let out_seg = latest(store.as_ref(), prefix).manifest.segments[0].clone();
    store.delete(&out_seg.object_key).unwrap();
    store.delete(&k1).unwrap();

    let stats =
        gc_orphan_segments_with_last_modified(store.as_ref(), prefix, 60, now_secs() + 120, |_| {
            None
        })
        .unwrap();
    assert_eq!(stats.retired_restored, 0, "{stats:?}");
    assert_eq!(stats.retired_deleted, 0, "{stats:?}");
    assert!(store.exists(&k2).unwrap(), "the remaining input must be kept");
    let held = latest(store.as_ref(), prefix);
    assert_eq!(held.manifest.version, 4, "nothing can be restored, so nothing is written");
    assert_eq!(held.retired_queue.map(|q| q.entries.len()), Some(2));
}

/// The grace counts from the later of the writer's clock and the store's Last-Modified time of
/// the retiring manifest, so a writer clock behind the store does not shorten it.
#[test]
fn retirement_counts_from_the_later_of_writer_and_store_clocks() {
    let dir = TempDirGuard::new("skew");
    let prefix = "rsq/skew";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let eng = engine(Arc::clone(&store), prefix, dir.0.join("cache"));
    let k1 = eng
        .ingest_sync(vec![make_span("skew_1", 1)])
        .unwrap()
        .segment_key
        .unwrap();
    eng.ingest_sync(vec![make_span("skew_2", 2)]).unwrap();
    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 3);
    assert_eq!(eng.compact_segments(2).unwrap().expect("compaction").manifest_version, 4);

    // The store's clock is 120 s ahead of the writer's when v4 is written.
    let now = now_secs();
    let v4 = stateless_manifest_key(prefix, 4);
    let store_clock = |k: &str| (k == v4).then_some(now + 120);
    let early =
        gc_orphan_segments_with_last_modified(store.as_ref(), prefix, 60, now + 90, store_clock)
            .unwrap();
    assert_eq!(early.retired_kept, 2, "{early:?}");
    assert_eq!(early.retired_deleted, 0, "{early:?}");
    assert!(store.exists(&k1).unwrap());

    let due =
        gc_orphan_segments_with_last_modified(store.as_ref(), prefix, 60, now + 200, store_clock)
            .unwrap();
    assert!(due.retired_deleted >= 4, "{due:?}");
    assert!(!store.exists(&k1).unwrap());
}

/// The object store as seen by a writer whose clock runs `behind_secs` behind the store's:
/// every Last-Modified time reads that much later than the writer's own clock. The store's
/// clock is the test's clock. An object whose Last-Modified time the inner store does not
/// report gets the time it was written through this wrapper.
struct WriterClockBehind {
    inner: Arc<QueueTestStore>,
    behind_secs: u64,
    written_at: Mutex<std::collections::HashMap<String, u64>>,
}

impl WriterClockBehind {
    fn new(inner: Arc<QueueTestStore>, behind_secs: u64) -> Self {
        Self {
            inner,
            behind_secs,
            written_at: Mutex::new(std::collections::HashMap::new()),
        }
    }

    fn note_write(&self, key: &str) {
        self.written_at
            .lock()
            .unwrap()
            .insert(key.to_string(), now_secs());
    }
}

impl ObjectStore for WriterClockBehind {
    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        self.inner.put(key, data)?;
        self.note_write(key);
        Ok(())
    }
    fn put_if_none_match(&self, key: &str, data: &[u8]) -> Result<bool> {
        let created = self.inner.put_if_none_match(key, data)?;
        if created {
            self.note_write(key);
        }
        Ok(created)
    }
    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.inner.get(key)
    }
    fn head_size(&self, key: &str) -> Result<Option<u64>> {
        self.inner.head_size(key)
    }
    fn last_modified_secs(&self, key: &str) -> Result<Option<u64>> {
        let store_secs = match self.inner.last_modified_secs(key)? {
            Some(t) => Some(t),
            None => self.written_at.lock().unwrap().get(key).copied(),
        };
        Ok(store_secs.map(|t| t + self.behind_secs))
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, start, end_inclusive)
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

/// The writer's clock is 120 s behind the object store's, and a compaction commit lands 90 s
/// after its output was uploaded, in store time: past the 30 s commit deadline and the 60 s
/// grace. Against the writer's clock the output looks new, but its age in store time alone,
/// from the output's Last-Modified time to that of the commit's manifest object, is past the
/// deadline, so the writer rolls the commit back. A GC pass on a pod with a correct clock that
/// read the manifest before the commit deletes the output, and no listed object is missing and
/// no row is lost.
#[test]
fn late_commit_is_rolled_back_by_store_time_when_the_writer_clock_is_behind() {
    let dir = TempDirGuard::new("writer_behind");
    let prefix = "rsq/writer_behind";
    let backing: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let store = Arc::new(QueueTestStore::new(Arc::clone(&backing)));
    let writer_view: Arc<dyn ObjectStore> =
        Arc::new(WriterClockBehind::new(Arc::clone(&store), 120));
    let eng = Arc::new(engine(writer_view, prefix, dir.0.join("cache")));
    let s1 = make_span("writer_behind_1", 1);
    let s2 = make_span("writer_behind_2", 2);
    let (sid1, sid2) = (s1.span_id, s2.span_id);
    let k1 = eng.ingest_sync(vec![s1]).unwrap().segment_key.unwrap();
    let k2 = eng.ingest_sync(vec![s2]).unwrap().segment_key.unwrap();
    assert_eq!(eng.finalize_retired_segment_queue().unwrap(), 3);

    let v4 = stateless_manifest_key(prefix, 4);
    store.age_last_segment_on_cas(v4.clone(), 90);
    let (cas_reached, cas_release) = store.gate_cas(v4);
    let eng_c = Arc::clone(&eng);
    let compaction = std::thread::spawn(move || eng_c.compact_segments(2));
    cas_reached.wait();
    let out = store.last_segment();

    // A pod with a correct clock reads v3, where the output is a 90 s old orphan, and is held
    // at its first delete of the output's objects.
    let (del_reached, del_release) = store.gate_delete(stem(&out));
    let gc_store = Arc::clone(&store);
    let gc_prefix = prefix.to_string();
    let gc = std::thread::spawn(move || gc_orphan_segments(gc_store.as_ref(), &gc_prefix, 60));
    del_reached.wait();

    cas_release.wait();
    let err = compaction
        .join()
        .unwrap()
        .expect_err("a commit late in store time must not be acknowledged");
    let msg = err.to_string();
    assert!(
        msg.contains("rolled back") && !msg.contains("is still present"),
        "the late commit must be rolled back, not kept: {msg}"
    );
    assert!(
        msg.contains("wall_age=0s") && msg.contains("store_age="),
        "the writer's clock saw no age; the store-time age caught the late commit: {msg}"
    );

    del_release.wait();
    let gc_stats = gc.join().unwrap().unwrap();
    assert_eq!(gc_stats.manifest_version, 3, "{gc_stats:?}");
    assert!(gc_stats.orphans_deleted >= 1, "{gc_stats:?}");
    assert!(!backing.exists(&out).unwrap());

    let live = live_keys(&latest(backing.as_ref(), prefix));
    assert!(live.contains(&k1) && live.contains(&k2), "{live:?}");
    assert!(!live.contains(&out), "{live:?}");
    assert!(missing_chain_keys(backing.as_ref(), prefix).is_empty());
    assert_eq!(
        read_ids(Arc::clone(&backing), prefix, dir.0.join("cache_r")),
        HashSet::from([sid1, sid2])
    );
}

/// The compactor switch leaves a prefix without a stateless manifest alone and switches a
/// stateless prefix once.
#[test]
fn compactor_switch_skips_prefixes_without_a_stateless_manifest() {
    let dir = TempDirGuard::new("compactor");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let empty = StatelessCompactor::new(
        "rsq-empty",
        Arc::clone(&store),
        "rsq/empty",
        dir.0.join("scratch_empty"),
        None,
    )
    .unwrap();
    assert_eq!(empty.finalize_stateless_manifest(60).unwrap(), None);
    assert!(store.list("rsq/empty/").unwrap().is_empty());

    let eng = engine(Arc::clone(&store), "rsq/stateless", dir.0.join("cache"));
    eng.ingest_sync(vec![make_span("compactor_1", 1)]).unwrap();
    let compactor = StatelessCompactor::new(
        "rsq-stateless",
        Arc::clone(&store),
        "rsq/stateless",
        dir.0.join("scratch"),
        None,
    )
    .unwrap();
    assert_eq!(compactor.finalize_stateless_manifest(60).unwrap(), Some(2));
    assert_eq!(compactor.finalize_stateless_manifest(60).unwrap(), Some(2));
    assert!(latest(store.as_ref(), "rsq/stateless").retired_queue.is_some());
}

/// `trajectdb gc --finalize-stateless-manifest` switches the prefix and reports the version.
#[test]
fn gc_command_switch_finalizes_the_stateless_manifest() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let dir = TempDirGuard::new("cli");
    let store_dir = dir.0.join("objects");
    fs::create_dir_all(&store_dir).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFsObjectStore::new(&store_dir).unwrap());
    let eng = engine(Arc::clone(&store), "rsq-cli", dir.0.join("cache"));
    eng.ingest_sync(vec![make_span("cli_1", 1)]).unwrap();

    let out = Command::new(bin)
        .env_remove("TRAJECTDB_STATELESS_PREFIX")
        .env_remove("TRAJECTDB_OBJECT_STORE_PREFIXES")
        .args([
            "gc",
            "--object-store-dir",
            store_dir.to_str().unwrap(),
            "--object-store-prefix",
            "rsq-cli",
            "--finalize-stateless-manifest",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("retired-segment queue format from v2"),
        "stdout: {stdout}"
    );
    let resolved = latest(store.as_ref(), "rsq-cli");
    assert_eq!(resolved.manifest.version, 2);
    assert!(resolved.retired_queue.is_some());
    assert_eq!(resolved.manifest.segments.len(), 1);
}
