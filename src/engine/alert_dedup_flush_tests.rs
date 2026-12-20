//! Alert LWW dedup records and the flushes that prune the WAL. `pause_before_alert_evaluation`
//! stops one engine's next local span batch after the batch is committed and fed to the
//! views, right before it evaluates continuous alerts.
use super::*;
use crate::query::streaming_alerts::{
    AlertCondition, AlertSeverity, AlertSinkConfig, ComparisonOp,
};
use crate::storage::object_store::LocalFsObjectStore;
use std::sync::mpsc;
use std::time::Duration;

const BASE_NS: u64 = 1_760_000_040_000_000_000;

type Pause = (mpsc::Sender<()>, mpsc::Receiver<()>);

/// `(engine instance, (signal "committed", wait for "resume"))`.
static PAUSES: Mutex<Vec<(u64, Pause)>> = Mutex::new(Vec::new());

/// Called by local span ingest right before the batch evaluates continuous alerts.
pub(super) fn pause_before_alert_evaluation(db: &TrajectDb) {
    let pause = {
        let mut pauses = PAUSES.lock().unwrap_or_else(|p| p.into_inner());
        pauses
            .iter()
            .position(|(id, _)| *id == db.instance_id)
            .map(|i| pauses.swap_remove(i).1)
    };
    if let Some((reached, resume)) = pause {
        let _ = reached.send(());
        let _ = resume.recv_timeout(Duration::from_secs(120));
    }
}

/// Returns `(committed, resume)` for the next local span batch on `db` that evaluates alerts.
fn pause_next_evaluation(db: &TrajectDb) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (reached_tx, reached_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    PAUSES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .push((db.instance_id, (reached_tx, resume_rx)));
    (reached_rx, resume_tx)
}

struct Directory(PathBuf);

impl Directory {
    fn new(tag: &str) -> Self {
        Self(std::env::temp_dir().join(format!(
            "tdb_alert_dedup_flush_{tag}_{}",
            SpanId::new_random().to_hex()
        )))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn trace() -> TraceId {
    TraceId([7u8; 16])
}

/// Version `ver` of span `i`, costing `cost`.
fn lww_span(i: u64, cost: f64, ver: i64) -> Span {
    let mut attributes = BTreeMap::new();
    attributes.insert("_version".into(), JsonValue::Int(ver));
    Span {
        trace_id: trace(),
        span_id: SpanId((i + 1).to_be_bytes()),
        name: "llm".into(),
        model: "gpt-x".into(),
        start_ns: BASE_NS + 1_000,
        end_ns: BASE_NS + 11_000,
        cost_usd: cost,
        attributes,
        ..Default::default()
    }
}

/// Fires once per evaluated span version whose cost is above 0.5.
fn cost_rule() -> AlertRule {
    AlertRule {
        name: "cost".into(),
        tenant_id: "default".into(),
        is_global_superuser: false,
        metric_name: "cost_usd".into(),
        enabled: true,
        severity: AlertSeverity::Warning,
        condition: AlertCondition::MetricThreshold {
            op: ComparisonOp::Gt,
            threshold: 0.5,
            consecutive_breaches: 1,
        },
        cooldown_ms: 0,
        dedup_window_secs: 0,
        sink: AlertSinkConfig::InMemoryRing,
        created_ns: 1,
    }
}

fn fired(db: &TrajectDb) -> usize {
    db.alert_history(Some("default"), 1_000).len()
}

fn dedup_dir(db: &TrajectDb) -> PathBuf {
    db.storage_root.join("alerts").join("lww_dedup")
}

fn has_run_file(dir: &Path) -> bool {
    std::fs::read_dir(dir)
        .map(|rd| {
            rd.flatten()
                .any(|e| e.path().extension().is_some_and(|x| x == "rrun"))
        })
        .unwrap_or(false)
}

fn any_file_contains(dir: &Path, needle: &[u8]) -> bool {
    std::fs::read_dir(dir)
        .map(|rd| {
            rd.flatten().any(|e| {
                std::fs::read(e.path())
                    .is_ok_and(|bytes| bytes.windows(needle.len()).any(|w| w == needle))
            })
        })
        .unwrap_or(false)
}

/// The flags byte of the dedup manifest's sealed envelope: 1 when it is encrypted.
fn manifest_flags(dir: &Path) -> u8 {
    std::fs::read(dir.join("manifest.tald")).unwrap()[6]
}

/// A span batch that is committed but has not evaluated its alerts yet holds off a flush
/// until it has, so the flush moves the batch's dedup record to disk before it prunes the
/// batch's WAL. After a drop without another flush, as after kill -9, the reopened engine
/// still skips an unchanged update.
#[test]
fn a_flush_waits_for_alert_evaluation_before_it_prunes_the_wal() {
    let dir = Directory::new("evaluation");
    {
        let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
        db.create_continuous_alert(cost_rule(), true).unwrap();
        let (committed, resume) = pause_next_evaluation(&db);
        let db_ref = &db;
        std::thread::scope(|s| {
            let ingest = s.spawn(move || db_ref.ingest_spans_dedup(vec![lww_span(0, 1.0, 1)]));
            committed
                .recv_timeout(Duration::from_secs(60))
                .expect("the batch committed");
            let (done_tx, done_rx) = mpsc::channel();
            let flush = s.spawn(move || {
                let res = db_ref.flush();
                let _ = done_tx.send(());
                res
            });
            let finished_early = done_rx.recv_timeout(Duration::from_millis(500)).is_ok();
            resume.send(()).unwrap();
            ingest.join().unwrap().unwrap();
            flush.join().unwrap().unwrap();
            assert!(
                !finished_early,
                "a flush finished while a committed batch had not evaluated its alerts"
            );
        });
        assert_eq!(fired(&db), 1);
        // Dropped without another FLUSH, as after kill -9.
    }
    let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
    db.ingest_spans_dedup(vec![lww_span(0, 1.0, 2)]).unwrap();
    assert_eq!(fired(&db), 0, "the unchanged update stays silent after reopen");
    db.ingest_spans_dedup(vec![lww_span(0, 2.0, 3)]).unwrap();
    assert_eq!(fired(&db), 1, "a changed metric still fires");
}

/// Local mode: an auto-flush small enough to run on the ingest thread moves the dedup records
/// to runs before it prunes the WAL, also during replicated apply, so a restart without
/// `FLUSH` still skips an unchanged update.
#[test]
fn local_auto_flush_checkpoints_alert_dedup_before_it_prunes_the_wal() {
    const SPANS: u64 = 8;
    for during_apply in [false, true] {
        let dir = Directory::new("local_auto_flush");
        let config = || {
            let mut cfg = DbConfig::new(&dir.0);
            cfg.span_memtable_flush_rows = SPANS as usize;
            cfg
        };
        let batch =
            |ver: i64| -> Vec<Span> { (0..SPANS).map(|i| lww_span(i, 1.0, ver)).collect() };
        {
            let db = TrajectDb::open(config()).unwrap();
            db.create_continuous_alert(cost_rule(), true).unwrap();
            if during_apply {
                crate::cluster::multi_raft::with_raft_apply_entry_for_test(0, 1, || {
                    db.ingest_spans(batch(1))
                })
                .unwrap();
            } else {
                db.ingest_spans(batch(1)).unwrap();
            }
            assert_eq!(fired(&db), SPANS as usize);
            assert!(
                has_run_file(&dedup_dir(&db)),
                "during_apply = {during_apply}: the auto-flush moved the records to runs"
            );
            // Dropped without FLUSH, as after kill -9.
        }
        let db = TrajectDb::open(config()).unwrap();
        db.ingest_spans(batch(2)).unwrap();
        assert_eq!(
            fired(&db),
            0,
            "during_apply = {during_apply}: unchanged updates stay silent after reopen"
        );
    }
}

/// Object-store primary mode during replicated apply: the auto-flush that a replicated batch
/// starts moves the dedup records to runs before it prunes the WAL, so a restart without
/// `FLUSH` still skips an unchanged update.
#[test]
fn object_store_primary_auto_flush_during_replicated_apply_checkpoints_alert_dedup() {
    const SPANS: u64 = 8;
    let dir = Directory::new("osp_apply");
    let store: Arc<dyn ObjectStore> =
        Arc::new(LocalFsObjectStore::new(dir.0.join("store")).unwrap());
    let config = || {
        let mut cfg = DbConfig::new(dir.0.join("data"));
        cfg.cold_store = Some(Arc::clone(&store));
        cfg.object_store_primary = true;
        cfg.object_store_prefix = "alert-dedup".into();
        cfg.span_memtable_flush_rows = SPANS as usize;
        cfg
    };
    let batch = |ver: i64| -> Vec<Span> { (0..SPANS).map(|i| lww_span(i, 1.0, ver)).collect() };
    {
        let db = TrajectDb::open(config()).unwrap();
        db.create_continuous_alert(cost_rule(), true).unwrap();
        crate::cluster::multi_raft::with_raft_apply_entry_for_test(0, 1, || {
            db.ingest_spans(batch(1))
        })
        .unwrap();
        assert_eq!(fired(&db), SPANS as usize);
        let dedup = dedup_dir(&db);
        assert!(
            dedup.join("manifest.tald").exists(),
            "the auto-flush during apply wrote the dedup manifest"
        );
        assert!(has_run_file(&dedup), "the auto-flush during apply moved the records to runs");
        // Dropped without FLUSH, as after kill -9.
    }
    let db = TrajectDb::open(config()).unwrap();
    db.ingest_spans(batch(2)).unwrap();
    assert_eq!(fired(&db), 0, "unchanged updates stay silent after reopen");
}

/// Enabling TDE rewrites the dedup runs and manifest encrypted at once, including records
/// still in memory, so no tenant, trace or span ID stays on disk in plaintext until the next
/// flush.
#[test]
fn enabling_tde_rewrites_the_alert_dedup_records_encrypted() {
    let dir = Directory::new("tde");
    let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
    db.create_continuous_alert(cost_rule(), true).unwrap();
    db.ingest_spans_dedup(vec![lww_span(0, 1.0, 1)]).unwrap();
    db.flush().unwrap();
    let dedup = dedup_dir(&db);
    let trace_hex = trace().to_hex();
    assert!(has_run_file(&dedup));
    assert!(
        any_file_contains(&dedup, trace_hex.as_bytes()),
        "control: the runs are plaintext before TDE"
    );
    assert_eq!(manifest_flags(&dedup), 0, "control: the manifest is plaintext before TDE");
    // This record is only in memory when TDE is enabled.
    db.ingest_spans_dedup(vec![lww_span(1, 1.0, 1)]).unwrap();
    assert_eq!(fired(&db), 2);

    db.rotate_encryption_key(1, [0x42; 32]).unwrap();
    assert!(has_run_file(&dedup));
    assert!(
        !any_file_contains(&dedup, trace_hex.as_bytes()),
        "no plaintext dedup run or manifest remains"
    );
    assert_eq!(manifest_flags(&dedup), 1, "the manifest is encrypted");
    // Both records still hold.
    db.ingest_spans_dedup(vec![lww_span(0, 1.0, 2), lww_span(1, 1.0, 2)])
        .unwrap();
    assert_eq!(fired(&db), 2);
}
