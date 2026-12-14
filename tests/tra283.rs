//! Exercise public custom-table entry points without relying on timing ratios.
use std::{
    fs,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};
use trajectdb::{
    codec::json::JsonValue,
    model::ids::SpanId,
    storage::custom_tables::{
        CustomColDef, CustomColType, CustomRow, CustomTableEngine, CustomTableSchema,
        CustomTableStore,
    },
};
const HANG: Duration = Duration::from_secs(30);
struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("ct_lock_{}", SpanId::new_random().to_hex())))
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn add(store: &CustomTableStore, name: &str) {
    store
        .create_table(
            CustomTableSchema::new(
                name,
                vec![CustomColDef::new("id", CustomColType::UInt64)],
                CustomTableEngine::MergeTree,
                vec!["id".into()],
            ),
            false,
        )
        .unwrap();
}
fn row(n: i64) -> CustomRow {
    [("id".into(), JsonValue::Int(n))].into()
}
#[test]
fn paused_join_does_not_serialize_other_tables_or_same_table_batches() {
    let dir = Dir::new();
    let store = Arc::new(CustomTableStore::open(&dir.0).unwrap());
    add(&store, "Big");
    add(&store, "Small");
    for i in 0..4 {
        store.insert_rows("Big", vec![row(i)]).unwrap();
        store.flush_table("Big").unwrap();
    }
    let (entered, wait) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let resume = Mutex::new(resume);
    let paused = AtomicBool::new(false);
    let scanned = AtomicUsize::new(0);
    let scanner = store.clone();
    let scan = thread::spawn(move || {
        let supported = scanner
            .scan_segment_tiles_for_join("Big", false, &[], &["id"], |batch| {
                if !paused.swap(true, Ordering::SeqCst) {
                    entered.send(()).unwrap();
                    resume.lock().unwrap().recv_timeout(HANG + HANG).unwrap();
                }
                scanned.fetch_add(batch.row_count, Ordering::Relaxed);
                Ok(())
            })
            .unwrap();
        assert!(supported);
        scanned.load(Ordering::Relaxed)
    });
    wait.recv_timeout(HANG).unwrap();
    let writer = store.clone();
    let (done, completed) = mpsc::channel();
    let work = thread::spawn(move || {
        writer.insert_rows("sMaLl", vec![row(77)]).unwrap();
        assert_eq!(
            writer
                .read_rows_filtered_with_final("Small", false, &[], None, None)
                .unwrap(),
            [row(77)]
        );
        assert_eq!(writer.count_rows_fast("Small", false).unwrap(), Some(1));
        done.send("unrelated").unwrap();
        writer.insert_rows("Big", vec![row(4), row(5)]).unwrap();
        let report = writer.compact_table("Big").unwrap();
        assert_eq!((report.rows_before, report.rows_after), (6, 6));
        done.send("same").unwrap();
    });
    let first = completed.recv_timeout(HANG);
    let second = if first.is_ok() {
        completed.recv_timeout(HANG)
    } else {
        Err(mpsc::RecvTimeoutError::Timeout)
    };
    release.send(()).unwrap();
    let count = scan.join().unwrap();
    work.join().unwrap();
    assert_eq!(first, Ok("unrelated"));
    assert_eq!(second, Ok("same"));
    assert_eq!(count, 4);
    assert_eq!(store.count_rows_fast("Big", false).unwrap(), Some(6));
    drop(store);
    let fresh = CustomTableStore::open(&dir.0).unwrap();
    assert_eq!(fresh.count_rows_fast("Small", false).unwrap(), Some(1));
    assert_eq!(fresh.count_rows_fast("Big", false).unwrap(), Some(6));
}

#[test]
fn independent_wals_recover_eight_thousand_single_row_batches() {
    let dir = Dir::new();
    let store = Arc::new(CustomTableStore::open(&dir.0).unwrap());
    let mut handles = Vec::new();
    for i in 0..8 {
        let name = format!("part_{i}");
        add(&store, &name);
        let writer = store.clone();
        handles.push(thread::spawn(move || {
            for k in 0..1000 {
                writer.insert_rows(&name, vec![row(k)]).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    drop(store);
    let fresh = CustomTableStore::open(&dir.0).unwrap();
    for i in 0..8 {
        let rows = fresh.scan_rows(&format!("part_{i}"), false).unwrap();
        assert_eq!(rows.len(), 1000);
        for (j, r) in rows.iter().enumerate() {
            assert_eq!(r["id"].as_u64(), Some(j as u64));
        }
    }
}
