//! Capacity regressions use the original public API to allow running on a prior rlib.
use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use trajectdb::edge::{EdgeSpan, TrajectEdgeDb};

struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn temp(name: &str) -> Dir {
    let path = std::env::temp_dir().join(format!("edge-budget-{}-{name}", std::process::id()));
    fs::create_dir_all(&path).unwrap();
    Dir(path)
}

#[test]
fn turn_capacity_is_validated_before_wal_or_publish() {
    let dir = temp("turns");
    let p = dir.0.join("robot.tedge");
    let wal = TrajectEdgeDb::wal_path_for(&p);
    let mut db = TrajectEdgeDb::open_persistent(&p).unwrap();
    let mut accepted = 0;
    let mut last = None;
    for i in 0..17_000 {
        let text = format!("{i:02048}");
        let before = fs::metadata(&wal).unwrap().len();
        match db.record_compaction_turn("t1", "tenant", None, "user", &text, None) {
            Ok(h) => {
                accepted += 1;
                last = Some((h, text));
            }
            Err(e) => {
                assert_eq!(db.compaction_ledger().turn_count(), accepted);
                assert_eq!(fs::metadata(&wal).unwrap().len(), before);
                assert!(e.to_string().contains("store full"), "{e}");
            }
        }
    }
    assert!((15000..17000).contains(&accepted), "admitted {accepted}");
    let bytes = db.export_compaction_sync_delta().unwrap().len();
    println!(
        "ledger admitted={accepted}, refused={}, bytes={bytes}",
        17000 - accepted
    );
    assert!(bytes <= 32 * 1024 * 1024);
    db.checkpoint().unwrap();
    drop(db);
    let db = TrajectEdgeDb::open_persistent(&p).unwrap();
    assert_eq!(db.compaction_ledger().turn_count(), accepted);
    let (h, text) = last.unwrap();
    assert_eq!(db.compaction_ledger().get_turn(&h).unwrap().content, text);
}

fn frame(i: usize) -> Vec<u8> {
    let mut seed = i as u64 + 1;
    let mut bytes = vec![0u8; 640 * 480 * 4];
    for chunk in bytes.as_chunks_mut::<8>().0 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        chunk.copy_from_slice(&seed.to_le_bytes());
    }
    bytes
}
fn camera(total: usize) {
    let dir = temp(&format!("camera-{total}"));
    let p = dir.0.join("robot.tedge");
    let wal = TrajectEdgeDb::wal_path_for(&p);
    let mut db = TrajectEdgeDb::open_persistent(&p).unwrap();
    let mut accepted = Vec::<(usize, String)>::new();
    let mut max_wal = 0;
    for i in 0..total {
        let bytes = frame(i);
        let before = fs::metadata(&wal).unwrap().len();
        let checkpoints = db.wal_stats().total_checkpoints;
        match db.put_frame(&bytes, None, 640, 480, "rgba8") {
            Ok(hash) => accepted.push((i, hash)),
            Err(e) => {
                assert!(i >= 100, "premature refusal at {i}: {e}");
                assert_eq!(
                    db.stats().frames,
                    accepted.len(),
                    "failed frame was published at {i}: {e}"
                );
                assert_eq!(fs::metadata(&wal).unwrap().len(), before);
                assert!(e.to_string().contains("store full"), "{e}");
            }
        }
        let size = fs::metadata(&wal).unwrap().len();
        assert!(size <= 268_436_480);
        max_wal = max_wal.max(size);
        if db.wal_stats().total_checkpoints > checkpoints {
            assert_eq!(size, 0);
        }
        if i == 299 {
            let spans = db.stats().spans;
            let result = db.ingest_span(EdgeSpan {
                span_id: "disengage_1".into(),
                trace_id: "ep".into(),
                status: "error".into(),
                ..Default::default()
            });
            assert_eq!(db.stats().spans, spans + usize::from(result.is_ok()));
        }
    }
    assert!(db.wal_stats().total_checkpoints > 0);
    assert_eq!(db.stats().frames, accepted.len());
    let spans = db.stats().spans;
    println!(
        "camera attempted={total} admitted={} spans={spans} checkpoints={} max_wal={max_wal}",
        accepted.len(),
        db.wal_stats().total_checkpoints
    );
    drop(db);
    let db = TrajectEdgeDb::open_persistent(&p).unwrap();
    assert_eq!(db.stats().frames, accepted.len());
    assert_eq!(db.stats().spans, spans);
    for (i, hash) in accepted {
        assert!(
            db.get_frame(&hash).unwrap() == frame(i),
            "corrupt frame {i}"
        );
    }
}

#[test]
fn camera_budget_enforced_and_reopened_fast() {
    let dir = temp("camera-fast");
    let p = dir.0.join("robot_fast.tedge");
    let wal = TrajectEdgeDb::wal_path_for(&p);
    let mut db = TrajectEdgeDb::open_persistent(&p).unwrap();
    db.set_max_store_bytes(8 * 1024 * 1024).unwrap();
    let mut accepted = Vec::<(usize, String)>::new();
    let mut refused = 0usize;
    for i in 0..16 {
        let bytes = frame(i);
        let before = fs::metadata(&wal).unwrap().len();
        match db.put_frame(&bytes, None, 640, 480, "rgba8") {
            Ok(hash) => accepted.push((i, hash)),
            Err(e) => {
                refused += 1;
                assert_eq!(db.stats().frames, accepted.len());
                assert_eq!(fs::metadata(&wal).unwrap().len(), before);
                assert!(e.to_string().contains("store full"), "{e}");
            }
        }
    }
    assert!(!accepted.is_empty(), "must admit frames under 8 MiB budget");
    assert!(refused > 0, "must refuse frames once 8 MiB budget is full");
    drop(db);

    let reopened = TrajectEdgeDb::open_persistent(&p).unwrap();
    assert_eq!(reopened.stats().frames, accepted.len());
    for (i, hash) in accepted {
        assert_eq!(reopened.get_frame(&hash).unwrap(), frame(i));
    }
}

#[test]
fn apply_sync_delta_respects_budget_and_never_leaves_unlogged_rows() {
    let dir = temp("sync-delta-budget");
    let p = dir.0.join("sync_budget.tedge");
    let wal = TrajectEdgeDb::wal_path_for(&p);
    let mut src = TrajectEdgeDb::new();
    for i in 0..8 {
        src.remember(
            &format!("m{i}"),
            "alice",
            &"A".repeat(4096),
            None,
            100 + i as u64,
            0.8,
        )
        .unwrap();
    }
    let delta = src.build_sync_delta(&HashSet::new(), 0);

    let mut dst = TrajectEdgeDb::open_persistent(&p).unwrap();
    dst.set_max_store_bytes(2048).unwrap();
    let before = fs::metadata(&wal).unwrap().len();
    let err = dst.apply_sync_delta(&delta).unwrap_err();
    assert!(err.to_string().contains("store full"), "{err}");
    assert_eq!(dst.stats().memories, 0);
    assert_eq!(fs::metadata(&wal).unwrap().len(), before);
}

#[test]
#[ignore = "writes 100 full-resolution images and checkpoints"]
fn camera_positive_control() {
    camera(100);
}
#[test]
#[ignore = "writes 500 full-resolution images and checkpoints"]
fn camera_capacity_and_reopen() {
    camera(500);
}
