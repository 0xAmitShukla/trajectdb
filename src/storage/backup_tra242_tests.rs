//! TRA-242 acceptance checks 1-4. While an online `BACKUP TO` is copying (its first file
//! is published under the destination and `BACKUP_MANIFEST.json` does not exist yet),
//! span ingest, a score write, a custom-table `INSERT` and a custom-table `SELECT` all
//! return. The copy holds no engine, custom-table or materialized-view lock. Ordering is
//! asserted against the manifest; the timeouts only turn a regression into a failure
//! instead of a hang.
use super::*;
use crate::model::eval::EvalScore;
use crate::model::ids::{SpanId, TraceId};
use crate::{Span, TrajectDb};
use std::sync::mpsc;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(60);

fn count(db: &TrajectDb, sql: &str) -> Option<i64> {
    db.query(sql).unwrap().rows[0][0].as_i64()
}

fn span() -> Span {
    Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        name: "tra242".into(),
        ..Span::default()
    }
}

#[test]
fn tra242_writes_and_reads_return_while_the_online_copy_is_in_progress() {
    let root =
        std::env::temp_dir().join(format!("tra242-pause-{}", SpanId::new_random().to_hex()));
    let data = root.join("db");
    let backup = root.join("backup");
    let manifest = backup.join("BACKUP_MANIFEST.json");
    let db = TrajectDb::open_path(&data).unwrap();
    db.ingest_spans(vec![span(), span()]).unwrap();
    db.flush().unwrap();
    db.query("CREATE TABLE t (id Int64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query("INSERT INTO t VALUES (1)").unwrap();
    db.custom_tables().flush_table("t").unwrap();
    assert_eq!(count(&db, "SELECT count() FROM spans"), Some(2));

    // Pause the copy loop on the backup thread after its first published file.
    let (paused_tx, paused) = mpsc::channel::<()>();
    let (resume, resume_rx) = mpsc::channel::<()>();
    let worker = db.clone();
    let dst = backup.clone();
    let backup_thread = std::thread::spawn(move || {
        COPY_PAUSE.set(Some(Box::new(move || {
            paused_tx.send(()).unwrap();
            // A dropped sender (a failed test) also resumes the copy.
            let _ = resume_rx.recv_timeout(WAIT);
        })));
        worker.backup_to(&dst)
    });
    paused
        .recv_timeout(WAIT)
        .expect("the copy loop never published its first file");
    assert!(!manifest.exists(), "the copy must pause before the manifest");
    let mut published = Vec::new();
    collect_files_recursive(&backup, &backup, None, &mut published).unwrap();
    assert!(
        published.iter().any(|rel| !rel.starts_with("BACKUP_MANIFEST")),
        "the first copied file must exist under the destination: {published:?}"
    );

    // Checks 1-4 run on their own thread. If any store lock were still held across the
    // copy they would block; the timeout then fails the test after resuming the copy.
    let (done_tx, done) = mpsc::channel();
    let client = db.clone();
    let calls = std::thread::spawn(move || {
        client.ingest_spans(vec![span()]).unwrap();
        let score = EvalScore::from_json(
            &json::parse(r#"{"trace_id":"run","name":"result","value_num":0.75}"#).unwrap(),
        )
        .unwrap();
        client.put_score(score).unwrap();
        client.query("INSERT INTO t VALUES (2)").unwrap();
        done_tx.send(count(&client, "SELECT count() FROM t")).unwrap();
    });
    let finished = done.recv_timeout(WAIT);
    let manifest_when_finished = manifest.exists();
    let _ = resume.send(());
    let report = backup_thread.join().unwrap().unwrap();
    calls.join().unwrap();
    assert_eq!(
        finished.expect("span ingest, score write, INSERT and SELECT must return during the copy"),
        Some(2)
    );
    assert!(
        !manifest_when_finished,
        "checks 1-4 must return before BACKUP_MANIFEST.json exists"
    );
    assert!(manifest.exists());
    assert!(report.files_copied > 0);

    // The backup is the snapshot captured before the pause; the live node keeps
    // every write made during the copy.
    verify_backup(&backup).unwrap();
    let restored = root.join("restored");
    restore_backup(&backup, &restored).unwrap();
    let copy = TrajectDb::open_path(&restored).unwrap();
    assert_eq!(count(&copy, "SELECT count() FROM t"), Some(1));
    assert_eq!(count(&copy, "SELECT count() FROM spans"), Some(2));
    assert_eq!(count(&db, "SELECT count() FROM t"), Some(2));
    assert_eq!(count(&db, "SELECT count() FROM spans"), Some(3));
    assert_eq!(count(&db, "SELECT count() FROM scores"), Some(1));
    drop(copy);
    drop(db);
    let _ = fs::remove_dir_all(root);
}
