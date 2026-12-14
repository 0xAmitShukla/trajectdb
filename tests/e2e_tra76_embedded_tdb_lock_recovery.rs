//! TRA-76 regression test: Embedded `.tdb` single-file mode must hold an OS-level
//! `flock` lock (released instantaneously on `SIGKILL`) and recover unsaved writes from
//! orphan `.<stem>.tdb.work.*` directories on the next open.
//!
//! Spawns real child processes and kills them with `SIGKILL` (never `mem::forget`).
//! Uses only public C-ABI symbols present on the pre-fix baseline.


use std::ffi::{CStr, CString};
use std::fs;
use std::io::{BufRead, BufReader};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use trajectdb::ffi::{
    trajectdb_close, trajectdb_free_string, trajectdb_ingest_spans_json, trajectdb_last_error,
    trajectdb_open, trajectdb_query_json,
};

unsafe extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
}

const SIGKILL: i32 = 9;

fn unique_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_tra76_{}_{}_{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn last_err_string() -> String {
    unsafe {
        let p = trajectdb_last_error();
        if p.is_null() {
            String::new()
        } else {
            CStr::from_ptr(p).to_string_lossy().into_owned()
        }
    }
}

fn query_span_count(h: *mut trajectdb::ffi::TrajectDbHandle) -> u64 {
    let sql = CString::new("SELECT COUNT(*) AS n FROM spans").unwrap();
    unsafe {
        let res = trajectdb_query_json(h, sql.as_ptr());
        assert!(!res.is_null(), "query failed: {}", last_err_string());
        let s = CStr::from_ptr(res).to_string_lossy().into_owned();
        trajectdb_free_string(res);
        // Extract integer from `"rows":[{"n":N}]`
        let idx = s.find("\"n\":").unwrap_or_else(|| panic!("unexpected query json: {s}"));
        let rest = &s[idx + 4..];
        let end = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
        rest[..end].parse::<u64>().unwrap_or_else(|e| panic!("parse count from {s}: {e}"))
    }
}

fn ingest_one_span(h: *mut trajectdb::ffi::TrajectDbHandle, idx: u64) {
    let payload = format!(
        r#"[{{"trace_id":"{:032x}","span_id":"{:016x}","name":"tra76-span-{idx}"}}]"#,
        idx + 1,
        idx + 1
    );
    let c = CString::new(payload).unwrap();
    unsafe {
        let res = trajectdb_ingest_spans_json(h, c.as_ptr());
        assert!(!res.is_null(), "ingest failed: {}", last_err_string());
        trajectdb_free_string(res);
    }
}

fn count_work_dirs(parent: &Path, stem: &str) -> usize {
    let prefix = format!(".{stem}.tdb.work.");
    fs::read_dir(parent)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_str()
                .is_some_and(|n| n.starts_with(&prefix))
        })
        .count()
}

/// Child entry point invoked via `std::env::current_exe()` when `TRA76_CHILD_MODE` is set.
#[test]
fn tra76_child_helper() {
    let Ok(mode) = std::env::var("TRA76_CHILD_MODE") else {
        return; // Normal test run: no-op.
    };
    let tdb_path = std::env::var("TRA76_TDB_PATH").unwrap();
    let c_path = CString::new(tdb_path.as_str()).unwrap();

    match mode.as_str() {
        "ingest_and_sigkill" => {
            let h = unsafe { trajectdb_open(c_path.as_ptr()) };
            assert!(!h.is_null(), "child open failed: {}", last_err_string());
            ingest_one_span(h, 1);
            println!("INGESTED:1");
            let _ = std::io::Write::flush(&mut std::io::stdout());
            unsafe {
                kill(std::process::id() as i32, SIGKILL);
            }
            loop {
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        }
        "hold_lock_and_test_inproc" => {
            let h1 = unsafe { trajectdb_open(c_path.as_ptr()) };
            assert!(!h1.is_null(), "child h1 open failed: {}", last_err_string());
            // Second open inside the SAME process must fail with "already locked".
            let h2 = unsafe { trajectdb_open(c_path.as_ptr()) };
            assert!(h2.is_null(), "second in-process open must fail while h1 is held");
            let err = last_err_string();
            assert!(
                err.contains("already locked"),
                "expected 'already locked' on second in-proc open, got: {err}"
            );
            println!("LOCKED_OK");
            let _ = std::io::Write::flush(&mut std::io::stdout());
            // Wait until parent SIGKILLs us.
            loop {
                std::thread::sleep(std::time::Duration::from_secs(60));
            }
        }
        "loop_ingest" => {
            let base: u64 = std::env::var("TRA76_BASE_IDX").unwrap().parse().unwrap();
            let h = unsafe { trajectdb_open(c_path.as_ptr()) };
            assert!(!h.is_null(), "child loop open failed: {}", last_err_string());
            // The parent selects the interruption time. Continue ingesting
            // while it waits for a random point in the next operation.
            for i in 0..10_000 {
                ingest_one_span(h, base + i);
                println!("ACK:{}", i + 1);
                std::io::Write::flush(&mut std::io::stdout()).unwrap();
            }
            panic!("parent never interrupted the ingest loop");
        }
        other => panic!("unknown TRA76_CHILD_MODE: {other}"),
    }
}

#[test]
fn tra76_a_and_b_sigkill_recovers_lock_and_unsaved_span_and_cleans_work_dir() {
    let dir = unique_dir("ab");
    let tdb_path = dir.join("a.tdb");
    let exe = std::env::current_exe().unwrap();

    let exact = match module_path!().split_once("::") {
        Some((_, mod_path)) => format!("{mod_path}::tra76_child_helper"),
        None => "tra76_child_helper".to_string(),
    };
    let mut child = Command::new(&exe)
        .args(["--exact", &exact, "--nocapture"])
        .env("TRA76_CHILD_MODE", "ingest_and_sigkill")
        .env("TRA76_TDB_PATH", &tdb_path)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn child");

    let reader = BufReader::new(child.stdout.take().unwrap());
    let mut saw_ingested = false;
    for line in reader.lines().map_while(Result::ok) {
        if line.trim() == "INGESTED:1" {
            saw_ingested = true;
        }
    }
    let status = child.wait().unwrap();
    assert!(saw_ingested, "child must have reported INGESTED:1 before SIGKILL");
    assert_eq!(status.signal(), Some(SIGKILL));

    // Acceptance A: Parent's open MUST succeed with NO manual cleanup!
    let c_path = CString::new(tdb_path.to_str().unwrap()).unwrap();
    let h = unsafe { trajectdb_open(c_path.as_ptr()) };
    assert!(
        !h.is_null(),
        "TRA-76 (A): reopen after child SIGKILL failed: {}",
        last_err_string()
    );

    // Acceptance B: COUNT(*) == 1 and after close no .a.tdb.work.* dir remains!
    let count = query_span_count(h);
    assert_eq!(
        count, 1,
        "TRA-76 (B): unsaved span from SIGKILLed child must be recovered"
    );
    let rc = unsafe { trajectdb_close(h) };
    assert_eq!(rc, 0, "close failed: {}", last_err_string());
    assert_eq!(
        count_work_dirs(&dir, "a"),
        0,
        "TRA-76 (B): no .a.tdb.work.* dir may remain after close"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tra76_d_live_process_lock_blocks_second_process_and_inproc_then_releases_on_sigkill() {
    let dir = unique_dir("lock_d");
    let tdb_path = dir.join("d.tdb");
    let exe = std::env::current_exe().unwrap();

    let exact = match module_path!().split_once("::") {
        Some((_, mod_path)) => format!("{mod_path}::tra76_child_helper"),
        None => "tra76_child_helper".to_string(),
    };
    let mut child = Command::new(&exe)
        .args(["--exact", &exact, "--nocapture"])
        .env("TRA76_CHILD_MODE", "hold_lock_and_test_inproc")
        .env("TRA76_TDB_PATH", &tdb_path)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn child");

    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut locked_ok = false;
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap() > 0 {
        if line.trim() == "LOCKED_OK" {
            locked_ok = true;
            break;
        }
        line.clear();
    }
    assert!(locked_ok, "child failed to acquire lock and verify in-process rejection");

    // While child holds lock, parent's open MUST fail with "already locked".
    let c_path = CString::new(tdb_path.to_str().unwrap()).unwrap();
    let h_blocked = unsafe { trajectdb_open(c_path.as_ptr()) };
    assert!(
        h_blocked.is_null(),
        "TRA-76 (D): parent open must fail while child holds live flock"
    );
    let err = last_err_string();
    assert!(
        err.contains("already locked"),
        "TRA-76 (D): expected 'already locked' error, got: {err}"
    );

    // SIGKILL child -> OS kernel releases flock immediately -> parent's open MUST succeed!
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(SIGKILL));

    let h_ok = unsafe { trajectdb_open(c_path.as_ptr()) };
    assert!(
        !h_ok.is_null(),
        "TRA-76 (D): parent open must succeed after child SIGKILL: {}",
        last_err_string()
    );
    assert_eq!(unsafe { trajectdb_close(h_ok) }, 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tra76_c_repeated_sigkill_loop_preserves_every_acknowledged_span() {
    let dir = unique_dir("loop_c");
    let tdb_path = dir.join("c.tdb");
    let exe = std::env::current_exe().unwrap();
    let c_path = CString::new(tdb_path.to_str().unwrap()).unwrap();

    let mut seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    eprintln!("TRA-76 ingest timing seed {seed}");
    let mut previous = 0;
    let mut total_acknowledged = 0;
    for iter in 0..100u64 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let stop_after = 1 + seed % 4;
        let exact = match module_path!().split_once("::") {
            Some((_, mod_path)) => format!("{mod_path}::tra76_child_helper"),
            None => "tra76_child_helper".to_string(),
        };
        let mut child = Command::new(&exe)
            .args(["--exact", &exact, "--nocapture"])
            .env("TRA76_CHILD_MODE", "loop_ingest")
            .env("TRA76_TDB_PATH", &tdb_path)
            // A crash may persist the next unreported row. Use disjoint IDs.
            .env("TRA76_BASE_IDX", (iter * 10_000).to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn child");

        let reader = BufReader::new(child.stdout.take().unwrap());
        let mut acked = 0;
        for line in reader.lines() {
            if let Some(n) = line.unwrap().trim().strip_prefix("ACK:") {
                let n = n.parse::<u64>().unwrap();
                assert_eq!(n, acked + 1);
                acked = n;
                if acked == stop_after {
                    std::thread::sleep(std::time::Duration::from_micros((seed >> 8) % 250));
                    child.kill().expect("kill ingesting child");
                }
                // Drain any additional acknowledgements still in the pipe.
            }
        }
        assert_eq!(child.wait().unwrap().signal(), Some(SIGKILL));
        assert!(acked >= stop_after);
        total_acknowledged += acked;
        let h = unsafe { trajectdb_open(c_path.as_ptr()) };
        assert!(
            !h.is_null(),
            "TRA-76 (C) iter {iter}: reopen failed after SIGKILL: {}",
            last_err_string()
        );
        let actual = query_span_count(h);
        assert!(
            actual >= previous + acked,
            "TRA-76 (C) iter {iter}: expected COUNT(*) >= {}, got {actual}",
            previous + acked
        );
        previous = actual;
        assert_eq!(unsafe { trajectdb_close(h) }, 0, "{}", last_err_string());
        assert_eq!(
            count_work_dirs(&dir, "c"),
            0,
            "TRA-76 (C) iter {iter}: orphan work dir leaked after close"
        );
    }
    assert!(total_acknowledged >= 100);
    eprintln!("TRA-76: 100 SIGKILLs, {total_acknowledged} acknowledgements, {previous} recovered");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tra76_non_contention_io_error_is_not_misreported_as_already_locked() {
    use std::os::unix::fs::PermissionsExt;

    let dir = unique_dir("ioerr");
    let tdb_path = dir.join("ro.tdb");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o500)).unwrap();

    let c_path = CString::new(tdb_path.to_str().unwrap()).unwrap();
    let h = unsafe { trajectdb_open(c_path.as_ptr()) };
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();

    assert!(h.is_null(), "open in read-only dir must fail");
    let err = last_err_string().to_lowercase();
    assert!(
        !err.contains("already locked"),
        "TRA-76: EACCES must NOT be misreported as 'already locked', got: {err}"
    );
    assert!(
        err.contains("permission denied") || err.contains("os error 13"),
        "TRA-76: expected PermissionDenied error, got: {err}"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tra76_multiple_orphans_are_named_and_retained() {
    let dir = unique_dir("ambiguous");
    let orphan_a = dir.join(".cases.tdb.work.1.0");
    let orphan_b = dir.join(".cases.tdb.work.2.0");
    for path in [&orphan_a, &orphan_b] {
        fs::create_dir(path).unwrap();
    }
    let c_path = CString::new(dir.join("cases.tdb").to_str().unwrap()).unwrap();
    let db = unsafe { trajectdb_open(c_path.as_ptr()) };
    assert!(db.is_null(), "must never choose an orphan implicitly");
    let error = last_err_string();
    for path in [&orphan_a, &orphan_b] {
        assert!(error.contains(path.to_str().unwrap()), "{error}");
        assert!(path.is_dir());
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn tra76_bare_and_dot_slash_relative_paths_share_same_lock() {
    let dir = unique_dir("relpath");
    let exe = std::env::current_exe().unwrap();

    // Child holds lock on bare relative filename "a.tdb" with cwd = dir.
    let exact = match module_path!().split_once("::") {
        Some((_, mod_path)) => format!("{mod_path}::tra76_child_helper"),
        None => "tra76_child_helper".to_string(),
    };
    let mut child = Command::new(&exe)
        .current_dir(&dir)
        .args(["--exact", &exact, "--nocapture"])
        .env("TRA76_CHILD_MODE", "hold_lock_and_test_inproc")
        .env("TRA76_TDB_PATH", "a.tdb")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn child");

    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    let mut locked = false;
    while reader.read_line(&mut line).unwrap() > 0 {
        if line.trim() == "LOCKED_OK" {
            locked = true;
            break;
        }
        line.clear();
    }
    assert!(locked, "child must hold lock on bare relative path");

    // Parent opens via absolute path to the exact same file: must collide on lock!
    let abs_path = dir.join("a.tdb");
    let c_abs = CString::new(abs_path.to_str().unwrap()).unwrap();
    let h_parent = unsafe { trajectdb_open(c_abs.as_ptr()) };
    let err = last_err_string();
    let _ = child.kill();
    let _ = child.wait();
    assert!(
        h_parent.is_null(),
        "opening absolute path while child holds bare-relative 'a.tdb' must fail"
    );
    assert!(
        err.contains("already locked"),
        "expected 'already locked', got: {err}"
    );
    let _ = fs::remove_dir_all(&dir);
}
