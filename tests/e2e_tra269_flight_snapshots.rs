//! Shipped-binary Arrow Flight SQL snapshot and partitioning regression tests (TRA-269).
//!
//! Runs `tests/support/flight_snapshots.py` against `CARGO_BIN_EXE_trajectdb` using
//! real `pyarrow.flight` and `protobuf` clients.

use std::process::Command;

#[test]
fn tra269_flight_snapshots_opt_in_fanout_and_abort_stale_reads() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/support/flight_snapshots.py");
    let mut python = if Command::new("uv").arg("--version").output().is_ok() {
        let mut uv = Command::new("uv");
        uv.args(["run", "--offline", "--with", "pyarrow", "--with", "protobuf", "python3"]);
        uv
    } else {
        Command::new("python3")
    };
    let out = python
        .arg(script)
        .env("TRAJECTDB_BIN", bin)
        .env_remove("PYTHONOPTIMIZE")
        .output()
        .expect("spawn python3 for tests/support/flight_snapshots.py");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    print!("{stdout}");
    eprint!("{stderr}");
    assert!(
        out.status.success(),
        "TRA-269 flight_snapshots.py failed (status={:?}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
        out.status.code()
    );
}
