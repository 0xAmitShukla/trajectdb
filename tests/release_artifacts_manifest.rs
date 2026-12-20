//! Runs `scripts/test_release_artifacts_manifest.py`, the tests of the release size and checksum
//! manifest writer, from the Rust suite that CI executes: sizes and SHA-256 sums of each binary
//! and archive, linkage read from the ELF program headers (dynamic, static-pie or static), and a
//! failing exit with no output for a missing or empty file. It also tests
//! `scripts/gen_release_size_line.py`, which renders the installation guide's size sentence from
//! manifests the writer produced, and which fails with no output on mixed tags, a repeated
//! platform, a missing or extra binary entry, a non-positive or non-integer size or an unknown
//! linkage. Standard library only; a missing `python3` fails the test.

use std::path::PathBuf;
use std::process::Command;

const SCRIPT: &str = "scripts/test_release_artifacts_manifest.py";

#[test]
fn release_artifacts_manifest_python_tests_pass() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let output = Command::new("python3")
        .arg("-I")
        .arg(root.join(SCRIPT))
        .arg("-v")
        .current_dir(&root)
        .output()
        .unwrap_or_else(|e| panic!("start python3 {SCRIPT}: {e}"));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{SCRIPT} failed ({}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
    assert!(!stderr.contains("skipped="), "{SCRIPT} skipped tests:\n{stderr}");
    for name in [
        "test_linkage_comes_from_the_program_headers",
        "test_macho_is_dynamic_and_other_files_are_unknown",
        "test_records_sizes_checksums_and_linkage",
        "test_main_writes_the_manifest",
        "test_missing_or_empty_files_fail_and_write_nothing",
        "test_size_line_reads_the_writer_manifests",
        "test_size_line_rejects_inconsistent_or_incomplete_manifests",
    ] {
        assert!(
            stderr.lines().any(|l| l.starts_with(&format!("{name} ("))),
            "{SCRIPT} did not run {name}:\nstderr:\n{stderr}"
        );
    }
}
