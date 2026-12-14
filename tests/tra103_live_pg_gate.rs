//! TRA-103: live-PostgreSQL tests may skip on a developer host, but never silently in CI.
//!
//! Tests that spawn a throwaway PostgreSQL server print a skip line and return when the
//! server binaries are missing. The CI full-suite step installs a PostgreSQL server and sets
//! `TDB_REQUIRE_LIVE_PG=1`, and every skip path must panic when that variable is set. These
//! tests pin both halves, so a new live-PG test without the gate, or a CI edit that drops the
//! variable, fails here instead of turning those tests back into silent passes.

use std::fs;
use std::path::PathBuf;

// Built with `concat!` so this file never matches its own scan.
const GATE_VAR: &str = concat!("TDB_REQUIRE_", "LIVE_PG");
const SKIP_MARK: &str = concat!("SKIP", "PING");
const LIVE_PG_MARKER: &str = concat!("(\"init", "db\")");
const THIS_FILE: &str = "tra103_live_pg_gate.rs";
/// How far above a skip line its per-site gate may sit.
const GATE_LOOKBACK_LINES: usize = 8;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Every `tests/*.rs` file that looks up the PostgreSQL `initdb` binary, as `(name, text)`.
fn live_pg_test_files() -> Vec<(String, String)> {
    let mut paths: Vec<PathBuf> = fs::read_dir(repo_root().join("tests"))
        .expect("read tests/")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("rs"))
        .collect();
    paths.sort();
    let mut out = Vec::new();
    for path in paths {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        if name == THIS_FILE {
            continue;
        }
        let text = fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        if text.contains(LIVE_PG_MARKER) {
            out.push((name, text));
        }
    }
    out
}

/// The `tests/e2e_cdc_live_tra*.rs` pattern: `try_spawn` returns `None` from exactly one
/// place, the missing-binaries branch, and that branch panics first when the gate is set.
/// The function must not use `?`, which would add an ungated `None` path.
fn try_spawn_gates_its_only_none(text: &str) -> bool {
    if !text.contains("fn require_live_pg()") || !text.contains(GATE_VAR) {
        return false;
    }
    let Some(start) = text.find("fn try_spawn(") else {
        return false;
    };
    // `try_spawn` is an associated fn indented by four spaces; its closing brace is the
    // first line that is exactly four spaces and `}`.
    let Some(len) = text[start..].find("\n    }\n") else {
        return false;
    };
    let body = &text[start..start + len];
    let (Some(gate), Some(ret)) = (body.find("if require_live_pg() {"), body.find("return None"))
    else {
        return false;
    };
    gate < ret
        && body.matches("return None").count() == 1
        && !body.contains(")?")
        && !body.contains("?;")
}

#[test]
fn every_live_pg_skip_panics_when_the_ci_gate_is_set() {
    let files = live_pg_test_files();
    assert!(
        files.len() >= 10,
        "expected at least 10 live-PG test files under tests/, found {}",
        files.len()
    );
    let mut checked = 0usize;
    let mut ungated = Vec::new();
    for (name, text) in &files {
        let helper_gated = try_spawn_gates_its_only_none(text);
        let lines: Vec<&str> = text.lines().collect();
        for (idx, line) in lines.iter().enumerate() {
            if line.trim_start().starts_with("//") || !line.contains(SKIP_MARK) {
                continue;
            }
            checked += 1;
            let window = &lines[idx.saturating_sub(GATE_LOOKBACK_LINES)..idx];
            let site_gated = window.iter().any(|l| l.contains(GATE_VAR))
                && window.iter().any(|l| l.contains("panic!("));
            if helper_gated || site_gated {
                continue;
            }
            ungated.push(format!("tests/{name}:{}", idx + 1));
        }
    }
    assert!(
        checked >= 15,
        "expected at least 15 live-PG skip sites, found {checked}; the scan may be broken"
    );
    assert!(
        ungated.is_empty(),
        "live-PG skip sites that still return ok when {GATE_VAR}=1 is set (add the gate so they \
         panic instead): {ungated:?}"
    );
}

#[test]
fn ci_full_suite_step_sets_live_pg_gate_and_installs_postgres_server() {
    let ci_path = repo_root().join(".github/workflows/ci.yml");
    let ci = fs::read_to_string(&ci_path)
        .unwrap_or_else(|e| panic!("read {}: {e}", ci_path.display()));
    let lines: Vec<&str> = ci.lines().collect();
    let run_idx = lines
        .iter()
        .position(|l| {
            let t = l.trim_start();
            t.starts_with("run: cargo nextest run")
                || (t.starts_with("run: cargo test") && t.contains("--all-targets"))
        })
        .expect("ci.yml must run the full Rust test suite");
    let step_start = lines[..run_idx]
        .iter()
        .rposition(|l| l.trim_start().starts_with("- "))
        .expect("the full-suite run line must belong to a workflow step");
    let wanted = format!("{GATE_VAR}: \"1\"");
    assert!(
        lines[step_start..run_idx].iter().any(|l| l.trim() == wanted),
        "the ci.yml step running `{}` must set `{wanted}` in its env so live-PG tests fail \
         instead of skipping",
        lines[run_idx].trim()
    );
    assert!(
        ci.contains("postgresql-17") && ci.contains("PG_BIN_DIR="),
        "ci.yml must install a PostgreSQL server and export PG_BIN_DIR for the live-PG tests"
    );
}
