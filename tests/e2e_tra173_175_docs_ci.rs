//! Runs the documentation examples from the Rust suite that CI already executes (TRA-173,
//! TRA-174, TRA-175).
//!
//! The CI workflow runs `cargo nextest run --all-targets`. Nextest does not run rustdoc doctests,
//! and no workflow calls the Python documentation runners, so these tests do both:
//!
//! - `scripts/check_docs_snippets.py` executes the tagged shell examples in `README.md` and the
//!   installation, quickstart and authentication pages against the binary built for this run.
//! - `scripts/test_architecture_docs.py` executes the architecture and guide examples, including
//!   the stateless restart check.
//! - The Rust example in `docs/guides/postgresql-cdc.md` is compiled from an identical copy in
//!   `tests/support/postgresql_cdc_guide_example.rs`. A text comparison fails if they differ.

use std::path::Path;
use std::process::Command;

// Compiled for type checking only: calling these functions needs a live PostgreSQL source and a
// destination sink. Keep the file byte-identical to the guide, so rustfmt must not touch it.
#[allow(dead_code)]
#[rustfmt::skip]
#[path = "support/postgresql_cdc_guide_example.rs"]
mod postgresql_cdc_guide_example;

const CDC_GUIDE: &str = include_str!("../docs/guides/postgresql-cdc.md");
const CDC_GUIDE_EXAMPLE: &str = include_str!("support/postgresql_cdc_guide_example.rs");

fn run_docs_runner(script: &str, args: &[&str]) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let output = Command::new("python3")
        .arg(root.join(script))
        .args(args)
        .current_dir(root)
        .output()
        .unwrap_or_else(|err| panic!("start python3 {script}: {err}"));
    assert!(
        output.status.success(),
        "{script} failed with {}\n--- stdout ---\n{}\n--- stderr ---\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Returns `(tag line, body)` for each fenced `rust` block. The tag line is the line immediately
/// above the opening fence, as in `scripts/check_docs_site.py`.
fn rust_blocks(page: &str) -> Vec<(&str, String)> {
    let lines: Vec<&str> = page.lines().collect();
    let mut blocks = Vec::new();
    let mut i = 0;
    while i < lines.len() {
        let opening = lines[i].trim();
        let marker = if opening.starts_with("```") {
            '`'
        } else if opening.starts_with("~~~") {
            '~'
        } else {
            i += 1;
            continue;
        };
        let fence_len = opening.chars().take_while(|&c| c == marker).count();
        let fence = &opening[..fence_len];
        let language = opening[fence_len..].trim();
        let tag = if i > 0 { lines[i - 1].trim() } else { "" };
        let start = i + 1;
        let end = start
            + lines[start..]
                .iter()
                .position(|line| line.trim() == fence)
                .unwrap_or_else(|| panic!("line {}: unterminated fence", i + 1));
        if language == "rust" {
            blocks.push((tag, lines[start..end].join("\n")));
        }
        i = end + 1;
    }
    blocks
}

/// Set to `1` to fail, instead of skipping, when the interface runner's Node.js 22.6+ or Go
/// toolchain is missing.
const REQUIRE_INTERFACE_TOOLCHAIN: &str = "TRAJECTDB_REQUIRE_DOC_TOOLCHAIN";

fn tool_runs(program: &str, args: &[&str]) -> bool {
    Command::new(program)
        .args(args)
        .output()
        .is_ok_and(|o| o.status.success())
}

#[test]
fn readme_and_getting_started_examples_run_in_ci() {
    let binary = env!("CARGO_BIN_EXE_trajectdb");
    run_docs_runner("scripts/check_docs_snippets.py", &["--binary", binary]);

    // TRA-170, TRA-172: `check_interface_docs.py` runs the connect and SDK/ingestion pages and the
    // HTTP, Native TCP, PGwire/Flight and MCP references. It binds the same fixed loopback ports
    // (4317, 4318, 5432, 9000) as the first-run runner, so it runs here, after it, and never in a
    // parallel test. Its TypeScript and Go examples need Node.js 22.6+ and Go; `psql` adds the
    // `test pg` examples.
    let node = tool_runs("node", &["--experimental-strip-types", "-e", "process.exit(0)"]);
    let go = tool_runs("go", &["version"]);
    if node && go {
        let mut args = vec!["--binary", binary];
        if tool_runs("psql", &["--version"]) {
            args.push("--pg");
        }
        run_docs_runner("scripts/check_interface_docs.py", &args);
    } else {
        assert!(
            !std::env::var(REQUIRE_INTERFACE_TOOLCHAIN).is_ok_and(|v| v == "1"),
            "{REQUIRE_INTERFACE_TOOLCHAIN}=1, but scripts/check_interface_docs.py cannot run: \
             Node.js 22.6+ found: {node}, Go found: {go}"
        );
        eprintln!(
            "SKIPPED scripts/check_interface_docs.py: needs Node.js 22.6+ and Go on PATH \
             (Node.js 22.6+ found: {node}, Go found: {go}); set {REQUIRE_INTERFACE_TOOLCHAIN}=1 \
             to fail instead"
        );
    }
}

#[test]
fn architecture_and_guide_examples_run_in_ci() {
    run_docs_runner(
        "scripts/test_architecture_docs.py",
        &[env!("CARGO_BIN_EXE_trajectdb")],
    );
}

#[test]
fn postgresql_cdc_guide_rust_example_is_compiled_in_ci() {
    let blocks = rust_blocks(CDC_GUIDE);
    assert_eq!(
        blocks.len(),
        1,
        "docs/guides/postgresql-cdc.md: compile every rust block from tests/support and \
         compare it here"
    );
    let (tag, body) = &blocks[0];
    assert_eq!(
        *tag, "<!-- test -->",
        "docs/guides/postgresql-cdc.md: the Rust example must stay tagged as a test"
    );
    assert_eq!(
        body.trim_end(),
        CDC_GUIDE_EXAMPLE.trim_end(),
        "docs/guides/postgresql-cdc.md and tests/support/postgresql_cdc_guide_example.rs differ; \
         change both so CI compiles the published example"
    );
}
