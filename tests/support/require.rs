//! One way for a test to skip when a tool it needs is missing.
//!
//! Rust's test harness has no runtime "skipped" result: a test that returns early reports `ok`.
//! `require_or_skip` makes that early return visible, and fatal where the tool must exist:
//! - When `TDB_STRICT_SKIPS=1`, or the capability's own older variable, is set, it panics, so
//!   the test fails instead of passing without running its subject. CI sets `TDB_STRICT_SKIPS=1`.
//! - Otherwise it writes one `[SKIP] <capability>: <reason>` line to the real stderr and the
//!   caller returns. CI also scans the JUnit report for that prefix on passing tests
//!   (`scripts/ci/check_no_silent_skips.py`).
//!
//! The line goes through the `std::io::stderr()` handle because libtest captures `eprintln!`
//! output from a passing test, so a plain `cargo test` run would otherwise hide the skip.
//!
//! This file is included with `#[path]` by several test crates; each uses only some of it.
#![allow(dead_code)]

use std::io::Write;

/// Makes every capability below required.
pub const STRICT_VAR: &str = "TDB_STRICT_SKIPS";
/// The prefix of the line printed for a skip; the JUnit scan matches it.
pub const SKIP_PREFIX: &str = "[SKIP] ";

/// A tool or module a test needs from its environment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Capability {
    /// Python `duckdb` importable by `python3`.
    DuckDb,
    /// Python `pyarrow.flight`, directly or through `uv run --with pyarrow`.
    PyArrowFlight,
    /// Python `clickhouse_driver`, `lz4` and `clickhouse_cityhash`, directly or through `uv`.
    ClickHouseDriver,
    /// The `uv` launcher on PATH.
    Uv,
    /// The `node` runtime on PATH.
    Node,
    /// The `python3` interpreter on PATH.
    Python3,
    /// The `helm` CLI on PATH, for live `helm lint` and `helm template` checks.
    Helm,
    /// PostgreSQL server binaries (`initdb`, `postgres`, `psql`) for a throwaway live server.
    LivePg,
    /// A C++ compiler (and, in the native SDK job, `swiftc`, `kotlinc` and `java`) for the live
    /// native SDK drivers.
    NativeDrivers,
    /// Node.js 22.6+ and Go for the TypeScript and Go examples in
    /// `scripts/check_interface_docs.py`.
    DocToolchain,
    /// A user that file permissions apply to. Root ignores `chmod`, so a permission test run as
    /// root cannot check what it is meant to.
    NonRoot,
    /// The previous release's `trajectdb` binary for the mixed-version upgrade matrix, named by
    /// `TRAJECTDB_MIXED_VERSION_PREVIOUS_BIN`.
    MixedVersionPreviousBin,
}

impl Capability {
    pub fn name(self) -> &'static str {
        match self {
            Capability::DuckDb => "duckdb",
            Capability::PyArrowFlight => "pyarrow.flight",
            Capability::ClickHouseDriver => "clickhouse-driver",
            Capability::Uv => "uv",
            Capability::Node => "node",
            Capability::Python3 => "python3",
            Capability::Helm => "helm",
            Capability::LivePg => "live-postgresql",
            Capability::NativeDrivers => "native-drivers",
            Capability::DocToolchain => "doc-toolchain",
            Capability::NonRoot => "non-root-user",
            Capability::MixedVersionPreviousBin => "mixed-version-previous-bin",
        }
    }

    /// The older per-capability variable that still makes this capability required.
    pub fn alias_var(self) -> Option<&'static str> {
        match self {
            Capability::DuckDb => Some("TDB_REQUIRE_DUCKDB"),
            Capability::PyArrowFlight => Some("TRA23_REQUIRE_PYARROW"),
            Capability::LivePg => Some("TDB_REQUIRE_LIVE_PG"),
            Capability::NativeDrivers => Some("TRAJECTDB_REQUIRE_NATIVE_DRIVERS"),
            Capability::DocToolchain => Some("TRAJECTDB_REQUIRE_DOC_TOOLCHAIN"),
            Capability::MixedVersionPreviousBin => Some("TDB_REQUIRE_MIXED_VERSION"),
            Capability::ClickHouseDriver
            | Capability::Uv
            | Capability::Node
            | Capability::Python3
            | Capability::Helm
            | Capability::NonRoot => None,
        }
    }
}

fn flag_is_set(value: Option<String>) -> bool {
    value.is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes"))
}

/// The variable that makes `capability` required, looked up through `lookup`.
pub fn strict_var_with(
    capability: Capability,
    lookup: impl Fn(&str) -> Option<String>,
) -> Option<&'static str> {
    if flag_is_set(lookup(STRICT_VAR)) {
        return Some(STRICT_VAR);
    }
    capability
        .alias_var()
        .filter(|&var| flag_is_set(lookup(var)))
}

/// The variable in this process's environment that makes `capability` required, if any.
pub fn strict_var(capability: Capability) -> Option<&'static str> {
    strict_var_with(capability, |var| std::env::var(var).ok())
}

/// The line `require_or_skip` prints for a skip.
pub fn skip_line(capability: Capability, reason: &str) -> String {
    format!("{SKIP_PREFIX}{}: {reason}", capability.name())
}

/// Call where a test is about to return because `capability` is missing. Panics when a strict
/// variable is set; otherwise prints the skip line and returns so the caller can return.
#[track_caller]
pub fn require_or_skip(capability: Capability, reason: &str) {
    if let Some(var) = strict_var(capability) {
        panic!(
            "{var}=1 set but {reason} ({} is required)",
            capability.name()
        );
    }
    let mut err = std::io::stderr().lock();
    let _ = writeln!(err, "{}", skip_line(capability, reason));
    let _ = err.flush();
}
