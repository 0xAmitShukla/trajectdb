//! Named crash points for child-process crash tests.
//!
//! A test starts a child process with [`ABORT_AT_ENV`] set to one crash point name, or to
//! several names separated by commas. When the child reaches [`crash_point`] with a listed
//! name, it calls [`std::process::abort`]: no unwinding, no destructors and no buffered
//! writes, as with a power loss or `kill -9` of the process. The parent then reopens the data
//! directory and checks what recovery restored.
//!
//! The variable is read once per process. When it is unset, a crash point costs one atomic
//! load and a branch.
//!
//! Crash points never fire while the thread applies a replicated log entry. The variable is
//! per process, so honouring it there would let voters of one group stop at different entries.
//!
//! Fail points work the same way for errors that do not end the process: a child started with
//! [`FAIL_ONCE_AT_ENV`] listing a name gets an injected I/O error from [`fail_point`] the first
//! time it reaches that name, and `Ok` every later time. They never fire inside replicated
//! apply either, so every voter applies an entry the same way.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::{DbError, Result};

/// Environment variable naming the crash points at which this process aborts.
pub const ABORT_AT_ENV: &str = "TRAJECTDB_ABORT_AT";

/// Environment variable naming the fail points at which this process returns an injected
/// error, once per name. Several names are separated by commas.
pub const FAIL_ONCE_AT_ENV: &str = "TRAJECTDB_FAIL_ONCE_AT";

static FAIL_ONCE: OnceLock<Vec<(String, AtomicBool)>> = OnceLock::new();

fn fail_once_points() -> &'static [(String, AtomicBool)] {
    FAIL_ONCE.get_or_init(|| {
        std::env::var(FAIL_ONCE_AT_ENV)
            .map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|n| !n.is_empty())
                    .map(|n| (n.to_owned(), AtomicBool::new(false)))
                    .collect()
            })
            .unwrap_or_default()
    })
}

/// Return an injected I/O error the first time this process reaches fail point `name` while
/// [`FAIL_ONCE_AT_ENV`] lists it, unless the current thread is applying a replicated log entry.
/// Every other call returns `Ok(())`.
pub fn fail_point(name: &str) -> Result<()> {
    let points = fail_once_points();
    if points.is_empty()
        || crate::engine::in_replicated_apply()
        || crate::cluster::multi_raft::current_raft_apply_entry().is_some()
    {
        return Ok(());
    }
    if let Some((_, fired)) = points.iter().find(|(n, _)| n == name)
        && !fired.swap(true, Ordering::AcqRel)
    {
        eprintln!("[trajectdb] fail point '{name}' reached; returning an injected error");
        return Err(DbError::Io(std::io::Error::other(format!(
            "injected failure at fail point '{name}'"
        ))));
    }
    Ok(())
}

static ARMED: OnceLock<Option<Vec<String>>> = OnceLock::new();

fn armed_points() -> Option<&'static [String]> {
    ARMED
        .get_or_init(|| {
            let raw = std::env::var(ABORT_AT_ENV).ok()?;
            let names: Vec<String> = raw
                .split(',')
                .map(str::trim)
                .filter(|n| !n.is_empty())
                .map(str::to_owned)
                .collect();
            if names.is_empty() { None } else { Some(names) }
        })
        .as_deref()
}

/// `true` when [`ABORT_AT_ENV`] lists `name`.
pub fn crash_point_armed(name: &str) -> bool {
    armed_points().is_some_and(|names| names.iter().any(|n| n == name))
}

/// Abort the process at once if [`ABORT_AT_ENV`] lists `name`, unless the current thread is
/// applying a replicated log entry.
#[inline]
pub fn crash_point(name: &str) {
    if !crash_point_armed(name) {
        return;
    }
    if crate::engine::in_replicated_apply()
        || crate::cluster::multi_raft::current_raft_apply_entry().is_some()
    {
        return;
    }
    eprintln!("[trajectdb] crash point '{name}' reached; aborting the process");
    std::process::abort();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlisted_crash_point_is_inert() {
        // The test runner does not set the variable, so no crash point is armed.
        if std::env::var_os(ABORT_AT_ENV).is_none() {
            assert!(!crash_point_armed("lww_after_wal_before_delete"));
            crash_point("lww_after_wal_before_delete");
        }
    }

    #[test]
    fn unlisted_fail_point_returns_ok() {
        // The test runner does not set the variable, so no fail point is armed.
        if std::env::var_os(FAIL_ONCE_AT_ENV).is_none() {
            for _ in 0..2 {
                assert!(fail_point("lww_segment_delete").is_ok());
            }
        }
    }
}
