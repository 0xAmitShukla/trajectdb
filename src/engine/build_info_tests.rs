//! `/metrics` exposes the build of the process (`trajectdb_build_info`) and whether the SQL query
//! result cache is on (`trajectdb_query_cache_enabled`), so a benchmark client can record both
//! for every node it measured.
use super::*;

struct Directory(PathBuf);

impl Directory {
    fn new(tag: &str) -> Self {
        Self(std::env::temp_dir().join(format!(
            "tdb_build_info_{tag}_{}",
            SpanId::new_random().to_hex()
        )))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn metric_line<'a>(text: &'a str, prefix: &str) -> &'a str {
    text.lines()
        .find(|l| l.starts_with(prefix))
        .unwrap_or_else(|| panic!("no line starting with {prefix} in:\n{text}"))
}

#[test]
fn build_info_gauge_names_version_and_revision() {
    let text = build_info_prometheus();
    let line = metric_line(&text, "trajectdb_build_info{");
    assert!(
        line.contains(&format!("version=\"{}\"", env!("CARGO_PKG_VERSION"))),
        "{line}"
    );
    assert!(line.contains(&format!("git_sha=\"{BUILD_GIT_SHA}\"")), "{line}");
    assert!(line.ends_with("} 1"), "{line}");
    assert!(!BUILD_GIT_SHA.is_empty());
    assert!(text.contains("# TYPE trajectdb_build_info gauge\n"), "{text}");
}

/// `git -C <package dir> <args>` output, trimmed, or None when git is missing or fails.
fn git_output(args: &[&str]) -> Option<String> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(root)
        .args(args)
        .output()
        .ok()?;
    let text = String::from_utf8(out.stdout).ok()?;
    (out.status.success() && !text.trim().is_empty()).then(|| text.trim().to_string())
}

/// `build.rs` records the commit of the checkout the crate was built from, so a binary built from
/// a git checkout never reports `unknown`. `TRAJECTDB_GIT_SHA_SOURCE` (compile time) says whether
/// build.rs read the value from git or kept one the build environment gave; the runtime
/// environment is not consulted, because Cargo also exports build-script variables to the test
/// process. A value given by the build environment is checked only for its format: build.rs keeps
/// it only when it is a full commit id. Where the test cannot see this package's own checkout (no
/// git, no `.git`, a copy inside another repository), only the format is checked.
#[test]
fn build_git_sha_is_the_commit_of_the_checkout() {
    let source = option_env!("TRAJECTDB_GIT_SHA_SOURCE");
    let is_commit_id = BUILD_GIT_SHA.len() == 40
        && BUILD_GIT_SHA
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    if source == Some("env") {
        assert!(
            is_commit_id,
            "build.rs kept {BUILD_GIT_SHA:?} from the build environment"
        );
        return;
    }
    match source {
        Some("git") => assert!(is_commit_id, "build.rs read {BUILD_GIT_SHA:?} from git"),
        None => assert_eq!(BUILD_GIT_SHA, "unknown", "no source recorded for the revision"),
        Some(other) => panic!("unexpected TRAJECTDB_GIT_SHA_SOURCE {other:?}"),
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let own_checkout = git_output(&["rev-parse", "--show-toplevel"])
        .and_then(|top| std::path::Path::new(&top).canonicalize().ok())
        .zip(root.canonicalize().ok())
        .is_some_and(|(top, root)| top == root);
    if !own_checkout {
        return;
    }
    let Some(head) = git_output(&["rev-parse", "--verify", "--quiet", "HEAD^{commit}"]) else {
        return;
    };
    // This package's own checkout with a resolvable HEAD: build.rs must have read it from git.
    assert_eq!(
        source,
        Some("git"),
        "build.rs must set TRAJECTDB_GIT_SHA from the checkout"
    );
    assert_eq!(
        BUILD_GIT_SHA, head,
        "build.rs must set TRAJECTDB_GIT_SHA to the checked-out commit"
    );
}

#[test]
fn prometheus_label_values_are_escaped() {
    assert_eq!(
        escape_prometheus_label_value("a\"b\\c\nd"),
        "a\\\"b\\\\c\\nd"
    );
    assert_eq!(escape_prometheus_label_value("1.2.3"), "1.2.3");
}

#[test]
fn metrics_report_build_info_and_query_cache_switch() {
    for (enable, capacity, expected) in [(true, 128usize, "1"), (false, 128, "0"), (true, 0, "0")] {
        let dir = Directory::new(&format!("qc_{expected}"));
        let mut cfg = DbConfig::new(&dir.0);
        cfg.enable_query_cache = enable;
        cfg.query_cache_capacity = capacity;
        let db = TrajectDb::open(cfg).unwrap();
        let text = db.prometheus_metrics().unwrap();
        let line = metric_line(&text, "trajectdb_query_cache_enabled ");
        assert_eq!(
            line,
            format!("trajectdb_query_cache_enabled {expected}"),
            "enable_query_cache={enable} query_cache_capacity={capacity}"
        );
        metric_line(&text, "trajectdb_build_info{");
        // The existing hit counter stays in place beside the new gauges.
        metric_line(&text, "trajectdb_query_cache_hits_total ");
    }
}
