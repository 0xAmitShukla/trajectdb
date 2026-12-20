//! Build script for the `trajectdb` package.
//!
//! - Records the commit the package was built from as `TRAJECTDB_GIT_SHA`, which the
//!   `trajectdb_build_info` metric and the benchmark runners report.
//! - Records the build profile as `TRAJECTDB_BUILD_PROFILE` (`<release|debug> opt-level <n>`),
//!   which the benchmark runners report.
//! - Compresses the padded LEB relocations emitted by `wasm-ld` on size-optimized wasm32 cdylibs.
use std::path::{Path, PathBuf};
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    emit_git_sha();
    emit_build_profile();
    if std::env::var("TARGET").as_deref() == Ok("wasm32-unknown-unknown")
        && std::env::var("OPT_LEVEL").as_deref() == Ok("z")
        && std::env::var("DEBUG").as_deref() == Ok("false")
    {
        println!("cargo:rustc-link-arg-cdylib=--compress-relocations");
    }
}

/// Sets `TRAJECTDB_GIT_SHA` to the full commit id of `HEAD` when the package directory is the top
/// level of a git checkout, and to `unknown` otherwise.
///
/// A `TRAJECTDB_GIT_SHA` in the build environment is kept only when it is a full commit id (40
/// lowercase hex characters). Any other non-empty value is ignored with a build warning, and an
/// empty one (for example a container `ENV` line whose build argument was not passed) is ignored
/// silently; the commit is then read from git. The value is always set, so an ignored value
/// inherited from the build environment never reaches the compiler. It is `unknown` when git is
/// missing or the sources are not a git checkout of this package (a source archive, a container
/// build without `.git`, a copy inside another repository). Uncommitted changes are not recorded:
/// this script does not rerun on every source edit, so such a flag could be stale.
/// `TRAJECTDB_GIT_SHA_SOURCE` says where a commit id came from (`env` or `git`) and is not set for
/// `unknown`, so a test can tell a value read from this checkout from one given by the build
/// environment.
fn emit_git_sha() {
    println!("cargo:rerun-if-env-changed=TRAJECTDB_GIT_SHA");
    let given = std::env::var_os("TRAJECTDB_GIT_SHA").unwrap_or_default();
    match given.to_str() {
        Some(sha) if is_commit_id(sha) => {
            println!("cargo:rustc-env=TRAJECTDB_GIT_SHA={sha}");
            println!("cargo:rustc-env=TRAJECTDB_GIT_SHA_SOURCE=env");
            return;
        }
        _ if given.is_empty() => {}
        _ => println!(
            "cargo:warning=TRAJECTDB_GIT_SHA is not a full commit id (40 lowercase hex characters); \
             ignoring it and reading the commit from git"
        ),
    }
    match checkout_sha() {
        Some(sha) => {
            println!("cargo:rustc-env=TRAJECTDB_GIT_SHA={sha}");
            println!("cargo:rustc-env=TRAJECTDB_GIT_SHA_SOURCE=git");
        }
        None => println!("cargo:rustc-env=TRAJECTDB_GIT_SHA=unknown"),
    }
}

/// True for a full commit id: 40 lowercase hex characters.
fn is_commit_id(id: &str) -> bool {
    id.len() == 40 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The commit id of `HEAD` when the package directory is the top level of a git checkout, with
/// `rerun-if-changed` lines for the files that move when `HEAD` does; None otherwise.
fn checkout_sha() -> Option<String> {
    let root = std::env::var_os("CARGO_MANIFEST_DIR").map(PathBuf::from)?;
    let git = |args: &[&str]| -> Option<String> {
        let out = Command::new("git")
            .arg("-C")
            .arg(&root)
            .args(args)
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let text = String::from_utf8(out.stdout).ok()?;
        let text = text.trim();
        (!text.is_empty()).then(|| text.to_string())
    };
    // Only this package's own checkout: a copy inside another repository must not report that
    // repository's commit.
    let top = git(&["rev-parse", "--show-toplevel"])?;
    if !same_dir(Path::new(&top), &root) {
        return None;
    }
    let sha = git(&["rev-parse", "--verify", "--quiet", "HEAD^{commit}"])?;
    if !is_commit_id(&sha) {
        return None;
    }
    let common = git(&["rev-parse", "--git-common-dir"])
        .and_then(|dir| root.join(dir).canonicalize().ok())?;
    // Rerun when HEAD moves: a checkout rewrites HEAD, a commit rewrites the branch ref, and
    // `git pack-refs` moves refs into packed-refs. `--git-path` resolves each file in a linked
    // worktree too. Cargo reruns the script on every build for a watched path that does not
    // exist, so a missing file is watched through the nearest existing directory above it inside
    // the git directory (where a commit creates a loose branch ref); the git directory itself and
    // anything outside it are never watched.
    let mut watched = vec!["HEAD".to_string(), "packed-refs".to_string()];
    if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
        watched.push(branch);
    }
    for name in &watched {
        let Some(path) = git(&["rev-parse", "--git-path", name.as_str()]) else {
            continue;
        };
        let mut path = root.join(path);
        while !path.exists() && path.pop() {}
        let Ok(path) = path.canonicalize() else {
            continue;
        };
        if path.starts_with(&common) && path != common {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
    Some(sha)
}

/// Sets `TRAJECTDB_BUILD_PROFILE` from what Cargo tells the build script: `release` for a profile
/// that inherits from `release` and `debug` otherwise (`PROFILE`), with the optimization level
/// (`OPT_LEVEL`), for example `release opt-level 3`. Nothing is set when Cargo provides neither.
fn emit_build_profile() {
    let profile = std::env::var("PROFILE").ok().filter(|p| !p.is_empty());
    let opt_level = std::env::var("OPT_LEVEL").ok().filter(|o| !o.is_empty());
    let value = match (profile, opt_level) {
        (Some(p), Some(o)) => format!("{p} opt-level {o}"),
        (Some(p), None) => p,
        (None, Some(o)) => format!("opt-level {o}"),
        (None, None) => return,
    };
    println!("cargo:rustc-env=TRAJECTDB_BUILD_PROFILE={value}");
}

fn same_dir(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}
