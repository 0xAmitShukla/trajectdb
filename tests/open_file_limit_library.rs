//! Starting an HTTP server through the library leaves the process's open-file limit unchanged.
//! The limit is process-wide state that the program owns: only `raise_open_file_limit`, which
//! the `trajectdb` server commands call at startup, may raise it.
//!
//! This is its own test binary because it lowers the soft limit of the whole process.

#[cfg(all(
    any(target_os = "linux", target_os = "macos"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod rlimit {
    use std::os::raw::c_int;

    #[cfg(target_os = "linux")]
    const RLIMIT_NOFILE: c_int = 7;
    #[cfg(target_os = "macos")]
    const RLIMIT_NOFILE: c_int = 8;

    #[repr(C)]
    struct RLimit {
        rlim_cur: u64,
        rlim_max: u64,
    }

    unsafe extern "C" {
        fn getrlimit(resource: c_int, rlim: *mut RLimit) -> c_int;
        fn setrlimit(resource: c_int, rlim: *const RLimit) -> c_int;
    }

    /// `(soft, hard)` open-file limits.
    pub fn get() -> (u64, u64) {
        let mut lim = RLimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `lim` is a valid, writable `struct rlimit` for this target.
        assert_eq!(unsafe { getrlimit(RLIMIT_NOFILE, &mut lim) }, 0, "getrlimit");
        (lim.rlim_cur, lim.rlim_max)
    }

    /// Set the soft limit, keeping the hard limit.
    pub fn set_soft(soft: u64) {
        let (_, hard) = get();
        let lim = RLimit {
            rlim_cur: soft,
            rlim_max: hard,
        };
        // SAFETY: `lim` is a valid `struct rlimit` with `rlim_cur <= rlim_max`.
        assert_eq!(unsafe { setrlimit(RLIMIT_NOFILE, &lim) }, 0, "setrlimit");
    }
}

#[cfg(all(
    any(target_os = "linux", target_os = "macos"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#[test]
fn library_server_start_keeps_the_open_file_limit_and_the_program_raises_it() {
    use trajectdb::server::http::{
        open_file_limit, raise_open_file_limit, spawn_server_with_config, HttpServerConfig,
    };
    use trajectdb::{DbConfig, SpanId, TrajectDb};

    // Lower the soft limit below what a raise would reach, so a library raise would show.
    let (soft, hard) = rlimit::get();
    let low = soft.min(hard).min(1_024);
    rlimit::set_soft(low);
    assert_eq!(rlimit::get().0, low);
    assert_eq!(open_file_limit() as u64, low);

    let dir = std::env::temp_dir().join(format!(
        "trajectdb_open_file_limit_{}",
        SpanId::new_random().to_hex()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let db = TrajectDb::open(DbConfig::new(&dir)).expect("open db");
    let mut cfg = HttpServerConfig::new("127.0.0.1:0");
    cfg.workers = 2;
    let srv = spawn_server_with_config(db.clone(), cfg).expect("spawn server");
    assert_eq!(
        rlimit::get().0,
        low,
        "starting a server through the library must not change the open-file limit"
    );
    srv.stop();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);

    // The program-side raise reaches min(hard, 65536) and never lowers the limit.
    let raised = raise_open_file_limit() as u64;
    assert_eq!(rlimit::get().0, raised);
    assert!(raised >= low);
    if hard > low {
        assert!(raised > low, "raise_open_file_limit left {low} with hard limit {hard}");
    }
}
