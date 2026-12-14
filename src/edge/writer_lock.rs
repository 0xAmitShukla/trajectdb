//! Native Edge writer ownership. The snapshot inode changes on every checkpoint, so
//! lock a stable sibling instead. Never unlink it: the kernel lock, not the file's
//! existence, denotes ownership and is released even on process termination.

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

use crate::error::{DbError, Result};

static WRITERS: LazyLock<Mutex<HashSet<PathBuf>>> = LazyLock::new(Default::default);

pub(super) struct WriterLock {
    pub(super) path: PathBuf,
    _file: File,
}

impl WriterLock {
    pub(super) fn acquire(path: &Path) -> Result<Self> {
        let path = match fs::canonicalize(path) {
            Ok(path) => path,
            Err(e) if e.kind() == io::ErrorKind::NotFound && !path.is_symlink() => {
                // A first open must reserve the same name as a reopen after creation.
                let name = path.file_name().ok_or(e)?;
                let parent = path
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new("."));
                fs::create_dir_all(parent)?;
                fs::canonicalize(parent)?.join(name)
            }
            Err(e) => return Err(e.into()),
        };
        let mut sidecar = path.as_os_str().to_owned();
        sidecar.push(".lock");
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(sidecar)?;
        let mut held = WRITERS
            .lock()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
        if held.contains(&path) || !try_exclusive(&file)? {
            return Err(DbError::Storage(format!(
                "'{}' is already open",
                path.display()
            )));
        }
        held.insert(path.clone());
        Ok(Self { path, _file: file })
    }
}

impl Drop for WriterLock {
    fn drop(&mut self) {
        if let Ok(mut held) = WRITERS.lock() {
            held.remove(&self.path);
        }
    }
}

// std::fs::File::try_lock requires Rust 1.89; Edge supports 1.88 without dependencies.
#[cfg(unix)]
fn try_exclusive(file: &File) -> io::Result<bool> {
    use std::os::fd::AsRawFd;
    unsafe extern "C" {
        fn flock(fd: i32, operation: i32) -> i32;
    }
    const LOCK_EX: i32 = 2;
    const LOCK_NB: i32 = 4;
    // SAFETY: the borrowed file keeps the descriptor open throughout the call.
    if unsafe { flock(file.as_raw_fd(), LOCK_EX | LOCK_NB) } == 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    if err.kind() == io::ErrorKind::WouldBlock {
        Ok(false)
    } else {
        Err(err)
    }
}

#[cfg(windows)]
fn try_exclusive(file: &File) -> io::Result<bool> {
    use std::os::windows::io::{AsRawHandle, RawHandle};
    #[repr(C)]
    struct Overlapped {
        internal: usize,
        internal_high: usize,
        offset: u32,
        offset_high: u32,
        event: RawHandle,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn LockFileEx(
            file: RawHandle,
            flags: u32,
            reserved: u32,
            len_low: u32,
            len_high: u32,
            overlapped: *mut Overlapped,
        ) -> i32;
    }
    const LOCKFILE_FAIL_IMMEDIATELY: u32 = 1;
    const LOCKFILE_EXCLUSIVE_LOCK: u32 = 2;
    const ERROR_LOCK_VIOLATION: i32 = 33;
    let flags = LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY;
    let mut offset = Overlapped {
        internal: 0,
        internal_high: 0,
        offset: 0,
        offset_high: 0,
        event: std::ptr::null_mut(),
    };
    // SAFETY: the handle is synchronous and live, and the zeroed OVERLAPPED
    // remains valid for the non-blocking call. All writers lock byte zero.
    if unsafe { LockFileEx(file.as_raw_handle(), flags, 0, 1, 0, &mut offset) } != 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    if err.raw_os_error() == Some(ERROR_LOCK_VIOLATION) {
        Ok(false)
    } else {
        Err(err)
    }
}

#[cfg(not(any(unix, windows)))]
fn try_exclusive(_file: &File) -> io::Result<bool> {
    Err(io::ErrorKind::Unsupported.into())
}
