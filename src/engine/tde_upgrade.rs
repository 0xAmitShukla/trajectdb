//! Guards around enabling whole-DB TDE on an existing plaintext data directory with
//! [`TrajectDb::rotate_encryption_key`]:
//! - a free-space check that refuses the upgrade before anything is staged or sealed when the
//!   data volume cannot hold the re-encrypted copies written next to the plaintext files;
//! - a marker that records an upgrade that started changing stores, so a writable open after
//!   a failed or interrupted upgrade refuses the directory instead of accepting writes into
//!   stores left in different encryption states.
use super::*;

/// Present from the first store rewrite of a plaintext-to-TDE upgrade until the upgrade has
/// finished. Relative to the data directory.
const TDE_UPGRADE_INCOMPLETE: &str = "kms/.tde_upgrade_incomplete";

/// The free-space check adds one tenth of the estimate as a margin.
const TDE_UPGRADE_SPACE_MARGIN_DIVISOR: u64 = 10;

pub(super) fn tde_upgrade_marker_path(storage_root: &Path) -> PathBuf {
    storage_root.join(TDE_UPGRADE_INCOMPLETE)
}

/// Refuse a writable open of a directory whose whole-DB TDE upgrade did not finish. A
/// read-only open goes ahead with a warning, so data written since the last backup can still
/// be read where the stores allow it.
pub(super) fn refuse_unfinished_tde_upgrade(storage_root: &Path, read_only: bool) -> Result<()> {
    if !tde_upgrade_marker_path(storage_root).try_exists()? {
        return Ok(());
    }
    if read_only {
        eprintln!(
            "[trajectdb] warning: a whole-DB TDE upgrade of '{}' did not finish; stores may be in different encryption states, so reads can fail; restore the data directory from a backup taken before the upgrade",
            storage_root.display()
        );
        return Ok(());
    }
    Err(DbError::Storage(format!(
        "a whole-DB TDE upgrade of '{}' started re-encrypting stores and did not finish, so they may be in different encryption states; restore the data directory from a backup taken before the upgrade (a read-only open can still try to read it)",
        storage_root.display()
    )))
}

/// Record, durably, that the upgrade is about to change its first store.
pub(super) fn mark_tde_upgrade_started(storage_root: &Path) -> Result<()> {
    crate::storage::custom_tables::atomic_write_bytes(
        &tde_upgrade_marker_path(storage_root),
        b"whole-DB TDE upgrade started and has not finished\n",
    )
}

/// Remove the marker once the upgrade has finished, or when it failed before any store changed.
pub(super) fn clear_tde_upgrade_marker(storage_root: &Path) -> Result<()> {
    let marker = tde_upgrade_marker_path(storage_root);
    if !marker.try_exists()? {
        return Ok(());
    }
    crate::storage::custom_tables::remove_file_if_exists(&marker)?;
    if let Some(parent) = marker.parent() {
        let _ = crate::storage::kernel_io::sync_dir(parent);
    }
    Ok(())
}

/// What a plaintext-to-TDE upgrade writes on the data volume before it removes the plaintext
/// copies it replaces.
pub(super) struct TdeUpgradeStaging {
    pub(super) bytes: u64,
    pub(super) cold_remote_segments: usize,
}

impl TrajectDb {
    /// Estimate the bytes the upgrade stages. Each store keeps its plaintext files until its
    /// re-encrypted copies are committed, so the estimate adds up the custom tables, the span
    /// segments that are not sealed yet with their `.tidx` sidecars (cold-remote ones included,
    /// because their sealed copies stay on local disk until every upload has finished), every
    /// eval `.tsst` file (remote ones
    /// included), the span memtable that the WAL checkpoint flushes into a new segment, and the
    /// largest single file of the video, spatial and training stores, which are rewritten one
    /// file at a time. Merkle-DAG packs are not rewritten by the upgrade.
    pub(super) fn tde_upgrade_staging(&self, db: &DbInner) -> TdeUpgradeStaging {
        let (segment_bytes, cold_remote_segments) = db.columnar.tde_upgrade_staging_bytes();
        let largest_rewritten_file = ["video_gop", "spatial_4d", "training_per"]
            .iter()
            .map(|dir| largest_file_bytes(&self.storage_root.join(dir)))
            .max()
            .unwrap_or(0);
        let bytes = [
            tree_file_bytes(&self.storage_root.join("custom_tables")),
            segment_bytes,
            db.eval_lsm.tde_upgrade_staging_bytes(),
            db.span_memtable.active_bytes() as u64,
            largest_rewritten_file,
        ]
        .into_iter()
        .fold(0u64, u64::saturating_add);
        TdeUpgradeStaging {
            bytes,
            cold_remote_segments,
        }
    }
}

/// Sum of the sizes of the regular files under `dir`, without following symbolic links.
fn tree_file_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        let Ok(entries) = fs::read_dir(&next) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if meta.is_dir() {
                pending.push(entry.path());
            } else if meta.is_file() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    total
}

/// Size of the largest regular file directly inside `dir`, or 0.
fn largest_file_bytes(dir: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .filter_map(|entry| entry.metadata().ok())
        .filter(fs::Metadata::is_file)
        .map(|meta| meta.len())
        .max()
        .unwrap_or(0)
}

/// The estimate plus the margin.
fn with_margin(bytes: u64) -> u64 {
    bytes.saturating_add(bytes / TDE_UPGRADE_SPACE_MARGIN_DIVISOR)
}

/// Refuse the upgrade when the data volume is known to have fewer free bytes than the staging
/// estimate plus the margin. `available` is `None` where this build cannot read free space,
/// and the check is then skipped.
pub(super) fn check_tde_upgrade_space(
    storage_root: &Path,
    staging: &TdeUpgradeStaging,
    available: Option<u64>,
) -> Result<()> {
    let needed = with_margin(staging.bytes);
    match available {
        Some(free) if free < needed => Err(DbError::InvalidArgument(format!(
            "cannot enable whole-DB TDE: the upgrade writes re-encrypted copies of about {} bytes (custom tables, span segments including {} cold-remote segment(s), eval .tsst files) next to the plaintext files under '{}' and needs {needed} bytes free including a 10% margin, but only {free} bytes are available; nothing was changed, free disk space and retry",
            staging.bytes,
            staging.cold_remote_segments,
            storage_root.display()
        ))),
        _ => Ok(()),
    }
}

/// Free bytes that an unprivileged writer can use on the filesystem holding `path`, or `None`
/// where this build cannot read it.
pub(super) fn available_disk_bytes(path: &Path) -> Option<u64> {
    #[cfg(test)]
    if let Some(bytes) = FREE_BYTES_OVERRIDE.get() {
        return Some(bytes);
    }
    platform_available_bytes(path)
}

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
fn platform_available_bytes(path: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    unsafe extern "C" {
        fn statvfs(path: *const std::ffi::c_char, buf: *mut u64) -> i32;
    }
    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    // On 64-bit Linux (glibc and musl) `struct statvfs` is 112 bytes and starts with the
    // 8-byte fields `f_bsize`, `f_frsize`, `f_blocks`, `f_bfree` and `f_bavail`. The buffer is
    // larger than the struct.
    let mut buf = [0u64; 32];
    // SAFETY: `c_path` is NUL-terminated and outlives the call; `buf` is writable, 8-byte
    // aligned and larger than `struct statvfs`.
    let rc = unsafe { statvfs(c_path.as_ptr(), buf.as_mut_ptr()) };
    if rc != 0 {
        return None;
    }
    let unit = if buf[1] == 0 { buf[0] } else { buf[1] };
    Some(buf[4].saturating_mul(unit))
}

/// macOS reads `statfs`, whose block counts are 64-bit. Darwin's `statvfs` is not used: its
/// block counts are 32-bit.
#[cfg(target_os = "macos")]
fn platform_available_bytes(path: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    /// The leading fields of Darwin's `struct statfs` in its 64-bit-inode layout (2168 bytes in
    /// all), the only layout on arm64 and the default one on x86_64. `_rest` pads the buffer
    /// past the end of the struct.
    #[repr(C)]
    struct StatFs {
        f_bsize: u32,
        _f_iosize: i32,
        _f_blocks: u64,
        _f_bfree: u64,
        f_bavail: u64,
        _rest: [u64; 280],
    }
    unsafe extern "C" {
        // On x86_64 the 64-bit-inode layout is exported as `statfs$INODE64`; the plain symbol
        // there fills the older layout.
        #[cfg_attr(target_arch = "x86_64", link_name = "statfs$INODE64")]
        fn statfs(path: *const std::ffi::c_char, buf: *mut StatFs) -> i32;
    }
    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut buf = StatFs {
        f_bsize: 0,
        _f_iosize: 0,
        _f_blocks: 0,
        _f_bfree: 0,
        f_bavail: 0,
        _rest: [0; 280],
    };
    // SAFETY: `c_path` is NUL-terminated and outlives the call; `buf` is writable, 8-byte
    // aligned, starts with the fields of `struct statfs` and is larger than it.
    let rc = unsafe { statfs(c_path.as_ptr(), &mut buf) };
    if rc != 0 {
        return None;
    }
    Some(buf.f_bavail.saturating_mul(u64::from(buf.f_bsize)))
}

/// Windows reads `GetDiskFreeSpaceExW`, which reports the bytes available to the calling user
/// on the volume holding the directory, after any disk quota.
#[cfg(windows)]
fn platform_available_bytes(path: &Path) -> Option<u64> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetDiskFreeSpaceExW(
            directory_name: *const u16,
            free_bytes_available_to_caller: *mut u64,
            total_number_of_bytes: *mut u64,
            total_number_of_free_bytes: *mut u64,
        ) -> i32;
    }
    let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    if wide.is_empty() || wide.contains(&0) {
        return None;
    }
    // A UNC directory name must end with a separator; other directory names accept one too.
    if !wide.ends_with(&[u16::from(b'\\')]) && !wide.ends_with(&[u16::from(b'/')]) {
        wide.push(u16::from(b'\\'));
    }
    wide.push(0);
    let mut available = 0u64;
    // SAFETY: `wide` is NUL-terminated and outlives the call; `available` is a writable,
    // 8-byte aligned `ULARGE_INTEGER`; the two optional totals are not requested (null).
    let ok = unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut available,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    (ok != 0).then_some(available)
}

#[cfg(not(any(
    all(target_os = "linux", target_pointer_width = "64"),
    target_os = "macos",
    windows
)))]
fn platform_available_bytes(_path: &Path) -> Option<u64> {
    None
}

#[cfg(test)]
thread_local! {
    static FREE_BYTES_OVERRIDE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: [u8; 32] = [0x5C; 32];

    struct Directory(PathBuf);

    impl Directory {
        fn new(tag: &str) -> Self {
            Self(std::env::temp_dir().join(format!(
                "tdb_tde_upgrade_{tag}_{}",
                SpanId::new_random().to_hex()
            )))
        }
    }

    impl Drop for Directory {
        fn drop(&mut self) {
            FREE_BYTES_OVERRIDE.set(None);
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn spans(n: u64) -> Vec<Span> {
        (1..=n)
            .map(|i| Span {
                trace_id: TraceId::new_random(),
                span_id: SpanId::new_random(),
                name: format!("op_{i}"),
                user_id: "alice".into(),
                start_ns: 1_700_000_000_000_000_000 + i,
                end_ns: 1_700_000_000_000_000_100 + i,
                ..Span::default()
            })
            .collect()
    }

    fn readable(db: &TrajectDb, written: &[Span]) {
        for sp in written {
            let got = db.get_trace_spans(&sp.trace_id).unwrap();
            assert_eq!(got.len(), 1, "span {} must be readable", sp.name);
            assert_eq!(got[0].name, sp.name);
        }
    }

    #[test]
    fn space_check_refuses_only_a_known_shortfall() {
        let root = Path::new("/data");
        let staging = TdeUpgradeStaging {
            bytes: 1_000,
            cold_remote_segments: 2,
        };
        let err = check_tde_upgrade_space(root, &staging, Some(1_099)).unwrap_err();
        assert!(
            matches!(&err, DbError::InvalidArgument(msg)
                if msg.contains("needs 1100 bytes free") && msg.contains("only 1099 bytes")
                    && msg.contains("2 cold-remote segment(s)")),
            "{err:?}"
        );
        check_tde_upgrade_space(root, &staging, Some(1_100)).unwrap();
        // Free space that cannot be read does not block the upgrade.
        check_tde_upgrade_space(root, &staging, None).unwrap();
        assert_eq!(with_margin(u64::MAX), u64::MAX);
        assert_eq!(with_margin(0), 0);
    }

    #[test]
    fn staging_estimate_covers_unsealed_segments_and_custom_tables() {
        let dir = Directory::new("estimate");
        let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
        db.ingest_spans(spans(4)).unwrap();
        db.flush().unwrap();
        db.query("CREATE TABLE t (id Int64, v String) ENGINE = MergeTree ORDER BY id")
            .unwrap();
        db.query("INSERT INTO t VALUES (1, 'a')").unwrap();
        db.query("INSERT INTO t VALUES (2, 'b')").unwrap();
        db.custom_tables().flush_all().unwrap();
        let inner = db.inner.read().unwrap();
        let segment_bytes: u64 = inner
            .columnar
            .segments
            .iter()
            .map(|seg| seg.file_size_bytes)
            .sum();
        let staging = db.tde_upgrade_staging(&inner);
        assert!(segment_bytes > 0, "precondition: a flushed segment");
        let custom = tree_file_bytes(&dir.0.join("custom_tables"));
        assert!(custom > 0, "precondition: custom table files");
        assert!(
            staging.bytes >= segment_bytes + custom,
            "estimate {} below segments {segment_bytes} + custom tables {custom}",
            staging.bytes
        );
        assert_eq!(staging.cold_remote_segments, 0);
    }

    /// The sealed copy of a cold-remote segment is staged on local disk together with its
    /// `.tidx` sidecar, so the estimate counts the remote sidecar's size as well.
    #[test]
    fn staging_estimate_counts_cold_remote_tidx_sidecars() {
        const SIDECAR: u64 = 1 << 20;
        let dir = Directory::new("cold_tidx");
        let store: Arc<dyn ObjectStore> =
            Arc::new(crate::storage::object_store::InMemoryObjectStore::new());
        let mut cfg = DbConfig::new(&dir.0);
        cfg.auto_sketch_embeddings = false;
        cfg.async_secondary_indexing = false;
        cfg.cold_store = Some(store.clone());
        let db = TrajectDb::open(cfg).unwrap();
        db.ingest_spans(spans(3)).unwrap();
        db.flush().unwrap();
        db.set_retention_policy(RetentionPolicy {
            policy_id: "tde_upgrade_estimate".into(),
            warm_after_secs: Some(1),
            cold_after_secs: Some(2),
            tape_after_secs: None,
            expire_after_secs: None,
            ..RetentionPolicy::default()
        })
        .unwrap();
        let report = db
            .apply_retention(None, None, Some(1_700_000_000_000_000_000 + 60 * 1_000_000_000))
            .unwrap();
        assert_eq!(
            report.get("moved_cold").and_then(|v| v.as_i64()),
            Some(1),
            "precondition: one segment tiered cold: {report:?}"
        );
        let (segment_bytes, tidx_key) = {
            let inner = db.inner.read().unwrap();
            let seg = inner
                .columnar
                .segments
                .iter()
                .find(|seg| seg.is_cold_remote())
                .expect("precondition: a cold-remote segment");
            let remote_key = seg.remote_key.as_deref().expect("a cold segment has a key");
            (
                seg.file_size_bytes,
                crate::storage::fst_index::tidx_key_for_segment_key(remote_key),
            )
        };
        // Stand in for a large full-text sidecar next to the cold segment.
        store.put(&tidx_key, &vec![0u8; SIDECAR as usize]).unwrap();
        assert_eq!(store.head_size(&tidx_key).unwrap(), Some(SIDECAR));
        let inner = db.inner.read().unwrap();
        let staging = db.tde_upgrade_staging(&inner);
        assert_eq!(staging.cold_remote_segments, 1);
        assert!(
            staging.bytes >= segment_bytes + SIDECAR,
            "estimate {} below cold segment {segment_bytes} + remote .tidx {SIDECAR}",
            staging.bytes
        );
    }

    /// Free space is read from the operating system on 64-bit Linux, macOS and Windows.
    #[cfg(any(
        all(target_os = "linux", target_pointer_width = "64"),
        target_os = "macos",
        windows
    ))]
    #[test]
    fn free_space_is_read_where_supported() {
        let free = platform_available_bytes(&std::env::temp_dir());
        assert!(
            free.is_some_and(|bytes| bytes > 0),
            "free space of the temp directory: {free:?}"
        );
    }

    /// The marker is written once the custom tables have been read, just before the first store
    /// changes, so a crash while large tables are still being read leaves no marker on the
    /// unchanged directory.
    #[test]
    fn marker_is_written_after_the_tables_are_read() {
        let dir = Directory::new("marker_order");
        let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
        let written = spans(2);
        db.ingest_spans(written.clone()).unwrap();
        db.flush().unwrap();
        db.query("CREATE TABLE t (id Int64, v String) ENGINE = MergeTree ORDER BY id")
            .unwrap();
        db.query("INSERT INTO t VALUES (1, 'a')").unwrap();
        db.custom_tables().flush_all().unwrap();
        let marker = tde_upgrade_marker_path(&dir.0);
        let seen: std::rc::Rc<std::cell::Cell<Option<bool>>> = Default::default();
        let observed = std::rc::Rc::clone(&seen);
        let probe = marker.clone();
        crate::storage::custom_tables::TDE_UPGRADE_TABLES_READ.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || observed.set(Some(probe.exists()))));
        });
        FREE_BYTES_OVERRIDE.set(Some(u64::MAX));
        db.rotate_encryption_key(1, KEY).unwrap();
        assert_eq!(
            seen.get(),
            Some(false),
            "the marker must not exist while the custom tables are being read"
        );
        assert!(!marker.exists(), "a finished upgrade removes the marker");
        drop(db);
        let mut cfg = DbConfig::new(&dir.0);
        cfg.key_ring = Some(KeyRing::new(1, KEY));
        let db = TrajectDb::open(cfg).unwrap();
        readable(&db, &written);
    }

    #[test]
    fn upgrade_without_room_is_refused_before_anything_changes() {
        let dir = Directory::new("refuse");
        let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
        let written = spans(3);
        db.ingest_spans(written.clone()).unwrap();
        db.flush().unwrap();
        let manifest = dir.0.join("segments").join("MANIFEST");
        let manifest_before = fs::read(&manifest).unwrap();

        FREE_BYTES_OVERRIDE.set(Some(1));
        let err = db.rotate_encryption_key(1, KEY).unwrap_err();
        assert!(
            matches!(&err, DbError::InvalidArgument(msg) if msg.contains("cannot enable whole-DB TDE")),
            "{err:?}"
        );
        assert!(!db.has_key_ring(), "a refused upgrade must not install a key ring");
        assert_eq!(fs::read(&manifest).unwrap(), manifest_before);
        assert!(!tde_upgrade_marker_path(&dir.0).exists());
        assert!(!dir.0.join("segments").join("tape_purges.ledger.tmp").exists());
        // The refusal came before any store changed, so the node stays writable.
        db.ingest_spans(spans(1)).unwrap();
        drop(db);
        let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
        readable(&db, &written);

        // With room, the same upgrade goes ahead and leaves no marker behind.
        FREE_BYTES_OVERRIDE.set(Some(u64::MAX));
        db.rotate_encryption_key(1, KEY).unwrap();
        assert!(db.has_key_ring());
        assert!(!tde_upgrade_marker_path(&dir.0).exists());
        drop(db);
        let mut cfg = DbConfig::new(&dir.0);
        cfg.key_ring = Some(KeyRing::new(1, KEY));
        let db = TrajectDb::open(cfg).unwrap();
        readable(&db, &written);
    }

    #[test]
    fn marker_refuses_writable_opens_only() {
        let dir = Directory::new("marker");
        fs::create_dir_all(&dir.0).unwrap();
        refuse_unfinished_tde_upgrade(&dir.0, false).unwrap();
        mark_tde_upgrade_started(&dir.0).unwrap();
        let err = refuse_unfinished_tde_upgrade(&dir.0, false).unwrap_err();
        assert!(err.to_string().contains("did not finish"), "{err}");
        refuse_unfinished_tde_upgrade(&dir.0, true).unwrap();
        clear_tde_upgrade_marker(&dir.0).unwrap();
        refuse_unfinished_tde_upgrade(&dir.0, false).unwrap();
        // Clearing twice is harmless.
        clear_tde_upgrade_marker(&dir.0).unwrap();
    }

    /// An upgrade that fails after it started re-encrypting stores (here on an unreadable
    /// `ivf_exclusions.bin`, which it reseals near its end) latches read-only in memory and
    /// leaves the marker, so a restart refuses a writable open with or without the key.
    #[test]
    fn failed_upgrade_is_refused_on_the_next_writable_open() {
        let dir = Directory::new("failed");
        let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
        db.ingest_spans(spans(3)).unwrap();
        db.flush().unwrap();
        fs::write(dir.0.join("ivf_exclusions.bin"), b"not an exclusion journal").unwrap();
        FREE_BYTES_OVERRIDE.set(Some(u64::MAX));
        assert!(db.rotate_encryption_key(1, KEY).is_err());
        assert!(tde_upgrade_marker_path(&dir.0).exists());
        let refused = db.delete_user_data("alice").unwrap_err();
        assert!(
            refused
                .to_string()
                .contains("failed encryption key rotation or whole-DB TDE upgrade"),
            "{refused}"
        );
        drop(db);
        for key_ring in [None, Some(KeyRing::new(1, KEY))] {
            let mut cfg = DbConfig::new(&dir.0);
            cfg.key_ring = key_ring;
            let err = TrajectDb::open(cfg)
                .err()
                .expect("a writable open after a failed upgrade must be refused");
            assert!(err.to_string().contains("did not finish"), "{err}");
        }
    }
}
