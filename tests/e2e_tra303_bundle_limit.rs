//! Sparse-file preflight, including per-entry framing, without a multi-GiB allocation.
use std::fs;
use std::process::Command;
use trajectdb::{SpanId, pack_dir_to_tdb, unpack_tdb_to_dir};

#[test]
fn oversized_archive_preserves_previous_bundle_and_reports_framing() -> trajectdb::Result<()> {
    let root = std::env::temp_dir().join(format!("tra303-{}", SpanId::new_random().to_hex()));
    let src = root.join("src");
    let file = root.join("db.tdb");
    fs::create_dir_all(&src)?;
    fs::write(src.join("good"), b"ok")?;
    let stats = pack_dir_to_tdb(&src, &file)?;
    let before = fs::read(&file)?;
    let header = u64::from_le_bytes(before[16..24].try_into().unwrap());
    assert_eq!(header, 2 + 4 + 10);
    assert_eq!(stats.raw_bytes, header);
    let limit = 16u64 << 30;
    // Exact contents alone fit. Both paths and both headers push the total over the cap.
    fs::File::create(src.join("filler"))?.set_len(limit - 2)?;
    let failed = Command::new(env!("CARGO_BIN_EXE_trajectdb"))
        .arg("pack")
        .arg(&src)
        .arg(&file)
        .output()?;
    assert_eq!(failed.status.code(), Some(1));
    let msg = String::from_utf8_lossy(&failed.stderr);
    assert!(
        msg.contains("16 GiB") && msg.contains(&(limit + 30).to_string()),
        "{msg}"
    );
    assert_eq!(fs::read(&file)?, before);
    // One stable lock inode stays beside the bundle. No temporary archive may survive.
    assert!(root.join(".db.tdb.lock").is_file());
    assert_eq!(fs::read_dir(&root)?.count(), 3);
    let out = root.join("unpacked");
    let restored = unpack_tdb_to_dir(&file, &out)?;
    assert_eq!(restored.raw_bytes, stats.raw_bytes);
    assert_eq!(fs::read(out.join("good"))?, b"ok");
    fs::remove_dir_all(root)?;
    Ok(())
}
