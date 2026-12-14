//! Synthetic storage configuration changes. Never use operator data or keys.
use std::{fs, path::PathBuf};
use trajectdb::crypto::aead::KeyRing;
use trajectdb::{DbConfig, SpanId, TrajectDb};

struct Data(PathBuf);
impl Data {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("audit-config-{}", SpanId::new_random().to_hex())))
    }
}
impl Drop for Data {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn library_rotation_retains_original_derived_source() {
    let data = Data::new();
    let mut cfg = DbConfig::new(&data.0);
    cfg.encryption_key = Some([0x11; 32]);
    let db = TrajectDb::open(cfg).unwrap();
    db.query("CREATE TABLE config_probe (n Int64) ENGINE = MergeTree ORDER BY n")
        .unwrap();
    let before = db.audit_logger().verify_chain().unwrap();
    assert!(before.valid && before.total_entries >= 2);
    db.rotate_encryption_key(2, [0x22; 32]).unwrap();
    drop(db);
    let mut config = DbConfig::new(&data.0);
    let ring = KeyRing::new(1, [0x11; 32]);
    ring.rotate(2, [0x22; 32]).unwrap();
    config.key_ring = Some(ring);
    let db = TrajectDb::open(config).unwrap();
    assert!(db.audit_logger().verify_chain().unwrap().valid);
    assert!(
        db.audit_logger()
            .contains_verified_tip(&before.head_hash)
            .unwrap()
    );
    db.query("DROP TABLE config_probe").unwrap();
    assert!(db.audit_logger().verify_chain().unwrap().valid);
}

#[test]
fn local_ledger_survives_storage_encryption_enablement() {
    let data = Data::new();
    let db = TrajectDb::open_path(&data.0).unwrap();
    db.query("CREATE TABLE config_probe (n Int64) ENGINE = MergeTree ORDER BY n")
        .unwrap();
    let before = db.audit_logger().verify_chain().unwrap();
    assert!(before.valid && before.total_entries >= 2);
    db.rotate_encryption_key(1, [0x33; 32]).unwrap();
    drop(db);
    let mut config = DbConfig::new(&data.0);
    config.encryption_key = Some([0x33; 32]);
    let db = TrajectDb::open(config).unwrap();
    assert!(db.audit_logger().verify_chain().unwrap().valid);
    assert!(
        db.audit_logger()
            .contains_verified_tip(&before.head_hash)
            .unwrap()
    );
    db.query("DROP TABLE config_probe").unwrap();
}

#[test]
fn caller_managed_ledger_never_generates_replacement_material() {
    use trajectdb::security::AuditLogger;
    let data = Data::new();
    let path = data.0.join("events.jsonl");
    let with_source = || AuditLogger::open_with_key(&path, true, Some([0x55; 32])).unwrap();
    let first = with_source()
        .log_event("fixture", "reader", "demo", "setup", "fixture", "ok")
        .unwrap();
    assert!(
        matches!(AuditLogger::open(&path, true), Err(e) if e.to_string().contains("original key source"))
    );
    assert!(!data.0.join(".events_mac.key").exists());
    let different = AuditLogger::open_with_key(&path, true, Some([0x77; 32])).unwrap();
    assert_eq!(
        different.checkpoint_problem().as_deref(),
        Some("audit MAC key differs from checkpoint")
    );
    assert!(!different.verify_chain().unwrap().valid);
    drop(different);
    assert!(
        with_source()
            .contains_verified_tip(&first.entry_hash)
            .unwrap()
    );
}
