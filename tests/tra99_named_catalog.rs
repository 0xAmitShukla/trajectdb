//! TRA-99. Named-key retirement lifecycle and public metadata, plus the ticket's two
//! repros run end to end with an encrypted table payload: A (pre-shred backup, SHRED,
//! restore, reopen with the same master key) and B (same `FROM SECRET` re-create after SHRED).
use std::{
    fs,
    path::{Path, PathBuf},
};
use trajectdb::crypto::aead::{CipherSuite, KeyRing};
use trajectdb::security::compliance::{
    evaluate_compliance_controls, run_power_on_crypto_self_tests, SecurityPostureSnapshot,
};
use trajectdb::{DbConfig, DbError, SpanId, TrajectDb};

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("tdb-retire-{}", SpanId::new_random().to_hex())))
    }
    fn open(&self) -> TrajectDb {
        let mut config = DbConfig::new(self.0.join("db"));
        config.key_ring = Some(KeyRing::new(1, [0x14; 32]));
        TrajectDb::open(config).unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn assert_retired<T>(result: Result<T, DbError>) {
    match result {
        Err(DbError::InvalidArgument(message)) if message.contains("retired") => {}
        Err(error) => panic!("expected retired-name rejection, got {error}"),
        Ok(_) => panic!("catalog accepted a retired name"),
    }
}

#[test]
fn tra99_retired_name_is_reserved_before_and_after_restart() {
    let dir = Fixture::new();
    let db = dir.open();
    db.query("CREATE ENCRYPTION KEY 'policy'").unwrap();
    db.query("ROTATE ENCRYPTION KEY 'policy'").unwrap();
    db.query("SHRED ENCRYPTION KEY 'policy'").unwrap();
    let receipt = db.prove_erasure("policy").unwrap();
    assert_eq!(receipt.key_version, 2);
    assert_retired(db.query("CREATE ENCRYPTION KEY 'policy'"));
    assert_retired(db.query("CREATE ENCRYPTION KEY 'policy' FROM SECRET 'new-synthetic-input'"));
    assert_retired(db.query("ROTATE ENCRYPTION KEY 'policy'"));
    assert!(!db.shred_named_encryption_key("policy").unwrap());
    assert!(db.list_named_encryption_keys().unwrap().is_empty());
    db.query("CREATE ENCRYPTION KEY 'new_policy'").unwrap();
    drop(db);

    let reopened = dir.open();
    assert_retired(reopened.create_named_encryption_key(" policy ", [0x21; 32]));
    assert_retired(reopened.create_named_encryption_key_with_cipher(
        "policy",
        [0x22; 32],
        CipherSuite::Aes256Gcm,
    ));
    assert_retired(reopened.rotate_named_encryption_key("policy", [0x23; 32]));
    assert_retired(reopened.query("CREATE ENCRYPTION KEY 'policy'"));
    reopened
        .query("ROTATE ENCRYPTION KEY 'new_policy'")
        .unwrap();
    let keys = reopened.list_named_encryption_keys().unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].name, "new_policy");
    assert_eq!(keys[0].active_kid, 2);
    let repeated = reopened.prove_erasure("policy").unwrap();
    assert_eq!(repeated.audit_chain_tip, receipt.audit_chain_tip);
    assert_eq!(repeated.shredded_at_ns, receipt.shredded_at_ns);
    assert_eq!(repeated.key_version, receipt.key_version);
}

#[test]
fn tra99_retired_name_with_sql_secret_source() {
    let dir = Fixture::new();
    let db = dir.open();
    db.query("CREATE ENCRYPTION KEY 'label' FROM SECRET 'first-synthetic-input'")
        .unwrap();
    db.query("SHRED ENCRYPTION KEY 'label'").unwrap();
    drop(db);
    let db = dir.open();
    assert_retired(
        db.query("CREATE ENCRYPTION KEY 'label' FROM SECRET 'different-synthetic-input'"),
    );
    assert!(db.list_named_encryption_keys().unwrap().is_empty());
    assert_eq!(db.prove_erasure("label").unwrap().key_name, "label");
}

#[test]
fn tra99_pre_shred_backup_metadata_remains_outside_retirement_scope() {
    let dir = Fixture::new();
    let db = dir.open();
    db.query("CREATE ENCRYPTION KEY 'retention'").unwrap();
    let backup = dir.0.join("snapshot");
    db.backup_to(&backup).unwrap();
    let sealed = backup.join("kms/named_keys.tae2");
    let size = fs::metadata(&sealed).unwrap().len();
    assert!(size > 0);
    db.query("SHRED ENCRYPTION KEY 'retention'").unwrap();
    assert_eq!(fs::metadata(&sealed).unwrap().len(), size);
    assert!(dir.0.join("db/kms/shredded_keys.tae2").is_file());
    assert!(!backup.join("kms/shredded_keys.tae2").exists());
    assert!(db.list_named_encryption_keys().unwrap().is_empty());
}

#[test]
fn tra99_art17_reports_retention_limits() {
    let post = run_power_on_crypto_self_tests().unwrap();
    let mut posture = SecurityPostureSnapshot {
        tde_enabled: true,
        ..Default::default()
    };
    posture.active_key_versions.insert("sample".into(), 1);
    let controls = evaluate_compliance_controls(&post, &posture);
    let art = controls.iter().find(|c| c.control_id == "Art. 17").unwrap();
    assert_eq!(art.status, "partial");
    assert!(art.evidence.contains("pre-shred backups"));
    assert!(art.evidence.contains("FROM SECRET"));
    let off = evaluate_compliance_controls(&post, &SecurityPostureSnapshot::default());
    assert_eq!(
        off.iter()
            .find(|c| c.control_id == "Art. 17")
            .unwrap()
            .status,
        "advisory"
    );
}

// The initial metadata commit must succeed before removal from the vault.
// A directory at the destination simulates an unavailable metadata file.
#[test]
fn tra99_unwritable_retirement_metadata_leaves_catalog_intact() {
    let dir = Fixture::new();
    let db = dir.open();
    db.query("CREATE ENCRYPTION KEY 'pending'").unwrap();
    let metadata = dir.0.join("db/kms/shredded_keys.tae2");
    fs::create_dir(&metadata).unwrap();
    let result = db.query("SHRED ENCRYPTION KEY 'pending'");
    assert!(matches!(result, Err(DbError::Io(_))), "{result:?}");
    fs::remove_dir(&metadata).unwrap();
    let visible = db.list_named_encryption_keys().unwrap().len();
    drop(db);
    let reopened = dir.open();
    let persisted = reopened.list_named_encryption_keys().unwrap().len();
    println!("after failed reservation live={visible}, reopened={persisted}");
    assert_eq!((visible, persisted), (1, 1));
    reopened.query("SHRED ENCRYPTION KEY 'pending'").unwrap();
    let proof = reopened.prove_erasure("pending").unwrap();
    drop(reopened);
    let db = dir.open();
    assert_retired(db.query("CREATE ENCRYPTION KEY 'pending'"));
    assert_eq!(
        db.prove_erasure("pending").unwrap().audit_chain_tip,
        proof.audit_chain_tip
    );
}

#[test]
fn tra99_drop_alias_retains_name() {
    let dir = Fixture::new();
    let db = dir.open();
    db.query("CREATE ENCRYPTION KEY 'archived'").unwrap();
    db.query("DROP ENCRYPTION KEY 'archived'").unwrap();
    drop(db);
    let db = dir.open();
    assert_retired(db.query("CREATE ENCRYPTION KEY 'archived'"));
    assert_eq!(db.prove_erasure("archived").unwrap().key_name, "archived");
}

/// Same master key as `Fixture::open`, for a data directory produced by restore.
fn open_with_fixture_master(path: &Path) -> TrajectDb {
    let mut config = DbConfig::new(path);
    config.key_ring = Some(KeyRing::new(1, [0x14; 32]));
    TrajectDb::open(config).unwrap()
}

fn first_text(db: &TrajectDb, sql: &str) -> Option<String> {
    let result = db.query(sql).unwrap();
    result.rows.first()?.first()?.as_str().map(str::to_string)
}

fn assert_unreadable<T>(result: Result<T, DbError>) {
    match result {
        Err(DbError::PermissionDenied(_) | DbError::Corruption(_)) => {}
        Err(error) => panic!("expected PermissionDenied or Corruption, got {error}"),
        Ok(_) => panic!("a column sealed under a shredded key returned rows"),
    }
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// The documented outcome when a pre-shred backup still opens the key: no unqualified
/// "unrecoverable" claim in `src/`, and every claim site names the backup limit.
/// CHANGELOG.md history is not rewritten here.
fn assert_backup_caveat_published() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut dirs = vec![root.join("src")];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let bytes = fs::read(&path).unwrap();
                assert!(
                    !contains_bytes(&bytes, b"permanently unrecoverable"),
                    "unqualified shred claim in {}",
                    path.display()
                );
            }
        }
    }
    for site in [
        "src/crypto/aead.rs",
        "docs/interfaces/http-rest-api.md",
        "docs/operations/backup-restore-pitr.md",
    ] {
        let text = fs::read_to_string(root.join(site)).unwrap().to_lowercase();
        assert!(text.contains("pre-shred backup"), "{site} lacks the pre-shred backup caveat");
    }
    let post = run_power_on_crypto_self_tests().unwrap();
    let mut posture = SecurityPostureSnapshot {
        tde_enabled: true,
        ..Default::default()
    };
    posture.active_key_versions.insert("sample".into(), 1);
    let controls = evaluate_compliance_controls(&post, &posture);
    let art = controls.iter().find(|c| c.control_id == "Art. 17").unwrap();
    assert_eq!(art.status, "partial");
    assert!(art.evidence.contains("pre-shred backups still hold the sealed key"));
}

/// Repro A from the ticket. Either SHRED reaches the restored copy (the SELECT fails), or the
/// restored copy reads the canary and the backup limit is published at every claim site; then
/// the documented remedy (SHRED again on the restored copy) must seal the column.
#[test]
fn tra99_repro_a_pre_shred_backup_restored_with_same_master_key() {
    let dir = Fixture::new();
    let db = dir.open();
    db.query("CREATE ENCRYPTION KEY 'pii'").unwrap();
    db.query(
        "CREATE TABLE t (id Int64, s String ENCRYPTED WITH KEY 'pii') ENGINE = MergeTree ORDER BY id",
    )
    .unwrap();
    db.query("INSERT INTO t VALUES (1, 'CANARY')").unwrap();
    db.custom_tables().flush_table("t").unwrap();
    assert_eq!(first_text(&db, "SELECT s FROM t").as_deref(), Some("CANARY"));
    let backup = dir.0.join("bk1");
    db.backup_to(&backup).unwrap();
    db.query("SHRED ENCRYPTION KEY 'pii'").unwrap();
    assert_unreadable(db.query("SELECT s FROM t"));
    drop(db);

    let restored_dir = dir.0.join("restored");
    TrajectDb::restore_from_backup(&backup, &restored_dir).unwrap();
    let restored = open_with_fixture_master(&restored_dir);
    match restored.query("SELECT s FROM t") {
        Err(DbError::PermissionDenied(_) | DbError::Corruption(_)) => {}
        Err(error) => panic!("unexpected restored SELECT error: {error}"),
        Ok(result) => {
            let value = result
                .rows
                .first()
                .and_then(|row| row.first())
                .and_then(|v| v.as_str())
                .map(str::to_string);
            assert_eq!(value.as_deref(), Some("CANARY"), "restored copy returned other rows");
            println!("TRA-99 A: the pre-shred backup still opens the key; checking the published limit");
            assert_backup_caveat_published();
            restored.query("SHRED ENCRYPTION KEY 'pii'").unwrap();
            assert_unreadable(restored.query("SELECT s FROM t"));
            assert_eq!(restored.prove_erasure("pii").unwrap().key_name, "pii");
        }
    }
}

/// Repro B from the ticket: the same name and the same `FROM SECRET` passphrase after SHRED
/// must not bring the flushed column back, and the shred record must survive, also after reopen.
#[test]
fn tra99_repro_b_same_from_secret_recreate_keeps_column_sealed() {
    let dir = Fixture::new();
    let db = dir.open();
    db.query("CREATE ENCRYPTION KEY 'k1' FROM SECRET 'hunter2'").unwrap();
    db.query(
        "CREATE TABLE t2 (id Int64, ssn String ENCRYPTED WITH KEY 'k1') ENGINE = MergeTree ORDER BY id",
    )
    .unwrap();
    db.query("INSERT INTO t2 VALUES (1, '123-45-6789')").unwrap();
    db.custom_tables().flush_table("t2").unwrap();
    assert_eq!(first_text(&db, "SELECT ssn FROM t2").as_deref(), Some("123-45-6789"));
    db.query("SHRED ENCRYPTION KEY 'k1'").unwrap();
    let receipt = db.prove_erasure("k1").unwrap();

    let recreate = db.query("CREATE ENCRYPTION KEY 'k1' FROM SECRET 'hunter2'");
    let refused = matches!(&recreate, Err(DbError::InvalidArgument(m)) if m.contains("retired"));
    match &recreate {
        Ok(_) => {}
        Err(error) => assert!(refused, "unexpected re-create error: {error}"),
    }
    assert_unreadable(db.query("SELECT ssn FROM t2"));
    let repeated = db.prove_erasure("k1").unwrap();
    assert_eq!(repeated.audit_chain_tip, receipt.audit_chain_tip);
    assert_eq!(repeated.shredded_at_ns, receipt.shredded_at_ns);
    drop(db);

    let db = dir.open();
    assert_unreadable(db.query("SELECT ssn FROM t2"));
    if refused {
        assert_retired(db.query("CREATE ENCRYPTION KEY 'k1' FROM SECRET 'hunter2'"));
        assert_unreadable(db.query("SELECT ssn FROM t2"));
    }
    let reopened = db.prove_erasure("k1").unwrap();
    assert_eq!(reopened.audit_chain_tip, receipt.audit_chain_tip);
    assert_eq!(reopened.shredded_at_ns, receipt.shredded_at_ns);
    assert_eq!(reopened.key_version, receipt.key_version);
}
