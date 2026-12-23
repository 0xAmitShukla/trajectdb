//! Ownership and mode rules for legacy plaintext attestation key files at open. They follow
//! PostgreSQL's rule for `server.key`, except that a file owned by the server user with a wider
//! mode is restricted to `0600` instead of being refused, so the TDE upgrade path stays open.
//! Also: without a KeyRing, the live attestation keys never reach a file or a backup.
use super::*;

struct Directory(PathBuf);

impl Directory {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "tdb_legacy_key_{tag}_{}",
            SpanId::new_random().to_hex()
        ));
        fs::create_dir_all(dir.join("kms")).unwrap();
        Self(dir)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn legacy_key_file_access_matrix() {
    use LegacyKeyFileAccess::{Accept, Refuse, Restrict};
    let server = 501;
    let other = 502;
    // (file owner, server euid, mode, expected)
    let cases = [
        (server, server, 0o600, Accept),
        (server, server, 0o400, Accept),
        (server, server, 0o100_600, Accept),
        (server, server, 0o640, Restrict),
        (server, server, 0o644, Restrict),
        (server, server, 0o604, Restrict),
        (server, server, 0o666, Restrict),
        (other, server, 0o600, Refuse),
        (other, server, 0o400, Refuse),
        (0, server, 0o640, Accept),
        (0, server, 0o600, Accept),
        (0, server, 0o440, Accept),
        (0, server, 0o644, Refuse),
        (0, server, 0o660, Refuse),
        (0, server, 0o700, Refuse),
        // A server running as root owns root-owned files: the server-user rule applies.
        (0, 0, 0o600, Accept),
        (0, 0, 0o640, Restrict),
    ];
    for (file_uid, euid, mode, expected) in cases {
        assert_eq!(
            legacy_key_file_access(file_uid, euid, mode),
            expected,
            "owner {file_uid}, euid {euid}, mode {mode:o}"
        );
    }
}

#[test]
fn only_plaintext_key_files_count_as_legacy() {
    let dir = Directory::new("count");
    let kms = dir.0.join("kms");
    assert!(legacy_plaintext_attestation_key_paths(&dir.0).is_empty());

    fs::write(kms.join("attestation.key"), [0xA5u8; 32]).unwrap();
    assert_eq!(legacy_plaintext_attestation_key_paths(&dir.0).len(), 1);

    // A sealed PQ key file is not a legacy plaintext key.
    let ring = KeyRing::new(1, [0x33u8; 32]);
    let sealed = ring.encrypt(ATTESTATION_PQ_KEY_AAD, &[0x11u8; 64]).unwrap();
    assert!(is_aead_envelope(&sealed));
    fs::write(kms.join("attestation_pq.key"), &sealed).unwrap();
    assert_eq!(legacy_plaintext_attestation_key_paths(&dir.0).len(), 1);

    let mut plain_pq = ATTESTATION_PQ_PLAIN_MAGIC.to_vec();
    plain_pq.extend_from_slice(&[0x22u8; 64]);
    fs::write(kms.join("attestation_pq.key"), &plain_pq).unwrap();
    assert_eq!(legacy_plaintext_attestation_key_paths(&dir.0).len(), 2);
}

#[test]
fn writable_open_refuses_a_legacy_key_file_it_cannot_restrict() {
    let path = Path::new("kms/attestation.key");
    let err = restrict_legacy_key_file(path, 0o644, || {
        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
    })
    .unwrap_err();
    assert!(
        matches!(&err, DbError::PermissionDenied(msg) if msg.contains("could not be restricted to 0600")),
        "{err:?}"
    );
    restrict_legacy_key_file(path, 0o644, || Ok(())).unwrap();
}

/// Every regular file under `root`, recursively.
fn files_under(root: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files_under(&path, out);
        } else {
            out.push(path);
        }
    }
}

/// Without a KeyRing, the attestation keys `PROVE TRACE` signs with live in memory only. No
/// file under the data directory or in a backup holds the bytes of the live HMAC key, the
/// Ed25519 seed or the start of the ML-DSA-65 key.
#[test]
fn no_file_under_data_or_backup_holds_the_live_attestation_keys() {
    let data = Directory::new("live_data");
    let backup_root = Directory::new("live_backup");
    let backup = backup_root.0.join("backup");
    let db = TrajectDb::open(DbConfig::new(&data.0)).unwrap();
    let tid = TraceId::new_random();
    let now = now_unix_nanos();
    db.ingest_spans(vec![Span {
        trace_id: tid,
        span_id: SpanId::new_random(),
        kind: SpanKind::Llm,
        name: "prove-target".into(),
        start_ns: now,
        end_ns: now + 100,
        status: SpanStatus::Ok,
        ..Span::default()
    }])
    .unwrap();
    db.flush().unwrap();
    let proof = db.prove_trace(&tid.to_hex(), "default").unwrap();
    let verdict = db
        .verify_proof_json(&proof.to_json_value().to_canonical_string())
        .unwrap();
    assert_eq!(verdict.get("valid").and_then(|v| v.as_bool()), Some(true));

    // The keys cached in memory by the PROVE above.
    let hmac = *db.ensure_proof_attestation_key().unwrap().as_bytes();
    let pq = db.ensure_attestation_pq_key().unwrap().to_bytes();
    assert!(pq.len() >= 96, "PQ signing key is {} bytes", pq.len());
    let needles: [(&[u8], &str); 3] = [
        (&hmac, "HMAC attestation key"),
        (&pq[..32], "PQ signing key (Ed25519 seed)"),
        (&pq[32..96], "PQ signing key (ML-DSA-65 part)"),
    ];

    crate::storage::backup::create_backup(&data.0, &backup).unwrap();
    // Closed before the walk so no writer races it.
    drop(db);

    let mut files = Vec::new();
    files_under(&data.0, &mut files);
    files_under(&backup, &mut files);
    assert!(!files.is_empty(), "the walk found no files");
    for file in &files {
        let bytes = fs::read(file).unwrap();
        for (needle, what) in needles {
            assert!(
                !bytes.windows(needle.len()).any(|w| w == needle),
                "{} holds the live {what} bytes",
                file.display()
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn group_readable_legacy_key_owned_by_server_user_is_restricted_to_0600() {
    use std::os::unix::fs::PermissionsExt;
    let dir = Directory::new("restrict");
    let key_path = dir.0.join("kms").join("attestation.key");
    let key = [0x5Au8; 32];
    fs::write(&key_path, key).unwrap();
    fs::set_permissions(&key_path, fs::Permissions::from_mode(0o644)).unwrap();
    let mode = || fs::metadata(&key_path).unwrap().permissions().mode() & 0o777;

    // A read-only open reports the mode and leaves the file unchanged.
    check_legacy_plaintext_attestation_keys(&dir.0, true).unwrap();
    assert_eq!(mode(), 0o644);

    // A writable open restricts the mode and keeps the key bytes.
    check_legacy_plaintext_attestation_keys(&dir.0, false).unwrap();
    assert_eq!(mode(), 0o600);
    assert_eq!(fs::read(&key_path).unwrap(), key);

    // Already 0600: accepted unchanged.
    check_legacy_plaintext_attestation_keys(&dir.0, false).unwrap();
    assert_eq!(mode(), 0o600);
}
