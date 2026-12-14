//! Immutable per-DDL records after an atomic catalog checkpoint. The first
//! schema can live in the legacy JSON checkpoint. Later edits, including both
//! sides of a rename, each commit with a single fsynced atomic rename.
use crate::{
    codec::json::{self, JsonValue},
    crypto::{
        aead::{KeyRing, is_aead_envelope},
        blake3,
    },
    error::{DbError, Result},
    model::ids::Hash256,
    storage::custom_tables::{atomic_write_bytes, remove_file_if_exists, validate_identifier},
};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

pub(super) struct CatalogLog {
    dir: PathBuf,
    kind: &'static str,
    sequence: AtomicU64,
    checkpoint_seq: AtomicU64,
}

impl CatalogLog {
    pub fn new(dir: &Path, kind: &'static str) -> Self {
        Self {
            dir: dir.into(),
            kind,
            sequence: AtomicU64::new(0),
            checkpoint_seq: AtomicU64::new(0),
        }
    }

    pub fn pending_count(&self) -> u64 {
        self.sequence
            .load(Ordering::Acquire)
            .saturating_sub(self.checkpoint_seq.load(Ordering::Acquire))
    }

    pub fn has_pending(&self) -> bool {
        self.pending_count() > 0
    }

    fn filename(&self, seq: u64, name: &str) -> String {
        let digest = Hash256(blake3::hash(name.as_bytes())).to_hex();
        format!("{}-{seq:020}-{digest}.ddl", self.kind)
    }

    pub fn append(
        &self,
        name: &str,
        prior: Option<&str>,
        entry: Option<JsonValue>,
        kr: Option<&KeyRing>,
    ) -> Result<()> {
        validate_identifier(name)?;
        let mut row = BTreeMap::new();
        row.insert("name".into(), JsonValue::String(name.into()));
        if let Some(from) = prior {
            row.insert("from".into(), JsonValue::String(from.into()));
        }
        row.insert("entry".into(), entry.unwrap_or(JsonValue::Null));
        let payload = JsonValue::Object(row).to_canonical_string().into_bytes();
        let seq = self.sequence.fetch_add(1, Ordering::AcqRel) + 1;
        let filename = self.filename(seq, name);
        let bytes = if let Some(key) = kr.filter(|k| k.has_master_key()) {
            key.encrypt(filename.as_bytes(), &payload)?
        } else {
            payload
        };
        atomic_write_bytes(&self.dir.join(filename), &bytes)
    }

    fn records(&self) -> Result<BTreeMap<u64, PathBuf>> {
        let mut out = BTreeMap::new();
        if !self.dir.try_exists()? {
            return Ok(out);
        }
        for entry in fs::read_dir(&self.dir)? {
            let p = entry?.path();
            let Some(file) = p.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            // atomic_write_bytes always prefixes temporary names with a dot.
            if !file.starts_with(self.kind) || !file.ends_with(".ddl") {
                continue;
            }
            let seq = file
                .split('-')
                .nth(1)
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| DbError::Corruption("invalid catalog delta sequence".into()))?;
            if out.insert(seq, p).is_some() {
                return Err(DbError::Corruption(
                    "duplicate catalog delta sequence".into(),
                ));
            }
        }
        Ok(out)
    }

    pub fn replay(
        &self,
        snapshot: &JsonValue,
        base: &[JsonValue],
        kr: Option<&KeyRing>,
    ) -> Result<Vec<JsonValue>> {
        let through = snapshot
            .get("catalog_seq")
            .and_then(JsonValue::as_u64)
            .unwrap_or(0);
        self.sequence.store(through, Ordering::Release);
        self.checkpoint_seq.store(through, Ordering::Release);
        let mut rows = BTreeMap::new();
        for item in base {
            let name = item
                .get("name")
                .and_then(JsonValue::as_str)
                .ok_or_else(|| DbError::Corruption("catalog entry has no name".into()))?;
            rows.insert(name.to_owned(), item.clone());
        }
        for (seq, path) in self.records()? {
            if seq <= through {
                continue;
            }
            let filename = path.file_name().unwrap().to_str().unwrap();
            let raw = fs::read(&path)?;
            let payload = match (is_aead_envelope(&raw), kr.filter(|k| k.has_master_key())) {
                (true, Some(key)) => key.decrypt(filename.as_bytes(), &raw)?,
                (true, None) => {
                    return Err(DbError::PermissionDenied(
                        "encrypted catalog delta requires master key".into(),
                    ));
                }
                (false, Some(_)) => {
                    return Err(DbError::Corruption(
                        "plaintext catalog delta rejected under TDE".into(),
                    ));
                }
                (false, None) => raw,
            };
            let row = json::parse(
                std::str::from_utf8(&payload).map_err(|e| DbError::Corruption(e.to_string()))?,
            )?;
            let name = row
                .get("name")
                .and_then(JsonValue::as_str)
                .ok_or_else(|| DbError::Corruption("catalog delta has no name".into()))?;
            if filename != self.filename(seq, name) {
                return Err(DbError::Corruption(
                    "catalog delta identity mismatch".into(),
                ));
            }
            if let Some(old) = row.get("from").and_then(JsonValue::as_str) {
                rows.remove(old);
            }
            match row.get("entry") {
                Some(JsonValue::Null) => {
                    rows.remove(name);
                }
                Some(value) if value.get("name").and_then(JsonValue::as_str) == Some(name) => {
                    rows.insert(name.to_owned(), value.clone());
                }
                _ => return Err(DbError::Corruption("invalid catalog delta".into())),
            }
            self.sequence.store(seq, Ordering::Release);
        }
        Ok(rows.into_values().collect())
    }

    // Callers exclude new DDL during a full checkpoint. Publish its sequence
    // before reclaiming records, so a crash during cleanup cannot replay a
    // stale DROP or rename over a later snapshot import.
    pub fn checkpoint(
        &self,
        path: &Path,
        mut root: BTreeMap<String, JsonValue>,
        aad: &[u8],
        kr: Option<&KeyRing>,
    ) -> Result<()> {
        let through = self.sequence.load(Ordering::Acquire);
        root.insert("catalog_seq".into(), JsonValue::Int(through as i64));
        let payload = JsonValue::Object(root).to_canonical_string().into_bytes();
        let bytes = if let Some(key) = kr.filter(|k| k.has_master_key()) {
            key.encrypt(aad, &payload)?
        } else {
            payload
        };
        atomic_write_bytes(path, &bytes)?;
        self.checkpoint_seq.store(through, Ordering::Release);
        for (seq, path) in self.records()? {
            if seq <= through {
                remove_file_if_exists(&path)?;
            }
        }
        Ok(())
    }
}
