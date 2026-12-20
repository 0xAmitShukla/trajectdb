//! Explicit, offline v1 -> v2 audit cutover. The operator must supply the
//! count and head obtained from an independent record before the upgrade.
use super::*;

pub(super) const MARKER: &str = "audit.legacy_sealed";

fn invalid() -> DbError {
    DbError::Corruption("legacy audit archive does not match the expected complete v1 chain".into())
}

fn check_archive(
    path: &Path,
    expected_count: u64,
    expected_head: &str,
    tip: Option<(&str, Option<u64>)>,
) -> Result<bool> {
    if expected_count == 0 || !fs::symlink_metadata(path)?.is_file() {
        return Err(invalid());
    }
    let mut count = 0u64;
    let mut prev = AUDIT_GENESIS_HASH.to_owned();
    let mut matched = false;
    let mut file = BufReader::new(File::open(path)?);
    let mut line = String::new();
    while file.read_line(&mut line)? != 0 {
        // Historical writers emitted one complete canonical JSON line per
        // event. Do not discard trailing bytes or additional fields.
        let body = line.strip_suffix('\n').ok_or_else(invalid)?;
        let value = json::parse(body).map_err(|_| invalid())?;
        let event = AuditEvent::from_json(&value).map_err(|_| invalid())?;
        count += 1;
        if count > expected_count
            || event.seq != count
            || event.prev_hash != prev
            || event.compute_expected_hash() != event.entry_hash
            || event.to_json().to_canonical_string() != body
        {
            return Err(invalid());
        }
        matched |= tip.is_some_and(|(h, c)| {
            ct_str_eq(h, &event.entry_hash) && c.is_none_or(|c| c == event.seq)
        });
        prev = event.entry_hash;
        line.clear();
    }
    if count != expected_count || prev != expected_head {
        return Err(invalid());
    }
    Ok(matched)
}

pub(super) fn check_marker(
    ledger: &Path,
    event: &AuditEvent,
    tip: Option<(&str, Option<u64>)>,
) -> Result<bool> {
    let link = json::parse(&event.resource).map_err(|_| invalid())?;
    let archive = link
        .get("archive")
        .and_then(JsonValue::as_str)
        .ok_or_else(invalid)?;
    if Path::new(archive).file_name().and_then(|s| s.to_str()) != Some(archive) {
        return Err(invalid());
    }
    let count = link
        .get("total_entries")
        .and_then(JsonValue::as_u64)
        .ok_or_else(invalid)?;
    let head = link
        .get("head_hash")
        .and_then(JsonValue::as_str)
        .ok_or_else(invalid)?;
    check_archive(&ledger.with_file_name(archive), count, head, tip)
}

impl AuditLogger {
    /// Verify the legacy file against an independently trusted observation.
    /// Create a separate ledger alongside the archive. Never replace the old
    /// file, reuse an existing output, or infer a trusted tip from the file.
    pub fn upgrade_legacy(
        legacy: &Path,
        output: &Path,
        expected_count: u64,
        expected_head: &str,
    ) -> Result<()> {
        if !fs::symlink_metadata(legacy)?.is_file() {
            return Err(invalid());
        }
        let legacy = fs::canonicalize(legacy)?;
        let archive = legacy
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(invalid)?;
        let parent = output
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let output = fs::canonicalize(parent)?.join(output.file_name().ok_or_else(invalid)?);
        if output.parent() != legacy.parent() || output.file_stem() == legacy.file_stem() {
            return Err(DbError::InvalidArgument(
                "choose a sibling output with a distinct file stem".into(),
            ));
        }
        let (_, old_anchor) = audit_anchor_paths(&legacy);
        let _old_lock = lock_audit_writer(&legacy, &old_anchor)?;
        if old_anchor.try_exists()? {
            return Err(DbError::InvalidArgument(
                "legacy migration requires an unanchored v1 source".into(),
            ));
        }
        check_archive(&legacy, expected_count, expected_head, None)?;

        let (key, anchor) = audit_anchor_paths(&output);
        if output.try_exists()? || key.try_exists()? || anchor.try_exists()? {
            return Err(DbError::InvalidArgument(
                "choose a fresh audit ledger and companion paths".into(),
            ));
        }
        let logger = Self::open(&output, true)?;
        let resource = JsonValue::Object(BTreeMap::from([
            ("archive".into(), JsonValue::String(archive.to_owned())),
            (
                "total_entries".into(),
                JsonValue::Int(expected_count as i64),
            ),
            (
                "head_hash".into(),
                JsonValue::String(expected_head.to_owned()),
            ),
        ]))
        .to_canonical_string();
        let first = logger.log_event_inner(
            "offline".into(),
            "operator".into(),
            "*".into(),
            MARKER.into(),
            resource,
            "verified_v1".into(),
            true,
            true,
        )?;
        if first.seq != 1 || !logger.verify_chain()?.valid {
            return Err(invalid());
        }
        Ok(())
    }
}
