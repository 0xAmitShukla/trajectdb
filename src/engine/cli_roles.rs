//! Resolve the final set of startup CLI roles before touching the role catalog.
//! Writable servers and read-only readers share the exact same ownership checks.
use super::*;

pub(super) struct Plan {
    batch: Batch,
    warnings: Vec<String>,
    admin_changes: Vec<String>,
}

/// One atomic recovery unit. Existing SQL role DDL keeps its RolePut/RoleDrop format.
pub(super) struct Batch {
    at: u64,
    puts: Vec<GrantedRole>,
    drops: Vec<String>,
}

impl Batch {
    fn changed(&self) -> bool {
        !self.puts.is_empty() || !self.drops.is_empty()
    }

    fn encode(&self) -> Vec<u8> {
        JsonValue::Object(BTreeMap::from([
            ("at".into(), JsonValue::Int(self.at as i64)),
            (
                "puts".into(),
                JsonValue::Array(
                    self.puts
                        .iter()
                        .map(|role| role.to_storage_json_with_origin(RoleOrigin::CliManaged))
                        .collect(),
                ),
            ),
            (
                "drops".into(),
                JsonValue::Array(self.drops.iter().cloned().map(JsonValue::String).collect()),
            ),
        ]))
        .to_canonical_string()
        .into_bytes()
    }

    pub(super) fn decode(payload: &[u8]) -> Result<Self> {
        let invalid = || DbError::Corruption("invalid CLI role batch".into());
        let value =
            crate::codec::json::parse(std::str::from_utf8(payload).map_err(|_| invalid())?)?;
        let at = value
            .get("at")
            .and_then(JsonValue::as_u64)
            .ok_or_else(invalid)?;
        let mut names = HashSet::new();
        let mut batch = Batch {
            at,
            puts: Vec::new(),
            drops: Vec::new(),
        };
        for row in value
            .get("puts")
            .and_then(JsonValue::as_array)
            .ok_or_else(invalid)?
        {
            let (role, origin) = RoleDef::from_json_with_origin(row)?;
            if origin != RoleOrigin::CliManaged
                || role.created_ns != at
                || !names.insert(role.role_name.to_ascii_lowercase())
            {
                return Err(invalid());
            }
            batch.puts.push(role);
        }
        for item in value
            .get("drops")
            .and_then(JsonValue::as_array)
            .ok_or_else(invalid)?
        {
            let name = item.as_str().ok_or_else(invalid)?;
            if !names.insert(name.to_ascii_lowercase()) {
                return Err(invalid());
            }
            batch.drops.push(name.to_string());
        }
        Ok(batch)
    }

    pub(super) fn install(&self, eval: &mut EvalLsmStore) {
        eval.install_cli_roles(&self.drops, &self.puts, self.at);
    }
}

pub(super) fn configured_roles(entries: &[(Option<String>, String)]) -> Result<Vec<GrantedRole>> {
    let mut roles = Vec::with_capacity(entries.len());
    let mut names = HashSet::new();
    let mut bindings = HashMap::new();
    let mut unnamed = 0usize;
    for (name, value) in entries {
        let name = match name {
            Some(name) => name.trim().to_ascii_lowercase(),
            None => {
                let index = unnamed;
                unnamed += 1;
                if index == 0 {
                    "admin".to_owned()
                } else {
                    format!("user_{index}")
                }
            }
        };
        if name.is_empty() || value.is_empty() {
            return Err(DbError::InvalidArgument("empty CLI role or binding".into()));
        }
        if !names.insert(name.clone()) {
            return Err(DbError::InvalidArgument(format!(
                "duplicate CLI role '{name}'"
            )));
        }
        let admin = matches!(name.as_str(), "admin" | "superuser" | "root");
        let readonly = is_cli_readonly_role_name(&name);
        let role = GrantedRole::from(RoleDef {
            role_name: name,
            is_superuser: admin,
            can_admin: admin,
            can_write: !readonly,
            allowed_tables: HashSet::from(["*".into()]),
            api_key: Some(crate::security::ensure_hashed_api_key(value)),
            created_ns: 0,
        });
        if let Some(id) = role.api_key_b3_bytes()
            && let Some(previous) = bindings.insert(id, role.role_name.clone())
        {
            return Err(binding_conflict(&previous));
        }
        roles.push(role);
    }
    Ok(roles)
}

fn binding_conflict(name: &str) -> DbError {
    DbError::InvalidArgument(format!("API key is already bound to another role '{name}'"))
}

impl Plan {
    fn build(
        configured: &[GrantedRole],
        db: &DbInner,
        eval: &EvalLsmStore,
        reader: bool,
    ) -> Result<Self> {
        // An older CLI overlay may hide a role from a newly mounted run. Start
        // from the durable generation and retain unrelated in-memory roles.
        let mut existing: BTreeMap<_, _> = eval
            .all_roles_with_origin()?
            .into_iter()
            .map(|(role, origin)| (role.role_name.to_ascii_lowercase(), (role, origin)))
            .collect();
        for (name, entry) in &db.ephemeral_roles {
            if entry.1 != RoleOrigin::CliManaged {
                existing.insert(name.clone(), entry.clone());
            } else if reader {
                existing
                    .entry(name.clone())
                    .or_insert_with(|| entry.clone());
            }
        }
        let at = existing.values().fold(now_unix_nanos(), |time, (role, _)| {
            time.max(role.created_ns.saturating_add(1))
        });
        let mut plan = Self {
            batch: Batch {
                at,
                puts: Vec::new(),
                drops: Vec::new(),
            },
            warnings: Vec::new(),
            admin_changes: Vec::new(),
        };
        let names: HashSet<_> = configured.iter().map(|r| r.role_name.as_str()).collect();
        let mut reserved = HashMap::new();
        let mut previous = HashMap::new();
        for (name, (role, origin)) in &existing {
            let listed = names.contains(name.as_str());
            let managed = match origin {
                RoleOrigin::CliManaged => true,
                RoleOrigin::Legacy => {
                    listed
                        || (role.api_key.is_some()
                            && (!configured.is_empty()
                                || is_legacy_cli_revokable_on_empty_list(role)))
                }
                RoleOrigin::SqlManaged | RoleOrigin::OidcScoped => false,
            };
            if !managed && listed {
                return Err(DbError::InvalidArgument(format!(
                    "CLI role '{name}' conflicts with a separately managed role"
                )));
            }
            if managed && !listed {
                plan.batch.drops.push(name.clone());
            } else if !managed && *origin == RoleOrigin::Legacy && role.api_key.is_some() {
                plan.warnings.push(format!(
                    "Preserved pre-upgrade legacy non-superuser custom-named API-key role '{name}' on empty CLI key list (origin unknown; classified as non-CLI to avoid deleting pre-upgrade SQL roles). Run `DROP ROLE {name}` or add it to `--api-keys-file` to bring it under CLI lifecycle management."
                ));
            }
            if let Some(id) = role.api_key_b3_bytes() {
                if managed {
                    previous.insert(id, name);
                } else {
                    reserved.insert(id, name);
                }
            }
        }
        for target in configured {
            let mut role = target.clone();
            let name = role.role_name.clone();
            let binding = role.api_key_b3_bytes();
            if let Some(id) = binding {
                if let Some(owner) = reserved.get(&id) {
                    return Err(binding_conflict(owner));
                }
                if let Some(old) = previous.get(&id)
                    && **old != name
                {
                    plan.warnings.push(format!(
                        "CLI binding moved from role '{old}' to role '{name}' (superuser={})",
                        role.is_superuser
                    ));
                }
            }
            if let Some((old, origin)) = existing.get(&name) {
                // Stored grants belong to the role and survive restarts (TRA-340),
                // including per-table write grants and exceptions (TRA-296).
                role.definition.can_write = old.can_write;
                role.definition.allowed_tables.clone_from(&old.allowed_tables);
                role.write_tables.clone_from(&old.write_tables);
                role.write_exceptions.clone_from(&old.write_exceptions);
                role.legacy_broad_write = old.legacy_broad_write;
                role.suppress_cli_write_default = old.suppress_cli_write_default;
                if old.can_admin != role.can_admin || old.is_superuser != role.is_superuser {
                    plan.admin_changes.push(format!(
                        "role={name} can_write={} -> {} can_admin={} -> {} is_superuser={} -> {}",
                        old.can_write,
                        role.can_write,
                        old.can_admin,
                        role.can_admin,
                        old.is_superuser,
                        role.is_superuser
                    ));
                } else if !reader
                    && *origin == RoleOrigin::CliManaged
                    && old.api_key_b3_bytes() == binding
                {
                    // No change to this record. Preserve its stored revision.
                    continue;
                }
            }
            if reader {
                role.definition.can_write = false;
                role.write_tables.clear();
            }
            role.definition.created_ns = at;
            plan.batch.puts.push(role);
        }
        Ok(plan)
    }

    pub(super) fn install_reader(self, db: &mut DbInner, latch_exists: bool, has_configured: bool) {
        for message in self.warnings {
            eprintln!("[SECURITY WARNING] {message}");
        }
        db.ephemeral_roles
            .retain(|_, (_, origin)| *origin != RoleOrigin::CliManaged);
        if self.batch.changed() || has_configured || latch_exists {
            db.config.auth_required = true;
        }
        for name in self.batch.drops {
            db.ephemeral_revoked_roles.insert(name);
        }
        for role in self.batch.puts {
            db.ephemeral_revoked_roles.remove(&role.role_name);
            db.ephemeral_roles
                .insert(role.role_name.clone(), (role, RoleOrigin::CliManaged));
        }
    }
}

impl TrajectDb {
    pub(super) fn plan_reader_roles(
        &self,
        db: &DbInner,
        staged: &EvalLsmStore,
    ) -> Result<Option<(Plan, bool)>> {
        let configured = self
            .cli_reconciled_roles
            .lock()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
        configured
            .as_ref()
            .map(|roles| {
                let plan = Plan::build(roles, db, staged, true)?;
                Ok((plan, !roles.is_empty()))
            })
            .transpose()
    }

    /// Fail closed when a freshly published catalog conflicts with the
    /// reader's CLI overlay. The catalog itself must continue to advance so
    /// revocations and new data are not stranded behind a stale manifest.
    pub(super) fn revoke_reader_cli_roles(&self, db: &mut DbInner, reason: &DbError) {
        let mut revoked = HashSet::new();
        db.ephemeral_roles.retain(|name, (_, origin)| {
            if *origin == RoleOrigin::CliManaged {
                revoked.insert(name.clone());
                false
            } else {
                true
            }
        });
        if let Ok(configured) = self.cli_reconciled_roles.lock()
            && let Some(roles) = configured.as_ref()
        {
            revoked.extend(roles.iter().map(|role| role.role_name.to_ascii_lowercase()));
        }
        db.ephemeral_revoked_roles.extend(revoked.iter().cloned());
        db.config.auth_required = true;
        self.rebuild_auth_cache_locked(db);
        eprintln!(
            "[SECURITY WARNING] reader CLI role overlay revoked during manifest refresh: {reason}"
        );
    }

    /// Validate the full CLI mapping before updating any role. Grant defaults
    /// apply on first creation only. Readers publish an in-memory overlay.
    pub fn sync_cli_api_key_roles(&self, api_keys: &[(Option<String>, String)]) -> Result<()> {
        let configured = configured_roles(api_keys)?;
        if !self.read_only {
            self.ensure_writable()?;
        }
        let mut db = self
            .inner
            .write()
            .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
        let plan = Plan::build(&configured, &db, &db.eval_lsm, self.read_only)?;
        let latch = self.storage_root.join("cli_auth_latched");
        if self.read_only {
            let mut active = self
                .cli_reconciled_roles
                .lock()
                .map_err(|e| DbError::LockPoisoned(e.to_string()))?;
            let has_configured = !configured.is_empty();
            plan.install_reader(&mut db, latch.exists(), has_configured);
            *active = Some(configured);
            self.rebuild_auth_cache_locked(&db);
            return Ok(());
        }

        let actor = current_audit_actor();
        let changed = plan.batch.changed();
        if changed {
            self.require_audit_intent(Some(&actor), "rbac.cli_reconcile")?;
        }
        let require = !configured.is_empty() || !plan.batch.drops.is_empty() || latch.exists();
        if require && !latch.exists() {
            persist_cli_auth_latch(&latch)?;
        }
        if changed {
            let payload = plan.batch.encode();
            db.eval_lsm.prepare_cli_roles(payload.len())?;
            db.wal.append(WalRecordType::CliRoleBatch, &payload)?;
            plan.batch.install(&mut db.eval_lsm);
            db.data_generation.fetch_add(1, Ordering::Relaxed);
        }
        db.config.auth_required |= require;
        self.rebuild_auth_cache_locked(&db);
        drop(db);

        for warning in plan.warnings {
            eprintln!("[SECURITY WARNING] {warning}");
        }
        for detail in plan.admin_changes {
            eprintln!("[SECURITY WARNING] CLI role reconciliation changed {detail}");
            self.audit_logger.log_event(
                "system",
                "system",
                "*",
                "rbac.cli_privileges_changed",
                detail,
                "success",
            )?;
        }
        if changed {
            self.sync_stateless_rbac_state()?;
            for detail in plan
                .batch
                .drops
                .iter()
                .map(|name| format!("drop_role:{name}"))
                .chain(
                    plan.batch
                        .puts
                        .iter()
                        .map(|role| format!("create_role:{}", role.role_name)),
                )
            {
                let _ = self.audit_logger.log_event(
                    &actor,
                    &actor,
                    "*",
                    "rbac.change",
                    detail,
                    "success",
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reader_cli_overlay_conflict_revokes_keys_without_blocking_catalog() {
        let dir = std::env::temp_dir().join(format!(
            "tdb-tra342-reader-conflict-{}",
            crate::model::ids::SpanId::new_random().to_hex()
        ));
        let db = TrajectDb::open(DbConfig::new(&dir).with_read_only(true)).unwrap();
        db.sync_cli_api_key_roles(&[
            (Some("admin".into()), "K1".into()),
            (Some("dashboard".into()), "K9".into()),
        ])
        .unwrap();
        assert_eq!(
            db.resolve_api_key_role(Some("K9")).as_deref(),
            Some("dashboard")
        );
        {
            let mut inner = db.inner.write().unwrap();
            db.revoke_reader_cli_roles(
                &mut inner,
                &DbError::InvalidArgument("CLI role conflicts with SQL-managed role".into()),
            );
        }
        assert_eq!(db.resolve_api_key_role(Some("K1")), None);
        assert_eq!(db.resolve_api_key_role(Some("K9")), None);
        let _ = std::fs::remove_dir_all(dir);
    }
}
