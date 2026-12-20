//! Superuser span writes with an explicit last-write-wins scope (`lww_scope`): the scope is
//! parsed and stamped exactly as a role with one span policy per pair would stamp its writes, and
//! a scoped superuser tombstone replaces or deletes only rows that such a role could.
use super::*;

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("lww_scope_{}", SpanId::new_random().to_hex())))
    }

    fn open(&self) -> TrajectDb {
        TrajectDb::open(DbConfig::new(&self.0)).unwrap()
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Roles `ta` and `tb`, each allowed to write spans of one `user_id`.
fn create_user_roles(db: &TrajectDb) {
    for (role, user) in [("ta", "A"), ("tb", "B")] {
        db.query(&format!("CREATE ROLE {role}")).unwrap();
        db.query(&format!("GRANT WRITE ON spans TO {role}")).unwrap();
        db.query(&format!(
            "CREATE POLICY {role}_pol ON spans FOR {role} USING (user_id = '{user}')"
        ))
        .unwrap();
    }
}

fn span(tid: TraceId, sid: SpanId, name: &str, user_id: &str, version: i64, deleted: bool) -> Span {
    let mut sp = Span {
        trace_id: tid,
        span_id: sid,
        name: name.into(),
        user_id: user_id.into(),
        start_ns: 1_760_000_000_000_000_000,
        end_ns: 1_760_000_000_000_000_500,
        ..Span::default()
    };
    sp.attributes.insert("_version".into(), JsonValue::Int(version));
    if deleted {
        sp.attributes.insert("is_deleted".into(), JsonValue::Bool(true));
    }
    sp
}

fn live_count(db: &TrajectDb, name: &str) -> JsonValue {
    db.query(&format!("SELECT count() FROM spans WHERE name = '{name}'"))
        .unwrap()
        .rows[0][0]
        .clone()
}

#[test]
fn parse_lww_scope_sorts_lowercases_and_refuses_malformed_scopes() {
    let policies = parse_lww_scope(" User_Id = A ; org_id=O ").unwrap();
    let pairs: Vec<(&str, &str)> = policies
        .iter()
        .map(|p| (p.filter_column.as_str(), p.filter_value.as_str()))
        .collect();
    assert_eq!(pairs, vec![("org_id", "O"), ("user_id", "A")]);
    let refs: Vec<&RlsPolicy> = policies.iter().collect();
    assert_eq!(canonical_rls_scope_key(&refs), "org_id=O;user_id=A");

    let too_long = format!("user_id={}", "a".repeat(MAX_LWW_SCOPE_BYTES));
    for bad in [
        "",
        ";",
        "user_id",
        "=A",
        "user_id=",
        "user_id=a=b",
        "user id=A",
        "user_id=A;",
        "user_id=A;USER_ID=B",
        "__trajectdb_rls_scope=x",
        too_long.as_str(),
    ] {
        assert!(
            matches!(parse_lww_scope(bad), Err(DbError::InvalidArgument(_))),
            "lww_scope {bad:?} must be refused"
        );
    }
}

#[test]
fn lww_scope_stamp_equals_a_role_stamp_and_refuses_conflicting_rows_unchanged() {
    let dir = Directory::new();
    let db = dir.open();
    create_user_roles(&db);
    let tid = TraceId::new_random();

    let mut by_role = vec![span(tid, SpanId::new_random(), "r", "", 1, false)];
    db.validate_span_write_scope(&mut by_role, Some("ta")).unwrap();

    let mut by_scope = vec![span(tid, SpanId::new_random(), "s", "", 1, false)];
    // A client-supplied stamp is never kept.
    by_scope[0].attributes.insert(
        crate::model::ids::ATTR_RLS_TENANT_SCOPE.into(),
        JsonValue::String("user_id=Z".into()),
    );
    let policies = parse_lww_scope("user_id=A").unwrap();
    stamp_span_lww_scope(&mut by_scope, &policies).unwrap();
    assert_eq!(by_scope[0].user_id, "A", "an empty scope column is filled");
    assert_eq!(by_scope[0].rls_tenant_scope(), Some("user_id=A"));
    assert_eq!(by_scope[0].rls_tenant_scope(), by_role[0].rls_tenant_scope());
    assert_eq!(by_scope[0].lww_key().tenant_scope, by_role[0].lww_key().tenant_scope);

    let mut conflicting = vec![
        span(tid, SpanId::new_random(), "empty", "", 1, false),
        span(tid, SpanId::new_random(), "other", "B", 1, false),
    ];
    assert!(matches!(
        stamp_span_lww_scope(&mut conflicting, &policies),
        Err(DbError::InvalidArgument(_))
    ));
    assert!(conflicting[0].user_id.is_empty(), "no span changes when one is refused");
    assert_eq!(conflicting[0].rls_tenant_scope(), None);
}

/// A superuser tombstone without a scope cannot reach a stamped row, because its key has no
/// stamp. With `lww_scope=user_id=A` it deletes A's row and leaves B's row with the same IDs.
#[test]
fn superuser_lww_scope_tombstone_deletes_only_the_matching_stamped_row() {
    let dir = Directory::new();
    let db = dir.open();
    create_user_roles(&db);
    let tid = TraceId::new_random();
    let sid = SpanId::new_random();

    db.ingest_spans_lww_as_role(vec![span(tid, sid, "a_row", "A", 1, false)], Some("ta"))
        .unwrap();
    db.ingest_spans_lww_as_role(vec![span(tid, sid, "b_row", "B", 1, false)], Some("tb"))
        .unwrap();
    assert_eq!(live_count(&db, "a_row"), JsonValue::Int(1));
    assert_eq!(live_count(&db, "b_row"), JsonValue::Int(1));

    db.ingest_spans_lww(vec![span(tid, sid, "tombstone", "", 2, true)])
        .unwrap();
    assert_eq!(
        live_count(&db, "a_row"),
        JsonValue::Int(1),
        "an unscoped superuser tombstone does not match a stamped row"
    );
    assert_eq!(live_count(&db, "b_row"), JsonValue::Int(1));

    db.ingest_spans_lww_in_scope(vec![span(tid, sid, "tombstone", "", 3, true)], "user_id=A")
        .unwrap();
    assert_eq!(live_count(&db, "a_row"), JsonValue::Int(0), "A's row is deleted");
    assert_eq!(live_count(&db, "b_row"), JsonValue::Int(1), "B's row is untouched");

    db.flush().unwrap();
    assert_eq!(live_count(&db, "a_row"), JsonValue::Int(0));
    assert_eq!(live_count(&db, "b_row"), JsonValue::Int(1));
}

/// An unstamped stored row whose columns satisfy the scope is matched under it, as for a role
/// with the same policies. An unstamped row of another user is not.
#[test]
fn superuser_lww_scope_replaces_a_satisfying_unstamped_row_only() {
    let dir = Directory::new();
    let db = dir.open();
    let tid = TraceId::new_random();
    let a_sid = SpanId::new_random();
    let b_sid = SpanId::new_random();

    db.ingest_spans_lww(vec![
        span(tid, a_sid, "legacy_a", "A", 1, false),
        span(tid, b_sid, "legacy_b", "B", 1, false),
    ])
    .unwrap();
    assert_eq!(live_count(&db, "legacy_a"), JsonValue::Int(1));

    db.ingest_spans_lww_in_scope(
        vec![
            span(tid, a_sid, "stamped_a", "", 2, false),
            span(tid, b_sid, "tombstone", "", 2, true),
        ],
        "user_id=A",
    )
    .unwrap();
    assert_eq!(live_count(&db, "legacy_a"), JsonValue::Int(0), "A's unstamped row is replaced");
    assert_eq!(live_count(&db, "stamped_a"), JsonValue::Int(1));
    assert_eq!(
        live_count(&db, "legacy_b"),
        JsonValue::Int(1),
        "a row of another user is never matched under the scope"
    );
}

/// Plain appends with a scope are stamped too, so a later write by the scope's role matches them.
#[test]
fn superuser_lww_scope_append_is_stamped() {
    let dir = Directory::new();
    let db = dir.open();
    create_user_roles(&db);
    let tid = TraceId::new_random();
    let sid = SpanId::new_random();
    db.ingest_spans_in_lww_scope(vec![span(tid, sid, "appended", "", 1, false)], "user_id=A")
        .unwrap();
    db.ingest_spans_lww_as_role(vec![span(tid, sid, "tombstone", "", 2, true)], Some("ta"))
        .unwrap();
    assert_eq!(live_count(&db, "appended"), JsonValue::Int(0));
}

/// Scoped versioned writes are queued for WAN peers before they return, as
/// [`TrajectDb::ingest_spans_lww`] writes are: nothing is left in the staging queue.
#[test]
fn superuser_lww_scope_writes_are_queued_for_wan_peers_before_returning() {
    use crate::cluster::geo_replication::{
        GeoResidencyPolicy, GeoResidencyRegistry, RegionId, WanAuthConfig, WanReplicationMesh,
        WanStreamConfig,
    };
    let dir = Directory::new();
    let db = Arc::new(dir.open());
    let us = RegionId::new("us-east-1").unwrap();
    let eu = RegionId::new("eu-west-1").unwrap();
    let registry = Arc::new(GeoResidencyRegistry::new());
    registry
        .upsert_policy(
            GeoResidencyPolicy::active_active("lww-scope-tenant", us.clone(), vec![eu.clone()])
                .unwrap(),
        )
        .unwrap();
    let mesh = Arc::new(
        WanReplicationMesh::start(
            "127.0.0.1:0",
            Arc::clone(&db),
            registry,
            WanStreamConfig::new(us),
            WanAuthConfig::default(),
        )
        .unwrap(),
    );
    // Never contacted: the test only inspects what is queued.
    mesh.add_peer(eu, "127.0.0.1:9", WanAuthConfig::default())
        .unwrap();
    db.attach_wan_mesh(Arc::clone(&mesh)).unwrap();
    // Records ever appended to the outbound log (sequences start at 1).
    let queued = || mesh.stream().outbound_log_stats().unwrap().1 - 1;
    let tenant_span = |name: &str, version: i64, deleted: bool| {
        let (tid, sid) = (TraceId::new_random(), SpanId::new_random());
        let mut sp = span(tid, sid, name, "", version, deleted);
        let tenant = JsonValue::String("lww-scope-tenant".into());
        sp.attributes.insert("tenant_id".into(), tenant);
        sp
    };

    let live = tenant_span("scoped_live", 1, false);
    db.ingest_spans_lww_in_scope(vec![live.clone()], "user_id=A")
        .unwrap();
    assert_eq!(queued(), 1, "a scoped live write must be queued before it returns");
    let mut tomb = live;
    tomb.attributes.insert("_version".into(), JsonValue::Int(2));
    tomb.attributes.insert("is_deleted".into(), JsonValue::Bool(true));
    db.ingest_spans_lww_in_scope(vec![tomb], "user_id=A")
        .unwrap();
    assert_eq!(queued(), 2, "a scoped tombstone must be queued before it returns");
    let dedup = vec![tenant_span("scoped_dedup", 1, false)];
    db.ingest_spans_dedup_in_lww_scope(dedup, "user_id=A")
        .unwrap();
    assert_eq!(queued(), 3, "a scoped dedup write must be queued before it returns");
    assert_eq!(
        mesh.stream().flush_staged_local_spans().unwrap(),
        0,
        "no committed change is left in the staging queue"
    );

    drop(mesh);
    drop(db);
}
