//! Regression tests ensuring `WHERE TRAJECTORY` evaluates only over spans visible
//! under the caller's active RLS policies across both `spans` and `traces` queries,
//! in the memtable, after flush, and with mixed flushed/memtable storage.

use std::path::PathBuf;
use trajectdb::codec::json::JsonValue;
use trajectdb::{DbConfig, Span, SpanId, SpanKind, SpanStatus, TraceId, TrajectDb};

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "tdb_traj_rls_{tag}_{}_{}",
            std::process::id(),
            SpanId::new_random().to_hex()
        ));
        let _ = std::fs::create_dir_all(&dir);
        Self(dir)
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[allow(clippy::too_many_arguments)]
fn make_span(
    trace_id: TraceId,
    span_byte: u8,
    step_index: u32,
    start_ns: u64,
    kind: SpanKind,
    name: &str,
    tool_name: &str,
    status: SpanStatus,
    project_id: &str,
    tenant_id: &str,
) -> Span {
    let mut sp = Span {
        trace_id,
        span_id: SpanId([span_byte; 8]),
        step_index,
        start_ns,
        end_ns: start_ns + 1_000_000,
        kind,
        name: name.into(),
        tool_name: tool_name.into(),
        status,
        ..Default::default()
    };
    sp.attributes
        .insert("project_id".into(), JsonValue::String(project_id.into()));
    sp.attributes
        .insert("tenant_id".into(), JsonValue::String(tenant_id.into()));
    sp
}

fn row_count(db: &TrajectDb, sql: &str, role: Option<&str>) -> usize {
    db.query_as_role(sql, role)
        .unwrap_or_else(|e| panic!("query failed (role={role:?}): {sql}: {e}"))
        .rows
        .len()
}

fn assert_trajectory_rls_visibility(db: &TrajectDb, stage: &str) {
    for role in ["ta", "tt"] {
        assert_eq!(
            row_count(
                db,
                "SELECT span_id FROM spans WHERE TRAJECTORY 'TOOL(payroll)'",
                Some(role),
            ),
            0,
            "{stage} role={role}: spans TOOL(payroll) must not match hidden span"
        );
        assert_eq!(
            row_count(
                db,
                "SELECT trace_id FROM traces WHERE TRAJECTORY 'TOOL(payroll)'",
                Some(role),
            ),
            0,
            "{stage} role={role}: traces TOOL(payroll) must not match hidden span"
        );
        assert_eq!(
            row_count(
                db,
                "SELECT span_id FROM spans WHERE TRAJECTORY 'TOOL(ERROR)'",
                Some(role),
            ),
            0,
            "{stage} role={role}: spans TOOL(ERROR) must not match hidden span"
        );
        assert_eq!(
            row_count(
                db,
                "SELECT trace_id FROM traces WHERE TRAJECTORY 'TOOL(ERROR)'",
                Some(role),
            ),
            0,
            "{stage} role={role}: traces TOOL(ERROR) must not match hidden span"
        );
        assert_eq!(
            row_count(
                db,
                "SELECT span_id FROM spans WHERE TRAJECTORY 'LLM -> LLM'",
                Some(role),
            ),
            2,
            "{stage} role={role}: spans LLM -> LLM must match visible adjacent LLMs"
        );
        assert_eq!(
            row_count(
                db,
                "SELECT trace_id FROM traces WHERE TRAJECTORY 'LLM -> LLM'",
                Some(role),
            ),
            1,
            "{stage} role={role}: traces LLM -> LLM must match visible adjacent LLMs"
        );
        assert_eq!(
            row_count(
                db,
                "SELECT s.span_id FROM spans s WHERE s.TRAJECTORY 'TOOL(payroll)'",
                Some(role),
            ),
            0,
            "{stage} role={role}: aliased spans TOOL(payroll) must not match hidden span"
        );
        assert_eq!(
            row_count(
                db,
                "SELECT s.span_id FROM spans s WHERE s.TRAJECTORY 'LLM -> LLM'",
                Some(role),
            ),
            2,
            "{stage} role={role}: aliased spans LLM -> LLM must match visible adjacent LLMs"
        );
        assert_eq!(
            row_count(
                db,
                "SELECT span_id FROM spans WHERE NOT TRAJECTORY 'TOOL(payroll)'",
                Some(role),
            ),
            2,
            "{stage} role={role}: spans NOT TOOL(payroll) must return visible spans"
        );
        assert_eq!(
            row_count(
                db,
                "SELECT trace_id FROM traces WHERE NOT TRAJECTORY 'TOOL(payroll)'",
                Some(role),
            ),
            1,
            "{stage} role={role}: traces NOT TOOL(payroll) must return trace"
        );
    }

    // Admin sees all 3 spans in their true order: LLM -> TOOL(payroll-export, ERROR) -> LLM.
    assert_eq!(
        row_count(
            db,
            "SELECT span_id FROM spans WHERE TRAJECTORY 'TOOL(payroll)'",
            None,
        ),
        3,
        "{stage} admin: spans TOOL(payroll) must see all 3 spans"
    );
    assert_eq!(
        row_count(
            db,
            "SELECT trace_id FROM traces WHERE TRAJECTORY 'TOOL(payroll)'",
            None,
        ),
        1,
        "{stage} admin: traces TOOL(payroll) must match shared trace"
    );
    assert_eq!(
        row_count(
            db,
            "SELECT span_id FROM spans WHERE TRAJECTORY 'TOOL(ERROR)'",
            None,
        ),
        3,
        "{stage} admin: spans TOOL(ERROR) must see all 3 spans"
    );
    assert_eq!(
        row_count(
            db,
            "SELECT trace_id FROM traces WHERE TRAJECTORY 'TOOL(ERROR)'",
            None,
        ),
        1,
        "{stage} admin: traces TOOL(ERROR) must match shared trace"
    );
    assert_eq!(
        row_count(
            db,
            "SELECT span_id FROM spans WHERE TRAJECTORY 'LLM -> LLM'",
            None,
        ),
        0,
        "{stage} admin: spans LLM -> LLM must not match across visible TOOL span"
    );
    assert_eq!(
        row_count(
            db,
            "SELECT trace_id FROM traces WHERE TRAJECTORY 'LLM -> LLM'",
            None,
        ),
        0,
        "{stage} admin: traces LLM -> LLM must not match across visible TOOL span"
    );
}

fn setup_roles_and_policies(db: &TrajectDb) {
    db.query("CREATE ROLE ta").unwrap();
    db.query("CREATE ROLE tt").unwrap();
    for role in ["ta", "tt"] {
        db.query(&format!("GRANT SELECT ON spans TO {role}"))
            .unwrap();
        db.query(&format!("GRANT SELECT ON traces TO {role}"))
            .unwrap();
    }
    db.query("CREATE POLICY ta_p ON spans FOR ta USING (project_id = 'A')")
        .unwrap();
    db.query("CREATE POLICY tt_p ON spans FOR tt USING (tenant_id = 'A')")
        .unwrap();
}

#[test]
fn trajectory_predicate_respects_rls_in_memtable_and_after_flush() {
    let dir = TempDirGuard::new("mem_and_flush");
    let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
    setup_roles_and_policies(&db);

    let tid = TraceId([0x42; 16]);
    let base_ns = 1_700_000_000_000_000_000u64;
    db.ingest_spans(vec![
        make_span(
            tid,
            1,
            0,
            base_ns,
            SpanKind::Llm,
            "plan",
            "",
            SpanStatus::Ok,
            "A",
            "A",
        ),
        make_span(
            tid,
            2,
            1,
            base_ns + 10_000_000,
            SpanKind::Tool,
            "payroll-export",
            "payroll-export",
            SpanStatus::Error,
            "B",
            "B",
        ),
        make_span(
            tid,
            3,
            2,
            base_ns + 20_000_000,
            SpanKind::Llm,
            "summarize",
            "",
            SpanStatus::Ok,
            "A",
            "A",
        ),
    ])
    .unwrap();

    assert_trajectory_rls_visibility(&db, "memtable");

    db.flush().unwrap();
    assert_trajectory_rls_visibility(&db, "post_flush");
}

#[test]
fn trajectory_predicate_respects_rls_across_flushed_and_memtable_spans() {
    let dir = TempDirGuard::new("mixed_seg_mem");
    let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
    setup_roles_and_policies(&db);

    let tid = TraceId([0x77; 16]);
    let base_ns = 1_700_000_000_000_000_000u64;
    db.ingest_span(make_span(
        tid,
        2,
        1,
        base_ns + 10_000_000,
        SpanKind::Tool,
        "payroll-export",
        "payroll-export",
        SpanStatus::Error,
        "B",
        "B",
    ))
    .unwrap();
    db.flush().unwrap();

    db.ingest_spans(vec![
        make_span(
            tid,
            1,
            0,
            base_ns,
            SpanKind::Llm,
            "plan",
            "",
            SpanStatus::Ok,
            "A",
            "A",
        ),
        make_span(
            tid,
            3,
            2,
            base_ns + 20_000_000,
            SpanKind::Llm,
            "summarize",
            "",
            SpanStatus::Ok,
            "A",
            "A",
        ),
    ])
    .unwrap();

    assert_trajectory_rls_visibility(&db, "mixed_flushed_and_memtable");

    db.flush().unwrap();
    assert_trajectory_rls_visibility(&db, "two_flushed_segments");
}
