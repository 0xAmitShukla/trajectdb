//! TRA-210: coordinator single-shard metadata classification must use the parsed AST,
//! not raw text patterns like `" FROM "`, so multiline/tabbed `FROM` queries fan out to all shards
//! and tableless queries with `" FROM "` in literals still run on one shard.

use super::cluster_http_common::*;

use std::process::{Command, Stdio};
use std::time::Duration;
use trajectdb::cluster::coordinator::{
    validate_coordinator_multi_shard_sql, CoordinatorQueryPlanKind,
};

fn spawn_quickstart(dir: &std::path::Path, name: &str) -> (ChildGuard, String) {
    let addr = format!("127.0.0.1:{}", free_port());
    let pg_addr = format!("127.0.0.1:{}", free_port());
    let child = Command::new(env!("CARGO_BIN_EXE_trajectdb"))
        .args([
            "quickstart",
            "--data",
            dir.join(name).to_str().unwrap(),
            "--bind",
            &addr,
            "--pg-bind",
            &pg_addr,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn quickstart");
    wait_ready(&addr, Duration::from_secs(30));
    (ChildGuard(child), addr)
}

#[test]
fn tra210_validator_classifies_from_ast_not_text() {
    let kind = validate_coordinator_multi_shard_sql("SELECT name FROM\nspans")
        .expect("valid SQL should parse");
    assert_ne!(
        kind,
        CoordinatorQueryPlanKind::SingleShardMetadata,
        "multiline FROM must not be classified as SingleShardMetadata"
    );

    let tab_kind = validate_coordinator_multi_shard_sql("SELECT name FROM\tspans")
        .expect("valid SQL should parse");
    assert_ne!(tab_kind, CoordinatorQueryPlanKind::SingleShardMetadata);

    let lit_kind = validate_coordinator_multi_shard_sql("SELECT 'a FROM b'")
        .expect("valid SQL should parse");
    assert_eq!(lit_kind, CoordinatorQueryPlanKind::SingleShardMetadata);
}

#[test]
fn tra210_tableless_subqueries_and_show_variants_route_from_ast() {
    // A tableless (or system-table) SELECT whose subquery reads a sharded table must never be
    // answered by shard 0 alone, and it cannot be merged across shards either: refuse it.
    for sql in [
        "SELECT (SELECT count() FROM spans)",
        "SELECT 1 WHERE EXISTS (SELECT 1 FROM spans)",
        "SELECT 1 WHERE 1 IN (SELECT 1 FROM spans)",
        "SELECT name FROM system.tables WHERE name IN (SELECT name FROM spans)",
    ] {
        let kind = validate_coordinator_multi_shard_sql(sql);
        assert!(
            !matches!(kind, Ok(CoordinatorQueryPlanKind::SingleShardMetadata)),
            "`{sql}` reads a sharded table and must not be single-shard metadata, got {kind:?}"
        );
        let err = kind.expect_err("a tableless SELECT over a sharded subquery must be refused");
        assert!(
            !err.starts_with("SQL parse error"),
            "`{sql}` must be refused by the planner, not the parser: {err}"
        );
    }

    // Purely tableless subqueries stay on one shard and return one row, not one row per shard.
    for sql in ["SELECT (SELECT 1)", "SELECT 1 WHERE EXISTS (SELECT 1)", "SELECT 1"] {
        assert_eq!(
            validate_coordinator_multi_shard_sql(sql),
            Ok(CoordinatorQueryPlanKind::SingleShardMetadata),
            "`{sql}` reads no table and must stay single-shard"
        );
    }

    // Parsed SHOW variants over replicated catalog/config or per-node state go to one shard,
    // as they did before classification moved to the AST.
    for sql in [
        "SHOW TABLES",
        "SHOW ROLLUP VIEWS",
        "SHOW GEO RESIDENCY POLICIES",
        "SHOW STREAM SOURCES",
        "SHOW CDC SINKS",
        "SHOW CONTINUOUS ALERTS",
        "SHOW ALERT HISTORY",
        "SHOW ENCRYPTION KEYS",
        "SHOW ENCRYPTION STATUS",
        "SHOW PROCESSES",
        "SHOW QUERIES",
        "SHOW REPLICATION STATUS",
        "SHOW ATTESTATION PUBLIC KEY",
    ] {
        assert_eq!(
            validate_coordinator_multi_shard_sql(sql),
            Ok(CoordinatorQueryPlanKind::SingleShardMetadata),
            "`{sql}` must be answered by a single shard"
        );
    }

    // SHOW TREE is routed to the shard that owns the trace, never to an arbitrary shard 0.
    let tid = "0123456789abcdef0123456789abcdef";
    assert_eq!(
        validate_coordinator_multi_shard_sql(&format!("SHOW TREE '{tid}'")),
        Ok(CoordinatorQueryPlanKind::SingleShardPinned {
            shard_key: tid.to_string()
        })
    );

    // SHOWs that aggregate sharded data cannot be answered by one shard: refused, not truncated.
    for sql in [
        "SHOW LINEAGE",
        "SHOW TIMELINE '0123456789abcdef0123456789abcdef'",
        "SHOW TRAINING STREAM STATS",
    ] {
        let kind = validate_coordinator_multi_shard_sql(sql);
        assert!(kind.is_err(), "`{sql}` must be refused on a multi-shard coordinator, got {kind:?}");
    }
}

#[test]
fn tra210_multiline_from_scatters_to_all_shards_and_cli_file_works() {
    let dir = make_temp_dir("tra210");
    let (_q0, a0) = spawn_quickstart(&dir, "q0");
    let (_q1, a1) = spawn_quickstart(&dir, "q1");
    let (_c, coord) = spawn_coordinator(&[a0, a1], &[]);

    for sql in [
        "SELECT name FROM\nspans",
        "SELECT name FROM\tspans",
        "SELECT name FROM\r\nspans",
        "SELECT name FROM spans",
    ] {
        let body = format!(
            r#"{{"query":{}}}"#,
            trajectdb::codec::json::JsonValue::String(sql.into()).to_canonical_string()
        );
        let (st, resp) = http_request(&coord, "POST", "/api/v1/query", &body);
        assert_eq!(st, 200, "query `{sql:?}` failed: {resp}");
        let rows = query_rows(&resp);
        assert_eq!(rows.len(), 48, "expected 48 rows for `{sql:?}`, got {}", rows.len());
        assert_eq!(
            json_field_u64(&resp, "shards_queried"),
            Some(2),
            "expected shards_queried=2 for `{sql:?}`: {resp}"
        );
    }

    // Aggregate over multiline FROM
    let (st, resp) = http_request(
        &coord,
        "POST",
        "/api/v1/query",
        r#"{"query":"SELECT count() AS c FROM\nspans"}"#,
    );
    assert_eq!(st, 200, "count failed: {resp}");
    assert_eq!(query_rows(&resp), vec![vec!["48".to_string()]]);

    // CLI `-f report.sql` with two-line query
    let sql_file = dir.join("report.sql");
    std::fs::write(&sql_file, "SELECT name FROM\nspans;\n").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_trajectdb"))
        .args([
            "query",
            "--url",
            &format!("http://{coord}"),
            "--format",
            "json",
            "-f",
            sql_file.to_str().unwrap(),
        ])
        .output()
        .expect("run trajectdb query -f");
    assert!(
        out.status.success(),
        "cli query -f failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(
        json_field_u64(&stdout, "row_count"),
        Some(48),
        "cli query -f row_count mismatch: {stdout}"
    );

    // Positive controls: tableless & SHOW TABLES go to 1 shard
    for (sql, expect_rows) in [("SELECT 1", 1usize), ("SELECT 'a FROM b'", 1usize)] {
        let body = format!(
            r#"{{"query":{}}}"#,
            trajectdb::codec::json::JsonValue::String(sql.into()).to_canonical_string()
        );
        let (st, resp) = http_request(&coord, "POST", "/api/v1/query", &body);
        assert_eq!(st, 200, "{sql}: {resp}");
        assert_eq!(query_rows(&resp).len(), expect_rows);
        assert_eq!(json_field_u64(&resp, "shards_queried"), Some(1), "{sql}: {resp}");
    }
    let (st, resp) = http_request(&coord, "POST", "/api/v1/query", r#"{"query":"SHOW TABLES"}"#);
    assert_eq!(st, 200, "SHOW TABLES: {resp}");
    assert_eq!(json_field_u64(&resp, "shards_queried"), Some(1));

    let _ = std::fs::remove_dir_all(&dir);
}
