//! TRA-66 Regression Tests: Live shard rebalance across shipped topologies using the `trajectdb`
//! binary:
//! 1. External Raft StatefulSet (`--raft-endpoints`, default Helm topology): rebalance reaches
//!    `committed`, sibling coordinators converge, and both survive restart with exact `COUNT(*)`.
//! 2. Single coordinator with `--shards`: after `committed` and restart with identical flags,
//!    topology still lists shard 3 and `COUNT(*)` equals `N`.
//! 3. Two coordinators without Raft (`TRAJECTDB_COORDINATOR_REPLICAS=2`): rebalance is refused
//!    with HTTP 400 and zero source pruning.
//! 4. `--multi-raft-shards` with a Raft control plane (`--raft-endpoints`): rebalance is refused
//!    with HTTP 400 before the new shard is registered.
//! 5. Standalone `--multi-raft-shards` with `--state-dir`: after `committed` and a restart with
//!    identical flags, the new shard keeps its Multi-Raft replicas and accepts writes.
//! 6. `TRAJECTDB_REBALANCE_REQUIRE_STATE_DIR` (set by the Helm chart without Raft): rebalance is
//!    refused while the journal would land in the temp-dir fallback, and allowed with
//!    `--state-dir`, whose journal keeps shard 3 and `COUNT(*)` across a restart.
//! 7. Standalone `--multi-raft-shards`: when the new shard's Multi-Raft replicas cannot be
//!    persisted, rebalance aborts before cutover (no new shard, no prune, also after a restart).
//! 8. External Raft with `prune_source: false`: the sources keep their copies, and both
//!    coordinators count every span once, before and after a restart.
//!
//! Uses only CLI flags present on the pre-fix baseline so it compiles and proves failure there
//! and passes after the TRA-66 fix.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use trajectdb::codec::json;

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").expect("bind free port");
    l.local_addr().unwrap().port()
}

fn make_temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_tra66_{}_{}_{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn http_request(addr: &str, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).expect("write");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("read");
    let status: u16 = resp
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body_out = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, body_out)
}

fn wait_ready(addr: &str, path: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(mut s) = TcpStream::connect(addr) {
            let _ = s.set_read_timeout(Some(Duration::from_millis(500)));
            let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
            if s.write_all(req.as_bytes()).is_ok() {
                let mut buf = String::new();
                if s.read_to_string(&mut buf).is_ok() && buf.contains(" 200 ") {
                    return;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for {addr}{path}");
}

fn query_span_count(addr: &str) -> u64 {
    let (st, body) = http_request(
        addr,
        "POST",
        "/api/v1/query",
        r#"{"sql":"SELECT count() AS c FROM spans"}"#,
    );
    assert_eq!(st, 200, "count query on {addr} failed: {body}");
    let v = json::parse(&body).unwrap_or_else(|e| panic!("invalid JSON ({e}): {body}"));
    v.get("rows")
        .and_then(|r| r.as_array())
        .and_then(|a| a.first())
        .and_then(|row| row.get("c").and_then(|c| c.as_u64()))
        .unwrap_or_else(|| panic!("missing count in {body}"))
}

fn topology_has_shard(addr: &str, shard_id: u64) -> bool {
    let (st, body) = http_request(addr, "GET", "/api/v1/cluster/topology", "");
    if st != 200 {
        return false;
    }
    let Ok(v) = json::parse(&body) else {
        return false;
    };
    v.get("shards")
        .and_then(|s| s.as_array())
        .is_some_and(|arr| {
            arr.iter()
                .any(|item| item.get("shard_id").and_then(|x| x.as_u64()) == Some(shard_id))
        })
}

fn ingest_n_spans(addr: &str, n: u64, prefix: &str) {
    let mut spans = String::from(r#"{"spans":["#);
    for i in 1..=n {
        if i > 1 {
            spans.push(',');
        }
        let tid = format!("{:032x}", i + 10_000);
        let sid = format!("{:016x}", i + 10_000);
        spans.push_str(&format!(
            r#"{{"trace_id":"{tid}","span_id":"{sid}","name":"{prefix}_{i}","kind":"llm"}}"#
        ));
    }
    spans.push_str("]}");
    let (st, body) = http_request(addr, "POST", "/api/v1/spans/batch", &spans);
    assert!(
        (200..300).contains(&st),
        "ingest {n} spans on {addr} failed (HTTP {st}): {body}"
    );
}

#[test]
fn test_tra66_1_external_raft_endpoints_rebalance_converges_and_survives_restart() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let dir = make_temp_dir("ext_raft");

    let raft_rpc_port = free_port();
    let raft_http_port = free_port();
    let raft_rpc_addr = format!("127.0.0.1:{raft_rpc_port}");
    let raft_http_addr = format!("127.0.0.1:{raft_http_port}");
    let _raft = ChildGuard(
        Command::new(bin)
            .args([
                "raft",
                "--id",
                "1",
                "--bind",
                &raft_rpc_addr,
                "--health-bind",
                &raft_http_addr,
                "--data",
                dir.join("raft1").to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn raft"),
    );
    wait_ready(&raft_http_addr, "/readyz", Duration::from_secs(15));

    let mut shard_guards = Vec::new();
    let mut shard_urls = Vec::new();
    for s in 0..4 {
        let port = free_port();
        let addr = format!("127.0.0.1:{port}");
        shard_guards.push(ChildGuard(
            Command::new(bin)
                .args([
                    "serve",
                    "--bind",
                    &addr,
                    "--data",
                    dir.join(format!("shard_{s}")).to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn shard"),
        ));
        wait_ready(&addr, "/health", Duration::from_secs(15));
        shard_urls.push(format!("http://{addr}"));
    }

    let initial_shards_arg = format!("{},{},{}", shard_urls[0], shard_urls[1], shard_urls[2]);
    let raft_ep_url = format!("http://{raft_http_addr}");
    let coord_a_addr = format!("127.0.0.1:{}", free_port());
    let coord_b_addr = format!("127.0.0.1:{}", free_port());

    let spawn_coord = |bind: &str| {
        let g = ChildGuard(
            Command::new(bin)
                .args([
                    "coordinator",
                    "--bind",
                    bind,
                    "--shards",
                    &initial_shards_arg,
                    "--raft-endpoints",
                    &raft_ep_url,
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn coordinator"),
        );
        wait_ready(bind, "/health", Duration::from_secs(15));
        g
    };

    let coord_a = spawn_coord(&coord_a_addr);
    let coord_b = spawn_coord(&coord_b_addr);

    ingest_n_spans(&coord_a_addr, 50, "tra66_ext");
    assert_eq!(query_span_count(&coord_a_addr), 50);
    assert_eq!(query_span_count(&coord_b_addr), 50);

    let rebal_body = format!(r#"{{"shard_id":3,"endpoints":["{}"]}}"#, shard_urls[3]);
    let (st, body) = http_request(
        &coord_a_addr,
        "POST",
        "/api/v1/cluster/rebalance",
        &rebal_body,
    );
    assert_eq!(
        st, 200,
        "TRA-66(1) violation: rebalance in --raft-endpoints mode failed with HTTP {st}: {body}"
    );
    assert!(
        body.to_ascii_lowercase().contains("\"committed\""),
        "expected committed rebalance response, got: {body}"
    );

    // Sibling coordinator B must converge via Raft `/topology` poll!
    let conv_deadline = Instant::now() + Duration::from_secs(8);
    while !topology_has_shard(&coord_b_addr, 3) {
        assert!(
            Instant::now() < conv_deadline,
            "coordinator B did not converge to include shard 3"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(query_span_count(&coord_a_addr), 50);
    assert_eq!(query_span_count(&coord_b_addr), 50);

    // Restart BOTH coordinators with identical flags (simulating `kubectl rollout restart`)!
    drop(coord_a);
    drop(coord_b);
    std::thread::sleep(Duration::from_millis(150));

    let _coord_a2 = spawn_coord(&coord_a_addr);
    let _coord_b2 = spawn_coord(&coord_b_addr);

    let restart_deadline = Instant::now() + Duration::from_secs(8);
    while !topology_has_shard(&coord_a_addr, 3) || !topology_has_shard(&coord_b_addr, 3) {
        assert!(
            Instant::now() < restart_deadline,
            "restarted coordinators did not restore shard 3 from Raft"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(query_span_count(&coord_a_addr), 50);
    assert_eq!(query_span_count(&coord_b_addr), 50);

    drop(_coord_a2);
    drop(_coord_b2);
    drop(shard_guards);
    drop(_raft);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_tra66_2_single_coordinator_shards_restart_preserves_ring_and_count() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let dir = make_temp_dir("single_coord");

    let mut shard_guards = Vec::new();
    let mut shard_urls = Vec::new();
    for s in 0..4 {
        let port = free_port();
        let addr = format!("127.0.0.1:{port}");
        shard_guards.push(ChildGuard(
            Command::new(bin)
                .args([
                    "serve",
                    "--bind",
                    &addr,
                    "--data",
                    dir.join(format!("shard_{s}")).to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn shard"),
        ));
        wait_ready(&addr, "/health", Duration::from_secs(15));
        shard_urls.push(format!("http://{addr}"));
    }

    let initial_shards_arg = format!("{},{},{}", shard_urls[0], shard_urls[1], shard_urls[2]);
    let coord_addr = format!("127.0.0.1:{}", free_port());

    let spawn_coord = || {
        let g = ChildGuard(
            Command::new(bin)
                .args([
                    "coordinator",
                    "--bind",
                    &coord_addr,
                    "--shards",
                    &initial_shards_arg,
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn coordinator"),
        );
        wait_ready(&coord_addr, "/health", Duration::from_secs(15));
        g
    };

    let coord = spawn_coord();
    ingest_n_spans(&coord_addr, 50, "tra66_single");
    assert_eq!(query_span_count(&coord_addr), 50);

    let rebal_body = format!(r#"{{"shard_id":3,"endpoints":["{}"]}}"#, shard_urls[3]);
    let (st, body) = http_request(&coord_addr, "POST", "/api/v1/cluster/rebalance", &rebal_body);
    assert_eq!(st, 200, "single-coordinator rebalance failed: {body}");
    assert!(topology_has_shard(&coord_addr, 3));
    assert_eq!(query_span_count(&coord_addr), 50);

    // Restart with the EXACT same flags (`--bind` + `--shards` of 3 shards)
    drop(coord);
    std::thread::sleep(Duration::from_millis(150));
    let _coord2 = spawn_coord();

    assert!(
        topology_has_shard(&coord_addr, 3),
        "TRA-66(2) violation: restarted single coordinator lost shard 3 from topology!"
    );
    let after_count = query_span_count(&coord_addr);
    assert_eq!(
        after_count, 50,
        "TRA-66(2) violation: restarted single coordinator lost spans after prune (got {after_count}, expected 50)!"
    );

    drop(_coord2);
    drop(shard_guards);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_tra66_3_two_coordinators_without_raft_refuses_rebalance_with_no_prune() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let dir = make_temp_dir("two_coords_no_raft");

    let mut shard_guards = Vec::new();
    let mut shard_urls = Vec::new();
    for s in 0..4 {
        let port = free_port();
        let addr = format!("127.0.0.1:{port}");
        shard_guards.push(ChildGuard(
            Command::new(bin)
                .args([
                    "serve",
                    "--bind",
                    &addr,
                    "--data",
                    dir.join(format!("shard_{s}")).to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn shard"),
        ));
        wait_ready(&addr, "/health", Duration::from_secs(15));
        shard_urls.push(format!("http://{addr}"));
    }

    let initial_shards_arg = format!("{},{},{}", shard_urls[0], shard_urls[1], shard_urls[2]);
    let coord_a_addr = format!("127.0.0.1:{}", free_port());
    let coord_b_addr = format!("127.0.0.1:{}", free_port());

    let _coord_a = ChildGuard(
        Command::new(bin)
            .env("TRAJECTDB_COORDINATOR_REPLICAS", "2")
            .args([
                "coordinator",
                "--bind",
                &coord_a_addr,
                "--shards",
                &initial_shards_arg,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn coord A"),
    );
    let _coord_b = ChildGuard(
        Command::new(bin)
            .env("TRAJECTDB_COORDINATOR_REPLICAS", "2")
            .args([
                "coordinator",
                "--bind",
                &coord_b_addr,
                "--shards",
                &initial_shards_arg,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn coord B"),
    );
    wait_ready(&coord_a_addr, "/health", Duration::from_secs(15));
    wait_ready(&coord_b_addr, "/health", Duration::from_secs(15));

    ingest_n_spans(&coord_a_addr, 30, "tra66_noraft");
    assert_eq!(query_span_count(&coord_a_addr), 30);
    assert_eq!(query_span_count(&coord_b_addr), 30);

    let rebal_body = format!(r#"{{"shard_id":3,"endpoints":["{}"]}}"#, shard_urls[3]);
    let (st, body) = http_request(
        &coord_a_addr,
        "POST",
        "/api/v1/cluster/rebalance",
        &rebal_body,
    );
    assert_eq!(
        st, 400,
        "TRA-66(3) violation: 2 coordinators without Raft must refuse rebalance with HTTP 400 (got {st}: {body})"
    );
    assert!(
        body.contains("coordinator_replicas") || body.contains("Raft"),
        "expected refusal reason mentioning coordinator_replicas/Raft, got: {body}"
    );
    // Zero pruning occurred: both coordinators still see all 30 spans!
    assert_eq!(query_span_count(&coord_a_addr), 30);
    assert_eq!(query_span_count(&coord_b_addr), 30);

    drop(_coord_b);
    drop(_coord_a);
    drop(shard_guards);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_tra66_4_raft_control_plane_with_multi_raft_shards_refuses_rebalance() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let dir = make_temp_dir("mr_raft_cp");

    let raft_rpc_addr = format!("127.0.0.1:{}", free_port());
    let raft_http_addr = format!("127.0.0.1:{}", free_port());
    let _raft = ChildGuard(
        Command::new(bin)
            .args([
                "raft",
                "--id",
                "1",
                "--bind",
                &raft_rpc_addr,
                "--health-bind",
                &raft_http_addr,
                "--data",
                dir.join("raft1").to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn raft"),
    );
    wait_ready(&raft_http_addr, "/readyz", Duration::from_secs(15));

    let tok = "tra66-mr-peer-tok";
    let s0_http = format!("127.0.0.1:{}", free_port());
    let s0_raft = format!("127.0.0.1:{}", free_port());
    let _s0 = ChildGuard(
        Command::new(bin)
            .args([
                "serve",
                "--data",
                dir.join("mr_s0").to_str().unwrap(),
                "--node-id",
                "mr_s0",
                "--bind",
                &s0_http,
                "--multi-raft-shard-id",
                "0",
                "--multi-raft-node-id",
                "1",
                "--multi-raft-bind",
                &s0_raft,
                "--multi-raft-peers",
                &format!("1={s0_raft}"),
                "--multi-raft-heartbeat-ms",
                "50",
                "--multi-raft-election-timeout-ms",
                "150",
                "--raft-peer-token",
                tok,
                "--workers",
                "4",
                "--drain-secs",
                "0",
                "--scrub-interval-secs",
                "0",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn multi-raft shard"),
    );
    wait_ready(&s0_http, "/health", Duration::from_secs(15));

    let coord_addr = format!("127.0.0.1:{}", free_port());
    let mr_spec = format!("0=1@http://{s0_http}|{s0_raft}");
    let raft_ep_url = format!("http://{raft_http_addr}");
    let _coord = ChildGuard(
        Command::new(bin)
            .args([
                "coordinator",
                "--bind",
                &coord_addr,
                "--multi-raft-shards",
                &mr_spec,
                "--raft-peer-token",
                tok,
                "--raft-endpoints",
                &raft_ep_url,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn coordinator"),
    );
    wait_ready(&coord_addr, "/health", Duration::from_secs(15));

    let s1_http = format!("127.0.0.1:{}", free_port());
    let s1_raft = format!("127.0.0.1:{}", free_port());
    let rebal_body = format!(
        r#"{{"shard_id":1,"endpoints":["http://{s1_http}"],"multi_raft_replicas":["2@http://{s1_http}|{s1_raft}"]}}"#
    );
    let (st, body) = http_request(&coord_addr, "POST", "/api/v1/cluster/rebalance", &rebal_body);
    assert_eq!(
        st, 400,
        "TRA-66(4) violation: --multi-raft-shards with --raft-endpoints must refuse rebalance with HTTP 400 (got {st}: {body})"
    );
    assert!(
        body.contains("--multi-raft-shards") && body.contains("is not supported"),
        "expected the Multi-Raft + Raft control plane refusal, got: {body}"
    );
    assert!(
        !topology_has_shard(&coord_addr, 1),
        "refused rebalance must not register shard 1"
    );

    drop(_coord);
    drop(_s0);
    drop(_raft);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_tra391_invalid_coordinator_replicas_fails_startup() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    for (label, flag, env_val, expected) in [
        ("flag abc", Some("abc"), None, "invalid --coordinator-replicas value 'abc'"),
        ("flag 0", Some("0"), None, "invalid --coordinator-replicas value '0'"),
        ("env abc", None, Some("abc"), "invalid --coordinator-replicas value 'abc'"),
    ] {
        let mut cmd = Command::new(bin);
        cmd.args([
            "coordinator",
            "--bind",
            &format!("127.0.0.1:{}", free_port()),
            "--shards",
            &format!("http://127.0.0.1:{}", free_port()),
        ]);
        if let Some(v) = flag {
            cmd.args(["--coordinator-replicas", v]);
            cmd.env_remove("TRAJECTDB_COORDINATOR_REPLICAS");
        }
        if let Some(v) = env_val {
            cmd.env("TRAJECTDB_COORDINATOR_REPLICAS", v);
        }
        let mut child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "{label}: coordinator kept running with invalid --coordinator-replicas: the startup check regressed"
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        let mut stderr = String::new();
        if let Some(mut pipe) = child.stderr.take() {
            let _ = pipe.read_to_string(&mut stderr);
        }
        assert!(!status.success(), "{label}: coordinator must exit non-zero");
        assert!(stderr.contains(expected), "{label}: stderr: {stderr}");
    }
}

/// TRA-66: the Helm chart runs a Raft-less coordinator with `/tmp` on an `emptyDir` and sets
/// `TRAJECTDB_REBALANCE_REQUIRE_STATE_DIR`. Without an explicit `--state-dir` the journal would
/// land in that temp dir and a pod replacement after the prune would restore the old ring, so
/// rebalance must be refused before anything moves. With an explicit `--state-dir` it proceeds.
#[test]
fn test_tra66_6_require_state_dir_env_refuses_temp_fallback_rebalance() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let dir = make_temp_dir("require_state_dir");

    let mut shard_guards = Vec::new();
    let mut shard_urls = Vec::new();
    for s in 0..4 {
        let port = free_port();
        let addr = format!("127.0.0.1:{port}");
        shard_guards.push(ChildGuard(
            Command::new(bin)
                .args([
                    "serve",
                    "--bind",
                    &addr,
                    "--data",
                    dir.join(format!("shard_{s}")).to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn shard"),
        ));
        wait_ready(&addr, "/health", Duration::from_secs(15));
        shard_urls.push(format!("http://{addr}"));
    }
    let initial_shards_arg = format!("{},{},{}", shard_urls[0], shard_urls[1], shard_urls[2]);
    let rebal_body = format!(r#"{{"shard_id":3,"endpoints":["{}"]}}"#, shard_urls[3]);

    // 1. Env set, no --state-dir: refused with 400 and nothing moves.
    let coord_addr = format!("127.0.0.1:{}", free_port());
    let coord = ChildGuard(
        Command::new(bin)
            .env("TRAJECTDB_REBALANCE_REQUIRE_STATE_DIR", "true")
            .env_remove("TRAJECTDB_STATE_DIR")
            .args([
                "coordinator",
                "--bind",
                &coord_addr,
                "--shards",
                &initial_shards_arg,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn coordinator"),
    );
    wait_ready(&coord_addr, "/health", Duration::from_secs(15));
    ingest_spans_range(&coord_addr, 1, 40, "tra66_require_state_dir");
    assert_eq!(query_span_count(&coord_addr), 40);

    let (st, body) = http_request(&coord_addr, "POST", "/api/v1/cluster/rebalance", &rebal_body);
    assert_eq!(
        st, 400,
        "TRA-66 violation: rebalance with only a temp-dir journal must be refused when TRAJECTDB_REBALANCE_REQUIRE_STATE_DIR is set (got {st}: {body})"
    );
    assert!(
        body.contains("--state-dir"),
        "refusal must name --state-dir, got: {body}"
    );
    assert!(
        !topology_has_shard(&coord_addr, 3),
        "refused rebalance must not add shard 3"
    );
    assert_eq!(query_span_count(&coord_addr), 40, "refused rebalance must not prune");
    drop(coord);
    std::thread::sleep(Duration::from_millis(150));

    // 2. Env set with an explicit --state-dir: rebalance proceeds.
    let coord2_addr = format!("127.0.0.1:{}", free_port());
    let state_dir = dir.join("coord_state");
    let _coord2 = ChildGuard(
        Command::new(bin)
            .env("TRAJECTDB_REBALANCE_REQUIRE_STATE_DIR", "true")
            .env_remove("TRAJECTDB_STATE_DIR")
            .args([
                "coordinator",
                "--bind",
                &coord2_addr,
                "--shards",
                &initial_shards_arg,
                "--state-dir",
                state_dir.to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn coordinator with --state-dir"),
    );
    wait_ready(&coord2_addr, "/health", Duration::from_secs(15));
    assert_eq!(query_span_count(&coord2_addr), 40);
    let (st2, body2) = http_request(&coord2_addr, "POST", "/api/v1/cluster/rebalance", &rebal_body);
    assert_eq!(st2, 200, "rebalance with an explicit --state-dir failed: {body2}");
    assert!(topology_has_shard(&coord2_addr, 3));
    assert_eq!(query_span_count(&coord2_addr), 40);

    // 3. Restart with the same flags: the journal in the explicit --state-dir (not the temp-dir
    //    fallback) restores the cut-over ring, so shard 3 and every span are still there.
    drop(_coord2);
    std::thread::sleep(Duration::from_millis(150));
    let _coord3 = ChildGuard(
        Command::new(bin)
            .env("TRAJECTDB_REBALANCE_REQUIRE_STATE_DIR", "true")
            .env_remove("TRAJECTDB_STATE_DIR")
            .args([
                "coordinator",
                "--bind",
                &coord2_addr,
                "--shards",
                &initial_shards_arg,
                "--state-dir",
                state_dir.to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("respawn coordinator with --state-dir"),
    );
    wait_ready(&coord2_addr, "/health", Duration::from_secs(15));
    assert!(
        topology_has_shard(&coord2_addr, 3),
        "TRA-66 violation: coordinator restarted with the same --state-dir lost shard 3"
    );
    assert_eq!(
        query_span_count(&coord2_addr),
        40,
        "TRA-66 violation: coordinator restarted with the same --state-dir lost spans"
    );

    drop(_coord3);
    drop(shard_guards);
    let _ = fs::remove_dir_all(&dir);
}

/// Ingest `n` spans whose trace and span ids start at `start`, so repeated calls with disjoint
/// ranges add new spans instead of upserting the same ones.
fn ingest_spans_range(addr: &str, start: u64, n: u64, prefix: &str) {
    let mut spans = String::from(r#"{"spans":["#);
    for i in 0..n {
        if i > 0 {
            spans.push(',');
        }
        let id = start + i;
        let tid = format!("{:032x}", id + 20_000);
        let sid = format!("{:016x}", id + 20_000);
        spans.push_str(&format!(
            r#"{{"trace_id":"{tid}","span_id":"{sid}","name":"{prefix}_{id}","kind":"llm"}}"#
        ));
    }
    spans.push_str("]}");
    let (st, body) = http_request(addr, "POST", "/api/v1/spans/batch", &spans);
    assert!(
        (200..300).contains(&st),
        "ingest {n} spans from {start} on {addr} failed (HTTP {st}): {body}"
    );
}

/// TRA-66 acceptance 4 (standalone half): a coordinator started with `--multi-raft-shards` and an
/// explicit `--state-dir` must keep the rebalance-added shard's Multi-Raft replicas across a
/// restart with the same flags. Before the fix the replicas lived only in the router's memory, so
/// after the restart the recovered ring contained shard 1 but writes routed to it returned 503.
#[test]
fn test_tra66_5_standalone_multi_raft_shards_restart_keeps_new_shard_replicas() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let dir = make_temp_dir("mr_standalone_restart");
    let state_dir = dir.join("coord_state");
    let tok = "tra66-mr-standalone-tok";

    let spawn_mr_shard = |name: &str, shard_id: u32, node_id: u64, http: &str, raft: &str| {
        ChildGuard(
            Command::new(bin)
                .args([
                    "serve",
                    "--data",
                    dir.join(name).to_str().unwrap(),
                    "--node-id",
                    name,
                    "--bind",
                    http,
                    "--multi-raft-shard-id",
                    &shard_id.to_string(),
                    "--multi-raft-node-id",
                    &node_id.to_string(),
                    "--multi-raft-bind",
                    raft,
                    "--multi-raft-peers",
                    &format!("{node_id}={raft}"),
                    "--multi-raft-heartbeat-ms",
                    "50",
                    "--multi-raft-election-timeout-ms",
                    "150",
                    "--raft-peer-token",
                    tok,
                    "--workers",
                    "4",
                    "--drain-secs",
                    "0",
                    "--scrub-interval-secs",
                    "0",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn multi-raft shard"),
        )
    };

    let s0_http = format!("127.0.0.1:{}", free_port());
    let s0_raft = format!("127.0.0.1:{}", free_port());
    let s1_http = format!("127.0.0.1:{}", free_port());
    let s1_raft = format!("127.0.0.1:{}", free_port());
    let _s0 = spawn_mr_shard("mr_s0", 0, 1, &s0_http, &s0_raft);
    let _s1 = spawn_mr_shard("mr_s1", 1, 2, &s1_http, &s1_raft);
    wait_ready(&s0_http, "/health", Duration::from_secs(15));
    wait_ready(&s1_http, "/health", Duration::from_secs(15));

    let coord_addr = format!("127.0.0.1:{}", free_port());
    let mr_spec = format!("0=1@http://{s0_http}|{s0_raft}");
    let spawn_coord = || {
        let g = ChildGuard(
            Command::new(bin)
                .env_remove("TRAJECTDB_STATE_DIR")
                .args([
                    "coordinator",
                    "--bind",
                    &coord_addr,
                    "--multi-raft-shards",
                    &mr_spec,
                    "--raft-peer-token",
                    tok,
                    "--state-dir",
                    state_dir.to_str().unwrap(),
                    "--workers",
                    "8",
                    "--drain-secs",
                    "0",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn multi-raft coordinator"),
        );
        wait_ready(&coord_addr, "/readyz", Duration::from_secs(15));
        g
    };

    let coord = spawn_coord();
    ingest_spans_range(&coord_addr, 1, 30, "tra66_mr_before");
    assert_eq!(query_span_count(&coord_addr), 30);

    let rebal_body = format!(
        r#"{{"shard_id":1,"endpoints":["http://{s1_http}"],"multi_raft_replicas":["2@http://{s1_http}|{s1_raft}"]}}"#
    );
    let (st, body) = http_request(&coord_addr, "POST", "/api/v1/cluster/rebalance", &rebal_body);
    assert_eq!(st, 200, "standalone Multi-Raft rebalance failed: {body}");
    assert!(
        body.contains("\"phase\":\"COMMITTED\""),
        "expected COMMITTED: {body}"
    );
    assert_eq!(query_span_count(&coord_addr), 30);
    assert!(
        state_dir.join("multi_raft_replicas.json").exists(),
        "rebalance must persist the new shard's Multi-Raft replicas in the state dir"
    );

    // Restart with the EXACT same flags.
    drop(coord);
    std::thread::sleep(Duration::from_millis(150));
    let _coord2 = spawn_coord();

    assert!(
        topology_has_shard(&coord_addr, 1),
        "restarted coordinator lost shard 1 from its recovered ring"
    );
    assert_eq!(query_span_count(&coord_addr), 30);

    // New writes after the restart must reach shard 1 through its re-registered replicas.
    ingest_spans_range(&coord_addr, 1_000, 30, "tra66_mr_after");
    assert_eq!(
        query_span_count(&coord_addr),
        60,
        "TRA-66(4) violation: writes after restart did not all commit (shard 1 has no candidate replicas?)"
    );

    drop(_coord2);
    drop(_s1);
    drop(_s0);
    let _ = fs::remove_dir_all(&dir);
}

/// TRA-66: a standalone `--multi-raft-shards` coordinator persists the new shard's Multi-Raft
/// replicas before any data moves. When that write fails, the rebalance must abort before the
/// cutover. Before the fix the file was written only after the ring swap and a failure was only
/// logged, so this request returned 200 COMMITTED, and a crash or failed write in that window
/// restarted the coordinator with shard 1 in its ring but no candidate replicas.
#[test]
fn test_tra66_7_multi_raft_replicas_persist_failure_aborts_before_cutover() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let dir = make_temp_dir("mr_persist_fail");
    let state_dir = dir.join("coord_state");
    let tok = "tra66-mr-persist-fail-tok";

    let spawn_mr_shard = |name: &str, shard_id: u32, node_id: u64, http: &str, raft: &str| {
        ChildGuard(
            Command::new(bin)
                .args([
                    "serve",
                    "--data",
                    dir.join(name).to_str().unwrap(),
                    "--node-id",
                    name,
                    "--bind",
                    http,
                    "--multi-raft-shard-id",
                    &shard_id.to_string(),
                    "--multi-raft-node-id",
                    &node_id.to_string(),
                    "--multi-raft-bind",
                    raft,
                    "--multi-raft-peers",
                    &format!("{node_id}={raft}"),
                    "--multi-raft-heartbeat-ms",
                    "50",
                    "--multi-raft-election-timeout-ms",
                    "150",
                    "--raft-peer-token",
                    tok,
                    "--workers",
                    "4",
                    "--drain-secs",
                    "0",
                    "--scrub-interval-secs",
                    "0",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn multi-raft shard"),
        )
    };

    let s0_http = format!("127.0.0.1:{}", free_port());
    let s0_raft = format!("127.0.0.1:{}", free_port());
    let s1_http = format!("127.0.0.1:{}", free_port());
    let s1_raft = format!("127.0.0.1:{}", free_port());
    let _s0 = spawn_mr_shard("mr_s0", 0, 1, &s0_http, &s0_raft);
    let _s1 = spawn_mr_shard("mr_s1", 1, 2, &s1_http, &s1_raft);
    wait_ready(&s0_http, "/health", Duration::from_secs(15));
    wait_ready(&s1_http, "/health", Duration::from_secs(15));

    let coord_addr = format!("127.0.0.1:{}", free_port());
    let mr_spec = format!("0=1@http://{s0_http}|{s0_raft}");
    let spawn_coord = || {
        let g = ChildGuard(
            Command::new(bin)
                .env_remove("TRAJECTDB_STATE_DIR")
                .args([
                    "coordinator",
                    "--bind",
                    &coord_addr,
                    "--multi-raft-shards",
                    &mr_spec,
                    "--raft-peer-token",
                    tok,
                    "--state-dir",
                    state_dir.to_str().unwrap(),
                    "--workers",
                    "8",
                    "--drain-secs",
                    "0",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn multi-raft coordinator"),
        );
        wait_ready(&coord_addr, "/readyz", Duration::from_secs(15));
        g
    };

    let coord = spawn_coord();
    ingest_spans_range(&coord_addr, 1, 30, "tra66_mr_persist_fail");
    assert_eq!(query_span_count(&coord_addr), 30);

    // The replicas file is written through `multi_raft_replicas.json.tmp`. A directory at that
    // path makes the write fail for any user, while the rebalance journal still persists.
    let blocker = state_dir.join("multi_raft_replicas.json.tmp");
    fs::create_dir_all(&blocker).expect("create blocker directory");

    let rebal_body = format!(
        r#"{{"shard_id":1,"endpoints":["http://{s1_http}"],"multi_raft_replicas":["2@http://{s1_http}|{s1_raft}"]}}"#
    );
    let (st, body) = http_request(&coord_addr, "POST", "/api/v1/cluster/rebalance", &rebal_body);
    assert_eq!(
        st, 500,
        "TRA-66 violation: a rebalance whose Multi-Raft replicas cannot be persisted must abort before cutover (got {st}: {body})"
    );
    assert!(
        body.contains("multi_raft_replicas"),
        "abort reason must name multi_raft_replicas, got: {body}"
    );
    assert!(
        !topology_has_shard(&coord_addr, 1),
        "aborted rebalance must not add shard 1 to the ring"
    );
    assert_eq!(query_span_count(&coord_addr), 30, "aborted rebalance must not prune");
    let (st_status, status) =
        http_request(&coord_addr, "GET", "/api/v1/cluster/rebalance/status", "");
    assert_eq!(st_status, 200, "rebalance status failed: {status}");
    assert!(
        status.contains("ABORTED"),
        "expected an ABORTED rebalance, got: {status}"
    );
    assert!(
        !state_dir.join("multi_raft_replicas.json").exists(),
        "the blocked replicas write must not leave a replicas file"
    );

    // Restart with the same flags: the aborted rebalance must not come back.
    drop(coord);
    std::thread::sleep(Duration::from_millis(150));
    let _coord2 = spawn_coord();
    assert!(
        !topology_has_shard(&coord_addr, 1),
        "restarted coordinator must not recover shard 1 from an aborted rebalance"
    );
    assert_eq!(query_span_count(&coord_addr), 30);

    drop(_coord2);
    drop(_s1);
    drop(_s0);
    let _ = fs::remove_dir_all(&dir);
}

/// Local `count()` of spans on one shard, read directly (no coordinator exclusions).
fn shard_local_span_count(addr: &str) -> u64 {
    let (st, body) = http_request(
        addr,
        "POST",
        "/api/v1/query",
        r#"{"query":"SELECT count() AS c FROM spans"}"#,
    );
    assert_eq!(st, 200, "count query on shard {addr} failed: {body}");
    let v = json::parse(&body).unwrap_or_else(|e| panic!("invalid JSON ({e}): {body}"));
    let first = v
        .get("rows")
        .and_then(|r| r.as_array())
        .and_then(|a| a.first())
        .unwrap_or_else(|| panic!("missing rows in {body}"));
    let cell = match first {
        json::JsonValue::Array(a) => a.first(),
        json::JsonValue::Object(m) => m.values().next(),
        _ => None,
    };
    cell.and_then(|c| c.as_u64().or_else(|| c.as_f64().map(|f| f as u64)))
        .unwrap_or_else(|| panic!("missing count in {body}"))
}

/// TRA-66 acceptance 1 with `prune_source: false`: under an external Raft StatefulSet
/// (`--raft-endpoints`) the sources keep their migrated copies, so every coordinator must apply
/// the retained source exclusions it reads from the Raft catalog. Both coordinators must count
/// each span exactly once after the rebalance, and again after both restart with identical flags.
#[test]
fn test_tra66_8_external_raft_prune_source_false_counts_once_on_siblings_and_after_restart() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let dir = make_temp_dir("ext_raft_keep_sources");

    let raft_rpc_addr = format!("127.0.0.1:{}", free_port());
    let raft_http_addr = format!("127.0.0.1:{}", free_port());
    let _raft = ChildGuard(
        Command::new(bin)
            .args([
                "raft",
                "--id",
                "1",
                "--bind",
                &raft_rpc_addr,
                "--health-bind",
                &raft_http_addr,
                "--data",
                dir.join("raft1").to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn raft"),
    );
    wait_ready(&raft_http_addr, "/readyz", Duration::from_secs(15));

    let mut shard_guards = Vec::new();
    let mut shard_addrs = Vec::new();
    for s in 0..4 {
        let addr = format!("127.0.0.1:{}", free_port());
        shard_guards.push(ChildGuard(
            Command::new(bin)
                .args([
                    "serve",
                    "--bind",
                    &addr,
                    "--data",
                    dir.join(format!("shard_{s}")).to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn shard"),
        ));
        wait_ready(&addr, "/health", Duration::from_secs(15));
        shard_addrs.push(addr);
    }

    let initial_shards_arg = format!(
        "http://{},http://{},http://{}",
        shard_addrs[0], shard_addrs[1], shard_addrs[2]
    );
    let raft_ep_url = format!("http://{raft_http_addr}");
    let coord_a_addr = format!("127.0.0.1:{}", free_port());
    let coord_b_addr = format!("127.0.0.1:{}", free_port());
    let spawn_coord = |bind: &str| {
        let g = ChildGuard(
            Command::new(bin)
                .args([
                    "coordinator",
                    "--bind",
                    bind,
                    "--shards",
                    &initial_shards_arg,
                    "--raft-endpoints",
                    &raft_ep_url,
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn coordinator"),
        );
        wait_ready(bind, "/health", Duration::from_secs(15));
        g
    };

    let coord_a = spawn_coord(&coord_a_addr);
    let coord_b = spawn_coord(&coord_b_addr);
    ingest_n_spans(&coord_a_addr, 50, "tra66_keep_sources");
    assert_eq!(query_span_count(&coord_a_addr), 50);
    assert_eq!(query_span_count(&coord_b_addr), 50);

    let rebal_body = format!(
        r#"{{"shard_id":3,"endpoints":["http://{}"],"prune_source":false}}"#,
        shard_addrs[3]
    );
    let (st, body) = http_request(
        &coord_a_addr,
        "POST",
        "/api/v1/cluster/rebalance",
        &rebal_body,
    );
    assert_eq!(
        st, 200,
        "rebalance with prune_source:false in --raft-endpoints mode failed with HTTP {st}: {body}"
    );
    assert!(
        body.to_ascii_lowercase().contains("\"committed\""),
        "expected committed rebalance response, got: {body}"
    );

    // prune_source:false: the three sources still hold all 50 spans, and shard 3 holds copies.
    let source_rows: u64 = shard_addrs[..3]
        .iter()
        .map(|a| shard_local_span_count(a.as_str()))
        .sum();
    assert_eq!(source_rows, 50, "prune_source:false must not prune the sources");
    assert!(
        shard_local_span_count(&shard_addrs[3]) > 0,
        "shard 3 must hold the migrated copies"
    );

    let assert_counted_once = |stage: &str| {
        let deadline = Instant::now() + Duration::from_secs(8);
        while !topology_has_shard(&coord_a_addr, 3) || !topology_has_shard(&coord_b_addr, 3) {
            assert!(
                Instant::now() < deadline,
                "{stage}: coordinators did not converge to include shard 3"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
        for addr in [&coord_a_addr, &coord_b_addr] {
            let c = query_span_count(addr);
            assert_eq!(
                c, 50,
                "TRA-66 violation ({stage}): coordinator {addr} counted {c} spans, expected 50 (retained source copies double-counted or lost)"
            );
        }
    };
    assert_counted_once("after rebalance");

    // Restart BOTH coordinators with identical flags (simulating `kubectl rollout restart`).
    drop(coord_a);
    drop(coord_b);
    std::thread::sleep(Duration::from_millis(150));
    let _coord_a2 = spawn_coord(&coord_a_addr);
    let _coord_b2 = spawn_coord(&coord_b_addr);
    assert_counted_once("after restart");

    drop(_coord_a2);
    drop(_coord_b2);
    drop(shard_guards);
    drop(_raft);
    let _ = fs::remove_dir_all(&dir);
}
