//! TRA-65 Regression Test: `AppendEntries` / `RequestVote` with `term >= 2^63` (sent as string,
//! bare integer, or float) MUST return HTTP 400 before `step_down` or persisting to
//! `raft_meta.state` / `fencing_guard.json`, leaving the shard group healthy and restartable.
//!
//! Uses only APIs present on the pre-fix baseline so it compiles and proves failure there
//! and passes after the TRA-65 fix.

use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use trajectdb::cluster::multi_raft::{
    MultiRaftClusterNode, MultiRaftCmd, MultiRaftNodeConfig, ShardGroupStatus, MAX_RAFT_TERM,
};
use trajectdb::cluster::raft::{
    AppendEntriesReq, InstallSnapshotReq, RaftNode, RaftRole, RequestVoteReq,
};
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind};

fn make_temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_tra65_{}_{}_{}",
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

fn peer_map_for(nodes: &[Arc<MultiRaftClusterNode>], self_id: u64) -> HashMap<u64, String> {
    nodes
        .iter()
        .filter(|n| n.node_id() != self_id)
        .map(|n| (n.node_id(), n.addr().to_string()))
        .collect()
}

fn wait_for_shard_leader(
    nodes: &[Arc<MultiRaftClusterNode>],
    shard_id: u32,
    timeout: Duration,
) -> (usize, ShardGroupStatus) {
    let deadline = Instant::now() + timeout;
    loop {
        let mut best: Option<(usize, ShardGroupStatus)> = None;
        for (i, n) in nodes.iter().enumerate() {
            if let Ok(st) = n.shard_status(shard_id)
                && st.role == RaftRole::Leader
                && st.commit_index >= 1
            {
                let replace = best
                    .as_ref()
                    .map(|(_, b)| st.current_term > b.current_term)
                    .unwrap_or(true);
                if replace {
                    best = Some((i, st));
                }
            }
        }
        if let Some(found) = best {
            return found;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for shard {shard_id} leader"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn raw_http_post(addr: &str, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect raft addr");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).expect("write http req");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("read http resp");
    let status_line = resp.lines().next().unwrap_or("");
    let status: u16 = status_line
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

#[test]
fn test_tra65_append_entries_term_overflow_rejected_400_and_cluster_survives_restart() {
    let dir = make_temp_dir("term_overflow");
    let mut nodes = Vec::new();
    let mut addrs = Vec::new();
    for node_id in 1..=3u64 {
        let mut cfg =
            MultiRaftNodeConfig::new(node_id, "127.0.0.1:0", dir.join(format!("node_{node_id}")));
        cfg.heartbeat_ms = 35;
        cfg.election_timeout_ms = 260;
        let node = MultiRaftClusterNode::spawn(cfg).expect("spawn node");
        addrs.push(node.addr().to_string());
        nodes.push(node);
    }

    let mut dbs = Vec::new();
    for node in &nodes {
        let peers = peer_map_for(&nodes, node.node_id());
        let db = Arc::new(
            TrajectDb::open(DbConfig::new(
                dir.join(format!("db_n{}_s0", node.node_id())),
            ))
            .expect("open db"),
        );
        node.add_shard(0, peers, db.clone(), None)
            .expect("add shard 0");
        dbs.push(db);
    }

    let (leader_idx, _) = wait_for_shard_leader(&nodes, 0, Duration::from_secs(6));
    let followers: Vec<usize> = (0..3).filter(|&i| i != leader_idx).collect();

    // Wait until followers have persisted BOTH raft_meta.state AND fencing_guard.json so
    // the persistence immutability check can never pass vacuously on `None == None`.
    let snapshot_files = |node_id: u64| -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        let sdir = dir
            .join(format!("node_{node_id}"))
            .join("multi_raft")
            .join("shard_0");
        (
            fs::read(sdir.join("raft_meta.state")).ok(),
            fs::read(sdir.join("fencing_guard.json")).ok(),
        )
    };
    let persist_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let all_persisted = followers.iter().all(|&idx| {
            let (m, f) = snapshot_files(nodes[idx].node_id());
            m.is_some() && f.is_some()
        });
        if all_persisted {
            break;
        }
        assert!(
            Instant::now() < persist_deadline,
            "timed out waiting for followers to persist raft_meta.state and fencing_guard.json"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    type NodeMetaSnapshot = (usize, u64, Vec<u8>, Vec<u8>);
    let before: Vec<NodeMetaSnapshot> = followers
        .iter()
        .map(|&idx| {
            let nid = nodes[idx].node_id();
            let (m, f) = snapshot_files(nid);
            let meta = m.expect("raft_meta.state must exist on follower before invalid-term RPCs");
            let fg = f.expect("fencing_guard.json must exist on follower before invalid-term RPCs");
            assert!(!meta.is_empty(), "raft_meta.state must be non-empty");
            assert!(!fg.is_empty(), "fencing_guard.json must be non-empty");
            (idx, nid, meta, fg)
        })
        .collect();

    // Probe BOTH followers with i64::MAX (9223372036854775807), 2^63, 2^63 + 1, and u64::MAX
    // encoded as bare int, string, and float across ALL 5 Raft RPC routes!
    let ae_payloads = [
        r#"{"term":9223372036854775807,"leader_id":1,"prev_log_index":0,"leader_commit":0,"entries":[]}"#,
        r#"{"term":"9223372036854775808","leader_id":1,"prev_log_index":0,"leader_commit":0,"entries":[]}"#,
        r#"{"term":9223372036854775808,"leader_id":1,"prev_log_index":0,"leader_commit":0,"entries":[]}"#,
        r#"{"term":9.223372036854776e18,"leader_id":1,"prev_log_index":0,"leader_commit":0,"entries":[]}"#,
        r#"{"term":"9223372036854775809","leader_id":1,"prev_log_index":0,"leader_commit":0,"entries":[]}"#,
        r#"{"term":9223372036854775809,"leader_id":1,"prev_log_index":0,"leader_commit":0,"entries":[]}"#,
        r#"{"term":"18446744073709551615","leader_id":1,"prev_log_index":0,"leader_commit":0,"entries":[]}"#,
        r#"{"term":18446744073709551615,"leader_id":1,"prev_log_index":0,"leader_commit":0,"entries":[]}"#,
        r#"{"term":1.8446744073709552e19,"leader_id":1,"prev_log_index":0,"leader_commit":0,"entries":[]}"#,
    ];
    let rv_payloads = [
        r#"{"term":9223372036854775807,"candidate_id":1,"last_log_index":0,"last_log_term":0}"#,
        r#"{"term":9223372036854775807,"candidate_id":1,"last_log_index":0,"last_log_term":0,"pre_vote":true}"#,
        r#"{"term":9223372036854775808,"candidate_id":1,"last_log_index":0,"last_log_term":0}"#,
    ];
    let is_payloads = [
        r#"{"term":9223372036854775807,"leader_id":1,"last_included_index":1,"last_included_term":1,"offset":0,"total_len":0,"done":true,"data_b64":""}"#,
        r#"{"term":1,"leader_id":1,"last_included_index":1,"last_included_term":9223372036854775807,"offset":0,"total_len":0,"done":true,"data_b64":""}"#,
        r#"{"term":9223372036854775808,"leader_id":1,"last_included_index":1,"last_included_term":1,"offset":0,"total_len":0,"done":true,"data_b64":""}"#,
    ];
    let tn_payloads = [
        r#"{"term":9223372036854775807,"from_leader_id":1}"#,
        r#"{"term":9223372036854775808,"from_leader_id":1}"#,
    ];

    for &(f_idx, _, _, _) in &before {
        let addr = nodes[f_idx].addr().to_string();
        for body in ae_payloads {
            let (status, resp_body) = raw_http_post(&addr, "/raft/group/0/append_entries", body);
            assert_eq!(
                status, 400,
                "TRA-65 violation: AppendEntries with out-of-range/i64::MAX term returned HTTP {status} (body={resp_body}) for payload={body}"
            );
        }
        for body in rv_payloads {
            let (status, resp_body) = raw_http_post(&addr, "/raft/group/0/request_vote", body);
            assert_eq!(
                status, 400,
                "TRA-65 violation: RequestVote with out-of-range/i64::MAX term returned HTTP {status} (body={resp_body}) for payload={body}"
            );
        }
        for body in is_payloads {
            let (status, resp_body) = raw_http_post(&addr, "/raft/group/0/install_snapshot", body);
            assert_eq!(
                status, 400,
                "TRA-65 violation: InstallSnapshot with out-of-range/i64::MAX term returned HTTP {status} (body={resp_body}) for payload={body}"
            );
        }
        for body in tn_payloads {
            let (status, resp_body) = raw_http_post(&addr, "/raft/group/0/timeout_now", body);
            assert_eq!(
                status, 400,
                "TRA-65 violation: TimeoutNow with out-of-range/i64::MAX term returned HTTP {status} (body={resp_body}) for payload={body}"
            );
        }
    }

    // Also test route #5 (`propose` with `expected_fencing_term = i64::MAX` / `2^63`) on the leader!
    let leader_addr = nodes[leader_idx].addr().to_string();
    let noop_cmd = MultiRaftCmd::from_spans(0, &[]).to_json().to_canonical_string();
    for bad_ft in ["9223372036854775807", "9223372036854775808"] {
        let body = format!(
            r#"{{"cmd":{noop_cmd},"expected_fencing_term":{bad_ft},"timeout_ms":500}}"#
        );
        let (status, resp_body) = raw_http_post(&leader_addr, "/raft/group/0/propose", &body);
        assert_eq!(
            status, 400,
            "TRA-65 violation: Propose with expected_fencing_term={bad_ft} returned HTTP {status} (body={resp_body})"
        );
    }

    // Verify raft_meta.state and fencing_guard.json are non-None and unchanged byte-for-byte on both followers!
    for &(_, nid, ref meta_before, ref fg_before) in &before {
        let (meta_after, fg_after) = snapshot_files(nid);
        assert_eq!(
            meta_after.as_deref(),
            Some(meta_before.as_slice()),
            "TRA-65 violation: raft_meta.state modified on follower node {nid}"
        );
        assert_eq!(
            fg_after.as_deref(),
            Some(fg_before.as_slice()),
            "TRA-65 violation: fencing_guard.json modified on follower node {nid}"
        );
    }

    // Positive control: group still has a healthy leader and a propose commits!
    let (cur_leader_idx, _) = wait_for_shard_leader(&nodes, 0, Duration::from_secs(5));
    let leader_group = nodes[cur_leader_idx].shard_group(0).expect("leader group");
    let sp = Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        name: "tra65_post_attack_span".into(),
        kind: SpanKind::Llm,
        ..Span::default()
    };
    let (idx, term, _) = leader_group
        .propose_cmd_local(MultiRaftCmd::from_spans(0, &[sp]), None)
        .unwrap()
        .unwrap();
    leader_group
        .wait_for_commit(idx, term, 1, Duration::from_secs(5))
        .expect("propose must commit after rejected overflow RPCs");

    // Stop all 3 nodes and restart them against the same persisted directories!
    drop(leader_group);
    for n in &nodes {
        n.stop();
    }
    drop(nodes);
    drop(dbs);
    std::thread::sleep(Duration::from_millis(100));

    let mut restarted = Vec::new();
    for (i, addr) in addrs.iter().enumerate() {
        let node_id = (i + 1) as u64;
        let mut cfg =
            MultiRaftNodeConfig::new(node_id, addr, dir.join(format!("node_{node_id}")));
        cfg.heartbeat_ms = 35;
        cfg.election_timeout_ms = 260;
        restarted.push(MultiRaftClusterNode::spawn(cfg).expect("respawn node"));
    }
    for node in &restarted {
        let peers = peer_map_for(&restarted, node.node_id());
        let db = Arc::new(
            TrajectDb::open(DbConfig::new(
                dir.join(format!("db_n{}_s0", node.node_id())),
            ))
            .expect("reopen db"),
        );
        node.add_shard(0, peers, db, None)
            .expect("re-attach shard 0 after restart must succeed");
    }
    let _ = wait_for_shard_leader(&restarted, 0, Duration::from_secs(6));

    for n in &restarted {
        n.stop();
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_tra65_boundary_ae_plus_timeout_now_cannot_overflow_term() {
    let dir = make_temp_dir("boundary_timeout_now");
    let mut cfg1 = MultiRaftNodeConfig::new(1, "127.0.0.1:0", dir.join("node_1"));
    cfg1.heartbeat_ms = 50;
    cfg1.election_timeout_ms = 5_000;
    let node1 = MultiRaftClusterNode::spawn(cfg1).expect("spawn node 1");

    let mut cfg2 = MultiRaftNodeConfig::new(2, "127.0.0.1:0", dir.join("node_2"));
    cfg2.heartbeat_ms = 50;
    cfg2.election_timeout_ms = 5_000;
    let node2 = MultiRaftClusterNode::spawn(cfg2).expect("spawn node 2");

    let mut peers1 = HashMap::new();
    peers1.insert(2, node2.addr().to_string());
    let db1 = Arc::new(TrajectDb::open(DbConfig::new(dir.join("db_1"))).unwrap());
    node1.add_shard(0, peers1, db1, None).unwrap();

    // Step 1: AppendEntries at `i64::MAX` MUST be rejected with HTTP 400.
    let ae_i64_max = format!(
        r#"{{"term":{},"leader_id":2,"prev_log_index":0,"leader_commit":0,"entries":[]}}"#,
        i64::MAX
    );
    let (st_max, body_max) =
        raw_http_post(node1.addr(), "/raft/group/0/append_entries", &ae_i64_max);
    assert_eq!(
        st_max, 400,
        "AE with term=i64::MAX must return HTTP 400 (got {st_max}: {body_max})"
    );

    // Step 2: AppendEntries AND RequestVote attempting a single-RPC jump straight to
    // `MAX_RAFT_TERM` (`i64::MAX - 1`) from low term MUST be rejected with HTTP 400 so an
    // authenticated peer cannot exhaust term space and permanently brick future elections!
    let term_before = node1.shard_status(0).unwrap().current_term;
    let ae_boundary = format!(
        r#"{{"term":{MAX_RAFT_TERM},"leader_id":2,"prev_log_index":0,"leader_commit":0,"entries":[]}}"#
    );
    let (st_jump_ae, body_jump_ae) =
        raw_http_post(node1.addr(), "/raft/group/0/append_entries", &ae_boundary);
    assert_eq!(
        st_jump_ae, 400,
        "AE jumping straight to MAX_RAFT_TERM must be rejected with HTTP 400 (got {st_jump_ae}: {body_jump_ae})"
    );
    let rv_boundary = format!(
        r#"{{"term":{MAX_RAFT_TERM},"candidate_id":2,"last_log_index":0,"last_log_term":0}}"#
    );
    let (st_jump_rv, body_jump_rv) =
        raw_http_post(node1.addr(), "/raft/group/0/request_vote", &rv_boundary);
    assert_eq!(
        st_jump_rv, 400,
        "RV jumping straight to MAX_RAFT_TERM must be rejected with HTTP 400 (got {st_jump_rv}: {body_jump_rv})"
    );
    assert_eq!(
        node1.shard_status(0).unwrap().current_term,
        term_before,
        "node term must remain unchanged after rejected MAX_RAFT_TERM jump RPCs"
    );

    // Step 3: Sending `timeout_now` at `i64::MAX` MUST also be rejected with HTTP 400.
    let tn_overflow = format!(r#"{{"term":{},"from_leader_id":2}}"#, i64::MAX);
    let (st_tn, body_tn) =
        raw_http_post(node1.addr(), "/raft/group/0/timeout_now", &tn_overflow);
    assert_eq!(
        st_tn, 400,
        "timeout_now at i64::MAX must be rejected with HTTP 400 (got {st_tn}: {body_tn})"
    );

    node1.stop();
    node2.stop();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_tra65_raft_node_unit_bounds_and_persisted_reload() {
    let dir = make_temp_dir("raft_node_unit");
    let mut node = RaftNode::new(1, vec![2, 3], Some(dir.clone())).expect("RaftNode::new");

    // Reject i64::MAX and 2^63 in all RaftNode RPC handlers and observe_higher_term.
    for bad_term in [i64::MAX as u64, (i64::MAX as u64) + 1, u64::MAX] {
        assert!(
            node.handle_append_entries(&AppendEntriesReq {
                term: bad_term,
                leader_id: 2,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: 0,
            })
            .is_err(),
            "handle_append_entries must reject term={bad_term}"
        );
        assert!(
            node.handle_request_vote(&RequestVoteReq {
                term: bad_term,
                candidate_id: 2,
                last_log_index: 0,
                last_log_term: 0,
            })
            .is_err(),
            "handle_request_vote must reject term={bad_term}"
        );
        assert!(
            node.handle_install_snapshot(&InstallSnapshotReq {
                term: bad_term,
                leader_id: 2,
                last_included_index: 1,
                last_included_term: 1,
                data: vec![],
            })
            .is_err(),
            "handle_install_snapshot must reject term={bad_term}"
        );
        assert!(
            node.observe_higher_term(bad_term).is_err(),
            "observe_higher_term must reject term={bad_term}"
        );
    }

    // Advance cleanly to MAX_RAFT_TERM, then start_election MUST fail closed without mutating term.
    assert!(node.observe_higher_term(MAX_RAFT_TERM).unwrap());
    assert_eq!(node.current_term, MAX_RAFT_TERM);
    assert!(
        node.start_election().is_err(),
        "start_election at MAX_RAFT_TERM must refuse to increment past MAX_RAFT_TERM"
    );
    assert_eq!(node.current_term, MAX_RAFT_TERM);
    drop(node);

    // Persisted raft_meta.state with term > MAX_RAFT_TERM (i64::MAX or 2^63) MUST fail closed on load!
    for bad_term in [i64::MAX as u64, (i64::MAX as u64) + 1] {
        fs::write(dir.join("raft_meta.state"), format!("term={bad_term}\nvoted_for=\n")).unwrap();
        assert!(
            RaftNode::new(1, vec![2, 3], Some(dir.clone())).is_err(),
            "load_persisted must reject persisted term={bad_term} > MAX_RAFT_TERM"
        );
    }

    let _ = fs::remove_dir_all(&dir);
}
