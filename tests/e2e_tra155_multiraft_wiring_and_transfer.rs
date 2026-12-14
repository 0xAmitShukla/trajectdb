use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use trajectdb::cluster::multi_raft::{
    MultiRaftClusterNode, MultiRaftCmd, MultiRaftNodeConfig,
};
use trajectdb::cluster::raft::RaftRole;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::codec::json::{self, JsonValue};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::Span;

fn make_temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_tra155_{label}_{}_{}",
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

fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

fn trajectdb_bin() -> PathBuf {
    if let Ok(p) = std::env::var("CARGO_BIN_EXE_trajectdb") {
        return PathBuf::from(p);
    }
    let exe = std::env::current_exe().unwrap();
    let target_dir = exe.parent().unwrap().parent().unwrap();
    let cand = target_dir.join("trajectdb");
    if cand.exists() {
        return cand;
    }
    PathBuf::from(env!("CARGO_BIN_EXE_trajectdb"))
}

struct ChildGuard(Option<Child>);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut c) = self.0.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn http_req(
    addr: &str,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> std::io::Result<(u16, Vec<u8>)> {
    let mut s = TcpStream::connect(addr)?;
    s.set_read_timeout(Some(Duration::from_secs(10)))?;
    s.set_write_timeout(Some(Duration::from_secs(10)))?;
    let payload = body.unwrap_or(&[]);
    let mut raw = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
        payload.len()
    );
    if !payload.is_empty() {
        raw.push_str("Content-Type: application/json\r\n");
    }
    for (k, v) in headers {
        raw.push_str(&format!("{k}: {v}\r\n"));
    }
    raw.push_str("\r\n");
    s.write_all(raw.as_bytes())?;
    if !payload.is_empty() {
        s.write_all(payload)?;
    }
    s.flush()?;
    let mut buf = Vec::new();
    s.read_to_end(&mut buf)?;
    let hdr_end = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad http"))?;
    let hdr = std::str::from_utf8(&buf[..hdr_end]).unwrap_or("");
    let status = hdr
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    Ok((status, buf[hdr_end + 4..].to_vec()))
}

fn wait_until(timeout: Duration, desc: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if f() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for: {desc}");
}

#[test]
fn test_tra155_shipped_binary_wires_delete_by_filter_and_epoch_fence() {
    let dir = make_temp_dir("shipped_wiring");
    let bin = trajectdb_bin();
    let admin_key = "tra155_admin_secret_key";

    let mut shard_http_addrs = Vec::new();
    let mut raft_addrs = Vec::new();
    for _ in 0..3 {
        shard_http_addrs.push(format!("127.0.0.1:{}", free_port()));
        raft_addrs.push(format!("127.0.0.1:{}", free_port()));
    }
    let peers_spec = format!("1={},2={},3={}", raft_addrs[0], raft_addrs[1], raft_addrs[2]);
    let multi_raft_spec = format!(
        "0=1@http://{}|{}+2@http://{}|{}+3@http://{}|{}",
        shard_http_addrs[0],
        raft_addrs[0],
        shard_http_addrs[1],
        raft_addrs[1],
        shard_http_addrs[2],
        raft_addrs[2]
    );
    let keys_file = dir.join("api_keys.txt");
    fs::write(&keys_file, format!("admin:{admin_key}\n")).unwrap();
    let mut _children: Vec<ChildGuard> = Vec::new();
    for idx in 0..3 {
        let data_dir = dir.join(format!("shard_{idx}"));
        fs::create_dir_all(&data_dir).unwrap();
        let child = Command::new(&bin)
            .args([
                "serve",
                "--data",
                data_dir.to_str().unwrap(),
                "--bind",
                &shard_http_addrs[idx],
                "--workers",
                "4",
                "--drain-secs",
                "0",
                "--scrub-interval-secs",
                "0",
                "--multi-raft-shard-id",
                "0",
                "--multi-raft-node-id",
                &(idx + 1).to_string(),
                "--multi-raft-bind",
                &raft_addrs[idx],
                "--multi-raft-peers",
                &peers_spec,
                "--multi-raft-heartbeat-ms",
                "30",
                "--multi-raft-election-timeout-ms",
                "180",
                "--api-keys-file",
                keys_file.to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn shard");
        _children.push(ChildGuard(Some(child)));
    }

    let coord_addr = format!("127.0.0.1:{}", free_port());
    let coord = Command::new(&bin)
        .args([
            "coordinator",
            "--bind",
            &coord_addr,
            "--workers",
            "4",
            "--drain-secs",
            "0",
            "--multi-raft-shards",
            &multi_raft_spec,
            "--api-keys-file",
            keys_file.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn coordinator");
    _children.push(ChildGuard(Some(coord)));

    let auth_hdr = [("Authorization", "Bearer tra155_admin_secret_key")];
    wait_until(Duration::from_secs(15), "coordinator ready", || {
        http_req(&coord_addr, "GET", "/readyz", &[], None).is_ok_and(|(c, _)| c == 200)
    });
    wait_until(Duration::from_secs(15), "Multi-Raft leader elected", || {
        raft_addrs.iter().any(|ra| {
            http_req(ra, "GET", "/raft/group/0/status", &[], None).is_ok_and(|(c, b)| {
                c == 200
                    && json::parse(&String::from_utf8_lossy(&b))
                        .is_ok_and(|v| v.get("role").and_then(|r| r.as_str()) == Some("LEADER"))
            })
        })
    });

    // Ingest a trace through coordinator
    let trace_hex = "15500000000000000000000000000001";
    let otlp = format!(
        r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{{"traceId":"{trace_hex}","spanId":"1550000000000001","name":"tra155_span","startTimeUnixNano":"1760000000000000000","endTimeUnixNano":"1760000000001000000"}}]}}]}}]}}"#
    );
    let (st, body) = http_req(&coord_addr, "POST", "/v1/traces", &auth_hdr, Some(otlp.as_bytes())).unwrap();
    assert_eq!(st, 200, "OTLP ingest failed: {}", String::from_utf8_lossy(&body));

    // Local `SELECT count() FROM spans` on one shard replica's own HTTP listener.
    let q_body = br#"{"query":"SELECT count() FROM spans"}"#;
    let replica_span_count = |sa: &str| -> Option<i64> {
        let (c, b) = http_req(sa, "POST", "/api/v1/query", &auth_hdr, Some(q_body)).ok()?;
        if c != 200 {
            return None;
        }
        let v = json::parse(&String::from_utf8_lossy(&b)).ok()?;
        let rows = v.get("rows")?.as_array()?;
        let cell = match rows.first()? {
            JsonValue::Array(a) => a.first()?,
            JsonValue::Object(m) => m.values().next()?,
            _ => return None,
        };
        cell.as_i64().or_else(|| cell.as_u64().map(|u| u as i64))
    };

    // The span must be on EVERY replica before the delete; otherwise the `count == 0` wait
    // below could pass without the delete ever reaching a replica.
    wait_until(Duration::from_secs(10), "span replicated to every shard replica", || {
        shard_http_addrs
            .iter()
            .all(|sa| replica_span_count(sa.as_str()) == Some(1))
    });

    // 1. DeleteByFilter via shipped coordinator endpoint
    let del_body = format!(r#"{{"trace_id":"{trace_hex}"}}"#);
    let (st_del, b_del) = http_req(
        &coord_addr,
        "POST",
        "/api/v1/admin/delete-by-filter",
        &auth_hdr,
        Some(del_body.as_bytes()),
    )
    .unwrap();
    assert_eq!(
        st_del,
        200,
        "POST /api/v1/admin/delete-by-filter failed: {}",
        String::from_utf8_lossy(&b_del)
    );
    wait_until(Duration::from_secs(10), "trace deleted across shard replicas", || {
        shard_http_addrs
            .iter()
            .all(|sa| replica_span_count(sa.as_str()) == Some(0))
    });

    // 2. EpochFence via shipped coordinator endpoint
    let fence_body = br#"{"shard_id":0,"new_term":50}"#;
    let (st_fence, b_fence) = http_req(
        &coord_addr,
        "POST",
        "/api/v1/admin/epoch-fence",
        &auth_hdr,
        Some(fence_body),
    )
    .unwrap();
    assert_eq!(
        st_fence,
        200,
        "POST /api/v1/admin/epoch-fence failed: {}",
        String::from_utf8_lossy(&b_fence)
    );
    wait_until(Duration::from_secs(10), "epoch fence replicated to term >= 50", || {
        raft_addrs.iter().all(|ra| {
            http_req(ra, "GET", "/raft/group/0/status", &[], None).is_ok_and(|(c, b)| {
                c == 200
                    && json::parse(&String::from_utf8_lossy(&b)).is_ok_and(|v| {
                        v.get("fencing_term")
                            .and_then(|t| t.as_u64())
                            .is_some_and(|t| t >= 50)
                    })
            })
        })
    });

    drop(_children);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_tra155_graceful_transfer_aborts_and_skips_timeout_now_when_followers_lag() {
    let dir = make_temp_dir("lagging_transfer");
    let timeout_now_hits = Arc::new(AtomicUsize::new(0));
    let stop_peer2 = Arc::new(AtomicBool::new(false));
    let stop_mocks = Arc::new(AtomicBool::new(false));

    let mut mock_addrs = Vec::new();
    let mut mock_threads = Vec::new();
    for peer_id in [2u64, 3u64] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let _ = listener.set_nonblocking(true);
        mock_addrs.push(addr);

        let tn_hits = timeout_now_hits.clone();
        let stop_p2 = stop_peer2.clone();
        let stop_flag = stop_mocks.clone();
        let h = std::thread::spawn(move || {
            while !stop_flag.load(Ordering::Acquire) {
                if peer_id == 2 && stop_p2.load(Ordering::Acquire) {
                    break;
                }
                match listener.accept() {
                    Ok((mut s, _)) => {
                        if peer_id == 2 && stop_p2.load(Ordering::Acquire) {
                            break;
                        }
                        let _ = s.set_nonblocking(false);
                        let _ = s.set_read_timeout(Some(Duration::from_millis(200)));
                        let mut req_buf = Vec::new();
                        let mut tmp = [0u8; 4096];
                        let mut expected_total: Option<usize> = None;
                        while let Ok(n) = s.read(&mut tmp) {
                            if n == 0 {
                                break;
                            }
                            req_buf.extend_from_slice(&tmp[..n]);
                            if expected_total.is_none()
                                && let Some(hend) = req_buf.windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                let hstr = String::from_utf8_lossy(&req_buf[..hend]);
                                let cl = hstr
                                    .lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        if k.eq_ignore_ascii_case("content-length") {
                                            v.trim().parse::<usize>().ok()
                                        } else {
                                            None
                                        }
                                    })
                                    .unwrap_or(0);
                                expected_total = Some(hend + 4 + cl);
                            }
                            if let Some(exp) = expected_total
                                && req_buf.len() >= exp
                            {
                                break;
                            }
                        }
                        let req_str = String::from_utf8_lossy(&req_buf);
                        let first_line = req_str.lines().next().unwrap_or("");
                        let parsed_body = req_str
                            .split("\r\n\r\n")
                            .nth(1)
                            .and_then(|b| json::parse(b).ok());
                        let req_term = parsed_body
                            .as_ref()
                            .and_then(|v| v.get("term"))
                            .and_then(|t| t.as_u64())
                            .unwrap_or(1);
                        let body = if first_line.contains("/timeout_now") {
                            tn_hits.fetch_add(1, Ordering::Relaxed);
                            format!(r#"{{"accepted":true,"term":{req_term},"role":"candidate"}}"#)
                        } else if first_line.contains("/request_vote") {
                            let is_pre_vote = parsed_body
                                .as_ref()
                                .and_then(|v| v.get("pre_vote"))
                                .and_then(|x| x.as_bool())
                                .unwrap_or(false);
                            let resp_term = if is_pre_vote {
                                req_term.saturating_sub(1)
                            } else {
                                req_term
                            };
                            format!(r#"{{"term":{resp_term},"vote_granted":true}}"#)
                        } else if first_line.contains("/append_entries") {
                            if peer_id == 3 {
                                // Peer 3 always lags at match_index = 1 (< commit_index = 2)!
                                format!(r#"{{"term":{req_term},"success":true,"match_index":1}}"#)
                            } else {
                                let prev_idx = parsed_body
                                    .as_ref()
                                    .and_then(|v| v.get("prev_log_index"))
                                    .and_then(|i| i.as_u64())
                                    .unwrap_or(0);
                                let max_idx = parsed_body
                                    .as_ref()
                                    .and_then(|v| v.get("entries"))
                                    .and_then(|e| e.as_array())
                                    .and_then(|arr| arr.last())
                                    .and_then(|last| last.get("index"))
                                    .and_then(|i| i.as_u64())
                                    .unwrap_or(prev_idx);
                                format!(r#"{{"term":{req_term},"success":true,"match_index":{max_idx}}}"#)
                            }
                        } else {
                            "{}".to_string()
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = s.write_all(resp.as_bytes());
                        let _ = s.flush();
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        mock_threads.push(h);
    }

    let addr1 = format!("127.0.0.1:{}", free_port());
    let mut peers1 = HashMap::new();
    peers1.insert(2u64, mock_addrs[0].clone());
    peers1.insert(3u64, mock_addrs[1].clone());

    let db1 = Arc::new(TrajectDb::open(DbConfig::new(dir.join("db1"))).unwrap());
    let mut cfg1 = MultiRaftNodeConfig::new(1, &addr1, dir.join("n1"));
    cfg1.heartbeat_ms = 25;
    cfg1.election_timeout_ms = 120;
    let n1 = MultiRaftClusterNode::spawn(cfg1).unwrap();
    let g1 = n1.add_shard(0, peers1, db1, None).unwrap();

    wait_until(Duration::from_secs(5), "node 1 becomes leader", || {
        g1.status().unwrap().role == RaftRole::Leader
    });

    // Propose and commit an entry at index >= 2 (quorum = {node 1, peer 2}; peer 3 lags at 1)
    let sp = Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        name: "tra155_commit".into(),
        ..Default::default()
    };
    let (idx, term, _) = g1
        .propose_cmd_local(MultiRaftCmd::from_spans(1, &[sp]), None)
        .unwrap()
        .unwrap();
    g1.wait_for_commit(idx, term, 1, Duration::from_secs(5)).unwrap();
    assert!(g1.status().unwrap().commit_index >= 2);

    // Stop peer 2 and let its ack window expire (> 300ms); peer 3 stays alive (keeping CheckQuorum
    // satisfied!) but lags at match_index = 1 < commit_index = 2.
    stop_peer2.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_millis(380));

    let transferred = n1.transfer_all_leaderships_gracefully(Duration::from_millis(800));
    assert_eq!(
        transferred, 0,
        "transfer must abort when no follower has match_index >= commit_index"
    );
    assert_eq!(
        timeout_now_hits.load(Ordering::Relaxed),
        0,
        "no TimeoutNow may be sent to a target with match_index < commit_index"
    );
    assert_eq!(
        g1.status().unwrap().role,
        RaftRole::Leader,
        "leader must remain Leader when no caught-up transfer target exists"
    );

    stop_mocks.store(true, Ordering::Release);
    n1.stop();
    for h in mock_threads {
        let _ = h.join();
    }
    let _ = fs::remove_dir_all(&dir);
}
