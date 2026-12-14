//! TRA-39 Regression Test: Shipped `trajectdb` binary with default cache settings and two
//! coordinator processes (`A` and `B`) over the same shard.
//! Runs 1000 loops of: query `B` with identical cacheable SELECT, write via `A`, wait for 2xx,
//! query `B` again -> ZERO `B` results may omit an acked write.
//!
//! Uses only CLI flags and HTTP endpoints present on the pre-fix baseline so it compiles and proves
//! failure there and passes after the TRA-39 fix.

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
        "trajectdb_tra39_{}_{}_{}",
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
        .set_read_timeout(Some(Duration::from_secs(10)))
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

fn wait_ready(addr: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(mut s) = TcpStream::connect(addr) {
            let _ = s.set_read_timeout(Some(Duration::from_millis(500)));
            let req = format!("GET /health HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
            if s.write_all(req.as_bytes()).is_ok() {
                let mut buf = String::new();
                if s.read_to_string(&mut buf).is_ok() && buf.contains(" 200 ") {
                    return;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for {addr} /health");
}

fn parse_count_from_query_resp(body: &str) -> u64 {
    let v = json::parse(body).unwrap_or_else(|e| panic!("invalid JSON ({e}): {body}"));
    let rows = v
        .get("rows")
        .and_then(|r| r.as_array())
        .unwrap_or_else(|| panic!("missing rows in query resp: {body}"));
    let first_row = rows
        .first()
        .unwrap_or_else(|| panic!("missing first row in query resp: {body}"));
    first_row
        .get("c")
        .or_else(|| first_row.as_array().and_then(|a| a.first()))
        .and_then(|c| c.as_u64())
        .unwrap_or_else(|| panic!("missing integer count in query resp: {body}"))
}

#[test]
fn test_tra39_two_coordinators_default_settings_1000_read_after_write_loops() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let dir = make_temp_dir("two_coords");

    let shard_port = free_port();
    let coord_a_port = free_port();
    let coord_b_port = free_port();
    let shard_addr = format!("127.0.0.1:{shard_port}");
    let coord_a_addr = format!("127.0.0.1:{coord_a_port}");
    let coord_b_addr = format!("127.0.0.1:{coord_b_port}");

    let _shard = ChildGuard(
        Command::new(bin)
            .args([
                "serve",
                "--bind",
                &shard_addr,
                "--data",
                dir.join("shard0").to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn shard"),
    );
    wait_ready(&shard_addr, Duration::from_secs(15));

    let shard_url = format!("http://{shard_addr}");
    let _coord_a = ChildGuard(
        Command::new(bin)
            .args(["coordinator", "--bind", &coord_a_addr, "--shards", &shard_url])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn coordinator A"),
    );
    let _coord_b = ChildGuard(
        Command::new(bin)
            .args(["coordinator", "--bind", &coord_b_addr, "--shards", &shard_url])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn coordinator B"),
    );
    wait_ready(&coord_a_addr, Duration::from_secs(15));
    wait_ready(&coord_b_addr, Duration::from_secs(15));

    let query_body = r#"{"sql":"SELECT count() AS c FROM spans"}"#;

    // Warm B twice before loop 0 (exact repro step 2)
    let (st0, b0) = http_request(&coord_b_addr, "POST", "/api/v1/query", query_body);
    assert_eq!(st0, 200, "initial query on B failed: {b0}");
    assert_eq!(parse_count_from_query_resp(&b0), 0);
    let (st0b, b0b) = http_request(&coord_b_addr, "POST", "/api/v1/query", query_body);
    assert_eq!(st0b, 200, "second warm query on B failed: {b0b}");
    assert_eq!(parse_count_from_query_resp(&b0b), 0);

    // 1000 loops: query B -> write via A -> wait for 2xx -> query B again!
    for i in 1..=1000u64 {
        let (st_pre, body_pre) = http_request(&coord_b_addr, "POST", "/api/v1/query", query_body);
        assert_eq!(st_pre, 200, "loop {i} pre-write query B failed: {body_pre}");
        assert_eq!(
            parse_count_from_query_resp(&body_pre),
            i - 1,
            "loop {i} pre-write count mismatch on B"
        );

        let tid = format!("{:032x}", i);
        let sid = format!("{:016x}", i);
        let ingest_body = format!(
            r#"{{"spans":[{{"trace_id":"{tid}","span_id":"{sid}","name":"tra39_span_{i}","kind":"llm"}}]}}"#
        );
        let (st_w, body_w) =
            http_request(&coord_a_addr, "POST", "/api/v1/spans/batch", &ingest_body);
        assert!(
            (200..300).contains(&st_w),
            "loop {i} write via A failed with HTTP {st_w}: {body_w}"
        );

        let (st_post, body_post) =
            http_request(&coord_b_addr, "POST", "/api/v1/query", query_body);
        assert_eq!(st_post, 200, "loop {i} post-write query B failed: {body_post}");
        let got_b = parse_count_from_query_resp(&body_post);
        assert_eq!(
            got_b, i,
            "TRA-39 violation at loop {i}: coordinator B returned stale count {got_b} after coordinator A acked write #{i}!"
        );
    }

    // Positive control: coordinator A also reports 1000
    let (st_a, body_a) = http_request(&coord_a_addr, "POST", "/api/v1/query", query_body);
    assert_eq!(st_a, 200);
    assert_eq!(parse_count_from_query_resp(&body_a), 1000);

    drop(_coord_b);
    drop(_coord_a);
    drop(_shard);
    let _ = fs::remove_dir_all(&dir);
}
