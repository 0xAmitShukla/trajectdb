//! The cluster benchmark client records, for the coordinator and every shard, which build ran
//! and whether its SQL result cache was on. It reads both from `GET /metrics`:
//! `trajectdb_build_info{version=...,git_sha=...} 1` on every process,
//! `trajectdb_query_cache_enabled` on `serve`, and `trajectdb_coordinator_query_cache_enabled`
//! on `coordinator`. This test starts real processes and checks that the gauges follow the
//! `--disable-query-cache` and `--coord-query-cache` switches.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

fn make_temp_dir(tag: &str) -> TempDir {
    let dir = std::env::temp_dir().join(format!(
        "cluster_bench_metrics_{tag}_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    TempDir(dir)
}

fn get(addr: &str, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).unwrap();
    let status = resp
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body = resp.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
    (status, body)
}

fn wait_ready(addr: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if TcpStream::connect(addr).is_ok() && get(addr, "/health").0 == 200 {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for {addr}");
}

fn metric_line(metrics: &str, prefix: &str) -> String {
    metrics
        .lines()
        .find(|l| l.starts_with(prefix))
        .unwrap_or_else(|| panic!("missing {prefix} in /metrics:\n{metrics}"))
        .to_string()
}

fn spawn_serve(bin: &str, dir: &TempDir, addr: &str, disable_cache: bool) -> ChildGuard {
    let mut args = vec![
        "serve".to_string(),
        "--data".into(),
        dir.0.to_str().unwrap().into(),
        "--bind".into(),
        addr.into(),
        "--wal-fsync-every".into(),
        "0".into(),
    ];
    if disable_cache {
        args.push("--disable-query-cache".into());
    }
    ChildGuard(
        Command::new(bin)
            .args(&args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    )
}

fn spawn_coordinator(bin: &str, addr: &str, shards: &str, cache_on: bool) -> ChildGuard {
    let mut args = vec!["coordinator", "--bind", addr, "--shards", shards];
    if cache_on {
        args.push("--coord-query-cache");
    }
    ChildGuard(
        Command::new(bin)
            .args(&args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    )
}

fn assert_build_info(metrics: &str, who: &str) {
    let line = metric_line(metrics, "trajectdb_build_info{");
    assert!(
        line.contains(&format!("version=\"{}\"", env!("CARGO_PKG_VERSION"))),
        "{who}: build_info must carry the package version: {line}"
    );
    assert!(line.contains("git_sha=\""), "{who}: build_info must carry git_sha: {line}");
    assert!(line.ends_with("} 1"), "{who}: build_info value must be 1: {line}");
}

#[test]
fn cluster_nodes_report_build_and_result_cache_state_in_metrics() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");

    let off_dir = make_temp_dir("shard_off");
    let off_addr = format!("127.0.0.1:{}", free_port());
    let _shard_off = spawn_serve(bin, &off_dir, &off_addr, true);
    let on_dir = make_temp_dir("shard_on");
    let on_addr = format!("127.0.0.1:{}", free_port());
    let _shard_on = spawn_serve(bin, &on_dir, &on_addr, false);
    wait_ready(&off_addr);
    wait_ready(&on_addr);

    for (addr, expected) in [(&off_addr, "0"), (&on_addr, "1")] {
        let (st, metrics) = get(addr, "/metrics");
        assert_eq!(st, 200, "shard {addr} /metrics: {metrics}");
        assert_build_info(&metrics, addr);
        assert_eq!(
            metric_line(&metrics, "trajectdb_query_cache_enabled "),
            format!("trajectdb_query_cache_enabled {expected}"),
            "shard {addr}"
        );
        // The hit counter the client diffs is still exported next to the new gauges.
        metric_line(&metrics, "trajectdb_query_cache_hits_total ");
    }

    let shards_spec = format!("0=http://{off_addr},1=http://{on_addr}");
    for cache_on in [false, true] {
        let coord_addr = format!("127.0.0.1:{}", free_port());
        let _coord = spawn_coordinator(bin, &coord_addr, &shards_spec, cache_on);
        wait_ready(&coord_addr);
        let (st, metrics) = get(&coord_addr, "/metrics");
        assert_eq!(st, 200, "coordinator /metrics: {metrics}");
        assert_build_info(&metrics, "coordinator");
        assert_eq!(
            metric_line(&metrics, "trajectdb_coordinator_query_cache_enabled "),
            format!("trajectdb_coordinator_query_cache_enabled {}", u8::from(cache_on)),
        );
        // The topology lists both shard endpoints, which is where the client finds the shards
        // whose counters it reads.
        let (st, topo) = get(&coord_addr, "/api/v1/cluster/topology");
        assert_eq!(st, 200, "topology: {topo}");
        assert!(topo.contains(&format!("http://{off_addr}")), "{topo}");
        assert!(topo.contains(&format!("http://{on_addr}")), "{topo}");
    }
}
