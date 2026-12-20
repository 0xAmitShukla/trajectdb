//! `multinode_cluster_bench --require-uncached` must fail when a shard's SQL result cache answers
//! a query during the soak, and must name that shard.
//!
//! The example source is compiled into this test as a module, so the test runs the client's own
//! topology read, `/metrics` reads and uncached verdict against a real coordinator and two real
//! `trajectdb serve` shards: one started with `--disable-query-cache`, one with its result cache
//! on. The same repeated `SELECT` is sent to both shards; the second one is answered from the
//! cache of the shard whose cache is on. The verdict must report that shard with its hit count and
//! must pass the shard whose cache is off.
//!
//! A second test runs the client end to end (`run`, which `main` calls) against a coordinator and
//! two shards with every result cache off, with `--require-uncached`, and checks the report it
//! writes, including the `invocation` block the result file's provenance is built from.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

#[allow(dead_code)]
#[path = "../examples/multinode_cluster_bench.rs"]
mod bench;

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

fn make_temp_dir(tag: &str) -> TempDir {
    let dir = std::env::temp_dir().join(format!(
        "cluster_bench_uncached_{tag}_{}_{}",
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

fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

/// One plain HTTP/1.1 request; returns the status code and body.
fn request(addr: &str, method: &str, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).unwrap();
    let raw = String::from_utf8_lossy(&buf).to_string();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    (status, body.to_string())
}

fn wait_ready(addr: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if TcpStream::connect(addr).is_ok() && request(addr, "GET", "/health").0 == 200 {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for {addr}");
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

/// Create a one-row table on the shard at `addr`, then run the same `SELECT` twice. A shard
/// with its result cache on answers the second `SELECT` from the cache.
fn repeat_select(addr: &str) {
    for (what, path) in [
        (
            "CREATE TABLE",
            "/?query=CREATE%20TABLE%20t%20(k%20Int64)%20ENGINE%20=%20MergeTree()%20ORDER%20BY%20k",
        ),
        ("INSERT", "/?query=INSERT%20INTO%20t%20VALUES%20(42)"),
        ("first SELECT", "/?query=SELECT%20COUNT(*)%20FROM%20t%20FORMAT%20JSONCompact"),
        ("second SELECT", "/?query=SELECT%20COUNT(*)%20FROM%20t%20FORMAT%20JSONCompact"),
    ] {
        let (st, body) = request(addr, "POST", path);
        assert_eq!(st, 200, "{addr}: {what} failed: {body}");
    }
}

#[test]
fn require_uncached_reports_the_shard_whose_result_cache_answered() {
    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let off_dir = make_temp_dir("off");
    let on_dir = make_temp_dir("on");
    let off_addr = format!("127.0.0.1:{}", free_port());
    let on_addr = format!("127.0.0.1:{}", free_port());
    let _off = spawn_serve(bin, &off_dir, &off_addr, true);
    let _on = spawn_serve(bin, &on_dir, &on_addr, false);
    wait_ready(&off_addr);
    wait_ready(&on_addr);

    let coord_addr = format!("127.0.0.1:{}", free_port());
    let shards = format!("0=http://{off_addr},1=http://{on_addr}");
    let _coord = ChildGuard(
        Command::new(bin)
            .args([
                "coordinator",
                "--bind",
                &coord_addr,
                "--shards",
                &shards,
                "--no-coord-query-cache",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    wait_ready(&coord_addr);

    // The client finds the shards through the coordinator's topology.
    let endpoints = bench::fetch_topology_endpoints(&coord_addr);
    assert_eq!(endpoints.len(), 2, "topology endpoints: {endpoints:?}");
    let endpoint_of = |addr: &str| -> String {
        endpoints
            .iter()
            .find(|e| e.trim_end_matches('/').ends_with(addr))
            .cloned()
            .unwrap_or_else(|| panic!("topology does not list {addr}: {endpoints:?}"))
    };
    let off_ep = endpoint_of(off_addr.as_str());
    let on_ep = endpoint_of(on_addr.as_str());

    // A real coordinator exports every counter the verdict needs, so --require-uncached can pass.
    let coord_before = bench::fetch_coord_metrics(&coord_addr);
    assert!(
        coord_before.reader_routed.is_some(),
        "the coordinator must export trajectdb_reader_routed_queries_total"
    );
    assert_eq!(coord_before.node.query_cache_enabled, Some(0), "coordinator cache switch");
    assert_eq!(
        coord_before.node.version.as_deref(),
        Some(env!("CARGO_PKG_VERSION")),
        "coordinator build_info"
    );

    let before: Vec<Result<bench::NodeMetrics, String>> = endpoints
        .iter()
        .map(String::as_str)
        .map(bench::scrape_shard)
        .collect();
    for (ep, read) in endpoints.iter().zip(&before) {
        let m = read.as_ref().unwrap_or_else(|e| panic!("{ep}: {e}"));
        let cache_on = u64::from(ep == &on_ep);
        assert_eq!(m.query_cache_enabled, Some(cache_on), "{ep}: cache switch");
        assert_eq!(m.version.as_deref(), Some(env!("CARGO_PKG_VERSION")), "{ep}: build_info");
    }

    for addr in [&off_addr, &on_addr] {
        repeat_select(addr);
    }

    let coord_after = bench::fetch_coord_metrics(&coord_addr);
    let endpoints_after = bench::fetch_topology_endpoints(&coord_addr);
    let windows: Vec<bench::ShardWindow> = endpoints
        .iter()
        .cloned()
        .zip(before)
        .map(|(endpoint, before)| {
            let after = bench::scrape_shard(&endpoint);
            bench::ShardWindow {
                endpoint,
                before,
                after,
            }
        })
        .collect();
    let reader_routed_delta = match (coord_before.reader_routed, coord_after.reader_routed) {
        (Some(b), Some(a)) => a.checked_sub(b),
        _ => None,
    };
    let violations = bench::uncached_violations(
        coord_after
            .cache_hits
            .saturating_sub(coord_before.cache_hits),
        reader_routed_delta,
        &endpoints,
        &endpoints_after,
        &windows,
    );

    let window = |ep: &str| {
        windows
            .iter()
            .find(|w| w.endpoint == ep)
            .unwrap_or_else(|| panic!("no window for {ep}"))
    };
    assert_eq!(
        window(off_ep.as_str()).hits_delta(),
        Some(0),
        "shard with its cache off"
    );
    let on_hits = window(on_ep.as_str())
        .hits_delta()
        .expect("both reads of the cached shard succeeded");
    assert!(on_hits >= 1, "the shard with its cache on must answer the repeated SELECT");

    // Exactly one reason, naming the cached shard and its hit count.
    assert_eq!(violations.len(), 1, "{violations:?}");
    assert!(
        violations[0].contains(&on_ep)
            && violations[0].contains(&format!("answered {on_hits} queries")),
        "{violations:?}"
    );

    // The shard whose cache is off passes on its own.
    let off_only = std::slice::from_ref(window(off_ep.as_str()));
    let one = [off_ep];
    assert!(
        bench::uncached_violations(0, Some(0), &one, &one, off_only).is_empty(),
        "a shard with its cache off must pass"
    );
}

#[test]
fn run_writes_an_uncached_report_with_its_invocation() {
    use trajectdb::codec::json::{self, JsonValue};

    let bin = env!("CARGO_BIN_EXE_trajectdb");
    let dirs = [make_temp_dir("run0"), make_temp_dir("run1")];
    let addrs = [
        format!("127.0.0.1:{}", free_port()),
        format!("127.0.0.1:{}", free_port()),
    ];
    let _shards: Vec<ChildGuard> = dirs
        .iter()
        .zip(&addrs)
        .map(|(dir, addr)| spawn_serve(bin, dir, addr, true))
        .collect();
    for addr in &addrs {
        wait_ready(addr);
    }
    let coord_addr = format!("127.0.0.1:{}", free_port());
    let shards = format!("0=http://{},1=http://{}", addrs[0], addrs[1]);
    let _coord = ChildGuard(
        Command::new(bin)
            .args([
                "coordinator",
                "--bind",
                &coord_addr,
                "--shards",
                &shards,
                "--no-coord-query-cache",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    wait_ready(&coord_addr);

    let out_dir = make_temp_dir("run_report");
    let out = out_dir.0.join("report.json");
    let args: Vec<String> = [
        "multinode_cluster_bench",
        "--coord",
        coord_addr.as_str(),
        "--traces",
        "100",
        "--clients",
        "2",
        "--duration-secs",
        "1",
        "--unique-nonce",
        "--require-uncached",
        "--out-json",
        out.to_str().unwrap(),
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    // Panics, failing this test, on a count mismatch, an HTTP error or any result-cache hit.
    bench::run(&args);

    let report = json::parse(&fs::read_to_string(&out).expect("report written")).expect("report is JSON");
    let int = |key: &str| {
        report
            .get(key)
            .and_then(JsonValue::as_i64)
            .unwrap_or_else(|| panic!("report.{key} must be an integer"))
    };
    assert_eq!(int("total_spans"), 200);
    assert_eq!(int("exact_scatter_gather_count"), 200);
    assert_eq!(int("exact_group_by_sum"), 200);
    assert_eq!(int("errors"), 0);
    assert_eq!(int("coord_query_cache_hits_delta"), 0);
    assert_eq!(int("shard_query_cache_hits_delta"), 0);
    assert_eq!(int("coord_reader_routed_queries_delta"), 0);
    assert!(int("total_queries") > 0, "the soak must answer queries");
    assert_eq!(report.get("uncached_verified"), Some(&JsonValue::Bool(true)));
    assert_eq!(
        report.get("uncached_violations").and_then(JsonValue::as_array).map(<[JsonValue]>::len),
        Some(0)
    );

    // Both shards, read before and after the soak, with their result caches off. Loopback
    // endpoints are not redacted.
    let shard_nodes = report
        .get("shard_nodes")
        .and_then(JsonValue::as_array)
        .expect("report.shard_nodes");
    let mut endpoints: Vec<&str> = shard_nodes
        .iter()
        .map(|n| n.get("endpoint").and_then(JsonValue::as_str).expect("shard endpoint"))
        .collect();
    endpoints.sort_unstable();
    let mut expected: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
    expected.sort_unstable();
    assert_eq!(endpoints, expected);
    for node in shard_nodes {
        assert_eq!(node.get("query_cache_enabled").and_then(JsonValue::as_i64), Some(0), "{node:?}");
        assert_eq!(node.get("query_cache_hits_delta").and_then(JsonValue::as_i64), Some(0), "{node:?}");
        assert_eq!(
            node.get("version").and_then(JsonValue::as_str),
            Some(env!("CARGO_PKG_VERSION")),
            "{node:?}"
        );
    }
    assert_eq!(
        report
            .get("coordinator")
            .and_then(|c| c.get("endpoint"))
            .and_then(JsonValue::as_str),
        Some(coord_addr.as_str())
    );

    // The invocation block: this process's argv (only home directories would change here) and
    // the sha256 of the running binary.
    let inv = report.get("invocation").expect("report.invocation");
    let argv: Vec<&str> = inv
        .get("argv")
        .and_then(JsonValue::as_array)
        .expect("invocation.argv")
        .iter()
        .filter_map(JsonValue::as_str)
        .collect();
    let no_hosts = bench::HostRedactor::new(std::iter::empty::<&str>());
    let want: Vec<String> = args.iter().map(|a| no_hosts.redact(a)).collect();
    assert_eq!(argv, want);
    let exe = std::env::current_exe().expect("current_exe");
    assert_eq!(
        inv.get("binary_sha256").and_then(JsonValue::as_str).map(str::to_string),
        bench::file_sha256_hex(&exe)
    );
    assert!(
        matches!(inv.get("build_profile"), Some(JsonValue::String(p)) if p.contains("opt-level")),
        "{inv:?}"
    );
}
