//! Multi-Machine Distributed TrajectDB Cluster Benchmark & Chaos Client.
//!
//! Connects to a live external TrajectDB Coordinator (`--coord 127.0.0.1:4320` or `<ip>:<port>`)
//! routing across separate physical/VM shard servers over real VPC TCP, and measures:
//!   1. Consistent-hash distributed batch ingest throughput across all remote shard VMs
//!   2. Exact cross-VM scatter-gather SQL verification (`COUNT(*)`, `GROUP BY`, `SUM`)
//!   3. Multi-client concurrent scatter-gather SQL throughput & P50/P95/P99 latency
//!   4. Post-chaos exact row-count audit mode (`--verify-only --expected-spans N`)
//!
//! The report records the client's own argv and build, and for the coordinator and every shard
//! endpoint listed by the topology: the build (`trajectdb_build_info`), whether the result cache
//! is on, and the result-cache hit counters read before and after the soak. With
//! `--require-uncached` the run fails unless the coordinator, every shard and the reader pool
//! show zero result-cache hits and every one of those counters could be read.
//!
//! The report also carries an `invocation` block (the redacted argv, the file name and sha256 of
//! this binary, and the commit and Cargo profile it was built with), from which
//! `benchmarks/cluster/record_provenance.py` builds the `provenance` block of the committed result
//! file (`benchmarks/schema/bench_result_v2.json`). Every non-loopback host the report would name
//! (in the argv, the coordinator and shard endpoints, and the error and violation messages) is
//! written as `<host-N>`, numbered in the order the hosts were first seen, and home directories
//! as `~`, so a published report shows which endpoints share a host without naming an address.
//!
//! Usage:
//!   # Full ingest + concurrent scatter-gather benchmark:
//!   ./target/release/examples/multinode_cluster_bench \
//!     --coord 127.0.0.1:4320 --traces 25000 --clients 32 --duration-secs 30 \
//!     --out-json /data/multinode_report.json
//!
//!   # Post-SIGKILL / VM-restart durability check:
//!   ./target/release/examples/multinode_cluster_bench \
//!     --coord 127.0.0.1:4320 --verify-only --expected-spans 50000

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use trajectdb::codec::json::{self, JsonValue};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (((sorted.len() - 1) as f64) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn http_req(addr: &str, method: &str, path: &str, body: &[u8]) -> std::io::Result<(u16, String)> {
    let mut stream = TcpStream::connect(addr)?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes())?;
    if !body.is_empty() {
        stream.write_all(body)?;
    }
    stream.flush()?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw)?;
    let Some(split) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "incomplete HTTP response",
        ));
    };
    let head = String::from_utf8_lossy(&raw[..split]);
    let status: u16 = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    Ok((status, String::from_utf8_lossy(&raw[split + 4..]).to_string()))
}

fn parse_prometheus_counter(metrics: &str, key: &str) -> Option<u64> {
    for line in metrics.lines() {
        if let Some(rest) = line.strip_prefix(key)
            && let Some(val) = rest.strip_prefix(' ')
            && let Ok(n) = val.trim().parse::<u64>()
        {
            return Some(n);
        }
    }
    None
}

/// Parse one labelled sample `name{k="v",...} value` into its labels and value text.
/// Returns `None` when `line` is not a labelled sample of `name` or is malformed.
fn parse_labeled_sample(line: &str, name: &str) -> Option<(BTreeMap<String, String>, String)> {
    let rest = line.strip_prefix(name)?.strip_prefix('{')?;
    let mut labels = BTreeMap::new();
    let mut chars = rest.chars();
    loop {
        let mut key = String::new();
        loop {
            match chars.next()? {
                '}' if key.trim().is_empty() => {
                    let value: String = chars.collect();
                    return Some((labels, value.trim().to_string()));
                }
                ',' if key.trim().is_empty() => {}
                '=' => break,
                c => key.push(c),
            }
        }
        if chars.next()? != '"' {
            return None;
        }
        let mut val = String::new();
        loop {
            match chars.next()? {
                '\\' => match chars.next()? {
                    'n' => val.push('\n'),
                    c => val.push(c),
                },
                '"' => break,
                c => val.push(c),
            }
        }
        labels.insert(key.trim().to_string(), val);
    }
}

/// Build and result-cache facts one node reports on `GET /metrics`.
///
/// This type, the `/metrics` and topology readers and the uncached verdict are `pub(crate)`
/// because `tests/e2e_cluster_bench_require_uncached.rs` compiles this file as a module and runs
/// them against real `trajectdb` processes.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct NodeMetrics {
    /// `version` label of `trajectdb_build_info`.
    pub(crate) version: Option<String>,
    /// `git_sha` label of `trajectdb_build_info`.
    pub(crate) git_sha: Option<String>,
    /// 1 when the node's SQL result cache is on, 0 when it is off.
    pub(crate) query_cache_enabled: Option<u64>,
    /// Cumulative result-cache hits.
    pub(crate) query_cache_hits: Option<u64>,
}

fn parse_node_metrics(metrics: &str, cache_enabled_key: &str, cache_hits_key: &str) -> NodeMetrics {
    let build = metrics
        .lines()
        .find_map(|l| parse_labeled_sample(l, "trajectdb_build_info"));
    NodeMetrics {
        version: build.as_ref().and_then(|(l, _)| l.get("version").cloned()),
        git_sha: build.as_ref().and_then(|(l, _)| l.get("git_sha").cloned()),
        query_cache_enabled: parse_prometheus_counter(metrics, cache_enabled_key),
        query_cache_hits: parse_prometheus_counter(metrics, cache_hits_key),
    }
}

/// Coordinator counters read before and after the soak.
pub(crate) struct CoordMetrics {
    pub(crate) scatter: u64,
    pub(crate) cache_hits: u64,
    /// Queries the coordinator sent to stateless reader pods. Reader pods are not in the
    /// topology, so their result caches cannot be read by this client.
    pub(crate) reader_routed: Option<u64>,
    pub(crate) node: NodeMetrics,
}

pub(crate) fn fetch_coord_metrics(addr: &str) -> CoordMetrics {
    let (st, body) = http_req(addr, "GET", "/metrics", &[]).expect("GET /metrics");
    assert_eq!(st, 200, "/metrics failed: {body}");
    let scatter = parse_prometheus_counter(&body, "trajectdb_coordinator_scatter_queries_total")
        .expect("missing trajectdb_coordinator_scatter_queries_total");
    let cache_hits = parse_prometheus_counter(&body, "trajectdb_coordinator_query_cache_hits_total")
        .expect("missing trajectdb_coordinator_query_cache_hits_total");
    CoordMetrics {
        scatter,
        cache_hits,
        reader_routed: parse_prometheus_counter(&body, "trajectdb_reader_routed_queries_total"),
        node: parse_node_metrics(
            &body,
            "trajectdb_coordinator_query_cache_enabled",
            "trajectdb_coordinator_query_cache_hits_total",
        ),
    }
}

/// Every shard endpoint listed by `GET /api/v1/cluster/topology`, sorted and deduplicated.
fn topology_shard_endpoints(topo: &JsonValue) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    if let Some(shards) = topo.get("shards").and_then(|s| s.as_array()) {
        for shard in shards {
            if let Some(eps) = shard.get("endpoints").and_then(|e| e.as_array()) {
                out.extend(eps.iter().filter_map(|e| e.as_str().map(str::to_string)));
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

pub(crate) fn fetch_topology_endpoints(coord_addr: &str) -> Vec<String> {
    match http_req(coord_addr, "GET", "/api/v1/cluster/topology", &[]) {
        Ok((200, body)) => json::parse(&body)
            .map(|v| topology_shard_endpoints(&v))
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// Read one shard endpoint's `/metrics`. `Err` says why the counters could not be read; the
/// caller treats that as unverified, never as zero hits.
pub(crate) fn scrape_shard(endpoint: &str) -> Result<NodeMetrics, String> {
    let addr = if let Some(rest) = endpoint.strip_prefix("http://") {
        rest.trim_end_matches('/')
    } else if endpoint.contains("://") {
        return Err(format!(
            "{endpoint}: this client reads plain http:// shard endpoints only"
        ));
    } else {
        endpoint.trim_end_matches('/')
    };
    match http_req(addr, "GET", "/metrics", &[]) {
        Ok((200, body)) => {
            let m = parse_node_metrics(
                &body,
                "trajectdb_query_cache_enabled",
                "trajectdb_query_cache_hits_total",
            );
            if m.query_cache_hits.is_none() {
                return Err(format!(
                    "{endpoint}: GET /metrics has no trajectdb_query_cache_hits_total"
                ));
            }
            Ok(m)
        }
        Ok((st, body)) => Err(format!(
            "{endpoint}: GET /metrics returned HTTP {st}: {}",
            body.trim()
        )),
        Err(e) => Err(format!("{endpoint}: GET /metrics failed: {e}")),
    }
}

/// One shard endpoint's counters around the soak.
pub(crate) struct ShardWindow {
    pub(crate) endpoint: String,
    pub(crate) before: Result<NodeMetrics, String>,
    pub(crate) after: Result<NodeMetrics, String>,
}

impl ShardWindow {
    /// Result-cache hits during the soak, when both reads succeeded and the counter did not go
    /// backwards.
    pub(crate) fn hits_delta(&self) -> Option<u64> {
        let b = self.before.as_ref().ok()?.query_cache_hits?;
        let a = self.after.as_ref().ok()?.query_cache_hits?;
        a.checked_sub(b)
    }
}

/// Every reason the soak cannot count as served without any result cache. Empty when the
/// coordinator, every shard listed by the topology and the reader pool all show zero hits.
pub(crate) fn uncached_violations(
    coord_cache_hits_delta: u64,
    reader_routed_delta: Option<u64>,
    endpoints_before: &[String],
    endpoints_after: &[String],
    shards: &[ShardWindow],
) -> Vec<String> {
    let mut out = Vec::new();
    if coord_cache_hits_delta != 0 {
        out.push(format!(
            "coordinator query result cache answered {coord_cache_hits_delta} queries"
        ));
    }
    match reader_routed_delta {
        None => out.push(
            "coordinator trajectdb_reader_routed_queries_total could not be read before and after the soak"
                .to_string(),
        ),
        Some(0) => {}
        Some(n) => out.push(format!(
            "{n} queries went to stateless reader pods, which the topology does not list and this client does not read"
        )),
    }
    if endpoints_before.is_empty() {
        out.push("the topology lists no shard endpoints".to_string());
    }
    if endpoints_before != endpoints_after {
        out.push(format!(
            "the shard endpoint set changed during the soak: {endpoints_before:?} -> {endpoints_after:?}"
        ));
    }
    for w in shards {
        match (&w.before, &w.after) {
            (Err(e), _) | (_, Err(e)) => out.push(format!("shard counters not read: {e}")),
            (Ok(b), Ok(a)) => match (b.query_cache_hits, a.query_cache_hits) {
                (Some(bh), Some(ah)) if ah < bh => out.push(format!(
                    "{}: trajectdb_query_cache_hits_total went from {bh} to {ah} (process restarted?)",
                    w.endpoint
                )),
                (Some(bh), Some(ah)) if ah > bh => out.push(format!(
                    "{}: shard query result cache answered {} queries",
                    w.endpoint,
                    ah - bh
                )),
                (Some(_), Some(_)) => {}
                _ => out.push(format!(
                    "{}: trajectdb_query_cache_hits_total missing",
                    w.endpoint
                )),
            },
        }
    }
    out
}

/// True when every node reported a version and a source revision and all of them are equal.
/// A `git_sha` of `unknown` (a build that did not set `TRAJECTDB_GIT_SHA`) or an empty value
/// records no revision, so it never counts as the same build.
fn same_build_on_every_node(nodes: &[&NodeMetrics]) -> bool {
    let Some(&first) = nodes.first() else {
        return false;
    };
    let key = |n: &NodeMetrics| (n.version.clone(), n.git_sha.clone());
    let known = |v: &Option<String>| {
        v.as_deref()
            .is_some_and(|s| !s.trim().is_empty() && s.trim() != "unknown")
    };
    let k0 = key(first);
    known(&k0.0) && known(&k0.1) && nodes.iter().all(|&n| key(n) == k0)
}

/// `arg` with each home directory (`/home/<user>`, `/Users/<user>`) shown as `~`, so a published
/// report does not name the account that ran it.
fn redact_home_dirs(arg: &str) -> String {
    let mut out = arg.to_string();
    for prefix in ["/home/", "/Users/"] {
        while let Some(start) = out.find(prefix) {
            let name_start = start + prefix.len();
            let name_end = out[name_start..]
                .find(|c: char| c == '/' || c == ',' || c.is_whitespace())
                .map_or(out.len(), |i| name_start + i);
            out.replace_range(start..name_end, "~");
        }
    }
    out
}

/// Host of an endpoint or address: `http://10.0.0.2:4318/`, `10.0.0.2:4318` and `10.0.0.2` give
/// `10.0.0.2`, and `[fd00::2]:4318` gives `fd00::2`.
fn endpoint_host(endpoint: &str) -> Option<&str> {
    let rest = endpoint.split_once("://").map_or(endpoint, |(_, r)| r);
    let authority = rest.split('/').next().unwrap_or(rest);
    let authority = authority.rsplit_once('@').map_or(authority, |(_, a)| a);
    let host = if let Some(bracketed) = authority.strip_prefix('[') {
        bracketed.split_once(']').map(|(h, _)| h)?
    } else {
        authority.split_once(':').map_or(authority, |(h, _)| h)
    };
    (!host.is_empty()).then_some(host)
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || host == "::1" || host.starts_with("127.")
}

/// Hides the non-loopback hosts a report would otherwise name. Each host gets a placeholder
/// `<host-N>`, numbered in the order the hosts were first seen, so a published report still shows
/// which endpoints share a host. Loopback hosts are kept. Home directories are shown as `~`.
pub(crate) struct HostRedactor {
    hosts: Vec<String>,
}

impl HostRedactor {
    /// Collects the hosts of `endpoints` (addresses or URLs), in order.
    pub(crate) fn new<S: AsRef<str>>(endpoints: impl IntoIterator<Item = S>) -> Self {
        let mut hosts: Vec<String> = Vec::new();
        for endpoint in endpoints {
            if let Some(host) = endpoint_host(endpoint.as_ref())
                && !is_loopback_host(host)
                && !hosts.iter().any(|h| h == host)
            {
                hosts.push(host.to_string());
            }
        }
        HostRedactor { hosts }
    }

    /// `text` with home directories shown as `~` and every collected host replaced by its
    /// placeholder. A host is replaced only where it stands alone, so `10.0.0.3` never matches
    /// inside `10.0.0.31` or `a10.0.0.3`.
    pub(crate) fn redact(&self, text: &str) -> String {
        let text = redact_home_dirs(text);
        let is_name_char = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_');
        let mut out = String::with_capacity(text.len());
        let mut i = 0;
        'scan: while let Some(c) = text[i..].chars().next() {
            if !text[..i].chars().next_back().is_some_and(is_name_char) {
                for (n, host) in self.hosts.iter().enumerate() {
                    let end = i + host.len();
                    if text[i..].starts_with(host.as_str())
                        && !text[end..].chars().next().is_some_and(is_name_char)
                    {
                        out.push_str("<host-");
                        out.push_str(&n.to_string());
                        out.push('>');
                        i = end;
                        continue 'scan;
                    }
                }
            }
            out.push(c);
            i += c.len_utf8();
        }
        out
    }
}

/// Lower-case hex SHA-256 of the file at `path`, or None when it cannot be read.
pub(crate) fn file_sha256_hex(path: &Path) -> Option<String> {
    use std::fmt::Write as _;
    let digest = trajectdb::crypto::blake3::sha256(&fs::read(path).ok()?);
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    Some(hex)
}

/// The report's `invocation` block: `args` with hosts and home directories hidden by `redactor`,
/// the file name and sha256 of the running binary, the commit and Cargo profile it was built with
/// (both set by `build.rs`) and whether debug assertions were on.
/// `benchmarks/cluster/record_provenance.py` builds the result file's `provenance` block from it.
/// A fact this process cannot read is null, never a placeholder.
pub(crate) fn invocation_json(args: &[String], redactor: &HostRedactor) -> JsonValue {
    let exe = std::env::current_exe().ok();
    let opt_string = |v: Option<String>| v.map_or(JsonValue::Null, JsonValue::String);
    let git_sha = match trajectdb::engine::BUILD_GIT_SHA {
        "unknown" | "" => None,
        sha => Some(sha.to_string()),
    };
    let mut o: BTreeMap<String, JsonValue> = BTreeMap::new();
    o.insert(
        "argv".into(),
        JsonValue::Array(
            args.iter()
                .map(|a| JsonValue::String(redactor.redact(a)))
                .collect(),
        ),
    );
    o.insert(
        "binary_name".into(),
        opt_string(
            exe.as_deref()
                .and_then(Path::file_name)
                .map(|n| n.to_string_lossy().into_owned()),
        ),
    );
    o.insert(
        "binary_sha256".into(),
        opt_string(exe.as_deref().and_then(file_sha256_hex)),
    );
    o.insert("git_sha".into(), opt_string(git_sha));
    o.insert(
        "build_profile".into(),
        opt_string(option_env!("TRAJECTDB_BUILD_PROFILE").map(str::to_string)),
    );
    o.insert(
        "debug_assertions".into(),
        JsonValue::Bool(cfg!(debug_assertions)),
    );
    JsonValue::Object(o)
}

fn opt_str_json(v: Option<&String>) -> JsonValue {
    v.map_or(JsonValue::Null, |s| JsonValue::String(s.clone()))
}

fn opt_u64_json(v: Option<u64>) -> JsonValue {
    v.map_or(JsonValue::Null, |n| JsonValue::Int(n as i64))
}

fn node_json(endpoint: Option<&str>, m: Option<&NodeMetrics>) -> BTreeMap<String, JsonValue> {
    let mut o = BTreeMap::new();
    if let Some(ep) = endpoint {
        o.insert("endpoint".to_string(), JsonValue::String(ep.to_string()));
    }
    o.insert("version".to_string(), opt_str_json(m.and_then(|m| m.version.as_ref())));
    o.insert("git_sha".to_string(), opt_str_json(m.and_then(|m| m.git_sha.as_ref())));
    o.insert(
        "query_cache_enabled".to_string(),
        opt_u64_json(m.and_then(|m| m.query_cache_enabled)),
    );
    o
}

fn shard_window_json(w: &ShardWindow, redactor: &HostRedactor) -> JsonValue {
    let endpoint = redactor.redact(&w.endpoint);
    let mut o = node_json(
        Some(endpoint.as_str()),
        w.after.as_ref().or(w.before.as_ref()).ok(),
    );
    o.insert(
        "query_cache_hits_before".to_string(),
        opt_u64_json(w.before.as_ref().ok().and_then(|m| m.query_cache_hits)),
    );
    o.insert(
        "query_cache_hits_after".to_string(),
        opt_u64_json(w.after.as_ref().ok().and_then(|m| m.query_cache_hits)),
    );
    o.insert("query_cache_hits_delta".to_string(), opt_u64_json(w.hits_delta()));
    let errors: Vec<JsonValue> = [&w.before, &w.after]
        .into_iter()
        .filter_map(|r| r.as_ref().err().map(|e| JsonValue::String(redactor.redact(e))))
        .collect();
    o.insert("errors".to_string(), JsonValue::Array(errors));
    JsonValue::Object(o)
}

fn query_total_count(addr: &str) -> i64 {
    let (st, resp) = http_req(
        addr,
        "POST",
        "/api/v1/query",
        br#"{"sql":"SELECT COUNT(*) AS cnt FROM spans"}"#,
    )
    .expect("COUNT(*) HTTP call");
    assert_eq!(st, 200, "COUNT(*) returned HTTP {st}: {resp}");
    let v = json::parse(&resp).expect("parse COUNT(*) JSON");
    v.get("rows")
        .and_then(|r| r.as_array())
        .and_then(|a| a.first())
        .and_then(|row| row.get("cnt").and_then(|x| x.as_i64()))
        .expect("missing cnt field")
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    run(&args);
}

/// Runs the client with `args`, the program name first as in `std::env::args`. `main` passes the
/// process arguments; `tests/e2e_cluster_bench_require_uncached.rs` calls this against real
/// processes.
pub(crate) fn run(args: &[String]) {
    let mut coord_addr = String::from("127.0.0.1:4320");
    let mut traces: usize = 20_000;
    let mut clients: usize = 32;
    let mut duration_secs: u64 = 30;
    let mut verify_only = false;
    let mut require_uncached = false;
    let mut unique_nonce = false;
    let mut expected_spans: i64 = 0;
    let mut out_json: Option<PathBuf> = None;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--coord" => {
                i += 1;
                coord_addr = args[i]
                    .trim_start_matches("http://")
                    .trim_end_matches('/')
                    .to_string();
            }
            "--traces" => {
                i += 1;
                traces = args[i].parse().expect("traces");
            }
            "--clients" => {
                i += 1;
                clients = args[i].parse().expect("clients");
            }
            "--duration-secs" => {
                i += 1;
                duration_secs = args[i].parse().expect("duration-secs");
            }
            "--verify-only" => verify_only = true,
            "--require-uncached" => require_uncached = true,
            "--unique-nonce" => unique_nonce = true,
            "--expected-spans" => {
                i += 1;
                expected_spans = args[i].parse().expect("expected-spans");
            }
            "--out-json" => {
                i += 1;
                out_json = Some(PathBuf::from(&args[i]));
            }
            other => panic!("unknown arg: {other}"),
        }
        i += 1;
    }

    if verify_only {
        let got = query_total_count(&coord_addr);
        assert_eq!(
            got, expected_spans,
            "POST-CHAOS COUNT MISMATCH: got {got}, expected {expected_spans}"
        );
        println!("{{\"verify_only\":true,\"expected_spans\":{expected_spans},\"actual_spans\":{got},\"exact_match\":true}}");
        return;
    }

    // 1. Check live multi-machine topology
    let (st, topo) = http_req(&coord_addr, "GET", "/api/v1/cluster/topology", &[])
        .expect("topology probe");
    assert_eq!(st, 200, "topology probe failed: {topo}");
    let topo_json = json::parse(&topo).expect("parse topology");
    let shard_count = topo_json
        .get("shard_count")
        .and_then(|x| x.as_i64())
        .unwrap_or(0);
    assert!(shard_count >= 2, "expected >= 2 shards in topology: {topo}");

    // 2. Parallel 8-worker consistent-hash distributed batch ingest over real VPC TCP
    let total_spans = traces * 2;
    let t_ing = Instant::now();
    let ing_workers = 8usize;
    let traces_per_worker = traces.div_ceil(ing_workers);
    let mut ing_handles = Vec::with_capacity(ing_workers);
    let addr_arc = Arc::new(coord_addr.clone());
    for wid in 0..ing_workers {
        let lo = wid * traces_per_worker;
        let hi = ((wid + 1) * traces_per_worker).min(traces);
        if lo >= hi {
            continue;
        }
        let addr = Arc::clone(&addr_arc);
        ing_handles.push(std::thread::spawn(move || {
            let models = ["claude-sonnet-4", "gpt-4.1", "gemini-2.5-pro", "llama-4"];
            let batch_traces = 250usize;
            for bs in (lo..hi).step_by(batch_traces) {
                let be = (bs + batch_traces).min(hi);
                let mut arr = Vec::with_capacity((be - bs) * 2);
                for tr in bs..be {
                    let tid = TraceId::new_random();
                    let root = SpanId::new_random();
                    for s_idx in 0..2u32 {
                        let sp = Span {
                            trace_id: tid,
                            span_id: if s_idx == 0 { root } else { SpanId::new_random() },
                            parent_span_id: if s_idx == 0 { None } else { Some(root) },
                            user_id: format!("u{}", tr % 100),
                            conversation_id: format!("c{}", tr % 200),
                            agent_name: "MultiNodeAgent".into(),
                            name: format!("step_{s_idx}"),
                            kind: if s_idx == 0 {
                                SpanKind::Llm
                            } else {
                                SpanKind::Tool
                            },
                            model: models[tr % models.len()].into(),
                            start_ns: 1_730_000_000_000_000_000
                                + (tr as u64 * 2 + s_idx as u64) * 1_000_000,
                            end_ns: 1_730_000_000_000_000_000
                                + (tr as u64 * 2 + s_idx as u64) * 1_000_000
                                + 45_000_000,
                            status: SpanStatus::Ok,
                            input_tokens: 450,
                            output_tokens: 130,
                            cost_usd: 0.003,
                            step_index: s_idx,
                            ..Span::default()
                        };
                        arr.push(sp.to_json());
                    }
                }
                let body = JsonValue::Array(arr).to_canonical_string();
                let (st, resp) = http_req(&addr, "POST", "/api/v1/spans/batch", body.as_bytes())
                    .expect("distributed batch HTTP");
                assert_eq!(st, 201, "batch ingest failed: {resp}");
            }
        }));
    }
    for h in ing_handles {
        h.join().expect("ingest worker panicked");
    }

    let (st, flush_resp) = http_req(&coord_addr, "POST", "/api/v1/admin/flush", b"{}")
        .expect("broadcast flush");
    assert_eq!(st, 200, "broadcast flush failed: {flush_resp}");
    let ingest_secs = t_ing.elapsed().as_secs_f64();
    let ingest_spans_per_sec = (total_spans as f64) / ingest_secs;

    // 3. Exact cross-VM scatter-gather COUNT(*) & GROUP BY parity check
    let got_cnt = query_total_count(&coord_addr);
    assert_eq!(
        got_cnt, total_spans as i64,
        "scatter-gather COUNT(*) mismatch: got {got_cnt}, want {total_spans}"
    );
    let (st, gb_resp) = http_req(
        &coord_addr,
        "POST",
        "/api/v1/query",
        br#"{"sql":"SELECT model, COUNT(*) AS c, SUM(input_tokens) AS tok FROM spans GROUP BY model ORDER BY model ASC"}"#,
    )
    .expect("GROUP BY HTTP");
    assert_eq!(st, 200, "GROUP BY failed: {gb_resp}");
    let gb_json = json::parse(&gb_resp).expect("parse GROUP BY");
    let gb_sum: i64 = gb_json
        .get("rows")
        .and_then(|r| r.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|row| row.get("c").and_then(|x| x.as_i64()))
                .sum()
        })
        .unwrap_or(0);
    assert_eq!(
        gb_sum, total_spans as i64,
        "cross-VM GROUP BY sum mismatch: {gb_sum} != {total_spans}"
    );

    // 4. Multi-client concurrent cross-VM scatter-gather SQL soak
    let coord_before = fetch_coord_metrics(&coord_addr);
    let (scatter_before, cache_hits_before) = (coord_before.scatter, coord_before.cache_hits);
    let endpoints_before = fetch_topology_endpoints(&coord_addr);
    let shard_before: Vec<Result<NodeMetrics, String>> =
        endpoints_before.iter().map(String::as_str).map(scrape_shard).collect();
    let stop = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(AtomicU64::new(0));
    let query_sqls: &[&str] = &[
        "SELECT COUNT(*) AS cnt FROM spans",
        "SELECT model, COUNT(*) AS c, SUM(input_tokens) AS tok FROM spans GROUP BY model ORDER BY c DESC",
        "SELECT kind, COUNT(*) AS c, AVG(input_tokens) AS avg_in FROM spans GROUP BY kind",
    ];

    let t_q = Instant::now();
    let mut handles = Vec::with_capacity(clients);
    let run_nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    for cid in 0..clients {
        let addr = Arc::clone(&addr_arc);
        let stp = Arc::clone(&stop);
        let errs = Arc::clone(&errors);
        let base_sql = query_sqls[cid % query_sqls.len()].to_string();
        let static_body = format!("{{\"sql\":\"{base_sql}\"}}").into_bytes();
        handles.push(std::thread::spawn(move || -> Vec<f64> {
            let mut lats = Vec::with_capacity(1024);
            let mut seq = 0u64;
            while !stp.load(Ordering::Acquire) {
                seq += 1;
                let t0 = Instant::now();
                let resp = if unique_nonce {
                    let body = format!("{{\"sql\":\"/* mn_{run_nonce}_{cid}_{seq} */ {base_sql}\"}}");
                    http_req(&addr, "POST", "/api/v1/query", body.as_bytes())
                } else {
                    http_req(&addr, "POST", "/api/v1/query", &static_body)
                };
                match resp {
                    Ok((200, _)) => lats.push(t0.elapsed().as_secs_f64() * 1000.0),
                    Ok((st, msg)) => {
                        eprintln!("[multinode] HTTP {st}: {msg}");
                        errs.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => {
                        eprintln!("[multinode] net err: {e}");
                        errs.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            lats
        }));
    }

    std::thread::sleep(Duration::from_secs(duration_secs));
    stop.store(true, Ordering::Release);

    let mut all_lats = Vec::new();
    for h in handles {
        all_lats.extend(h.join().expect("client panicked"));
    }
    let elapsed_s = t_q.elapsed().as_secs_f64();
    let coord_after = fetch_coord_metrics(&coord_addr);
    let (scatter_after, cache_hits_after) = (coord_after.scatter, coord_after.cache_hits);
    let scatter_delta = scatter_after.saturating_sub(scatter_before);
    let cache_hits_delta = cache_hits_after.saturating_sub(cache_hits_before);
    all_lats.sort_by(f64::total_cmp);

    // Shard and reader-pool result caches during the soak (read after the coordinator).
    let endpoints_after = fetch_topology_endpoints(&coord_addr);
    let shard_windows: Vec<ShardWindow> = endpoints_before
        .iter()
        .zip(shard_before)
        .map(|(ep, before)| ShardWindow {
            endpoint: ep.clone(),
            before,
            after: scrape_shard(ep),
        })
        .collect();
    let reader_routed_delta = match (coord_before.reader_routed, coord_after.reader_routed) {
        (Some(b), Some(a)) => a.checked_sub(b),
        _ => None,
    };
    let violations = uncached_violations(
        cache_hits_delta,
        reader_routed_delta,
        &endpoints_before,
        &endpoints_after,
        &shard_windows,
    );
    let shard_hits_delta_total: Option<u64> = shard_windows
        .iter()
        .map(ShardWindow::hits_delta)
        .sum::<Option<u64>>();
    let shard_after_nodes: Vec<&NodeMetrics> = shard_windows
        .iter()
        .filter_map(|w| w.after.as_ref().ok())
        .collect();
    let mut build_nodes: Vec<&NodeMetrics> = vec![&coord_after.node];
    build_nodes.extend(shard_after_nodes.iter().copied());
    let same_build = shard_after_nodes.len() == shard_windows.len()
        && same_build_on_every_node(&build_nodes);

    if require_uncached {
        assert_eq!(
            cache_hits_delta, 0,
            "--require-uncached violated: coordinator query_cache_hits_delta={cache_hits_delta}"
        );
    }

    let err_n = errors.load(Ordering::Relaxed);
    assert_eq!(err_n, 0, "multi-node bench observed {err_n} errors");

    let qps = (all_lats.len() as f64) / elapsed_s;
    // Everything below is written to the report, so non-loopback hosts and home directories are
    // hidden; the assertion messages printed to the console keep the real endpoints.
    let redactor = HostRedactor::new(
        std::iter::once(coord_addr.as_str())
            .chain(endpoints_before.iter().map(String::as_str))
            .chain(endpoints_after.iter().map(String::as_str)),
    );
    let argv_json = JsonValue::Array(
        args.iter()
            .map(|a| JsonValue::String(redactor.redact(a)))
            .collect(),
    )
    .to_canonical_string();
    let invocation = invocation_json(args, &redactor).to_canonical_string();
    let client_build_json = {
        let mut o = BTreeMap::new();
        o.insert(
            "version".to_string(),
            JsonValue::String(env!("CARGO_PKG_VERSION").to_string()),
        );
        o.insert(
            "git_sha".to_string(),
            JsonValue::String(option_env!("TRAJECTDB_GIT_SHA").unwrap_or("unknown").to_string()),
        );
        JsonValue::Object(o).to_canonical_string()
    };
    let coord_endpoint = redactor.redact(&coord_addr);
    let coord_json = JsonValue::Object(node_json(Some(coord_endpoint.as_str()), Some(&coord_after.node)))
        .to_canonical_string();
    let reader_delta_json = opt_u64_json(reader_routed_delta).to_canonical_string();
    let shard_nodes_json = JsonValue::Array(
        shard_windows
            .iter()
            .map(|w| shard_window_json(w, &redactor))
            .collect(),
    )
    .to_canonical_string();
    let shard_delta_json = opt_u64_json(shard_hits_delta_total).to_canonical_string();
    let violations_json = JsonValue::Array(
        violations
            .iter()
            .map(|v| JsonValue::String(redactor.redact(v)))
            .collect(),
    )
    .to_canonical_string();
    let uncached_verified = violations.is_empty();
    let report = format!(
        "{{\n\
         \x20 \"shards\": {shard_count},\n\
         \x20 \"traces\": {traces},\n\
         \x20 \"total_spans\": {total_spans},\n\
         \x20 \"exact_scatter_gather_count\": {got_cnt},\n\
         \x20 \"exact_group_by_sum\": {gb_sum},\n\
         \x20 \"ingest_secs\": {ingest_secs:.3},\n\
         \x20 \"ingest_spans_per_sec\": {ingest_spans_per_sec:.1},\n\
         \x20 \"clients\": {clients},\n\
         \x20 \"duration_s\": {elapsed_s:.3},\n\
         \x20 \"total_queries\": {},\n\
         \x20 \"scatter_gather_qps\": {qps:.1},\n\
         \x20 \"coord_scatter_queries_delta\": {scatter_delta},\n\
         \x20 \"coord_query_cache_hits_delta\": {cache_hits_delta},\n\
         \x20 \"p50_ms\": {:.3},\n\
         \x20 \"p95_ms\": {:.3},\n\
         \x20 \"p99_ms\": {:.3},\n\
         \x20 \"errors\": {err_n},\n\
         \x20 \"require_uncached\": {require_uncached},\n\
         \x20 \"unique_nonce\": {unique_nonce},\n\
         \x20 \"argv\": {argv_json},\n\
         \x20 \"invocation\": {invocation},\n\
         \x20 \"client_build\": {client_build_json},\n\
         \x20 \"coordinator\": {coord_json},\n\
         \x20 \"coord_reader_routed_queries_delta\": {reader_delta_json},\n\
         \x20 \"shard_nodes\": {shard_nodes_json},\n\
         \x20 \"shard_query_cache_hits_delta\": {shard_delta_json},\n\
         \x20 \"same_build_on_every_node\": {same_build},\n\
         \x20 \"uncached_violations\": {violations_json},\n\
         \x20 \"uncached_verified\": {uncached_verified}\n\
         }}\n",
        all_lats.len(),
        percentile(&all_lats, 0.50),
        percentile(&all_lats, 0.95),
        percentile(&all_lats, 0.99),
    );
    println!("{report}");
    if let Some(p) = out_json {
        fs::write(&p, &report).expect("write out_json");
    }
    // Checked after the report is written, so a failed run still leaves its evidence.
    if require_uncached {
        assert!(
            violations.is_empty(),
            "--require-uncached violated: {}",
            violations.join("; ")
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tra124_parse_coordinator_prometheus_counters() {
        let sample = "# TYPE trajectdb_coordinator_scatter_queries_total counter\n\
                      trajectdb_coordinator_scatter_queries_total 42\n\
                      trajectdb_coordinator_query_cache_hits_total 7\n";
        assert_eq!(
            parse_prometheus_counter(sample, "trajectdb_coordinator_scatter_queries_total"),
            Some(42)
        );
        assert_eq!(
            parse_prometheus_counter(sample, "trajectdb_coordinator_query_cache_hits_total"),
            Some(7)
        );
        assert_eq!(parse_prometheus_counter(sample, "missing_metric"), None);
    }

    fn node(version: &str, sha: &str, enabled: u64, hits: u64) -> NodeMetrics {
        NodeMetrics {
            version: Some(version.into()),
            git_sha: Some(sha.into()),
            query_cache_enabled: Some(enabled),
            query_cache_hits: Some(hits),
        }
    }

    fn window(ep: &str, before: u64, after: u64) -> ShardWindow {
        ShardWindow {
            endpoint: ep.into(),
            before: Ok(node("1.0.0", "abc", 0, before)),
            after: Ok(node("1.0.0", "abc", 0, after)),
        }
    }

    fn eps(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn build_info_labels_parse_including_escapes() {
        let (labels, value) = parse_labeled_sample(
            r#"trajectdb_build_info{version="1.2.3",git_sha="a\"b}c\\d"} 1"#,
            "trajectdb_build_info",
        )
        .expect("labelled sample");
        assert_eq!(labels.get("version").map(String::as_str), Some("1.2.3"));
        assert_eq!(labels.get("git_sha").map(String::as_str), Some("a\"b}c\\d"));
        assert_eq!(value, "1");
        assert!(parse_labeled_sample("trajectdb_build_info 1", "trajectdb_build_info").is_none());
        assert!(parse_labeled_sample("other{a=\"b\"} 1", "trajectdb_build_info").is_none());
        assert!(
            parse_labeled_sample("trajectdb_build_info{version=1} 1", "trajectdb_build_info")
                .is_none()
        );
    }

    #[test]
    fn node_metrics_read_build_cache_switch_and_hits() {
        let shard = "# TYPE trajectdb_query_cache_hits_total counter\n\
                     trajectdb_query_cache_hits_total 12\n\
                     trajectdb_build_info{version=\"1.4.0\",git_sha=\"0123abcd\"} 1\n\
                     trajectdb_query_cache_enabled 0\n";
        let m = parse_node_metrics(
            shard,
            "trajectdb_query_cache_enabled",
            "trajectdb_query_cache_hits_total",
        );
        assert_eq!(m, node("1.4.0", "0123abcd", 0, 12));
        let empty = parse_node_metrics("", "a", "b");
        assert_eq!(empty, NodeMetrics::default());
    }

    #[test]
    fn topology_endpoints_are_sorted_and_deduplicated() {
        let topo = json::parse(
            r#"{"shard_count":2,"shards":[{"shard_id":1,"endpoints":["http://10.0.0.3:4318","http://10.0.0.2:4318"]},{"shard_id":0,"endpoints":["http://10.0.0.2:4318"]}]}"#,
        )
        .unwrap();
        assert_eq!(
            topology_shard_endpoints(&topo),
            eps(&["http://10.0.0.2:4318", "http://10.0.0.3:4318"])
        );
        assert!(topology_shard_endpoints(&json::parse("{}").unwrap()).is_empty());
    }

    #[test]
    fn https_shard_endpoint_is_reported_unread_not_zero() {
        let err = scrape_shard("https://10.0.0.2:4318").unwrap_err();
        assert!(err.contains("plain http://"), "{err}");
    }

    #[test]
    fn uncached_verdict_passes_only_when_every_counter_is_read_and_flat() {
        let list = eps(&["http://a:1", "http://b:2"]);
        let clean = [window("http://a:1", 5, 5), window("http://b:2", 0, 0)];
        assert!(uncached_violations(0, Some(0), &list, &list, &clean).is_empty());
    }

    #[test]
    fn uncached_verdict_fails_on_any_shard_hit() {
        let list = eps(&["http://a:1", "http://b:2"]);
        let hit = [window("http://a:1", 5, 5), window("http://b:2", 0, 3)];
        let v = uncached_violations(0, Some(0), &list, &list, &hit);
        assert_eq!(v.len(), 1, "{v:?}");
        assert!(v[0].contains("http://b:2") && v[0].contains("answered 3"), "{v:?}");
        assert_eq!(hit[1].hits_delta(), Some(3));
    }

    #[test]
    fn uncached_verdict_fails_closed_on_unread_reset_or_changed_shards() {
        let list = eps(&["http://a:1"]);
        let unread = [ShardWindow {
            endpoint: "http://a:1".into(),
            before: Ok(node("1", "x", 0, 0)),
            after: Err("http://a:1: GET /metrics returned HTTP 401: unauthorized".into()),
        }];
        let v = uncached_violations(0, Some(0), &list, &list, &unread);
        assert!(v.iter().any(|m| m.contains("HTTP 401")), "{v:?}");
        assert_eq!(unread[0].hits_delta(), None);

        let reset = [window("http://a:1", 9, 2)];
        let v = uncached_violations(0, Some(0), &list, &list, &reset);
        assert!(v.iter().any(|m| m.contains("went from 9 to 2")), "{v:?}");
        assert_eq!(reset[0].hits_delta(), None);

        let flat = [window("http://a:1", 1, 1)];
        let moved = eps(&["http://a:1", "http://c:3"]);
        let v = uncached_violations(0, Some(0), &list, &moved, &flat);
        assert!(v.iter().any(|m| m.contains("endpoint set changed")), "{v:?}");

        let v = uncached_violations(0, Some(0), &[], &[], &[]);
        assert!(v.iter().any(|m| m.contains("no shard endpoints")), "{v:?}");
    }

    #[test]
    fn uncached_verdict_covers_coordinator_and_reader_pool() {
        let list = eps(&["http://a:1"]);
        let flat = [window("http://a:1", 1, 1)];
        let v = uncached_violations(4, Some(0), &list, &list, &flat);
        assert!(v.iter().any(|m| m.contains("coordinator") && m.contains('4')), "{v:?}");
        let v = uncached_violations(0, Some(7), &list, &list, &flat);
        assert!(v.iter().any(|m| m.contains("reader pods")), "{v:?}");
        let v = uncached_violations(0, None, &list, &list, &flat);
        assert!(v.iter().any(|m| m.contains("reader_routed")), "{v:?}");
    }

    #[test]
    fn same_build_requires_known_and_equal_builds() {
        let a = node("1.0.0", "abc", 0, 0);
        let b = node("1.0.0", "abc", 1, 9);
        let c = node("1.0.0", "def", 0, 0);
        let unknown = NodeMetrics::default();
        assert!(same_build_on_every_node(&[&a, &b]));
        assert!(!same_build_on_every_node(&[&a, &c]));
        assert!(!same_build_on_every_node(&[&unknown, &unknown]));
        assert!(!same_build_on_every_node(&[]));
        // A build without TRAJECTDB_GIT_SHA reports `unknown`: equal on every node, but no
        // revision is recorded, so it is not proof of the same build.
        let no_sha = node("1.0.0", "unknown", 0, 0);
        assert!(!same_build_on_every_node(&[&no_sha, &no_sha, &no_sha]));
        let empty_sha = node("1.0.0", "", 0, 0);
        assert!(!same_build_on_every_node(&[&empty_sha, &empty_sha]));
    }

    #[test]
    fn report_hides_non_loopback_hosts_and_home_directories() {
        let r = HostRedactor::new([
            "10.0.0.5:4320",
            "http://10.0.0.31:4401",
            "http://10.0.0.3:4402/",
            "http://127.0.0.1:4403",
            "http://shard-1.internal:4404",
            "http://[fd00::7]:4405",
            "http://10.0.0.31:4406",
        ]);
        // Numbered in the order first seen; a repeated host keeps its number.
        assert_eq!(r.redact("10.0.0.5:4320"), "<host-0>:4320");
        assert_eq!(r.redact("http://10.0.0.31:4406"), "http://<host-1>:4406");
        assert_eq!(r.redact("http://10.0.0.3:4402/"), "http://<host-2>:4402/");
        assert_eq!(r.redact("http://shard-1.internal:4404"), "http://<host-3>:4404");
        assert_eq!(r.redact("http://[fd00::7]:4405"), "http://[<host-4>]:4405");
        // Loopback stays, and a host never matches inside a longer name.
        assert_eq!(r.redact("http://127.0.0.1:4403"), "http://127.0.0.1:4403");
        assert_eq!(r.redact("10.0.0.30:1 a10.0.0.3:1"), "10.0.0.30:1 a10.0.0.3:1");
        assert_eq!(
            r.redact("http://10.0.0.3:4402: shard query result cache answered 3 queries"),
            "http://<host-2>:4402: shard query result cache answered 3 queries"
        );
        assert_eq!(
            r.redact("--out-json=/home/alice/r.json,/Users/bob/x"),
            "--out-json=~/r.json,~/x"
        );
        assert_eq!(endpoint_host("http://user@10.0.0.9:80/x"), Some("10.0.0.9"));
        assert_eq!(endpoint_host("localhost"), Some("localhost"));
        assert_eq!(endpoint_host("http://"), None);
    }

    #[test]
    fn shard_rows_hide_hosts_in_endpoints_and_errors() {
        let r = HostRedactor::new(["10.0.0.5:4320", "http://10.0.0.3:4401"]);
        let w = ShardWindow {
            endpoint: "http://10.0.0.3:4401".into(),
            before: Ok(node("1.0.0", "abc", 0, 2)),
            after: Err("http://10.0.0.3:4401: GET /metrics failed: connection refused".into()),
        };
        let JsonValue::Object(o) = shard_window_json(&w, &r) else {
            panic!("a shard row is a JSON object");
        };
        assert_eq!(
            o.get("endpoint").and_then(|v| v.as_str()),
            Some("http://<host-1>:4401")
        );
        let errors: Vec<&str> = o
            .get("errors")
            .and_then(|v| v.as_array())
            .expect("errors")
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert_eq!(
            errors,
            ["http://<host-1>:4401: GET /metrics failed: connection refused"]
        );
        assert_eq!(o.get("query_cache_hits_delta"), Some(&JsonValue::Null));
    }

    /// The `invocation` block carries what `benchmarks/cluster/record_provenance.py` needs: the
    /// redacted argv, the running binary's sha256 and its build.
    #[test]
    fn invocation_records_the_redacted_argv_and_this_binary() {
        let r = HostRedactor::new(["10.0.0.5:4320"]);
        let args: Vec<String> = [
            "multinode_cluster_bench",
            "--coord",
            "http://10.0.0.5:4320/",
            "--out-json",
            "/home/alice/report.json",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let JsonValue::Object(o) = invocation_json(&args, &r) else {
            panic!("invocation must be a JSON object");
        };
        let argv: Vec<&str> = o
            .get("argv")
            .and_then(|v| v.as_array())
            .expect("invocation.argv")
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert_eq!(
            argv,
            [
                "multinode_cluster_bench",
                "--coord",
                "http://<host-0>:4320/",
                "--out-json",
                "~/report.json"
            ]
        );
        let Some(JsonValue::String(sha)) = o.get("binary_sha256") else {
            panic!("invocation.binary_sha256 must be the running binary's sha256");
        };
        let exe = std::env::current_exe().expect("current_exe");
        assert_eq!(file_sha256_hex(&exe).as_deref(), Some(sha.as_str()));
        assert_eq!(sha.len(), 64);
        match o.get("git_sha") {
            Some(JsonValue::Null) => {}
            Some(JsonValue::String(s)) => assert_eq!(s.len(), 40, "git_sha must be a full commit id: {s}"),
            other => panic!("invocation.git_sha must be a string or null: {other:?}"),
        }
        // build.rs records the Cargo profile, so a cargo-built binary always names it.
        let Some(JsonValue::String(profile)) = o.get("build_profile") else {
            panic!("invocation.build_profile must name the Cargo profile");
        };
        assert!(profile.contains("opt-level"), "{profile}");
        assert_eq!(
            o.get("debug_assertions"),
            Some(&JsonValue::Bool(cfg!(debug_assertions)))
        );
    }
}
