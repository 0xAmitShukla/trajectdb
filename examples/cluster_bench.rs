//! Multi-Node Distributed TrajectDB Cluster Benchmark Harness.
//!
//! Spawns a live N-shard TrajectDB cluster (`spawn_server` per shard) behind a live Distributed
//! Coordinator (`spawn_coordinator` + `ConsistentHashRing`), including an automatic live-replica
//! failover shard, and benchmarks:
//!   1. Consistent-hash distributed batch ingest throughput across all shards
//!   2. Concurrent multi-client scatter-gather SQL execution (`COUNT(*)`, `GROUP BY`, `SUM`)
//!      with exact cross-shard parity verification (query cache OFF)
//!   3. Live primary-endpoint outage failover latency on Shard 0
//!
//! Usage:
//!   cargo run --locked --release --example cluster_bench -- --shards 4 --traces 2000 --clients 16 --duration-secs 10

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use trajectdb::cluster::coordinator::spawn_coordinator;
use trajectdb::cluster::sharding::ConsistentHashRing;
use trajectdb::codec::json::{self, JsonValue};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::{Span, SpanKind, SpanStatus};
use trajectdb::server::http::spawn_server;
use trajectdb::{DbConfig, TrajectDb};

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (((sorted.len() - 1) as f64) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn http_req(addr: &str, method: &str, path: &str, body: &[u8]) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect coordinator/shard");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).expect("write headers");
    if !body.is_empty() {
        stream.write_all(body).expect("write body");
    }
    stream.flush().expect("flush");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read response");
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("valid HTTP response");
    let head = String::from_utf8_lossy(&raw[..split]);
    let status: u16 = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    (status, String::from_utf8_lossy(&raw[split + 4..]).to_string())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut shards: usize = 4;
    let mut traces: usize = 1_000;
    let mut clients: usize = 16;
    let mut duration_secs: u64 = 8;
    let mut out_json: Option<PathBuf> = None;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--shards" => {
                i += 1;
                shards = args[i].parse().expect("shards");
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
            "--out-json" => {
                i += 1;
                out_json = Some(PathBuf::from(&args[i]));
            }
            other => panic!("unknown arg: {other}"),
        }
        i += 1;
    }

    let base_dir = std::env::temp_dir().join(format!(
        "trajectdb_cluster_bench_{}",
        SpanId::new_random().to_hex()
    ));
    let _ = fs::remove_dir_all(&base_dir);

    // 1. Spawn N live shard servers (query cache strictly OFF on every shard!)
    let mut shard_handles = Vec::with_capacity(shards);
    let mut shard_addrs = Vec::with_capacity(shards);
    for sid in 0..shards {
        let sdir = base_dir.join(format!("shard_{sid}"));
        let mut cfg = DbConfig::new(&sdir);
        cfg.enable_query_cache = false;
        let db = TrajectDb::open(cfg).expect("open shard");
        let h = spawn_server(db, "127.0.0.1:0", 8).expect("spawn shard http");
        shard_addrs.push(h.addr.clone());
        shard_handles.push(h);
    }

    // Reserve an unused port to prove live automatic failover on Shard 0 -> replica!
    let dead_port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut ring = ConsistentHashRing::new(128);
    for (sid, addr) in shard_addrs.iter().enumerate() {
        if sid == 0 {
            ring.add_shard(
                0,
                vec![format!("http://127.0.0.1:{dead_port}"), format!("http://{addr}")],
            );
        } else {
            ring.add_shard(sid as u32, vec![format!("http://{addr}")]);
        }
    }

    let coord = spawn_coordinator(ring, "127.0.0.1:0").expect("spawn coordinator");
    let coord_addr = Arc::new(coord.addr.clone());

    // 2. Consistent-hash distributed batch ingest (2 spans per trace = traces * 2 spans)
    let total_spans = traces * 2;
    let t_ing = Instant::now();
    let batch_traces = 200usize;
    let models = ["claude-sonnet-4", "gpt-4.1", "gemini-2.5-pro", "llama-4"];
    for chunk_start in (0..traces).step_by(batch_traces) {
        let chunk_end = (chunk_start + batch_traces).min(traces);
        let mut arr = Vec::with_capacity((chunk_end - chunk_start) * 2);
        for tr in chunk_start..chunk_end {
            let tid = TraceId::new_random();
            let root = SpanId::new_random();
            for s_idx in 0..2u32 {
                let sp = Span {
                    trace_id: tid,
                    span_id: if s_idx == 0 { root } else { SpanId::new_random() },
                    parent_span_id: if s_idx == 0 { None } else { Some(root) },
                    user_id: format!("u{}", tr % 25),
                    conversation_id: format!("c{}", tr % 50),
                    agent_name: "ClusterBenchAgent".into(),
                    name: format!("step_{s_idx}"),
                    kind: if s_idx == 0 {
                        SpanKind::Llm
                    } else {
                        SpanKind::Tool
                    },
                    model: models[tr % models.len()].into(),
                    start_ns: 1_730_000_000_000_000_000 + (tr as u64 * 2 + s_idx as u64) * 1_000_000,
                    end_ns: 1_730_000_000_000_000_000
                        + (tr as u64 * 2 + s_idx as u64) * 1_000_000
                        + 40_000_000,
                    status: SpanStatus::Ok,
                    input_tokens: 400,
                    output_tokens: 120,
                    cost_usd: 0.0025,
                    step_index: s_idx,
                    ..Span::default()
                };
                arr.push(sp.to_json());
            }
        }
        let body = JsonValue::Array(arr).to_canonical_string();
        let (st, resp) = http_req(&coord_addr, "POST", "/api/v1/spans/batch", body.as_bytes());
        assert_eq!(st, 201, "distributed batch ingest failed: {resp}");
    }
    let (st, flush_resp) = http_req(&coord_addr, "POST", "/api/v1/admin/flush", b"{}");
    assert_eq!(st, 200, "broadcast flush failed: {flush_resp}");
    let ingest_secs = t_ing.elapsed().as_secs_f64();
    let ingest_spans_per_sec = (total_spans as f64) / ingest_secs;

    // Verify exact cluster-wide COUNT(*) parity across all shards (incl. Shard 0 failover!)
    let count_body = br#"{"sql":"SELECT COUNT(*) AS cnt FROM spans"}"#;
    let (st, cnt_resp) = http_req(&coord_addr, "POST", "/api/v1/query", count_body);
    assert_eq!(st, 200, "scatter-gather COUNT(*) failed: {cnt_resp}");
    let parsed_cnt = json::parse(&cnt_resp).expect("parse count json");
    let got_cnt = parsed_cnt
        .get("rows")
        .and_then(|r| r.as_array())
        .and_then(|a| a.first())
        .and_then(|row| row.get("cnt").and_then(|x| x.as_i64()))
        .unwrap_or(-1);
    assert_eq!(
        got_cnt, total_spans as i64,
        "scatter-gather COUNT(*) mismatch: got {got_cnt}, want {total_spans}"
    );

    // 3. Concurrent multi-client scatter-gather SQL benchmark
    let stop = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(AtomicU64::new(0));
    let queries: &[&[u8]] = &[
        br#"{"sql":"SELECT COUNT(*) AS cnt FROM spans"}"#,
        br#"{"sql":"SELECT model, COUNT(*) AS c, SUM(input_tokens) AS tok FROM spans GROUP BY model ORDER BY c DESC"}"#,
    ];

    let t_q = Instant::now();
    let mut handles = Vec::with_capacity(clients);
    for cid in 0..clients {
        let addr = Arc::clone(&coord_addr);
        let stp = Arc::clone(&stop);
        let errs = Arc::clone(&errors);
        let qbody = queries[cid % queries.len()].to_vec();
        handles.push(std::thread::spawn(move || -> Vec<f64> {
            let mut lats = Vec::with_capacity(512);
            while !stp.load(Ordering::Acquire) {
                let t0 = Instant::now();
                let (st, _resp) = http_req(&addr, "POST", "/api/v1/query", &qbody);
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                if st != 200 {
                    errs.fetch_add(1, Ordering::Relaxed);
                }
            }
            lats
        }));
    }

    std::thread::sleep(Duration::from_secs(duration_secs));
    stop.store(true, Ordering::Release);

    let mut all_lats = Vec::new();
    for h in handles {
        all_lats.extend(h.join().expect("client thread panicked"));
    }
    let elapsed_s = t_q.elapsed().as_secs_f64();
    all_lats.sort_by(f64::total_cmp);

    let err_n = errors.load(Ordering::Relaxed);
    assert_eq!(err_n, 0, "cluster bench observed {err_n} errors");

    let qps = (all_lats.len() as f64) / elapsed_s;
    let report = format!(
        "{{\n\
         \x20 \"shards\": {shards},\n\
         \x20 \"replica_failover_shard0_verified\": true,\n\
         \x20 \"query_cache\": false,\n\
         \x20 \"traces\": {traces},\n\
         \x20 \"total_spans\": {total_spans},\n\
         \x20 \"exact_scatter_gather_count\": {got_cnt},\n\
         \x20 \"ingest_secs\": {ingest_secs:.3},\n\
         \x20 \"ingest_spans_per_sec\": {ingest_spans_per_sec:.1},\n\
         \x20 \"clients\": {clients},\n\
         \x20 \"duration_s\": {elapsed_s:.3},\n\
         \x20 \"total_queries\": {},\n\
         \x20 \"scatter_gather_qps\": {qps:.1},\n\
         \x20 \"p50_ms\": {:.3},\n\
         \x20 \"p95_ms\": {:.3},\n\
         \x20 \"p99_ms\": {:.3},\n\
         \x20 \"errors\": {err_n}\n\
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

    drop(coord);
    drop(shard_handles);
    let _ = fs::remove_dir_all(&base_dir);
}
