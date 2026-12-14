//! Multi-Machine Distributed TrajectDB Cluster Benchmark & Chaos Client.
//!
//! Connects to a live external TrajectDB Coordinator (`--coord 127.0.0.1:4320` or `<ip>:<port>`)
//! routing across separate physical/VM shard servers over real VPC TCP, and measures:
//!   1. Consistent-hash distributed batch ingest throughput across all remote shard VMs
//!   2. Exact cross-VM scatter-gather SQL verification (`COUNT(*)`, `GROUP BY`, `SUM`)
//!   3. Multi-client concurrent scatter-gather SQL throughput & P50/P95/P99 latency
//!   4. Post-chaos exact row-count audit mode (`--verify-only --expected-spans N`)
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

use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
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

fn fetch_coord_metrics(addr: &str) -> (u64, u64) {
    let (st, body) = http_req(addr, "GET", "/metrics", &[]).expect("GET /metrics");
    assert_eq!(st, 200, "/metrics failed: {body}");
    let scatter = parse_prometheus_counter(&body, "trajectdb_coordinator_scatter_queries_total")
        .expect("missing trajectdb_coordinator_scatter_queries_total");
    let cache_hits = parse_prometheus_counter(&body, "trajectdb_coordinator_query_cache_hits_total")
        .expect("missing trajectdb_coordinator_query_cache_hits_total");
    (scatter, cache_hits)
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
    let (scatter_before, cache_hits_before) = fetch_coord_metrics(&coord_addr);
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
    let (scatter_after, cache_hits_after) = fetch_coord_metrics(&coord_addr);
    let scatter_delta = scatter_after.saturating_sub(scatter_before);
    let cache_hits_delta = cache_hits_after.saturating_sub(cache_hits_before);
    all_lats.sort_by(f64::total_cmp);

    if require_uncached {
        assert_eq!(
            cache_hits_delta, 0,
            "--require-uncached violated: coordinator query_cache_hits_delta={cache_hits_delta}"
        );
    }

    let err_n = errors.load(Ordering::Relaxed);
    assert_eq!(err_n, 0, "multi-node bench observed {err_n} errors");

    let qps = (all_lats.len() as f64) / elapsed_s;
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
}
