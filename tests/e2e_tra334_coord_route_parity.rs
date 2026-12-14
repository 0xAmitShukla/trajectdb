//! TRA-334: Coordinator REST route parity across static and Multi-Raft clusters:
//! GET /api/v1/query, GET /ping (main + --health-bind), blobs, media/image, media/<hash>,
//! media/tracks/<id>/chunks+slice, dictionaries/<name>/rows, datasets, robotics/plans,
//! and route-parity audit against documented endpoints.

use super::cluster_http_common::*;

use std::process::{Command, Stdio};
use std::time::Duration;
use trajectdb::codec::json;

fn b64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 { TABLE[((n >> 6) & 63) as usize] as char } else { '=' });
        out.push(if chunk.len() > 2 { TABLE[(n & 63) as usize] as char } else { '=' });
    }
    out
}

fn spawn_coord_with_health(
    shards: &[String],
    health_addr: &str,
    extra: &[&str],
) -> (ChildGuard, String) {
    let addr = format!("127.0.0.1:{}", free_port());
    let spec = shards
        .iter()
        .enumerate()
        .map(|(i, a)| format!("{i}=http://{a}"))
        .collect::<Vec<_>>()
        .join(",");
    let mut args: Vec<String> = vec![
        "coordinator".into(),
        "--bind".into(),
        addr.clone(),
        "--health-bind".into(),
        health_addr.into(),
        "--shards".into(),
        spec,
    ];
    args.extend(extra.iter().map(|s| s.to_string()));
    let child = Command::new(env!("CARGO_BIN_EXE_trajectdb"))
        .args(&args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn coordinator");
    wait_ready(&addr, Duration::from_secs(30));
    (ChildGuard(child), addr)
}

#[test]
fn tra334_static_cluster_route_parity_and_end_to_end() {
    let dir = make_temp_dir("tra334_static");
    let (_s0, a0) = spawn_shard(&dir, "s0");
    let (_s1, a1) = spawn_shard(&dir, "s1");
    let health1 = format!("127.0.0.1:{}", free_port());
    let health2 = format!("127.0.0.1:{}", free_port());
    let (_c1, coord1) = spawn_coord_with_health(&[a0.clone(), a1.clone()], &health1, &[]);
    let (_c2, coord2) = spawn_coord_with_health(&[a0.clone(), a1.clone()], &health2, &[]);

    // 1. GET /api/v1/query matches POST, and INSERT on GET is rejected.
    let (st_post, body_post) =
        http_request(&coord1, "POST", "/api/v1/query", r#"{"query":"SELECT 1"}"#);
    assert_eq!(st_post, 200, "POST query failed: {body_post}");
    let (st_get, body_get) =
        http_request(&coord1, "GET", "/api/v1/query?query=SELECT%201", "");
    assert_eq!(st_get, 200, "GET query failed: {body_get}");
    assert_eq!(query_rows(&body_get), query_rows(&body_post));

    let (st_ins, body_ins) = http_request(
        &coord1,
        "GET",
        "/api/v1/query?query=INSERT%20INTO%20spans%20(trace_id,span_id,name)%20VALUES%20('00000000000000000000000000000001','0000000000000001','bad')",
        "",
    );
    assert!(
        st_ins == 403 || st_ins == 405,
        "GET INSERT must be rejected 403/405, got {st_ins}: {body_ins}"
    );
    let (_, cnt_body) = http_request(
        &coord1,
        "POST",
        "/api/v1/query",
        r#"{"query":"SELECT count() AS c FROM spans"}"#,
    );
    assert_eq!(query_rows(&cnt_body), vec![vec!["0".to_string()]]);

    // 2. GET /ping on both main listener and --health-bind returns 200 Ok.\n.
    for addr in [&coord1, &health1] {
        let (st, _, bytes) = http_raw(addr, "GET", "/ping", &[], &[]);
        assert_eq!(st, 200, "GET /ping on {addr} failed");
        assert_eq!(String::from_utf8_lossy(&bytes), "Ok.\n");
    }

    // 3. Blobs, lossless image, media asset round-trip from both coordinators.
    let raw_blob = b"hello-fastcdc-blob-tra334";
    let blob_req = format!(r#"{{"data_b64":"{}"}}"#, b64_encode(raw_blob));
    let (st, resp) = http_request(&coord1, "POST", "/api/v1/blobs", &blob_req);
    assert!((200..300).contains(&st), "POST /api/v1/blobs: {st} {resp}");
    let blob_doc = json::parse(&resp).unwrap();
    let blob_hash = blob_doc
        .get("blob_hash")
        .or_else(|| blob_doc.get("hash"))
        .and_then(|v| v.as_str())
        .unwrap_or_else(|| panic!("missing blob_hash in {resp}"))
        .to_string();
    for c in [&coord1, &coord2] {
        let (st_r, _, bytes_r) = http_raw(
            c,
            "GET",
            &format!("/api/v1/blobs/{blob_hash}?raw=1"),
            &[],
            &[],
        );
        assert_eq!(st_r, 200, "GET blob raw on {c}");
        assert_eq!(bytes_r, raw_blob);
    }

    let img_req = format!(
        r#"{{"width":2,"height":1,"pixel_format":"rgb8","pixels_b64":"{}"}}"#,
        b64_encode(&[10, 20, 30, 40, 50, 60])
    );
    let (st, resp) = http_request(&coord1, "POST", "/api/v1/media/image", &img_req);
    assert!((200..300).contains(&st), "POST /api/v1/media/image: {st} {resp}");
    let img_doc = json::parse(&resp).unwrap();
    let img_hash = img_doc
        .get("media_hash")
        .or_else(|| img_doc.get("hash"))
        .or_else(|| img_doc.get("blake3_hex"))
        .and_then(|v| v.as_str())
        .unwrap_or_else(|| panic!("missing image hash in {resp}"))
        .to_string();
    for c in [&coord1, &coord2] {
        let (st_r, _, _) =
            http_raw(c, "GET", &format!("/api/v1/media/image/{img_hash}"), &[], &[]);
        assert_eq!(st_r, 200, "GET media/image on {c}");
    }

    let media_req = format!(
        r#"{{"trace_id":"0123456789abcdef0123456789abcdef","modality":"audio","mime_type":"audio/wav","data_base64":"{}"}}"#,
        b64_encode(b"RIFFWAVE")
    );
    let (st, resp) = http_request(&coord1, "POST", "/api/v1/media", &media_req);
    assert!((200..300).contains(&st), "POST /api/v1/media: {st} {resp}");
    let media_doc = json::parse(&resp).unwrap();
    let media_hash = media_doc
        .get("blob_hash")
        .or_else(|| media_doc.get("media_hash"))
        .or_else(|| media_doc.get("hash"))
        .or_else(|| media_doc.get("blake3_hex"))
        .and_then(|v| v.as_str())
        .unwrap_or_else(|| panic!("missing media hash in {resp}"))
        .to_string();
    for c in [&coord1, &coord2] {
        let (st_r, _, bytes_r) =
            http_raw(c, "GET", &format!("/api/v1/media/{media_hash}"), &[], &[]);
        assert_eq!(st_r, 200, "GET media on {c}");
        assert_eq!(bytes_r, b"RIFFWAVE");
    }

    // 4. Media track create + 2 chunk appends + slice.
    let track_req = r#"{"trace_id":"0123456789abcdef0123456789abcdef","track_id":"trk_tra334","modality":"audio","codec":"pcm16","sample_rate_hz":16000}"#;
    let (st, resp) = http_request(&coord1, "POST", "/api/v1/media/tracks", track_req);
    assert!((200..300).contains(&st), "POST track: {st} {resp}");
    for (idx, (s, e)) in [(0, 100), (100, 200)].iter().enumerate() {
        let chunk_req = format!(
            r#"{{"start_ms":{s},"end_ms":{e},"data_b64":"{}"}}"#,
            b64_encode(&[idx as u8; 16])
        );
        let (st, resp) = http_request(
            &coord1,
            "POST",
            "/api/v1/media/tracks/trk_tra334/chunks",
            &chunk_req,
        );
        assert!((200..300).contains(&st), "POST chunk {idx}: {st} {resp}");
    }
    let (st, slice_resp) = http_request(
        &coord1,
        "GET",
        "/api/v1/media/tracks/trk_tra334/slice?start_ms=0&end_ms=500&format=json",
        "",
    );
    assert_eq!(st, 200, "GET slice: {slice_resp}");
    let chunks = json::parse(&slice_resp)
        .unwrap()
        .get("chunks")
        .and_then(|v| v.as_array())
        .map(|a| a.len())
        .unwrap_or(0);
    assert_eq!(chunks, 2, "expected 2 chunks in slice: {slice_resp}");

    // 5. Dictionary upsert across keys -> dictGet works across coordinator.
    let (st, resp) = http_request(
        &coord1,
        "POST",
        "/api/v1/query",
        r#"{"query":"CREATE DICTIONARY tra334_dict (key String, value String) PRIMARY KEY key SOURCE(TRAJECTDB()) LAYOUT(HASHED())"}"#,
    );
    assert_eq!(st, 200, "CREATE DICTIONARY: {resp}");
    let dict_req = r#"{"rows":[{"key":"k_alpha","value":"v_alpha"},{"key":"k_beta","value":"v_beta"}]}"#;
    let (st, resp) = http_request(&coord1, "POST", "/api/v1/dictionaries/tra334_dict/rows", dict_req);
    assert!((200..300).contains(&st), "POST dict rows: {st} {resp}");
    let (st, resp) = http_request(
        &coord1,
        "POST",
        "/api/v1/query",
        r#"{"query":"SELECT dictGet('tra334_dict', 'value', 'k_alpha') AS a, dictGet('tra334_dict', 'value', 'k_beta') AS b"}"#,
    );
    assert_eq!(st, 200, "dictGet query: {resp}");
    assert_eq!(
        query_rows(&resp),
        vec![vec!["v_alpha".to_string(), "v_beta".to_string()]]
    );

    // 6. Datasets + robotics plans.
    let (st, resp) = http_request(
        &coord1,
        "POST",
        "/api/v1/datasets",
        r#"{"name":"ds_tra334","trace_ids":["0123456789abcdef0123456789abcdef"]}"#,
    );
    assert!((200..300).contains(&st), "POST /api/v1/datasets: {st} {resp}");
    let (st, resp) = http_request(&coord1, "GET", "/api/v1/datasets/ds_tra334", "");
    assert_eq!(st, 200, "GET /api/v1/datasets/ds_tra334: {resp}");
    assert!(resp.contains("ds_tra334"), "missing dataset name: {resp}");
    let (st, resp) = http_request(&coord1, "GET", "/api/v1/datasets/ds_tra334?user=alice", "");
    assert_eq!(st, 200, "GET /api/v1/datasets/ds_tra334?user=alice failed: {resp}");

    let (st, resp) = http_request(
        &coord1,
        "POST",
        "/api/v1/robotics/plans",
        r#"{"trace_id":"0123456789abcdef0123456789abcdef","plan_id":"plan_1","steps":["pick","place"]}"#,
    );
    assert!((200..300).contains(&st), "POST /api/v1/robotics/plans: {st} {resp}");

    // 7. Route-parity audit: none of the documented routes may return "coordinator route not found".
    let documented: [(&str, &str, &str); 20] = [
        ("GET", "/ping", ""),
        ("GET", "/healthz", ""),
        ("GET", "/readyz", ""),
        ("GET", "/api/v1/query?query=SELECT%201", ""),
        ("POST", "/api/v1/query", r#"{"query":"SELECT 1"}"#),
        ("POST", "/api/v1/blobs", "{}"),
        ("GET", "/api/v1/blobs/0000", ""),
        ("POST", "/api/v1/media/image", "{}"),
        ("GET", "/api/v1/media/image/0000", ""),
        ("POST", "/api/v1/media", "{}"),
        ("GET", "/api/v1/media/0000", ""),
        ("GET", "/api/v1/media/tracks", ""),
        ("POST", "/api/v1/media/tracks/x/chunks", "{}"),
        ("GET", "/api/v1/media/tracks/x/slice", ""),
        ("POST", "/api/v1/dictionaries/d/rows", "{}"),
        ("POST", "/api/v1/robotics/plans", "{}"),
        ("POST", "/api/v1/datasets", "{}"),
        ("GET", "/api/v1/datasets/x", ""),
        ("POST", "/api/v1/experiments", "{}"),
        ("GET", "/api/v1/experiments/pareto", ""),
    ];
    for (method, path, body) in documented {
        let (st, resp) = http_request(&coord1, method, path, body);
        assert!(
            !resp.contains("coordinator route not found"),
            "route {method} {path} returned coordinator 404: {st} {resp}"
        );
    }

    // 8. Positive controls: unknown route still returns 404, /healthz & /readyz & /api/v1/traces/<id>.
    let (st, resp) = http_request(&coord1, "GET", "/api/v1/no-such-route", "");
    assert_eq!(st, 404, "expected 404 for unknown route: {resp}");
    assert!(resp.contains("coordinator route not found"));
    let (st, _) = http_request(&health1, "GET", "/healthz", "");
    assert_eq!(st, 200);
    let (st, _) = http_request(&health1, "GET", "/readyz", "");
    assert_eq!(st, 200);
    let (st, resp) = http_request(
        &coord1,
        "GET",
        "/api/v1/traces/0123456789abcdef0123456789abcdef",
        "",
    );
    assert!(!resp.contains("coordinator route not found"), "traces/<id>: {st} {resp}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tra334_multiraft_cluster_replicates_new_routes_to_all_replicas() {
    let dir = make_temp_dir("tra334_mr");
    let http0 = format!("127.0.0.1:{}", free_port());
    let http1 = format!("127.0.0.1:{}", free_port());
    let raft0 = format!("127.0.0.1:{}", free_port());
    let raft1 = format!("127.0.0.1:{}", free_port());
    let peers = format!("1={raft0},2={raft1}");
    let bin = env!("CARGO_BIN_EXE_trajectdb");

    let _n0 = ChildGuard(
        Command::new(bin)
            .args([
                "serve",
                "--bind",
                &http0,
                "--data",
                dir.join("r0").to_str().unwrap(),
                "--multi-raft-shard-id",
                "0",
                "--multi-raft-node-id",
                "1",
                "--multi-raft-bind",
                &raft0,
                "--multi-raft-peers",
                &peers,
                "--multi-raft-heartbeat-ms",
                "50",
                "--multi-raft-election-timeout-ms",
                "180",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn mr node 1"),
    );
    let _n1 = ChildGuard(
        Command::new(bin)
            .args([
                "serve",
                "--bind",
                &http1,
                "--data",
                dir.join("r1").to_str().unwrap(),
                "--multi-raft-shard-id",
                "0",
                "--multi-raft-node-id",
                "2",
                "--multi-raft-bind",
                &raft1,
                "--multi-raft-peers",
                &peers,
                "--multi-raft-heartbeat-ms",
                "50",
                "--multi-raft-election-timeout-ms",
                "180",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn mr node 2"),
    );
    wait_ready(&http0, Duration::from_secs(30));
    wait_ready(&http1, Duration::from_secs(30));

    let coord_addr = format!("127.0.0.1:{}", free_port());
    let mr_spec = format!("0=1@http://{http0}|{raft0}+2@http://{http1}|{raft1}");
    let _coord = ChildGuard(
        Command::new(bin)
            .args([
                "coordinator",
                "--bind",
                &coord_addr,
                "--multi-raft-shards",
                &mr_spec,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn mr coordinator"),
    );
    wait_ready(&coord_addr, Duration::from_secs(30));

    // Retry briefly until Raft leader is elected for shard 0.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut blob_hash = String::new();
    let blob_req = format!(r#"{{"data_b64":"{}"}}"#, b64_encode(b"mr-blob-tra334"));
    while std::time::Instant::now() < deadline {
        let (st, resp) = http_request(&coord_addr, "POST", "/api/v1/blobs", &blob_req);
        if (200..300).contains(&st) {
            let doc = json::parse(&resp).unwrap();
            blob_hash = doc
                .get("blob_hash")
                .or_else(|| doc.get("hash"))
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            break;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    assert!(!blob_hash.is_empty(), "Multi-Raft POST /api/v1/blobs never succeeded");

    let (st, resp) = http_request(
        &coord_addr,
        "POST",
        "/api/v1/datasets",
        r#"{"name":"mr_ds","trace_ids":["0123456789abcdef0123456789abcdef"]}"#,
    );
    assert!((200..300).contains(&st), "MR POST datasets: {st} {resp}");

    // Multi-Raft acknowledges once the leader has applied the entry; followers apply it
    // asynchronously (docs/interfaces/http-rest-api.md:531). Poll each replica until both
    // entries are visible. Only 404 (not applied yet) is retried; any other status fails at once.
    let repl_deadline = std::time::Instant::now() + Duration::from_secs(15);
    for rep_addr in [&http0, &http1] {
        let (st_b, bytes_b, st_d, body_d) = loop {
            let (st_b, _, bytes_b) = http_raw(
                rep_addr,
                "GET",
                &format!("/api/v1/blobs/{blob_hash}?raw=1"),
                &[],
                &[],
            );
            let (st_d, body_d) = http_request(rep_addr, "GET", "/api/v1/datasets/mr_ds", "");
            let pending = st_b == 404 || st_d == 404;
            if !pending || std::time::Instant::now() >= repl_deadline {
                break (st_b, bytes_b, st_d, body_d);
            }
            std::thread::sleep(Duration::from_millis(25));
        };
        assert_eq!(st_b, 200, "replica {rep_addr} missing blob");
        assert_eq!(bytes_b, b"mr-blob-tra334");
        assert_eq!(st_d, 200, "replica {rep_addr} missing dataset: {body_d}");
        assert!(body_d.contains("mr_ds"), "replica {rep_addr} returned wrong dataset: {body_d}");
    }

    let _ = std::fs::remove_dir_all(&dir);
}

fn media_track_count(addr: &str) -> usize {
    let (st, resp) = http_request(addr, "GET", "/api/v1/media/tracks", "");
    assert_eq!(st, 200, "GET /api/v1/media/tracks on {addr}: {resp}");
    json::parse(&resp)
        .unwrap()
        .as_array()
        .map(|a| a.len())
        .unwrap_or_else(|| panic!("GET /api/v1/media/tracks on {addr} is not an array: {resp}"))
}

/// TRA-334: list reads gather every shard instead of shard 0, and dataset promote runs on the
/// shard that owns the dataset name, so GET by name sees the promoted version.
#[test]
fn tra334_list_reads_gather_all_shards_and_promote_follows_dataset_name() {
    let dir = make_temp_dir("tra334_lists");
    let (_s0, a0) = spawn_shard(&dir, "s0");
    let (_s1, a1) = spawn_shard(&dir, "s1");
    let health = format!("127.0.0.1:{}", free_port());
    let (_c, coord) = spawn_coord_with_health(&[a0.clone(), a1.clone()], &health, &[]);

    // Tracks are written keyed by trace ID, so distinct trace IDs spread over both shards.
    let n = 16usize;
    for i in 1..=n {
        let tid = format!("{:032x}", (i as u128) * 0x0123_4567_89ab_cdef_0123_4567_89ab_cdef_u128);
        let body = format!(
            r#"{{"trace_id":"{tid}","track_id":"trk_list_{i}","modality":"audio","codec":"pcm16","sample_rate_hz":16000}}"#
        );
        let (st, resp) = http_request(&coord, "POST", "/api/v1/media/tracks", &body);
        assert!((200..300).contains(&st), "POST track {i}: {st} {resp}");
    }
    let on0 = media_track_count(&a0);
    let on1 = media_track_count(&a1);
    assert_eq!(on0 + on1, n, "every track must be stored on exactly one shard");
    assert!(
        on0 > 0 && on1 > 0,
        "fixture must spread tracks over both shards: {on0}/{on1}"
    );
    assert_eq!(
        media_track_count(&coord),
        n,
        "the coordinator must list the tracks of every shard"
    );

    // Several names so that some are owned by a shard other than the first one.
    for i in 0..8 {
        let name = format!("ds_promote_{i}");
        let (st, resp) = http_request(
            &coord,
            "POST",
            "/api/v1/datasets",
            &format!(r#"{{"name":"{name}","items":[]}}"#),
        );
        assert!((200..300).contains(&st), "create {name}: {st} {resp}");
        let (st, resp) = http_request(
            &coord,
            "POST",
            "/api/v1/datasets/promote",
            &format!(r#"{{"name":"{name}","trace_ids":["0123456789abcdef0123456789abcdef"]}}"#),
        );
        assert!((200..300).contains(&st), "promote {name}: {st} {resp}");
        let (st, resp) = http_request(&coord, "GET", &format!("/api/v1/datasets/{name}"), "");
        assert_eq!(st, 200, "GET dataset {name}: {resp}");
        let doc = json::parse(&resp).unwrap();
        assert_eq!(
            doc.get("version").and_then(|v| v.as_u64()),
            Some(2),
            "{name}: promote must extend the version created by POST /api/v1/datasets: {resp}"
        );
        assert_eq!(
            doc.get("item_count").and_then(|v| v.as_u64()),
            Some(1),
            "{name}: the promoted trace must be in the latest version: {resp}"
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}
