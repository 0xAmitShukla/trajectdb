use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use trajectdb::codec::json::{self, JsonValue};

fn make_temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_tra85_{label}_{}_{}",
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
    PathBuf::from(env!("CARGO_BIN_EXE_trajectdb"))
}

struct ChildGuard(Option<Child>);
impl ChildGuard {
    fn stop_now(&mut self) {
        if let Some(mut c) = self.0.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}
impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.stop_now();
    }
}

fn output_with_deadline(cmd: &mut Command, limit: Duration, what: &str) -> std::process::Output {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|e| panic!("{what}: spawn failed: {e}"));
    let deadline = Instant::now() + limit;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "{what}: still running after {limit:?}; the non-loopback --wan-bind gate did not fail closed"
                );
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("{what}: try_wait failed: {e}"),
        }
    }
    child
        .wait_with_output()
        .unwrap_or_else(|e| panic!("{what}: wait_with_output failed: {e}"))
}

fn http_req(
    addr: &str,
    method: &str,
    path: &str,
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

fn query_count(addr: &str, sql: &str) -> Option<i64> {
    let body = format!(r#"{{"query":"{sql}"}}"#);
    let (code, resp) = http_req(addr, "POST", "/api/v1/query", Some(body.as_bytes())).ok()?;
    if code != 200 {
        return None;
    }
    let v = json::parse(&String::from_utf8_lossy(&resp)).ok()?;
    let first = v.get("rows")?.as_array()?.first()?;
    let cell = match first {
        JsonValue::Array(a) => a.first(),
        JsonValue::Object(m) => m.values().next(),
        _ => None,
    }?;
    cell.as_i64().or_else(|| cell.as_u64().map(|u| u as i64))
}

fn spawn_region_node(
    bin: &Path,
    data_dir: &Path,
    region_id: &str,
    http_addr: &str,
    wan_bind: &str,
    wan_peers: &str,
    hmac_secret: &str,
) -> ChildGuard {
    let child = Command::new(bin)
        .args([
            "serve",
            "--data",
            data_dir.to_str().unwrap(),
            "--bind",
            http_addr,
            "--workers",
            "4",
            "--drain-secs",
            "0",
            "--scrub-interval-secs",
            "0",
            "--region-id",
            region_id,
            "--wan-bind",
            wan_bind,
            "--wan-peers",
            wan_peers,
            "--wan-hmac-secret",
            hmac_secret,
            "--wan-poll-ms",
            "40",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn trajectdb serve");
    ChildGuard(Some(child))
}

#[test]
fn test_tra85_two_region_wan_replication_residency_and_rpo_lag() {
    let dir = make_temp_dir("wan_two_regions");
    let bin = trajectdb_bin();
    let hmac = "tra85-shared-wan-hmac-secret-key!";

    let http_a = format!("127.0.0.1:{}", free_port());
    let http_b = format!("127.0.0.1:{}", free_port());
    let wan_a = format!("127.0.0.1:{}", free_port());
    let wan_b = format!("127.0.0.1:{}", free_port());
    let data_a = dir.join("region_a");
    let data_b = dir.join("region_b");
    fs::create_dir_all(&data_a).unwrap();
    fs::create_dir_all(&data_b).unwrap();

    let _node_a = spawn_region_node(
        &bin,
        &data_a,
        "us-east-1",
        &http_a,
        &wan_a,
        &format!("eu-west-1={wan_b}"),
        hmac,
    );
    let mut node_b = spawn_region_node(
        &bin,
        &data_b,
        "eu-west-1",
        &http_b,
        &wan_b,
        &format!("us-east-1={wan_a}"),
        hmac,
    );

    wait_until(Duration::from_secs(12), "region A and B healthy", || {
        http_req(&http_a, "GET", "/readyz", None).is_ok_and(|(c, _)| c == 200)
            && http_req(&http_b, "GET", "/readyz", None).is_ok_and(|(c, _)| c == 200)
    });

    // Configure active-active tenant `global-saas` (allowed in both regions) and strict tenant `us-strict` (us-east-1 only)
    let global_policy = br#"{"tenant_id":"global-saas","home_region":"us-east-1","replica_regions":["eu-west-1"],"mode":"active_active"}"#;
    let strict_policy = br#"{"tenant_id":"us-strict","home_region":"us-east-1","mode":"strict_pinned"}"#;
    for addr in [&http_a, &http_b] {
        let (c1, b1) = http_req(addr, "POST", "/api/v1/cluster/geo/policies", Some(global_policy)).unwrap();
        assert!(c1 == 200 || c1 == 201, "set global policy on {addr} ({c1}): {}", String::from_utf8_lossy(&b1));
        let (c2, b2) = http_req(addr, "POST", "/api/v1/cluster/geo/policies", Some(strict_policy)).unwrap();
        assert!(c2 == 200 || c2 == 201, "set strict policy on {addr} ({c2}): {}", String::from_utf8_lossy(&b2));
    }

    // Write one active-active span and one strict us-east-1-only span on A
    let otlp_global_1 = br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"00000000000000000000000000085001","spanId":"0000000000085001","name":"tra85_global_1","startTimeUnixNano":"1760000000000000000","endTimeUnixNano":"1760000000001000000","attributes":[{"key":"tenant_id","value":{"stringValue":"global-saas"}}]}]}]}]}"#;
    let otlp_strict = br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"00000000000000000000000000085002","spanId":"0000000000085002","name":"tra85_strict_only","startTimeUnixNano":"1760000000000000000","endTimeUnixNano":"1760000000001000000","attributes":[{"key":"tenant_id","value":{"stringValue":"us-strict"}}]}]}]}]}"#;
    let (sg1, bg1) = http_req(&http_a, "POST", "/v1/traces", Some(otlp_global_1)).unwrap();
    assert_eq!(sg1, 200, "ingest global 1 failed: {}", String::from_utf8_lossy(&bg1));
    let (ss, bs) = http_req(&http_a, "POST", "/v1/traces", Some(otlp_strict)).unwrap();
    assert_eq!(ss, 200, "ingest strict failed: {}", String::from_utf8_lossy(&bs));

    // Verify global-saas replicates to B while us-strict NEVER reaches B
    wait_until(Duration::from_secs(10), "global-saas span reaches region B", || {
        query_count(&http_b, "SELECT count() FROM spans WHERE name = 'tra85_global_1'") == Some(1)
    });
    assert_eq!(
        query_count(&http_b, "SELECT count() FROM spans WHERE name = 'tra85_strict_only'"),
        Some(0),
        "STRICT us-east-1 tenant span MUST NEVER replicate to eu-west-1"
    );

    // Wait for node A to receive region B's ACK and drain pending_batches to 0, then verify
    // /api/v1/cluster/geo/status and SHOW REPLICATION STATUS report peer eu-west-1 with lag 0.
    wait_until(Duration::from_secs(5), "node A drains pending_batches to 0 for eu-west-1", || {
        let Ok((200, body)) = http_req(&http_a, "GET", "/api/v1/cluster/geo/status", None) else {
            return false;
        };
        let Ok(st) = json::parse(&String::from_utf8_lossy(&body)) else {
            return false;
        };
        st.get("peers")
            .and_then(|v| v.as_array())
            .and_then(|peers| {
                peers
                    .iter()
                    .find(|p| p.get("peer_region").and_then(|r| r.as_str()) == Some("eu-west-1"))
            })
            .and_then(|p| p.get("pending_batches"))
            .and_then(|v| v.as_u64())
            == Some(0)
    });
    let (st_code, st_body) = http_req(&http_a, "GET", "/api/v1/cluster/geo/status", None).unwrap();
    assert_eq!(st_code, 200);
    let st_json = json::parse(&String::from_utf8_lossy(&st_body)).unwrap();
    assert_eq!(st_json.get("wan_enabled").and_then(|v| v.as_bool()), Some(true));
    let peers = st_json.get("peers").and_then(|v| v.as_array()).expect("peers array");
    let eu_peer = peers
        .iter()
        .find(|p| p.get("peer_region").and_then(|r| r.as_str()) == Some("eu-west-1"))
        .expect("eu-west-1 peer must be listed in /api/v1/cluster/geo/status");
    assert_eq!(eu_peer.get("pending_batches").and_then(|v| v.as_u64()), Some(0));
    assert_eq!(eu_peer.get("lag_ms").and_then(|v| v.as_u64()), Some(0));
    assert!(
        eu_peer.get("records_filtered_residency").and_then(|v| v.as_u64()).unwrap_or(0) >= 1,
        "strict tenant record should be counted in records_filtered_residency"
    );

    // Verify SHOW REPLICATION STATUS also exposes peer eu-west-1 in status_json
    let show_body = br#"{"query":"SHOW REPLICATION STATUS"}"#;
    let (sh_code, sh_resp) = http_req(&http_a, "POST", "/api/v1/query", Some(show_body)).unwrap();
    assert_eq!(sh_code, 200);
    let sh_txt = String::from_utf8_lossy(&sh_resp);
    assert!(
        sh_txt.contains("eu-west-1") && sh_txt.contains("lag_ms"),
        "SHOW REPLICATION STATUS must include peer eu-west-1 and lag_ms: {sh_txt}"
    );

    // Stop region B so it becomes unreachable, write another global-saas span on A, verify lag grows!
    node_b.stop_now();
    let otlp_global_2 = br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"00000000000000000000000000085003","spanId":"0000000000085003","name":"tra85_global_2","startTimeUnixNano":"1760000000000000000","endTimeUnixNano":"1760000000001000000","attributes":[{"key":"tenant_id","value":{"stringValue":"global-saas"}}]}]}]}]}"#;
    let (sg2, bg2) = http_req(&http_a, "POST", "/v1/traces", Some(otlp_global_2)).unwrap();
    assert_eq!(sg2, 200, "ingest global 2 failed: {}", String::from_utf8_lossy(&bg2));

    wait_until(Duration::from_secs(5), "peer lag grows while region B is unreachable", || {
        let Ok((200, b)) = http_req(&http_a, "GET", "/api/v1/cluster/geo/status", None) else {
            return false;
        };
        let Ok(v) = json::parse(&String::from_utf8_lossy(&b)) else {
            return false;
        };
        v.get("peers")
            .and_then(|p| p.as_array())
            .and_then(|arr| {
                arr.iter()
                    .find(|p| p.get("peer_region").and_then(|r| r.as_str()) == Some("eu-west-1"))
            })
            .is_some_and(|p| {
                p.get("pending_batches").and_then(|x| x.as_u64()).unwrap_or(0) >= 1
                    && p.get("lag_ms").and_then(|x| x.as_u64()).unwrap_or(0) > 0
            })
    });

    // Restart region B and verify queued span arrives and lag returns to 0!
    let _node_b_restarted = spawn_region_node(
        &bin,
        &data_b,
        "eu-west-1",
        &http_b,
        &wan_b,
        &format!("us-east-1={wan_a}"),
        hmac,
    );
    wait_until(Duration::from_secs(12), "region B recovers and receives global 2", || {
        query_count(&http_b, "SELECT count() FROM spans WHERE name = 'tra85_global_2'") == Some(1)
    });
    wait_until(Duration::from_secs(10), "peer lag returns to 0 after heal", || {
        let Ok((200, b)) = http_req(&http_a, "GET", "/api/v1/cluster/geo/status", None) else {
            return false;
        };
        let Ok(v) = json::parse(&String::from_utf8_lossy(&b)) else {
            return false;
        };
        v.get("peers")
            .and_then(|p| p.as_array())
            .and_then(|arr| {
                arr.iter()
                    .find(|p| p.get("peer_region").and_then(|r| r.as_str()) == Some("eu-west-1"))
            })
            .is_some_and(|p| {
                p.get("pending_batches").and_then(|x| x.as_u64()) == Some(0)
                    && p.get("lag_ms").and_then(|x| x.as_u64()) == Some(0)
            })
    });

    drop(_node_b_restarted);
    drop(_node_a);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_wan_bind_non_loopback_fail_closed_secret_file_and_forged_frame_rejection() {
    use trajectdb::cluster::geo_replication::{
        encode_wan_frame, RegionId, WanCompression, WanFrameMeta, WanFrameType,
    };

    let dir = make_temp_dir("wan_fail_closed");
    let bin = trajectdb_bin();

    // 2. Non-loopback `--wan-bind 0.0.0.0:<port>` without HMAC or mTLS MUST fail closed!
    let data_unauth = dir.join("unauth");
    let http_unauth = format!("127.0.0.1:{}", free_port());
    let wan_unauth = format!("0.0.0.0:{}", free_port());
    let out_unauth = output_with_deadline(
        Command::new(&bin)
            .args([
                "serve",
                "--data",
                data_unauth.to_str().unwrap(),
                "--bind",
                &http_unauth,
                "--region-id",
                "eu-west-1",
                "--wan-bind",
                &wan_unauth,
            ])
            .env_remove("TRAJECTDB_WAN_HMAC_SECRET")
            .env_remove("TRAJECTDB_WAN_HMAC_SECRET_FILE")
            .env_remove("TRAJECTDB_ALLOW_INSECURE_BIND"),
        Duration::from_secs(30),
        "run unauthenticated non-loopback wan-bind",
    );
    assert!(
        !out_unauth.status.success(),
        "non-loopback --wan-bind without HMAC or mTLS must fail closed"
    );
    let err_unauth = format!(
        "{}{}",
        String::from_utf8_lossy(&out_unauth.stdout),
        String::from_utf8_lossy(&out_unauth.stderr)
    );
    assert!(
        err_unauth.contains("--wan-bind")
            && (err_unauth.contains("HMAC") || err_unauth.contains("mutual TLS")),
        "expected fail-closed peer-auth error for --wan-bind, got: {err_unauth}"
    );

    // 3. One-way server TLS (NO `--tls-client-ca`) + HTTP API keys MUST STILL fail closed on non-loopback `--wan-bind`!
    let mut ca_params = rcgen::CertificateParams::new(vec!["wan-test-ca".into()]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let srv_params =
        rcgen::CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let srv_key = rcgen::KeyPair::generate().unwrap();
    let srv_cert = srv_params.signed_by(&srv_key, &ca_cert, &ca_key).unwrap();
    let cert_path = dir.join("srv.crt");
    let key_path = dir.join("srv.key");
    let keys_path = dir.join("api_keys.txt");
    fs::write(&cert_path, srv_cert.pem()).unwrap();
    fs::write(&key_path, srv_key.serialize_pem()).unwrap();
    fs::write(&keys_path, "admin:secret_http_key_only\n").unwrap();

    // Binary-level check of the --wan-bind gate (src/bin/trajectdb.rs:3014-3019); WanAuthConfig::has_peer_auth is not on this path.
    let data_tls_only = dir.join("tls_no_mtls");
    let out_tls_only = output_with_deadline(
        Command::new(&bin)
            .args([
                "serve",
                "--data",
                data_tls_only.to_str().unwrap(),
                "--bind",
                &format!("127.0.0.1:{}", free_port()),
                "--tls-cert",
                cert_path.to_str().unwrap(),
                "--tls-key",
                key_path.to_str().unwrap(),
                "--api-keys-file",
                keys_path.to_str().unwrap(),
                "--region-id",
                "eu-west-1",
                "--wan-bind",
                &format!("0.0.0.0:{}", free_port()),
            ])
            .env_remove("TRAJECTDB_WAN_HMAC_SECRET")
            .env_remove("TRAJECTDB_WAN_HMAC_SECRET_FILE")
            .env_remove("TRAJECTDB_TLS_CLIENT_CA")
            .env_remove("TRAJECTDB_ALLOW_INSECURE_BIND"),
        Duration::from_secs(30),
        "run one-way TLS non-loopback wan-bind",
    );
    assert!(
        !out_tls_only.status.success(),
        "non-loopback --wan-bind with one-way TLS (no --wan-tls-client-ca) and no HMAC must fail closed"
    );

    // 3b. Non-loopback `--wan-bind` with shared HTTP `--tls-client-ca` (no dedicated `--wan-tls-client-ca`
    //     and no HMAC) MUST ALSO fail closed so HTTP client certs cannot impersonate WAN regions!
    let ca_path = dir.join("shared_http_ca.pem");
    fs::write(&ca_path, srv_cert.pem()).unwrap();
    let data_shared_ca = dir.join("shared_http_ca");
    let out_shared_ca = Command::new(&bin)
        .args([
            "serve",
            "--data",
            data_shared_ca.to_str().unwrap(),
            "--bind",
            &format!("127.0.0.1:{}", free_port()),
            "--tls-cert",
            cert_path.to_str().unwrap(),
            "--tls-key",
            key_path.to_str().unwrap(),
            "--tls-client-ca",
            ca_path.to_str().unwrap(),
            "--api-keys-file",
            keys_path.to_str().unwrap(),
            "--region-id",
            "eu-west-1",
            "--wan-bind",
            &format!("0.0.0.0:{}", free_port()),
        ])
        .env_remove("TRAJECTDB_WAN_HMAC_SECRET")
        .env_remove("TRAJECTDB_WAN_HMAC_SECRET_FILE")
        .env_remove("TRAJECTDB_WAN_TLS_CLIENT_CA")
        .env_remove("TRAJECTDB_ALLOW_INSECURE_BIND")
        .output()
        .expect("run shared HTTP client CA non-loopback wan-bind");
    assert!(
        !out_shared_ca.status.success(),
        "non-loopback --wan-bind with shared --tls-client-ca (without --wan-tls-client-ca or HMAC) must fail closed"
    );
    let shared_ca_stderr = String::from_utf8_lossy(&out_shared_ca.stderr);
    assert!(
        shared_ca_stderr.contains("--wan-tls-client-ca"),
        "expected dedicated WAN CA guidance in stderr, got: {shared_ca_stderr}"
    );
    let err_tls_only = format!(
        "{}{}",
        String::from_utf8_lossy(&out_tls_only.stdout),
        String::from_utf8_lossy(&out_tls_only.stderr)
    );
    assert!(
        err_tls_only.contains("serve refusing non-loopback --wan-bind without dedicated WAN peer authentication"),
        "expected the --wan-bind peer-auth gate error for one-way TLS, got: {err_tls_only}"
    );

    // 1. `--help` advertises `--wan-hmac-secret-file` and `TRAJECTDB_WAN_HMAC_SECRET_FILE`.
    let help_out = Command::new(&bin)
        .args(["serve", "--help"])
        .output()
        .expect("run serve --help");
    assert!(help_out.status.success());
    let help_text = String::from_utf8_lossy(&help_out.stdout);
    assert!(
        help_text.contains("--wan-hmac-secret-file")
            && help_text.contains("TRAJECTDB_WAN_HMAC_SECRET_FILE"),
        "serve --help must document --wan-hmac-secret-file: {help_text}"
    );

    // 4. Non-loopback `--wan-bind` with `--wan-hmac-secret-file` starts cleanly AND rejects forged unauthenticated TWAN01 frames!
    let secret_file = dir.join("wan_hmac.secret");
    fs::write(&secret_file, "file-based-wan-hmac-secret-key-32b\n").unwrap();
    let data_file = dir.join("file_hmac");
    let http_file = format!("127.0.0.1:{}", free_port());
    let wan_port = free_port();
    let wan_file_bind = format!("0.0.0.0:{wan_port}");
    let wan_file_connect = format!("127.0.0.1:{wan_port}");
    let child_file = Command::new(&bin)
        .args([
            "serve",
            "--data",
            data_file.to_str().unwrap(),
            "--bind",
            &http_file,
            "--workers",
            "2",
            "--drain-secs",
            "0",
            "--scrub-interval-secs",
            "0",
            "--region-id",
            "eu-west-1",
            "--wan-bind",
            &wan_file_bind,
            "--wan-hmac-secret-file",
            secret_file.to_str().unwrap(),
        ])
        .env_remove("TRAJECTDB_WAN_HMAC_SECRET")
        .env_remove("TRAJECTDB_ALLOW_INSECURE_BIND")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn serve with --wan-hmac-secret-file");
    let mut guard_file = ChildGuard(Some(child_file));
    wait_until(Duration::from_secs(12), "file-HMAC WAN node ready", || {
        http_req(&http_file, "GET", "/readyz", None).is_ok_and(|(c, _)| c == 200)
    });

    // Configure residency policy allowing us-east-1 -> eu-west-1 so ONLY transport auth blocks forgery.
    let policy = br#"{"tenant_id":"victim-tenant","home_region":"us-east-1","replica_regions":["eu-west-1"],"mode":"active_active"}"#;
    let (cp, bp) = http_req(&http_file, "POST", "/api/v1/cluster/geo/policies", Some(policy)).unwrap();
    assert!(cp == 200 || cp == 201, "set policy failed ({cp}): {}", String::from_utf8_lossy(&bp));

    // Send a forged unauthenticated TWAN01 frame (`hmac_key = None`) claiming source_region = us-east-1.
    let meta = WanFrameMeta {
        msg_type: WanFrameType::WalBatch,
        source_region: RegionId::new("us-east-1").unwrap(),
        target_region: RegionId::new("eu-west-1").unwrap(),
        batch_seq: 1,
        min_lsn: 1,
        max_lsn: 1,
        timestamp_ns: 1_760_000_000_000_000_000,
    };
    let (forged_wire, _, _) =
        encode_wan_frame(&meta, br#"{"records":[]}"#, WanCompression::None, None).unwrap();
    let mut sock = TcpStream::connect(&wan_file_connect).expect("connect WAN listener");
    sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    sock.set_write_timeout(Some(Duration::from_secs(3))).unwrap();
    sock.write_all(&forged_wire).unwrap();
    sock.flush().unwrap();
    let mut nack_buf = Vec::new();
    let _ = sock.read_to_end(&mut nack_buf);
    let nack_text = String::from_utf8_lossy(&nack_buf);
    assert!(
        nack_text.contains("HMAC authentication required") || nack_text.contains("\"accepted\":false"),
        "forged unauthenticated TWAN01 frame must be rejected with NACK, got: {nack_text}"
    );
    guard_file.stop_now();

    // 5. Non-loopback `--wan-bind` with `TRAJECTDB_WAN_HMAC_SECRET` env var also starts cleanly.
    let data_env = dir.join("env_hmac");
    let http_env = format!("127.0.0.1:{}", free_port());
    let wan_env_bind = format!("0.0.0.0:{}", free_port());
    let child_env = Command::new(&bin)
        .args([
            "serve",
            "--data",
            data_env.to_str().unwrap(),
            "--bind",
            &http_env,
            "--workers",
            "2",
            "--drain-secs",
            "0",
            "--scrub-interval-secs",
            "0",
            "--region-id",
            "eu-west-1",
            "--wan-bind",
            &wan_env_bind,
        ])
        .env("TRAJECTDB_WAN_HMAC_SECRET", "env-based-wan-hmac-secret-key!!")
        .env_remove("TRAJECTDB_WAN_HMAC_SECRET_FILE")
        .env_remove("TRAJECTDB_ALLOW_INSECURE_BIND")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn serve with TRAJECTDB_WAN_HMAC_SECRET");
    let mut guard_env = ChildGuard(Some(child_env));
    wait_until(Duration::from_secs(12), "env-HMAC WAN node ready", || {
        http_req(&http_env, "GET", "/readyz", None).is_ok_and(|(c, _)| c == 200)
    });
    guard_env.stop_now();

    let _ = fs::remove_dir_all(&dir);
}
