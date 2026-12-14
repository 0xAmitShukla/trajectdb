//! Exercise the shipped SQL clients, REST and MCP using a temporary local lake and a
//! loopback S3-compatible endpoint.
use std::{
    fs,
    io::{Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use trajectdb::{
    SpanId,
    codec::{
        arrow_parquet::write_zstd_parquet_file,
        json::{self, JsonValue},
    },
    storage::iceberg::export_iceberg_v2_local,
};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("tdb-lake-{}", SpanId::new_random().to_hex()));
        let lake = path.join("lake");
        fs::create_dir_all(&lake).unwrap();
        let columns = vec!["run_id".into(), "result".into()];
        let rows = (1..=3)
            .map(|i| vec![JsonValue::Int(i), JsonValue::String(format!("sample-{i}"))])
            .collect::<Vec<_>>();
        write_zstd_parquet_file(lake.join("evals.parquet"), &columns, &rows).unwrap();
        export_iceberg_v2_local(path.join("warehouse/runs"), "runs", &columns, &rows).unwrap();
        Self(path)
    }

    fn cli(&self, command: &str) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_trajectdb"));
        c.env_clear()
            .arg(command)
            .arg(if command == "quickstart" {
                "--data"
            } else {
                "--data-dir"
            })
            .arg(self.0.join("db"));
        c
    }

    fn roots(&self, command: &mut Command) {
        command
            .arg("--lake-local-root")
            .arg(self.0.join("lake"))
            .arg(format!(
                "--lake-local-root={}",
                self.0.join("warehouse").display()
            ));
    }

    fn query(&self, sql: &str, configured: bool) -> Output {
        let mut cmd = self.cli("query");
        if configured {
            self.roots(&mut cmd);
        }
        cmd.args(["--format", "json", sql]).output().unwrap()
    }

    fn start(&self, command: &str, configured: bool) -> Server {
        let addr = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let mut cmd = self.cli(command);
        if command == "reader" {
            cmd.arg("--object-store-dir").arg(self.0.join("cold"));
        }
        if command == "quickstart" {
            cmd.args(["--no-seed", "--pg-bind", "127.0.0.1:0"]);
        } else {
            cmd.args(["--workers", "2"]);
        }
        if configured {
            self.roots(&mut cmd);
            cmd.arg("--lake-mount").arg(format!(
                "s3://eval-bucket=file://{}",
                self.0.join("lake").display()
            ));
        }
        let child = cmd
            .args(["--bind", &addr.to_string()])
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let mut server = Server(child, format!("http://{addr}"));
        let start = Instant::now();
        loop {
            assert!(
                server.0.try_wait().unwrap().is_none(),
                "serve exited before readiness"
            );
            if curl()
                .arg(format!("{}/health", server.1))
                .output()
                .unwrap()
                .status
                .success()
            {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "serve startup timeout"
            );
            thread::sleep(Duration::from_millis(50));
        }
        server
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn curl() -> Command {
    let mut cmd = Command::new("curl");
    cmd.args([
        "-q",
        "--silent",
        "--show-error",
        "--noproxy",
        "*",
        "--max-time",
        "15",
    ]);
    cmd
}

struct Server(Child, String);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
impl Server {
    fn post(&self, path: &str, body: &str, status: u16) -> JsonValue {
        let out = curl()
            .args([
                "-H",
                "Content-Type: application/json",
                "--data-binary",
                body,
                "-w",
                "\n%{http_code}",
            ])
            .arg(format!("{}{path}", self.1))
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8(out.stdout).unwrap();
        let (data, code) = text.rsplit_once('\n').unwrap();
        assert_eq!(code, status.to_string(), "{body} -> {data}");
        json::parse(data).unwrap()
    }
    fn sql(&self, query: &str) -> JsonValue {
        self.post("/api/v1/query", &format!(r#"{{"query":"{query}"}}"#), 200)
    }
}

fn parse_ok(output: Output) -> JsonValue {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    json::parse(std::str::from_utf8(&output.stdout).unwrap()).unwrap()
}
fn rejected(output: Output, reason: &str) {
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && error.contains(reason),
        "{error}"
    );
}
fn check_three(output: Output) {
    let json = parse_ok(output);
    let rows = json.get("rows").unwrap().as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].as_array().unwrap()[0].as_u64(), Some(3));
}

#[test]
fn default_lake_is_disabled() {
    let f = Fixture::new();
    for sql in [
        "SELECT count(*) FROM parquet('evals.parquet')",
        "SELECT * FROM iceberg('runs')",
    ] {
        rejected(
            f.query(sql, false),
            "local filesystem external access is disabled",
        );
    }
    rejected(
        f.query(
            "SELECT count(*) FROM parquet('s3://eval-bucket/evals.parquet')",
            false,
        ),
        "no ObjectStore mount configured",
    );
    let server = f.start("serve", false);
    let denied = server.post(
        "/api/v1/lake/query",
        r#"{"format":"parquet","location":"evals.parquet"}"#,
        403,
    );
    assert!(
        denied
            .to_canonical_string()
            .contains("local filesystem external access is disabled")
    );
}

#[test]
fn local_query_and_shell_round_trip() {
    let f = Fixture::new();
    let path = f.0.join("lake/evals.parquet");
    let sql = format!("SELECT count(*) FROM parquet('{}')", path.display());
    check_three(f.query(&sql, true));
    let read = parse_ok(f.query("SELECT * FROM iceberg('runs') ORDER BY run_id", true));
    let rows = read.get("rows").unwrap().as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2].as_array().unwrap()[1].as_str(), Some("sample-3"));
    parse_ok(f.query(
        "CREATE EXTERNAL TABLE e FORMAT PARQUET LOCATION 'evals.parquet'",
        true,
    ));
    check_three(f.query("SELECT count(*) FROM e", true));
    // Authorization is process-scoped even for a persisted registration.
    rejected(
        f.query("SELECT count(*) FROM e", false),
        "local filesystem external access is disabled",
    );
    let mut shell = f
        .cli("shell")
        .env("TRAJECTDB_LAKE_LOCAL_ROOTS", f.0.join("warehouse"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    shell
        .stdin
        .take()
        .unwrap()
        .write_all(b"SELECT result FROM iceberg('runs') ORDER BY run_id;\n\\q\n")
        .unwrap();
    let out = shell.wait_with_output().unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        out.status.success() && stdout.contains("sample-1") && stdout.contains("sample-3"),
        "{stdout} {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn explicit_local_bucket_aliases_are_scoped() {
    let f = Fixture::new();
    let mounts = format!(
        "s3://eval-bucket=file://{},gs://other-bucket=file://{}",
        f.0.join("lake").display(),
        f.0.join("warehouse").display()
    );
    let query = |sql: &str| {
        f.cli("query")
            .env("TRAJECTDB_LAKE_MOUNTS", &mounts)
            .args(["--format", "json", sql])
            .output()
            .unwrap()
    };
    check_three(query(
        "SELECT count(*) FROM parquet('s3://eval-bucket/evals.parquet')",
    ));
    check_three(query(
        "SELECT count(*) FROM iceberg('gs://other-bucket/runs')",
    ));
    rejected(
        query("SELECT count(*) FROM parquet('evals.parquet')"),
        "local filesystem external access is disabled",
    );
    rejected(
        query(
            "CREATE EXTERNAL TABLE absent FORMAT PARQUET LOCATION 's3://unconfigured/evals.parquet'",
        ),
        "no ObjectStore mount configured",
    );
}

#[test]
fn reject_unconfigured_bucket_before_recording_a_table() {
    let f = Fixture::new();
    rejected(
        f.query(
            "CREATE EXTERNAL TABLE absent FORMAT ICEBERG LOCATION 'gs://absent-bucket/runs'",
            false,
        ),
        "no ObjectStore mount configured",
    );
    let reply = parse_ok(f.query("SHOW EXTERNAL TABLES", false));
    assert_eq!(reply.get("row_count").unwrap().as_u64(), Some(0));
}

#[test]
fn serve_runs_sql_http_and_mcp_with_local_files() {
    let f = Fixture::new();
    let s = f.start("serve", true);
    s.sql("CREATE EXTERNAL TABLE e FORMAT PARQUET LOCATION 'evals.parquet'");
    for table in [
        "e",
        "parquet('evals.parquet')",
        "parquet('s3://eval-bucket/evals.parquet')",
        "iceberg('runs')",
    ] {
        let result = s.sql(&format!("SELECT count(*) AS n FROM {table}"));
        let rows = result.get("rows").unwrap().as_array().unwrap();
        assert_eq!(rows[0].get("n").unwrap().as_u64(), Some(3), "{table}");
    }
    for args in [
        r#"{"table_name":"e"}"#,
        r#"{"format":"parquet","location":"evals.parquet"}"#,
        r#"{"format":"iceberg","location":"runs"}"#,
    ] {
        let reply = s.post("/api/v1/lake/query", args, 200);
        assert_eq!(reply.get("row_count").unwrap().as_u64(), Some(3));
        let mcp=s.post("/mcp",&format!(r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"query_external_lake","arguments":{args}}}}}"#),200);
        let result = mcp.get("result").unwrap();
        let text = result.get("content").unwrap().as_array().unwrap()[0]
            .get("text")
            .unwrap()
            .as_str()
            .unwrap();
        assert_ne!(
            result.get("isError").and_then(JsonValue::as_bool),
            Some(true),
            "{text}"
        );
        assert_eq!(
            json::parse(text)
                .unwrap()
                .get("row_count")
                .unwrap()
                .as_u64(),
            Some(3)
        );
    }
    let bad = s.post(
        "/api/v1/lake/external-tables",
        r#"{"name":"absent","format":"PARQUET","location":"s3://unconfigured/evals.parquet"}"#,
        400,
    );
    assert!(
        bad.to_canonical_string()
            .contains("no ObjectStore mount configured")
    );
}

#[test]
fn serve_runs_sql_on_reader_and_quickstart() {
    for command in ["reader", "quickstart"] {
        let f = Fixture::new();
        let server = f.start(command, true);
        let reply = server.sql("SELECT count(*) AS n FROM parquet('evals.parquet')");
        let rows = reply.get("rows").unwrap().as_array().unwrap();
        assert_eq!(rows[0].get("n").unwrap().as_u64(), Some(3), "{command}");
    }
}

#[test]
fn local_query_and_shell_flags_override_environment() {
    let f = Fixture::new();
    let disabled = f
        .cli("query")
        .env("TRAJECTDB_LAKE_LOCAL_ROOTS", f.0.join("lake"))
        .arg("--lake-local-root")
        .arg(f.0.join("warehouse"))
        .arg(format!(
            "SELECT count(*) FROM parquet('{}')",
            f.0.join("lake/evals.parquet").display()
        ))
        .output()
        .unwrap();
    rejected(disabled, "escapes allowed_local_root");
    let missing = f
        .cli("query")
        .arg("--lake-local-root")
        .arg(f.0.join("missing"))
        .arg("SELECT 1")
        .output()
        .unwrap();
    rejected(missing, "existing directory");
}

/// Loopback path-style S3 endpoint holding one object in one bucket. It serves HEAD,
/// ranged and full GET and ListObjectsV2, and counts object reads so a test can prove
/// the scan went through the mounted object store rather than a local alias.
struct MockS3 {
    addr: String,
    reads: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<()>>,
}

impl MockS3 {
    fn start(bucket: &'static str, key: &'static str, object: Vec<u8>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        listener.set_nonblocking(true).unwrap();
        let reads = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let (reads_bg, stop_bg) = (Arc::clone(&reads), Arc::clone(&stop));
        let worker = thread::spawn(move || {
            while !stop_bg.load(Ordering::Acquire) {
                let mut conn = match listener.accept() {
                    Ok((conn, _)) => conn,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(_) => break,
                };
                let _ = conn.set_nonblocking(false);
                let _ = conn.set_read_timeout(Some(Duration::from_secs(2)));
                let mut buf = vec![0u8; 16 * 1024];
                let n = conn.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    continue;
                }
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                let mut request_line = req.lines().next().unwrap_or("").split_whitespace();
                let method = request_line.next().unwrap_or("").to_string();
                let target = request_line.next().unwrap_or("/").to_string();
                let (path, query) = target.split_once('?').unwrap_or((target.as_str(), ""));
                let range = req.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("range").then(|| v.trim().to_string())
                });
                let object_key = path
                    .trim_start_matches('/')
                    .strip_prefix(bucket)
                    .map(|rest| rest.trim_start_matches('/'));
                let len = object.len();
                let response: Vec<u8> = if method == "GET" && query.contains("list-type=2") {
                    let prefix = query
                        .split('&')
                        .find_map(|kv| kv.strip_prefix("prefix="))
                        .unwrap_or("")
                        .replace("%2F", "/");
                    let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                    if key.starts_with(&prefix) {
                        xml.push_str(&format!(
                            "<Contents><Key>{key}</Key><Size>{len}</Size></Contents>"
                        ));
                    }
                    xml.push_str("</ListBucketResult>");
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
                        xml.len()
                    )
                    .into_bytes()
                } else if object_key != Some(key) {
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
                } else if method == "HEAD" {
                    format!("HTTP/1.1 200 OK\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n")
                        .into_bytes()
                } else {
                    reads_bg.fetch_add(1, Ordering::Relaxed);
                    let spec = range
                        .as_deref()
                        .and_then(|r| r.strip_prefix("bytes="))
                        .and_then(|r| r.split_once('-'));
                    match spec {
                        Some((start, end)) => {
                            let last = len.saturating_sub(1);
                            let (start, end) = if start.is_empty() {
                                let n = end.parse::<usize>().unwrap_or(0).min(len);
                                (len - n, last)
                            } else {
                                let end = if end.is_empty() {
                                    last
                                } else {
                                    end.parse::<usize>().unwrap_or(0).min(last)
                                };
                                (start.parse::<usize>().unwrap_or(0), end)
                            };
                            if len == 0 || start > end {
                                b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                    .to_vec()
                            } else {
                                let mut out = format!(
                                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{len}\r\nConnection: close\r\n\r\n",
                                    end - start + 1
                                )
                                .into_bytes();
                                out.extend_from_slice(&object[start..=end]);
                                out
                            }
                        }
                        None => {
                            let mut out = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
                            )
                            .into_bytes();
                            out.extend_from_slice(&object);
                            out
                        }
                    }
                };
                let _ = conn.write_all(&response);
            }
        });
        Self {
            addr,
            reads,
            stop,
            worker: Some(worker),
        }
    }
}

impl Drop for MockS3 {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

/// A real (non-file) S3 mount from the binary: the scan resolves the mounted object store
/// and reads the object over HTTP, the path the file-backed alias never exercises.
#[test]
fn remote_s3_mount_reads_through_the_object_store_path() {
    let f = Fixture::new();
    let object = fs::read(f.0.join("lake/evals.parquet")).unwrap();
    let s3 = MockS3::start("eval-bucket", "evals.parquet", object);
    let mount = format!("s3://eval-bucket=http://{}", s3.addr);
    let query = |mount: &str, sql: &str| {
        f.cli("query")
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "secret")
            .arg("--lake-mount")
            .arg(mount)
            .args(["--format", "json", sql])
            .output()
            .unwrap()
    };
    check_three(query(
        mount.as_str(),
        "SELECT count(*) FROM parquet('s3://eval-bucket/evals.parquet')",
    ));
    assert!(
        s3.reads.load(Ordering::Relaxed) > 0,
        "the scan must read the object from the mounted endpoint"
    );
    parse_ok(query(
        mount.as_str(),
        "CREATE EXTERNAL TABLE remote_e FORMAT PARQUET LOCATION 's3://eval-bucket/evals.parquet'",
    ));
    check_three(query(mount.as_str(), "SELECT count(*) FROM remote_e"));

    // One mounted bucket authorizes neither another bucket nor local paths.
    rejected(
        query(
            mount.as_str(),
            "SELECT count(*) FROM parquet('s3://other-bucket/evals.parquet')",
        ),
        "no ObjectStore mount configured",
    );
    rejected(
        query(
            mount.as_str(),
            "CREATE EXTERNAL TABLE absent FORMAT PARQUET LOCATION 's3://other-bucket/evals.parquet'",
        ),
        "no ObjectStore mount configured",
    );
    let local = format!(
        "SELECT count(*) FROM parquet('{}')",
        f.0.join("lake/evals.parquet").display()
    );
    rejected(
        query(mount.as_str(), local.as_str()),
        "local filesystem external access is disabled",
    );

    // Malformed mounts fail at startup instead of opening a broader policy.
    rejected(
        query("s3://eval-bucket=ftp://127.0.0.1:1", "SELECT 1"),
        "--lake-mount",
    );
    rejected(
        query("s3://eval-bucket/prefix", "SELECT 1"),
        "invalid bucket name",
    );
    let with_path = format!("s3://eval-bucket=http://{}/path", s3.addr);
    rejected(query(with_path.as_str(), "SELECT 1"), "no path");
    let duplicate = format!("{mount},s3://eval-bucket");
    let dup = f
        .cli("query")
        .env("TRAJECTDB_LAKE_MOUNTS", duplicate.as_str())
        .args(["--format", "json", "SELECT 1"])
        .output()
        .unwrap();
    rejected(dup, "duplicate lake mount");
}
