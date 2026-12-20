//! A burst of 32,768 HTTP requests at a `trajectdb serve` process with 16 workers. Every request
//! is answered within 2.5 s of being sent, with `200` or with an admission `503` that carries
//! `Retry-After`, and the server never runs a request it refused: afterwards the store holds
//! exactly the spans of the `200` responses.
//!
//! The requests arrive on 16,384 connections that each send two pipelined span ingests, because
//! one client address can hold only about 28,000 connections to one server port (the default
//! Linux ephemeral port range). A `503` closes its connection, so a request pipelined behind it
//! gets no response. That request was not run either, which the stored span count checks.
//!
//! This is its own test binary because it raises the soft open-file limit of the test process
//! for its client sockets. It runs on Linux only. It is ignored by default because it needs an
//! open-file hard limit of at least 20,000 and several idle cores; run it with
//! `cargo test --features full --test http_admission_burst -- --ignored`.

#[cfg(target_os = "linux")]
mod linux {
    use std::io::{ErrorKind, Read, Write};
    use std::net::{SocketAddr, TcpStream};
    use std::path::PathBuf;
    use std::process::{Child, Command, Stdio};
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    /// HTTP worker threads of the server.
    const WORKERS: &str = "16";
    /// Client connections, each sending `REQUESTS_PER_CONNECTION` pipelined requests.
    const CONNECTIONS: usize = 16_384;
    const REQUESTS_PER_CONNECTION: usize = 2;
    /// Threads that open the connections; each has a partner thread that reads the responses.
    const CLIENT_GROUPS: usize = 128;
    /// Every connection must receive all its responses, or a `503` and the end of the
    /// connection, within this time after its requests were sent.
    const ANSWER_WITHIN: Duration = Duration::from_millis(2_500);
    /// A connection still open this long after the burst started counts as unanswered.
    const GIVE_UP_AFTER: Duration = Duration::from_secs(60);

    struct ChildGuard(Child);

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    struct DirGuard(PathBuf);

    impl Drop for DirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    /// One `Connection: close` request: `(status, body)`, or `None` when no response arrives.
    fn request(addr: &str, method: &str, path: &str, body: &str) -> Option<(u16, String)> {
        let sock: SocketAddr = addr.parse().ok()?;
        let mut stream = TcpStream::connect_timeout(&sock, Duration::from_secs(2)).ok()?;
        stream.set_read_timeout(Some(Duration::from_secs(10))).ok()?;
        stream.set_write_timeout(Some(Duration::from_secs(10))).ok()?;
        let req = format!(
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(req.as_bytes()).ok()?;
        let mut raw = String::new();
        let _ = stream.read_to_string(&mut raw);
        let status = raw.lines().next()?.split_whitespace().nth(1)?.parse().ok()?;
        let body = raw.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
        Some((status, body))
    }

    /// The soft "Max open files" limit of process `pid`.
    fn soft_nofile_of(pid: u32) -> Option<usize> {
        let limits = std::fs::read_to_string(format!("/proc/{pid}/limits")).ok()?;
        limits
            .lines()
            .find(|line| line.starts_with("Max open files"))?
            .split_whitespace()
            .nth(3)?
            .parse()
            .ok()
    }

    /// The span count `n` in a `/api/v1/query` JSON response.
    fn count_in(body: &str) -> Option<u64> {
        if let Ok(json) = trajectdb::codec::json::parse(body)
            && let Some(n) = json
                .get("rows")
                .and_then(|rows| rows.get_index(0))
                .and_then(|row| row.get("n"))
                .and_then(|n| n.as_u64())
        {
            return Some(n);
        }
        let rest = &body[body.find("\"n\":")? + 4..];
        let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
        digits.parse().ok()
    }

    /// One OTLP/JSON span ingest. The trace and span IDs encode `index`, so every request
    /// stores a distinct span.
    fn ingest_request(host: &str, index: usize, last: bool) -> String {
        let body = format!(
            r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{{"traceId":"{:032x}","spanId":"{:016x}","name":"burst","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000000001000000"}}]}}]}}]}}"#,
            index + 1,
            index + 1
        );
        // Without the overload-aware header, a pipelined request waiting in the queue has no
        // deadline; with it, it is refused like a new connection once it has waited too long.
        format!(
            "POST /v1/traces HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nX-TrajectDB-Overload-Aware: 1\r\n{}\r\n{body}",
            body.len(),
            if last { "Connection: close\r\n" } else { "" }
        )
    }

    /// Statuses of the responses in the bytes one connection received, and whether each `503`
    /// carried `Retry-After`. Response bodies are JSON and never contain a status line.
    fn parse_responses(raw: &[u8]) -> Vec<(u16, bool)> {
        let text = String::from_utf8_lossy(raw);
        text.split("HTTP/1.1 ")
            .skip(1)
            .map(|response| {
                let status = response
                    .get(..3)
                    .and_then(|code| code.parse().ok())
                    .unwrap_or(0);
                let head = response.split("\r\n\r\n").next().unwrap_or("");
                let retry_after = head
                    .lines()
                    .any(|line| line.to_ascii_lowercase().starts_with("retry-after:"));
                (status, retry_after)
            })
            .collect()
    }

    /// What one connection received.
    struct Outcome {
        first_request: usize,
        /// `(status, has Retry-After)` of each response, in order.
        responses: Vec<(u16, bool)>,
        /// From sending the requests to the end of the connection; `None` if it never ended.
        elapsed: Option<Duration>,
        error: Option<String>,
    }

    impl Outcome {
        fn failed(first_request: usize, error: String) -> Self {
            Self {
                first_request,
                responses: Vec::new(),
                elapsed: None,
                error: Some(error),
            }
        }

        /// Why this connection breaks the rule, if it does.
        fn problem(&self) -> Option<String> {
            let statuses: Vec<u16> = self.responses.iter().map(|&(s, _)| s).collect();
            // Every request answered, or a `503` that closed the connection before the rest.
            let answered = statuses.len() == REQUESTS_PER_CONNECTION
                || (statuses.last() == Some(&503) && statuses.len() < REQUESTS_PER_CONNECTION);
            let ok = answered
                && statuses.iter().all(|s| matches!(s, 200 | 503))
                && self.responses.iter().all(|&(s, retry_after)| s != 503 || retry_after)
                && self.elapsed.is_some_and(|e| e <= ANSWER_WITHIN);
            (!ok).then(|| {
                format!(
                    "requests {}..{}: statuses {statuses:?}, elapsed {:?}, error {:?}",
                    self.first_request,
                    self.first_request + REQUESTS_PER_CONNECTION,
                    self.elapsed,
                    self.error
                )
            })
        }
    }

    struct Pending {
        stream: TcpStream,
        first_request: usize,
        sent_at: Instant,
        raw: Vec<u8>,
    }

    /// Open `count` connections starting at connection `first` and send their requests from
    /// one thread, while this thread reads every response without blocking, so each connection
    /// is timed when its last byte arrives rather than when this thread gets to it.
    fn run_group(addr: SocketAddr, first: usize, count: usize) -> Vec<Outcome> {
        let (tx, rx) = mpsc::channel::<Result<Pending, Outcome>>();
        let host = addr.to_string();
        let connector = thread::spawn(move || {
            for c in 0..count {
                let first_request = (first + c) * REQUESTS_PER_CONNECTION;
                let mut bytes = String::new();
                for r in 0..REQUESTS_PER_CONNECTION {
                    let last = r + 1 == REQUESTS_PER_CONNECTION;
                    bytes.push_str(&ingest_request(&host, first_request + r, last));
                }
                let sent = TcpStream::connect_timeout(&addr, Duration::from_secs(10)).and_then(
                    |mut stream| {
                        stream.set_nodelay(true)?;
                        stream.write_all(bytes.as_bytes())?;
                        let sent_at = Instant::now();
                        stream.set_nonblocking(true)?;
                        Ok((stream, sent_at))
                    },
                );
                let item = match sent {
                    Ok((stream, sent_at)) => Ok(Pending {
                        stream,
                        first_request,
                        sent_at,
                        raw: Vec::new(),
                    }),
                    Err(e) => Err(Outcome::failed(first_request, format!("connect or send: {e}"))),
                };
                if tx.send(item).is_err() {
                    break;
                }
            }
        });

        let give_up = Instant::now() + GIVE_UP_AFTER;
        let mut pending: Vec<Pending> = Vec::new();
        let mut done = Vec::with_capacity(count);
        let mut connector_done = false;
        let mut buf = [0u8; 8192];
        while !(connector_done && pending.is_empty()) {
            loop {
                match rx.try_recv() {
                    Ok(Ok(p)) => pending.push(p),
                    Ok(Err(outcome)) => done.push(outcome),
                    Err(mpsc::TryRecvError::Empty) => break,
                    Err(mpsc::TryRecvError::Disconnected) => {
                        connector_done = true;
                        break;
                    }
                }
            }
            let mut progressed = false;
            let mut i = 0;
            while i < pending.len() {
                // `None`: still open. `Some(error)`: the connection ended, with an error or not.
                let ended: Option<Option<String>> = loop {
                    match pending[i].stream.read(&mut buf) {
                        Ok(0) => break Some(None),
                        Ok(n) => {
                            pending[i].raw.extend_from_slice(&buf[..n]);
                            progressed = true;
                        }
                        Err(e) if e.kind() == ErrorKind::WouldBlock => break None,
                        Err(e) if e.kind() == ErrorKind::Interrupted => {}
                        Err(e) => break Some(Some(e.to_string())),
                    }
                };
                match ended {
                    None => i += 1,
                    Some(error) => {
                        let p = pending.swap_remove(i);
                        done.push(Outcome {
                            first_request: p.first_request,
                            responses: parse_responses(&p.raw),
                            elapsed: Some(p.sent_at.elapsed()),
                            error,
                        });
                        progressed = true;
                    }
                }
            }
            if Instant::now() > give_up {
                for p in pending.drain(..) {
                    done.push(Outcome {
                        first_request: p.first_request,
                        responses: parse_responses(&p.raw),
                        elapsed: None,
                        error: Some("the connection did not end".into()),
                    });
                }
                break;
            }
            if !progressed {
                thread::sleep(Duration::from_millis(1));
            }
        }
        drop(rx);
        let _ = connector.join();
        done
    }

    #[test]
    #[ignore = "a 32,768-request burst; needs an open-file hard limit of at least 20,000"]
    fn burst_of_32768_requests_on_16_workers_is_answered_within_2_5_s() {
        let needed = CONNECTIONS + 2_000;
        // The clients live in this process, so give it room for them.
        let raised = trajectdb::server::http::raise_open_file_limit();
        if raised < needed {
            eprintln!("skipped: this process may open {raised} files and the test needs {needed}");
            return;
        }
        let dir = DirGuard(std::env::temp_dir().join(format!(
            "trajectdb_http_burst_{}",
            trajectdb::SpanId::new_random().to_hex()
        )));
        std::fs::create_dir_all(&dir.0).unwrap();
        let log_path = dir.0.join("server.log");
        let log = std::fs::File::create(&log_path).unwrap();
        let data = dir.0.join("data");
        let addr = format!("127.0.0.1:{}", free_port());
        let health = format!("127.0.0.1:{}", free_port());
        let child = ChildGuard(
            Command::new(env!("CARGO_BIN_EXE_trajectdb"))
                .args([
                    "serve",
                    "--data",
                    data.to_str().unwrap(),
                    "--bind",
                    &addr,
                    "--health-bind",
                    &health,
                    "--workers",
                    WORKERS,
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::from(log))
                .spawn()
                .expect("spawn the server"),
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        while !matches!(request(&health, "GET", "/readyz", ""), Some((200, _))) {
            assert!(
                Instant::now() < deadline,
                "the server did not become ready: {}",
                std::fs::read_to_string(&log_path).unwrap_or_default()
            );
            thread::sleep(Duration::from_millis(100));
        }
        let server_nofile = soft_nofile_of(child.0.id()).unwrap_or(0);
        if server_nofile < needed {
            eprintln!(
                "skipped: the server may open {server_nofile} files and the test needs {needed}"
            );
            return;
        }

        let sock: SocketAddr = addr.parse().unwrap();
        let per_group = CONNECTIONS / CLIENT_GROUPS;
        let groups: Vec<_> = (0..CLIENT_GROUPS)
            .map(|g| thread::spawn(move || run_group(sock, g * per_group, per_group)))
            .collect();
        let outcomes: Vec<Outcome> = groups
            .into_iter()
            .flat_map(|g| g.join().expect("client group"))
            .collect();
        assert_eq!(outcomes.len(), CONNECTIONS);

        let problems: Vec<String> = outcomes.iter().filter_map(Outcome::problem).collect();
        let count = |status: u16| {
            outcomes
                .iter()
                .flat_map(|o| o.responses.iter())
                .filter(|&&(s, _)| s == status)
                .count()
        };
        let (ok, refused) = (count(200), count(503));
        assert!(
            problems.is_empty(),
            "{} of {CONNECTIONS} connections were not answered as required ({ok} x 200, \
             {refused} x 503); first ones: {:?}",
            problems.len(),
            &problems[..problems.len().min(20)]
        );
        assert!(ok > 0, "no request succeeded ({refused} x 503)");

        // The server ran exactly the requests it answered with `200`: none it refused, and
        // none whose connection a `503` closed before it was read.
        let query = "/api/v1/query?query=SELECT%20count(*)%20AS%20n%20FROM%20spans";
        let deadline = Instant::now() + Duration::from_secs(30);
        let stored = loop {
            let stored = request(&addr, "GET", query, "").and_then(|(status, body)| {
                if status == 200 { count_in(&body) } else { None }
            });
            if stored.is_some_and(|n| n >= ok as u64) || Instant::now() >= deadline {
                break stored;
            }
            thread::sleep(Duration::from_millis(200));
        };
        assert_eq!(
            stored,
            Some(ok as u64),
            "stored spans must equal the {ok} requests answered with 200 ({refused} x 503)"
        );

        let log_text = std::fs::read_to_string(&log_path).unwrap_or_default();
        assert!(
            !log_text.contains("Too many open files") && !log_text.contains("os error 24"),
            "the server ran out of descriptors:\n{log_text}"
        );
    }
}
