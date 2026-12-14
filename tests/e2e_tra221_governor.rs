//! TRA-221: PGwire and Arrow Flight SQL reads must take a permit from the same process-wide
//! query governor as HTTP and ClickHouse TCP, using the lane of the SQL that actually runs.
//!
//! The non-ignored tests below speak the wire protocols directly (no Python), use the default
//! governor caps, hold permits instead of setting env caps, and never wait out the 45 s
//! governor timeout, so they run in CI (`cargo nextest run --all-targets`).
//! Their exact counter deltas rely on the process-wide governor seeing no other traffic: CI's
//! nextest runs each test in its own process, and under plain `cargo test` they take TRA-216's
//! `GOV_TEST_LOCK`, which serializes them only with the other permit-holding governor tests.
//!
//! The ignored test drives real Python clients and waits for the real 45 s timeout:
//! TRAJECTDB_MAX_CONCURRENT_QUERIES=2 TRAJECTDB_MAX_HEAVY_CONCURRENT_QUERIES=1 \
//! TRAJECTDB_TEST_PYTHON=/path/to/python \
//! cargo test --test suite_query e2e_tra221_governor::cancel_timeout_and_release -- --ignored
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};
use trajectdb::codec::protobuf::ProtoWriter;
use trajectdb::engine::{AuthenticatedPrincipal, DbConfig, TrajectDb};
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::Span;
use trajectdb::server::clickhouse_tcp::{ClickHouseTcpHandler, LocalDbClickHouseHandler};
use trajectdb::server::grpc::{FLIGHT_SQL_CMD_STATEMENT_QUERY, GrpcServerConfig, spawn_grpc_server};
use trajectdb::server::http::{HttpRequest, spawn_server};
use trajectdb::server::pgwire::spawn_pgwire_server;
use trajectdb::server::routes::handle_request;
use trajectdb::server::{
    DEFAULT_QUERY_GOVERNOR_WAIT_TIMEOUT, QueryGovernorSnapshot, QueryLane, QueryPermit,
    global_query_governor,
};

const HEAVY: &str = "SELECT count(*) FROM spans WHERE input_text ILIKE '%x%'";
const FAST: &str = "SELECT count(*) FROM spans";

fn seeded_db(tag: &str) -> (PathBuf, TrajectDb) {
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_tra221_{tag}_{}",
        SpanId::new_random().to_hex()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let db = TrajectDb::open(DbConfig::new(&dir)).expect("open db");
    db.ingest_spans(vec![Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        name: "tra221-span".into(),
        start_ns: 1_700_000_000_000_000_000,
        end_ns: 1_700_000_000_001_000_000,
        output_text: "x marks the spot".into(),
        ..Span::default()
    }])
    .expect("ingest span");
    (dir, db)
}

fn admin_principal() -> AuthenticatedPrincipal {
    AuthenticatedPrincipal {
        actor: "test".into(),
        resolved_role: None,
        is_admin: true,
        is_superuser: true,
        can_write: true,
        tenant_scopes: vec!["*".into()],
        unscoped_single_tenant: true,
        auth_method: "anonymous",
        forwarding_credential: None,
    }
}

/// Hold every heavy permit the process-wide governor grants.
fn hold_all_heavy_permits() -> Vec<QueryPermit<'static>> {
    let gov = global_query_governor();
    let mut held = Vec::new();
    while let Some(permit) = gov.try_acquire_lane(QueryLane::Heavy) {
        held.push(permit);
    }
    held
}

fn wait_for(what: &str, cond: impl Fn(&QueryGovernorSnapshot) -> bool) -> QueryGovernorSnapshot {
    let start = Instant::now();
    loop {
        let snap = global_query_governor().snapshot();
        if cond(&snap) {
            return snap;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "timed out waiting for {what}: {snap:?}"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

/// Exactly one permit was granted, on `lane` only, it was returned, and nothing was rejected.
fn assert_one_permit(
    before: &QueryGovernorSnapshot,
    after: &QueryGovernorSnapshot,
    lane: QueryLane,
    what: &str,
) {
    let (lane_delta, other_delta) = match lane {
        QueryLane::Heavy => (
            after.heavy_acquired_total - before.heavy_acquired_total,
            after.fast_acquired_total - before.fast_acquired_total,
        ),
        QueryLane::Fast => (
            after.fast_acquired_total - before.fast_acquired_total,
            after.heavy_acquired_total - before.heavy_acquired_total,
        ),
    };
    assert_eq!(
        (lane_delta, other_delta),
        (1, 0),
        "{what}: exactly one {lane:?} permit and none on the other lane ({before:?} -> {after:?})"
    );
    assert_eq!(
        after.acquired_total - before.acquired_total,
        1,
        "{what}: acquired_total must rise by exactly 1"
    );
    assert_eq!(
        after.rejected_total, before.rejected_total,
        "{what}: nothing may be rejected"
    );
    assert_eq!(
        (after.active, after.waiting),
        (0, 0),
        "{what}: the permit must be returned"
    );
}

// ── Minimal PGwire v3 client (simple query protocol + CancelRequest) ─────────────────────────

fn pg_read_msg(s: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 5];
    s.read_exact(&mut hdr).expect("read pg message header");
    let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
    let mut body = vec![0u8; len.saturating_sub(4)];
    if !body.is_empty() {
        s.read_exact(&mut body).expect("read pg message body");
    }
    (hdr[0], body)
}

/// (SQLSTATE, message) of an ErrorResponse body.
fn pg_error(body: &[u8]) -> (String, String) {
    let mut code = String::new();
    let mut msg = String::new();
    let mut i = 0;
    while i < body.len() && body[i] != 0 {
        let field = body[i];
        i += 1;
        let end = body[i..]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(body.len() - i);
        let val = String::from_utf8_lossy(&body[i..i + end]).to_string();
        if field == b'C' {
            code = val;
        } else if field == b'M' {
            msg = val;
        }
        i += end + 1;
    }
    (code, msg)
}

struct PgSession {
    stream: TcpStream,
    pid: u32,
    secret: u32,
}

impl PgSession {
    fn connect(addr: &str) -> Self {
        let mut stream = TcpStream::connect(addr).expect("connect pgwire");
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let mut startup = Vec::new();
        startup.extend_from_slice(&196_608u32.to_be_bytes());
        startup.extend_from_slice(b"user\0default\0database\0default\0\0");
        stream
            .write_all(&((startup.len() + 4) as u32).to_be_bytes())
            .unwrap();
        stream.write_all(&startup).unwrap();
        stream.flush().unwrap();
        let mut pid = 0u32;
        let mut secret = 0u32;
        loop {
            let (tag, body) = pg_read_msg(&mut stream);
            match tag {
                b'K' if body.len() >= 8 => {
                    pid = u32::from_be_bytes(body[0..4].try_into().unwrap());
                    secret = u32::from_be_bytes(body[4..8].try_into().unwrap());
                }
                b'E' => panic!("PGwire startup failed: {:?}", pg_error(&body)),
                b'Z' => break,
                _ => {}
            }
        }
        assert!(pid != 0 && secret != 0, "PGwire sent no BackendKeyData");
        Self { stream, pid, secret }
    }

    /// Run one simple-protocol query. Ok(number of DataRows) or Err((SQLSTATE, message)).
    fn simple(&mut self, sql: &str) -> Result<usize, (String, String)> {
        let mut msg = sql.as_bytes().to_vec();
        msg.push(0);
        self.stream.write_all(b"Q").unwrap();
        self.stream
            .write_all(&((msg.len() + 4) as u32).to_be_bytes())
            .unwrap();
        self.stream.write_all(&msg).unwrap();
        self.stream.flush().unwrap();
        let mut rows = 0usize;
        let mut err = None;
        loop {
            let (tag, body) = pg_read_msg(&mut self.stream);
            match tag {
                b'D' => rows += 1,
                b'E' => err = Some(pg_error(&body)),
                b'Z' => break,
                _ => {}
            }
        }
        match err {
            Some(e) => Err(e),
            None => Ok(rows),
        }
    }
}

fn pg_cancel(addr: &str, pid: u32, secret: u32) {
    let mut s = TcpStream::connect(addr).expect("connect pgwire for CancelRequest");
    let mut msg = Vec::with_capacity(16);
    msg.extend_from_slice(&16u32.to_be_bytes());
    msg.extend_from_slice(&80_877_102u32.to_be_bytes());
    msg.extend_from_slice(&pid.to_be_bytes());
    msg.extend_from_slice(&secret.to_be_bytes());
    s.write_all(&msg).unwrap();
    s.flush().unwrap();
}

// ── Minimal gRPC-over-HTTP/2 client for one Flight SQL GetFlightInfo call ────────────────────

const H2_PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_SETTINGS: u8 = 0x4;
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;

fn h2_write_frame(s: &mut TcpStream, ftype: u8, flags: u8, stream_id: u32, payload: &[u8]) {
    let len = payload.len();
    let hdr = [
        ((len >> 16) & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        (len & 0xff) as u8,
        ftype,
        flags,
        ((stream_id >> 24) & 0x7f) as u8,
        ((stream_id >> 16) & 0xff) as u8,
        ((stream_id >> 8) & 0xff) as u8,
        (stream_id & 0xff) as u8,
    ];
    s.write_all(&hdr).unwrap();
    if !payload.is_empty() {
        s.write_all(payload).unwrap();
    }
}

/// None on EOF or read timeout.
fn h2_read_frame(s: &mut TcpStream) -> Option<(u8, u8, u32, Vec<u8>)> {
    let mut hdr = [0u8; 9];
    s.read_exact(&mut hdr).ok()?;
    let len = ((hdr[0] as usize) << 16) | ((hdr[1] as usize) << 8) | (hdr[2] as usize);
    let sid = u32::from_be_bytes([hdr[5] & 0x7f, hdr[6], hdr[7], hdr[8]]);
    let mut payload = vec![0u8; len];
    if len > 0 {
        s.read_exact(&mut payload).ok()?;
    }
    Some((hdr[3], hdr[4], sid, payload))
}

fn hpack_encode_int(out: &mut Vec<u8>, prefix_bits: u8, prefix_mask: u8, mut val: usize) {
    let max_prefix = (1usize << prefix_bits) - 1;
    if val < max_prefix {
        out.push(prefix_mask | (val as u8));
    } else {
        out.push(prefix_mask | (max_prefix as u8));
        val -= max_prefix;
        while val >= 128 {
            out.push(((val & 0x7f) as u8) | 0x80);
            val >>= 7;
        }
        out.push(val as u8);
    }
}

fn hpack_encode_literal(out: &mut Vec<u8>, name: &str, value: &str) {
    out.push(0x00);
    hpack_encode_int(out, 7, 0x00, name.len());
    out.extend_from_slice(name.as_bytes());
    hpack_encode_int(out, 7, 0x00, value.len());
    out.extend_from_slice(value.as_bytes());
}

fn hpack_decode_int(data: &[u8], pos: &mut usize, prefix_bits: u8) -> Option<usize> {
    if *pos >= data.len() {
        return None;
    }
    let mask = ((1u16 << prefix_bits) - 1) as u8;
    let mut val = (data[*pos] & mask) as usize;
    *pos += 1;
    if val < mask as usize {
        return Some(val);
    }
    let mut shift = 0u32;
    loop {
        if *pos >= data.len() {
            return None;
        }
        let b = data[*pos];
        *pos += 1;
        val += ((b & 0x7f) as usize) << shift;
        if (b & 0x80) == 0 {
            return Some(val);
        }
        shift += 7;
    }
}

fn hpack_decode_string(data: &[u8], pos: &mut usize) -> Option<String> {
    let len = hpack_decode_int(data, pos, 7)?;
    if *pos + len > data.len() {
        return None;
    }
    let s = String::from_utf8(data[*pos..*pos + len].to_vec()).ok()?;
    *pos += len;
    Some(s)
}

/// Decodes the literal-name header fields this server emits (enough for `grpc-status`).
fn decode_response_headers(data: &[u8], out: &mut HashMap<String, String>) {
    let mut pos = 0usize;
    while pos < data.len() {
        let b = data[pos];
        if (b & 0x80) != 0 {
            if hpack_decode_int(data, &mut pos, 7).is_none() {
                break;
            }
            continue;
        }
        let prefix_bits = if (b & 0x40) != 0 { 6 } else { 4 };
        let Some(idx) = hpack_decode_int(data, &mut pos, prefix_bits) else {
            break;
        };
        let name = if idx == 0 {
            hpack_decode_string(data, &mut pos).unwrap_or_default()
        } else {
            String::new()
        };
        let val = hpack_decode_string(data, &mut pos).unwrap_or_default();
        if !name.is_empty() {
            out.insert(name.to_ascii_lowercase(), val);
        }
    }
}

/// Flight SQL `GetFlightInfo(CommandStatementQuery { query: sql })`. Returns (grpc-status,
/// grpc-message); grpc-status 99 means no status arrived before `read_timeout`.
fn flight_statement_get_info(addr: &str, sql: &str, read_timeout: Duration) -> (u32, String) {
    let mut cmd = ProtoWriter::new();
    cmd.write_string(1, sql);
    let mut any = ProtoWriter::new();
    any.write_string(1, FLIGHT_SQL_CMD_STATEMENT_QUERY);
    any.write_bytes(2, &cmd.into_bytes());
    let mut desc = ProtoWriter::new();
    desc.write_varint(1, 2); // FlightDescriptor.DescriptorType::CMD
    desc.write_bytes(2, &any.into_bytes());
    let desc = desc.into_bytes();
    let mut framed = Vec::with_capacity(5 + desc.len());
    framed.push(0);
    framed.extend_from_slice(&(desc.len() as u32).to_be_bytes());
    framed.extend_from_slice(&desc);

    let mut s = TcpStream::connect(addr).expect("connect grpc");
    s.set_read_timeout(Some(read_timeout)).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    s.write_all(H2_PREFACE).unwrap();
    h2_write_frame(&mut s, FRAME_SETTINGS, 0, 0, &[]);
    let mut hdrs = Vec::new();
    hpack_encode_literal(&mut hdrs, ":method", "POST");
    hpack_encode_literal(&mut hdrs, ":scheme", "http");
    hpack_encode_literal(
        &mut hdrs,
        ":path",
        "/arrow.flight.protocol.FlightService/GetFlightInfo",
    );
    hpack_encode_literal(&mut hdrs, "content-type", "application/grpc");
    h2_write_frame(&mut s, FRAME_HEADERS, FLAG_END_HEADERS, 1, &hdrs);
    h2_write_frame(&mut s, FRAME_DATA, FLAG_END_STREAM, 1, &framed);
    s.flush().unwrap();

    let mut resp_hdrs = HashMap::new();
    while let Some((ftype, flags, sid, payload)) = h2_read_frame(&mut s) {
        if ftype == FRAME_SETTINGS && (flags & FLAG_ACK) == 0 {
            h2_write_frame(&mut s, FRAME_SETTINGS, FLAG_ACK, 0, &[]);
            s.flush().unwrap();
        } else if sid == 1 && ftype == FRAME_HEADERS {
            decode_response_headers(&payload, &mut resp_hdrs);
            if (flags & FLAG_END_STREAM) != 0 {
                break;
            }
        } else if sid == 1 && ftype == FRAME_DATA && (flags & FLAG_END_STREAM) != 0 {
            break;
        }
    }
    let status = resp_hdrs
        .get("grpc-status")
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(99);
    let message = resp_hdrs.get("grpc-message").cloned().unwrap_or_default();
    (status, message)
}

// ── Tests ─────────────────────────────────────────────────────────────────────────────────────

/// Checks 1, 2 (statement) and 5: each external SQL path takes exactly one permit on the lane
/// of the SQL it runs, and PGwire catalog/SHOW shortcuts take none.
#[test]
fn test_tra221_every_wire_path_takes_exactly_one_permit() {
    let _gov_guard = super::e2e_tra216_http_keepalive_governor_fairness::GOV_TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let (dir, db) = seeded_db("permits");
    let pg = spawn_pgwire_server(db.clone(), "127.0.0.1:0").expect("spawn pgwire");
    let grpc = spawn_grpc_server(db.clone(), GrpcServerConfig::new("127.0.0.1:0"))
        .expect("spawn grpc");
    let gov = global_query_governor();
    let mut session = PgSession::connect(&pg.addr);

    let before = gov.snapshot();
    assert_eq!(session.simple("SHOW server_version"), Ok(1));
    let after = gov.snapshot();
    assert_eq!(
        after.acquired_total, before.acquired_total,
        "PGwire SHOW must not take a permit"
    );

    let before = gov.snapshot();
    assert_eq!(session.simple(HEAVY), Ok(1), "PGwire heavy query");
    assert_one_permit(&before, &gov.snapshot(), QueryLane::Heavy, "PGwire simple ILIKE");

    let before = gov.snapshot();
    assert_eq!(session.simple(FAST), Ok(1), "PGwire fast query");
    assert_one_permit(&before, &gov.snapshot(), QueryLane::Fast, "PGwire simple count(*)");

    let before = gov.snapshot();
    let (status, msg) = flight_statement_get_info(&grpc.addr, HEAVY, Duration::from_secs(10));
    assert_eq!(status, 0, "Flight SQL GetFlightInfo failed: {msg}");
    assert_one_permit(&before, &gov.snapshot(), QueryLane::Heavy, "Flight SQL StatementQuery");

    // HTTP and ClickHouse TCP keep exactly one permit each (no double count).
    let before = gov.snapshot();
    let resp = handle_request(
        &db,
        &HttpRequest {
            method: "POST".into(),
            path: "/api/v1/query".into(),
            query: String::new(),
            headers: HashMap::new(),
            body: format!(r#"{{"query":"{HEAVY}"}}"#).into_bytes(),
        },
    );
    assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));
    assert_one_permit(&before, &gov.snapshot(), QueryLane::Heavy, "HTTP /api/v1/query");

    let before = gov.snapshot();
    let ch = LocalDbClickHouseHandler::new(db.clone());
    let res = ch
        .execute_query(HEAVY, &admin_principal())
        .expect("ClickHouse TCP handler query");
    assert_eq!(res.rows.len(), 1);
    assert_one_permit(&before, &gov.snapshot(), QueryLane::Heavy, "ClickHouse TCP handler");

    drop(session);
    pg.stop();
    grpc.stop();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Check 3 without the 45 s timeout: with every heavy permit held, a PGwire heavy query queues
/// on the heavy lane, and a PG CancelRequest ends that queued wait with 57014 without counting
/// a rejection.
#[test]
fn test_tra221_queued_pgwire_query_on_held_heavy_lane_honours_cancel() {
    let _gov_guard = super::e2e_tra216_http_keepalive_governor_fairness::GOV_TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let (dir, db) = seeded_db("held");
    let pg = spawn_pgwire_server(db.clone(), "127.0.0.1:0").expect("spawn pgwire");
    let gov = global_query_governor();

    let held = hold_all_heavy_permits();
    assert_eq!(
        held.len(),
        gov.max_heavy_concurrent(),
        "test must hold every heavy permit"
    );
    let base = gov.snapshot();

    // A queued PGwire query honours CancelRequest and is not charged as a timeout rejection.
    let cancel_session = PgSession::connect(&pg.addr);
    let (pid, secret) = (cancel_session.pid, cancel_session.secret);
    let cancelled = thread::spawn(move || {
        let mut session = cancel_session;
        session.simple(HEAVY)
    });
    wait_for("the PGwire query to queue on the heavy lane", |s| {
        s.heavy_waiting == base.heavy_waiting + 1
    });
    pg_cancel(&pg.addr, pid, secret);
    let res = cancelled.join().unwrap();
    assert_eq!(res.map_err(|(code, _)| code), Err("57014".to_string()));
    let after_cancel = wait_for("the cancelled PGwire query to leave the queue", |s| {
        s.heavy_waiting == base.heavy_waiting
    });
    assert_eq!(after_cancel.heavy_rejected_total, base.heavy_rejected_total);
    assert_eq!(after_cancel.heavy_acquired_total, base.heavy_acquired_total);

    drop(held);
    pg.stop();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "requires Python clients from tests/support/query_governor.py, waits for a real 45s timeout"]
fn cancel_timeout_and_release() {
    let gov = global_query_governor();
    assert_eq!((gov.max_concurrent(), gov.max_heavy_concurrent()), (2, 1));
    let dir = std::env::temp_dir().join(format!("tra221_{}", SpanId::new_random().to_hex()));
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
    let bind = "127.0.0.1:0";
    let pg = spawn_pgwire_server(db.clone(), bind).unwrap();
    let grpc = spawn_grpc_server(db.clone(), GrpcServerConfig::new(bind)).unwrap();
    let http = spawn_server(db.clone(), bind, 2).unwrap();
    let held = gov.try_acquire_lane(QueryLane::Heavy).unwrap();
    let mut checks =
        Command::new(std::env::var("TRAJECTDB_TEST_PYTHON").unwrap_or_else(|_| "python3".into()))
            .arg("tests/support/held_governor.py")
            .args([&pg.addr, &grpc.addr, &http.addr])
            .spawn()
            .unwrap();
    // Allow the first two waiting queries to time out. Once both listeners
    // have queued fresh requests, return the slot and expect both to succeed.
    let deadline = Instant::now() + DEFAULT_QUERY_GOVERNOR_WAIT_TIMEOUT + Duration::from_secs(30);
    let mut released = false;
    while checks.try_wait().unwrap().is_none() && Instant::now() < deadline {
        let snapshot = gov.snapshot();
        assert_eq!(snapshot.heavy_active, 1);
        if snapshot.heavy_rejected_total == 2 && snapshot.heavy_waiting == 2 {
            released = true;
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    drop(held);
    let status = checks.wait().unwrap();
    let snapshot = gov.snapshot();
    eprintln!("{snapshot:?}");
    pg.stop();
    grpc.stop();
    http.stop();
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
    assert!(status.success());
    assert!(released);
    assert_eq!(snapshot.heavy_acquired_total, 3);
    assert_eq!(snapshot.heavy_rejected_total, 2);
    assert_eq!((snapshot.heavy_waiting, snapshot.heavy_active), (0, 0));
}
