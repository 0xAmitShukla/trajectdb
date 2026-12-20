//! Regression tests for SQL INSERT vs ClickHouse Native TCP / HTTP `FORMAT Native` parity on
//! zoned `DateTime64(P, 'tz')` and `DateTime('tz')` columns.
//!
//! Per `docs/reference/data-types.md`:
//! - A zone name in a type declaration is metadata; calendar operations use UTC.
//! - Native TCP wire types for non-UTC zoned columns do not advertise an unapplied zone,
//!   so clients encode/decode UTC ticks identically to SQL INSERT, HTTP, and PGwire.
//! - Native-ingested `DateTime` / `DateTime64` cells remain stored internally as `Int64` UTC
//!   epoch nanoseconds (preserving `ReplacingMergeTree` keys and integer fast paths).
//! - HTTP `JSONEachRow` renders SQL-inserted and Native-inserted rows identically for
//!   `DateTime` and `DateTime64(P)` with `P < 9`.
//! - At apply level 1 (`APPLY_LEVEL_MAX = 1`, the highest level defined in this build),
//!   integer-typed wire columns on ClickHouse Native TCP and HTTP `FORMAT Native` stay raw
//!   integers unchanged across single-node and Multi-Raft. Scaling custom-table epoch-integer
//!   inputs by the target column's declared unit (refusing out-of-range overflow instead of
//!   saturating) is reserved for apply level 2.

use std::collections::HashMap;
use std::fs;
use std::io::{BufReader, BufWriter, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::time::Duration;

use trajectdb::cluster::apply_level::{
    ApplyLevelScope, LEVEL_CLICKHOUSE_NATIVE_DATETIME_UNIT_SCALE,
};
use trajectdb::codec::json::{self, JsonValue};
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::model::ids::SpanId;
use trajectdb::server::clickhouse_tcp::{
    read_ch_string, read_varint, spawn_clickhouse_tcp_server, write_ch_string, write_varint,
};
use trajectdb::server::http::{HttpRequest, spawn_server};
use trajectdb::server::routes::handle_request;

struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(label: &str) -> DirGuard {
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_zoned_dt64_parity_{label}_{}",
        SpanId::new_random().to_hex()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    DirGuard(dir)
}

fn http_post(addr: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect http");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let req = format!(
        "POST / HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    stream.flush().unwrap();
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw);
    let end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("http header terminator");
    let hdr = String::from_utf8_lossy(&raw[..end]);
    let status: u16 = hdr
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body_bytes = &raw[end + 4..];
    let text = if hdr.to_ascii_lowercase().contains("transfer-encoding: chunked") {
        let mut out = Vec::new();
        let mut pos = 0;
        while pos < body_bytes.len() {
            let Some(rn) = body_bytes[pos..].windows(2).position(|w| w == b"\r\n") else {
                break;
            };
            let sz_str = String::from_utf8_lossy(&body_bytes[pos..pos + rn]);
            let sz = usize::from_str_radix(sz_str.trim().split(';').next().unwrap_or("0"), 16)
                .unwrap_or(0);
            pos += rn + 2;
            if sz == 0 {
                break;
            }
            let take = sz.min(body_bytes.len().saturating_sub(pos));
            out.extend_from_slice(&body_bytes[pos..pos + take]);
            pos += take + 2;
        }
        String::from_utf8_lossy(&out).into_owned()
    } else {
        String::from_utf8_lossy(body_bytes).into_owned()
    };
    (status, text)
}

#[derive(Debug, PartialEq)]
enum WireVal {
    I32(i32),
    I64(i64),
    U32(u32),
    U64(u64),
    Str(String),
}

struct ChTcp {
    reader: BufReader<TcpStream>,
    writer: BufWriter<TcpStream>,
    used_rev: u64,
}

impl ChTcp {
    fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).expect("connect ch tcp");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut writer = BufWriter::new(stream);
        let rev = 54405u64;
        write_varint(&mut writer, 0).unwrap();
        write_ch_string(&mut writer, "zoned-dt64-test").unwrap();
        write_varint(&mut writer, 24).unwrap();
        write_varint(&mut writer, 8).unwrap();
        write_varint(&mut writer, rev).unwrap();
        write_ch_string(&mut writer, "default").unwrap();
        write_ch_string(&mut writer, "default").unwrap();
        write_ch_string(&mut writer, "").unwrap();
        writer.flush().unwrap();

        assert_eq!(read_varint(&mut reader).unwrap(), 0, "expected Server::Hello");
        let _ = read_ch_string(&mut reader, 4096).unwrap();
        let _ = read_varint(&mut reader).unwrap();
        let _ = read_varint(&mut reader).unwrap();
        let srev = read_varint(&mut reader).unwrap();
        let used_rev = rev.min(srev);
        if used_rev >= 54058 {
            let _ = read_ch_string(&mut reader, 4096).unwrap();
        }
        if used_rev >= 54372 {
            let _ = read_ch_string(&mut reader, 4096).unwrap();
        }
        if used_rev >= 54401 {
            let _ = read_varint(&mut reader).unwrap();
        }
        Self {
            reader,
            writer,
            used_rev,
        }
    }

    fn send_query(&mut self, sql: &str) {
        write_varint(&mut self.writer, 1).unwrap();
        write_ch_string(&mut self.writer, "q").unwrap();
        self.writer.write_all(&[1u8]).unwrap();
        write_ch_string(&mut self.writer, "tester").unwrap();
        write_ch_string(&mut self.writer, "q").unwrap();
        write_ch_string(&mut self.writer, "127.0.0.1:0").unwrap();
        self.writer.write_all(&[1u8]).unwrap();
        write_ch_string(&mut self.writer, "zoned").unwrap();
        write_ch_string(&mut self.writer, "zoned").unwrap();
        write_ch_string(&mut self.writer, "zoned-dt64-test").unwrap();
        write_varint(&mut self.writer, 24).unwrap();
        write_varint(&mut self.writer, 8).unwrap();
        write_varint(&mut self.writer, self.used_rev).unwrap();
        write_ch_string(&mut self.writer, "").unwrap();
        if self.used_rev >= 54401 {
            write_varint(&mut self.writer, 0).unwrap();
        }
        write_ch_string(&mut self.writer, "").unwrap();
        write_varint(&mut self.writer, 2).unwrap();
        write_varint(&mut self.writer, 0).unwrap();
        write_ch_string(&mut self.writer, sql).unwrap();
        write_varint(&mut self.writer, 2).unwrap();
        write_ch_string(&mut self.writer, "").unwrap();
        write_varint(&mut self.writer, 0).unwrap();
        write_varint(&mut self.writer, 0).unwrap();
        write_varint(&mut self.writer, 0).unwrap();
        self.writer.flush().unwrap();
    }

    fn read_block(&mut self) -> (Vec<(String, String)>, Vec<Vec<WireVal>>) {
        let _tmp = read_ch_string(&mut self.reader, 4096).unwrap();
        loop {
            let f = read_varint(&mut self.reader).unwrap();
            if f == 0 {
                break;
            }
            match f {
                1 => {
                    let mut b = [0u8; 1];
                    self.reader.read_exact(&mut b).unwrap();
                }
                2 => {
                    let mut b = [0u8; 4];
                    self.reader.read_exact(&mut b).unwrap();
                }
                _ => break,
            }
        }
        let ncols = read_varint(&mut self.reader).unwrap() as usize;
        let nrows = read_varint(&mut self.reader).unwrap() as usize;
        let mut cols = Vec::with_capacity(ncols);
        let mut col_vals: Vec<Vec<WireVal>> = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let name = read_ch_string(&mut self.reader, 4096).unwrap();
            let ty = read_ch_string(&mut self.reader, 4096).unwrap();
            let mut vals = Vec::with_capacity(nrows);
            for _ in 0..nrows {
                let v = match ty.as_str() {
                    "Int32" => {
                        let mut b = [0u8; 4];
                        self.reader.read_exact(&mut b).unwrap();
                        WireVal::I32(i32::from_le_bytes(b))
                    }
                    "Int64" | "DateTime64(3)" | "DateTime64(3, 'UTC')" => {
                        let mut b = [0u8; 8];
                        self.reader.read_exact(&mut b).unwrap();
                        WireVal::I64(i64::from_le_bytes(b))
                    }
                    "UInt32" | "DateTime" => {
                        let mut b = [0u8; 4];
                        self.reader.read_exact(&mut b).unwrap();
                        WireVal::U32(u32::from_le_bytes(b))
                    }
                    "UInt64" => {
                        let mut b = [0u8; 8];
                        self.reader.read_exact(&mut b).unwrap();
                        WireVal::U64(u64::from_le_bytes(b))
                    }
                    _ => WireVal::Str(read_ch_string(&mut self.reader, 65536).unwrap()),
                };
                vals.push(v);
            }
            cols.push((name, ty));
            col_vals.push(vals);
        }
        let mut rows = Vec::with_capacity(nrows);
        for r in 0..nrows {
            let mut row = Vec::with_capacity(ncols);
            for c in &col_vals {
                let v = match &c[r] {
                    WireVal::I32(x) => WireVal::I32(*x),
                    WireVal::I64(x) => WireVal::I64(*x),
                    WireVal::U32(x) => WireVal::U32(*x),
                    WireVal::U64(x) => WireVal::U64(*x),
                    WireVal::Str(s) => WireVal::Str(s.clone()),
                };
                row.push(v);
            }
            rows.push(row);
        }
        (cols, rows)
    }

    fn drain_until_eos(&mut self) -> (Vec<(String, String)>, Vec<Vec<WireVal>>) {
        let mut schema = Vec::new();
        let mut all_rows = Vec::new();
        loop {
            match read_varint(&mut self.reader).unwrap() {
                1 => {
                    let (cols, rows) = self.read_block();
                    if schema.is_empty() && !cols.is_empty() {
                        schema = cols;
                    }
                    all_rows.extend(rows);
                }
                2 => {
                    let mut cbuf = [0u8; 4];
                    self.reader.read_exact(&mut cbuf).unwrap();
                    let code = i32::from_le_bytes(cbuf);
                    let _ = read_ch_string(&mut self.reader, 4096).unwrap();
                    let msg = read_ch_string(&mut self.reader, 8192).unwrap();
                    let _ = read_ch_string(&mut self.reader, 16384).unwrap();
                    let mut nested = [0u8; 1];
                    let _ = self.reader.read_exact(&mut nested);
                    panic!("ClickHouse Native TCP exception ({code}): {msg}");
                }
                3 => {
                    let _ = read_varint(&mut self.reader).unwrap();
                    let _ = read_varint(&mut self.reader).unwrap();
                    let _ = read_varint(&mut self.reader).unwrap();
                    if self.used_rev >= 54420 {
                        let _ = read_varint(&mut self.reader).unwrap();
                        let _ = read_varint(&mut self.reader).unwrap();
                    }
                }
                5 => return (schema, all_rows),
                6 => {
                    // Server::ProfileInfo (rows, blocks, bytes, applied_limit, rows_before_limit, calc)
                    let _ = read_varint(&mut self.reader).unwrap();
                    let _ = read_varint(&mut self.reader).unwrap();
                    let _ = read_varint(&mut self.reader).unwrap();
                    let mut b = [0u8; 1];
                    self.reader.read_exact(&mut b).unwrap();
                    let _ = read_varint(&mut self.reader).unwrap();
                    self.reader.read_exact(&mut b).unwrap();
                }
                7 | 14 => {
                    let _ = self.read_block();
                }
                other => panic!("unexpected server packet {other}"),
            }
        }
    }

    fn select(&mut self, sql: &str) -> (Vec<(String, String)>, Vec<Vec<WireVal>>) {
        self.send_query(sql);
        self.drain_until_eos()
    }

    fn insert_native_row(&mut self, id: i32, src: &str, wall_ms: i64, wall_s: u32) {
        self.send_query("INSERT INTO tz_parity (id, src, utc, ny, dt_ny) VALUES");
        // Read server's empty template block advertising column types.
        let pkt = read_varint(&mut self.reader).unwrap();
        assert_eq!(pkt, 1, "expected Server::Data schema block for INSERT");
        let (schema, _) = self.read_block();
        assert_eq!(
            schema,
            vec![
                ("id".into(), "Int32".into()),
                ("src".into(), "String".into()),
                ("utc".into(), "DateTime64(3, 'UTC')".into()),
                ("ny".into(), "DateTime64(3)".into()),
                ("dt_ny".into(), "DateTime".into()),
            ],
            "unexpected INSERT schema block wire types"
        );
        // Send data block (Client::Data = 2) with 1 row matching the server's advertised wire types.
        write_varint(&mut self.writer, 2).unwrap();
        write_ch_string(&mut self.writer, "").unwrap();
        write_varint(&mut self.writer, 0).unwrap();
        write_varint(&mut self.writer, 5).unwrap(); // ncols
        write_varint(&mut self.writer, 1).unwrap(); // nrows
        write_ch_string(&mut self.writer, "id").unwrap();
        write_ch_string(&mut self.writer, "Int32").unwrap();
        self.writer.write_all(&id.to_le_bytes()).unwrap();
        write_ch_string(&mut self.writer, "src").unwrap();
        write_ch_string(&mut self.writer, "String").unwrap();
        write_ch_string(&mut self.writer, src).unwrap();
        write_ch_string(&mut self.writer, "utc").unwrap();
        write_ch_string(&mut self.writer, "DateTime64(3, 'UTC')").unwrap();
        self.writer.write_all(&wall_ms.to_le_bytes()).unwrap();
        write_ch_string(&mut self.writer, "ny").unwrap();
        write_ch_string(&mut self.writer, "DateTime64(3)").unwrap();
        self.writer.write_all(&wall_ms.to_le_bytes()).unwrap();
        write_ch_string(&mut self.writer, "dt_ny").unwrap();
        write_ch_string(&mut self.writer, "DateTime").unwrap();
        self.writer.write_all(&wall_s.to_le_bytes()).unwrap();
        // End-of-stream empty data block.
        write_varint(&mut self.writer, 2).unwrap();
        write_ch_string(&mut self.writer, "").unwrap();
        write_varint(&mut self.writer, 0).unwrap();
        write_varint(&mut self.writer, 0).unwrap();
        write_varint(&mut self.writer, 0).unwrap();
        self.writer.flush().unwrap();
        let _ = self.drain_until_eos();
    }
}

#[test]
fn test_zoned_datetime64_sql_and_native_tcp_insert_parity() {
    let dir = temp_dir("sql_native");
    let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
    let http_srv = spawn_server(db.clone(), "127.0.0.1:0", 2).unwrap();
    let tcp_srv = spawn_clickhouse_tcp_server("127.0.0.1:0", db.clone()).unwrap();

    db.query(
        "CREATE TABLE tz_parity (\
            id Int32, \
            src String, \
            utc DateTime64(3, 'UTC'), \
            ny DateTime64(3, 'America/New_York'), \
            dt_ny DateTime('America/New_York')\
        ) ENGINE = MergeTree() ORDER BY id",
    )
    .unwrap();

    // Row 1: SQL INSERT with naive wall-clock literals (stored/evaluated in UTC).
    db.query(
        "INSERT INTO tz_parity (id, src, utc, ny, dt_ny) VALUES \
         (1, 'sql', '2026-12-18 12:34:56.789', '2026-12-18 12:34:56.789', '2026-12-18 12:34:56')",
    )
    .unwrap();

    let wall_s: u32 = 1_797_597_296;
    let wall_ms: i64 = 1_797_597_296_789;
    let expected_ns: i64 = 1_797_597_296_789_000_000;

    let mut ch = ChTcp::connect(tcp_srv.addr());
    // Row 2: ClickHouse Native TCP INSERT of the exact same naive wall-clock UTC ticks.
    ch.insert_native_row(2, "native", wall_ms, wall_s);

    // 1. Native TCP SELECT returns matching wire types (non-UTC zone stripped per data-types.md)
    //    and identical wall-clock ticks across both rows (no 5-hour shift).
    let (cols, rows) = ch.select("SELECT id, src, utc, ny, dt_ny FROM tz_parity ORDER BY id");
    assert_eq!(
        cols,
        vec![
            ("id".into(), "Int32".into()),
            ("src".into(), "String".into()),
            ("utc".into(), "DateTime64(3, 'UTC')".into()),
            ("ny".into(), "DateTime64(3)".into()),
            ("dt_ny".into(), "DateTime".into()),
        ],
        "unexpected Native TCP column types"
    );
    assert_eq!(
        rows,
        vec![
            vec![
                WireVal::I32(1),
                WireVal::Str("sql".into()),
                WireVal::I64(wall_ms),
                WireVal::I64(wall_ms),
                WireVal::U32(wall_s),
            ],
            vec![
                WireVal::I32(2),
                WireVal::Str("native".into()),
                WireVal::I64(wall_ms),
                WireVal::I64(wall_ms),
                WireVal::U32(wall_s),
            ],
        ]
    );

    // 2. Identical toUnixTimestamp64Nano across SQL and Native rows for both utc and ny.
    let (_, ns_rows) = ch.select(
        "SELECT id, toUnixTimestamp64Nano(utc), toUnixTimestamp64Nano(ny), toUnixTimestamp(dt_ny) \
         FROM tz_parity ORDER BY id",
    );
    assert_eq!(
        ns_rows,
        vec![
            vec![
                WireVal::I32(1),
                WireVal::I64(expected_ns),
                WireVal::I64(expected_ns),
                WireVal::I64(i64::from(wall_s)),
            ],
            vec![
                WireVal::I32(2),
                WireVal::I64(expected_ns),
                WireVal::I64(expected_ns),
                WireVal::I64(i64::from(wall_s)),
            ],
        ]
    );

    // 3. Equality predicate with zoned toDateTime64 returns BOTH rows.
    let (_, eq_rows) = ch.select(
        "SELECT id, src FROM tz_parity \
         WHERE ny = toDateTime64('2026-12-18 12:34:56.789', 3, 'America/New_York') \
         ORDER BY id",
    );
    assert_eq!(
        eq_rows,
        vec![
            vec![WireVal::I32(1), WireVal::Str("sql".into())],
            vec![WireVal::I32(2), WireVal::Str("native".into())],
        ]
    );

    // 4. Declared zone metadata is preserved by toTypeName.
    let (_, tn_rows) =
        ch.select("SELECT toTypeName(utc), toTypeName(ny), toTypeName(dt_ny) FROM tz_parity LIMIT 1");
    assert_eq!(
        tn_rows,
        vec![vec![
            WireVal::Str("DateTime64(3, 'UTC')".into()),
            WireVal::Str("DateTime64(3, 'America/New_York')".into()),
            WireVal::Str("DateTime('America/New_York')".into()),
        ]]
    );

    // 5. Native-inserted rows remain stored internally as Int64 UTC epoch nanoseconds
    //    (preserving ReplacingMergeTree keys and integer fast paths).
    let raw_native = db
        .query("SELECT utc, ny, dt_ny FROM tz_parity WHERE id = 2")
        .unwrap();
    assert_eq!(raw_native.rows.len(), 1);
    assert_eq!(raw_native.rows[0][0], JsonValue::Int(expected_ns));
    assert_eq!(raw_native.rows[0][1], JsonValue::Int(expected_ns));
    assert_eq!(
        raw_native.rows[0][2],
        JsonValue::Int(i64::from(wall_s) * 1_000_000_000)
    );

    // 6. HTTP JSONEachRow renders BOTH rows in the exact same text representation.
    let (st, body) = http_post(
        &http_srv.addr,
        "SELECT id, src, utc, ny, dt_ny FROM tz_parity ORDER BY id FORMAT JSONEachRow",
    );
    assert_eq!(st, 200, "HTTP JSONEachRow failed: {body}");
    let parsed: Vec<JsonValue> = body
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| json::parse(l).expect("valid JSONEachRow line"))
        .collect();
    assert_eq!(parsed.len(), 2, "expected 2 JSONEachRow lines: {body}");
    for row in &parsed {
        assert_eq!(
            row.get("utc").and_then(JsonValue::as_str),
            Some("2026-12-18 12:34:56.789")
        );
        assert_eq!(
            row.get("ny").and_then(JsonValue::as_str),
            Some("2026-12-18 12:34:56.789")
        );
        assert_eq!(
            row.get("dt_ny").and_then(JsonValue::as_str),
            Some("2026-12-18 12:34:56")
        );
    }

    tcp_srv.stop();
    http_srv.stop();
}

#[test]
fn test_http_native_epoch_integer_unit_scaling_and_rmt_dedup() {
    let dir = temp_dir("http_native_epoch");
    let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
    let tcp_srv = spawn_clickhouse_tcp_server("127.0.0.1:0", db.clone()).unwrap();

    db.query(
        "CREATE TABLE epoch_native (\
            id Int32, \
            ts_s DateTime('UTC'), \
            ts_ms DateTime64(3), \
            ts_us DateTime64(6), \
            ts_ns DateTime64(9)\
        ) ENGINE = MergeTree() ORDER BY id",
    )
    .unwrap();

    let s: u32 = 1_797_597_296;
    let ms: i64 = 1_797_597_296_789;
    let us: i64 = 1_797_597_296_789_123;
    let ns: i64 = 1_797_597_296_789_123_456;

    let make_req = |id: i32| {
        let mut blk = Vec::new();
        write_varint(&mut blk, 5).unwrap(); // ncols
        write_varint(&mut blk, 1).unwrap(); // nrows
        write_ch_string(&mut blk, "id").unwrap();
        write_ch_string(&mut blk, "Int32").unwrap();
        blk.extend_from_slice(&id.to_le_bytes());
        write_ch_string(&mut blk, "ts_s").unwrap();
        write_ch_string(&mut blk, "UInt32").unwrap();
        blk.extend_from_slice(&s.to_le_bytes());
        write_ch_string(&mut blk, "ts_ms").unwrap();
        write_ch_string(&mut blk, "Int64").unwrap();
        blk.extend_from_slice(&ms.to_le_bytes());
        write_ch_string(&mut blk, "ts_us").unwrap();
        write_ch_string(&mut blk, "Int64").unwrap();
        blk.extend_from_slice(&us.to_le_bytes());
        write_ch_string(&mut blk, "ts_ns").unwrap();
        write_ch_string(&mut blk, "Int64").unwrap();
        blk.extend_from_slice(&ns.to_le_bytes());
        HttpRequest {
            method: "POST".into(),
            path: "/".into(),
            query: "query=INSERT%20INTO%20epoch_native%20FORMAT%20Native".into(),
            headers: HashMap::new(),
            body: blk,
        }
    };

    // Single-node default (APPLY_LEVEL_MAX = 1): raw integers preserved untouched.
    let resp = handle_request(&db, &make_req(0));
    assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));

    // Apply level 1 (rolling-upgrade compatibility): raw integers preserved untouched.
    {
        let _lvl = ApplyLevelScope::enter(1);
        let resp = handle_request(&db, &make_req(1));
        assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));
    }

    // Apply level 2: epoch integers scaled by each column's declared unit to UTC nanoseconds.
    {
        let _lvl = ApplyLevelScope::enter(LEVEL_CLICKHOUSE_NATIVE_DATETIME_UNIT_SCALE);
        let resp = handle_request(&db, &make_req(2));
        assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));

        // Out-of-range integer timestamp is refused instead of saturating to i64::MAX.
        let mut overflow_blk = Vec::new();
        write_varint(&mut overflow_blk, 2).unwrap();
        write_varint(&mut overflow_blk, 1).unwrap();
        write_ch_string(&mut overflow_blk, "id").unwrap();
        write_ch_string(&mut overflow_blk, "Int32").unwrap();
        overflow_blk.extend_from_slice(&3i32.to_le_bytes());
        write_ch_string(&mut overflow_blk, "ts_ms").unwrap();
        write_ch_string(&mut overflow_blk, "Int64").unwrap();
        overflow_blk.extend_from_slice(&1_797_597_296_789_000_000i64.to_le_bytes());
        let overflow_req = HttpRequest {
            method: "POST".into(),
            path: "/".into(),
            query: "query=INSERT%20INTO%20epoch_native%20FORMAT%20Native".into(),
            headers: HashMap::new(),
            body: overflow_blk,
        };
        let resp = handle_request(&db, &overflow_req);
        assert!(
            resp.status >= 400,
            "expected error on out-of-range scaling, got {}: {}",
            resp.status,
            String::from_utf8_lossy(&resp.body)
        );
    }

    let r0 = db
        .query("SELECT ts_s, ts_ms, ts_us, ts_ns FROM epoch_native WHERE id = 0")
        .unwrap();
    assert_eq!(
        r0.rows,
        vec![vec![
            JsonValue::Int(i64::from(s)),
            JsonValue::Int(ms),
            JsonValue::Int(us),
            JsonValue::Int(ns),
        ]]
    );

    let r1 = db
        .query("SELECT ts_s, ts_ms, ts_us, ts_ns FROM epoch_native WHERE id = 1")
        .unwrap();
    assert_eq!(
        r1.rows,
        vec![vec![
            JsonValue::Int(i64::from(s)),
            JsonValue::Int(ms),
            JsonValue::Int(us),
            JsonValue::Int(ns),
        ]]
    );

    let r2 = db
        .query("SELECT ts_s, ts_ms, ts_us, ts_ns FROM epoch_native WHERE id = 2")
        .unwrap();
    assert_eq!(
        r2.rows,
        vec![vec![
            JsonValue::Int(i64::from(s) * 1_000_000_000),
            JsonValue::Int(ms * 1_000_000),
            JsonValue::Int(us * 1_000),
            JsonValue::Int(ns),
        ]]
    );

    // ReplacingMergeTree(ver) ORDER BY (id, ts): a pre-existing Int(ns) row (v1.12.0 layout)
    // deduplicates cleanly with a subsequent Native TCP insert carrying a higher version.
    db.query(
        "CREATE TABLE rmt_ts (\
            id Int32, \
            ts DateTime64(3, 'UTC'), \
            ver UInt64, \
            src String\
        ) ENGINE = ReplacingMergeTree(ver) ORDER BY (id, ts)",
    )
    .unwrap();
    db.query(&format!(
        "INSERT INTO rmt_ts (id, ts, ver, src) VALUES (1, {}, 1, 'v1120')",
        ms * 1_000_000
    ))
    .unwrap();

    let mut ch = ChTcp::connect(tcp_srv.addr());
    ch.send_query("INSERT INTO rmt_ts (id, ts, ver, src) VALUES");
    let pkt = read_varint(&mut ch.reader).unwrap();
    assert_eq!(pkt, 1, "expected Server::Data schema block for rmt_ts INSERT");
    let _ = ch.read_block();
    write_varint(&mut ch.writer, 2).unwrap();
    write_ch_string(&mut ch.writer, "").unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    write_varint(&mut ch.writer, 4).unwrap();
    write_varint(&mut ch.writer, 1).unwrap();
    write_ch_string(&mut ch.writer, "id").unwrap();
    write_ch_string(&mut ch.writer, "Int32").unwrap();
    ch.writer.write_all(&1i32.to_le_bytes()).unwrap();
    write_ch_string(&mut ch.writer, "ts").unwrap();
    write_ch_string(&mut ch.writer, "DateTime64(3, 'UTC')").unwrap();
    ch.writer.write_all(&ms.to_le_bytes()).unwrap();
    write_ch_string(&mut ch.writer, "ver").unwrap();
    write_ch_string(&mut ch.writer, "UInt64").unwrap();
    ch.writer.write_all(&2u64.to_le_bytes()).unwrap();
    write_ch_string(&mut ch.writer, "src").unwrap();
    write_ch_string(&mut ch.writer, "String").unwrap();
    write_ch_string(&mut ch.writer, "native_v2").unwrap();
    write_varint(&mut ch.writer, 2).unwrap();
    write_ch_string(&mut ch.writer, "").unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    ch.writer.flush().unwrap();
    let _ = ch.drain_until_eos();

    let final_rows = db
        .query("SELECT id, ts, ver, src FROM rmt_ts FINAL ORDER BY id")
        .unwrap();
    assert_eq!(
        final_rows.rows,
        vec![vec![
            JsonValue::Int(1),
            JsonValue::Int(ms * 1_000_000),
            JsonValue::Int(2),
            JsonValue::String("native_v2".into()),
        ]]
    );

    tcp_srv.stop();
}

#[test]
fn test_native_tcp_integer_wire_preserves_raw_values_and_rmt_dedup() {
    let dir = temp_dir("tcp_int_wire_raw");
    let db = TrajectDb::open(DbConfig::new(&dir.0)).unwrap();
    let tcp_srv = spawn_clickhouse_tcp_server("127.0.0.1:0", db.clone()).unwrap();

    // 1. Int64 nanoseconds sent over Native TCP into DateTime64(3) stay unchanged (equals dev;
    //    no silent saturation to i64::MAX and no error at apply level 1).
    db.query(
        "CREATE TABLE tcp_int_ns (id Int32, ts DateTime64(3)) ENGINE = MergeTree() ORDER BY id",
    )
    .unwrap();
    let raw_ns: i64 = 1_797_597_296_789_000_000;
    let mut ch = ChTcp::connect(tcp_srv.addr());
    ch.send_query("INSERT INTO tcp_int_ns (id, ts) VALUES");
    assert_eq!(read_varint(&mut ch.reader).unwrap(), 1);
    let _ = ch.read_block();
    write_varint(&mut ch.writer, 2).unwrap();
    write_ch_string(&mut ch.writer, "").unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    write_varint(&mut ch.writer, 2).unwrap();
    write_varint(&mut ch.writer, 1).unwrap();
    write_ch_string(&mut ch.writer, "id").unwrap();
    write_ch_string(&mut ch.writer, "Int32").unwrap();
    ch.writer.write_all(&1i32.to_le_bytes()).unwrap();
    write_ch_string(&mut ch.writer, "ts").unwrap();
    write_ch_string(&mut ch.writer, "Int64").unwrap();
    ch.writer.write_all(&raw_ns.to_le_bytes()).unwrap();
    write_varint(&mut ch.writer, 2).unwrap();
    write_ch_string(&mut ch.writer, "").unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    ch.writer.flush().unwrap();
    let _ = ch.drain_until_eos();

    let stored = db.query("SELECT ts FROM tcp_int_ns WHERE id = 1").unwrap();
    assert_eq!(stored.rows, vec![vec![JsonValue::Int(raw_ns)]]);

    // 2. ReplacingMergeTree(ver) ORDER BY (id, ts): a v1.12.0-shaped UInt32 epoch-second row
    //    deduplicates cleanly when re-sent as UInt32 over Native TCP at apply level 1.
    db.query(
        "CREATE TABLE rmt_int_s (\
            id Int32, \
            ts DateTime('UTC'), \
            ver UInt64, \
            src String\
        ) ENGINE = ReplacingMergeTree(ver) ORDER BY (id, ts)",
    )
    .unwrap();
    let raw_s: u32 = 1_797_597_296;
    db.query(&format!(
        "INSERT INTO rmt_int_s (id, ts, ver, src) VALUES (1, {raw_s}, 1, 'v1120')"
    ))
    .unwrap();

    ch.send_query("INSERT INTO rmt_int_s (id, ts, ver, src) VALUES");
    assert_eq!(read_varint(&mut ch.reader).unwrap(), 1);
    let _ = ch.read_block();
    write_varint(&mut ch.writer, 2).unwrap();
    write_ch_string(&mut ch.writer, "").unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    write_varint(&mut ch.writer, 4).unwrap();
    write_varint(&mut ch.writer, 1).unwrap();
    write_ch_string(&mut ch.writer, "id").unwrap();
    write_ch_string(&mut ch.writer, "Int32").unwrap();
    ch.writer.write_all(&1i32.to_le_bytes()).unwrap();
    write_ch_string(&mut ch.writer, "ts").unwrap();
    write_ch_string(&mut ch.writer, "UInt32").unwrap();
    ch.writer.write_all(&raw_s.to_le_bytes()).unwrap();
    write_ch_string(&mut ch.writer, "ver").unwrap();
    write_ch_string(&mut ch.writer, "UInt64").unwrap();
    ch.writer.write_all(&2u64.to_le_bytes()).unwrap();
    write_ch_string(&mut ch.writer, "src").unwrap();
    write_ch_string(&mut ch.writer, "String").unwrap();
    write_ch_string(&mut ch.writer, "native_u32").unwrap();
    write_varint(&mut ch.writer, 2).unwrap();
    write_ch_string(&mut ch.writer, "").unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    write_varint(&mut ch.writer, 0).unwrap();
    ch.writer.flush().unwrap();
    let _ = ch.drain_until_eos();

    let final_rows = db
        .query("SELECT id, ts, ver, src FROM rmt_int_s FINAL ORDER BY id")
        .unwrap();
    assert_eq!(
        final_rows.rows,
        vec![vec![
            JsonValue::Int(1),
            JsonValue::Int(i64::from(raw_s)),
            JsonValue::Int(2),
            JsonValue::String("native_u32".into()),
        ]]
    );

    tcp_srv.stop();
}
