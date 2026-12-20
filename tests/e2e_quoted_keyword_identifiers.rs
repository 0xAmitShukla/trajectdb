//! End-to-end tests for backtick-quoted (ClickHouse style) reserved SQL keyword
//! identifiers across CREATE TABLE, INSERT, SELECT, WHERE, GROUP BY, HAVING,
//! ORDER BY, LIMIT BY, UPDATE, and ALTER TABLE, while preserving double-quoted
//! strings as string literals per the v1.12.0 SQL contract.

use std::io::{BufReader, BufWriter, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::server::clickhouse_tcp::{
    read_ch_string, read_varint, spawn_clickhouse_tcp_server, write_ch_string, write_varint,
    SERVER_TCP_PROTOCOL_VERSION,
};
use trajectdb::server::pgwire::spawn_pgwire_server;

static COUNTER: AtomicU64 = AtomicU64::new(1);

struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(prefix: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("trajectdb_quoted_kw_{prefix}_{pid}_{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn backtick_quoted_keyword_columns_round_trip() {
    let g = DirGuard(temp_dir("round_trip"));
    let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();

    // 1. CREATE TABLE with backtick-quoted reserved SQL keywords as column names.
    db.query(
        "CREATE TABLE kw_bt ( \
            `order` Int64, \
            `group` String, \
            `from` Int64, \
            `select` String, \
            `where` Int64, \
            `having` Int64, \
            `limit` Int64, \
            `index` Int64, \
            `primary` String, \
            `null` Int64, \
            `true` Int64, \
            `false` Int64, \
            `case` Int64, \
            `end` Int64, \
            `desc` Int64, \
            `asc` Int64 \
        ) ENGINE = MergeTree ORDER BY (`order`, `group`)",
    )
    .unwrap();

    // 2. INSERT with backtick-quoted column list.
    db.query(
        "INSERT INTO kw_bt \
         (`order`, `group`, `from`, `select`, `where`, `having`, `limit`, `index`, `primary`, `null`, `true`, `false`, `case`, `end`, `desc`, `asc`) \
         VALUES \
         (10, 'alpha', 100, 's1', 1, 2, 3, 4, 'p1', 5, 6, 7, 8, 9, 20, 30), \
         (20, 'alpha', 200, 's2', 11, 12, 13, 14, 'p2', 15, 16, 17, 18, 19, 21, 31), \
         (30, 'beta', 300, 's3', 21, 22, 23, 24, 'p3', 25, 26, 27, 28, 29, 22, 32)",
    )
    .unwrap();

    for phase in ["memtable", "flushed"] {
        if phase == "flushed" {
            db.custom_tables().flush_all().unwrap();
        }

        // 3. SELECT with backtick-quoted keyword columns + ORDER BY + WHERE.
        let r_bt = db
            .query(
                "SELECT `order`, `group`, `from`, `null`, `true`, `false`, `case`, `end`, `order` - 1 AS `where` \
                 FROM kw_bt \
                 WHERE `from` >= 100 AND `null` >= 5 \
                 ORDER BY `order` DESC",
            )
            .unwrap();
        assert_eq!(r_bt.rows.len(), 3, "{phase}: backtick SELECT row count");
        assert_eq!(r_bt.rows[0][0].as_i64(), Some(30), "{phase}: backtick order[0]");
        assert_eq!(r_bt.rows[0][1].as_str(), Some("beta"), "{phase}: backtick group[0]");
        assert_eq!(r_bt.rows[0][2].as_i64(), Some(300), "{phase}: backtick from[0]");
        assert_eq!(r_bt.rows[0][3].as_i64(), Some(25), "{phase}: backtick null col[0]");
        assert_eq!(r_bt.rows[0][4].as_i64(), Some(26), "{phase}: backtick true col[0]");
        assert_eq!(r_bt.rows[0][5].as_i64(), Some(27), "{phase}: backtick false col[0]");
        assert_eq!(r_bt.rows[0][6].as_i64(), Some(28), "{phase}: backtick case col[0]");
        assert_eq!(r_bt.rows[0][7].as_i64(), Some(29), "{phase}: backtick end col[0]");
        assert_eq!(r_bt.rows[0][8].as_i64(), Some(29), "{phase}: backtick expr order - 1");

        // 4. GROUP BY + HAVING + ORDER BY with backtick-quoted keywords.
        let r_grp = db
            .query(
                "SELECT `group`, SUM(`from`) AS total_from, COUNT(`order`) AS cnt \
                 FROM kw_bt \
                 GROUP BY `group` \
                 HAVING SUM(`from`) >= 300 \
                 ORDER BY `group` ASC",
            )
            .unwrap();
        assert_eq!(r_grp.rows.len(), 2, "{phase}: GROUP BY row count");
        assert_eq!(r_grp.rows[0][0].as_str(), Some("alpha"));
        assert_eq!(r_grp.rows[0][1].as_i64(), Some(300));
        assert_eq!(r_grp.rows[0][2].as_i64(), Some(2));
        assert_eq!(r_grp.rows[1][0].as_str(), Some("beta"));
        assert_eq!(r_grp.rows[1][1].as_i64(), Some(300));
        assert_eq!(r_grp.rows[1][2].as_i64(), Some(1));

        // 5. Qualified table references and LIMIT 1 BY `group`.
        let r_qual = db
            .query(
                "SELECT t.`order`, t.`group`, t.`desc` \
                 FROM kw_bt AS t \
                 ORDER BY t.`desc` DESC \
                 LIMIT 1 BY t.`group`",
            )
            .unwrap();
        assert_eq!(r_qual.rows.len(), 2, "{phase}: LIMIT 1 BY group");
        assert_eq!(r_qual.rows[0][0].as_i64(), Some(30));
        assert_eq!(r_qual.rows[1][0].as_i64(), Some(20));

        let r_quoted_alias = db
            .query(
                "SELECT `select`.`order`, `select`.`from` \
                 FROM kw_bt AS `select` \
                 WHERE `select`.`order` = 20",
            )
            .unwrap();
        assert_eq!(r_quoted_alias.rows.len(), 1, "{phase}: quoted table alias");
        assert_eq!(r_quoted_alias.rows[0][0].as_i64(), Some(20));
        assert_eq!(r_quoted_alias.rows[0][1].as_i64(), Some(200));
    }

    // 6. UPDATE SET with backtick-quoted keyword columns.
    db.query("UPDATE kw_bt SET `from` = 150 WHERE `order` = 10")
        .unwrap();
    let r_upd = db
        .query("SELECT `order`, `from` FROM kw_bt ORDER BY `order` ASC")
        .unwrap();
    assert_eq!(r_upd.rows.len(), 3);
    assert_eq!(r_upd.rows[0][1].as_i64(), Some(150));
    assert_eq!(r_upd.rows[1][1].as_i64(), Some(200));
    assert_eq!(r_upd.rows[2][1].as_i64(), Some(300));

    // 7. ALTER TABLE ADD / RENAME / DROP with backtick-quoted keyword columns.
    db.query("ALTER TABLE kw_bt ADD COLUMN `default` Int64 DEFAULT 42")
        .unwrap();
    let r_alt = db
        .query("SELECT `order`, `default` FROM kw_bt WHERE `order` = 10")
        .unwrap();
    assert_eq!(r_alt.rows.len(), 1);
    assert_eq!(r_alt.rows[0][1].as_i64(), Some(42));
    db.query("ALTER TABLE kw_bt RENAME COLUMN `default` TO `values`")
        .unwrap();
    let r_ren = db
        .query("SELECT `order`, `values` FROM kw_bt WHERE `order` = 10")
        .unwrap();
    assert_eq!(r_ren.rows.len(), 1);
    assert_eq!(r_ren.rows[0][1].as_i64(), Some(42));
    db.query("ALTER TABLE kw_bt DROP COLUMN `values`").unwrap();
}

#[test]
fn double_quoted_strings_remain_literals_while_backticks_quote_keywords() {
    let g = DirGuard(temp_dir("dq_literal"));
    let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();

    db.query(
        "CREATE TABLE `select` (`order` Int64, `group` String, status String) \
         ENGINE = MergeTree ORDER BY (`order`, `group`)",
    )
    .unwrap();
    db.query(
        "INSERT INTO `select` (`order`, `group`, status) VALUES (1, 'x', 'ERROR'), (2, 'y', 'OK')",
    )
    .unwrap();

    // Preserves v1.12.0 contract: double-quoted text is a string literal (e.g. stored views/MVs).
    let res = db
        .query(
            "SELECT \"order\" AS lit, `order`, `group` FROM `select` \
             WHERE status = \"ERROR\"",
        )
        .unwrap();
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0][0].as_str(), Some("order"));
    assert_eq!(res.rows[0][1].as_i64(), Some(1));
    assert_eq!(res.rows[0][2].as_str(), Some("x"));

    // Matches the CI-executed docs example contract on system.one.
    let sys = db
        .query("SELECT \"dummy\" AS literal_name, `dummy` AS actual FROM system.one")
        .unwrap();
    assert_eq!(sys.rows.len(), 1);
    assert_eq!(sys.rows[0][0].as_str(), Some("dummy"));
}

// ═══════════════════════════════════════════════════════════════════════════
// PGwire e2e: backtick keyword identifiers + double-quoted string literals
// ═══════════════════════════════════════════════════════════════════════════

fn pg_write_msg(stream: &mut TcpStream, tag: u8, payload: &[u8]) {
    let len = (payload.len() + 4) as u32;
    stream.write_all(&[tag]).unwrap();
    stream.write_all(&len.to_be_bytes()).unwrap();
    stream.write_all(payload).unwrap();
    stream.flush().unwrap();
}

fn pg_read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).expect("read pg msg hdr");
        let tag = hdr[0];
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut payload = vec![0u8; len.saturating_sub(4)];
        if !payload.is_empty() {
            stream.read_exact(&mut payload).expect("read pg payload");
        }
        msgs.push((tag, payload));
        if tag == b'Z' {
            break;
        }
    }
    msgs
}

fn pg_startup(stream: &mut TcpStream) {
    let mut body = Vec::new();
    body.extend_from_slice(&196_608u32.to_be_bytes());
    body.extend_from_slice(b"user\0default\0database\0default\0\0");
    let len = (body.len() + 4) as u32;
    stream.write_all(&len.to_be_bytes()).unwrap();
    stream.write_all(&body).unwrap();
    stream.flush().unwrap();
    let msgs = pg_read_until_ready(stream);
    assert!(
        !msgs.iter().any(|(t, _)| *t == b'E'),
        "PGwire startup failed: {msgs:?}"
    );
}

fn pg_parse_row_description(payload: &[u8]) -> Vec<String> {
    let n_cols = u16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut pos = 2;
    let mut names = Vec::with_capacity(n_cols);
    for _ in 0..n_cols {
        let end = payload[pos..]
            .iter()
            .position(|&b| b == 0)
            .expect("nul-terminated col name");
        names.push(String::from_utf8(payload[pos..pos + end].to_vec()).unwrap());
        pos += end + 1 + 18; // nul + table_oid(4)+col_attr(2)+type_oid(4)+type_len(2)+typmod(4)+fmt(2)
    }
    names
}

fn pg_parse_data_row(payload: &[u8]) -> Vec<Option<String>> {
    let n_cols = u16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut pos = 2;
    let mut cols = Vec::with_capacity(n_cols);
    for _ in 0..n_cols {
        let len = i32::from_be_bytes(payload[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if len < 0 {
            cols.push(None);
        } else {
            let l = len as usize;
            cols.push(Some(
                String::from_utf8(payload[pos..pos + l].to_vec()).unwrap(),
            ));
            pos += l;
        }
    }
    cols
}

fn pg_simple_query(stream: &mut TcpStream, sql: &str) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    let mut payload = sql.as_bytes().to_vec();
    payload.push(0);
    pg_write_msg(stream, b'Q', &payload);
    let msgs = pg_read_until_ready(stream);
    if let Some((_, err)) = msgs.iter().find(|(t, _)| *t == b'E') {
        panic!("PGwire query failed for `{sql}`: {}", String::from_utf8_lossy(err));
    }
    let cols = msgs
        .iter()
        .find(|(t, _)| *t == b'T')
        .map(|(_, p)| pg_parse_row_description(p))
        .unwrap_or_default();
    let rows = msgs
        .iter()
        .filter(|(t, _)| *t == b'D')
        .map(|(_, p)| pg_parse_data_row(p))
        .collect();
    (cols, rows)
}

fn pg_extended_describe_and_exec(
    stream: &mut TcpStream,
    sql: &str,
) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    // Parse (unnamed)
    let mut parse = vec![0u8];
    parse.extend_from_slice(sql.as_bytes());
    parse.push(0);
    parse.extend_from_slice(&0u16.to_be_bytes());
    pg_write_msg(stream, b'P', &parse);
    // Describe Statement (unnamed) -> exercises describe_statement_columns
    pg_write_msg(stream, b'D', b"S\0");
    // Bind (unnamed -> unnamed, 0 params, text result)
    let mut bind = vec![0u8, 0u8];
    bind.extend_from_slice(&0u16.to_be_bytes()); // param fmts
    bind.extend_from_slice(&0u16.to_be_bytes()); // param vals
    bind.extend_from_slice(&0u16.to_be_bytes()); // result fmts
    pg_write_msg(stream, b'B', &bind);
    // Execute unlimited
    let mut exec = vec![0u8];
    exec.extend_from_slice(&0u32.to_be_bytes());
    pg_write_msg(stream, b'E', &exec);
    // Sync
    pg_write_msg(stream, b'S', &[]);

    let msgs = pg_read_until_ready(stream);
    if let Some((_, err)) = msgs.iter().find(|(t, _)| *t == b'E') {
        panic!(
            "PGwire extended query failed for `{sql}`: {}",
            String::from_utf8_lossy(err)
        );
    }
    let cols = msgs
        .iter()
        .find(|(t, _)| *t == b'T')
        .map(|(_, p)| pg_parse_row_description(p))
        .unwrap_or_default();
    let rows = msgs
        .iter()
        .filter(|(t, _)| *t == b'D')
        .map(|(_, p)| pg_parse_data_row(p))
        .collect();
    (cols, rows)
}

#[test]
fn pgwire_backtick_keyword_identifiers_round_trip() {
    let g = DirGuard(temp_dir("pgwire"));
    let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();
    db.query(
        "CREATE TABLE `select` (`order` Int64, `group` String, `from` Int64) \
         ENGINE = MergeTree ORDER BY (`order`, `group`)",
    )
    .unwrap();
    db.query(
        "INSERT INTO `select` (`order`, `group`, `from`) VALUES \
         (10, 'alpha', 100), (20, 'beta', 200)",
    )
    .unwrap();

    let pg = spawn_pgwire_server(db, "127.0.0.1:0").expect("spawn pgwire");
    let mut stream = TcpStream::connect(&pg.addr).expect("connect pgwire");
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    pg_startup(&mut stream);

    // Simple Query: backtick keyword columns, table name, explicit & implicit aliases, WHERE.
    let (cols, rows) = pg_simple_query(
        &mut stream,
        "SELECT `from`, `order`, `group` AS `where`, 1 `limit` \
         FROM `select` \
         WHERE `group` = 'alpha'",
    );
    assert_eq!(cols, vec!["from", "order", "where", "limit"]);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some("100"));
    assert_eq!(rows[0][1].as_deref(), Some("10"));
    assert_eq!(rows[0][2].as_deref(), Some("alpha"));
    assert_eq!(rows[0][3].as_deref(), Some("1"));

    // Simple Query: double-quoted text remains a string literal on PGwire.
    let (lit_cols, lit_rows) = pg_simple_query(
        &mut stream,
        "SELECT \"order\" AS lit, `order` FROM `select` WHERE `group` = \"beta\"",
    );
    assert_eq!(lit_cols, vec!["lit", "order"]);
    assert_eq!(lit_rows.len(), 1);
    assert_eq!(lit_rows[0][0].as_deref(), Some("order"));
    assert_eq!(lit_rows[0][1].as_deref(), Some("20"));

    // Extended Query: exercises Parse + Describe (describe_statement_columns) + qualified wildcard.
    let (ext_cols, ext_rows) = pg_extended_describe_and_exec(
        &mut stream,
        "SELECT `select`.* FROM `select` ORDER BY `order` DESC",
    );
    assert_eq!(ext_cols, vec!["order", "group", "from"]);
    assert_eq!(ext_rows.len(), 2);
    assert_eq!(ext_rows[0][0].as_deref(), Some("20"));
    assert_eq!(ext_rows[1][0].as_deref(), Some("10"));

    let (alias_cols, alias_rows) = pg_extended_describe_and_exec(
        &mut stream,
        "SELECT `order`, `from` AS `having` FROM `select` WHERE `group` = 'alpha'",
    );
    assert_eq!(alias_cols, vec!["order", "having"]);
    assert_eq!(alias_rows.len(), 1);
    assert_eq!(alias_rows[0][0].as_deref(), Some("10"));
    assert_eq!(alias_rows[0][1].as_deref(), Some("100"));
}

// ═══════════════════════════════════════════════════════════════════════════
// ClickHouse Native TCP e2e: streaming INSERT + SELECT with keyword columns
// ═══════════════════════════════════════════════════════════════════════════

fn ch_skip_exception<R: Read>(r: &mut R) -> String {
    let mut cbuf = [0u8; 4];
    r.read_exact(&mut cbuf).unwrap();
    let code = i32::from_le_bytes(cbuf);
    let name = read_ch_string(r, 64 * 1024).unwrap();
    let message = read_ch_string(r, 64 * 1024).unwrap();
    let _stack = read_ch_string(r, 64 * 1024).unwrap();
    let mut nested = [0u8; 1];
    r.read_exact(&mut nested).unwrap();
    if nested[0] != 0 {
        let _ = ch_skip_exception(r);
    }
    format!("Code {code} ({name}): {message}")
}

fn ch_skip_progress<R: Read>(r: &mut R, rev: u64) {
    let _ = read_varint(r).unwrap();
    let _ = read_varint(r).unwrap();
    if rev >= 51554 {
        let _ = read_varint(r).unwrap();
    }
    if rev >= 54420 {
        let _ = read_varint(r).unwrap();
        let _ = read_varint(r).unwrap();
    }
    if rev >= 54460 {
        let _ = read_varint(r).unwrap();
    }
}

fn ch_skip_profile_info<R: Read>(r: &mut R) {
    let _ = read_varint(r).unwrap();
    let _ = read_varint(r).unwrap();
    let _ = read_varint(r).unwrap();
    let mut b = [0u8; 1];
    r.read_exact(&mut b).unwrap();
    let _ = read_varint(r).unwrap();
    r.read_exact(&mut b).unwrap();
}

fn ch_write_block_header(buf: &mut Vec<u8>, rev: u64, n_cols: usize, n_rows: usize) {
    if rev >= 51903 {
        write_varint(buf, 1).unwrap();
        buf.push(0);
        write_varint(buf, 2).unwrap();
        buf.extend_from_slice(&(-1i32).to_le_bytes());
        write_varint(buf, 0).unwrap();
    }
    write_varint(buf, n_cols as u64).unwrap();
    write_varint(buf, n_rows as u64).unwrap();
}

fn ch_write_col_meta(buf: &mut Vec<u8>, rev: u64, name: &str, ty: &str) {
    write_ch_string(buf, name).unwrap();
    write_ch_string(buf, ty).unwrap();
    if rev >= 54454 {
        buf.push(0);
    }
}

fn ch_read_block<R: Read>(r: &mut R, rev: u64) -> (Vec<(String, String)>, Vec<Vec<String>>) {
    if rev >= 50264 {
        let _tbl = read_ch_string(r, 4096).unwrap();
    }
    if rev >= 51903 {
        loop {
            match read_varint(r).unwrap() {
                0 => break,
                1 => {
                    let mut b = [0u8; 1];
                    r.read_exact(&mut b).unwrap();
                }
                2 => {
                    let mut b = [0u8; 4];
                    r.read_exact(&mut b).unwrap();
                }
                other => panic!("unknown block info field {other}"),
            }
        }
    }
    let n_cols = read_varint(r).unwrap() as usize;
    let n_rows = read_varint(r).unwrap() as usize;
    let mut cols = Vec::with_capacity(n_cols);
    let mut col_data = Vec::with_capacity(n_cols);
    for _ in 0..n_cols {
        let name = read_ch_string(r, 4096).unwrap();
        let ty = read_ch_string(r, 4096).unwrap();
        if rev >= 54454 {
            let mut cs = [0u8; 1];
            r.read_exact(&mut cs).unwrap();
            assert_eq!(cs[0], 0);
        }
        let mut vals = Vec::with_capacity(n_rows);
        if n_rows > 0 {
            let is_nullable = ty.starts_with("Nullable(") && ty.ends_with(')');
            let nulls = if is_nullable {
                let mut nb = vec![0u8; n_rows];
                r.read_exact(&mut nb).unwrap();
                Some(nb)
            } else {
                None
            };
            let base = if is_nullable {
                &ty["Nullable(".len()..ty.len() - 1]
            } else {
                ty.as_str()
            };
            match base {
                "Int64" => {
                    for i in 0..n_rows {
                        let mut b = [0u8; 8];
                        r.read_exact(&mut b).unwrap();
                        let is_null = nulls.as_ref().is_some_and(|n| n[i] != 0);
                        vals.push(if is_null {
                            "NULL".into()
                        } else {
                            i64::from_le_bytes(b).to_string()
                        });
                    }
                }
                "String" => {
                    for i in 0..n_rows {
                        let s = read_ch_string(r, 64 * 1024).unwrap();
                        let is_null = nulls.as_ref().is_some_and(|n| n[i] != 0);
                        vals.push(if is_null { "NULL".into() } else { s });
                    }
                }
                other => panic!("unexpected ClickHouse column type in test: {other}"),
            }
        }
        cols.push((name, ty));
        col_data.push(vals);
    }
    let mut rows = Vec::with_capacity(n_rows);
    for r_idx in 0..n_rows {
        let mut row = Vec::with_capacity(n_cols);
        for c in &col_data {
            row.push(c[r_idx].clone());
        }
        rows.push(row);
    }
    (cols, rows)
}

fn ch_send_query(w: &mut BufWriter<TcpStream>, rev: u64, sql: &str) {
    write_varint(w, 1).unwrap(); // Client::Query
    write_ch_string(w, "kw-test").unwrap();
    w.write_all(&[1u8]).unwrap(); // INITIAL_QUERY
    write_ch_string(w, "default").unwrap();
    write_ch_string(w, "kw-test").unwrap();
    write_ch_string(w, "127.0.0.1:0").unwrap();
    if rev >= 54449 {
        w.write_all(&1_700_000_000_000_000u64.to_le_bytes()).unwrap();
    }
    w.write_all(&[1u8]).unwrap(); // TCP interface
    write_ch_string(w, "tester").unwrap();
    write_ch_string(w, "localhost").unwrap();
    write_ch_string(w, "rust-test").unwrap();
    write_varint(w, 24).unwrap();
    write_varint(w, 8).unwrap();
    write_varint(w, rev).unwrap();
    if rev >= 54060 {
        write_ch_string(w, "quota-1").unwrap();
    }
    if rev >= 54448 {
        write_varint(w, 0).unwrap();
    }
    if rev >= 54401 {
        write_varint(w, 0).unwrap();
    }
    if rev >= 54442 {
        w.write_all(&[0u8]).unwrap();
    }
    if rev >= 54453 {
        write_varint(w, 0).unwrap();
        write_varint(w, 0).unwrap();
        write_varint(w, 0).unwrap();
    }
    write_ch_string(w, "").unwrap(); // settings end
    if rev >= 54441 {
        write_ch_string(w, "").unwrap(); // interserver secret
    }
    write_varint(w, 2).unwrap(); // COMPLETE stage
    write_varint(w, 0).unwrap(); // uncompressed
    write_ch_string(w, sql).unwrap();
    if rev >= 54459 {
        write_ch_string(w, "").unwrap(); // params end
    }
    // Empty external tables Data block
    ch_send_data_block(w, rev, &[]);
    w.flush().unwrap();
}

fn ch_send_data_block(w: &mut BufWriter<TcpStream>, rev: u64, body: &[u8]) {
    write_varint(w, 2).unwrap(); // Client::Data
    if rev >= 50264 {
        write_ch_string(w, "").unwrap();
    }
    if body.is_empty() {
        let mut empty = Vec::new();
        ch_write_block_header(&mut empty, rev, 0, 0);
        w.write_all(&empty).unwrap();
    } else {
        w.write_all(body).unwrap();
    }
    w.flush().unwrap();
}

#[test]
fn clickhouse_native_tcp_backtick_keyword_identifiers_round_trip() {
    let g = DirGuard(temp_dir("ch_tcp"));
    let db = TrajectDb::open(DbConfig::new(&g.0)).unwrap();
    db.query(
        "CREATE TABLE kw_tcp (`order` Int64, `group` String, `from` Int64) \
         ENGINE = MergeTree ORDER BY (`order`, `group`)",
    )
    .unwrap();

    let srv = spawn_clickhouse_tcp_server("127.0.0.1:0", db).expect("spawn ch tcp");
    let stream = TcpStream::connect(srv.addr).expect("connect ch tcp");
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    stream.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut r = BufReader::new(stream.try_clone().unwrap());
    let mut w = BufWriter::new(stream);

    // Client::Hello (0)
    let client_rev = SERVER_TCP_PROTOCOL_VERSION;
    write_varint(&mut w, 0).unwrap();
    write_ch_string(&mut w, "trajectdb-kw-test").unwrap();
    write_varint(&mut w, 24).unwrap();
    write_varint(&mut w, 8).unwrap();
    write_varint(&mut w, client_rev).unwrap();
    write_ch_string(&mut w, "default").unwrap();
    write_ch_string(&mut w, "default").unwrap();
    write_ch_string(&mut w, "").unwrap();
    w.flush().unwrap();

    let pkt = read_varint(&mut r).unwrap();
    assert_eq!(pkt, 0, "expected Server::Hello (0)");
    let _server_name = read_ch_string(&mut r, 4096).unwrap();
    let _major = read_varint(&mut r).unwrap();
    let _minor = read_varint(&mut r).unwrap();
    let server_rev = read_varint(&mut r).unwrap();
    let rev = client_rev.min(server_rev);
    if rev >= 54058 {
        let _tz = read_ch_string(&mut r, 4096).unwrap();
    }
    if rev >= 54372 {
        let _disp = read_ch_string(&mut r, 4096).unwrap();
    }
    if rev >= 54401 {
        let _patch = read_varint(&mut r).unwrap();
    }
    if rev >= 54458 {
        write_ch_string(&mut w, "test-quota").unwrap();
        w.flush().unwrap();
    }

    // Streaming INSERT with keyword column names exercises backtick quoting in clickhouse_tcp.rs.
    ch_send_query(
        &mut w,
        rev,
        "INSERT INTO kw_tcp (`order`, `group`, `from`) VALUES",
    );
    let sample_pkt = read_varint(&mut r).unwrap();
    if sample_pkt == 2 {
        panic!("Native TCP INSERT sample failed: {}", ch_skip_exception(&mut r));
    }
    assert_eq!(sample_pkt, 1, "expected sample Data block");
    let (sample_cols, sample_rows) = ch_read_block(&mut r, rev);
    assert!(sample_rows.is_empty());
    let sample_names: Vec<&str> = sample_cols.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(sample_names, vec!["order", "group", "from"]);

    let mut ins_block = Vec::new();
    ch_write_block_header(&mut ins_block, rev, 3, 2);
    ch_write_col_meta(&mut ins_block, rev, "order", "Int64");
    ins_block.extend_from_slice(&10i64.to_le_bytes());
    ins_block.extend_from_slice(&20i64.to_le_bytes());
    ch_write_col_meta(&mut ins_block, rev, "group", "String");
    write_ch_string(&mut ins_block, "alpha").unwrap();
    write_ch_string(&mut ins_block, "beta").unwrap();
    ch_write_col_meta(&mut ins_block, rev, "from", "Int64");
    ins_block.extend_from_slice(&100i64.to_le_bytes());
    ins_block.extend_from_slice(&200i64.to_le_bytes());
    ch_send_data_block(&mut w, rev, &ins_block);
    if rev >= 54456 {
        assert_eq!(read_varint(&mut r).unwrap(), 14);
        let _ = ch_read_block(&mut r, rev);
    }
    ch_send_data_block(&mut w, rev, &[]);
    if rev >= 54456 {
        assert_eq!(read_varint(&mut r).unwrap(), 14);
        let _ = ch_read_block(&mut r, rev);
    }
    loop {
        match read_varint(&mut r).unwrap() {
            2 => panic!("Native TCP INSERT failed: {}", ch_skip_exception(&mut r)),
            3 => ch_skip_progress(&mut r, rev),
            5 => break,
            14 => {
                let _ = ch_read_block(&mut r, rev);
            }
            other => panic!("unexpected packet {other} ending INSERT"),
        }
    }

    // SELECT backtick-quoted keyword columns + double-quoted string literal over Native TCP.
    ch_send_query(
        &mut w,
        rev,
        "SELECT \"order\" AS lit, `order`, `group`, `from` FROM kw_tcp WHERE `from` >= 100 ORDER BY `order` DESC",
    );
    let mut col_names = Vec::new();
    let mut all_rows = Vec::new();
    loop {
        match read_varint(&mut r).unwrap() {
            1 => {
                let (cols, rows) = ch_read_block(&mut r, rev);
                if col_names.is_empty() && !cols.is_empty() {
                    col_names = cols.into_iter().map(|(n, _)| n).collect();
                }
                all_rows.extend(rows);
            }
            2 => panic!("Native TCP SELECT failed: {}", ch_skip_exception(&mut r)),
            3 => ch_skip_progress(&mut r, rev),
            5 => break,
            6 => ch_skip_profile_info(&mut r),
            14 => {
                let _ = ch_read_block(&mut r, rev);
            }
            other => panic!("unexpected packet {other} in SELECT"),
        }
    }
    assert_eq!(col_names, vec!["lit", "order", "group", "from"]);
    assert_eq!(all_rows.len(), 2);
    assert_eq!(all_rows[0], vec!["order", "20", "beta", "200"]);
    assert_eq!(all_rows[1], vec!["order", "10", "alpha", "100"]);
}
