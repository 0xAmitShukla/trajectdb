//! Standalone regression & property test for TRA-182 (public APIs that predate the fix):
//! `extract(s, pattern)` and `extractAll(s, pattern)` MUST compute capture spans with real
//! leftmost-greedy (and lazy `*?`/`+?`/`??`) RE2/ClickHouse semantics instead of picking
//! the shortest prefix before the capture group!

use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};

fn make_temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tdb_tra182_{tag}_{}_{}",
        std::process::id(),
        trajectdb::model::ids::now_unix_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn test_tra182_extract_and_extract_all_repros_lazy_and_controls() {
    let dir = make_temp_dir("repros");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    // Repro 1: optional non-capturing prefix `(?:www\.)?` MUST be greedy!
    let r1 = db
        .query("SELECT extract('https://www.example.com/x', '^https?://(?:www\\.)?([^/]+)/')")
        .unwrap();
    assert_eq!(
        r1.rows,
        vec![vec![JsonValue::String("example.com".into())]],
        "TRA-182 Repro 1: optional (?:www.)? must be greedy and yield 'example.com'"
    );

    // Repro 2: repeated greedy first capture group `(a*)` before `(a)-` MUST take 'aa'!
    let r2 = db.query("SELECT extract('aaa-b', '^(a*)(a)-')").unwrap();
    assert_eq!(
        r2.rows,
        vec![vec![JsonValue::String("aa".into())]],
        "TRA-182 Repro 2: greedy ^(a*)(a)- on 'aaa-b' must capture 'aa'"
    );

    // Repro 3: extractAll with repeated capture `(k+)=` MUST return ['k', 'kk']!
    let r3 = db.query("SELECT extractAll('k=1;kk=22', '(k+)=')").unwrap();
    assert_eq!(
        r3.rows,
        vec![vec![JsonValue::Array(vec![
            JsonValue::String("k".into()),
            JsonValue::String("kk".into()),
        ])]],
        "TRA-182 Repro 3: extractAll('k=1;kk=22', '(k+)=') must return ['k', 'kk']"
    );

    // Lazy quantifier checks (must NOT be broken by simply reversing prefix loop!)
    let r_lazy1 = db.query("SELECT extract('a-b-c', '^(.*?)-(.*)$')").unwrap();
    assert_eq!(
        r_lazy1.rows,
        vec![vec![JsonValue::String("a".into())]],
        "lazy ^(.*?)-(.*)$ must capture 'a', not 'a-b'"
    );
    let r_lazy2 = db.query("SELECT extract('a-b-c', '^.*?-(.*)$')").unwrap();
    assert_eq!(
        r_lazy2.rows,
        vec![vec![JsonValue::String("b-c".into())]],
        "lazy prefix ^.*?-(.*)$ must capture 'b-c', not 'c'"
    );
    let r_lazy_opt = db
        .query("SELECT extract('www.example.com/x', '^(?:www\\.)??([^/]+)/')")
        .unwrap();
    assert_eq!(
        r_lazy_opt.rows,
        vec![vec![JsonValue::String("www.example.com".into())]],
        "lazy optional (?:www.)?? must prefer empty prefix and capture 'www.example.com'"
    );

    // Alternation leftmost priority & non-participating capture group
    let r_alt = db.query("SELECT extract('ab', '(?:a|ab)(b?)')").unwrap();
    assert_eq!(
        r_alt.rows,
        vec![vec![JsonValue::String("b".into())]],
        "leftmost alternation branch (?:a|ab) tries 'a' first, leaving 'b' for capture"
    );
    let r_alt2 = db.query("SELECT extract('ab', '(?:ab|a)(b?)')").unwrap();
    assert_eq!(
        r_alt2.rows,
        vec![vec![JsonValue::String("".into())]],
        "leftmost alternation branch (?:ab|a) takes 'ab' first, leaving '' for capture"
    );

    // Positive controls: ClickBench Q28 REGEXP_REPLACE and row-path REGEXP_REPLACE unchanged!
    let r_rep = db
        .query("SELECT REGEXP_REPLACE('https://www.google.com/search?q=1', '^https?://(?:www\\.)?([^/]+)/.*$', '\\1')")
        .unwrap();
    assert_eq!(r_rep.rows, vec![vec![JsonValue::String("google.com".into())]]);

    db.query("CREATE TABLE q28_hits (Referer String, id Int64) ENGINE = MergeTree() ORDER BY id")
        .unwrap();
    db.query(
        "INSERT INTO q28_hits (Referer, id) VALUES \
         ('https://www.google.com/a', 1), \
         ('http://google.com/b', 2), \
         ('https://docs.trajectdb.dev/sql', 3)",
    )
    .unwrap();
    let q28 = db
        .query(
            "SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, \
                    COUNT(*) AS c \
             FROM q28_hits GROUP BY k ORDER BY c DESC, k ASC",
        )
        .unwrap();
    assert_eq!(
        q28.rows,
        vec![
            vec![JsonValue::String("google.com".into()), JsonValue::Int(2)],
            vec![JsonValue::String("docs.trajectdb.dev".into()), JsonValue::Int(1)],
        ]
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// Independent reference leftmost-greedy/lazy capture oracle for the randomized property test
/// over optional, repeated, alternated, and lazy prefixes (without adding any external crate).
fn ref_extract_all_for_pattern(pat_id: usize, hay: &str) -> Vec<String> {
    let b = hay.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    match pat_id {
        0 => {
            // `^(?:www\.)?([a-z]+)/` (greedy optional prefix)
            let start = if let Some(rest) = hay.strip_prefix("www.") {
                // try consuming www. first (greedy); fall back to not consuming if needed
                if let Some(sl) = rest.find('/')
                    && sl > 0
                    && rest.as_bytes()[..sl].iter().all(|c| c.is_ascii_lowercase())
                {
                    return vec![rest[..sl].to_string()];
                }
                0
            } else {
                0
            };
            let rest = &hay[start..];
            if let Some(sl) = rest.find('/')
                && sl > 0
                && rest.as_bytes()[..sl].iter().all(|c| c.is_ascii_lowercase())
            {
                out.push(rest[..sl].to_string());
            }
        }
        1 => {
            // `^(a*)(a)-` (greedy repeated capture before mandatory 'a-')
            if let Some(dash) = hay.find('-') {
                let pre = &hay[..dash];
                if !pre.is_empty() && pre.bytes().all(|c| c == b'a') {
                    out.push(pre[..pre.len() - 1].to_string());
                }
            }
        }
        2 => {
            // `(a+)b` (extractAll greedy repeated capture)
            while i < b.len() {
                if b[i] == b'a' {
                    let s = i;
                    while i < b.len() && b[i] == b'a' {
                        i += 1;
                    }
                    if i < b.len() && b[i] == b'b' {
                        out.push(hay[s..i].to_string());
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
        }
        3 => {
            // `^(?:ab|a)([ab]+)$` (leftmost alternation before capture)
            if hay.starts_with("ab") && hay.len() > 2 && hay[2..].bytes().all(|c| c == b'a' || c == b'b') {
                out.push(hay[2..].to_string());
            } else if hay.starts_with('a') && hay.len() > 1 && hay[1..].bytes().all(|c| c == b'a' || c == b'b') {
                out.push(hay[1..].to_string());
            }
        }
        _ => {
            // `^([ab]*?)b([ab]*)$` (lazy repeated capture before first 'b')
            if let Some(pos) = hay.find('b')
                && hay.bytes().all(|c| c == b'a' || c == b'b')
            {
                out.push(hay[..pos].to_string());
            }
        }
    }
    out
}

#[test]
fn test_tra182_property_random_strings_against_reference_oracle() {
    let dir = make_temp_dir("prop");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
    let patterns = [
        r"^(?:www\.)?([a-z]+)/",
        r"^(a*)(a)-",
        r"(a+)b",
        r"^(?:ab|a)([ab]+)$",
        r"^([ab]*?)b([ab]*)$",
    ];

    // Deterministic xorshift64 PRNG over 200 random test strings across all 5 pattern families.
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut next_u64 = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    for (pid, pat) in patterns.iter().enumerate() {
        for _ in 0..40 {
            let s = match pid {
                0 => {
                    let prefix = if next_u64() % 2 == 0 { "www." } else { "" };
                    let len = (next_u64() % 6) as usize;
                    let mut body = String::new();
                    for _ in 0..len {
                        let ch = (b'a' + (next_u64() % 4) as u8) as char;
                        body.push(ch);
                    }
                    let tail = if next_u64() % 3 == 0 { "" } else { "/end" };
                    format!("{prefix}{body}{tail}")
                }
                1 => {
                    let n = (next_u64() % 8) as usize;
                    let dash = if next_u64() % 4 == 0 { "x" } else { "-z" };
                    format!("{}{dash}", "a".repeat(n))
                }
                _ => {
                    let len = 1 + (next_u64() % 10) as usize;
                    let alphabet: &[u8] = if pid == 2 { b"abx" } else { b"ab" };
                    let mut out = String::with_capacity(len);
                    for _ in 0..len {
                        out.push(alphabet[(next_u64() as usize) % alphabet.len()] as char);
                    }
                    out
                }
            };
            let expected = ref_extract_all_for_pattern(pid, &s);
            let q_all = format!("SELECT extractAll('{s}', '{pat}')");
            let got_all = db.query(&q_all).unwrap();
            let JsonValue::Array(ref arr) = got_all.rows[0][0] else {
                panic!("expected Array for {q_all}");
            };
            let got_vec: Vec<String> = arr
                .iter()
                .map(|v| v.as_str().unwrap().to_string())
                .collect();
            assert_eq!(
                got_vec, expected,
                "TRA-182 property mismatch on extractAll('{s}', '{pat}')"
            );

            let q_one = format!("SELECT extract('{s}', '{pat}')");
            let got_one = db.query(&q_one).unwrap();
            let exp_one = expected.first().cloned().unwrap_or_default();
            assert_eq!(
                got_one.rows[0][0],
                JsonValue::String(exp_one),
                "TRA-182 property mismatch on extract('{s}', '{pat}')"
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}


#[test]
fn test_tra182_columnar_regexp_replace_end_anchor_stall_and_compile_budget() {
    let dir = make_temp_dir("columnar_anchor_budget");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    // 1. Non-fast-path scalar REGEXP_REPLACE (misses Q28 exact-string fast path!)
    let rr = db
        .query("SELECT REGEXP_REPLACE('https://www.example.com/x', '^https?://(?:www\\.)?([^/]+)/', '\\1')")
        .unwrap();
    assert_eq!(
        rr.rows,
        vec![vec![JsonValue::String("example.comx".into())]],
        "scalar REGEXP_REPLACE off Q28 fast path must use greedy (?:www.)?"
    );

    // 2. Columnar custom_tables GROUP BY REGEXP_REPLACE off Q28 fast path (no trailing `$`)
    db.query("CREATE TABLE r (Referer String, id Int64) ENGINE = MergeTree ORDER BY id")
        .unwrap();
    db.query("INSERT INTO r VALUES ('https://www.example.com/x', 1), ('https://sub.example.com/y', 2)")
        .unwrap();
    db.custom_tables().flush_table("r").unwrap();
    let col_rr = db
        .query("SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/.*', '\\1') AS k, count() FROM r GROUP BY k ORDER BY k")
        .unwrap();
    assert_eq!(
        col_rr.rows,
        vec![
            vec![JsonValue::String("example.com".into()), JsonValue::Int(1)],
            vec![JsonValue::String("sub.example.com".into()), JsonValue::Int(1)],
        ],
        "columnar GROUP BY REGEXP_REPLACE must use greedy capture groups"
    );

    // 3. End-anchor search stall regression: `countMatches('abc', '$')` and `^x|$` must return 1!
    let cm_end = db.query("SELECT countMatches('abc', '$')").unwrap();
    assert_eq!(
        cm_end.rows,
        vec![vec![JsonValue::Int(1)]],
        "countMatches('abc', '$') must return 1 (not 0 from gen_curr stall)"
    );
    let cm_alt = db.query("SELECT countMatches('abc', '^x|$')").unwrap();
    assert_eq!(
        cm_alt.rows,
        vec![vec![JsonValue::Int(1)]],
        "countMatches('abc', '^x|$') must return 1"
    );

    // 4. Compile-growth budget: `(a{15}){64}` must still compile cleanly despite capture Save insts!
    let m_big = db.query("SELECT match('a', '(a{15}){64}')").unwrap();
    assert_eq!(
        m_big.rows,
        vec![vec![JsonValue::Bool(false)]],
        "match('a', '(a{{15}}){{64}}') must compile without hitting 'regex too complex'"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
