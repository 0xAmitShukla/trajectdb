//! Differential test of the SQL regex functions `extract`, `extractAll` and `countMatches`
//! against the `regex` crate (a dev-dependency only; it is not linked into any shipped binary).
//!
//! The `regex` crate and RE2, which ClickHouse uses, both report leftmost-first submatches. Two
//! oracles are built from each generated pattern:
//!
//! - The ClickHouse oracle matches Unicode code points, lets `.` match `\n` (ClickHouse compiles
//!   these functions with RE2's dot-matches-newline flag), and uses RE2's ASCII classes:
//!   `\d` = `[0-9]`, `\w` = `[0-9A-Za-z_]`, `\s` = `[\t\n\f\r ]`.
//! - The TrajectDB oracle differs in the two documented ways: `.` does not match `\n`, and `\s`
//!   and `\S` use the Unicode White_Space property (so they also cover `\v` and U+00A0).
//!
//! The engine must equal the TrajectDB oracle on every generated case, including the documented
//! empty-match rule of direct queries (an empty match that starts where the previous match ended
//! is skipped, as in `regex::Regex::captures_iter`). The haystack alphabet includes `\n`, `\v`,
//! U+00A0 and a two-byte character, so the test also counts the cases where TrajectDB and
//! ClickHouse differ and requires that there are some.

use regex::{Regex, RegexBuilder};
use trajectdb::codec::json::JsonValue;
use trajectdb::engine::{DbConfig, TrajectDb};
use trajectdb::query::regex::LinearRegex;

struct XorShift(u64);

impl XorShift {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// A pattern fragment written three ways: for the engine, for the ClickHouse oracle and for
/// the TrajectDB oracle.
#[derive(Clone, Default)]
struct Pat {
    engine: String,
    ch: String,
    tdb: String,
}

impl Pat {
    fn same(text: &str) -> Self {
        Self::three(text, text, text)
    }

    fn three(engine: &str, ch: &str, tdb: &str) -> Self {
        Self {
            engine: engine.to_string(),
            ch: ch.to_string(),
            tdb: tdb.to_string(),
        }
    }

    fn push(&mut self, other: &Pat) {
        self.engine.push_str(&other.engine);
        self.ch.push_str(&other.ch);
        self.tdb.push_str(&other.tdb);
    }

    fn push_str(&mut self, text: &str) {
        self.push(&Pat::same(text));
    }
}

/// One atom that cannot match the empty string.
fn gen_atom(rng: &mut XorShift) -> Pat {
    match rng.below(15) {
        0 => Pat::same("a"),
        1 => Pat::same("b"),
        2 => Pat::same("c"),
        3 => Pat::same("é"),
        4 => Pat::same("."),
        5 => Pat::same("[ab]"),
        6 => Pat::same("[^a]"),
        7 => Pat::same("[a-c]"),
        8 => Pat::three(r"\d", "[0-9]", "[0-9]"),
        9 => Pat::three(r"\w", "[0-9A-Za-z_]", "[0-9A-Za-z_]"),
        10 => Pat::three(r"\W", "[^0-9A-Za-z_]", "[^0-9A-Za-z_]"),
        11 => Pat::three(r"\s", r"[\t\n\f\r ]", r"\s"),
        12 => Pat::three(r"\S", r"[^\t\n\f\r ]", r"\S"),
        _ => {
            let mut out = Pat::same("(?:");
            for k in 0..2 + rng.below(2) {
                if k > 0 {
                    out.push_str("|");
                }
                for _ in 0..1 + rng.below(2) {
                    let lit = ["a", "b", "c", "é"][rng.below(4) as usize];
                    out.push_str(lit);
                }
            }
            out.push_str(")");
            out
        }
    }
}

/// A group body of one or two quantified items, never nullable as a whole. Nested capturing
/// groups are only allowed where they cannot become group 1.
fn gen_body(rng: &mut XorShift, depth: u32, allow_capture: bool) -> Pat {
    let mut out = Pat::default();
    let mut nullable = true;
    for _ in 0..1 + rng.below(2) {
        let (item, item_nullable) = gen_quantified(rng, depth, allow_capture);
        out.push(&item);
        nullable &= item_nullable;
    }
    if nullable {
        out.push(&gen_atom(rng));
    }
    out
}

/// An atom or nested group with a random quantifier (none, greedy, lazy or bounded). Returns
/// the fragment and whether it can match the empty string.
fn gen_quantified(rng: &mut XorShift, depth: u32, allow_capture: bool) -> (Pat, bool) {
    let atom = if depth < 2 && rng.below(6) == 0 {
        let capture = allow_capture && rng.below(2) == 0;
        let mut group = Pat::same(if capture { "(" } else { "(?:" });
        group.push(&gen_body(rng, depth + 1, allow_capture));
        group.push_str(")");
        group
    } else {
        gen_atom(rng)
    };
    let (suffix, nullable) = match rng.below(14) {
        0 => ("?".to_string(), true),
        1 => ("*".to_string(), true),
        2 => ("+".to_string(), false),
        3 => ("??".to_string(), true),
        4 => ("*?".to_string(), true),
        5 => ("+?".to_string(), false),
        6 | 7 => {
            let min = rng.below(2);
            let max = min + 1 + rng.below(2);
            let lazy = if rng.below(2) == 0 { "?" } else { "" };
            (format!("{{{min},{max}}}{lazy}"), min == 0)
        }
        _ => (String::new(), false),
    };
    let mut out = atom;
    out.push_str(&suffix);
    (out, nullable)
}

/// `[^] prefix (body) suffix [$]`, sometimes with a top-level alternative that can match the
/// empty string, and sometimes with no capturing group at all.
fn gen_pattern(rng: &mut XorShift) -> Pat {
    let mut out = Pat::default();
    if rng.below(4) == 0 {
        out.push_str("^");
    }
    for _ in 0..rng.below(3) {
        out.push(&gen_quantified(rng, 0, false).0);
    }
    let capture = rng.below(6) != 0;
    if capture {
        out.push_str("(");
    }
    out.push(&gen_body(rng, 0, capture));
    if capture {
        out.push_str(")");
    }
    for _ in 0..rng.below(3) {
        out.push(&gen_quantified(rng, 0, false).0);
    }
    if rng.below(4) == 0 {
        out.push_str("$");
    }
    if rng.below(6) == 0 {
        out.push_str("|");
        out.push(&gen_quantified(rng, 0, false).0);
    }
    out
}

const ALPHABET: [char; 12] = [
    'a', 'b', 'c', 'a', 'b', '\n', '\u{0B}', '\u{A0}', 'é', ' ', '1', '_',
];

fn gen_haystack(rng: &mut XorShift) -> String {
    (0..rng.below(10)).map(|_| ALPHABET[rng.below(ALPHABET.len() as u64) as usize]).collect()
}

/// `extract`, `extractAll` and `countMatches` as the oracle computes them: group 1 when the
/// pattern has a capturing group (empty when it did not take part), otherwise the whole match.
fn oracle(re: &Regex, hay: &str) -> (String, Vec<String>, i64) {
    let has_group = re.captures_len() > 1;
    let pick = |caps: &regex::Captures<'_>| -> String {
        let index = if has_group { 1 } else { 0 };
        caps.get(index).map(|m| m.as_str().to_string()).unwrap_or_default()
    };
    let all: Vec<String> = re.captures_iter(hay).map(|caps| pick(&caps)).collect();
    let first = re.captures(hay).map(|caps| pick(&caps)).unwrap_or_default();
    let count = all.len() as i64;
    (first, all, count)
}

fn build(pattern: &str, dot_matches_new_line: bool) -> Regex {
    RegexBuilder::new(pattern)
        .unicode(true)
        .dot_matches_new_line(dot_matches_new_line)
        .build()
        .unwrap_or_else(|e| panic!("oracle cannot compile {pattern:?}: {e}"))
}

fn as_strings(value: &JsonValue) -> Option<Vec<String>> {
    match value {
        JsonValue::Array(items) => items
            .iter()
            .map(|v| v.as_str().map(str::to_string))
            .collect(),
        _ => None,
    }
}

#[test]
fn extract_extract_all_and_count_matches_equal_the_regex_crate() {
    const PATTERNS: usize = 2_000;
    const STRINGS: usize = 20;
    let dir = std::env::temp_dir().join(format!(
        "tdb_regex_crate_diff_{}_{}",
        std::process::id(),
        trajectdb::model::ids::now_unix_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    let mut rng = XorShift(0x9E37_79B9_7F4A_7C15);
    let mut mismatches: Vec<String> = Vec::new();
    let mut mismatch_count = 0usize;
    let mut clickhouse_differences = 0usize;
    let mut cases = 0usize;
    let mut rejected: Vec<String> = Vec::new();
    for _ in 0..PATTERNS {
        let pat = gen_pattern(&mut rng);
        // The engine bounds pattern length and NFA size; a pattern over that budget is skipped,
        // and the number skipped is checked below.
        if let Err(e) = LinearRegex::compile(&pat.engine, false) {
            rejected.push(format!("{:?}: {e}", pat.engine));
            continue;
        }
        let ch = build(&pat.ch, true);
        let tdb = build(&pat.tdb, false);
        let hays: Vec<String> = (0..STRINGS).map(|_| gen_haystack(&mut rng)).collect();
        // Unique aliases: equal haystacks would otherwise give equal column names.
        let columns: Vec<String> = hays
            .iter()
            .enumerate()
            .map(|(i, h)| {
                format!(
                    "extract('{h}', '{p}') AS e{i}, extractAll('{h}', '{p}') AS a{i}, \
                     countMatches('{h}', '{p}') AS c{i}",
                    p = pat.engine
                )
            })
            .collect();
        let sql = format!("SELECT {}", columns.join(", "));
        let result = db
            .query(&sql)
            .unwrap_or_else(|e| panic!("query failed for pattern {:?}: {e}", pat.engine));
        let row = &result.rows[0];
        assert_eq!(row.len(), 3 * STRINGS, "{sql}");
        for (i, hay) in hays.iter().enumerate() {
            cases += 1;
            let expected = oracle(&tdb, hay);
            if oracle(&ch, hay) != expected {
                clickhouse_differences += 1;
            }
            let got = (
                row[3 * i].as_str().map(str::to_string),
                as_strings(&row[3 * i + 1]),
                row[3 * i + 2].as_i64(),
            );
            let want = (
                Some(expected.0.clone()),
                Some(expected.1.clone()),
                Some(expected.2),
            );
            if got != want {
                mismatch_count += 1;
                if mismatches.len() < 20 {
                    mismatches.push(format!(
                        "pattern {:?} haystack {hay:?}: engine {got:?}, regex crate {want:?}",
                        pat.engine
                    ));
                }
            }
        }
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);

    assert!(
        rejected.len() * 20 <= PATTERNS,
        "the engine rejected {} of {PATTERNS} generated patterns; first: {:?}",
        rejected.len(),
        rejected.iter().take(5).collect::<Vec<_>>()
    );
    assert!(cases >= PATTERNS * STRINGS * 19 / 20, "only {cases} cases ran");
    assert!(
        mismatches.is_empty(),
        "{mismatch_count} mismatches in {cases} cases; first {}:\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
    assert!(
        clickhouse_differences > 0,
        "the alphabet must exercise the documented `.` and `\\s` differences from ClickHouse"
    );
}
