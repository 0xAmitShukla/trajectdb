//! Lexer for SQL + ATQL (Agent Trajectory Query Language).

use crate::error::{DbError, Result};

#[derive(Debug, Clone, PartialEq)]
pub enum Token {
    Ident(String),
    StringLit(String),
    IntLit(i64),
    FloatLit(f64),
    // Symbols & operators
    Comma,
    Dot,
    Star,
    Plus,
    Minus,
    Slash,
    Percent,
    Concat, // ||
    LParen,
    RParen,
    LBracket,
    RBracket,
    Eq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
    Regex,     // ~
    IRegex,    // ~*
    NotRegex,  // !~
    NotIRegex, // !~*
    Arrow,       // -> or ->>
    Colon,       // :
    DoubleColon, // ::
    Semicolon,
    Eof,
}

/// SQL string-literal & `LIKE` dialect mode (`TRA-21`).
///
/// - [`SqlDialect::Standard`]: PostgreSQL / ANSI SQL `standard_conforming_strings = on`
///   (backslash is an ordinary literal character inside plain `'...'`; only `''` escapes `'`,
///   while explicit `E'...'` decodes backslash escapes).
/// - [`SqlDialect::ClickHouse`]: ClickHouse SQL single-quoted `'...'` literals decode ClickHouse
///   backslash escapes (`\\`, `\'`, `\"`, `\n`, `\t`, `\r`, `\0`, `\b`, `\f`, `\a`, `\v`, `\e`,
///   `\xHH`) in addition to `''` doubling, while preserving unknown `\c` pairs (e.g. `\.`, `\_`,
///   `\%`) as literal `\c`. Note: because TrajectDB strings are UTF-8, `\x80`–`\xFF` map to Unicode
///   scalar values `U+0080`..`U+00FF` rather than raw non-UTF-8 bytes (differing from ClickHouse's
///   byte-oriented `ReadHelpers::readQuotedStringInto` for high bytes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SqlDialect {
    #[default]
    Standard,
    ClickHouse,
}

/// Scan a ClickHouse quoted literal starting at byte offset `start` (`sql.as_bytes()[start] == quote`)
/// using the exact same rules as [`tokenize_query_with_dialect`] under [`SqlDialect::ClickHouse`]:
/// for single quotes `'...'`, both `\` escapes and `''` doubling are honored; for `"` and `` ` ``,
/// doubled quotes escape. Returns `(next_byte_offset, closed)`.
pub fn scan_clickhouse_quoted_literal(sql: &str, start: usize, quote: u8) -> (usize, bool) {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = start.saturating_add(1);
    while i < len {
        if quote == b'\'' && bytes[i] == b'\\' {
            i += 1;
            if i < len {
                let ch = sql[i..].chars().next().unwrap();
                i += ch.len_utf8();
            }
        } else if bytes[i] == quote {
            if bytes.get(i + 1) == Some(&quote) {
                i += 2;
            } else {
                i += 1;
                return (i, true);
            }
        } else {
            let ch = sql[i..].chars().next().unwrap();
            i += ch.len_utf8();
        }
    }
    (i, false)
}

pub fn tokenize_query(input: &str) -> Result<Vec<Token>> {
    tokenize_query_with_dialect(input, SqlDialect::Standard)
}

pub fn tokenize_query_with_dialect(input: &str, dialect: SqlDialect) -> Result<Vec<Token>> {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut tokens = Vec::new();

    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment --
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment /* ... */
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            let mut closed = false;
            while i + 1 < len {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(DbError::QueryParse("unterminated block comment".into()));
            }
            continue;
        }
        match b {
            b',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            b'.' => {
                tokens.push(Token::Dot);
                i += 1;
            }
            b'*' => {
                tokens.push(Token::Star);
                i += 1;
            }
            b'+' => {
                tokens.push(Token::Plus);
                i += 1;
            }
            b'/' => {
                tokens.push(Token::Slash);
                i += 1;
            }
            b'%' => {
                tokens.push(Token::Percent);
                i += 1;
            }
            b'|' if i + 1 < len && bytes[i + 1] == b'|' => {
                tokens.push(Token::Concat);
                i += 2;
            }
            b'(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            b')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            b'[' => {
                tokens.push(Token::LBracket);
                i += 1;
            }
            b']' => {
                tokens.push(Token::RBracket);
                i += 1;
            }
            b';' => {
                tokens.push(Token::Semicolon);
                i += 1;
            }
            b':' if i + 1 < len && bytes[i + 1] == b':' => {
                tokens.push(Token::DoubleColon);
                i += 2;
            }
            b':' => {
                tokens.push(Token::Colon);
                i += 1;
            }
            b'=' => {
                tokens.push(Token::Eq);
                i += 1;
            }
            b'!' if i + 1 < len && bytes[i + 1] == b'=' => {
                tokens.push(Token::Neq);
                i += 2;
            }
            b'!' if i + 2 < len && bytes[i + 1] == b'~' && bytes[i + 2] == b'*' => {
                tokens.push(Token::NotIRegex);
                i += 3;
            }
            b'!' if i + 1 < len && bytes[i + 1] == b'~' => {
                tokens.push(Token::NotRegex);
                i += 2;
            }
            b'~' if i + 1 < len && bytes[i + 1] == b'*' => {
                tokens.push(Token::IRegex);
                i += 2;
            }
            b'~' => {
                tokens.push(Token::Regex);
                i += 1;
            }
            b'<' => {
                if i + 1 < len && bytes[i + 1] == b'=' {
                    tokens.push(Token::Le);
                    i += 2;
                } else if i + 1 < len && bytes[i + 1] == b'>' {
                    tokens.push(Token::Neq);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            b'>' => {
                if i + 1 < len && bytes[i + 1] == b'=' {
                    tokens.push(Token::Ge);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            b'-' if i + 2 < len && bytes[i + 1] == b'>' && bytes[i + 2] == b'>' => {
                tokens.push(Token::Arrow);
                i += 3;
            }
            b'-' if i + 1 < len && bytes[i + 1] == b'>' => {
                tokens.push(Token::Arrow);
                i += 2;
            }
            b'-' => {
                let prev_is_val = matches!(
                    tokens.last(),
                    Some(
                        Token::Ident(_)
                            | Token::IntLit(_)
                            | Token::FloatLit(_)
                            | Token::StringLit(_)
                            | Token::RParen
                            | Token::RBracket
                    )
                );
                if !prev_is_val && i + 1 < len && bytes[i + 1].is_ascii_digit() {
                    let start = i;
                    i += 1;
                    let mut is_float = false;
                    let mut has_dot = false;
                    let mut has_exp = false;
                    while i < len {
                        if bytes[i].is_ascii_digit() {
                            i += 1;
                        } else if bytes[i] == b'.'
                            && !has_dot
                            && !has_exp
                            && i + 1 < len
                            && bytes[i + 1].is_ascii_digit()
                        {
                            has_dot = true;
                            is_float = true;
                            i += 1;
                        } else if (bytes[i] == b'e' || bytes[i] == b'E')
                            && !has_exp
                            && ((i + 1 < len && bytes[i + 1].is_ascii_digit())
                                || (i + 2 < len
                                    && (bytes[i + 1] == b'+' || bytes[i + 1] == b'-')
                                    && bytes[i + 2].is_ascii_digit()))
                        {
                            has_exp = true;
                            is_float = true;
                            i += 1;
                            if i < len && (bytes[i] == b'+' || bytes[i] == b'-') {
                                i += 1;
                            }
                        } else {
                            break;
                        }
                    }
                    let num = &input[start..i];
                    if is_float {
                        let f = num
                            .parse::<f64>()
                            .map_err(|_| DbError::QueryParse(format!("invalid float '{num}'")))?;
                        tokens.push(Token::FloatLit(f));
                    } else {
                        let iv = num
                            .parse::<i64>()
                            .map_err(|_| DbError::QueryParse(format!("invalid integer '{num}'")))?;
                        tokens.push(Token::IntLit(iv));
                    }
                } else {
                    tokens.push(Token::Minus);
                    i += 1;
                }
            }
            // PostgreSQL E'...' / e'...' escape string literals (only these interpret backslash escapes!)
            b'E' | b'e' if i + 1 < len && bytes[i + 1] == b'\'' => {
                i += 2;
                let mut s = String::new();
                let mut closed = false;
                while i < len {
                    if bytes[i] == b'\\' && i + 1 < len {
                        i += 1;
                        match bytes[i] {
                            b'n' => {
                                s.push('\n');
                                i += 1;
                            }
                            b't' => {
                                s.push('\t');
                                i += 1;
                            }
                            b'r' => {
                                s.push('\r');
                                i += 1;
                            }
                            _ => {
                                let ch = input[i..].chars().next().unwrap();
                                s.push(ch);
                                i += ch.len_utf8();
                            }
                        }
                    } else if bytes[i] == b'\'' {
                        if i + 1 < len && bytes[i + 1] == b'\'' {
                            s.push('\'');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = input[i..].chars().next().unwrap();
                        s.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return Err(DbError::QueryParse(
                        "unterminated escape string literal".into(),
                    ));
                }
                tokens.push(Token::StringLit(s));
            }
            // Single-quoted and double-quoted literals:
            // - Under `SqlDialect::ClickHouse`, single-quoted `'...'` literals interpret ClickHouse
            //   backslash escapes (`\\`, `\'`, `\"`, `\n`, `\t`, `\r`, `\0`, `\b`, `\f`, `\a`,
            //   `\v`, `\e`, `\xHH`) plus `''` doubling, keeping any other `\c` verbatim (`\.`, `\_`,
            //   `\%`). Note: `\x80`–`\xFF` decode to Unicode scalars `U+0080`..`U+00FF` in UTF-8
            //   strings rather than raw non-UTF-8 bytes (`TRA-21`).
            // - Under `SqlDialect::Standard` (PGwire, REST, default), `standard_conforming_strings = on`:
            //   backslash is an ordinary literal character and only doubled quotes (`''`/`""`) escape.
            b'\'' | b'"' => {
                let quote = b;
                let ch_bs = quote == b'\'' && dialect == SqlDialect::ClickHouse;
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < len {
                    if ch_bs && bytes[i] == b'\\' {
                        if i + 1 >= len {
                            return Err(DbError::QueryParse("unterminated string literal".into()));
                        }
                        i += 1;
                        match bytes[i] {
                            b'\\' => {
                                s.push('\\');
                                i += 1;
                            }
                            b'\'' => {
                                s.push('\'');
                                i += 1;
                            }
                            b'"' => {
                                s.push('"');
                                i += 1;
                            }
                            b'n' => {
                                s.push('\n');
                                i += 1;
                            }
                            b't' => {
                                s.push('\t');
                                i += 1;
                            }
                            b'r' => {
                                s.push('\r');
                                i += 1;
                            }
                            b'0' => {
                                s.push('\0');
                                i += 1;
                            }
                            b'b' => {
                                s.push('\x08');
                                i += 1;
                            }
                            b'f' => {
                                s.push('\x0C');
                                i += 1;
                            }
                            b'a' => {
                                s.push('\x07');
                                i += 1;
                            }
                            b'v' => {
                                s.push('\x0B');
                                i += 1;
                            }
                            b'e' => {
                                s.push('\x1B');
                                i += 1;
                            }
                            b'x' if i + 2 < len
                                && bytes[i + 1].is_ascii_hexdigit()
                                && bytes[i + 2].is_ascii_hexdigit() =>
                            {
                                let hi = (bytes[i + 1] as char).to_digit(16).unwrap();
                                let lo = (bytes[i + 2] as char).to_digit(16).unwrap();
                                s.push(((hi << 4) | lo) as u8 as char);
                                i += 3;
                            }
                            _ => {
                                // ClickHouse preserves unknown `\c` verbatim (e.g. `\.`, `\_`, `\%`).
                                s.push('\\');
                                let ch = input[i..].chars().next().unwrap();
                                s.push(ch);
                                i += ch.len_utf8();
                            }
                        }
                    } else if bytes[i] == quote {
                        if i + 1 < len && bytes[i + 1] == quote {
                            s.push(quote as char);
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = input[i..].chars().next().unwrap();
                        s.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return Err(DbError::QueryParse("unterminated string literal".into()));
                }
                tokens.push(Token::StringLit(s));
            }
            // ClickHouse backtick-quoted identifiers (`col_name`)
            b'`' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < len {
                    if bytes[i] == b'`' {
                        if i + 1 < len && bytes[i + 1] == b'`' {
                            s.push('`');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = input[i..].chars().next().unwrap();
                        s.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return Err(DbError::QueryParse(
                        "unterminated backtick identifier".into(),
                    ));
                }
                tokens.push(Token::Ident(s));
            }
            b'0'..=b'9' => {
                let start = i;
                let mut is_float = false;
                while i < len {
                    if bytes[i].is_ascii_digit() {
                        i += 1;
                    } else if bytes[i] == b'.'
                        && !is_float
                        && i + 1 < len
                        && bytes[i + 1].is_ascii_digit()
                    {
                        is_float = true;
                        i += 1;
                    } else if (bytes[i] == b'e' || bytes[i] == b'E')
                        && ((i + 1 < len && bytes[i + 1].is_ascii_digit())
                            || (i + 2 < len
                                && (bytes[i + 1] == b'+' || bytes[i + 1] == b'-')
                                && bytes[i + 2].is_ascii_digit()))
                    {
                        is_float = true;
                        i += 1;
                        if i < len && (bytes[i] == b'+' || bytes[i] == b'-') {
                            i += 1;
                        }
                    } else {
                        break;
                    }
                }
                let num = &input[start..i];
                if is_float {
                    let f = num
                        .parse::<f64>()
                        .map_err(|_| DbError::QueryParse(format!("invalid float '{num}'")))?;
                    tokens.push(Token::FloatLit(f));
                } else {
                    let iv = num
                        .parse::<i64>()
                        .map_err(|_| DbError::QueryParse(format!("invalid integer '{num}'")))?;
                    tokens.push(Token::IntLit(iv));
                }
            }
            c if c.is_ascii_alphabetic()
                || c == b'_'
                || (c == b'$' && matches!(tokens.last(), Some(Token::Dot))) =>
            {
                let start = i;
                i += 1;
                while i < len
                    && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
                {
                    i += 1;
                }
                tokens.push(Token::Ident(input[start..i].to_string()));
            }
            other => {
                return Err(DbError::QueryParse(format!(
                    "unexpected character '{}' at offset {i}",
                    other as char
                )));
            }
        }
    }
    tokens.push(Token::Eof);
    Ok(tokens)
}
