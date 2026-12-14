//! End-to-end tests for TrajectDB v1.7.0:
//! 1. `COL_ENC_STRING_TILED_ZSTD = 8` (64-bit trigram Bloom tile skipping + parallel tile Zstd)
//!    and `CTSEG_CODEC_TILED_ZSTD = 3` (parallel multi-frame Zstd for large numeric blocks).
//! 2. Rare-byte AVX2/NEON/SWAR SIMD `CompiledLike` (`Contains`, `Prefix`, `Suffix`, `Exact`,
//!    `LIKE`/`ILIKE`/`NOT LIKE`/`NOT ILIKE`, UTF-8, NULL 3VL).
//! 3. Flat radix hash aggregation, Disjoint-Key Partitioned `COUNT(DISTINCT Int64)`, and
//!    pushed-down Top-K (`CtAggTopK`).
//! 4. True Zero-`RowMap` Pipelined Vectorized Columnar Multi-Way Joins (Yannakakis+ semi-join
//!    reduction + Dimension-to-Group-Slot Folding + `DictCodeLut` + 1-to-many CSR + RBAC/RLS).

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use trajectdb::codec::json::JsonValue;
use trajectdb::crypto::crc32c::crc32c;
use trajectdb::error::DbError;
use trajectdb::security::{RlsPolicy, RoleDef};
use trajectdb::storage::custom_tables::{
    AddColumnPosition, CustomColDef, CustomColType, CustomRow, CustomTableEngine,
    CustomTableSchema,
};
use trajectdb::{DbConfig, TrajectDb};

static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(1);

fn temp_test_dir(tag: &str) -> PathBuf {
    let id = TEST_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "trajectdb_v170_ctseg_join_{tag}_{}_{}",
        std::process::id(),
        id
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn assert_rows_parity(actual: &[Vec<JsonValue>], expected: &[Vec<JsonValue>], label: &str) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "{label}: row count mismatch (actual={} vs expected={})\nactual={actual:?}\nexpected={expected:?}",
        actual.len(),
        expected.len()
    );
    for (ri, (ar, er)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(ar.len(), er.len(), "{label}: row {ri} column count mismatch");
        for (ci, (av, ev)) in ar.iter().zip(er.iter()).enumerate() {
            match (av, ev) {
                (JsonValue::Float(af), JsonValue::Float(ef)) => {
                    let diff = (af - ef).abs();
                    let tol = 1e-5 * ef.abs().max(1.0);
                    assert!(
                        diff <= tol,
                        "{label}: row {ri} col {ci} float mismatch: actual={af} expected={ef} (diff={diff})"
                    );
                }
                (JsonValue::Int(ai), JsonValue::Float(ef)) => {
                    let diff = (*ai as f64 - ef).abs();
                    let tol = 1e-5 * ef.abs().max(1.0);
                    assert!(
                        diff <= tol,
                        "{label}: row {ri} col {ci} int/float mismatch: actual={ai} expected={ef}"
                    );
                }
                (JsonValue::Float(af), JsonValue::Int(ei)) => {
                    let diff = (af - *ei as f64).abs();
                    let tol = 1e-5 * (*ei as f64).abs().max(1.0);
                    assert!(
                        diff <= tol,
                        "{label}: row {ri} col {ci} float/int mismatch: actual={af} expected={ei}"
                    );
                }
                _ => {
                    assert_eq!(
                        av, ev,
                        "{label}: row {ri} col {ci} value mismatch (actual={av:?} vs expected={ev:?})"
                    );
                }
            }
        }
    }
}

/// Inject `HAVING 1 = 1` before `ORDER BY`/`LIMIT` (or at end) to force the general row-based
/// SQL executor so we verify 100% SQL parity between fast vectorized paths and reference execution.
fn with_forced_row_fallback(sql: &str) -> String {
    let upper = sql.to_ascii_uppercase();
    if let Some(pos) = upper.find("ORDER BY") {
        format!("{} HAVING 1 = 1 {}", &sql[..pos], &sql[pos..])
    } else if let Some(pos) = upper.find("LIMIT") {
        format!("{} HAVING 1 = 1 {}", &sql[..pos], &sql[pos..])
    } else {
        format!("{sql} HAVING 1 = 1")
    }
}

fn find_first_ctseg(dir: &Path, table: &str) -> PathBuf {
    let tdir = dir.join("custom_tables").join(table);
    for entry in fs::read_dir(&tdir).unwrap() {
        let p = entry.unwrap().path();
        if p.extension().is_some_and(|e| e == "ctseg") {
            return p;
        }
    }
    panic!("no .ctseg found under {}", tdir.display());
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let ty = entry.file_type().unwrap();
        let target = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).unwrap();
        }
    }
}

#[test]
fn test_v170_tiled_zstd_string_codec_trigram_bloom_and_simd_like_parity() {
    let dir = temp_test_dir("tiled_zstd_simd_like");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    db.query(
        "CREATE TABLE web_hits (
            id Int64,
            phrase String,
            url Nullable(String)
        ) ENGINE = MergeTree() ORDER BY id",
    )
    .unwrap();

    // 70,000 rows => 3 tiles (`32_768`, `32_768`, `4_464`), AND `70_000 * 8 = 560 KiB >= 512 KiB`
    // so `id` triggers `CTSEG_CODEC_TILED_ZSTD = 3` and high-cardinality `url` triggers
    // `COL_ENC_STRING_TILED_ZSTD = 8`!
    let phrases = ["", "", "rust", "database", "cloud", "analytics"];
    let total_rows = 70_000usize;
    let mut ndjson = String::with_capacity(total_rows * 96);
    for i in 0..total_rows {
        let ph = phrases[i % phrases.len()];
        let url_json = if i < 32_768 {
            // Tile 0: ZERO occurrences of 'google', 'exact-hit', 'prefix-hit', or 'suffix-hit'
            // (exercises O(1) 64-bit trigram Bloom tile skipping!).
            format!("\"https://tile0.example.org/item/{i}/alpha/beta\"")
        } else if i % 100 == 0 {
            "null".to_string()
        } else if i == 33_001 {
            "\"exact-hit\"".to_string()
        } else if i == 33_002 {
            "\"prefix-hit-0123456789abcdef0123456789abcdef\"".to_string()
        } else if i == 33_003 {
            "\"0123456789abcdef0123456789abcdef-suffix-hit\"".to_string()
        } else if i == 33_004 {
            // 32+ byte boundary & UTF-8 multibyte needle test
            "\"https://0123456789abcdef0123456789abcdef/café-google-🚀\"".to_string()
        } else if i == 33_005 {
            "\"\"".to_string()
        } else if i == 33_006 {
            "\"go\"".to_string()
        } else if i % 7 == 0 {
            // Lowercase google match spanning tiles 1 & 2 at varying offsets (16B/32B/33B boundaries).
            let pad = "x".repeat(i % 40);
            format!("\"https://{pad}.google.com/search?id={i}\"")
        } else if i % 11 == 0 {
            // Uppercase GOOGLE match (matches ILIKE, NOT case-sensitive LIKE).
            format!("\"https://NEWS.GOOGLE.COM/story/{i}\"")
        } else {
            format!("\"https://other.example.net/page/{i}\"")
        };
        ndjson.push_str(&format!(
            "{{\"id\":{i},\"phrase\":\"{ph}\",\"url\":{url_json}}}\n"
        ));
    }
    let inserted = db
        .custom_tables()
        .insert_json_each_row_columnar("web_hits", ndjson.as_bytes())
        .unwrap();
    assert_eq!(inserted, Some(total_rows));
    db.custom_tables().flush_table("web_hits").unwrap();
    drop(db);

    // Reopen from disk to exercise full cold .ctseg load + CHECK TABLE integrity!
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();
    let chk = db.query("CHECK TABLE web_hits").unwrap();
    assert!(!chk.rows.is_empty());

    let queries = [
        (
            "contains_cs",
            "SELECT COUNT(*) AS c FROM web_hits WHERE url LIKE '%google%'",
        ),
        (
            "contains_ci",
            "SELECT COUNT(*) AS c FROM web_hits WHERE url ILIKE '%google%'",
        ),
        (
            "not_like_cs",
            "SELECT COUNT(*) AS c FROM web_hits WHERE url NOT LIKE '%google%'",
        ),
        (
            "prefix_cs",
            "SELECT COUNT(*) AS c FROM web_hits WHERE url LIKE 'prefix-hit%'",
        ),
        (
            "suffix_cs",
            "SELECT COUNT(*) AS c FROM web_hits WHERE url LIKE '%-suffix-hit'",
        ),
        (
            "exact_cs",
            "SELECT COUNT(*) AS c FROM web_hits WHERE url LIKE 'exact-hit'",
        ),
        (
            "wildcard_underscore",
            "SELECT COUNT(*) AS c FROM web_hits WHERE url LIKE '%g_ogle%'",
        ),
        (
            "utf8_contains_cs",
            "SELECT COUNT(*) AS c FROM web_hits WHERE url LIKE '%café-google%'",
        ),
        (
            "q17_grouped_min_url",
            "SELECT phrase, COUNT(*) AS c, MIN(url) AS murl, MAX(url) AS xurl \
             FROM web_hits WHERE url LIKE '%google%' AND phrase <> '' \
             GROUP BY phrase ORDER BY c DESC, phrase ASC",
        ),
        (
            "id_sum_tiled_codec",
            "SELECT SUM(id), MIN(id), MAX(id), COUNT(DISTINCT id) FROM web_hits",
        ),
    ];

    for (label, sql) in queries {
        let fast = db.query(sql).unwrap();
        let fallback_sql = with_forced_row_fallback(sql);
        let reference = db.query(&fallback_sql).unwrap();
        assert_rows_parity(&fast.rows, &reference.rows, label);
    }

    let _ = fs::remove_dir_all(&dir);
}

fn patch_ctseg_column_block(
    seg_path: &Path,
    target_col: &str,
    mutator: impl FnOnce(&mut Vec<u8>, &mut u32),
) -> u8 {
    let orig = fs::read(seg_path).unwrap();
    assert_eq!(&orig[0..4], b"CTSG");
    assert_eq!(&orig[orig.len() - 4..], b"CTSG");
    let dir_len = u32::from_le_bytes(orig[56..60].try_into().unwrap()) as usize;
    let dir_raw = &orig[64..64 + dir_len];
    let mut pos = 0usize;
    let num_cols = u32::from_le_bytes(dir_raw[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;

    struct RawDirEnt {
        col_id: u32,
        name: String,
        type_bytes: Vec<u8>,
        non_null_count: u32,
        offset: u64,
        compressed_len: u32,
        uncompressed_len: u32,
        block_crc32c: u32,
        zm_bytes: Vec<u8>,
        block_bytes: Vec<u8>,
    }

    let mut entries = Vec::with_capacity(num_cols);
    for _ in 0..num_cols {
        let col_id = u32::from_le_bytes(dir_raw[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let name_len = u16::from_le_bytes(dir_raw[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        let name = String::from_utf8(dir_raw[pos..pos + name_len].to_vec()).unwrap();
        pos += name_len;
        let type_len = u16::from_le_bytes(dir_raw[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        let type_bytes = dir_raw[pos..pos + type_len].to_vec();
        pos += type_len;
        let non_null_count = u32::from_le_bytes(dir_raw[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let offset = u64::from_le_bytes(dir_raw[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let compressed_len = u32::from_le_bytes(dir_raw[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let uncompressed_len = u32::from_le_bytes(dir_raw[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let block_crc32c = u32::from_le_bytes(dir_raw[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let zm_start = pos;
        let zm_tag = dir_raw[pos];
        pos += 1;
        match zm_tag {
            0 => {}
            1..=3 => pos += 16,
            4 => {
                let min_len = u32::from_le_bytes(dir_raw[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4 + min_len;
                let max_len = u32::from_le_bytes(dir_raw[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4 + max_len;
            }
            other => panic!("unexpected zm tag {other}"),
        }
        let zm_bytes = dir_raw[zm_start..pos].to_vec();
        let block_bytes = orig[offset as usize..(offset as usize + compressed_len as usize)].to_vec();
        entries.push(RawDirEnt {
            col_id,
            name,
            type_bytes,
            non_null_count,
            offset,
            compressed_len,
            uncompressed_len,
            block_crc32c,
            zm_bytes,
            block_bytes,
        });
    }

    let mut orig_codec = 255u8;
    for ent in &mut entries {
        if ent.name == target_col {
            orig_codec = ent.block_bytes[0];
            mutator(&mut ent.block_bytes, &mut ent.uncompressed_len);
            ent.compressed_len = ent.block_bytes.len() as u32;
            ent.block_crc32c = crc32c(&ent.block_bytes);
            break;
        }
    }
    assert_ne!(orig_codec, 255, "column '{target_col}' not found in .ctseg");

    let encode_dir = |ents: &[RawDirEnt]| -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&(ents.len() as u32).to_le_bytes());
        for e in ents {
            buf.extend_from_slice(&e.col_id.to_le_bytes());
            buf.extend_from_slice(&(e.name.len() as u16).to_le_bytes());
            buf.extend_from_slice(e.name.as_bytes());
            buf.extend_from_slice(&(e.type_bytes.len() as u16).to_le_bytes());
            buf.extend_from_slice(&e.type_bytes);
            buf.extend_from_slice(&e.non_null_count.to_le_bytes());
            buf.extend_from_slice(&e.offset.to_le_bytes());
            buf.extend_from_slice(&e.compressed_len.to_le_bytes());
            buf.extend_from_slice(&e.uncompressed_len.to_le_bytes());
            buf.extend_from_slice(&e.block_crc32c.to_le_bytes());
            buf.extend_from_slice(&e.zm_bytes);
        }
        buf
    };

    let new_dir_len = encode_dir(&entries).len();
    let mut cur_off = (64 + new_dir_len) as u64;
    for ent in &mut entries {
        ent.offset = cur_off;
        cur_off += ent.compressed_len as u64;
    }
    let dir_bytes = encode_dir(&entries);
    let mut header_prefix = orig[0..56].to_vec();
    header_prefix.extend_from_slice(&(new_dir_len as u32).to_le_bytes());
    let mut crc_in = header_prefix.clone();
    crc_in.extend_from_slice(&dir_bytes);
    let dir_crc = crc32c(&crc_in);

    let mut out = Vec::new();
    out.extend_from_slice(&header_prefix);
    out.extend_from_slice(&dir_crc.to_le_bytes());
    out.extend_from_slice(&dir_bytes);
    for ent in &entries {
        out.extend_from_slice(&ent.block_bytes);
    }
    let file_crc = crc32c(&out);
    out.extend_from_slice(&file_crc.to_le_bytes());
    out.extend_from_slice(b"CTSG");
    fs::write(seg_path, &out).unwrap();
    orig_codec
}

#[test]
fn test_v170_corrupt_tiled_zstd_str_and_tiled_zstd_frames_rejected() {
    let dir = temp_test_dir("corrupt_tiled");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    db.query(
        "CREATE TABLE corr_t (
            id Int64,
            url String
        ) ENGINE = MergeTree() ORDER BY id",
    )
    .unwrap();

    // 70,000 rows => `id` uses `CTSEG_CODEC_TILED_ZSTD = 3`, `url` uses `CTSEG_CODEC_RAW = 2`
    // wrapping `COL_ENC_STRING_TILED_ZSTD = 8`.
    let total_rows = 70_000usize;
    let mut ndjson = String::with_capacity(total_rows * 64);
    for i in 0..total_rows {
        ndjson.push_str(&format!(
            "{{\"id\":{i},\"url\":\"https://host-{i}.google.example/p/{i}\"}}\n"
        ));
    }
    db.custom_tables()
        .insert_json_each_row_columnar("corr_t", ndjson.as_bytes())
        .unwrap();
    db.custom_tables().flush_table("corr_t").unwrap();
    drop(db);

    // Case 1: Flip a byte inside `url` tile payload (recomputing outer block+file CRCs so ONLY
    // the inner `COL_ENC_STRING_TILED_ZSTD = 8` per-tile CRC32C catches it!).
    {
        let cdir = temp_test_dir("corrupt_tiled_str_tile_crc");
        copy_dir_recursive(&dir, &cdir);
        let cseg = find_first_ctseg(&cdir, "corr_t");
        let codec = patch_ctseg_column_block(&cseg, "url", |blk, _| {
            assert_eq!(blk[0], 2, "expected CTSEG_CODEC_RAW=2 for tiled string");
            assert!(
                matches!(blk[1], 8 | 13),
                "expected COL_ENC_STRING_TILED_ZSTD=8 or COL_ENC_STRING_TILED_ZDF3=13, got {}",
                blk[1]
            );
            let last = blk.len() - 4;
            blk[last] ^= 0xFF;
        });
        assert_eq!(codec, 2);

        let cdb = TrajectDb::open(DbConfig::new(&cdir)).unwrap();
        for sql in [
            "SELECT COUNT(*) FROM corr_t WHERE url LIKE '%google%'",
            // Selectively filtered MIN(url) must scan tiles (unfiltered or tautology `id >= 0`
            // uses O(1) directory ZoneMap via universal zone-map tautology pruning!)
            "SELECT MIN(url) FROM corr_t WHERE id >= 1",
            "SELECT COUNT(DISTINCT url) FROM corr_t",
            "SELECT id, url FROM corr_t WHERE id = 68000",
        ] {
            let err = cdb
                .query(sql)
                .expect_err(&format!("tile CRC corruption must reject `{sql}`"));
            assert!(
                matches!(err, DbError::Corruption(_)),
                "expected Corruption for `{sql}`, got {err:?}"
            );
        }
        assert!(matches!(
            cdb.custom_tables().scan_rows("corr_t", false),
            Err(DbError::Corruption(_))
        ));
        let _ = fs::remove_dir_all(&cdir);
    }

    // Case 2: Inflate `COL_ENC_STRING_TILED_ZSTD = 8` tile 0 `raw_len` > 256 MiB (must reject
    // cleanly with `DbError::Corruption` without OOM!).
    {
        let cdir = temp_test_dir("corrupt_tiled_str_256mib");
        copy_dir_recursive(&dir, &cdir);
        let cseg = find_first_ctseg(&cdir, "corr_t");
        patch_ctseg_column_block(&cseg, "url", |blk, _| {
            // blk[0] = codec(2), blk[1] = enc(8 or 13), blk[2..11] = header(9B: flags(1)+tile_rows(4)+num_tiles(4)).
            // When tag == 13 (ZDF3) with trained dict flag (0x04), skip [dict_raw_len(4)+dict_comp_len(4)+dict_comp]
            // to reach tile 0 `raw_len`.
            let tile0_off = if blk[1] == 13 && (blk[2] & 0x04) != 0 {
                let dict_comp_len = u32::from_le_bytes(blk[15..19].try_into().unwrap()) as usize;
                19 + dict_comp_len
            } else {
                11
            };
            let huge: u32 = 300 * 1024 * 1024;
            blk[tile0_off..tile0_off + 4].copy_from_slice(&huge.to_le_bytes());
        });
        let cdb = TrajectDb::open(DbConfig::new(&cdir)).unwrap();
        assert!(matches!(
            cdb.query("SELECT COUNT(*) FROM corr_t WHERE url LIKE '%google%'"),
            Err(DbError::Corruption(_))
        ));
        assert!(matches!(
            cdb.custom_tables().scan_rows("corr_t", false),
            Err(DbError::Corruption(_))
        ));
        let _ = fs::remove_dir_all(&cdir);
    }

    // Case 3: Flip a byte inside `id` `CTSEG_CODEC_TILED_ZSTD = 3` frame payload (recomputing
    // outer block+file CRCs so ONLY the inner frame Zstd decoder catches it!).
    {
        let cdir = temp_test_dir("corrupt_tiled_frames_zstd");
        copy_dir_recursive(&dir, &cdir);
        let cseg = find_first_ctseg(&cdir, "corr_t");
        let codec = patch_ctseg_column_block(&cseg, "id", |blk, _| {
            assert!(
                matches!(blk[0], 2 | 3),
                "expected CTSEG_CODEC_RAW=2 (BP128) or CTSEG_CODEC_TILED_ZSTD=3 for 70k Int64, got {}",
                blk[0]
            );
            let last = blk.len() - 4;
            blk[last] ^= 0xFF;
        });
        assert!(matches!(codec, 2 | 3));

        let cdb = TrajectDb::open(DbConfig::new(&cdir)).unwrap();
        for sql in [
            "SELECT COUNT(DISTINCT id) FROM corr_t",
            "SELECT SUM(id) FROM corr_t",
            "SELECT id FROM corr_t WHERE id = 40000",
        ] {
            let err = cdb
                .query(sql)
                .expect_err(&format!("frame corruption must reject `{sql}`"));
            assert!(
                matches!(err, DbError::Corruption(_)),
                "expected Corruption for `{sql}`, got {err:?}"
            );
        }
        assert!(matches!(
            cdb.custom_tables().scan_rows("corr_t", false),
            Err(DbError::Corruption(_))
        ));
        let _ = fs::remove_dir_all(&cdir);
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_v170_flat_radix_agg_disjoint_distinct_and_topk_pushdown_parity() {
    let dir = temp_test_dir("radix_distinct_topk");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    db.query(
        "CREATE TABLE events (
            uid Nullable(Int64),
            region Int64,
            os Int64,
            ua Int64,
            phrase Nullable(String),
            val Float64
        ) ENGINE = MergeTree() ORDER BY region",
    )
    .unwrap();

    // 70,000 rows (> 2 tiles -> triggers parallel workers + radix partitioning + disjoint distinct!)
    let phrases = ["", "rust", "clickhouse", "duckdb", "vector", "sql", "parquet", "iceberg"];
    let two53: i64 = 1i64 << 53;
    let total_rows = 70_000usize;
    let mut ndjson = String::with_capacity(total_rows * 96);
    for i in 0..total_rows {
        let uid_json = match i % 500 {
            0 => "null".to_string(),
            1 => i64::MIN.to_string(),
            2 => i64::MAX.to_string(),
            3 => two53.to_string(),
            4 => (two53 + 1).to_string(),
            _ => {
                // Zipf-like skew so top-K counts are well-separated.
                let bucket = if i % 5 == 0 {
                    100 + (i % 15)
                } else {
                    1_000 + ((i * 37) % 12_000)
                };
                bucket.to_string()
            }
        };
        let region = (i % 12) as i64;
        let os = (i % 8) as i64;
        let ua = (i % 10) as i64;
        let ph_json = if i % 97 == 0 {
            "null".to_string()
        } else {
            format!("\"{}\"", phrases[i % phrases.len()])
        };
        let val = ((i % 100) as f64) * 1.25;
        ndjson.push_str(&format!(
            "{{\"uid\":{uid_json},\"region\":{region},\"os\":{os},\"ua\":{ua},\"phrase\":{ph_json},\"val\":{val}}}\n"
        ));
    }
    db.custom_tables()
        .insert_json_each_row_columnar("events", ndjson.as_bytes())
        .unwrap();
    db.custom_tables().flush_table("events").unwrap();

    let queries = [
        // Q04: Ungrouped COUNT(DISTINCT Int64) including i64::MIN, i64::MAX, 2^53+1, NULL
        ("q04_distinct_all", "SELECT COUNT(DISTINCT uid) AS d FROM events"),
        (
            "q04_distinct_filtered",
            "SELECT COUNT(DISTINCT uid) AS d FROM events WHERE region >= 3",
        ),
        // Q08/Q09/Q10/Q12: Flat 1D GROUP BY + Disjoint-Key Partitioned COUNT(DISTINCT uid)
        (
            "q08_flat1d_distinct",
            "SELECT region, COUNT(*) AS c, COUNT(DISTINCT uid) AS u, SUM(val) AS s \
             FROM events GROUP BY region ORDER BY region ASC",
        ),
        // Q19: Flat 2D GROUP BY + Disjoint-Key Partitioned COUNT(DISTINCT uid)
        (
            "q19_flat2d_distinct",
            "SELECT os, ua, COUNT(*) AS c, COUNT(DISTINCT uid) AS u \
             FROM events GROUP BY os, ua ORDER BY c DESC, os ASC, ua ASC LIMIT 15",
        ),
        // Q14: Mode 1IntHash linear-scatter + FlatIntCountMap + pushed-down Top-K (DESC, ASC, OFFSET!)
        (
            "q14_topk_desc",
            "SELECT uid, COUNT(*) AS c FROM events GROUP BY uid ORDER BY c DESC, uid ASC LIMIT 10",
        ),
        (
            "q14_topk_asc_offset",
            "SELECT uid, COUNT(*) AS c FROM events GROUP BY uid ORDER BY uid ASC LIMIT 8 OFFSET 2",
        ),
        // Q15: Mode 2PackedHash `(Int64, DictStr)` + FlatIntDictCountMap + Top-K (including NULLs!)
        (
            "q15_topk_desc",
            "SELECT uid, phrase, COUNT(*) AS c FROM events \
             WHERE phrase <> '' GROUP BY uid, phrase ORDER BY c DESC, uid ASC, phrase ASC LIMIT 10",
        ),
        (
            "q15_swapped_col_order",
            "SELECT phrase, uid, COUNT(*) AS c FROM events \
             GROUP BY phrase, uid ORDER BY c DESC, phrase ASC, uid ASC LIMIT 12",
        ),
    ];

    for (label, sql) in queries {
        let fast = db.query(sql).unwrap();
        let ref_sql = with_forced_row_fallback(sql);
        let reference = db.query(&ref_sql).unwrap();
        assert_rows_parity(&fast.rows, &reference.rows, label);
    }

    // Add un-flushed memtable rows and re-verify multi-source merge parity!
    let extra = concat!(
        "{\"uid\":100,\"region\":0,\"os\":0,\"ua\":0,\"phrase\":\"rust\",\"val\":50.0}\n",
        "{\"uid\":9999999,\"region\":0,\"os\":0,\"ua\":0,\"phrase\":null,\"val\":10.0}\n",
        "{\"uid\":null,\"region\":1,\"os\":1,\"ua\":1,\"phrase\":\"sql\",\"val\":5.0}\n",
    );
    db.custom_tables()
        .insert_json_each_row_columnar("events", extra.as_bytes())
        .unwrap();
    for (label, sql) in queries {
        let fast = db.query(sql).unwrap();
        let ref_sql = with_forced_row_fallback(sql);
        let reference = db.query(&ref_sql).unwrap();
        assert_rows_parity(&fast.rows, &reference.rows, &format!("{label}_with_memtable"));
    }

    // Also test bounded-span Int64 COUNT(DISTINCT) (exercises Zone-Map L1/L2 Bitset path
    // for both Q04 ungrouped and Q08/Q19 grouped distinct!).
    db.query(
        "CREATE TABLE bounded_events (
            uid Nullable(Int64),
            region Int64,
            os Int64
        ) ENGINE = MergeTree() ORDER BY region",
    )
    .unwrap();
    let mut b_nd = String::with_capacity(70_000 * 48);
    for i in 0..70_000usize {
        let uid_json = if i % 113 == 0 {
            "null".to_string()
        } else {
            (100_000 + ((i * 29) % 25_000)).to_string()
        };
        b_nd.push_str(&format!(
            "{{\"uid\":{uid_json},\"region\":{},\"os\":{}}}\n",
            i % 10,
            i % 6
        ));
    }
    db.custom_tables()
        .insert_json_each_row_columnar("bounded_events", b_nd.as_bytes())
        .unwrap();
    db.custom_tables().flush_table("bounded_events").unwrap();
    for (label, sql) in [
        ("bounded_q04_all", "SELECT COUNT(DISTINCT uid) AS d FROM bounded_events"),
        (
            "bounded_q04_filt",
            "SELECT COUNT(DISTINCT uid) AS d FROM bounded_events WHERE region >= 4",
        ),
        (
            "bounded_q08_grp",
            "SELECT region, COUNT(*) AS c, COUNT(DISTINCT uid) AS u FROM bounded_events GROUP BY region ORDER BY region ASC",
        ),
        (
            "bounded_q19_2d",
            "SELECT region, os, COUNT(*) AS c, COUNT(DISTINCT uid) AS u FROM bounded_events GROUP BY region, os ORDER BY region ASC, os ASC",
        ),
    ] {
        let fast = db.query(sql).unwrap();
        let reference = db.query(&with_forced_row_fallback(sql)).unwrap();
        assert_rows_parity(&fast.rows, &reference.rows, label);
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_v170_pipelined_vectorized_joins_tpch_all_6_queries_exact_parity() {
    let dir = temp_test_dir("tpch_joins_parity");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    for ddl in [
        "CREATE TABLE region (r_regionkey Int64, r_name String) ENGINE = MergeTree() ORDER BY r_regionkey",
        "CREATE TABLE nation (n_nationkey Int64, n_name String, n_regionkey Int64) ENGINE = MergeTree() ORDER BY n_nationkey",
        "CREATE TABLE supplier (s_suppkey Int64, s_name String, s_nationkey Int64) ENGINE = MergeTree() ORDER BY s_suppkey",
        "CREATE TABLE part (p_partkey Int64, p_brand String, p_type String, p_size Int64, p_container String) ENGINE = MergeTree() ORDER BY p_partkey",
        "CREATE TABLE customer (c_custkey Int64, c_name String, c_nationkey Int64, c_mktsegment String) ENGINE = MergeTree() ORDER BY c_custkey",
        "CREATE TABLE orders (o_orderkey Int64, o_custkey Int64, o_orderdate String, o_orderpriority String, o_shippriority Int64) ENGINE = MergeTree() ORDER BY o_orderkey",
        "CREATE TABLE lineitem (l_orderkey Int64, l_partkey Int64, l_suppkey Int64, l_quantity Int64, l_extendedprice Float64, l_discount Float64, l_returnflag String, l_linestatus String, l_shipdate String, l_commitdate String, l_receiptdate String, l_shipmode String) ENGINE = MergeTree() ORDER BY (l_shipdate, l_orderkey)",
    ] {
        db.query(ddl).unwrap();
    }

    // Populate miniature deterministic TPC-H dataset (40k lineitem rows -> triggers multi-tile parallel probing!).
    let regions = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"];
    let mut r_nd = String::new();
    for (i, r) in regions.iter().enumerate() {
        r_nd.push_str(&format!("{{\"r_regionkey\":{i},\"r_name\":\"{r}\"}}\n"));
    }
    db.custom_tables()
        .insert_json_each_row_columnar("region", r_nd.as_bytes())
        .unwrap();

    let nations = [
        (0, "ALGERIA", 0),
        (1, "BRAZIL", 1),
        (2, "CHINA", 2),
        (3, "INDIA", 2),
        (4, "JAPAN", 2),
        (5, "VIETNAM", 2),
        (6, "GERMANY", 3),
        (7, "FRANCE", 3),
        (8, "EGYPT", 4),
    ];
    let mut n_nd = String::new();
    for (nk, nm, rk) in nations {
        n_nd.push_str(&format!(
            "{{\"n_nationkey\":{nk},\"n_name\":\"{nm}\",\"n_regionkey\":{rk}}}\n"
        ));
    }
    db.custom_tables()
        .insert_json_each_row_columnar("nation", n_nd.as_bytes())
        .unwrap();

    let mut s_nd = String::new();
    for sk in 1..=200usize {
        let nk = sk % nations.len();
        s_nd.push_str(&format!(
            "{{\"s_suppkey\":{sk},\"s_name\":\"Supplier#{sk:04}\",\"s_nationkey\":{nk}}}\n"
        ));
    }
    db.custom_tables()
        .insert_json_each_row_columnar("supplier", s_nd.as_bytes())
        .unwrap();

    let brands = ["Brand#12", "Brand#23", "Brand#34", "Brand#45"];
    let ptypes = [
        "PROMO ANODIZED TIN",
        "PROMO BURNISHED BRASS",
        "STANDARD POLISHED STEEL",
        "SMALL PLATED COPPER",
        "ECONOMY BRUSHED NICKEL",
    ];
    let mut p_nd = String::new();
    for pk in 1..=1_000usize {
        let br = brands[pk % brands.len()];
        let pt = ptypes[pk % ptypes.len()];
        let sz = 1 + (pk % 20);
        p_nd.push_str(&format!(
            "{{\"p_partkey\":{pk},\"p_brand\":\"{br}\",\"p_type\":\"{pt}\",\"p_size\":{sz},\"p_container\":\"SM CASE\"}}\n"
        ));
    }
    db.custom_tables()
        .insert_json_each_row_columnar("part", p_nd.as_bytes())
        .unwrap();

    let segments = ["AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"];
    let mut c_nd = String::new();
    for ck in 1..=1_500usize {
        let nk = (ck * 5 + 1) % nations.len();
        let seg = segments[ck % segments.len()];
        c_nd.push_str(&format!(
            "{{\"c_custkey\":{ck},\"c_name\":\"Customer#{ck:05}\",\"c_nationkey\":{nk},\"c_mktsegment\":\"{seg}\"}}\n"
        ));
    }
    db.custom_tables()
        .insert_json_each_row_columnar("customer", c_nd.as_bytes())
        .unwrap();

    let priorities = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];
    let modes = ["AIR", "REG AIR", "MAIL", "SHIP", "TRUCK", "RAIL"];
    let flags = ["A", "N", "R"];
    let fmt_day = |d: usize| -> String {
        let year = 1993 + (d / 360);
        let rem = d % 360;
        let month = 1 + (rem / 30);
        let day = 1 + (rem % 28);
        format!("{year:04}-{month:02}-{day:02}")
    };

    let mut o_nd = String::with_capacity(10_000 * 90);
    let mut l_nd = String::with_capacity(40_000 * 160);
    for ok in 1..=10_000usize {
        let ck = 1 + ((ok * 13) % 1_500);
        let oday = (ok * 17) % 1_080; // 1993..1995
        let odate = fmt_day(oday);
        let prio = priorities[ok % priorities.len()];
        o_nd.push_str(&format!(
            "{{\"o_orderkey\":{ok},\"o_custkey\":{ck},\"o_orderdate\":\"{odate}\",\"o_orderpriority\":\"{prio}\",\"o_shippriority\":{}}}\n",
            ok % 3
        ));
        for li in 0..4usize {
            let pk = 1 + ((ok * 7 + li * 31) % 1_000);
            let sk = 1 + ((ok * 11 + li * 19) % 200);
            let qty = 1 + ((ok + li * 5) % 25);
            let price = ((qty * 1000) as f64) + ((ok % 97) as f64) * 0.5;
            let disc = ((ok + li) % 10) as f64 * 0.01;
            let rf = flags[(ok + li) % flags.len()];
            let sday = oday + 10 + (li * 15);
            let cday = oday + 25 + (li * 10);
            let rday = sday + 20 + ((ok + li) % 15);
            let sm = modes[(ok + li) % modes.len()];
            l_nd.push_str(&format!(
                "{{\"l_orderkey\":{ok},\"l_partkey\":{pk},\"l_suppkey\":{sk},\"l_quantity\":{qty},\"l_extendedprice\":{price:.2},\"l_discount\":{disc:.2},\"l_returnflag\":\"{rf}\",\"l_linestatus\":\"F\",\"l_shipdate\":\"{}\",\"l_commitdate\":\"{}\",\"l_receiptdate\":\"{}\",\"l_shipmode\":\"{sm}\"}}\n",
                fmt_day(sday),
                fmt_day(cday),
                fmt_day(rday),
            ));
        }
    }
    db.custom_tables()
        .insert_json_each_row_columnar("orders", o_nd.as_bytes())
        .unwrap();
    db.custom_tables()
        .insert_json_each_row_columnar("lineitem", l_nd.as_bytes())
        .unwrap();

    for t in [
        "region", "nation", "supplier", "part", "customer", "orders", "lineitem",
    ] {
        db.custom_tables().flush_table(t).unwrap();
    }

    let tpch_join_queries = [
        (
            "Q03",
            "SELECT l.l_orderkey AS orderkey, SUM(l.l_extendedprice * (1.0 - l.l_discount)) AS revenue, \
             o.o_orderdate AS orderdate, o.o_shippriority AS shippriority \
             FROM customer AS c \
             JOIN orders AS o ON c.c_custkey = o.o_custkey \
             JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey \
             WHERE c.c_mktsegment = 'BUILDING' AND o.o_orderdate < '1995-03-15' AND l.l_shipdate > '1995-03-15' \
             GROUP BY l.l_orderkey, o.o_orderdate, o.o_shippriority \
             ORDER BY revenue DESC, o.o_orderdate ASC, l.l_orderkey ASC LIMIT 10",
        ),
        (
            "Q05",
            "SELECT n.n_name AS nation, SUM(l.l_extendedprice * (1.0 - l.l_discount)) AS revenue \
             FROM customer AS c \
             JOIN orders AS o ON c.c_custkey = o.o_custkey \
             JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey \
             JOIN supplier AS s ON l.l_suppkey = s.s_suppkey \
             JOIN nation AS n ON s.s_nationkey = n.n_nationkey \
             JOIN region AS r ON n.n_regionkey = r.r_regionkey \
             WHERE c.c_nationkey = s.s_nationkey AND r.r_name = 'ASIA' \
               AND o.o_orderdate >= '1994-01-01' AND o.o_orderdate < '1995-01-01' \
             GROUP BY n.n_name ORDER BY revenue DESC, n.n_name ASC",
        ),
        (
            "Q10",
            "SELECT c.c_custkey AS custkey, c.c_name AS cname, \
             SUM(l.l_extendedprice * (1.0 - l.l_discount)) AS revenue, n.n_name AS nation \
             FROM customer AS c \
             JOIN orders AS o ON c.c_custkey = o.o_custkey \
             JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey \
             JOIN nation AS n ON c.c_nationkey = n.n_nationkey \
             WHERE o.o_orderdate >= '1993-10-01' AND o.o_orderdate < '1994-01-01' AND l.l_returnflag = 'R' \
             GROUP BY c.c_custkey, c.c_name, n.n_name \
             ORDER BY revenue DESC, c.c_custkey ASC LIMIT 20",
        ),
        (
            "Q12",
            "SELECT l.l_shipmode AS shipmode, \
             SUM(CASE WHEN o.o_orderpriority = '1-URGENT' OR o.o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END) AS high_line_count, \
             SUM(CASE WHEN o.o_orderpriority <> '1-URGENT' AND o.o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END) AS low_line_count \
             FROM orders AS o JOIN lineitem AS l ON o.o_orderkey = l.l_orderkey \
             WHERE (l.l_shipmode = 'MAIL' OR l.l_shipmode = 'SHIP') \
               AND l.l_commitdate < l.l_receiptdate AND l.l_shipdate < l.l_commitdate \
               AND l.l_receiptdate >= '1994-01-01' AND l.l_receiptdate < '1995-01-01' \
             GROUP BY l.l_shipmode ORDER BY l.l_shipmode ASC",
        ),
        (
            "Q14",
            "SELECT \
             SUM(CASE WHEN p.p_type LIKE 'PROMO%' THEN l.l_extendedprice * (1.0 - l.l_discount) ELSE 0.0 END) AS promo_rev, \
             SUM(l.l_extendedprice * (1.0 - l.l_discount)) AS total_rev \
             FROM lineitem AS l JOIN part AS p ON l.l_partkey = p.p_partkey \
             WHERE l.l_shipdate >= '1995-09-01' AND l.l_shipdate < '1995-10-01'",
        ),
        (
            "Q14_post_agg_pct",
            "SELECT \
             100.0 * SUM(CASE WHEN p.p_type LIKE 'PROMO%' THEN l.l_extendedprice * (1.0 - l.l_discount) ELSE 0.0 END) \
             / SUM(l.l_extendedprice * (1.0 - l.l_discount)) AS promo_pct \
             FROM lineitem AS l JOIN part AS p ON l.l_partkey = p.p_partkey \
             WHERE l.l_shipdate >= '1995-09-01' AND l.l_shipdate < '1995-10-01'",
        ),
        (
            "Q19",
            "SELECT SUM(l.l_extendedprice * (1.0 - l.l_discount)) AS revenue \
             FROM lineitem AS l JOIN part AS p ON p.p_partkey = l.l_partkey \
             WHERE (p.p_brand = 'Brand#12' AND l.l_quantity >= 1 AND l.l_quantity <= 11 \
                    AND p.p_size >= 1 AND p.p_size <= 5 AND (l.l_shipmode = 'AIR' OR l.l_shipmode = 'REG AIR')) \
                OR (p.p_brand = 'Brand#23' AND l.l_quantity >= 10 AND l.l_quantity <= 20 \
                    AND p.p_size >= 1 AND p.p_size <= 10 AND (l.l_shipmode = 'AIR' OR l.l_shipmode = 'REG AIR'))",
        ),
    ];

    for (label, sql) in tpch_join_queries {
        let fast = db.query(sql).unwrap();
        assert!(!fast.rows.is_empty(), "{label} should produce non-empty rows");
        let ref_sql = with_forced_row_fallback(sql);
        let reference = db.query(&ref_sql).unwrap();
        assert_rows_parity(&fast.rows, &reference.rows, label);
    }

    // Also add un-flushed memtable rows to `orders` and `lineitem` and re-check parity!
    let extra_o = "{\"o_orderkey\":10001,\"o_custkey\":2,\"o_orderdate\":\"1994-06-15\",\"o_orderpriority\":\"1-URGENT\",\"o_shippriority\":0}\n";
    let extra_l = "{\"l_orderkey\":10001,\"l_partkey\":1,\"l_suppkey\":2,\"l_quantity\":5,\"l_extendedprice\":9999.50,\"l_discount\":0.05,\"l_returnflag\":\"R\",\"l_linestatus\":\"F\",\"l_shipdate\":\"1995-09-10\",\"l_commitdate\":\"1994-07-01\",\"l_receiptdate\":\"1994-08-01\",\"l_shipmode\":\"MAIL\"}\n";
    db.custom_tables()
        .insert_json_each_row_columnar("orders", extra_o.as_bytes())
        .unwrap();
    db.custom_tables()
        .insert_json_each_row_columnar("lineitem", extra_l.as_bytes())
        .unwrap();

    for (label, sql) in tpch_join_queries {
        let fast = db.query(sql).unwrap();
        let ref_sql = with_forced_row_fallback(sql);
        let reference = db.query(&ref_sql).unwrap();
        assert_rows_parity(&fast.rows, &reference.rows, &format!("{label}_memtable"));
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_v170_pipelined_joins_edge_cases_1_to_many_nulls_empty_lww_and_schema_evo() {
    let dir = temp_test_dir("join_edges");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    // 1. 1-to-many duplicate keys on build side + NULL join keys (`NULL != NULL`) + String join keys + i64 > 2^53!
    db.query(
        "CREATE TABLE dim_dup (k Nullable(Int64), sk Nullable(String), tag String, big Int64) \
         ENGINE = MergeTree() ORDER BY tag",
    )
    .unwrap();
    db.query(
        "CREATE TABLE fact_dup (k Nullable(Int64), sk Nullable(String), amt Float64) \
         ENGINE = MergeTree() ORDER BY amt",
    )
    .unwrap();

    let two53p1: i64 = (1i64 << 53) + 1;
    let dim_nd = format!(
        "{{\"k\":1,\"sk\":\"a\",\"tag\":\"t1\",\"big\":{two53p1}}}\n\
         {{\"k\":1,\"sk\":\"a\",\"tag\":\"t2\",\"big\":{}}}\n\
         {{\"k\":2,\"sk\":\"b\",\"tag\":\"t3\",\"big\":10}}\n\
         {{\"k\":null,\"sk\":null,\"tag\":\"null_row\",\"big\":999}}\n",
        two53p1 + 1
    );
    let fact_nd = concat!(
        "{\"k\":1,\"sk\":\"a\",\"amt\":10.0}\n",
        "{\"k\":1,\"sk\":\"a\",\"amt\":20.0}\n",
        "{\"k\":2,\"sk\":\"b\",\"amt\":30.0}\n",
        "{\"k\":null,\"sk\":null,\"amt\":9999.0}\n",
        "{\"k\":99,\"sk\":\"missing\",\"amt\":500.0}\n",
    );
    db.custom_tables()
        .insert_json_each_row_columnar("dim_dup", dim_nd.as_bytes())
        .unwrap();
    db.custom_tables()
        .insert_json_each_row_columnar("fact_dup", fact_nd.as_bytes())
        .unwrap();
    db.custom_tables().flush_table("dim_dup").unwrap();
    db.custom_tables().flush_table("fact_dup").unwrap();

    for (label, sql) in [
        (
            "many_to_many_int_grouped",
            "SELECT d.tag, COUNT(*) AS c, SUM(f.amt) AS s, MIN(d.big) AS mb, MAX(d.big) AS xb \
             FROM fact_dup AS f JOIN dim_dup AS d ON f.k = d.k \
             GROUP BY d.tag ORDER BY d.tag ASC",
        ),
        (
            "many_to_many_str_key",
            "SELECT d.tag, COUNT(*) AS c, SUM(f.amt) AS s \
             FROM fact_dup AS f JOIN dim_dup AS d ON f.sk = d.sk \
             GROUP BY d.tag ORDER BY d.tag ASC",
        ),
        (
            "empty_match_ungrouped",
            "SELECT COUNT(*) AS c, SUM(f.amt) AS s, AVG(f.amt) AS a \
             FROM fact_dup AS f JOIN dim_dup AS d ON f.k = d.k WHERE d.tag = 'nonexistent'",
        ),
        (
            "empty_match_grouped",
            "SELECT d.tag, COUNT(*) AS c \
             FROM fact_dup AS f JOIN dim_dup AS d ON f.k = d.k WHERE d.tag = 'nonexistent' \
             GROUP BY d.tag",
        ),
        (
            "empty_match_ungrouped_limit0",
            "SELECT COUNT(*) AS c, SUM(f.amt) AS s \
             FROM fact_dup AS f JOIN dim_dup AS d ON f.k = d.k WHERE d.tag = 'nonexistent' LIMIT 0",
        ),
    ] {
        let fast = db.query(sql).unwrap();
        let reference = db.query(&with_forced_row_fallback(sql)).unwrap();
        assert_rows_parity(&fast.rows, &reference.rows, label);
    }

    // 2. ReplacingMergeTree FINAL with un-deduped rows MUST fall back and return deduplicated LWW!
    db.query(
        "CREATE TABLE rmt_dim (id Int64, v Int64, label String) \
         ENGINE = ReplacingMergeTree(v) ORDER BY id",
    )
    .unwrap();
    db.query(
        "CREATE TABLE rmt_fact (id Int64, amt Float64) ENGINE = MergeTree() ORDER BY id",
    )
    .unwrap();
    db.custom_tables()
        .insert_json_each_row_columnar(
            "rmt_dim",
            b"{\"id\":1,\"v\":1,\"label\":\"old\"}\n{\"id\":1,\"v\":2,\"label\":\"new\"}\n",
        )
        .unwrap();
    db.custom_tables().flush_table("rmt_dim").unwrap();
    db.custom_tables()
        .insert_json_each_row_columnar("rmt_fact", b"{\"id\":1,\"amt\":42.0}\n")
        .unwrap();
    db.custom_tables().flush_table("rmt_fact").unwrap();

    let rmt_res = db
        .query(
            "SELECT d.label, SUM(f.amt) AS s \
             FROM rmt_fact AS f JOIN rmt_dim AS d ON f.id = d.id \
             GROUP BY d.label ORDER BY d.label ASC",
        )
        .unwrap();
    assert_eq!(
        rmt_res.rows,
        vec![vec![JsonValue::String("new".into()), JsonValue::Float(42.0)]],
        "ReplacingMergeTree must preserve LWW FINAL deduplication in joins"
    );

    // 3. Schema evolution (ADD COLUMN with default) must preserve exact values in joins!
    db.custom_tables()
        .add_column(
            "dim_dup",
            CustomColDef::new("tier", CustomColType::String)
                .with_default(JsonValue::String("gold".into())),
            AddColumnPosition::Last,
            false,
            None,
            true,
            None,
        )
        .unwrap();
    let evo_sql = "SELECT d.tier, SUM(f.amt) AS s \
                   FROM fact_dup AS f JOIN dim_dup AS d ON f.k = d.k \
                   GROUP BY d.tier ORDER BY d.tier ASC";
    let evo_fast = db.query(evo_sql).unwrap();
    let evo_ref = db.query(&with_forced_row_fallback(evo_sql)).unwrap();
    assert_rows_parity(&evo_fast.rows, &evo_ref.rows, "schema_evolution_add_col_join");
    assert_eq!(evo_fast.rows[0][0], JsonValue::String("gold".into()));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn test_v170_pipelined_joins_rbac_rls_and_tenant_scope_enforcement() {
    let dir = temp_test_dir("join_rbac_rls");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    // Create two roles:
    // 1. `limited_reader`: only allowed `pub_dim`, NOT `secret_fact`!
    let mut allowed = HashSet::new();
    allowed.insert("pub_dim".to_string());
    db.create_role(RoleDef {
        role_name: "limited_reader".into(),
        is_superuser: false,
        can_write: false,
        can_admin: false,
        allowed_tables: allowed,
        api_key: None,
        created_ns: 1,
    })
    .unwrap();

    // 2. `ops_admin`: non-superuser WITH `can_admin = true` (must STILL have table RLS enforced!)
    db.create_role(RoleDef {
        role_name: "ops_admin".into(),
        is_superuser: false,
        can_write: true,
        can_admin: true,
        allowed_tables: HashSet::from(["*".into()]),
        api_key: None,
        created_ns: 1,
    })
    .unwrap();

    // 3. `tenant_a_user`: non-admin tenant user with RLS on tenant = 'tenant_a'
    db.create_role(RoleDef {
        role_name: "tenant_a_user".into(),
        is_superuser: false,
        can_write: false,
        can_admin: false,
        allowed_tables: HashSet::from(["*".into()]),
        api_key: None,
        created_ns: 1,
    })
    .unwrap();

    db.query("CREATE TABLE pub_dim (id Int64, tenant String, grp String) ENGINE = MergeTree() ORDER BY id")
        .unwrap();
    db.query("CREATE TABLE secret_fact (id Int64, tenant String, amt Float64) ENGINE = MergeTree() ORDER BY id")
        .unwrap();

    // Tenant-scoped table belonging to `tenant_b`!
    let mut scoped_schema = CustomTableSchema::new(
        "tenant_b_fact",
        vec![
            CustomColDef::new("id", CustomColType::Int64),
            CustomColDef::new("amt", CustomColType::Float64),
        ],
        CustomTableEngine::MergeTree,
        vec!["id".into()],
    );
    scoped_schema.tenant_scope = Some("tenant_b".into());
    db.custom_tables().create_table(scoped_schema, false).unwrap();

    // Extra-column table for RLS on `__extra`!
    let extra_schema = CustomTableSchema::new(
        "extra_fact",
        vec![
            CustomColDef::new("id", CustomColType::Int64),
            CustomColDef::new("amt", CustomColType::Float64),
        ],
        CustomTableEngine::MergeTree,
        vec!["id".into()],
    )
    .with_allow_extra_columns(true);
    db.custom_tables().create_table(extra_schema, false).unwrap();

    let mut d_rows = Vec::new();
    let mut f_rows = Vec::new();
    let mut b_rows = Vec::new();
    let mut e_rows = Vec::new();
    for (id, d_ten, f_ten, grp, amt) in [
        (1i64, "t1", "t1", "g1", 100.0f64),
        (2i64, "t1", "t2", "g1", 200.0f64), // filtered by secret_fact RLS!
        (3i64, "t2", "t1", "g2", 300.0f64), // filtered by pub_dim RLS!
    ] {
        let mut dr = CustomRow::new();
        dr.insert("id".into(), JsonValue::Int(id));
        dr.insert("tenant".into(), JsonValue::String(d_ten.into()));
        dr.insert("grp".into(), JsonValue::String(grp.into()));
        d_rows.push(dr);

        let mut fr = CustomRow::new();
        fr.insert("id".into(), JsonValue::Int(id));
        fr.insert("tenant".into(), JsonValue::String(f_ten.into()));
        fr.insert("amt".into(), JsonValue::Float(amt));
        f_rows.push(fr);

        let mut br = CustomRow::new();
        br.insert("id".into(), JsonValue::Int(id));
        br.insert("amt".into(), JsonValue::Float(amt));
        b_rows.push(br);

        let mut er = CustomRow::new();
        er.insert("id".into(), JsonValue::Int(id));
        er.insert("amt".into(), JsonValue::Float(amt));
        er.insert("ext_tenant".into(), JsonValue::String(f_ten.into()));
        e_rows.push(er);
    }
    db.custom_tables().insert_rows("pub_dim", d_rows).unwrap();
    db.custom_tables().insert_rows("secret_fact", f_rows).unwrap();
    db.custom_tables().insert_rows("tenant_b_fact", b_rows).unwrap();
    db.custom_tables().insert_rows("extra_fact", e_rows).unwrap();
    for t in ["pub_dim", "secret_fact", "tenant_b_fact", "extra_fact"] {
        db.custom_tables().flush_table(t).unwrap();
    }

    for (pname, tbl, role, col, val) in [
        ("p_dim", "pub_dim", "ops_admin", "tenant", "t1"),
        ("p_fact", "secret_fact", "ops_admin", "tenant", "t1"),
        ("p_extra", "extra_fact", "ops_admin", "ext_tenant", "t1"),
        ("p_ten_a", "spans", "tenant_a_user", "tenant_id", "tenant_a"),
    ] {
        db.create_policy(RlsPolicy {
            policy_name: pname.into(),
            table_name: tbl.into(),
            role_name: role.into(),
            filter_column: col.into(),
            filter_value: val.into(),
            created_ns: 1,
        })
        .unwrap();
    }

    // 1. RBAC: `limited_reader` joining `pub_dim` with forbidden `secret_fact` MUST be denied!
    let denied = db
        .query_as_role(
            "SELECT d.grp, SUM(f.amt) FROM pub_dim AS d JOIN secret_fact AS f ON d.id = f.id GROUP BY d.grp",
            Some("limited_reader"),
        )
        .expect_err("limited_reader must be denied access to secret_fact");
    assert!(
        matches!(denied, DbError::InvalidArgument(ref m) if m.contains("permission denied")),
        "expected permission denied error, got {denied:?}"
    );

    // 2. RLS on declared columns for non-superuser `ops_admin`: must see ONLY id=1 (amt=100.0)!
    let rls_res = db
        .query_as_role(
            "SELECT d.grp, SUM(f.amt) AS s FROM pub_dim AS d JOIN secret_fact AS f ON d.id = f.id GROUP BY d.grp",
            Some("ops_admin"),
        )
        .unwrap();
    assert_eq!(
        rls_res.rows,
        vec![vec![JsonValue::String("g1".into()), JsonValue::Float(100.0)]],
        "ops_admin must see ONLY rows passing BOTH pub_dim and secret_fact RLS"
    );

    // 3. RLS on `__extra` column: must fall back cleanly and filter out id=2 (ext_tenant=t2)!
    let extra_res = db
        .query_as_role(
            "SELECT d.grp, SUM(e.amt) AS s FROM pub_dim AS d JOIN extra_fact AS e ON d.id = e.id GROUP BY d.grp",
            Some("ops_admin"),
        )
        .unwrap();
    assert_eq!(
        extra_res.rows,
        vec![vec![JsonValue::String("g1".into()), JsonValue::Float(100.0)]],
        "ops_admin must see ONLY id=1 when RLS column lives in __extra"
    );

    // 4. Cross-tenant table join: `tenant_a_user` joining `tenant_b_fact` MUST return PermissionDenied!
    let cross_ten = db
        .query_as_role(
            "SELECT d.grp, SUM(b.amt) FROM pub_dim AS d JOIN tenant_b_fact AS b ON d.id = b.id GROUP BY d.grp",
            Some("tenant_a_user"),
        )
        .expect_err("cross-tenant join must return PermissionDenied");
    assert!(
        matches!(cross_ten, DbError::PermissionDenied(_)),
        "expected PermissionDenied for cross-tenant join, got {cross_ten:?}"
    );

    let _ = fs::remove_dir_all(&dir);
}

/// Wave L2b E2E parity test: verifies 100% exact SQL parity between:
/// - **Co-partitioned disjoint segments** (`orders_cp`, `lineitem_cp`, `partsupp_cp`)
/// - **Overlapping non-co-partitioned segments** (`orders_ov`, `lineitem_ov`, `partsupp_ov`)
///
/// Covers all Wave L2b paths: CoPart C1 (`Q03`), CoPart C2 + Late Dim Materialization (`Q10`),
/// CoPart C3 + `DirectU8` Year Folding + `FlatSums` + `DensePairUnique` (`Q09`/`Q12`),
/// CoPart `EXISTS` (`Q04`), CoPart 2-Step L1 `EXISTS + NOT EXISTS` (`Q21`), Disjoint `GROUP BY
/// HAVING` (`Q18`), `Q17` single-pass correlated fusion, `Q11` `HAVING` total-sum fusion +
/// S2-D disjoint single-int probe SUM, and `Q20` semi-join pushdown into `IN (SELECT ...)`.
#[test]
fn test_wave_l2b_copart_vs_non_copart_hyper_join_v2_parity() {
    use trajectdb::storage::custom_tables::{BulkColumnInput, is_disjoint_key_partitioned};

    let dir = temp_test_dir("wave_l2b_copart_parity");
    let db = TrajectDb::open(DbConfig::new(&dir)).unwrap();

    // Small shared dimensions: region, nation, supplier, customer, part.
    db.query("CREATE TABLE region (r_regionkey Int64, r_name String) ENGINE = MergeTree() ORDER BY r_regionkey").unwrap();
    db.query("CREATE TABLE nation (n_nationkey Int64, n_name String, n_regionkey Int64) ENGINE = MergeTree() ORDER BY n_nationkey").unwrap();
    db.query("CREATE TABLE supplier (s_suppkey Int64, s_name String, s_address String, s_nationkey Int64) ENGINE = MergeTree() ORDER BY s_suppkey").unwrap();
    db.query("CREATE TABLE customer (c_custkey Int64, c_name String, c_address String, c_phone String, c_acctbal Float64, c_mktsegment String, c_nationkey Int64, c_comment String) ENGINE = MergeTree() ORDER BY c_custkey").unwrap();
    db.query("CREATE TABLE part (p_partkey Int64, p_name String, p_brand String, p_container String) ENGINE = MergeTree() ORDER BY p_partkey").unwrap();

    // Dual fact/join tables: `_cp` (4 strictly disjoint range shards) vs `_ov` (2 overlapping shards).
    for sfx in ["_cp", "_ov"] {
        db.query(&format!(
            "CREATE TABLE orders{sfx} (o_orderkey Int64, o_custkey Int64, o_orderstatus String, o_totalprice Float64, o_orderdate String, o_orderpriority String, o_shippriority Int64) ENGINE = MergeTree() ORDER BY o_orderkey"
        ))
        .unwrap();
        db.query(&format!(
            "CREATE TABLE lineitem{sfx} (l_orderkey Int64, l_partkey Int64, l_suppkey Int64, l_quantity Float64, l_extendedprice Float64, l_discount Float64, l_returnflag String, l_shipdate String, l_commitdate String, l_receiptdate String, l_shipmode String) ENGINE = MergeTree() ORDER BY l_shipdate"
        ))
        .unwrap();
        db.query(&format!(
            "CREATE TABLE partsupp{sfx} (ps_partkey Int64, ps_suppkey Int64, ps_availqty Int64, ps_supplycost Float64) ENGINE = MergeTree() ORDER BY ps_partkey"
        ))
        .unwrap();
    }

    let store = db.custom_tables();
    store
        .ingest_columnar_segment_no_wal(
            "region",
            2,
            vec![
                ("r_regionkey".into(), BulkColumnInput::Int64 { values: vec![0, 1], null_bm: None }),
                ("r_name".into(), BulkColumnInput::Str { values: vec!["ASIA".into(), "EUROPE".into()], null_bm: None }),
            ],
        )
        .unwrap();
    let n_names = ["INDIA", "SAUDI ARABIA", "GERMANY", "CANADA"];
    store
        .ingest_columnar_segment_no_wal(
            "nation",
            4,
            vec![
                ("n_nationkey".into(), BulkColumnInput::Int64 { values: vec![0, 1, 2, 3], null_bm: None }),
                ("n_name".into(), BulkColumnInput::Str { values: n_names.iter().map(|s| s.to_string()).collect(), null_bm: None }),
                ("n_regionkey".into(), BulkColumnInput::Int64 { values: vec![0, 0, 1, 1], null_bm: None }),
            ],
        )
        .unwrap();

    let n_supps = 40usize;
    store
        .ingest_columnar_segment_no_wal(
            "supplier",
            n_supps,
            vec![
                ("s_suppkey".into(), BulkColumnInput::Int64 { values: (1..=n_supps as i64).collect(), null_bm: None }),
                ("s_name".into(), BulkColumnInput::Str { values: (1..=n_supps).map(|i| format!("Supplier#{i:04}")).collect(), null_bm: None }),
                ("s_address".into(), BulkColumnInput::Str { values: (1..=n_supps).map(|i| format!("Addr_{i}")).collect(), null_bm: None }),
                ("s_nationkey".into(), BulkColumnInput::Int64 { values: (0..n_supps).map(|i| (i % 4) as i64).collect(), null_bm: None }),
            ],
        )
        .unwrap();

    let n_custs = 120usize;
    store
        .ingest_columnar_segment_no_wal(
            "customer",
            n_custs,
            vec![
                ("c_custkey".into(), BulkColumnInput::Int64 { values: (1..=n_custs as i64).collect(), null_bm: None }),
                ("c_name".into(), BulkColumnInput::Str { values: (1..=n_custs).map(|i| format!("Cust#{i:05}")).collect(), null_bm: None }),
                ("c_address".into(), BulkColumnInput::Str { values: (1..=n_custs).map(|i| format!("Street {i} Long Payload")).collect(), null_bm: None }),
                ("c_phone".into(), BulkColumnInput::Str { values: (1..=n_custs).map(|i| format!("{:02}-555-{i:04}", 10 + (i % 20))).collect(), null_bm: None }),
                ("c_acctbal".into(), BulkColumnInput::Float64 { values: (1..=n_custs).map(|i| (i as f64) * 12.5).collect(), null_bm: None }),
                ("c_mktsegment".into(), BulkColumnInput::Str { values: (0..n_custs).map(|i| if i % 3 == 0 { "BUILDING".into() } else { "AUTO".into() }).collect(), null_bm: None }),
                ("c_nationkey".into(), BulkColumnInput::Int64 { values: (0..n_custs).map(|i| (i % 4) as i64).collect(), null_bm: None }),
                ("c_comment".into(), BulkColumnInput::Str { values: (1..=n_custs).map(|i| format!("Deferred comment for customer {i}")).collect(), null_bm: None }),
            ],
        )
        .unwrap();

    let n_parts = 80usize;
    store
        .ingest_columnar_segment_no_wal(
            "part",
            n_parts,
            vec![
                ("p_partkey".into(), BulkColumnInput::Int64 { values: (1..=n_parts as i64).collect(), null_bm: None }),
                ("p_name".into(), BulkColumnInput::Str { values: (0..n_parts).map(|i| if i % 4 == 0 { format!("forest green widget {i}") } else { format!("blue item {i}") }).collect(), null_bm: None }),
                ("p_brand".into(), BulkColumnInput::Str { values: (0..n_parts).map(|i| if i % 5 == 0 { "Brand#23".into() } else { "Brand#11".into() }).collect(), null_bm: None }),
                ("p_container".into(), BulkColumnInput::Str { values: (0..n_parts).map(|i| if i % 5 == 0 { "MED BOX".into() } else { "SM CASE".into() }).collect(), null_bm: None }),
            ],
        )
        .unwrap();

    // Build deterministic datasets for `orders` (60,000 rows so copart `base_rows >= 50_000` fires!),
    // `lineitem` (120,000 rows, 2 per order), and `partsupp` (320 rows).
    let n_orders = 60_000usize;
    let shards = 4usize;
    let per_shard = n_orders / shards;
    let dates = ["1994-03-10", "1994-08-20", "1995-02-15", "1995-06-25", "1996-01-12"];
    let prios = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];
    let modes = ["MAIL", "SHIP", "AIR"];

    let mut all_o = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut all_l = (
        Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(),
        Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(),
    );

    for s in 0..shards {
        let lo = s * per_shard + 1;
        let hi = (s + 1) * per_shard;
        let mut ok_v = Vec::with_capacity(per_shard);
        let mut ck_v = Vec::with_capacity(per_shard);
        let mut st_v = Vec::with_capacity(per_shard);
        let mut tp_v = Vec::with_capacity(per_shard);
        let mut od_v = Vec::with_capacity(per_shard);
        let mut op_v = Vec::with_capacity(per_shard);
        let mut sp_v = Vec::with_capacity(per_shard);

        let mut lok_v = Vec::with_capacity(per_shard * 2);
        let mut lpk_v = Vec::with_capacity(per_shard * 2);
        let mut lsk_v = Vec::with_capacity(per_shard * 2);
        let mut lqt_v = Vec::with_capacity(per_shard * 2);
        let mut lep_v = Vec::with_capacity(per_shard * 2);
        let mut ldc_v = Vec::with_capacity(per_shard * 2);
        let mut lrf_v = Vec::with_capacity(per_shard * 2);
        let mut lsd_v = Vec::with_capacity(per_shard * 2);
        let mut lcd_v = Vec::with_capacity(per_shard * 2);
        let mut lrd_v = Vec::with_capacity(per_shard * 2);
        let mut lsm_v = Vec::with_capacity(per_shard * 2);

        for k in lo..=hi {
            let ki = k as i64;
            let ck = ((k * 7) % n_custs + 1) as i64;
            let st = if k % 2 == 0 { "F" } else { "O" };
            let od = dates[k % dates.len()];
            let op = prios[k % prios.len()];
            let tp = (k % 997) as f64 * 10.0 + 50.0;
            ok_v.push(ki);
            ck_v.push(ck);
            st_v.push(st.to_string());
            tp_v.push(tp);
            od_v.push(od.to_string());
            op_v.push(op.to_string());
            sp_v.push((k % 3) as i64);

            for line in 0..2usize {
                let pk = ((k + line * 13) % n_parts + 1) as i64;
                let supp_idx = ((pk as usize + line) % 4) * 10 + (pk as usize % 10) + 1;
                let sk = ((supp_idx - 1) % n_supps + 1) as i64;
                let qty = if k % 2000 == 0 { 160.0 } else { ((k + line * 7) % 40 + 1) as f64 };
                let ep = qty * 100.0;
                let disc = ((k % 10) as f64) * 0.01;
                let rf = if (k + line) % 3 == 0 { "R" } else { "N" };
                let sd_idx = (k + line) % 3;
                let cd_idx = (sd_idx + 1).min(4);
                let rd_idx = if (k + line) % 3 == 0 { (cd_idx + 1).min(4) } else { cd_idx };
                lok_v.push(ki);
                lpk_v.push(pk);
                lsk_v.push(sk);
                lqt_v.push(qty);
                lep_v.push(ep);
                ldc_v.push(disc);
                lrf_v.push(rf.to_string());
                lsd_v.push(dates[sd_idx].to_string());
                lcd_v.push(dates[cd_idx].to_string());
                lrd_v.push(dates[rd_idx].to_string());
                lsm_v.push(modes[(k + line) % modes.len()].to_string());
            }
        }

        // Ingest strictly disjoint shard `s` into `orders_cp` & `lineitem_cp`.
        store
            .ingest_columnar_segment_no_wal(
                "orders_cp",
                ok_v.len(),
                vec![
                    ("o_orderkey".into(), BulkColumnInput::Int64 { values: ok_v.clone(), null_bm: None }),
                    ("o_custkey".into(), BulkColumnInput::Int64 { values: ck_v.clone(), null_bm: None }),
                    ("o_orderstatus".into(), BulkColumnInput::Str { values: st_v.clone(), null_bm: None }),
                    ("o_totalprice".into(), BulkColumnInput::Float64 { values: tp_v.clone(), null_bm: None }),
                    ("o_orderdate".into(), BulkColumnInput::Str { values: od_v.clone(), null_bm: None }),
                    ("o_orderpriority".into(), BulkColumnInput::Str { values: op_v.clone(), null_bm: None }),
                    ("o_shippriority".into(), BulkColumnInput::Int64 { values: sp_v.clone(), null_bm: None }),
                ],
            )
            .unwrap();
        store
            .ingest_columnar_segment_no_wal(
                "lineitem_cp",
                lok_v.len(),
                vec![
                    ("l_orderkey".into(), BulkColumnInput::Int64 { values: lok_v.clone(), null_bm: None }),
                    ("l_partkey".into(), BulkColumnInput::Int64 { values: lpk_v.clone(), null_bm: None }),
                    ("l_suppkey".into(), BulkColumnInput::Int64 { values: lsk_v.clone(), null_bm: None }),
                    ("l_quantity".into(), BulkColumnInput::Float64 { values: lqt_v.clone(), null_bm: None }),
                    ("l_extendedprice".into(), BulkColumnInput::Float64 { values: lep_v.clone(), null_bm: None }),
                    ("l_discount".into(), BulkColumnInput::Float64 { values: ldc_v.clone(), null_bm: None }),
                    ("l_returnflag".into(), BulkColumnInput::Str { values: lrf_v.clone(), null_bm: None }),
                    ("l_shipdate".into(), BulkColumnInput::Str { values: lsd_v.clone(), null_bm: None }),
                    ("l_commitdate".into(), BulkColumnInput::Str { values: lcd_v.clone(), null_bm: None }),
                    ("l_receiptdate".into(), BulkColumnInput::Str { values: lrd_v.clone(), null_bm: None }),
                    ("l_shipmode".into(), BulkColumnInput::Str { values: lsm_v.clone(), null_bm: None }),
                ],
            )
            .unwrap();

        all_o.0.extend(ok_v); all_o.1.extend(ck_v); all_o.2.extend(st_v);
        all_o.3.extend(tp_v); all_o.4.extend(od_v); all_o.5.extend(op_v); all_o.6.extend(sp_v);
        all_l.0.extend(lok_v); all_l.1.extend(lpk_v); all_l.2.extend(lsk_v);
        all_l.3.extend(lqt_v); all_l.4.extend(lep_v); all_l.5.extend(ldc_v);
        all_l.6.extend(lrf_v); all_l.7.extend(lsd_v); all_l.8.extend(lcd_v);
        all_l.9.extend(lrd_v); all_l.10.extend(lsm_v);
    }

    // Ingest identical rows into `orders_ov` & `lineitem_ov` as 2 OVERLAPPING segments!
    for parity in 0..2usize {
        let o_idx: Vec<usize> = (0..all_o.0.len()).filter(|i| i % 2 == parity).collect();
        store
            .ingest_columnar_segment_no_wal(
                "orders_ov",
                o_idx.len(),
                vec![
                    ("o_orderkey".into(), BulkColumnInput::Int64 { values: o_idx.iter().map(|&i| all_o.0[i]).collect(), null_bm: None }),
                    ("o_custkey".into(), BulkColumnInput::Int64 { values: o_idx.iter().map(|&i| all_o.1[i]).collect(), null_bm: None }),
                    ("o_orderstatus".into(), BulkColumnInput::Str { values: o_idx.iter().map(|&i| all_o.2[i].clone()).collect(), null_bm: None }),
                    ("o_totalprice".into(), BulkColumnInput::Float64 { values: o_idx.iter().map(|&i| all_o.3[i]).collect(), null_bm: None }),
                    ("o_orderdate".into(), BulkColumnInput::Str { values: o_idx.iter().map(|&i| all_o.4[i].clone()).collect(), null_bm: None }),
                    ("o_orderpriority".into(), BulkColumnInput::Str { values: o_idx.iter().map(|&i| all_o.5[i].clone()).collect(), null_bm: None }),
                    ("o_shippriority".into(), BulkColumnInput::Int64 { values: o_idx.iter().map(|&i| all_o.6[i]).collect(), null_bm: None }),
                ],
            )
            .unwrap();
        let l_idx: Vec<usize> = (0..all_l.0.len()).filter(|i| i % 2 == parity).collect();
        store
            .ingest_columnar_segment_no_wal(
                "lineitem_ov",
                l_idx.len(),
                vec![
                    ("l_orderkey".into(), BulkColumnInput::Int64 { values: l_idx.iter().map(|&i| all_l.0[i]).collect(), null_bm: None }),
                    ("l_partkey".into(), BulkColumnInput::Int64 { values: l_idx.iter().map(|&i| all_l.1[i]).collect(), null_bm: None }),
                    ("l_suppkey".into(), BulkColumnInput::Int64 { values: l_idx.iter().map(|&i| all_l.2[i]).collect(), null_bm: None }),
                    ("l_quantity".into(), BulkColumnInput::Float64 { values: l_idx.iter().map(|&i| all_l.3[i]).collect(), null_bm: None }),
                    ("l_extendedprice".into(), BulkColumnInput::Float64 { values: l_idx.iter().map(|&i| all_l.4[i]).collect(), null_bm: None }),
                    ("l_discount".into(), BulkColumnInput::Float64 { values: l_idx.iter().map(|&i| all_l.5[i]).collect(), null_bm: None }),
                    ("l_returnflag".into(), BulkColumnInput::Str { values: l_idx.iter().map(|&i| all_l.6[i].clone()).collect(), null_bm: None }),
                    ("l_shipdate".into(), BulkColumnInput::Str { values: l_idx.iter().map(|&i| all_l.7[i].clone()).collect(), null_bm: None }),
                    ("l_commitdate".into(), BulkColumnInput::Str { values: l_idx.iter().map(|&i| all_l.8[i].clone()).collect(), null_bm: None }),
                    ("l_receiptdate".into(), BulkColumnInput::Str { values: l_idx.iter().map(|&i| all_l.9[i].clone()).collect(), null_bm: None }),
                    ("l_shipmode".into(), BulkColumnInput::Str { values: l_idx.iter().map(|&i| all_l.10[i].clone()).collect(), null_bm: None }),
                ],
            )
            .unwrap();
    }

    // `partsupp_cp` (4 disjoint shards by `ps_partkey`) vs `partsupp_ov` (2 overlapping shards).
    let mut all_ps = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for s in 0..4usize {
        let p_lo = s * 20 + 1;
        let p_hi = (s + 1) * 20;
        let mut pks = Vec::new();
        let mut sks = Vec::new();
        let mut avs = Vec::new();
        let mut scs = Vec::new();
        for pk in p_lo..=p_hi {
            for off in 0..4usize {
                let sk = (off * 10 + (pk % 10) + 1).min(n_supps) as i64;
                pks.push(pk as i64);
                sks.push(sk);
                avs.push(((pk * 17 + off * 31) % 500 + 10) as i64);
                scs.push(((pk + off * 3) as f64) * 2.25);
            }
        }
        store
            .ingest_columnar_segment_no_wal(
                "partsupp_cp",
                pks.len(),
                vec![
                    ("ps_partkey".into(), BulkColumnInput::Int64 { values: pks.clone(), null_bm: None }),
                    ("ps_suppkey".into(), BulkColumnInput::Int64 { values: sks.clone(), null_bm: None }),
                    ("ps_availqty".into(), BulkColumnInput::Int64 { values: avs.clone(), null_bm: None }),
                    ("ps_supplycost".into(), BulkColumnInput::Float64 { values: scs.clone(), null_bm: None }),
                ],
            )
            .unwrap();
        all_ps.0.extend(pks); all_ps.1.extend(sks); all_ps.2.extend(avs); all_ps.3.extend(scs);
    }
    for parity in 0..2usize {
        let idx: Vec<usize> = (0..all_ps.0.len()).filter(|i| i % 2 == parity).collect();
        store
            .ingest_columnar_segment_no_wal(
                "partsupp_ov",
                idx.len(),
                vec![
                    ("ps_partkey".into(), BulkColumnInput::Int64 { values: idx.iter().map(|&i| all_ps.0[i]).collect(), null_bm: None }),
                    ("ps_suppkey".into(), BulkColumnInput::Int64 { values: idx.iter().map(|&i| all_ps.1[i]).collect(), null_bm: None }),
                    ("ps_availqty".into(), BulkColumnInput::Int64 { values: idx.iter().map(|&i| all_ps.2[i]).collect(), null_bm: None }),
                    ("ps_supplycost".into(), BulkColumnInput::Float64 { values: idx.iter().map(|&i| all_ps.3[i]).collect(), null_bm: None }),
                ],
            )
            .unwrap();
    }

    // Verify zone-map partitioning metadata directly!
    assert!(is_disjoint_key_partitioned(
        &store.segment_key_ranges("orders_cp", "o_orderkey").unwrap().unwrap()
    ));
    assert!(is_disjoint_key_partitioned(
        &store.segment_key_ranges("lineitem_cp", "l_orderkey").unwrap().unwrap()
    ));
    assert!(is_disjoint_key_partitioned(
        &store.segment_key_ranges("partsupp_cp", "ps_partkey").unwrap().unwrap()
    ));
    assert!(!is_disjoint_key_partitioned(
        &store.segment_key_ranges("orders_ov", "o_orderkey").unwrap().unwrap()
    ));
    assert!(!is_disjoint_key_partitioned(
        &store.segment_key_ranges("lineitem_ov", "l_orderkey").unwrap().unwrap()
    ));
    assert!(!is_disjoint_key_partitioned(
        &store.segment_key_ranges("partsupp_ov", "ps_partkey").unwrap().unwrap()
    ));

    let queries: Vec<(&str, &str)> = vec![
        (
            "Q03_copart_C1_topk",
            "SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate, o_shippriority
             FROM customer, orders{SFX}, lineitem{SFX}
             WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey
               AND o_orderdate < '1995-03-15' AND l_shipdate > '1994-05-01'
             GROUP BY l_orderkey, o_orderdate, o_shippriority
             ORDER BY revenue DESC, o_orderdate, l_orderkey LIMIT 10",
        ),
        (
            "Q04_copart_exists",
            "SELECT o_orderpriority, COUNT(*) AS order_count
             FROM orders{SFX}
             WHERE o_orderdate >= '1994-03-01' AND o_orderdate < '1995-07-01'
               AND EXISTS (SELECT * FROM lineitem{SFX} WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate)
             GROUP BY o_orderpriority ORDER BY o_orderpriority",
        ),
        (
            "Q09_copart_C3_directu8_flatsums_paircsr",
            "SELECT nation, o_year, SUM(amount) AS sum_profit
             FROM (
               SELECT n_name AS nation, EXTRACT(YEAR FROM o_orderdate) AS o_year,
                      l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
               FROM part, supplier, lineitem{SFX}, partsupp{SFX}, orders{SFX}, nation
               WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey
                 AND p_partkey = l_partkey AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey
                 AND p_name LIKE '%green%'
             ) AS profit
             GROUP BY nation, o_year ORDER BY nation, o_year DESC",
        ),
        (
            "Q10_copart_C2_late_dim_mat",
            "SELECT c_custkey, c_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue,
                    c_acctbal, n_name, c_address, c_phone, c_comment
             FROM customer, orders{SFX}, lineitem{SFX}, nation
             WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate >= '1994-03-01'
               AND o_orderdate < '1995-07-01' AND l_returnflag = 'R' AND c_nationkey = n_nationkey
             GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
             ORDER BY revenue DESC, c_custkey LIMIT 10",
        ),
        (
            "Q11_having_total_sum_and_S2D_disjoint",
            "SELECT ps_partkey, SUM(ps_supplycost * ps_availqty) AS val
             FROM partsupp{SFX}, supplier, nation
             WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY'
             GROUP BY ps_partkey
             HAVING SUM(ps_supplycost * ps_availqty) > (
               SELECT SUM(ps_supplycost * ps_availqty) * 0.05
               FROM partsupp{SFX}, supplier, nation
               WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY'
             )
             ORDER BY val DESC, ps_partkey",
        ),
        (
            "Q12_copart_C3_case_sum",
            "SELECT l_shipmode,
                    SUM(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END) AS high_cnt,
                    SUM(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END) AS low_cnt
             FROM orders{SFX}, lineitem{SFX}
             WHERE o_orderkey = l_orderkey AND l_shipmode IN ('MAIL', 'SHIP')
               AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate
             GROUP BY l_shipmode ORDER BY l_shipmode",
        ),
        (
            "Q17_single_pass_corr_fusion",
            "SELECT SUM(l_extendedprice) / 7.0 AS avg_yearly
             FROM lineitem{SFX}, part
             WHERE p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container = 'MED BOX'
               AND l_quantity < (SELECT 0.2 * AVG(l_quantity) FROM lineitem{SFX} WHERE l_partkey = p_partkey)",
        ),
        (
            "Q18_disjoint_groupby_having",
            "SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, SUM(l_quantity)
             FROM customer, orders{SFX}, lineitem{SFX}
             WHERE o_orderkey IN (SELECT l_orderkey FROM lineitem{SFX} GROUP BY l_orderkey HAVING SUM(l_quantity) > 300)
               AND c_custkey = o_custkey AND o_orderkey = l_orderkey
             GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
             ORDER BY o_totalprice DESC, o_orderdate, o_orderkey LIMIT 20",
        ),
        (
            "Q20_in_subquery_semi_pushdown",
            "SELECT s_name, s_address
             FROM supplier, nation
             WHERE s_suppkey IN (
               SELECT ps_suppkey FROM partsupp{SFX}
               WHERE ps_partkey IN (SELECT p_partkey FROM part WHERE p_name LIKE 'forest%')
                 AND ps_availqty > (
                   SELECT 0.01 * SUM(l_quantity) FROM lineitem{SFX}
                   WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey
                     AND l_shipdate >= '1994-01-01' AND l_shipdate < '1996-01-01'
                 )
             ) AND s_nationkey = n_nationkey AND n_name = 'CANADA'
             ORDER BY s_name",
        ),
        (
            "Q21_copart_2step_l1_antimatch",
            "SELECT s_name, COUNT(*) AS numwait
             FROM supplier, lineitem{SFX} l1, orders{SFX}, nation
             WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey
               AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate
               AND EXISTS (SELECT * FROM lineitem{SFX} l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey)
               AND NOT EXISTS (SELECT * FROM lineitem{SFX} l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate)
               AND s_nationkey = n_nationkey AND n_name = 'SAUDI ARABIA'
             GROUP BY s_name ORDER BY numwait DESC, s_name LIMIT 20",
        ),
    ];

    for (label, tmpl) in queries {
        let sql_cp = tmpl.replace("{SFX}", "_cp");
        let sql_ov = tmpl.replace("{SFX}", "_ov");
        let res_cp = db.query(&sql_cp).unwrap_or_else(|e| panic!("{label} cp failed: {e}"));
        let res_ov = db.query(&sql_ov).unwrap_or_else(|e| panic!("{label} ov failed: {e}"));
        assert!(
            !res_cp.rows.is_empty(),
            "{label}: expected non-empty result rows to exercise execution paths"
        );
        assert_rows_parity(&res_cp.rows, &res_ov.rows, &format!("{label} cp vs ov"));
    }

    let _ = fs::remove_dir_all(&dir);
}
