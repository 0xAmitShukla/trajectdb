//! Property test: whole-row last-write-wins for spans gives the same visible rows on every
//! write and read path.
//!
//! A seeded generator produces versioned whole-row writes for a set of `(trace_id, span_id)`
//! keys, including delete rows (`is_deleted = true`). Versions are unique per key, so the
//! expected result does not depend on arrival order: each key shows its highest version, or
//! nothing when that version is a delete. Equal-version ties are covered by the unit tests of
//! the merge; they are excluded here because the tie rule depends on arrival.
//!
//! Each seed applies its writes, in a different arrival order and batch split per path, through:
//! - `ingest_spans_lww`, the function Multi-Raft `IngestSpanBatch` entries apply;
//! - the same with a flush after every batch, then a full compaction;
//! - a WAL-shipping follower (`apply_replicated_wal_entries`);
//! - a stateless object-store writer, read back by a read-only stateless reader
//!   (`DbConfig::with_read_only`) and by a second writer-mode node opened on the same prefix;
//!
//! and reads every path with and without `LIMIT`. `TDB_LWW_PROPERTY_SEEDS` raises the number of
//! seeds for a longer run.

use std::path::PathBuf;
use std::sync::Arc;

use trajectdb::codec::json::JsonValue;
use trajectdb::model::ids::{SpanId, TraceId};
use trajectdb::model::span::Span;
use trajectdb::storage::object_store::{InMemoryObjectStore, ObjectStore};
use trajectdb::storage::stateless_ingest::StatelessS3Config;
use trajectdb::{DbConfig, TrajectDb};

const DEFAULT_SEEDS: u64 = 6;
const KEYS: usize = 10;
const MAX_VERSIONS_PER_KEY: u64 = 4;
const START_NS: u64 = 1_760_000_040_000_000_000;

struct TestDir(PathBuf);

impl TestDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir()
            .join(format!("whole_row_lww_{label}_{}", SpanId::new_random().to_hex()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// SplitMix64: small, seedable and identical on every platform.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            let j = self.below(i as u64 + 1) as usize;
            items.swap(i, j);
        }
    }

    /// A non-zero trace id drawn from this generator, so a seed reproduces its keys exactly.
    fn trace_id(&mut self) -> TraceId {
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&self.next_u64().to_be_bytes());
        b[8..].copy_from_slice(&self.next_u64().to_be_bytes());
        b[15] |= 1;
        TraceId(b)
    }

    /// A non-zero span id drawn from this generator.
    fn span_id(&mut self) -> SpanId {
        let mut b = self.next_u64().to_be_bytes();
        b[7] |= 1;
        SpanId(b)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Write {
    key: usize,
    version: u64,
    deleted: bool,
}

struct Case {
    ids: Vec<(TraceId, SpanId)>,
    writes: Vec<Write>,
}

impl Case {
    fn generate(rng: &mut Rng) -> Self {
        // Keys come from the seed as well, so a failing seed reproduces exactly.
        let ids = (0..KEYS).map(|_| (rng.trace_id(), rng.span_id())).collect();
        let mut writes = Vec::new();
        for key in 0..KEYS {
            let count = 1 + rng.below(MAX_VERSIONS_PER_KEY);
            let mut versions: Vec<u64> = (1..=20).collect();
            rng.shuffle(&mut versions);
            for &version in versions.iter().take(count as usize) {
                writes.push(Write {
                    key,
                    version,
                    deleted: rng.below(10) < 3,
                });
            }
        }
        Self { ids, writes }
    }

    fn span(&self, w: Write) -> Span {
        let (trace_id, span_id) = self.ids[w.key];
        let mut sp = Span {
            trace_id,
            span_id,
            name: format!("v{:02}", w.version),
            user_id: format!("k{:02}", w.key),
            cost_usd: w.version as f64,
            start_ns: START_NS,
            end_ns: START_NS + 1_000_000,
            ..Span::default()
        };
        sp.attributes.insert("_version".into(), JsonValue::Int(w.version as i64));
        sp.attributes.insert("is_deleted".into(), JsonValue::Bool(w.deleted));
        sp
    }

    /// The rows every path must show: per key, its highest version unless that is a delete.
    fn expected(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for key in 0..KEYS {
            let winner = self
                .writes
                .iter()
                .filter(|w| w.key == key)
                .max_by_key(|w| w.version)
                .copied();
            if let Some(w) = winner
                && !w.deleted
            {
                out.push((format!("k{:02}", w.key), format!("v{:02}", w.version)));
            }
        }
        out.sort();
        out
    }

    /// The writes in a fresh arrival order, split into batches of 1 to 4 rows.
    fn batches(&self, rng: &mut Rng) -> Vec<Vec<Span>> {
        let mut order = self.writes.clone();
        rng.shuffle(&mut order);
        let mut out = Vec::new();
        let mut i = 0;
        while i < order.len() {
            let len = (1 + rng.below(4) as usize).min(order.len() - i);
            out.push(order[i..i + len].iter().map(|w| self.span(*w)).collect());
            i += len;
        }
        out
    }
}

fn rows_of(db: &TrajectDb, sql: &str) -> Vec<(String, String)> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("`{sql}`: {e}"))
        .rows
        .iter()
        .map(|r| {
            (
                r[0].as_str().unwrap_or_default().to_string(),
                r[1].as_str().unwrap_or_default().to_string(),
            )
        })
        .collect()
}

/// Read `db` in full and with `LIMIT`, and compare with `expected`.
fn check_reads(db: &TrajectDb, expected: &[(String, String)], ctx: &str) {
    let mut all = rows_of(db, "SELECT user_id, name FROM spans");
    all.sort();
    assert_eq!(all, expected, "{ctx}: full read");

    let ordered = rows_of(db, "SELECT user_id, name FROM spans ORDER BY user_id");
    assert_eq!(ordered, expected, "{ctx}: ordered read");

    for limit in [1usize, 3, KEYS] {
        let top = rows_of(
            db,
            &format!("SELECT user_id, name FROM spans ORDER BY user_id LIMIT {limit}"),
        );
        let want: Vec<_> = expected.iter().take(limit).cloned().collect();
        assert_eq!(top, want, "{ctx}: ORDER BY ... LIMIT {limit}");

        // Without ORDER BY any `limit` visible rows may come back, but never a superseded or
        // deleted version.
        let any = rows_of(db, &format!("SELECT user_id, name FROM spans LIMIT {limit}"));
        assert_eq!(any.len(), limit.min(expected.len()), "{ctx}: LIMIT {limit} row count");
        for row in &any {
            assert!(expected.contains(row), "{ctx}: LIMIT {limit} returned {row:?}");
        }
    }
}

fn run_seed(seed: u64) {
    let mut rng = Rng(seed);
    let case = Case::generate(&mut rng);
    let expected = case.expected();
    let ctx = |path: &str| {
        format!("seed {seed}, {path}, keys {:?}, writes {:?}", case.ids, case.writes)
    };

    // Leader: the function Multi-Raft `IngestSpanBatch` entries apply on every replica.
    let leader_dir = TestDir::new("leader");
    let leader = TrajectDb::open(DbConfig::new(&leader_dir.0)).unwrap();
    for batch in case.batches(&mut rng) {
        leader.ingest_spans_lww(batch).unwrap();
    }
    check_reads(&leader, &expected, &ctx("leader"));

    // WAL-shipping follower of that leader.
    let follower_dir = TestDir::new("follower");
    let follower = TrajectDb::open(DbConfig::new(&follower_dir.0)).unwrap();
    follower
        .apply_replicated_wal_entries(leader.wal_entries_since(0, 100_000).unwrap())
        .unwrap();
    check_reads(&follower, &expected, &ctx("WAL follower"));
    drop(follower);
    drop(leader);

    // Versions spread over segments by a flush after every batch, then one full compaction.
    let flushed_dir = TestDir::new("flushed");
    let flushed = TrajectDb::open(DbConfig::new(&flushed_dir.0)).unwrap();
    for batch in case.batches(&mut rng) {
        flushed.ingest_spans_lww(batch).unwrap();
        flushed.flush().unwrap();
    }
    check_reads(&flushed, &expected, &ctx("flushed segments"));
    flushed.compact().unwrap();
    check_reads(&flushed, &expected, &ctx("after compaction"));
    drop(flushed);

    // Stateless writer, read back by a read-only stateless reader and by the writer reopened.
    let stateless_dir = TestDir::new("stateless");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let stateless_cfg = |node: &str| {
        StatelessS3Config::new("lww-property", stateless_dir.0.join(node))
            .with_manifest_poll_ttl_ms(0)
    };
    let open = |node: &str| {
        TrajectDb::open_stateless_s3(Arc::clone(&store), stateless_cfg(node), None).unwrap()
    };
    let writer = open("writer");
    for batch in case.batches(&mut rng) {
        writer.ingest_spans_lww(batch).unwrap();
    }
    check_reads(&writer, &expected, &ctx("stateless writer"));
    // Publish everything before the writer goes away, so the readers below see only the
    // object store.
    writer.flush().unwrap();
    drop(writer);
    let reader = TrajectDb::open(
        DbConfig::new(stateless_dir.0.join("reader"))
            .with_stateless_s3(Arc::clone(&store), stateless_cfg("reader"))
            .with_read_only(true),
    )
    .unwrap();
    assert!(reader.is_read_only());
    check_reads(&reader, &expected, &ctx("read-only stateless reader"));
    drop(reader);
    let reopened = open("writer_reopened");
    check_reads(&reopened, &expected, &ctx("stateless writer reopened"));
}

#[test]
fn whole_row_lww_gives_the_same_rows_on_every_path() {
    let seeds = std::env::var("TDB_LWW_PROPERTY_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_SEEDS);
    for seed in 0..seeds {
        run_seed(0x5EED_0000 + seed);
    }
}

/// The generator itself: unique versions per key, and an expected result that ignores order.
#[test]
fn whole_row_lww_property_generator_is_order_independent() {
    let mut rng = Rng(7);
    let case = Case::generate(&mut rng);
    for key in 0..KEYS {
        let mut versions: Vec<u64> = case
            .writes
            .iter()
            .filter(|w| w.key == key)
            .map(|w| w.version)
            .collect();
        let n = versions.len();
        versions.sort_unstable();
        versions.dedup();
        assert_eq!(versions.len(), n, "versions of key {key} must be unique");
    }
    let mut reversed = Case {
        ids: case.ids.clone(),
        writes: case.writes.clone(),
    };
    reversed.writes.reverse();
    assert_eq!(case.expected(), reversed.expected());

    // The same seed gives the same keys and writes, so a reported seed reproduces a failure.
    let again = Case::generate(&mut Rng(7));
    assert_eq!(again.ids, case.ids, "a seed must reproduce its keys");
    assert_eq!(again.writes, case.writes, "a seed must reproduce its writes");
    let mut distinct = case.ids.clone();
    distinct.sort();
    distinct.dedup();
    assert_eq!(distinct.len(), KEYS, "keys must be distinct");
}

/// The expected rows follow versions, not arrival: a merge in which the last write to arrive
/// wins gives other rows once versions arrive out of order, so a path that merged that way
/// would fail `whole_row_lww_gives_the_same_rows_on_every_path`. This checks the expected
/// result only; it does not run the engine with such a merge.
#[test]
fn whole_row_lww_property_rejects_an_arrival_order_merge() {
    let mut rng = Rng(11);
    let ids = (0..KEYS).map(|_| (rng.trace_id(), rng.span_id())).collect();
    // In arrival order: key 0 is deleted at version 5 before its live version 3 arrives, and
    // key 1 gets version 4 before version 2.
    let case = Case {
        ids,
        writes: vec![
            Write { key: 0, version: 5, deleted: true },
            Write { key: 0, version: 3, deleted: false },
            Write { key: 1, version: 4, deleted: false },
            Write { key: 1, version: 2, deleted: false },
        ],
    };
    let mut last_arrival: Vec<Option<Write>> = vec![None; KEYS];
    for w in &case.writes {
        last_arrival[w.key] = Some(*w);
    }
    let arrival_rows: Vec<(String, String)> = last_arrival
        .iter()
        .flatten()
        .filter(|w| !w.deleted)
        .map(|w| (format!("k{:02}", w.key), format!("v{:02}", w.version)))
        .collect();
    assert_eq!(case.expected(), vec![("k01".to_string(), "v04".to_string())]);
    assert_eq!(
        arrival_rows,
        vec![
            ("k00".to_string(), "v03".to_string()),
            ("k01".to_string(), "v02".to_string()),
        ]
    );
    assert_ne!(arrival_rows, case.expected());
}
