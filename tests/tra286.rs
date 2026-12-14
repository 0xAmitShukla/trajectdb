//! Measure metadata bytes per DDL, excluding initial provisioning and data files.
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};
use trajectdb::{
    DbConfig, TrajectDb,
    codec::json::JsonValue,
    crypto::aead::{KeyRing, is_aead_envelope},
    model::ids::SpanId,
    storage::{
        custom_tables::{CustomColDef, CustomColType, CustomTableEngine, CustomTableSchema},
        materialized_views::{
            MaterializedViewDef, MvAggregateFunc, MvAggregateSpec, MvGroupKey, MvSourceTable,
        },
    },
};
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn seed(dir: &Path, n: usize, ring: Option<&KeyRing>) -> Result {
    // Create old-format catalog fixtures directly to avoid quadratic setup
    // writes on an unpatched binary. The measured actions all use SQL.
    let tables = (1..=n)
        .map(|i| {
            CustomTableSchema::new(
                format!("t_{i}"),
                vec![
                    CustomColDef::new("id", CustomColType::UInt64),
                    CustomColDef::new("v", CustomColType::String),
                ],
                CustomTableEngine::MergeTree,
                vec!["id".into()],
            )
            .to_json()
        })
        .collect();
    let views = (1..=n)
        .map(|i| {
            MaterializedViewDef::new(
                format!("view_{i}"),
                MvSourceTable::Spans,
                None,
                vec![MvGroupKey::Column("model".into())],
                None,
                vec![MvAggregateSpec::new("n", MvAggregateFunc::Count, "")],
            )
            .to_json()
        })
        .collect();
    fs::create_dir_all(dir.join("custom_tables"))?;
    for (path, version, key, entries, aad) in [
        (
            "custom_tables/catalog.json",
            2,
            "tables",
            tables,
            b"ct:catalog:v1".as_slice(),
        ),
        (
            "mv_catalog.json",
            1,
            "views",
            views,
            b"trajectdb:mv:catalog".as_slice(),
        ),
    ] {
        let data = JsonValue::Object(
            [
                ("version".into(), JsonValue::Int(version)),
                (key.into(), JsonValue::Array(entries)),
            ]
            .into(),
        )
        .to_canonical_string()
        .into_bytes();
        let bytes = if let Some(kr) = ring {
            kr.encrypt(aad, &data)?
        } else {
            data
        };
        fs::write(dir.join(path), bytes)?;
    }
    Ok(())
}
fn identity(path: &Path, bytes: Vec<u8>) -> Result<(Vec<u8>, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok((bytes, fs::metadata(path)?.ino()))
    }
    #[cfg(not(unix))]
    {
        Ok((bytes, 0))
    }
}
fn metadata(dir: &Path, encrypted: bool) -> Result<BTreeMap<PathBuf, (Vec<u8>, u64)>> {
    let mut out = BTreeMap::new();
    if !dir.exists() {
        return Ok(out);
    }
    for file in fs::read_dir(dir)? {
        let p = file?.path();
        if p.is_dir() {
            out.extend(metadata(&p, encrypted)?);
        } else if p.extension().is_some_and(|e| e == "ddl" || e == "json") {
            let bytes = fs::read(&p)?;
            if encrypted {
                assert!(is_aead_envelope(&bytes), "plaintext {p:?}");
            }
            out.insert(p.clone(), identity(&p, bytes)?);
        }
    }
    Ok(out)
}
fn sample(n: usize, tde: bool) -> Result<Vec<usize>> {
    let path = Dir(std::env::temp_dir().join(format!("ddl_{}", SpanId::new_random().to_hex())));
    let ring = tde.then(|| KeyRing::new(1, [79; 32]));
    seed(&path.0, n, ring.as_ref())?;
    let open = || {
        let mut cfg = DbConfig::new(&path.0);
        cfg.key_ring = ring.clone();
        TrajectDb::open(cfg)
    };
    let db = open()?;
    assert_eq!(db.custom_tables().list_tables()?.len(), n);
    assert_eq!(db.mv_catalog().list_mvs()?.len(), n);
    db.query("CREATE TABLE r (id UInt64, v String) ENGINE = ReplacingMergeTree ORDER BY id")?;
    db.query("INSERT INTO r VALUES (1, 'a')")?;
    db.query("INSERT INTO t_2 VALUES (2, 'kept')")?;
    db.query("FLUSH")?;
    let snapshot = || -> Result<BTreeMap<PathBuf, (Vec<u8>, u64)>> {
        let mut all = metadata(&path.0.join("custom_tables"), tde)?;
        all.extend(metadata(&path.0.join("mv_states"), tde)?);
        let p = path.0.join("mv_catalog.json");
        let bytes = fs::read(&p)?;
        if tde {
            assert!(is_aead_envelope(&bytes));
        }
        all.insert(p.clone(), identity(&p, bytes)?);
        Ok(all)
    };
    let mut sizes = vec![];
    let mut prev = snapshot()?;
    for stmt in [
        "CREATE TABLE newest (id UInt64) ENGINE = MergeTree ORDER BY id",
        "ALTER TABLE t_1 ADD COLUMN w String",
        "DROP TABLE newest",
        "RENAME TABLE t_2 TO renamed",
        "TRUNCATE TABLE t_3",
        "ALTER TABLE t_4 MODIFY TTL id + INTERVAL 30 DAY DELETE",
        "UPDATE r SET v = 'b' WHERE id = 1",
        "CREATE MATERIALIZED VIEW sample_view ENGINE = AggregatingMergeTree() ORDER BY model AS SELECT model,countState() AS n FROM spans GROUP BY model",
        "DROP MATERIALIZED VIEW sample_view",
    ] {
        db.query(stmt)?;
        let after = snapshot()?;
        let changed = after
            .iter()
            .filter(|(p, b)| prev.get(*p) != Some(*b))
            .map(|(_, b)| b.0.len())
            .sum::<usize>();
        println!("n={n} tde={tde} bytes={changed} sql={stmt}");
        assert!(changed > 0, "unmeasured write: {stmt}");
        sizes.push(changed);
        prev = after;
    }
    let names = db.custom_tables().list_tables()?;
    let defs = db.mv_catalog().list_mvs()?;
    drop(db);
    let db = open()?;
    assert_eq!(db.custom_tables().list_tables()?, names);
    assert_eq!(db.mv_catalog().list_mvs()?, defs);
    assert_eq!(defs.len(), n);
    assert_eq!(names.len(), n + 1);
    assert!(
        db.custom_tables()
            .describe_table("t_1")?
            .columns
            .iter()
            .any(|c| c.name == "w")
    );
    for name in ["newest", "t_2"] {
        assert!(db.custom_tables().describe_table(name).is_err());
    }
    for (table, value) in [("renamed", "kept"), ("r", "b")] {
        let rows = db.query(&format!("SELECT v FROM {table}"))?.rows;
        assert_eq!(rows, vec![vec![JsonValue::String(value.into())]]);
    }
    Ok(sizes)
}
fn compare(encrypted: bool) -> Result {
    let small = sample(10, encrypted)?;
    let big = sample(2000, encrypted)?;
    assert!(
        small.iter().zip(&big).all(|(a, b)| *b <= 2 * a),
        "10={small:?} 2000={big:?}"
    );
    Ok(())
}
#[test]
fn plaintext() -> Result {
    compare(false)
}
#[test]
fn encrypted() -> Result {
    compare(true)
}

#[test]
fn committed_catalog_deltas_reject_plaintext_and_torn_temps_are_ignored() -> Result {
    let path = Dir(std::env::temp_dir().join(format!("ddl_{}", SpanId::new_random().to_hex())));
    let open = || {
        let mut cfg = DbConfig::new(&path.0);
        cfg.key_ring = Some(KeyRing::new(1, [17; 32]));
        TrajectDb::open(cfg)
    };
    {
        let db = open()?;
        for i in 0..3 {
            db.query(&format!(
                "CREATE TABLE tab_{i} (id UInt64) ENGINE = MergeTree ORDER BY id"
            ))?;
            db.query(&format!("CREATE MATERIALIZED VIEW mvc_{i} ENGINE = AggregatingMergeTree() ORDER BY model AS SELECT model,countState() AS n FROM spans GROUP BY model"))?;
        }
    }
    for area in ["custom_tables", "mv_states"] {
        let dir = path.0.join(area);
        let entries = fs::read_dir(&dir)?
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "ddl"))
            .collect::<Vec<_>>();
        assert_eq!(entries.len(), 2);
        let a = fs::read(&entries[0])?;
        let b = fs::read(&entries[1])?;
        assert!(is_aead_envelope(&a) && is_aead_envelope(&b));
        fs::write(&entries[0], b"{}")?;
        assert!(open().is_err());
        fs::write(&entries[0], &b)?;
        assert!(open().is_err());
        fs::write(&entries[0], &a)?;
        fs::write(dir.join(".views-999.ddl.tmp.1.2"), b"{")?;
        let db = open()?;
        assert_eq!(db.custom_tables().list_tables()?.len(), 3);
        assert_eq!(db.mv_catalog().list_mvs()?.len(), 3);
    }
    Ok(())
}
