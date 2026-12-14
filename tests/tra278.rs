//! Measure only newly installed seen files, not the base WAL or aggregate checkpoint.
use std::{collections::HashSet, fs};
use trajectdb::{
    codec::json::JsonValue,
    model::{
        ids::{SpanId, TraceId},
        span::Span,
    },
    storage::materialized_views::{
        MaterializedViewCatalog as Catalog, MaterializedViewDef, MvAggregateFunc, MvAggregateSpec,
        MvGroupKey, MvSourceTable,
    },
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn batch(start: usize, ver: i64, deleted: bool) -> Vec<Span> {
    (start..start + 1000)
        .map(|i| Span {
            trace_id: TraceId([1; 16]),
            span_id: SpanId(((i + 1) as u64).to_be_bytes()),
            model: "model".into(),
            attributes: [
                ("_version".into(), JsonValue::Int(ver)),
                ("is_deleted".into(), JsonValue::Bool(deleted)),
            ]
            .into(),
            ..Default::default()
        })
        .collect()
}

fn measure(n: usize) -> Result<(u64, u64, u64)> {
    let path = std::env::temp_dir().join(format!("tra278_{}", SpanId::new_random().to_hex()));
    let cat = Catalog::open(&path)?;
    cat.create_mv(
        MaterializedViewDef::new(
            "m",
            MvSourceTable::Spans,
            None,
            vec![MvGroupKey::Column("model".into())],
            None,
            vec![MvAggregateSpec::new("c", MvAggregateFunc::Count, "*")],
        ),
        false,
    )?;
    let mut seen = HashSet::new();
    let (mut total, mut early, mut late) = (0, 0, 0);
    for i in (0..n).step_by(1000) {
        assert_eq!(cat.on_spans_ingested(&batch(i, 1, false))?, 1000);
        let mut written = 0;
        for file in fs::read_dir(path.join("mv_states"))? {
            let f = file?;
            if f.file_name().to_string_lossy().contains(".seen.") && seen.insert(f.file_name()) {
                written += f.metadata()?.len();
            }
        }
        if written > 0 {
            if i + 1000 >= 128_000 && early == 0 {
                early = written;
            }
            if i + 1000 >= 1_936_000 && late == 0 {
                late = written;
            }
            println!("checkpoint rows={} bytes={written}", i + 1000);
        }
        total += written;
    }
    let mut cat = cat;
    for (v, deleted, matched, count) in [
        (2, false, 1000, n),
        (3, true, 1000, n - 1000),
        (3, true, 0, n - 1000),
    ] {
        assert_eq!(cat.on_spans_ingested(&batch(0, v, deleted))?, matched);
        assert_eq!(
            cat.query_mv_rows("m")?[0].values["c"].as_u64(),
            Some(count as u64)
        );
        drop(cat);
        cat = Catalog::open(&path)?;
        assert_eq!(
            cat.query_mv_rows("m")?[0].values["c"].as_u64(),
            Some(count as u64)
        );
        assert_eq!(cat.on_spans_ingested(&batch(0, v, deleted))?, 0);
    }
    drop(cat);
    fs::remove_dir_all(path)?;
    println!(
        "N={n} total={total} early={early} late={late} retry/tombstone/reopen controls passed"
    );
    Ok((total, early, late))
}

#[test]
#[ignore = "2M rows, manual write amplification measurement"]
fn scaling() -> Result {
    let (a, _, _) = measure(200_000)?;
    let (b, early, late) = measure(2_000_000)?;
    assert!(
        early > 0 && late > 0 && late <= 2 * early && b <= 20 * a,
        "B2/B1={b}/{a}, late/early={late}/{early}"
    );
    Ok(())
}

#[test]
fn multiple_spills() -> Result {
    let (total, early, _) = measure(128_000)?;
    assert!(
        early > 0 && early * 10 <= total * 6,
        "total={total}, second spill={early}"
    );
    Ok(())
}
