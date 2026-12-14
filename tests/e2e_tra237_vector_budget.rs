//! Exercise the real SQL executor with resident and flushed vectors. Set
//! TRAJECTDB_VECTOR_STRESS=1 to use the 50,100 x 1,536 allocation fixture (64 MiB query
//! budget, 128 MiB peak limit). Both sizes run every variant: no `.tivf`, RRF, the
//! `project_id` filter, an RLS role, a `.tivf` with a non-empty memtable, a fully covering
//! `.tivf`, the same `.tivf` plus n more flushed spans (IndexFirst uncovered scan) and LWW
//! dedup. In the stress run each `.tivf` build holds 50,100 x 1,536 f32 item vectors
//! (about 294 MiB) plus the build buffers, outside the measured query peaks.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{fs, time::Instant};
use trajectdb::codec::json::JsonValue;
use trajectdb::security::{RlsPolicy, RoleDef};
use trajectdb::{DbConfig, Span, SpanId, TraceId, TrajectDb};

struct Count;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
#[global_allocator]
static ALLOC: Count = Count;
unsafe impl GlobalAlloc for Count {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let n = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(n, Ordering::Relaxed);
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[test]
fn vector_and_rrf_topk_are_budgeted() {
    let stress = std::env::var_os("TRAJECTDB_VECTOR_STRESS").is_some();
    let (n, dim, hot, limit) = if stress {
        (50000usize, 1536usize, 100usize, 128usize << 20)
    } else {
        (1000, 128, 20, 5 << 20)
    };
    let root = std::env::temp_dir().join(format!("tra237_{}", SpanId::new_random().to_hex()));
    let mut cfg = DbConfig::new(&root);
    cfg.enable_query_cache = false;
    cfg.disable_inmem_secondary_indexes = true;
    cfg.vector_dim = dim;
    cfg.max_query_memory_bytes = if stress { 64 << 20 } else { 3 << 20 };
    let db = TrajectDb::open(cfg).unwrap();
    let make = |i: usize| {
        let mut emb = vec![0f32; dim];
        emb[0] = 1.;
        emb[1] = (i as f32 + 1.) / 100.;
        let mut sp = Span {
            trace_id: TraceId(((i + 1) as u128).to_be_bytes()),
            span_id: SpanId(((i + 1) as u64).to_be_bytes()),
            name: "vector".into(),
            start_ns: 1760000000000000000 + i as u64,
            end_ns: 1760000000000120000,
            output_text: "needle".into(),
            embedding: Some(emb),
            ..Default::default()
        };
        sp.attributes.insert(
            "project_id".into(),
            JsonValue::String(if i.is_multiple_of(2) { "even" } else { "odd" }.into()),
        );
        sp
    };
    for i in (hot..n + hot).step_by(n / 5) {
        db.ingest_spans((i..i + n / 5).map(make).collect()).unwrap();
        db.flush().unwrap();
    }
    db.ingest_spans((0..hot).map(make).collect()).unwrap();
    db.create_role(RoleDef {
        role_name: "even_reader".into(),
        is_superuser: false,
        can_write: false,
        can_admin: false,
        allowed_tables: std::collections::HashSet::from(["spans".into()]),
        api_key: None,
        created_ns: 1,
    })
    .unwrap();
    db.create_policy(RlsPolicy {
        role_name: "even_reader".into(),
        policy_name: "only_even".into(),
        table_name: "spans".into(),
        filter_column: "project_id".into(),
        filter_value: "even".into(),
        created_ns: 1,
    })
    .unwrap();
    let vector = format!("[1{}]", ",0".repeat(dim - 1));
    let check = |rrf: bool, role: Option<&str>, filtered: bool, deleted: bool| {
        let clause = if filtered {
            "WHERE project_id='even'"
        } else {
            ""
        };
        let order = if rrf {
            format!("RRF(BM25_SCORE('needle'), COSINE_DISTANCE(embedding, {vector})) DESC")
        } else {
            "d ASC".to_string()
        };
        let sql = format!(
            "SELECT span_id,COSINE_DISTANCE(embedding,{vector}) AS d FROM spans {clause} ORDER BY {order} LIMIT 10"
        );
        let base = LIVE.load(Ordering::Relaxed);
        PEAK.store(base, Ordering::Relaxed);
        let start = Instant::now();
        let rows = db.query_as_role(&sql, role).unwrap().rows;
        let elapsed = start.elapsed();
        let peak = PEAK.load(Ordering::Relaxed).saturating_sub(base);
        println!(
            "dim={dim} n={} rrf={rrf} role={role:?} filtered={filtered} deleted={deleted} peak={peak} elapsed={elapsed:?}",
            n + hot
        );
        assert_eq!(rows.len(), 10);
        for (j, row) in rows.iter().enumerate() {
            let i = (j + usize::from(deleted)) * if filtered || role.is_some() { 2 } else { 1 };
            assert_eq!(row[0].as_str(), Some(format!("{:016x}", i + 1).as_str()));
            let x = (i + 1) as f64 / 100.;
            let expected = 1. - 1. / (1. + x * x).sqrt();
            assert!((row[1].as_f64().unwrap() - expected).abs() < 1e-5);
        }
        assert!(peak < limit, "retained too many rows: {peak} >= {limit}");
    };
    check(false, None, false, false);
    check(true, None, false, false);
    check(false, None, true, false);
    check(false, Some("even_reader"), false, false);
    check(true, Some("even_reader"), false, false);
    // The `.tivf` variants run at both sizes, so the stress run covers them at 50,000 x 1,536.
    {
        use trajectdb::storage::ivf_vector::{IvfBuildConfig, IvfVectorItem};
        let ivf_items = |rows: std::ops::Range<usize>| {
            rows.map(|i| {
                let sp = make(i);
                IvfVectorItem {
                    trace_id: sp.trace_id,
                    span_id: sp.span_id,
                    vector: sp.embedding.unwrap(),
                    tenant_id: sp.attributes["project_id"].as_str().unwrap().into(),
                }
            })
            .collect::<Vec<_>>()
        };
        // One cluster of 50,100 x 1,536 floats would exceed the per-cluster exact block caps
        // (64M tensor elements, 256 MiB) and fall back to approximate SQ8 distances.
        let opts = IvfBuildConfig {
            dim,
            nlist: if stress { 256 } else { 1 },
            kmeans_iters: 1,
            ..Default::default()
        };
        db.build_ivf_vector_index(&ivf_items(hot..n + hot), &opts).unwrap();
        check(false, None, false, false); // Hot rows absent from IVF, memtable non-empty.
        db.flush().unwrap();
        check(false, None, false, false); // Newly flushed segment not covered.
        db.build_ivf_vector_index(&ivf_items(0..n + hot), &opts).unwrap();
        check(false, None, false, false); // Fully covered index.
        // IndexFirst uncovered scan: n more spans in 5 segments flushed after the covering
        // build, memtable empty. They lie far from the query and lack the BM25 term, so the
        // top 10 of every later check (RRF included) is unchanged.
        let far = |i: usize| {
            let mut sp = make(i);
            sp.output_text = "haystack".into();
            sp
        };
        let extra = n + hot + 1;
        for i in (extra..extra + n).step_by(n / 5) {
            db.ingest_spans((i..i + n / 5).map(far).collect()).unwrap();
            db.flush().unwrap();
        }
        check(false, None, false, false);
    }
    let mut tomb = make(0);
    tomb.attributes.insert("_version".into(), JsonValue::Int(2));
    tomb.attributes
        .insert("is_deleted".into(), JsonValue::Bool(true));
    db.ingest_span(tomb).unwrap();
    check(false, None, false, true);
    check(true, None, false, true);
    if stress {
        // A large two-pass hybrid query must leave the writer lock available.
        let reader = db.clone();
        let sql = format!(
            "SELECT span_id FROM spans ORDER BY RRF(BM25_SCORE('needle'), COSINE_DISTANCE(embedding, {vector})) DESC LIMIT 10"
        );
        let task = std::thread::spawn(move || reader.query(&sql));
        std::thread::sleep(std::time::Duration::from_millis(500));
        assert!(
            !task.is_finished(),
            "increase the fixture to exercise overlap"
        );
        let started = Instant::now();
        db.ingest_span(make(n + hot)).unwrap();
        let write = started.elapsed();
        println!("ingest during query: {write:?}");
        assert_eq!(task.join().unwrap().unwrap().rows.len(), 10);
        assert!(write < std::time::Duration::from_millis(500));
    }
    drop(db);
    // Retained winners must be charged even when the candidate set is small.
    let mut tiny = DbConfig::new(&root);
    tiny.enable_query_cache = false;
    tiny.disable_inmem_secondary_indexes = true;
    tiny.max_query_memory_bytes = 512;
    tiny.vector_dim = dim;
    let db = TrajectDb::open(tiny).unwrap();
    let err = db
        .query(&format!(
            "SELECT span_id FROM spans ORDER BY COSINE_DISTANCE(embedding,{vector}) ASC LIMIT 10"
        ))
        .expect_err("tiny budget must reject vector materialization");
    assert!(err.to_string().contains("max_query_memory_bytes"), "{err}");
    let err_nf = db
        .query(&format!(
            "SELECT span_id FROM spans ORDER BY COSINE_DISTANCE(embedding,{vector}) ASC NULLS FIRST LIMIT 10"
        ))
        .expect_err("tiny budget must also reject NULLS FIRST vector top-k");
    assert!(err_nf.to_string().contains("max_query_memory_bytes"), "{err_nf}");
    drop(db);
    fs::remove_dir_all(root).unwrap();
}
