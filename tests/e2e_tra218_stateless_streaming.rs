use std::{
    collections::HashSet,
    fs,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use trajectdb::{
    DbConfig, Result, Span, SpanId, TraceId, TrajectDb,
    codec::json::JsonValue as J,
    storage::{
        object_store::{InMemoryObjectStore, ObjectStore},
        stateless_ingest::StatelessS3Config,
    },
};

#[derive(Default)]
struct Counted {
    store: InMemoryObjectStore,
    seen: Mutex<HashSet<String>>,
    cancel: Arc<AtomicBool>,
    cancel_at: usize,
}
impl Counted {
    fn note(&self, key: &str) {
        if !key.ends_with(".tseg") {
            return;
        }
        let mut keys = self.seen.lock().unwrap();
        keys.insert(key.to_owned());
        if keys.len() == self.cancel_at {
            self.cancel.store(true, Ordering::SeqCst);
        }
    }
}
impl ObjectStore for Counted {
    fn put(&self, k: &str, d: &[u8]) -> Result<()> {
        self.store.put(k, d)
    }
    fn put_if_none_match(&self, k: &str, d: &[u8]) -> Result<bool> {
        self.store.put_if_none_match(k, d)
    }
    fn get(&self, k: &str) -> Result<Vec<u8>> {
        self.note(k);
        self.store.get(k)
    }
    fn get_range(&self, k: &str, a: u64, b: u64) -> Result<Vec<u8>> {
        self.note(k);
        self.store.get_range(k, a, b)
    }
    fn exists(&self, k: &str) -> Result<bool> {
        self.store.exists(k)
    }
    fn delete(&self, k: &str) -> Result<()> {
        self.store.delete(k)
    }
    fn list(&self, k: &str) -> Result<Vec<String>> {
        self.store.list(k)
    }
}
fn sample(i: u64) -> Span {
    Span {
        trace_id: TraceId::new_random(),
        span_id: SpanId::new_random(),
        name: format!("s{i}"),
        model: if i.is_multiple_of(2) { "gpt-4o" } else { "other" }.into(),
        start_ns: i + 10,
        end_ns: i + 20,
        ..Default::default()
    }
}
fn run(cancel_at: usize, segments: usize, rows: u64, test: impl FnOnce(&TrajectDb, &Counted)) {
    let dir = std::env::temp_dir().join(SpanId::new_random().to_hex());
    let store = Arc::new(Counted {
        cancel_at,
        ..Default::default()
    });
    let cfg = StatelessS3Config::new("lake", dir.join("cache")).with_manifest_poll_ttl_ms(0);
    let mut dbcfg = DbConfig::new(dir.join("db")).with_stateless_s3(store.clone(), cfg);
    dbcfg.max_query_memory_bytes = 2 * 1024 * 1024;
    let db = TrajectDb::open(dbcfg).unwrap();
    let engine = db.stateless_s3().unwrap();
    for i in 0..segments as u64 {
        engine
            .ingest((0..rows).map(|j| sample(i * rows + j)).collect())
            .unwrap();
    }
    assert_eq!(engine.list_active_segments().unwrap().len(), segments);
    test(&db, &store);
    drop(db);
    fs::remove_dir_all(dir).unwrap();
}
#[test]
fn top_k_filters_before_retaining_rows_and_charges_unbounded_results() {
    run(0, 20, 256, |db, _| {
        let data=db.query("SELECT trace_id, name, duration_ms FROM spans WHERE model = 'gpt-4o' ORDER BY start_ns DESC LIMIT 50").unwrap();
        assert_eq!(data.rows.len(), 50);
        for (i, r) in data.rows.iter().enumerate() {
            assert_eq!(r[1].as_str().unwrap(), format!("s{}", 5118 - 2 * i));
        }
        let data = db
            .query(
                "SELECT name FROM spans WHERE model='other' ORDER BY start_ns ASC LIMIT 3 OFFSET 4",
            )
            .unwrap();
        assert_eq!(
            data.rows
                .iter()
                .map(|v| v[0].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["s9", "s11", "s13"]
        );
        let err = db
            .query("SELECT trace_id,output_text FROM spans")
            .unwrap_err();
        assert!(err.to_string().contains("max_query_memory_bytes"), "{err}");
    });
}
#[test]
fn unordered_limit_reads_at_most_two_segments() {
    run(0, 20, 128, |db, store| {
        assert_eq!(
            db.query("SELECT trace_id FROM spans LIMIT 50")
                .unwrap()
                .rows
                .len(),
            50
        );
        let touched = store.seen.lock().unwrap().len();
        eprintln!("LIMIT 50 touched {touched} segments");
        assert!((1..=2).contains(&touched));
    });
}
#[test]
fn cancellation_stops_fetching_before_the_fourth_segment() {
    run(3, 20, 128, |db, store| {
        let e = db
            .query_with_cancel(
                "SELECT name FROM spans ORDER BY start_ns DESC LIMIT 5",
                None,
                "stream-test",
                Some(store.cancel.clone()),
            )
            .unwrap_err();
        assert!(e.to_string().contains("cancel"), "{e}");
        let touched = store.seen.lock().unwrap().len();
        eprintln!("cancel on third segment touched {touched} segments");
        assert!((3..=4).contains(&touched));
    });
}
/// SQL `PROVE TRACE` scans the bucket on a stateless server: without TENANT to resolve the
/// trace's tenant, with TENANT to collect that tenant's traces. Both scans must run under the
/// statement's own context, so KILL QUERY (the cancel flag) stops them part way instead of
/// after every segment has been fetched.
#[test]
fn prove_trace_scans_obey_the_statement_cancel_flag() {
    for tenant_clause in ["", " TENANT 'default'"] {
        run(3, 20, 128, |db, store| {
            let sql = format!(
                "PROVE TRACE '{}'{tenant_clause}",
                TraceId::new_random().to_hex()
            );
            let e = db
                .query_with_cancel(&sql, None, "prove-cancel", Some(store.cancel.clone()))
                .unwrap_err();
            assert!(e.to_string().contains("cancel"), "{sql}: {e}");
            let touched = store.seen.lock().unwrap().len();
            eprintln!("{sql}: cancel on third segment touched {touched} segments");
            assert!((3..=4).contains(&touched), "{sql} touched {touched} segments");
        });
    }
}

#[test]
fn version_and_delete_outside_time_window_suppress_older_hits() {
    run(0, 0, 0, |db, _| {
        let mut a = sample(10);
        let mut b = sample(20);
        let c = sample(30);
        let eng = db.stateless_s3().unwrap();
        eng.ingest(vec![a.clone(), b.clone(), c.clone()]).unwrap();
        a.start_ns = 1;
        a.name = "moved".into();
        a.attributes.insert("_version".into(), J::Int(2));
        b.start_ns = 2;
        b.attributes.insert("is_deleted".into(), J::Int(1));
        eng.ingest(vec![a.clone(), b]).unwrap();
        let names = |sql| {
            db.query(sql)
                .unwrap()
                .rows
                .into_iter()
                .map(|r| r[0].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            names("SELECT name FROM spans ORDER BY start_ns LIMIT 5"),
            ["moved", "s30"]
        );
        assert_eq!(
            names("SELECT name FROM spans WHERE start_ns>=10 ORDER BY start_ns DESC LIMIT 5"),
            ["s30"]
        );
        assert_eq!(
            names("SELECT name FROM spans WHERE name='s10' LIMIT 5"),
            Vec::<String>::new()
        );
        assert_eq!(
            names(&format!(
                "SELECT name FROM spans WHERE trace_id='{}'",
                a.trace_id.to_hex()
            )),
            ["moved"]
        );
    });
}

#[test]
fn inline_attributes_count_toward_budget_but_filtered_rows_release_it() {
    run(0, 0, 0, |db, _| {
        let eng = db.stateless_s3().unwrap();
        for i in 0..20 {
            let mut sp = sample(i);
            sp.attributes
                .insert("body".into(), J::String("x".repeat(160 * 1024)));
            eng.ingest(vec![sp]).unwrap();
        }
        let page=db.query("SELECT name, start_ns + 5 AS z FROM spans WHERE model='gpt-4o' ORDER BY z ASC LIMIT 2 OFFSET 2").unwrap();
        assert_eq!(
            page.rows
                .iter()
                .map(|r| r[0].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["s4", "s6"]
        );
        let err = db.query("SELECT name FROM spans").unwrap_err();
        assert!(err.to_string().contains("max_query_memory_bytes"), "{err}");
    });
}

#[test]
fn wildcard_limit_page_uses_full_span_catalog() {
    run(0, 0, 0, |db, _| {
        let parent = sample(1);
        let mut child = sample(2);
        child.trace_id = parent.trace_id;
        child.parent_span_id = Some(parent.span_id);
        db.stateless_s3()
            .unwrap()
            .ingest(vec![parent.clone(), child.clone()])
            .unwrap();
        let page = db
            .query("SELECT * FROM spans ORDER BY start_ns LIMIT 5")
            .unwrap();
        let col = |name: &str| {
            page.columns
                .iter()
                .position(|c| c == name)
                .unwrap_or_else(|| panic!("{name} missing from {:?}", page.columns))
        };
        let (span_id, parent_span_id, start_ns) = (col("span_id"), col("parent_span_id"), col("start_ns"));
        col("end_ns");
        let row = page
            .rows
            .iter()
            .find(|r| r[span_id] == J::String(child.span_id.to_hex()))
            .expect("child row");
        assert_eq!(row[parent_span_id], J::String(parent.span_id.to_hex()));
        assert_eq!(row[start_ns], J::Int(12));
        for name in [
            "trace_id",
            "span_id",
            "kind",
            "name",
            "user_id",
            "model",
            "tool_name",
            "status",
            "duration_ms",
            "input_tokens",
            "output_tokens",
            "cost_usd",
        ] {
            col(name);
        }
    });
}
