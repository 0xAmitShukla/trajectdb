use std::{fs, path::PathBuf, sync::Arc};
use trajectdb::{
    DbConfig, TrajectDb,
    codec::json::JsonValue,
    model::{
        ids::{SpanId, TraceId},
        span::Span,
    },
    storage::{
        object_store::{InMemoryObjectStore, ObjectStore},
        stateless_ingest::{StatelessDurability, StatelessS3Config},
    },
};

pub const START: u64 = 1_760_000_040_000_001_000;
pub type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

pub struct Fixture {
    pub path: PathBuf,
    pub store: Arc<dyn ObjectStore>,
}

impl Fixture {
    pub fn new() -> Self {
        Self {
            path: std::env::temp_dir()
                .join(format!("traj_views_{}", SpanId::new_random().to_hex())),
            store: Arc::new(InMemoryObjectStore::new()),
        }
    }
    pub fn open(&self, remote: bool, node: &str) -> Result<TrajectDb> {
        let dir = self.path.join(if remote { node } else { "local" });
        let mut cfg = DbConfig::new(&dir);
        if remote {
            let mut s3 = StatelessS3Config::new("views", &dir);
            s3.durability = StatelessDurability::Sync;
            cfg.stateless_s3 = Some((self.store.clone(), s3));
        }
        Ok(TrajectDb::open(cfg)?)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

pub fn span(id: u8, version: i64, cost_usd: f64, deleted: bool) -> Span {
    let mut sp = Span {
        trace_id: TraceId([id; 16]),
        span_id: SpanId([id; 8]),
        model: "gpt-4o".into(),
        name: "llm".into(),
        start_ns: START,
        end_ns: START + 50_000,
        cost_usd,
        ..Default::default()
    };
    sp.attributes
        .insert("_version".into(), JsonValue::Int(version));
    if deleted {
        sp.attributes
            .insert("is_deleted".into(), JsonValue::Bool(true));
    }
    sp
}
