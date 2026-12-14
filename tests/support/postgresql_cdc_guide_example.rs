use std::sync::Arc;
use trajectdb::streaming::pg_cdc::{
    PgCdcErrorPolicy, PgCdcSink, PgMirrorConfig, PgMirrorRunner,
    DEFAULT_PG_CDC_DLQ_TABLE,
};

fn runner(dsn: &str, sink: Arc<dyn PgCdcSink>) -> trajectdb::Result<PgMirrorRunner> {
    let mut cfg = PgMirrorConfig::from_dsn(
        dsn, "demo_slot", "demo_pub", "./demo.pgcd"
    )?;
    cfg.tables = vec!["public.orders".into()];
    cfg.tx_spill_threshold_bytes = Some(32 * 1024 * 1024);
    cfg.max_slot_lag_hard_abort_bytes = Some(4 * 1024 * 1024 * 1024);
    cfg.error_policy = PgCdcErrorPolicy::DeadLetter {
        table_name: DEFAULT_PG_CDC_DLQ_TABLE.into(),
    };
    PgMirrorRunner::new(cfg, sink)
}

fn verify(runner: &PgMirrorRunner, repair: bool) -> trajectdb::Result<()> {
    for report in runner.verify_parity_deep()? {
        if !report.matched {
            eprintln!("Drift on {}.{}", report.schema, report.pg_table);
            if repair {
                runner.heal_table_drift(&report)?;
            }
        }
    }
    Ok(())
}
