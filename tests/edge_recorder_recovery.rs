use std::fs;
use std::path::{Path, PathBuf};
use trajectdb::codec::json::{self, JsonValue};
use trajectdb::edge::{EdgeSpan, TrajectEdgeDb};

const POLICY: &str = r#"{"policy_id":"fleet-policy","version":1,"fleet_id":"f","vehicle_or_node_id":"r1","max_ring_bytes":131072,"max_ring_duration_ms":30000,"rules":[{"rule_id":"p0_disengage","priority":0,"pre_trigger_ms":2000,"post_trigger_ms":5000,"cooldown_ms":100,"max_clips_per_hour":60,"condition":{"type":"human_steering_override","min_torque_nm":4.0}}]}"#;
const FRAME: &str = r#"{"timestamp_ms":15000,"modality":"can_bus","payload_text":"robot-sample-canary","metrics":{"steering_torque_nm":7.8}}"#;
struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn temp(name: &str) -> Dir {
    let dir = std::env::temp_dir().join(format!("recorder-{}-{name}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    Dir(dir)
}
fn open(path: &Path, encrypted: bool) -> TrajectEdgeDb {
    if encrypted {
        TrajectEdgeDb::open_persistent_encrypted(path, [111; 32])
    } else {
        TrajectEdgeDb::open_persistent(path)
    }
    .unwrap()
}
fn seed(db: &mut TrajectEdgeDb) {
    db.ingest_span(EdgeSpan {
        trace_id: "t".into(),
        span_id: "sentinel".into(),
        ..Default::default()
    })
    .unwrap();
    db.deploy_flight_trigger_policy_json(POLICY).unwrap();
    rollback(db, POLICY);
    assert!(
        db.flight_ingest_frame_json(FRAME)
            .unwrap()
            .contains(r#""triggered":true"#)
    );
    assert_eq!(db.flight_flush_clips().unwrap(), 1);
    db.sync_wal().unwrap();
}
fn rollback(db: &mut TrajectEdgeDb, policy: &str) {
    assert!(
        db.deploy_flight_trigger_policy_json(policy)
            .unwrap_err()
            .to_string()
            .contains("anti-rollback")
    );
}
fn drain(db: &mut TrajectEdgeDb) -> Vec<JsonValue> {
    json::parse(&db.flight_drain_upload_batch_json(1024 * 1024).unwrap())
        .unwrap()
        .get("clips")
        .unwrap()
        .as_array()
        .unwrap()
        .to_vec()
}
fn one(db: &mut TrajectEdgeDb) -> String {
    let clips = drain(db);
    assert_eq!(clips.len(), 1);
    assert_eq!(clips[0].get("priority").unwrap().as_i64(), Some(0));
    assert_eq!(
        clips[0].get("primary_rule_id").unwrap().as_str(),
        Some("p0_disengage")
    );
    clips[0]
        .get("clip_id")
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned()
}
fn recovery(encrypted: bool, checkpoint: bool) {
    let dir = temp(&format!("{encrypted}-{checkpoint}"));
    let p = dir.0.join("robot.tedge");
    let v2 = POLICY.replace("\"version\":1", "\"version\":2");
    let mut db = open(&p, encrypted);
    seed(&mut db);
    if checkpoint {
        db.checkpoint().unwrap();
    }
    drop(db);
    if encrypted {
        for path in [&p, &TrajectEdgeDb::wal_path_for(&p)] {
            assert!(
                !String::from_utf8_lossy(&fs::read(path).unwrap()).contains("robot-sample-canary")
            );
        }
    }
    let mut db = open(&p, encrypted);
    assert_eq!(db.stats().spans, 1);
    assert_eq!(db.flight_recorder().upload_queue().len(), 1);
    assert_eq!(db.flight_recorder().active_policy().unwrap().version, 1);
    rollback(&mut db, POLICY);
    let id = one(&mut db);
    assert!(drain(&mut db).is_empty());
    db.deploy_flight_trigger_policy_json(&v2).unwrap();
    if checkpoint {
        db.checkpoint().unwrap();
    }
    drop(db);
    let mut db = open(&p, encrypted);
    rollback(&mut db, POLICY);
    rollback(&mut db, &v2);
    assert_eq!(one(&mut db), id);
    assert!(db.flight_ack_clip(&id).unwrap());
    assert!(!db.flight_ack_clip(&id).unwrap());
    if checkpoint {
        db.checkpoint().unwrap();
    }
    drop(db);
    let mut db = open(&p, encrypted);
    assert!(drain(&mut db).is_empty());
    assert_eq!(db.flight_recorder().active_policy().unwrap().version, 2);
    assert!(
        db.flight_ingest_frame_json(FRAME)
            .unwrap()
            .contains(r#""triggered":true"#)
    );
    assert_eq!(db.flight_flush_clips().unwrap(), 1);
}
#[test]
fn plain_wal() {
    recovery(false, false);
}
#[test]
fn plain_snapshot() {
    recovery(false, true);
}
#[test]
fn encrypted_wal() {
    recovery(true, false);
}
#[test]
fn encrypted_snapshot() {
    recovery(true, true);
}

#[test]
fn discover_and_reclaim_without_restart() {
    let dir = temp("retry");
    let p = dir.0.join("robot.tedge");
    let mut db = open(&p, false);
    seed(&mut db);
    let id = one(&mut db);
    let stats = json::parse(&db.flight_recorder_stats_json()).unwrap();
    assert_eq!(
        stats
            .get("in_flight_clip_ids")
            .and_then(|v| v.get_index(0))
            .and_then(JsonValue::as_str),
        Some(id.as_str())
    );
    assert!(db.flight_nack_clip(&id).unwrap());
    assert_eq!(one(&mut db), id);
    drop(db);
    assert_eq!(one(&mut open(&p, false)), id);
}
#[test]
fn ack_and_encryption_controls() {
    let dir = temp("control");
    let p = dir.0.join("robot.tedge");
    let mut db = open(&p, true);
    seed(&mut db);
    let id = one(&mut db);
    assert!(db.flight_ack_clip(&id).unwrap());
    drop(db);
    let wal = fs::read(TrajectEdgeDb::wal_path_for(&p)).unwrap();
    assert!(!wal.is_empty());
    assert!(!String::from_utf8_lossy(&wal).contains("robot-sample-canary"));
    let mut db = open(&p, true);
    assert!(drain(&mut db).is_empty());
    assert_eq!(db.stats().spans, 1);
}

#[test]
fn pinned_policy_and_prior_ids_survive_switches_and_clone() {
    let dir = temp("pin");
    let p = dir.0.join("robot.tedge");
    let mut db = open(&p, true);
    seed(&mut db);
    let other = POLICY.replace("fleet-policy", "another-policy");
    db.deploy_flight_trigger_policy_json(&other).unwrap();
    let mut copy = db.clone();
    rollback(&mut copy, POLICY);
    assert_eq!(one(&mut copy), one(&mut db));
    db.set_flight_policy_hmac_secret(vec![0x4e; 32]).unwrap();
    drop(db);
    let mut db = open(&p, true);
    assert!(db.flight_policy_auth().is_some());
    assert!(db.set_flight_policy_hmac_secret(vec![0x5e; 32]).is_err());
    db.checkpoint().unwrap();
    drop(db);
    let mut db = open(&p, true);
    assert!(db.flight_policy_auth().is_some());
    assert_eq!(
        db.flight_recorder().active_policy().unwrap().policy_id,
        "another-policy"
    );
    assert_eq!(db.flight_recorder().upload_queue().len(), 1);
    // Unsigned version 2 passes anti-rollback, so rejection proves the pinned HMAC check runs.
    let unsigned_v2 = other.replace("\"version\":1", "\"version\":2");
    let err = db
        .deploy_flight_trigger_policy_json(&unsigned_v2)
        .unwrap_err()
        .to_string();
    assert!(
        !err.contains("anti-rollback"),
        "expected HMAC signature rejection, not anti-rollback: {err}"
    );
}

#[test]
fn recorder_resume_writes_clip_bytes_that_were_never_logged() {
    for encrypted in [false, true] {
        let dir = temp(&format!("resume-{encrypted}"));
        let path = dir.0.join("robot.tedge");
        let mut db = open(&path, encrypted);
        db.deploy_flight_trigger_policy_json(POLICY).unwrap();
        db.enable_wal(false);
        db.flight_ingest_frame_json(FRAME).unwrap();
        assert_eq!(db.flight_flush_clips().unwrap(), 1);
        let first = one(&mut db);
        db.enable_wal(true);
        db.flight_ingest_frame_json(&FRAME.replace("15000", "30000")).unwrap();
        assert_eq!(db.flight_flush_clips().unwrap(), 1);
        let second = one(&mut db);
        assert_ne!(first, second);
        drop(db);
        let mut db = open(&path, encrypted);
        let ids: Vec<_> = drain(&mut db)
            .into_iter()
            .map(|clip| clip.get("clip_id").unwrap().as_str().unwrap().to_owned())
            .collect();
        assert_eq!(ids, [second, first]);
        rollback(&mut db, POLICY);
    }
}

#[test]
fn recorder_sync_persists_unlogged_changes_and_saturated_windows() {
    let dir = temp("resume-flush");
    let path = dir.0.join("robot.tedge");
    let mut db = open(&path, false);
    db.enable_wal(false);
    db.deploy_flight_trigger_policy_json(POLICY).unwrap();
    db.flight_ingest_frame_json(FRAME).unwrap();
    assert_eq!(db.flight_flush_clips().unwrap(), 1);
    db.enable_wal(true);
    db.sync_wal().unwrap();
    drop(db);
    let mut db = open(&path, false);
    assert_eq!(db.flight_recorder().upload_queue().len(), 1);
    let latest = FRAME.replace("15000", &i64::MAX.to_string());
    db.flight_ingest_frame_json(&latest).unwrap();
    assert_eq!(db.flight_recorder().upload_queue().len(), 2);
    drop(db);
    let mut db = open(&path, false);
    assert_eq!(drain(&mut db).len(), 2);
}

#[test]
fn critical_clip_preempts_drained_telemetry_across_wal_and_checkpoint() {
    for checkpoint in [false, true] {
        let dir = temp(&format!("preempt-{checkpoint}"));
        let path = dir.0.join("robot.tedge");
        let mut db = open(&path, true);
        let one_clip = POLICY.replace("\"max_ring_bytes\"", "\"max_frozen_clips\":1,\"max_ring_bytes\"");
        let low = one_clip.replace("\"priority\":0", "\"priority\":3");
        db.deploy_flight_trigger_policy_json(&low).unwrap();
        db.flight_ingest_frame_json(FRAME).unwrap();
        assert_eq!(db.flight_flush_clips().unwrap(), 1);
        let p3 = drain(&mut db);
        assert_eq!(p3.len(), 1);
        let p3_id = p3[0].get("clip_id").unwrap().as_str().unwrap();
        let critical = one_clip.replace("\"version\":1", "\"version\":2");
        db.deploy_flight_trigger_policy_json(&critical).unwrap();
        db.flight_ingest_frame_json(&FRAME.replace("15000", "30000")).unwrap();
        assert_eq!(db.flight_flush_clips().unwrap(), 1);
        assert_eq!(db.flight_recorder().upload_queue().stats().evicted_low_priority, 1);
        let p0_id = one(&mut db);
        assert_ne!(p0_id, p3_id);
        assert!(db.flight_ack_clip(p3_id).unwrap(), "a late ACK still belongs to this lease");
        assert!(!db.flight_ack_clip(p3_id).unwrap());
        if checkpoint {
            db.checkpoint().unwrap();
        }
        drop(db);
        let mut db = open(&path, true);
        assert_eq!(one(&mut db), p0_id);
        assert!(db.flight_ack_clip(&p0_id).unwrap());
        drop(db);
        assert!(drain(&mut open(&path, true)).is_empty());
    }
}

#[test]
fn first_ack_or_nack_after_resuming_logs_other_unrecorded_clips() {
    for ack in [true, false] {
        let dir = temp(&format!("resume-ack-{ack}"));
        let path = dir.0.join("robot.tedge");
        let mut db = open(&path, false);
        db.deploy_flight_trigger_policy_json(POLICY).unwrap();
        db.enable_wal(false);
        for ts in ["15000", "30000"] {
            db.flight_ingest_frame_json(&FRAME.replace("15000", ts)).unwrap();
            assert_eq!(db.flight_flush_clips().unwrap(), 1);
        }
        let clips = drain(&mut db);
        assert_eq!(clips.len(), 2);
        let id = clips[0].get("clip_id").unwrap().as_str().unwrap();
        db.enable_wal(true);
        if ack {
            assert!(db.flight_ack_clip(id).unwrap());
        } else {
            assert!(db.flight_nack_clip(id).unwrap());
        }
        drop(db);
        let mut db = open(&path, false);
        let restored = drain(&mut db);
        assert_eq!(restored.len(), if ack { 1 } else { 2 });
        assert_eq!(restored.last().unwrap().get("clip_id"), clips[1].get("clip_id"));
    }
}
