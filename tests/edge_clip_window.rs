use trajectdb::codec::{base64::base64_decode, json};
use trajectdb::edge::TrajectEdgeDb;
use trajectdb::edge_flight_recorder::decode_clip_bundle;

const POLICY: &str = r#"{"policy_id":"repro","version":1,"fleet_id":"f","vehicle_or_node_id":"r1",
    "max_ring_bytes":131072,"max_ring_duration_ms":30000,"rules":[{"rule_id":"p0_override",
    "priority":0,"pre_trigger_ms":2000,"post_trigger_ms":5000,"cooldown_ms":100,
    "max_clips_per_hour":60,"condition":{"type":"human_steering_override","min_torque_nm":4.0}}]}"#;

fn frame(db: &mut TrajectEdgeDb, ts: i64) {
    db.flight_ingest_frame_json(&format!(
        r#"{{"timestamp_ms":{ts},"modality":"imu","payload_text":"x"}}"#
    ))
    .unwrap();
}

fn armed() -> TrajectEdgeDb {
    let mut db = TrajectEdgeDb::new();
    db.deploy_flight_trigger_policy_json(POLICY).unwrap();
    frame(&mut db, 9000);
    let trigger = db.flight_ingest_frame_json(r#"{"timestamp_ms":10000,"modality":"can_bus","payload_text":"override","metrics":{"steering_torque_nm":7.2}}"#).unwrap();
    assert!(trigger.contains(r#""triggered":true"#));
    frame(&mut db, 10200);
    db
}

fn assert_window(db: &mut TrajectEdgeDb, end: i64, frames: &[i64]) {
    let raw = db.flight_drain_upload_batch_json(1024 * 1024).unwrap();
    let drained = json::parse(&raw).unwrap();
    assert_eq!(drained.get("clip_count").unwrap().as_i64(), Some(1));
    let clip = drained.get("clips").unwrap().get_index(0).unwrap();
    let bytes = base64_decode(clip.get("tdfr_b64").unwrap().as_str().unwrap()).unwrap();
    let decoded = decode_clip_bundle(&bytes, "f", "r1", None).unwrap();
    assert_eq!(decoded.window_start_ms, 8000);
    assert_eq!(decoded.window_end_ms, end);
    assert_eq!(clip.get("window_end_ms").unwrap().as_i64(), Some(end));
    assert_eq!(
        clip.get("frame_count").unwrap().as_i64(),
        Some(frames.len() as i64)
    );
    assert_eq!(
        decoded
            .frames
            .iter()
            .map(|f| f.timestamp_ms)
            .collect::<Vec<_>>(),
        frames
    );
}

#[test]
fn shutdown_reports_the_real_end_in_json_and_tdfr() {
    let mut db = armed();
    assert_eq!(db.flight_flush_clips().unwrap(), 1);
    for ts in (11000..=15000).step_by(1000) {
        frame(&mut db, ts);
    }
    assert_window(&mut db, 10200, &[9000, 10000, 10200]);
}

#[test]
fn complete_clip_includes_endpoint() {
    let mut db = armed();
    for ts in (11000..=15000).step_by(1000) {
        frame(&mut db, ts);
    }
    assert_window(
        &mut db,
        15000,
        &[9000, 10000, 10200, 11000, 12000, 13000, 14000, 15000],
    );
}

#[test]
fn periodic_timer_preserves_post_trigger_frames_in_decoded_tdfr() {
    const ROS2_POLICY: &str = r#"{"policy_id":"ros2-timer","version":1,"fleet_id":"f","vehicle_or_node_id":"r1",
        "max_ring_bytes":131072,"max_ring_duration_ms":20000,"rules":[{"rule_id":"p0_disengage",
        "priority":0,"pre_trigger_ms":3000,"post_trigger_ms":1000,"cooldown_ms":200,
        "max_clips_per_hour":60,"condition":{"type":"human_steering_override","min_torque_nm":4.5}}]}"#;
    let mut db = TrajectEdgeDb::new();
    db.deploy_flight_trigger_policy_json(ROS2_POLICY).unwrap();
    frame(&mut db, 14000);
    let trig = db
        .flight_ingest_frame_json(
            r#"{"timestamp_ms":15000,"modality":"can_bus","payload_text":"x","metrics":{"steering_torque_nm":7.8}}"#,
        )
        .unwrap();
    assert!(trig.contains(r#""triggered":true"#));
    assert_eq!(db.flight_close_completed_clips(15100).unwrap(), 0);
    for ts in [15200, 15500, 15800, 16000] {
        frame(&mut db, ts);
    }
    let raw = db.flight_drain_upload_batch_json(1024 * 1024).unwrap();
    let drained = json::parse(&raw).unwrap();
    assert_eq!(drained.get("clip_count").unwrap().as_i64(), Some(1));
    let clip = drained.get("clips").unwrap().get_index(0).unwrap();
    assert_eq!(clip.get("frame_count").unwrap().as_i64(), Some(6));
    assert_eq!(clip.get("window_end_ms").unwrap().as_i64(), Some(16000));
    let bytes = base64_decode(clip.get("tdfr_b64").unwrap().as_str().unwrap()).unwrap();
    let decoded = decode_clip_bundle(&bytes, "f", "r1", None).unwrap();
    assert_eq!(decoded.window_end_ms, 16000);
    assert_eq!(
        decoded.frames.iter().map(|f| f.timestamp_ms).collect::<Vec<_>>(),
        vec![14000, 15000, 15200, 15500, 15800, 16000]
    );
}
