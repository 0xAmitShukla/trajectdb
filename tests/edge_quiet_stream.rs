use trajectdb::edge::TrajectEdgeDb;

#[test]
fn elapsed_timer_closes_quiet_stream_at_deadline() {
    let mut db = TrajectEdgeDb::new();
    db.deploy_flight_trigger_policy_json(r#"{"policy_id":"idle","version":1,"rules":[{"rule_id":"steer","priority":0,"pre_trigger_ms":2000,"post_trigger_ms":5000,"condition":{"type":"human_steering_override","min_torque_nm":4.0}}]}"#).unwrap();
    db.flight_ingest_frame_json(r#"{"timestamp_ms":10000,"modality":"can_bus","payload_text":"override","metrics":{"steering_torque_nm":7.2}}"#).unwrap();
    assert_eq!(db.flight_close_completed_clips(14999).unwrap(), 0);
    assert_eq!(db.flight_recorder().pending_clip_count(), 1);
    assert_eq!(db.flight_close_completed_clips(15000).unwrap(), 1);
    let clips = db.flight_recorder_mut().drain_upload_batch(1024 * 1024);
    assert_eq!(clips.len(), 1);
    assert_eq!(clips[0].window_end_ms, 15000);
    let decoded = clips[0].decode(None).unwrap();
    assert_eq!(decoded.window_end_ms, 15000);
    assert_eq!(decoded.frames.len(), 1);
}
