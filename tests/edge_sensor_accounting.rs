use trajectdb::codec::lz4;
use trajectdb::crypto::crc32c::crc32c;
use trajectdb::edge::TrajectEdgeDb;

#[test]
fn resize_and_invalid_sample_preserve_accounting() {
    let mut db = TrajectEdgeDb::new();
    for i in 1..=3 {
        db.ingest_sensor_frame("imu", i, "range", vec![i as f32; 3])
            .unwrap();
    }
    db.set_max_sensor_frames(1);
    for x in [f32::INFINITY, f32::NEG_INFINITY, f32::NAN] {
        assert!(db.ingest_sensor_frame("imu", 4, "range", vec![x]).is_err());
    }
    assert!(
        db.ingest_sensor_frame("imu", 5, "range", vec![0.0; 64 * 1024 * 1024 + 1])
            .is_err()
    );
    let restored = TrajectEdgeDb::from_bytes(&db.to_bytes().unwrap()).unwrap();
    assert_eq!(restored.dedup_stats().sensor_logical_bytes, 12);
    assert_eq!(
        restored.get_sensor_frames(None, None).unwrap()[0].values,
        [3.; 3]
    );
}

#[test]
fn multi_stream_trim_on_load_promotes_surviving_delta() {
    let mut db = TrajectEdgeDb::new();
    db.set_max_sensor_frames(5);
    db.ingest_sensor_frame("ep1", 1, "imu", vec![1.0; 16])
        .unwrap();
    for t in 2..=4 {
        db.ingest_sensor_frame("ep1", t, "tactile", vec![9.0; 16])
            .unwrap();
    }
    let mut second_imu = vec![1.0; 16];
    second_imu[15] = 2.5;
    db.ingest_sensor_frame("ep1", 5, "imu", second_imu.clone())
        .unwrap();

    let snap = db.to_bytes().unwrap();
    let mut raw = lz4::decompress(&snap[14..]).unwrap();
    // Header: next_seq (1B), store_exact_f32 (1B), max_sensor_frames (1B = 5 -> shrink to 3).
    assert_eq!(raw[2], 5);
    raw[2] = 3;
    let compressed = lz4::compress(&raw);
    let crc = crc32c(&compressed);
    let mut patched = Vec::with_capacity(14 + compressed.len());
    patched.extend_from_slice(&snap[..6]);
    patched.extend_from_slice(&(raw.len() as u32).to_le_bytes());
    patched.extend_from_slice(&crc.to_le_bytes());
    patched.extend_from_slice(&compressed);

    let loaded = TrajectEdgeDb::from_bytes(&patched).unwrap();
    assert_eq!(loaded.stats().sensor_frames_trimmed_on_load, 2);
    assert_eq!(loaded.stats().sensor_frames, 3);
    let imu_frames = loaded.get_sensor_frames(Some("ep1"), Some("imu")).unwrap();
    assert_eq!(imu_frames.len(), 1);
    assert_eq!(imu_frames[0].values, second_imu);

    let re_saved = TrajectEdgeDb::from_bytes(&loaded.to_bytes().unwrap()).unwrap();
    assert_eq!(re_saved.stats().sensor_frames_trimmed_on_load, 0);
    assert_eq!(
        re_saved
            .get_sensor_frames(Some("ep1"), Some("imu"))
            .unwrap()[0]
            .values,
        second_imu
    );
}

#[test]
fn report_recovery_then_checkpoint_cleanly() {
    let mut db = TrajectEdgeDb::open_file("tests/fixtures/sensor-3a9e05f8.tedge").unwrap();
    assert_eq!(db.stats().sensor_frames_trimmed_on_load, 2619);
    db.ingest_sensor_frame("ep1", 90_001, "tactile", vec![42.; 768])
        .unwrap();
    let clean = TrajectEdgeDb::from_bytes(&db.to_bytes().unwrap()).unwrap();
    assert_eq!(clean.stats().sensor_frames_trimmed_on_load, 0);
    assert_eq!(clean.stats().sensor_frames, 87_381);
}
