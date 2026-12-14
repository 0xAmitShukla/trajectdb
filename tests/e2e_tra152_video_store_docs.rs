//! TRA-152: the robotics guide must say that the video GOP store keeps raw streams in
//! process memory, reloads every `.vgop` file in full at open, and enforces the ingest
//! caps that the engine defines. The figures are pinned to the engine constants so a
//! cap change cannot silently leave the guide stale.

use std::fs;

#[test]
fn tra152_robotics_guide_states_video_store_ram_and_caps() {
    let guide = fs::read_to_string("docs/guides/robotics-and-multimodal.md")
        .expect("read docs/guides/robotics-and-multimodal.md");
    // The acceptance check is line-based: one line must name video and both byte caps.
    let line = guide
        .lines()
        .find(|l| {
            l.to_ascii_lowercase().contains("video") && l.contains("128 MiB") && l.contains("512 MiB")
        })
        .expect("robotics guide must state the video store caps on one line");
    for needle in [
        "in process memory",
        ".vgop",
        "in full",
        "checked only at ingest, not while loading",
        "64 MiB",
        "64 tracks",
        "32 MiB",
        "413",
    ] {
        assert!(line.contains(needle), "video store line must mention '{needle}': {line}");
    }

    let engine = fs::read_to_string("src/engine.rs").expect("read src/engine.rs");
    for constant in [
        "const MAX_VIDEO_TRACK_RAW_BYTES: usize = 64 * 1024 * 1024;",
        "const MAX_VIDEO_TRACKS_PER_TENANT: usize = 64;",
        "const MAX_VIDEO_BYTES_PER_TENANT: usize = 128 * 1024 * 1024;",
        "const MAX_VIDEO_BYTES_GLOBAL: usize = 512 * 1024 * 1024;",
        "const MAX_VIDEO_SLICE_OUTPUT_BYTES: usize = 32 * 1024 * 1024;",
    ] {
        assert!(
            engine.contains(constant),
            "update the video store line in docs/guides/robotics-and-multimodal.md when changing: {constant}"
        );
    }
    let routes = fs::read_to_string("src/server/routes.rs").expect("read src/server/routes.rs");
    assert!(
        routes.contains("const MAX_HTTP_VIDEO_BODY_BYTES: usize = 32 * 1024 * 1024;"),
        "update the video store line in docs/guides/robotics-and-multimodal.md when changing the HTTP video body limit"
    );
}
