# Robotics, voice and multimodal data

Choose the record that answers your query. Sensor frames describe a step in an episode. Spans record work and cost. Voice turns describe speech latency. Use a common trace ID to associate these records.

**Avoid `--stateless-s3` if frames, plans or turns must survive restart.** The [record durability table](../architecture/durability.md#records) explains which acknowledgements depend on process-local files.

## Store a frame and its span {#frame}

Use a fresh, disposable local database. Run the shell commands first, then execute the SQL statements in order.

!!! danger "Local demonstration only"
    These examples assume an isolated, unauthenticated loopback server. Any local caller has administrator privileges. Configure credentials and TLS before using a shared deployment.

<!-- test -->
```bash
curl -q -fsS "http://127.0.0.1:${TRAJECTDB_PORT:-4318}/api/v1/robotics/frames" \
  -H 'Content-Type: application/json' \
  -d '{"trace_id":"aa112233445566778899aabbccddeeff","frame_id":"sample-frame","embodiment_id":"arm-west","episode_id":"demo","joint_positions":[0.4,-0.2],"vla_latency_ms":7.5}'
curl -q -fsS "http://127.0.0.1:${TRAJECTDB_PORT:-4318}/api/v1/spans" \
  -H 'Content-Type: application/json' \
  -d '{"trace_id":"aa112233445566778899aabbccddeeff","span_id":"1234567890abcdef","name":"move","embodiment_id":"arm-west","conversation_id":"sample","cost_usd":0.25,"attributes":{"botx.site":"west"}}'
```

For playback, include the [frame fields](https://github.com/future-agi/trajectdb/blob/main/src/robotics/mod.rs) `timestamp_ns`, `step_index`, `control_hz` and the applicable measurements, such as `joint_torques`, `ee_pose` or `action_chunk`. Store plans with `POST /api/v1/robotics/plans`. Administrators can retrieve a LeRobot/RLDS-style JSON episode with `GET /api/v1/robotics/episodes/demo/lerobot`.

## Query frames, spans and rollups {#rollups}

Filter `embodiment_id` on `spans` or `sensor_frames`. The `traces` rollup exposes `cost_usd`. The `conversations` rollup exposes `trace_count` and `cost_usd`. The [example test](https://github.com/future-agi/trajectdb/blob/main/scripts/test_architecture_docs.py) checks actual values, because an unknown field can produce a null result.

<!-- test -->
```sql
SELECT episode_id, embodiment_id, COUNT(*) AS frames, MAX(vla_latency_ms) AS max_vla_ms
FROM sensor_frames GROUP BY episode_id, embodiment_id;

SELECT trace_id, embodiment_id, cost_usd, attributes->'botx.site' AS site
FROM spans WHERE embodiment_id = 'arm-west';

SELECT trace_id, cost_usd FROM traces
WHERE trace_id = 'aa112233445566778899aabbccddeeff';

SELECT conversation_id, trace_count, cost_usd FROM conversations
WHERE conversation_id = 'sample';
```

## Voice and media {#voice}

Send session metadata to `POST /api/v1/voice/sessions` and turn timing to `POST /api/v1/voice/turns`. This example measures voice-to-voice latency per session using ordinary SQL.

<!-- test -->
```bash
curl -q -fsS "http://127.0.0.1:${TRAJECTDB_PORT:-4318}/api/v1/voice/turns" \
  -H 'Content-Type: application/json' \
  -d '{"trace_id":"aa112233445566778899aabbccddeeff","turn_id":"hello","session_id":"dialog","spoken_text":"hello","v2v_latency_ms":216}'
```

<!-- test -->
```sql
SELECT session_id, COUNT(*) AS turns, MAX(v2v_latency_ms) AS max_voice_ms
FROM voice_turns GROUP BY session_id;
```

**Admin only.** `ANALYZE VOICE` and `SYNC MULTIMODAL` provide diagnostics and timeline alignment. Their [HTTP counterparts](https://github.com/future-agi/trajectdb/blob/main/src/server/routes.rs) are `GET /api/v1/voice/analyze/{id}` and `GET /api/v1/multimodal/sync/{trace_id}`. Direct media-track reads, including slice downloads, also require admin access. For scoped reads, query permitted columns with row-level security on each source table.

### Media track metadata and quiet PCM16 {#media-track-metadata}

[Media routes](https://github.com/future-agi/trajectdb/blob/main/src/server/routes.rs) accept track metadata, chunks, images and blobs. A temporal image delta references an earlier frame. Retain that reference when exporting a chain. See [compression formats](../architecture/lossless-compression.md#formats) and [search](vector-and-hybrid-search.md).

#### Quiet PCM16 recordings {#quiet-pcm16-recordings}

Track slices (`GET /api/v1/media/tracks/<track_id>/slice`) preserve quiet PCM16 audio samples and return decoded PCM with a WAV header (or base64 JSON chunks) up to the 64 MiB response limit.

## Limits {#limits}

Use flat dotted names such as `botx.site` for dynamic scalar attributes. [Per-segment path and bucket limits](../architecture/storage.md#layout) determine which keys receive a dedicated subcolumn. Avoid the [reserved version and deletion names](../getting-started/concepts.md#reserved-names).

**Video GOP store.** `POST /api/v1/robotics/video/ingest` and `TrajectDb::ingest_video_track` keep each track's complete raw video stream in process memory and also write it to a `.vgop` file under `<data>/video_gop/`. Slices are cut from that in-memory copy. Opening a database reads every `.vgop` file there in full back into memory; the tenant and process caps below are checked only at ingest, not while loading. Ingest fails with HTTP 413 (`DbError::PayloadTooLarge` in Rust) when it would take a tenant above 64 tracks or 128 MiB of raw video, or the whole process above 512 MiB of raw video across all tenants. A single track's raw stream may not exceed 64 MiB; over HTTP, a request body or decoded stream over 32 MiB is rejected first with HTTP 413. Slice output is limited to 32 MiB. No route deletes a track.

## Not supported

A trace rollup cannot identify the device for each individual step. Episode export returns JSON. It does not package the original camera recordings or create a complete training directory.
