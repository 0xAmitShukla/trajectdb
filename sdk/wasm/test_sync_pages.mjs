// Run with node sdk/wasm/test_sync_pages.mjs path/to/trajectdb.wasm [--stress]
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { TrajectEdgeWasm } from "./trajectdb_wasm.mjs";

const runtime = await TrajectEdgeWasm.init(await readFile(process.argv[2]));
function run(label, test) {
  const a = runtime.open();
  const b = runtime.open();
  try {
    test(a, b);
    console.log("PASS", label);
  } catch (err) {
    console.error("FAIL", label, err.message);
    process.exitCode = 1;
  } finally {
    a.close();
    b.close();
  }
}

function sync(a, b) {
  const manifest = b.syncManifest();
  let cursor = 0;
  let pages = 0;
  let inserted = 0;
  for (;;) {
    // The old SDK has only the chunk hashes + receiver count overload.
    const delta = manifest.span_hashes
      ? a.buildSyncDelta(manifest, cursor)
      : a.buildSyncDelta(manifest.chunk_hashes, b.stats().spans);
    const result = b.applySyncDelta(delta);
    assert.equal(result.ok, true);
    pages++;
    inserted += result.spans_inserted;
    if (!delta.has_more) return { pages, inserted };
    assert.ok(delta.next_cursor > cursor);
    cursor = delta.next_cursor;
  }
}

for (const shared of [false, true]) {
  run(shared ? "shared prefix" : "independent hub", (a, hub) => {
    for (let i = 1; i <= 3; i++) {
      hub.ingestMessages("c", [{ role: "user", content: "C " + i }], { span_id: "c" + i });
    }
    const turns = [];
    for (let i = 1; i <= 4; i++) {
      if (!shared) turns.length = 0;
      turns.push({ role: "user", content: "A " + i });
      a.ingestMessages("a", turns, { span_id: "a" + i });
      if (i === 1) assert.equal(sync(a, hub).inserted, 1);
    }
    assert.equal(sync(a, hub).inserted, 3);
    assert.deepEqual(hub.syncManifest().span_ids.sort(), ["a1", "a2", "a3", "a4", "c1", "c2", "c3"]);
  });
}

for (const prolly of [false, true]) {
  run(prolly ? "Prolly offline peers" : "manifest offline peers", (a, b) => {
    const one = a.ingestMessages("", [{ role: "user", content: "gripper" }]);
    const two = b.ingestMessages("", [{ role: "user", content: "lidar" }]);
    assert.notEqual(one.span_id, two.span_id);
    assert.notEqual(one.trace_id, two.trace_id);
    if (prolly) {
      const diff = a.prollyReconcileWith(b);
      const ab = a.buildSyncDeltaForKeys(diff.missingOnRemote);
      const ba = b.buildSyncDeltaForKeys(diff.missingOnLocal);
      assert.equal(b.applySyncDelta(ab).spans_inserted, 1);
      assert.equal(a.applySyncDelta(ba).spans_inserted, 1);
    } else {
      assert.equal(sync(a, b).inserted, 1);
      assert.equal(sync(b, a).inserted, 1);
    }
    for (const db of [a, b]) {
      assert.equal(db.stats().spans, 2);
      assert.equal(db.reconstructConversation(one.head_hash)[0].content, "gripper");
      assert.equal(db.reconstructConversation(two.head_hash)[0].content, "lidar");
    }
    const diff = a.prollyReconcileWith(b);
    assert.deepEqual(diff.missingOnRemote, []);
    assert.deepEqual(diff.missingOnLocal, []);
  });
}

run("one-way, reapply, explicit IDs", (a, b) => {
  for (let i = 1; i <= 4; i++) {
    a.ingestMessages("t", [{ role: "user", content: "turn " + i }], { span_id: "s" + i });
  }
  const page = a.buildSyncDelta(b.syncManifest().chunk_hashes, 0);
  assert.equal(b.applySyncDelta(page).spans_inserted, 4);
  const again = b.applySyncDelta(page);
  assert.equal(again.spans_inserted, 0);
  assert.equal(again.spans_skipped, 4);
  assert.equal(b.stats().spans, a.stats().spans);
});

run("explicit conflict", (a, b) => {
  a.ingestMessages("t", [{ role: "user", content: "first" }], { span_id: "fixed" });
  b.ingestMessages("t", [{ role: "user", content: "different" }], { span_id: "fixed" });
  const before = b.stats();
  assert.throws(() => sync(a, b), /span_id conflict/);
  assert.deepEqual(b.stats(), before);
});

run("legacy cursor required for multi-page transfers", (a, b) => {
  const embedding = new Float32Array(4096).fill(1);
  for (let i = 0; i < 90; i++) a.remember("id-" + i, "u", "sample", { embedding });
  const hashes = b.syncManifest().chunk_hashes;
  assert.throws(() => a.buildSyncDelta(hashes, 17), /cursor/);
  let cursor = 0;
  let pages = 0;
  for (;;) {
    const page = a.buildSyncDelta(hashes, 17, cursor);
    assert.equal(b.applySyncDelta(page).ok, true);
    pages++;
    if (!page.has_more) break;
    assert.ok(page.next_cursor > cursor);
    cursor = page.next_cursor;
  }
  assert.ok(pages > 1);
  assert.equal(b.stats().memories, 90);
});

if (process.argv.includes("--stress")) {
  for (const kind of ["memories", "spans"]) {
    run("100,001 " + kind, (a, b) => {
      for (let i = 0; i < 100001; i++) {
        if (kind === "memories") a.remember("m" + i, "fleet", "calibration ok");
        else a.ingestSpan({ span_id: "s" + i, trace_id: "t", name: "turn" });
      }
      const { pages } = sync(a, b);
      assert.equal(b.stats()[kind], 100001);
      assert.ok(pages > 1);
      console.log(kind, "pages", pages);
    });
  }
}
