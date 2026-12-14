#!/usr/bin/env node
// HTTP + headless-browser regression test for literal '+' and special characters in
// trace IDs across `/ui` and `/api/v1/traces/<id>` (TRA-354).
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { Browser, findChrome, sleep } from "./cdp.mjs";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const BIN = process.env.TRAJECTDB_BIN || path.join(ROOT, "target", "debug", "trajectdb");

if (!findChrome()) {
  if (process.env.CI) throw new Error("Chrome is required in CI");
  console.log("SKIP: no Chrome binary found");
  process.exit(0);
}

const freePort = () =>
  new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, "127.0.0.1", () => {
      const p = s.address().port;
      s.close(() => resolve(p));
    });
  });

async function startServer() {
  const dataDir = mkdtempSync(path.join(tmpdir(), "tdb-354-"));
  const port = await freePort();
  const base = `http://127.0.0.1:${port}`;
  const env = { ...process.env };
  for (const k of Object.keys(env)) if (k.startsWith("TRAJECTDB_")) delete env[k];
  const proc = spawn(BIN, ["serve", "--data", dataDir, "--bind", `127.0.0.1:${port}`], {
    env,
    stdio: ["ignore", "ignore", "pipe"],
  });
  for (let i = 0; i < 200; i++) {
    try {
      if ((await fetch(`${base}/health`)).ok) break;
    } catch {}
    await sleep(100);
  }
  return {
    base,
    async stop() {
      proc.kill("SIGKILL");
      await sleep(150);
      rmSync(dataDir, { recursive: true, force: true });
    },
  };
}

let srv1;
let srv2;
let browser;
let failed = false;
try {
  // Check 3: fresh data dir with ONLY plus-run ingested.
  srv1 = await startServer();
  const plusSpan = {
    trace_id: "checkout+retry-2026",
    span_id: "1111111111111111",
    name: "plus-run",
  };
  await fetch(`${srv1.base}/api/v1/spans/batch`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ spans: [plusSpan] }),
  });
  const onlyPlusRes = await fetch(`${srv1.base}/api/v1/traces/checkout+retry-2026/tree`);
  assert.equal(onlyPlusRes.status, 200, "Check 3: literal '+' trace must not 404 when only '+' trace exists");
  const onlyPlusJson = await onlyPlusRes.json();
  assert.equal(onlyPlusJson.trace_id, "checkout+retry-2026");

  // Main server with both '+' and space traces, plus slash/query/hash and 32-hex IDs.
  srv2 = await startServer();
  const hexId = "0123456789abcdef0123456789abcdef";
  const slashId = "run/1?x#y";
  await fetch(`${srv2.base}/api/v1/spans/batch`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      spans: [
        plusSpan,
        { trace_id: "checkout retry-2026", span_id: "2222222222222222", name: "space-run" },
        { trace_id: slashId, span_id: "3333333333333333", name: "slash-run" },
        { trace_id: hexId, span_id: "4444444444444444", name: "hex-run" },
      ],
    }),
  });

  // Check 1: GET /api/v1/traces/checkout+retry-2026/tree
  const tRes = await fetch(`${srv2.base}/api/v1/traces/checkout+retry-2026/tree`);
  assert.equal(tRes.status, 200);
  const tJson = await tRes.json();
  assert.equal(tJson.trace_id, "checkout+retry-2026");
  assert.equal(tJson.roots[0].span.name, "plus-run");

  // Check 2: /traces/<id>, /spans, /cache
  const gJson = await (await fetch(`${srv2.base}/api/v1/traces/checkout+retry-2026`)).json();
  assert.equal(gJson.trace_id, "checkout+retry-2026");
  assert.equal(gJson.span_count, 1);
  assert.equal(gJson.spans[0].name, "plus-run");

  const sJson = await (await fetch(`${srv2.base}/api/v1/traces/checkout+retry-2026/spans`)).json();
  assert.equal(sJson[0].name, "plus-run");

  const cJson = await (await fetch(`${srv2.base}/api/v1/traces/checkout+retry-2026/cache`)).json();
  assert.ok(!cJson.error, JSON.stringify(cJson));

  // Check 5: POST /api/v1/replay/checkout%2Bretry-2026/1 == POST /api/v1/replay/checkout+retry-2026/1
  const repEnc = await fetch(`${srv2.base}/api/v1/replay/checkout%2Bretry-2026/1`, { method: "POST" });
  const repLit = await fetch(`${srv2.base}/api/v1/replay/checkout+retry-2026/1`, { method: "POST" });
  assert.equal(repEnc.status, 200);
  assert.equal(repEnc.status, repLit.status);
  const repEncJson = await repEnc.json();
  const repLitJson = await repLit.json();
  assert.equal(repEncJson.checkpoint.trace_id, repLitJson.checkpoint.trace_id);
  assert.equal(repEncJson.checkpoint.span_id, "1111111111111111");
  assert.equal(repLitJson.checkpoint.span_id, "1111111111111111");

  // Check 7 (positive controls): %2B, %20, GET /?query=SELECT+1
  const pEnc = await (await fetch(`${srv2.base}/api/v1/traces/checkout%2Bretry-2026/tree`)).json();
  assert.equal(pEnc.roots[0].span.name, "plus-run");
  const pSpc = await (await fetch(`${srv2.base}/api/v1/traces/checkout%20retry-2026/tree`)).json();
  assert.equal(pSpc.roots[0].span.name, "space-run");
  const qText = await (await fetch(`${srv2.base}/?query=SELECT+1`)).text();
  assert.ok(qText.trim() === "1" || /"1"|:\s*1\b/.test(qText), `expected 1 from GET /?query=SELECT+1, got: ${qText}`);

  // Check 6 & 7c: Browser UI on /ui
  browser = await Browser.launch();
  const page = await browser.newPage();
  await page.goto(`${srv2.base}/ui`);
  await page.waitFor("document.querySelectorAll('#statsGrid .card').length > 0");

  const inspectInUi = async (tid) => {
    page.clearRequests();
    await page.eval(`
      showTab('traces', document.querySelectorAll('.tab')[1]);
      document.getElementById('traceIdInput').value = ${JSON.stringify(tid)};
      inspectTrace();
      true
    `);
    await page.waitFor(
      `document.getElementById('traceView').textContent.includes(${JSON.stringify(tid)}) || document.getElementById('traceView').textContent.includes('not found')`,
      { what: `traceView updated for ${tid}` },
    );
  };

  await inspectInUi("checkout+retry-2026");
  assert.ok(
    page.requests.some((r) => r.url.endsWith("/api/v1/traces/checkout%2Bretry-2026/tree")),
    "UI must request encoded %2B path for /tree",
  );
  assert.ok(
    page.requests.some((r) => r.url.endsWith("/api/v1/traces/checkout%2Bretry-2026/cache")),
    "UI must request encoded %2B path for /cache",
  );
  const tvPlus = await page.eval(`document.getElementById('traceView').textContent`);
  assert.ok(tvPlus.includes("plus-run") && !tvPlus.includes("space-run"), `expected plus-run in ${tvPlus}`);

  await inspectInUi(slashId);
  const tvSlash = await page.eval(`document.getElementById('traceView').textContent`);
  assert.ok(tvSlash.includes("slash-run"), `expected slash-run for ${slashId}, got ${tvSlash}`);

  await inspectInUi(hexId);
  const tvHex = await page.eval(`document.getElementById('traceView').textContent`);
  assert.ok(tvHex.includes("hex-run"), `expected hex-run for ${hexId}, got ${tvHex}`);

  // Check 4: DELETE /api/v1/traces/checkout+retry-2026 removes '+' trace, keeps space trace
  const delRes = await fetch(`${srv2.base}/api/v1/traces/checkout+retry-2026`, { method: "DELETE" });
  assert.equal(delRes.status, 200);
  const afterDelPlus = await fetch(`${srv2.base}/api/v1/traces/checkout%2Bretry-2026/tree`);
  assert.equal(afterDelPlus.status, 404);
  const afterDelSpace = await (await fetch(`${srv2.base}/api/v1/traces/checkout%20retry-2026/tree`)).json();
  assert.equal(afterDelSpace.roots[0].span.name, "space-run");

  console.log("web_ui trace id encoding: OK");
} catch (e) {
  failed = true;
  console.error("FAIL:", e.stack || e);
} finally {
  if (browser) await browser.close();
  if (srv1) await srv1.stop();
  if (srv2) await srv2.stop();
}
process.exit(failed ? 1 : 0);
