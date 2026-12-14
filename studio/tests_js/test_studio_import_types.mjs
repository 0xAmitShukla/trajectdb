#!/usr/bin/env node
// Browser + live-server regression test for Studio JSON/NDJSON Array/Map/Tuple/JSON/String
// import and server-side Array/Map/Tuple coercion (TRA-308).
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
const SERVER_PY = path.join(ROOT, "studio", "server.py");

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

const dataDir = mkdtempSync(path.join(tmpdir(), "tdb-308-data-"));
const studioHome = mkdtempSync(path.join(tmpdir(), "tdb-308-home-"));
const dbPort = await freePort();
const studioPort = await freePort();
const dbBase = `http://127.0.0.1:${dbPort}`;
const studioBase = `http://127.0.0.1:${studioPort}`;
const secret = "test-secret-308";

const env = { ...process.env };
for (const k of Object.keys(env)) if (k.startsWith("TRAJECTDB_")) delete env[k];
const dbProc = spawn(BIN, ["serve", "--data", dataDir, "--bind", `127.0.0.1:${dbPort}`], {
  env,
  stdio: ["ignore", "ignore", "pipe"],
});
const studioProc = spawn(
  "python3",
  [SERVER_PY, "--host", "127.0.0.1", "--port", String(studioPort), "--target", dbBase, "--secret", secret],
  {
    env: { ...process.env, TRAJECTDB_STUDIO_HOME: studioHome },
    stdio: ["ignore", "ignore", "pipe"],
  },
);

async function api(sql) {
  const r = await fetch(`${dbBase}/api/v1/query`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ query: sql }),
  });
  return r.json();
}

let browser;
let failed = false;
try {
  for (let i = 0; i < 200; i++) {
    try {
      const [h, s] = await Promise.all([
        fetch(`${dbBase}/health`),
        fetch(`${studioBase}/studio-api/info`, { headers: { "X-Studio-Secret": secret } }),
      ]);
      if (h.ok && s.ok) break;
    } catch {}
    await sleep(100);
  }

  await api("CREATE TABLE features (id Int64, vals Array(Float32)) ENGINE = MergeTree ORDER BY id");
  await api("CREATE TABLE m (id Int64, kv Map(String, Float64)) ENGINE = MergeTree ORDER BY id");
  await api("CREATE TABLE jt (id Int64, j JSON) ENGINE = MergeTree ORDER BY id");
  await api("CREATE TABLE st (id Int64, s String) ENGINE = MergeTree ORDER BY id");

  // Positive control 6a: direct SQL array literal
  await api("INSERT INTO features VALUES (2, [1, 2])");
  const ctrlArr = await api("SELECT vals, length(vals) AS n FROM features WHERE id = 2");
  assert.ok(Array.isArray(ctrlArr.rows[0].vals));
  assert.equal(ctrlArr.rows[0].n, 2);

  // Check 3: SQL quoted valid JSON array string must decode and store an array with n=2 (never store string n=5)
  const qRes = await api("INSERT INTO features VALUES (4, '[1,2]')");
  assert.ok(!qRes.error, `Check 3: quoted valid JSON array must decode, got error ${JSON.stringify(qRes.error)}`);
  const r4 = await api("SELECT vals, length(vals) AS n FROM features WHERE id = 4");
  assert.ok(
    Array.isArray(r4.rows[0].vals) && r4.rows[0].n === 2,
    `Check 3: quoted array must store array n=2, got ${JSON.stringify(r4.rows[0])}`,
  );

  browser = await Browser.launch();
  const page = await browser.newPage();
  await page.goto(`${studioBase}/#secret=${secret}`);
  await page.waitFor(
    "document.querySelector('#imp-table option[value=\"features\"]') !== null",
    { what: "features table loaded" },
  );

  const importViaStudio = async (tbl, text) => {
    page.clearRequests();
    await page.eval(`
      document.querySelector('[data-view="designer"]').click();
      document.getElementById('imp-table').value = ${JSON.stringify(tbl)};
      document.getElementById('imp-text').value = ${JSON.stringify(text)};
      document.getElementById('imp-status').textContent = '';
      document.getElementById('btn-run-import').click();
      true
    `);
    await page.waitFor("/Successfully imported/.test(document.getElementById('imp-status').textContent)", {
      what: `import into ${tbl}`,
    });
    return page.requests
      .filter((r) => r.method === "POST" && r.url.includes("/proxy/api/v1/query"))
      .map((r) => JSON.parse(r.body || "{}").sql || "");
  };

  // Check 1 & 5: Studio JSON-array import into Array(Float32) must send unquoted [1, 2]
  const sqls1 = await importViaStudio("features", '[{"id":1,"vals":[1,2]}]');
  const insertSql1 = sqls1.find((s) => /INSERT INTO features/i.test(s));
  assert.ok(insertSql1, "INSERT INTO features must be sent");
  assert.ok(
    /\[\s*1\s*,\s*2\s*\]/.test(insertSql1) && !/'\[1,2\]'/.test(insertSql1),
    `Check 5: Studio importer must emit unquoted array literal, got: ${insertSql1}`,
  );
  const r1 = await api("SELECT vals, length(vals) AS n FROM features WHERE id = 1");
  assert.ok(Array.isArray(r1.rows[0].vals), `Check 1: vals must be array, got ${typeof r1.rows[0].vals}`);
  assert.equal(r1.rows[0].n, 2);

  // Check 2: Studio NDJSON import into Array(Float32)
  await importViaStudio("features", '{"id":3,"vals":[0.5,0.25]}');
  const r3 = await api("SELECT vals, length(vals) AS n FROM features WHERE id = 3");
  assert.ok(Array.isArray(r3.rows[0].vals), `Check 2: vals must be array, got ${typeof r3.rows[0].vals}`);
  assert.equal(r3.rows[0].n, 2);

  // Check 4: Studio JSON-array import into Map(String, Float64)
  await importViaStudio("m", '[{"id":1,"kv":{"a":1}}]');
  const rm = await api("SELECT kv, kv['a'] AS a FROM m WHERE id = 1");
  assert.equal(typeof rm.rows[0].kv, "object");
  assert.ok(!Array.isArray(rm.rows[0].kv));
  assert.equal(rm.rows[0].a, 1);

  // Positive control 6b: JSON column stays an object
  await importViaStudio("jt", '[{"id":1,"j":{"a":1}}]');
  const rj = await api("SELECT j FROM jt WHERE id = 1");
  assert.equal(typeof rj.rows[0].j, "object");
  assert.equal(rj.rows[0].j.a, 1);

  // Positive control 6c: String column stays string "[1,2]" with length 5
  await importViaStudio("st", '[{"id":1,"s":"[1,2]"}]');
  const rs = await api("SELECT s, length(s) AS n FROM st WHERE id = 1");
  assert.equal(rs.rows[0].s, "[1,2]");
  assert.equal(rs.rows[0].n, 5);

  console.log("studio import types: OK");
} catch (e) {
  failed = true;
  console.error("FAIL:", e.stack || e);
} finally {
  if (browser) await browser.close();
  studioProc.kill("SIGKILL");
  dbProc.kill("SIGKILL");
  await sleep(200);
  rmSync(dataDir, { recursive: true, force: true });
  rmSync(studioHome, { recursive: true, force: true });
}
process.exit(failed ? 1 : 0);
