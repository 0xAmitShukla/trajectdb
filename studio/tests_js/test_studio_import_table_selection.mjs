#!/usr/bin/env node
// Browser regression test for Studio's Target Table dropdown preservation (TRA-307).
//
// Drives the shipped `studio/index.html` through `studio/server.py` against a live
// `trajectdb serve` process in headless Chrome.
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

const dataDir = mkdtempSync(path.join(tmpdir(), "tdb-307-data-"));
const studioHome = mkdtempSync(path.join(tmpdir(), "tdb-307-home-"));
const dbPort = await freePort();
const studioPort = await freePort();
const dbBase = `http://127.0.0.1:${dbPort}`;
const studioBase = `http://127.0.0.1:${studioPort}`;
const secret = "test-secret-307";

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
const rowCount = async (tbl) => (await api(`SELECT count() AS n FROM ${tbl}`)).rows[0].n;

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

  await api("CREATE TABLE aa_archive (id Int64) ENGINE = MergeTree ORDER BY id");
  await api("CREATE TABLE zz_inbox (id Int64) ENGINE = MergeTree ORDER BY id");

  browser = await Browser.launch();
  const page = await browser.newPage();
  await page.goto(`${studioBase}/#secret=${secret}`);
  await page.waitFor(
    "[...document.querySelectorAll('#imp-table option')].some(o => o.value === 'zz_inbox')",
    { what: "zz_inbox listed in imp-table" },
  );

  // Check 5a (positive control): auto-refresh Off, select zz_inbox and import 1.
  await page.eval(`
    document.querySelector('[data-view="designer"]').click();
    document.getElementById('imp-table').value = 'zz_inbox';
    document.getElementById('imp-text').value = 'id\\n1';
    document.getElementById('imp-status').textContent = '';
    document.getElementById('btn-run-import').click();
    true
  `);
  await page.waitFor("/Successfully imported/.test(document.getElementById('imp-status').textContent)");
  assert.equal(await rowCount("zz_inbox"), 1);
  assert.equal(await rowCount("aa_archive"), 0);

  // Check 2: back-to-back import without touching the dropdown.
  await page.eval(`
    document.getElementById('imp-text').value = 'id\\n43';
    document.getElementById('imp-status').textContent = '';
    document.getElementById('btn-run-import').click();
    true
  `);
  await page.waitFor("/Successfully imported/.test(document.getElementById('imp-status').textContent)");
  assert.equal(await rowCount("zz_inbox"), 2, "Check 2: back-to-back import must stay on zz_inbox");
  assert.equal(await rowCount("aa_archive"), 0);

  // Check 3: switch to SQL Workbench, create mm_other, click tree Refresh, return to Tables & Import.
  await page.eval(`
    document.querySelector('[data-view="sql"]').click();
    document.getElementById('sql-editor').value = 'CREATE TABLE mm_other (id Int64) ENGINE = MergeTree ORDER BY id';
    document.getElementById('btn-run-sql').click();
    true
  `);
  await page.waitFor(
    "[...document.querySelectorAll('#tree-body .tree-item')].some(el => el.textContent.includes('mm_other'))",
    { what: "mm_other in tree" },
  );
  await page.eval(`document.getElementById('btn-refresh-tree').click(); true`);
  await sleep(300);
  await page.eval(`document.querySelector('[data-view="designer"]').click(); true`);
  const sel3 = await page.eval(`document.getElementById('imp-table').value`);
  const hasMm = await page.eval(
    `[...document.querySelectorAll('#imp-table option')].some(o => o.value === 'mm_other')`,
  );
  assert.equal(sel3, "zz_inbox", "Check 3: zz_inbox selection must survive catalog refresh");
  assert.ok(hasMm, "Check 3: mm_other must be listed");

  // Check 1: Dashboard Every 5s auto-refresh while on Tables & Import.
  await page.eval(`
    document.querySelector('[data-view="dash"]').click();
    document.getElementById('dash-interval').value = '5000';
    document.getElementById('dash-interval').dispatchEvent(new Event('change'));
    document.querySelector('[data-view="designer"]').click();
    document.getElementById('imp-table').value = 'zz_inbox';
    true
  `);
  page.clearRequests();
  // Wait for at least two dashboard refreshes (~10.5s).
  const end = Date.now() + 15000;
  let tableReqs = 0;
  while (Date.now() < end) {
    tableReqs = page.requests.filter(
      (r) => r.method === "POST" && /system\.tables/.test(r.body || ""),
    ).length;
    if (tableReqs >= 2) break;
    await sleep(250);
  }
  assert.ok(tableReqs >= 2, `Check 1: expected at least 2 dashboard refreshes within 15s, saw ${tableReqs}`);
  await sleep(300);
  assert.equal(
    await page.eval(`document.getElementById('imp-table').value`),
    "zz_inbox",
    "Check 1: zz_inbox must remain selected after dashboard auto-refreshes",
  );
  await page.eval(`
    document.getElementById('imp-text').value = 'id\\n42';
    document.getElementById('imp-status').textContent = '';
    document.getElementById('btn-run-import').click();
    true
  `);
  await page.waitFor("/Successfully imported/.test(document.getElementById('imp-status').textContent)");
  assert.equal(await rowCount("zz_inbox"), 3);
  assert.equal(await rowCount("aa_archive"), 0);
  await page.eval(`
    document.getElementById('dash-interval').value = '0';
    document.getElementById('dash-interval').dispatchEvent(new Event('change'));
    true
  `);

  // Check 5b: explicitly selecting aa_archive and importing puts the row in aa_archive.
  await page.eval(`
    document.getElementById('imp-table').value = 'aa_archive';
    document.getElementById('imp-text').value = 'id\\n99';
    document.getElementById('imp-status').textContent = '';
    document.getElementById('btn-run-import').click();
    true
  `);
  await page.waitFor("/Successfully imported/.test(document.getElementById('imp-status').textContent)");
  assert.equal(await rowCount("aa_archive"), 1);

  // Check 4: DROP TABLE zz_inbox; selection becomes empty "" and Import Rows blocks without writing.
  await page.eval(`
    document.getElementById('imp-table').value = 'zz_inbox';
    document.querySelector('[data-view="sql"]').click();
    document.getElementById('sql-editor').value = 'DROP TABLE zz_inbox';
    document.getElementById('btn-run-sql').click();
    true
  `);
  await page.waitFor(
    "![...document.querySelectorAll('#imp-table option')].some(o => o.value === 'zz_inbox')",
    { what: "zz_inbox removed from imp-table" },
  );
  await page.eval(`document.querySelector('[data-view="designer"]').click(); true`);
  assert.equal(
    await page.eval(`document.getElementById('imp-table').value`),
    "",
    "Check 4: dropped selected table must leave imp-table empty, not fall back to aa_archive",
  );
  const toast4 = await page.eval(`
    document.getElementById('toast').textContent = '';
    document.getElementById('imp-text').value = 'id\\n777';
    document.getElementById('btn-run-import').click();
    document.getElementById('toast').textContent
  `);
  assert.equal(
    toast4,
    "Select a target table first",
    'Check 4: Import Rows with no table must show "Select a target table first"',
  );
  await sleep(400);
  assert.equal(await rowCount("aa_archive"), 1, "Check 4: blocked import must not write to aa_archive");

  console.log("studio import table selection: OK");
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
