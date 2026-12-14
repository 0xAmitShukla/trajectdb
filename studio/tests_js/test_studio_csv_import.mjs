#!/usr/bin/env node
// Browser + live-server regression test for Studio CSV import (TRA-139):
//  - preserves > 2^53 integers without JS Number rounding
//  - preserves leading zeros in String columns
//  - parses quoted multi-line fields, "" escapes, and CRLF line endings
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

const dataDir = mkdtempSync(path.join(tmpdir(), "tdb-139-data-"));
const studioHome = mkdtempSync(path.join(tmpdir(), "tdb-139-home-"));
const dbPort = await freePort();
const studioPort = await freePort();
const dbBase = `http://127.0.0.1:${dbPort}`;
const studioBase = `http://127.0.0.1:${studioPort}`;
const secret = "test-secret-139";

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

async function apiText(sql) {
  const r = await fetch(`${dbBase}/api/v1/query`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ query: sql }),
  });
  return r.text();
}
async function api(sql) {
  return JSON.parse(await apiText(sql));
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

  await api("CREATE TABLE imp (id Int64, ts Int64, zip String) ENGINE = MergeTree ORDER BY id");
  await api("CREATE TABLE imp2 (k String, note Nullable(String)) ENGINE = MergeTree ORDER BY k");

  browser = await Browser.launch();
  const page = await browser.newPage();
  await page.goto(`${studioBase}/#secret=${secret}`);
  await page.waitFor(
    "document.querySelector('#imp-table option[value=\"imp\"]') !== null",
    { what: "imp table loaded" },
  );

  const importCsv = async (tbl, csvText) => {
    await page.eval(`
      document.querySelector('[data-view="designer"]').click();
      document.getElementById('imp-table').value = ${JSON.stringify(tbl)};
      document.getElementById('imp-text').value = ${JSON.stringify(csvText)};
      document.getElementById('imp-status').textContent = '';
      document.getElementById('btn-run-import').click();
      true
    `);
    await page.waitFor(
      "/Successfully imported|Import error/.test(document.getElementById('imp-status').textContent)",
      { what: `import into ${tbl}` },
    );
    const st = await page.eval(`document.getElementById('imp-status').textContent`);
    assert.ok(/Successfully imported/.test(st), `expected success for ${tbl}, got: ${st}`);
  };

  // Repro A: > 2^53 integers + leading zeros
  await importCsv("imp", "id,ts,zip\n1,1733900000123456789,00501\n2,9007199254740993,00123\n");
  const rawA = await apiText("SELECT id, ts, zip FROM imp ORDER BY id");
  assert.ok(rawA.includes("1733900000123456789"), `Repro A: expected exact ts1 in ${rawA}`);
  assert.ok(rawA.includes("9007199254740993"), `Repro A: expected exact ts2 in ${rawA}`);
  const parsedA = JSON.parse(rawA);
  assert.equal(parsedA.rows[0].zip, "00501");
  assert.equal(parsedA.rows[1].zip, "00123");

  // Repro B: quoted multi-line field + "" escape + CRLF
  await importCsv("imp2", 'k,note\r\na,"line one\r\nline ""two"""\r\nb,plain\r\n');
  const resB = await api("SELECT k, note FROM imp2 ORDER BY k");
  assert.equal(resB.rows.length, 2, `Repro B: expected 2 rows, got ${JSON.stringify(resB.rows)}`);
  assert.equal(resB.rows[0].k, "a");
  assert.equal(resB.rows[0].note, 'line one\nline "two"');
  assert.equal(resB.rows[1].k, "b");
  assert.equal(resB.rows[1].note, "plain");

  console.log("studio csv import: OK");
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
