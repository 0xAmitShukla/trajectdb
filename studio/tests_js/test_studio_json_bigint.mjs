#!/usr/bin/env node
// Browser regression test for Studio integers above 2^53 (TRA-353, G-19).
// Query responses and JSON/NDJSON import input used plain JSON.parse, which rounds such integers,
// so the grid, sort, JSON view, row inspector, CSV/JSON downloads and generated INSERT literals
// all carried the rounded value. A mock upstream returns the raw JSON text, so every expected value
// below stays a string: JSON.parse/JSON.stringify in this file would round it too.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import http from "node:http";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { Browser, findChrome, sleep } from "./cdp.mjs";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const SERVER_PY = path.join(ROOT, "studio", "server.py");

if (!findChrome()) {
  if (process.env.CI) throw new Error("Chrome is required in CI");
  console.log("SKIP: no Chrome binary found");
  process.exit(0);
}

const BIG = "1733900000123456789"; // Number() gives 1733900000123456800
const BIG2 = "9007199254740993"; // 2^53 + 1, Number() gives 9007199254740992
const NEG = "-9007199254740993";

const freePort = () =>
  new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, "127.0.0.1", () => {
      const p = s.address().port;
      s.close(() => resolve(p));
    });
  });

const RESULT_BODY =
  `{"columns":["id","ts","neg","nested","small"],"rows":[` +
  `{"id":1,"ts":${BIG},"neg":${NEG},"nested":[${BIG2},1],"small":42},` +
  `{"id":2,"ts":${BIG2},"neg":-1,"nested":[],"small":7}` +
  `],"row_count":2,"elapsed_ms":0.5}`;
const EMPTY = `{"columns":[],"rows":[],"row_count":0}`;

const inserts = [];
const mockUp = http.createServer((req, res) => {
  let body = "";
  req.on("data", (c) => (body += c));
  req.on("end", () => {
    res.writeHead(200, { "Content-Type": "application/json" });
    if (req.url.startsWith("/health")) return res.end(`{"status":"ok"}`);
    let sql = "";
    try {
      sql = JSON.parse(body || "{}").sql || "";
    } catch {}
    if (/system\.databases/i.test(sql)) return res.end(`{"columns":["name"],"rows":[{"name":"default"}],"row_count":1}`);
    if (/system\.tables/i.test(sql)) {
      return res.end(
        `{"columns":["name","database","engine"],"rows":[{"name":"big","database":"default","engine":"MergeTree"}],"row_count":1}`,
      );
    }
    if (/system\.columns/i.test(sql)) {
      return res.end(
        `{"columns":["table","name","type"],"rows":[{"table":"big","name":"id","type":"Int64"},{"table":"big","name":"ts","type":"Int64"}],"row_count":2}`,
      );
    }
    if (/^\s*INSERT/i.test(sql)) {
      inserts.push(sql);
      return res.end(EMPTY);
    }
    if (/AS big_marker/.test(sql)) return res.end(RESULT_BODY);
    return res.end(EMPTY);
  });
});
await new Promise((r) => mockUp.listen(0, "127.0.0.1", r));
const upUrl = `http://127.0.0.1:${mockUp.address().port}`;

const studioHome = mkdtempSync(path.join(tmpdir(), "tdb-353-home-"));
const studioPort = await freePort();
const studioBase = `http://127.0.0.1:${studioPort}`;
const secret = "test-secret-353";
const studioProc = spawn(
  "python3",
  [SERVER_PY, "--host", "127.0.0.1", "--port", String(studioPort), "--target", upUrl, "--secret", secret],
  { env: { ...process.env, TRAJECTDB_STUDIO_HOME: studioHome }, stdio: ["ignore", "ignore", "pipe"] },
);

let browser;
let failed = false;
try {
  for (let i = 0; i < 100; i++) {
    try {
      const r = await fetch(`${studioBase}/studio-api/info`, { headers: { "X-Studio-Secret": secret } });
      if (r.ok) break;
    } catch {}
    await sleep(50);
  }

  browser = await Browser.launch();
  const page = await browser.newPage();
  await page.goto(`${studioBase}/#secret=${secret}`);
  await page.waitFor("document.querySelector('#imp-table option[value=\"big\"]') !== null", {
    what: "big table loaded",
  });

  const gridRows = () =>
    page.eval(
      `[...document.querySelectorAll('#res-main table.grid tbody tr')].map((tr) => [...tr.querySelectorAll('td')].map((td) => td.textContent))`,
    );

  // 1. Query result grid keeps every digit (column order: #, id, ts, neg, nested, small).
  await page.eval(`
    document.getElementById('sql-editor').value = 'SELECT 1 AS big_marker';
    document.getElementById('btn-run-sql').click();
    true
  `);
  await page.waitFor("document.querySelectorAll('#res-main table.grid tbody tr').length === 2", {
    what: "result grid rendered",
  });
  let rows = await gridRows();
  assert.equal(rows[0][2], BIG, `grid ts: ${JSON.stringify(rows[0])}`);
  assert.equal(rows[0][3], NEG, `grid neg: ${JSON.stringify(rows[0])}`);
  assert.equal(rows[0][4], `[${BIG2},1]`, `grid nested: ${JSON.stringify(rows[0])}`);
  assert.equal(rows[0][5], "42", "safe integers stay plain numbers");
  assert.equal(rows[1][2], BIG2);
  assert.ok(
    await page.eval(`document.querySelector('#res-main tr[data-row-idx="0"] td[data-ci="1"]').classList.contains('num')`),
    "big integer cells keep the numeric cell style",
  );

  // 2. Sorting by ts is numeric: 9007199254740993 < 1733900000123456789 (string order is the reverse).
  await page.eval(`document.querySelector('#res-main th[data-sort-col="1"]').click(); true`);
  rows = await gridRows();
  assert.equal(rows[0][2], BIG2, `ascending sort must put ${BIG2} first, got ${JSON.stringify(rows)}`);
  assert.equal(rows[1][2], BIG);

  // 3. Row inspector (original row 0).
  await page.eval(`document.querySelector('#res-main tr[data-row-idx="0"]').click(); true`);
  const insp = await page.eval(`document.getElementById('insp-pre').textContent`);
  assert.ok(insp.includes(`"ts": ${BIG}`), `inspector: ${insp}`);
  assert.ok(insp.includes(`"neg": ${NEG}`), `inspector: ${insp}`);

  // 4. JSON view writes bare, exact integers.
  await page.eval(`document.querySelector('[data-rv="json"]').click(); true`);
  const jsonView = await page.eval(`document.querySelector('#res-main pre').textContent`);
  assert.ok(jsonView.includes(`"ts": ${BIG}`), `JSON view: ${jsonView}`);
  assert.ok(jsonView.includes(`"neg": ${NEG}`), `JSON view: ${jsonView}`);
  assert.ok(jsonView.includes(BIG2) && !jsonView.includes(`"${BIG2}"`), `JSON view nested: ${jsonView}`);
  assert.ok(jsonView.includes(`"small": 42`), `JSON view: ${jsonView}`);
  assert.ok(!jsonView.includes("__tdb_bigint_"), `JSON view leaked a placeholder: ${jsonView}`);
  await page.eval(`document.querySelector('[data-rv="grid"]').click(); true`);

  // 5. CSV and JSON downloads (capture the Blob instead of saving a file).
  await page.eval(`(() => {
    window.__tdbBlobs = [];
    const origCreate = URL.createObjectURL.bind(URL);
    URL.createObjectURL = (b) => { window.__tdbBlobs.push(b); return origCreate(b); };
    HTMLAnchorElement.prototype.click = function () {};
  })(); true`);
  await page.eval(`document.getElementById('btn-exp-csv').click(); true`);
  const csv = await page.eval(`window.__tdbBlobs[window.__tdbBlobs.length - 1].text()`);
  assert.ok(csv.includes(`"${BIG}"`), `CSV export: ${csv}`);
  assert.ok(csv.includes(`"${NEG}"`), `CSV export: ${csv}`);
  assert.ok(csv.includes(`"[${BIG2},1]"`), `CSV export nested: ${csv}`);
  await page.eval(`document.getElementById('btn-exp-json').click(); true`);
  const jsonExport = await page.eval(`window.__tdbBlobs[window.__tdbBlobs.length - 1].text()`);
  assert.ok(jsonExport.includes(`"ts": ${BIG}`), `JSON export: ${jsonExport}`);
  assert.ok(jsonExport.includes(`"ts": ${BIG2}`), `JSON export: ${jsonExport}`);
  assert.ok(jsonExport.includes(`"neg": ${NEG}`), `JSON export: ${jsonExport}`);

  // 6. JSON-array and NDJSON import emit exact INSERT literals.
  const runImport = async (text) => {
    await page.eval(`
      document.querySelector('[data-view="designer"]').click();
      document.getElementById('imp-table').value = 'big';
      document.getElementById('imp-text').value = ${JSON.stringify(text)};
      document.getElementById('imp-status').textContent = '';
      document.getElementById('btn-run-import').click();
      true
    `);
    await page.waitFor(
      "/Successfully imported|Import error/.test(document.getElementById('imp-status').textContent)",
      { what: "import finished" },
    );
    return page.eval(`document.getElementById('imp-status').textContent`);
  };

  let before = inserts.length;
  let st = await runImport(`[{"id":1,"ts":${BIG}},{"id":2,"ts":${BIG2}}]`);
  assert.ok(/Successfully imported/.test(st), `JSON-array import: ${st}`);
  assert.equal(inserts.length, before + 1);
  let ins = inserts[inserts.length - 1];
  assert.ok(ins.includes(`(1, ${BIG})`), `JSON-array INSERT: ${ins}`);
  assert.ok(ins.includes(`(2, ${BIG2})`), `JSON-array INSERT: ${ins}`);

  before = inserts.length;
  st = await runImport(`{"id":3,"ts":${NEG}}\n{"id":4,"ts":42}`);
  assert.ok(/Successfully imported/.test(st), `NDJSON import: ${st}`);
  assert.equal(inserts.length, before + 1);
  ins = inserts[inserts.length - 1];
  assert.ok(ins.includes(`(3, ${NEG})`), `NDJSON INSERT: ${ins}`);
  assert.ok(ins.includes(`(4, 42)`), `NDJSON INSERT: ${ins}`);

  // 7. Fail closed: a bare number used as an object key is still invalid JSON.
  before = inserts.length;
  st = await runImport(`{${BIG}: 1}`);
  assert.ok(/Import error/.test(st), `numeric object key must be rejected, got: ${st}`);
  assert.equal(inserts.length, before, "no INSERT may be sent for invalid input");

  console.log("studio json bigint: OK");
} catch (e) {
  failed = true;
  console.error("FAIL:", e.stack || e);
} finally {
  if (browser) await browser.close();
  studioProc.kill("SIGKILL");
  await new Promise((r) => mockUp.close(r));
  await sleep(100);
  rmSync(studioHome, { recursive: true, force: true });
}
process.exit(failed ? 1 : 0);
