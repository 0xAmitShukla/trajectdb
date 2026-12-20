#!/usr/bin/env node
// Browser regression test for cross-tab Saved Queries & History persistence (TRA-355).
//
// Opens two tabs (pages) in the same headless Chrome context sharing localStorage.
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

const freePort = () =>
  new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, "127.0.0.1", () => {
      const p = s.address().port;
      s.close(() => resolve(p));
    });
  });

const mockUp = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "application/json" });
  if (req.url === "/health") return res.end(JSON.stringify({ status: "ok" }));
  res.end(JSON.stringify({ columns: ["n"], rows: [{ n: 1 }], row_count: 1 }));
});
await new Promise((r) => mockUp.listen(0, "127.0.0.1", r));
const upUrl = `http://127.0.0.1:${mockUp.address().port}`;

const studioHome = mkdtempSync(path.join(tmpdir(), "tdb-355-home-"));
const studioPort = await freePort();
const studioBase = `http://127.0.0.1:${studioPort}`;
const secret = "test-secret-355";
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
  const pageA = await browser.newPage();
  const pageB = await browser.newPage();

  const reloadPage = async (p) => {
    await p.goto("about:blank");
    await p.goto(`${studioBase}/#secret=${secret}`);
    await p.waitFor("document.getElementById('sql-editor') !== null", { what: "studio loaded" });
    // The editor is static markup; the Saved Queries list is drawn only once the catalog has
    // loaded. Wait for the sidebar so the checks below read the drawn list, not the placeholder.
    await p.waitFor("document.querySelector('#tree-body .tree-sec-hdr') !== null", {
      what: "sidebar rendered",
    });
  };
  await reloadPage(pageA);
  await reloadPage(pageB);

  const savedNames = (p) =>
    p.eval(`[...document.querySelectorAll('#tree-body [data-act="open-saved"] .name')].map(el => el.textContent)`);
  const saveInPage = async (p, sql, name) => {
    await p.send("Runtime.evaluate", {
      expression: `
        window.prompt = () => ${JSON.stringify(name)};
        document.getElementById('sql-editor').value = ${JSON.stringify(sql)};
        document.getElementById('sql-editor').dispatchEvent(new Event('input'));
        document.getElementById('btn-save-query').click();
        true
      `,
      returnByValue: true,
    });
    await sleep(100);
  };
  const typeInPage = async (p, ch) => {
    await p.eval(`
      document.getElementById('sql-editor').value += ${JSON.stringify(ch)};
      document.getElementById('sql-editor').dispatchEvent(new Event('input'));
      true
    `);
    await sleep(100);
  };

  // 1a. A saves 'Weekly latency review', B types one char; check live refresh (3) + reload (1).
  await saveInPage(pageA, "SELECT 1", "Weekly latency review");
  assert.ok((await savedNames(pageA)).includes("Weekly latency review"));
  assert.ok(
    (await savedNames(pageB)).includes("Weekly latency review"),
    "Check 3: B's sidebar must update live when A saves",
  );
  await typeInPage(pageB, " ");
  await reloadPage(pageA);
  await reloadPage(pageB);
  assert.ok(
    (await savedNames(pageA)).includes("Weekly latency review"),
    "Check 1: saved query must survive typing in B (after reload A)",
  );
  assert.ok(
    (await savedNames(pageB)).includes("Weekly latency review"),
    "Check 1: saved query must survive typing in B (after reload B)",
  );

  // 1b. A saves 'A2', B runs a query, switches tab, and saves 'B query'.
  await saveInPage(pageA, "SELECT 2", "A2");
  await pageB.eval(`document.getElementById('btn-run-sql').click(); document.getElementById('btn-add-tab').click(); true`);
  await sleep(200);
  await saveInPage(pageB, "SELECT 3", "B query");
  await reloadPage(pageA);
  const afterBoth = await savedNames(pageA);
  assert.ok(afterBoth.includes("A2") && afterBoth.includes("B query") && afterBoth.includes("Weekly latency review"));

  // 2. Delete survives another tab: A deletes 'Weekly latency review', B types, reload both.
  await pageA.eval(`
    const item = [...document.querySelectorAll('#tree-body [data-act="open-saved"]')].find(el => el.textContent.includes('Weekly latency review'));
    item.querySelector('[data-act="del-saved"]').click();
    true
  `);
  await sleep(100);
  await typeInPage(pageB, "x");
  await reloadPage(pageA);
  await reloadPage(pageB);
  assert.ok(!(await savedNames(pageA)).includes("Weekly latency review"), "Check 2: deleted query must not come back in A");
  assert.ok(!(await savedNames(pageB)).includes("Weekly latency review"), "Check 2: deleted query must not come back in B");

  // 4. Positive control: single tab save, type, reload, delete, reload, and 60-entry cap.
  await saveInPage(pageA, "SELECT 4", "Solo");
  await typeInPage(pageA, " ");
  await reloadPage(pageA);
  assert.ok((await savedNames(pageA)).includes("Solo"));
  await pageA.eval(`
    const item = [...document.querySelectorAll('#tree-body [data-act="open-saved"]')].find(el => el.textContent.includes('Solo'));
    item.querySelector('[data-act="del-saved"]').click();
    true
  `);
  await reloadPage(pageA);
  assert.ok(!(await savedNames(pageA)).includes("Solo"));

  for (let i = 0; i < 65; i++) {
    await saveInPage(pageA, `SELECT ${i}`, `Cap_${i}`);
  }
  const capped = await savedNames(pageA);
  assert.equal(capped.length, 60, `Check 4: saved queries must be capped at 60, got ${capped.length}`);

  console.log("studio saved queries sync: OK");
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
