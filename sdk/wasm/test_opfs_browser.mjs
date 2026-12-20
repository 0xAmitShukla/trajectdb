/**
 * Real-browser OPFS locking, contention, and crash-recovery test for TrajectDB Edge WASM.
 *
 * Requires Playwright and built `sdk/wasm/trajectdb.wasm` (run on a Linux/GCP VM, not inside stubs):
 *   node sdk/wasm/test_opfs_browser.mjs
 *   BROWSER=firefox node sdk/wasm/test_opfs_browser.mjs
 */

import assert from "node:assert/strict";
import http from "node:http";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const MIME_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".wasm": "application/wasm",
};

function startStaticServer(rootDir) {
  const server = http.createServer(async (req, res) => {
    try {
      const urlPath = (req.url || "/").split("?")[0];
      if (urlPath === "/") {
        res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
        res.end("<!doctype html><meta charset=utf-8><title>opfs-test</title>");
        return;
      }
      const safeRel = path.normalize(urlPath).replace(/^(\.\.(\/|\\|$))+/, "");
      const filePath = path.join(rootDir, safeRel);
      const data = await readFile(filePath);
      const ext = path.extname(filePath);
      res.writeHead(200, { "content-type": MIME_TYPES[ext] || "application/octet-stream" });
      res.end(data);
    } catch {
      res.writeHead(404);
      res.end("not found");
    }
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      resolve({ server, url: `http://127.0.0.1:${addr.port}` });
    });
  });
}

async function loadPlaywright() {
  const override = process.env.PLAYWRIGHT_PATH;
  return import(override || "playwright");
}

async function runForBrowser(browserName, baseUrl) {
  const pw = await loadPlaywright();
  const browserType = pw[browserName];
  if (!browserType) {
    throw new Error(`Unsupported BROWSER=${browserName}; expected chromium or firefox`);
  }
  const browser = await browserType.launch({ headless: true });
  try {
    const context = await browser.newContext();
    const page1 = await context.newPage();
    const page2 = await context.newPage();
    await page1.goto(`${baseUrl}/`);
    await page2.goto(`${baseUrl}/`);

    // 1. Two tabs/pages sharing an origin + OPFS filename: second open must reject with OPFS_LOCK_HELD.
    const lockRes = await page1.evaluate(async () => {
      const mod = await import("/trajectdb_wasm.mjs");
      const rt = await mod.TrajectEdgeWasm.init("/trajectdb.wasm");
      window.__rt = rt;
      window.__mod = mod;
      const db = await rt.openFromOpfsWithWal("browser-lock.tedge");
      db.ingestSpan({ span_id: "tab1_a", trace_id: "tr_b", timestamp_ms: 1 });
      db.checkpoint();
      await db.saveToOpfs("browser-lock.tedge");
      await db.saveWalToOpfs("browser-lock.tedge");
      window.__db = db;
      return { spans: db.stats().spans };
    });
    assert.equal(lockRes.spans, 1);

    const tab2Blocked = await page2.evaluate(async () => {
      const mod = await import("/trajectdb_wasm.mjs");
      const rt = await mod.TrajectEdgeWasm.init("/trajectdb.wasm");
      window.__rt = rt;
      try {
        const db = await rt.openFromOpfsWithWal("browser-lock.tedge");
        db.close();
        return { blocked: false };
      } catch (err) {
        return { blocked: true, name: err.name, code: err.code };
      }
    });
    assert.equal(tab2Blocked.blocked, true, `${browserName}: second tab must be blocked`);
    assert.equal(tab2Blocked.name, "OpfsLockError");
    assert.equal(tab2Blocked.code, "OPFS_LOCK_HELD");

    // Releasing tab1 allows tab2 to acquire the lock and see tab1's row.
    await page1.evaluate(() => window.__db.close());
    const tab2After = await page2.evaluate(async () => {
      const db = await window.__rt.openFromOpfsWithWal("browser-lock.tedge");
      const spans = db.stats().spans;
      db.ingestSpan({ span_id: "tab2_b", trace_id: "tr_b", timestamp_ms: 2 });
      await db.saveWalToOpfs("browser-lock.tedge");
      db.close();
      return { spans };
    });
    assert.equal(tab2After.spans, 1, `${browserName}: tab2 must see tab1's row after handoff`);

    // 2. Eight concurrent opens in a single page: exactly 1 succeeds, 7 fail with OPFS_LOCK_HELD.
    const eightRes = await page1.evaluate(async () => {
      const results = await Promise.allSettled(
        Array.from({ length: 8 }, () => window.__rt.openFromOpfsWithWal("browser-8way.tedge"))
      );
      let ok = 0;
      let held = 0;
      for (const r of results) {
        if (r.status === "fulfilled") {
          ok += 1;
          r.value.close();
        } else if (r.reason && r.reason.code === "OPFS_LOCK_HELD") {
          held += 1;
        }
      }
      return { ok, held, total: results.length };
    });
    assert.equal(eightRes.ok, 1, `${browserName}: exactly 1 of 8 opens should win`);
    assert.equal(eightRes.held, 7, `${browserName}: other 7 opens should report OPFS_LOCK_HELD`);

    // 3. Reopen preserves both tabs' rows; simulated 0-byte snapshot with valid .prev recovers cleanly.
    const recoverRes = await page1.evaluate(async () => {
      const db = await window.__rt.openFromOpfsWithWal("browser-lock.tedge");
      const spans = db.stats().spans;
      db.checkpoint();
      await db.saveToOpfs("browser-lock.tedge");
      await db.saveWalToOpfs("browser-lock.tedge");
      await db.saveToOpfs("browser-lock.tedge"); // ensure .prev exists
      db.close();

      // Simulate mid-overwrite 0-byte primary snapshot.
      const root = await navigator.storage.getDirectory();
      const fh = await root.getFileHandle("browser-lock.tedge", { create: false });
      const w = await fh.createWritable();
      await w.write(new Uint8Array(0));
      await w.close();

      const healed = await window.__rt.openFromOpfsWithWal("browser-lock.tedge");
      const healedSpans = healed.stats().spans;
      healed.close();

      // Deleting primary + WAL must not resurrect from .prev.
      await root.removeEntry("browser-lock.tedge");
      await root.removeEntry("browser-lock.tedge.wal").catch(() => {});
      const fresh = await window.__rt.openFromOpfsWithWal("browser-lock.tedge");
      const freshSpans = fresh.stats().spans;
      fresh.close();
      await window.__mod.TrajectEdgeWasm.deleteFromOpfs("browser-lock.tedge");
      return { spans, healedSpans, freshSpans };
    });
    assert.equal(recoverRes.spans, 2, `${browserName}: both tabs' rows must survive reopen`);
    assert.equal(recoverRes.healedSpans, 2, `${browserName}: 0-byte main with .prev must recover`);
    assert.equal(recoverRes.freshSpans, 0, `${browserName}: deleted DB must not resurrect .prev`);

    await context.close();
    console.log(`[PASS] ${browserName}: two-tab lock, 8-way contention, crash recovery, no-resurrect`);
  } finally {
    await browser.close();
  }
}

async function main() {
  const { server, url } = await startStaticServer(__dirname);
  const targets = process.env.BROWSER ? [process.env.BROWSER] : ["chromium", "firefox"];
  try {
    for (const name of targets) {
      await runForBrowser(name, url);
    }
  } finally {
    server.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
