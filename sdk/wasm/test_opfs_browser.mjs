/**
 * Real-browser OPFS locking, contention, and crash-recovery (SIGKILL kill-sweep) test
 * for TrajectDB Edge WASM.
 *
 * Requires Playwright and a built `sdk/wasm/trajectdb.wasm`:
 *   node sdk/wasm/test_opfs_browser.mjs
 *   BROWSER=firefox node sdk/wasm/test_opfs_browser.mjs
 *   KILL_SWEEP_DELAYS=10,40,120,300 node sdk/wasm/test_opfs_browser.mjs
 */

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import http from "node:http";
import { cp, mkdtemp, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const MIME_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".wasm": "application/wasm",
};

function startStaticServer(rootDir, wasmPathOverride = null) {
  const server = http.createServer(async (req, res) => {
    try {
      const urlPath = (req.url || "/").split("?")[0];
      if (urlPath === "/") {
        res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
        res.end("<!doctype html><meta charset=utf-8><title>opfs-test</title>");
        return;
      }
      if (urlPath === "/trajectdb.wasm" && wasmPathOverride) {
        const data = await readFile(wasmPathOverride);
        res.writeHead(200, { "content-type": "application/wasm" });
        res.end(data);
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

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function runKillWorker(browserName, baseUrl, userDataDir, dbName, extraRows, payloadBytes) {
  const pw = await loadPlaywright();
  const browserType = pw[browserName];
  const context = await browserType.launchPersistentContext(userDataDir, { headless: true });
  const page = context.pages()[0] || (await context.newPage());
  await page.goto(`${baseUrl}/`);
  await page.exposeFunction("__signalSaveStart", () => {
    process.stdout.write("SAVE_START\n");
  });

  await page.evaluate(
    async ({ dbName: name, extraRows: count, payloadBytes: bytesPerRow }) => {
      const mod = await import("/trajectdb_wasm.mjs");
      const rt = await mod.TrajectEdgeWasm.init("/trajectdb.wasm");
      const db = await rt.openFromOpfsWithWal(name);
      if (db.stats().spans !== 20) {
        throw new Error(`expected 20 base spans before kill-sweep write, got ${db.stats().spans}`);
      }
      const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
      const dec = new TextDecoder();
      const raw = new Uint8Array(bytesPerRow);
      for (let i = 0; i < count; i++) {
        let x = ((i + 1) * 0x9e3779b1) >>> 0;
        for (let j = 0; j < bytesPerRow; j++) {
          x ^= x << 13;
          x ^= x >>> 17;
          x ^= x << 5;
          raw[j] = alphabet.charCodeAt(x & 63);
        }
        db.ingestSpan({
          span_id: `extra_${String(i).padStart(3, "0")}`,
          trace_id: "tr_kill",
          name: "bulk",
          output_text: dec.decode(raw),
          timestamp_ms: 1000 + i,
        });
      }
      db.checkpoint();
      await window.__signalSaveStart();
      await db.saveToOpfs(name);
      db.close();
    },
    { dbName, extraRows, payloadBytes }
  );
  process.stdout.write("SAVE_DONE\n");
  await context.close();
}

async function runKillSweepForBrowser(browserName, baseUrl) {
  const pw = await loadPlaywright();
  const browserType = pw[browserName];
  const delays = (process.env.KILL_SWEEP_DELAYS || "5,20,50,100,200,400,800,1500")
    .split(",")
    .map((s) => Number(s.trim()))
    .filter((n) => Number.isFinite(n) && n >= 0);
  const extraRows = Number(process.env.KILL_SWEEP_EXTRA_ROWS || 120);
  const payloadBytes = Number(process.env.KILL_SWEEP_PAYLOAD_BYTES || 1024 * 1024);
  const dbName = "kill-sweep.tedge";

  const rootTmp = await mkdtemp(path.join(os.tmpdir(), `tdb-opfs-kill-${browserName}-`));
  const seedDir = path.join(rootTmp, "seed");
  try {
    // Seed 20 base rows into a clean persistent profile and close cleanly.
    const seedCtx = await browserType.launchPersistentContext(seedDir, { headless: true });
    try {
      const page = seedCtx.pages()[0] || (await seedCtx.newPage());
      await page.goto(`${baseUrl}/`);
      const seeded = await page.evaluate(async (name) => {
        const mod = await import("/trajectdb_wasm.mjs");
        const rt = await mod.TrajectEdgeWasm.init("/trajectdb.wasm");
        const db = await rt.openFromOpfsWithWal(name);
        for (let i = 0; i < 20; i++) {
          db.ingestSpan({
            span_id: `base_${String(i).padStart(2, "0")}`,
            trace_id: "tr_base",
            name: "seed",
            output_text: `base-row-${i}`,
            timestamp_ms: 100 + i,
          });
        }
        db.checkpoint();
        await db.saveToOpfs(name);
        await db.saveWalToOpfs(name);
        const spans = db.stats().spans;
        db.close();
        return spans;
      }, dbName);
      assert.equal(seeded, 20, `${browserName}: seed must commit 20 base rows`);
    } finally {
      await seedCtx.close();
    }

    const expectedTotal = 20 + extraRows;
    const outcomes = [];
    for (let idx = 0; idx < delays.length; idx++) {
      const delayMs = delays[idx];
      const trialDir = path.join(rootTmp, `trial-${idx}-${delayMs}ms`);
      await cp(seedDir, trialDir, { recursive: true });

      const child = spawn(
        process.execPath,
        [
          __filename,
          "--kill-worker",
          browserName,
          baseUrl,
          trialDir,
          dbName,
          String(extraRows),
          String(payloadBytes),
        ],
        {
          detached: true,
          stdio: ["ignore", "pipe", "pipe"],
          env: process.env,
        }
      );

      let stderr = "";
      let saveDone = false;
      child.stderr.on("data", (chunk) => {
        stderr += String(chunk);
      });

      const started = await new Promise((resolve, reject) => {
        let buf = "";
        child.stdout.on("data", (chunk) => {
          buf += String(chunk);
          if (buf.includes("SAVE_DONE")) saveDone = true;
          if (buf.includes("SAVE_START")) resolve(true);
        });
        child.once("exit", (code, sig) => {
          if (!buf.includes("SAVE_START")) {
            reject(
              new Error(
                `${browserName} kill-worker exited before SAVE_START (code=${code}, sig=${sig}): ${stderr}`
              )
            );
          }
        });
      });
      assert.equal(started, true);

      let killedMidSave = false;
      await sleep(delayMs);
      if (child.exitCode === null && !saveDone) {
        killedMidSave = true;
        try {
          process.kill(-child.pid, "SIGKILL");
        } catch {
          try {
            process.kill(child.pid, "SIGKILL");
          } catch {
            // Already exited.
          }
        }
      }
      await new Promise((resolve) => {
        if (child.exitCode !== null || child.signalCode !== null) resolve();
        else child.once("exit", () => resolve());
      });

      // Reopen the killed profile and assert either 20 base rows or all 140 rows survive (never 0).
      const checkCtx = await browserType.launchPersistentContext(trialDir, { headless: true });
      try {
        const page = checkCtx.pages()[0] || (await checkCtx.newPage());
        await page.goto(`${baseUrl}/`);
        const res = await page.evaluate(async (name) => {
          const mod = await import("/trajectdb_wasm.mjs");
          const rt = await mod.TrajectEdgeWasm.init("/trajectdb.wasm");
          const db = await rt.openFromOpfsWithWal(name);
          const spans = db.stats().spans;
          const baseCount = db.querySql(
            "SELECT span_id FROM spans WHERE trace_id = 'tr_base'"
          ).rows.length;
          db.close();
          return { spans, baseCount };
        }, dbName);
        assert.ok(
          res.spans === 20 || res.spans === expectedTotal,
          `${browserName} SIGKILL@${delayMs}ms: expected 20 or ${expectedTotal} spans, got ${res.spans}`
        );
        assert.equal(
          res.baseCount,
          20,
          `${browserName} SIGKILL@${delayMs}ms: all 20 base rows must survive`
        );
        outcomes.push(`${delayMs}ms(${killedMidSave ? "killed" : "done"})->${res.spans}`);
      } finally {
        await checkCtx.close();
        await rm(trialDir, { recursive: true, force: true }).catch(() => {});
      }
    }
    console.log(`[PASS] ${browserName}: SIGKILL kill-sweep (${outcomes.join(", ")})`);
  } finally {
    await rm(rootTmp, { recursive: true, force: true }).catch(() => {});
  }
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

  // 4. Real SIGKILL kill-sweep during saveToOpfs (20 base rows + 120 x 1 MiB -> always 20 or 140 rows).
  await runKillSweepForBrowser(browserName, baseUrl);
}

async function main() {
  if (process.argv[2] === "--kill-worker") {
    const [, , , browserName, baseUrl, userDataDir, dbName, extraRowsStr, payloadBytesStr] =
      process.argv;
    await runKillWorker(
      browserName,
      baseUrl,
      userDataDir,
      dbName,
      Number(extraRowsStr),
      Number(payloadBytesStr)
    );
    return;
  }

  const wasmPathOverride = process.env.WASM_PATH ? path.resolve(process.env.WASM_PATH) : null;
  const { server, url } = await startStaticServer(__dirname, wasmPathOverride);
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
