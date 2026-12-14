// Minimal zero-dependency headless-Chrome driver (Chrome DevTools Protocol over the
// built-in WebSocket client of Node >= 22) used by the browser regression tests next
// to it. It only offers what those tests need: open a page, evaluate JS in it, wait
// for a condition, and record every request the page sends.
import { spawn } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

export function findChrome() {
  const cands = [
    process.env.CHROME_BIN,
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/usr/bin/google-chrome",
    "/usr/bin/google-chrome-stable",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
  ].filter(Boolean);
  return cands.find((p) => existsSync(p)) || null;
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export class Browser {
  static async launch() {
    const bin = findChrome();
    if (!bin) throw new Error("no Chrome/Chromium binary found (set CHROME_BIN)");
    const profile = mkdtempSync(path.join(tmpdir(), "tdb-chrome-"));
    const proc = spawn(
      bin,
      [
        "--headless=new",
        "--disable-gpu",
        "--no-sandbox",
        "--no-first-run",
        "--remote-debugging-port=0",
        `--user-data-dir=${profile}`,
        "about:blank",
      ],
      { stdio: ["ignore", "ignore", "pipe"] },
    );
    const wsUrl = await new Promise((resolve, reject) => {
      let buf = "";
      const t = setTimeout(() => reject(new Error("chrome did not start: " + buf)), 20000);
      proc.stderr.on("data", (d) => {
        buf += d.toString();
        const m = buf.match(/DevTools listening on (ws:\/\/\S+)/);
        if (m) {
          clearTimeout(t);
          resolve(m[1]);
        }
      });
      proc.on("exit", () => reject(new Error("chrome exited early: " + buf)));
    });
    const b = new Browser(proc, profile, wsUrl);
    await b.connect();
    return b;
  }

  constructor(proc, profile, wsUrl) {
    this.proc = proc;
    this.profile = profile;
    this.wsUrl = wsUrl;
    this.nextId = 1;
    this.pending = new Map();
    this.listeners = [];
  }

  connect() {
    return new Promise((resolve, reject) => {
      this.ws = new WebSocket(this.wsUrl);
      this.ws.onopen = () => resolve();
      this.ws.onerror = (e) => reject(new Error("cdp websocket error"));
      this.ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.id && this.pending.has(msg.id)) {
          const { resolve: res, reject: rej } = this.pending.get(msg.id);
          this.pending.delete(msg.id);
          if (msg.error) rej(new Error(JSON.stringify(msg.error)));
          else res(msg.result);
        } else if (msg.method) {
          for (const l of this.listeners) l(msg);
        }
      };
    });
  }

  send(method, params = {}, sessionId) {
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify({ id, method, params, sessionId }));
    });
  }

  async newPage() {
    const { targetId } = await this.send("Target.createTarget", { url: "about:blank" });
    const { sessionId } = await this.send("Target.attachToTarget", { targetId, flatten: true });
    const page = new Page(this, sessionId, targetId);
    await page.init();
    return page;
  }

  async close() {
    try {
      this.ws.close();
    } catch {}
    this.proc.kill("SIGKILL");
    await sleep(100);
    try {
      rmSync(this.profile, { recursive: true, force: true });
    } catch {}
  }
}

export class Page {
  constructor(browser, sessionId, targetId) {
    this.browser = browser;
    this.sessionId = sessionId;
    this.targetId = targetId;
    this.requests = [];
    this.dialogs = [];
    this.autoDialog = true; // accept confirm()/alert()/prompt() by default
    this.dialogAnswer = true;
    browser.listeners.push((m) => {
      if (m.sessionId !== sessionId) return;
      if (m.method === "Network.requestWillBeSent") {
        const r = m.params.request;
        this.requests.push({ method: r.method, url: r.url, headers: r.headers, body: r.postData });
      } else if (m.method === "Page.javascriptDialogOpening") {
        this.dialogs.push(m.params);
        if (this.autoDialog) {
          browser
            .send("Page.handleJavaScriptDialog", { accept: this.dialogAnswer }, sessionId)
            .catch(() => {});
        }
      }
    });
  }

  send(method, params) {
    return this.browser.send(method, params, this.sessionId);
  }

  async init() {
    await this.send("Page.enable");
    await this.send("Runtime.enable");
    await this.send("Network.enable");
  }

  async goto(url) {
    await this.send("Page.navigate", { url });
    // wait for load
    for (let i = 0; i < 200; i++) {
      await sleep(50);
      try {
        if ((await this.eval("document.readyState")) === "complete") return;
      } catch {}
    }
    throw new Error("page load timeout: " + url);
  }

  /** Evaluate an expression (awaited if it is a promise) and return its JSON value. */
  async eval(expr) {
    const r = await this.send("Runtime.evaluate", {
      expression: expr,
      awaitPromise: true,
      returnByValue: true,
    });
    if (r.exceptionDetails) {
      throw new Error(
        "page eval failed: " + (r.exceptionDetails.exception?.description || r.exceptionDetails.text),
      );
    }
    return r.result.value;
  }

  async waitFor(expr, { timeout = 15000, interval = 50, what = expr } = {}) {
    const end = Date.now() + timeout;
    let last;
    while (Date.now() < end) {
      try {
        last = await this.eval(expr);
        if (last) return last;
      } catch (e) {
        last = e.message;
      }
      await sleep(interval);
    }
    throw new Error(`timeout waiting for: ${what} (last=${JSON.stringify(last)})`);
  }

  clearRequests() {
    this.requests.length = 0;
  }

  async close() {
    try {
      await this.browser.send("Target.closeTarget", { targetId: this.targetId });
    } catch {}
  }
}
