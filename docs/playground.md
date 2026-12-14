# Browser WASM playground

Run TrajectDB Edge in your browser. Once the page and WebAssembly assets load, the database runs locally. You do not need a TrajectDB server.

[Open the playground in a new tab](playground/app.html){ .md-button .md-button--primary target="_blank" }

<iframe src="app.html" title="TrajectDB WASM playground" style="width:100%;height:760px;border:0;" loading="lazy"></iframe>

## Try the demo

| [Workspace](playground/app.html) | Try this |
|---|---|
| SQL Console | Choose a table in the sidebar and run the generated query. Try the aggregation presets after adding sample data. |
| Vector & Memory | Seed documents, run hybrid search and compare results with a historical memory lookup. |
| Agent Chat & Dedup | Add turns and compare the raw conversation size with the bytes stored after deduplication. |
| WAL & P2P Sync | Inspect the write-ahead log (WAL), replay the recovery example or synchronize two local instances. |

Check the storage indicator before reloading. The demo [tries OPFS, then IndexedDB, then memory](playground/playground.js). In-memory data disappears on reload. Browser storage belongs to the site and can be cleared or evicted.

## Get the SDK files

The examples below use the [WASM SDK](https://github.com/future-agi/trajectdb/tree/main/sdk/wasm), which exposes more APIs than the demo. For native applications see [Swift](https://github.com/future-agi/trajectdb/tree/main/sdk/swift) or [Android Kotlin with JNI](https://github.com/future-agi/trajectdb/tree/main/sdk/android).

Choose one way to create a fresh `wasm-sdk` directory.

### From a release

Download `trajectdb-wasm-<tag>.tar.gz` and the matching `.tar.gz.sha256` file from the same [trusted release](https://github.com/future-agi/trajectdb/releases). In a new directory containing only that pair, use Bash, GNU coreutils and tar. The [release archive](https://github.com/future-agi/trajectdb/blob/main/.github/workflows/release.yml) contains files at the root, so extract into a directory you create.

<!-- illustrative -->
```bash
(
  set -eu
  set -- trajectdb-wasm-*.tar.gz
  test "$#" -eq 1
  test -f "$1"
  sha256sum -c "$1.sha256"
  mkdir wasm-sdk
  tar -xzf "$1" -C wasm-sdk
)
```

### From a checkout

In Bash at the repository root, copy the committed SDK assets without rebuilding them.

<!-- illustrative -->
```bash
mkdir wasm-sdk
cp sdk/wasm/{package.json,trajectdb.wasm,trajectdb_wasm.mjs,trajectdb_wasm.d.ts} wasm-sdk/
```

## Query in Node.js

Run this in the parent directory of `wasm-sdk` with [Node.js 20 or newer](https://github.com/future-agi/trajectdb/blob/main/sdk/wasm/package.json) and npm. Install the local directory. The HTTP TypeScript SDK in `sdk/typescript` is a different package.

<!-- illustrative -->
```bash
npm install --offline --ignore-scripts --no-audit --no-fund ./wasm-sdk
mkdir -p src
cat > src/query.mjs <<'JS'
import { webcrypto } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { TrajectEdgeWasm } from "@future-agi/trajectdb-edge";

globalThis.crypto ??= webcrypto;
const resolve = createRequire(import.meta.url).resolve;
const file = resolve("@future-agi/trajectdb-edge/trajectdb.wasm");
const runtime = await TrajectEdgeWasm.init(await readFile(file));
const db = runtime.open();
db.ingestMessages("demo", [{ role: "user", content: "What changed?" }], { model: "local" });
console.log(JSON.stringify(db.querySql("SELECT trace_id, model FROM spans").rows));
db.close();
JS
node src/query.mjs
```

Expect `[["demo","local"]]`. The module resolves the exported WASM file relative to the installed package. It can run from a nested source directory. The Web Crypto assignment supplies the built-in Node implementation on runtimes where the global is absent.

## Save and reopen in a browser

Use a browser with Origin Private File System (OPFS) support. From the parent directory of `wasm-sdk`, create a small page and serve it locally with Python.

<!-- illustrative -->
```bash
cat > wasm-sdk/reopen.html <<'HTML'
<!doctype html>
<meta charset="utf-8">
<title>Reopen a local TrajectDB database</title>
<pre id="result">Opening database…</pre>
<script type="module">
  import { TrajectEdgeWasm } from "./trajectdb_wasm.mjs";

  const runtime = await TrajectEdgeWasm.init("./trajectdb.wasm");
  const file = "local-demo.tedge";
  const db = await runtime.openFromOpfsWithWal(file);
  db.ingestMessages("browser", [{ role: "user", content: "Keep this note." }], { model: "local" });
  db.checkpoint();
  await db.saveToOpfs(file);
  await db.saveWalToOpfs(file);
  db.close();

  const reopened = await runtime.openFromOpfsWithWal(file);
  const result = reopened.querySql("SELECT trace_id, model FROM spans LIMIT 1");
  document.querySelector("#result").textContent = JSON.stringify(result.rows);
  reopened.close();
</script>
HTML
python3 -m http.server 8050 --bind 127.0.0.1 --directory wasm-sdk
```

Open [the local page](http://127.0.0.1:8050/reopen.html). Expect `[["browser","local"]]` on a fresh origin. Stop the file server with Ctrl+C.

The [WASM engine](https://github.com/future-agi/trajectdb/blob/main/src/edge.rs) does not automatically checkpoint the in-memory WAL. A checkpoint clears the pending WAL, so saving only that log would omit the checkpointed data. Persist the snapshot first, then the remaining WAL. These are [separate file writes](playground/trajectdb_wasm.mjs). Wait for both to finish before closing the page.

## Verify the committed browser build

From the repository root, run the same size and runtime checks used by the [documentation test](https://github.com/future-agi/trajectdb/blob/main/scripts/test_studio_docs.py).

<!-- illustrative -->
```bash
node sdk/wasm/test_wasm_e2e.mjs docs/playground/trajectdb.wasm
```

The first result prints the measured raw and gzip sizes for the supplied binary. The [shared budget](https://github.com/future-agi/trajectdb/blob/main/sdk/wasm/test_wasm_e2e.mjs) is 600 KiB (614,400 B) raw and 215 KiB (220,160 B) gzip (also enforced by the [edge build script](https://github.com/future-agi/trajectdb/blob/main/scripts/build_edge_targets.sh)). The build script checks the wasm-opt output (the rustc output when wasm-opt is not installed) when it syncs `docs/playground/` and when it stages `target/npm-stage/`, and CI runs this test on `target/npm-stage/trajectdb.wasm`. Gzip size is DEFLATE level 9: the script uses `gzip -9` and the test uses Node `zlib.gzipSync` at level 9, so their byte counts can differ slightly. These are ceilings. The exact sizes vary with the compiler, compressor and optimization pass.

## Rebuild the browser assets

For a source build, install Rust with rustup, Node.js and the Binaryen tools, including `wasm-opt`. The [build script](https://github.com/future-agi/trajectdb/blob/main/scripts/build_edge_targets.sh) tries `wasm-opt` with `-O1` and `-Oz` when present and keeps the candidate that best fits the size budget. Without it the unoptimized copy can exceed the budget. This command replaces the files under `docs/playground/`. The checked-in SDK binary is separate.

<!-- illustrative -->
```bash
rustup target add wasm32-unknown-unknown
./scripts/build_edge_targets.sh wasm
node sdk/wasm/test_wasm_e2e.mjs docs/playground/trajectdb.wasm
```
