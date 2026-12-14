# TrajectDB Edge for WebAssembly

Use this local database from a browser ES module or [Node.js 20 and later](https://github.com/future-agi/trajectdb/blob/main/sdk/wasm/package.json). The SDK runs inside your process. It needs no database URL, server role or API key.

## Install and try a query

Use the [release asset instructions](https://future-agi.github.io/trajectdb/playground/#from-a-release) for a checksum-verified `trajectdb-wasm-<tag>.tar.gz` from a GitHub release. Extract into `wasm-sdk` before installing that directory with npm. The HTTP TypeScript SDK in `sdk/typescript` is a separate package. No registry login is needed for a local SDK install.

Alternatively, from the repository root, run this example against the committed files. The [documentation test](https://github.com/future-agi/trajectdb/blob/main/scripts/test_studio_docs.py) executes it offline.

<!-- illustrative -->
```bash
node --input-type=module <<'JS'
import { webcrypto } from "node:crypto";
import { readFile } from "node:fs/promises";
import { TrajectEdgeWasm } from "./sdk/wasm/trajectdb_wasm.mjs";

globalThis.crypto ??= webcrypto;
const runtime = await TrajectEdgeWasm.init(await readFile("sdk/wasm/trajectdb.wasm"));
const db = runtime.open();
db.ingestMessages("notes", [{ role: "user", content: "Save this." }], { model: "local" });
const snapshot = db.saveBytes();
db.close();

const restored = runtime.openBytes(snapshot);
console.log(JSON.stringify(restored.querySql("SELECT trace_id FROM spans").rows));
restored.close();
JS
```

Expect `[["notes"]]`. The example reopens an in-memory snapshot. To retain it after exit, write the returned bytes to a file and load those bytes on the next start.

## Storage and access

| [Method](https://github.com/future-agi/trajectdb/blob/main/sdk/wasm/trajectdb_wasm.mjs) | Resource | Required access |
|---|---|---|
| `TrajectEdgeWasm.init` | Local WASM bytes or a URL | Read the asset or fetch it with the browser's origin policy |
| `open`, `ingestMessages`, `querySql` | In-process database | An open runtime or instance |
| `saveBytes`, `openBytes` | Snapshot in memory | The application handles durable storage |
| `openFromOpfsWithWal` | Snapshot and sibling WAL in OPFS | A secure browser context with access to the origin's storage |
| `checkpoint`, `saveToOpfs`, `saveWalToOpfs` | In-memory checkpoint, then two separate OPFS writes | Writable origin storage |
| `close` | Local instance | Save any needed state before releasing the handle |

WASM does not automatically checkpoint. A checkpoint resets the pending WAL. Persist the snapshot before saving the new WAL, then reopen with the same filename and origin. The [browser example](https://future-agi.github.io/trajectdb/playground/#save-and-reopen-in-a-browser) demonstrates a full round trip.
