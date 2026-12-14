# TrajectDB Studio

Use Studio to inspect a TrajectDB server, run SQL and import small files. Your browser connects to a local Python process. That process sends requests to TrajectDB.

!!! warning "Keep Studio private"
    Studio is a single-user tool. Keep its port on loopback. Anyone with the Studio secret can use saved connections. Never expose Studio directly to a network. Remote access requires a trusted authenticating proxy and TLS. Use a database key with no write grant for browsing. See [security, limits and troubleshooting](studio-troubleshooting.md).

## Launch Studio

Start TrajectDB using the [quickstart](../getting-started/quickstart.md). Leave it running. From the repository root in a second terminal, run the following command using [Python 3.9 or newer](https://github.com/future-agi/trajectdb/blob/main/studio/install.sh).

<!-- illustrative -->
```bash
python3 studio/server.py --target http://127.0.0.1:4318 --open
```

Studio opens the [local UI on port 5050](https://github.com/future-agi/trajectdb/blob/main/studio/server.py). If a browser does not open, open the **Browser UI** URL from the terminal. When prompted, enter the **Studio Secret** printed in that terminal. Keep the terminal output private. Press **Ctrl+C** in that terminal to stop Studio.

### Install a launcher

Use a trusted checkout pinned to a reviewed release tag or commit. The [local installer](https://github.com/future-agi/trajectdb/blob/main/studio/install.sh) copies the adjacent files. Stop any previous Studio process on the same port before launching.

<!-- illustrative -->
```bash
TRAJECTDB_URL=http://127.0.0.1:4318 ./studio/install.sh --launch
```

For subsequent launches, use the full path or add `$HOME/.local/bin` to your `PATH`.

<!-- illustrative -->
```bash
"$HOME/.local/bin/trajectdb-studio" --target http://127.0.0.1:4318 --open
```

### Run in Docker

Use this option only if TrajectDB is already reachable from the container. On Linux the host gateway cannot reach a service bound only to the host's loopback address. For the default [TrajectDB bind](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs), run Studio directly on the host. For a remote server, use its trusted HTTPS endpoint.

The [image](https://github.com/future-agi/trajectdb/blob/main/studio/Dockerfile) binds inside the container, so provide a fresh Studio secret. Publish only to host loopback. The named volume preserves profiles in the Studio user's home when the container exits. Protect access to the volume and Docker logs. Studio does not print a configured secret, so the example prints it once. Enter it when the browser prompts.

<!-- illustrative -->
```bash
STUDIO_SECRET="$(openssl rand -hex 32)"
printf 'Studio secret: %s\n' "$STUDIO_SECRET"
docker build -t trajectdb-studio ./studio
docker run --rm -p 127.0.0.1:5050:5050 \
  --add-host=host.docker.internal:host-gateway \
  -v trajectdb-studio-home:/home/studio \
  -e TRAJECTDB_STUDIO_HOME=/home/studio/.trajectdb-studio \
  -e TRAJECTDB_URL=http://host.docker.internal:4318 \
  -e TRAJECTDB_STUDIO_SECRET="$STUDIO_SECRET" \
  trajectdb-studio
```

## Check the connection

1. Open **Servers**. Choose **None** for an unauthenticated local test database, **X-API-Key** for a database key, or **Bearer Token** to paste a JWT. Studio does not sign in to an identity provider or refresh the token.
2. Set the endpoint and database, then choose **Save & Connect**. Studio accepts the launch target and saved endpoints. Reload to check that the profile persisted.
3. **Test Connection** checks reachability and latency using the public `/health` endpoint. Even **Connected!** leaves credentials unchecked. In **SQL Workbench**, run the following catalog query to check that the server returns data.

<!-- illustrative -->
```sql
-- List a bounded sample of the catalog
SELECT name, engine FROM system.tables ORDER BY name LIMIT 20;
```

On a fresh server the [example test](https://github.com/future-agi/trajectdb/blob/main/scripts/test_studio_docs.py) checks for 20 rows in the grid and a JSON response larger than 512 bytes. An empty grid or an authorization error after a successful health check has [several possible causes](studio-troubleshooting.md#troubleshooting).

## Run one statement at a time

Select one statement and press **Cmd/Ctrl+Enter** to run it alone. With no selection, **Run** sends the entire tab. Multiple statements in a single request can produce a trailing-token error.

On a disposable, writable database, try the [sample template](https://github.com/future-agi/trajectdb/blob/main/studio/index.html) under **Power Templates** (**Create Sample MergeTree + Insert + Query**). Select and run each statement one at a time: first `CREATE TABLE`, then `INSERT INTO`, and finally `SELECT`. On a fresh table `eu-west` should come first. Each rerun of the insert appends more rows.

- **Object Explorer** displays a flat table list. Changing the database selector changes the workbench query context but does not filter the list. Columns are cached by table name alone. **Preview 100 rows**, **Inspect parts** and **Insert SELECT** use the table name without its database. Qualify names in the editor when databases share table names.
- **Format** may alter string literals and `--` comments by rewriting whitespace. Review the SQL before running it. **Ctrl+Space** suggests tables, columns and common keywords.
- Click a grid row to inspect it. The elapsed time can include a browser round trip when the server omits timing. CSV and JSON download the query result. Markdown copies to the clipboard. Parquet reruns the selected SQL without the database selector.
- **Tables & Import** accepts CSV, NDJSON and JSON arrays. Use small files. Batches commit independently.
- **Vector & FTS** generates search SQL. **Dashboard** shows storage and metrics. **Cluster & Ops** shows branches, cluster information and settings when available.

Check the [display caps, export behavior and import constraints](studio-troubleshooting.md#limits) before working with a large result.

## Browse with fewer accidental writes

The `--read-only` guard applies to the entire Studio process, including every saved connection. Use a separate port and profile directory to run a second instance. Confirm **Mode: READ-ONLY** in the terminal. The browser still shows write controls.

<!-- illustrative -->
```bash
TRAJECTDB_STUDIO_HOME="$HOME/.trajectdb-studio-browse" \
  python3 studio/server.py --port 5051 --target http://127.0.0.1:4318 --read-only --open
```

This guard helps prevent accidental editor writes. Database authorization is the security boundary. Use a [read-only database key](studio-troubleshooting.md#use-a-read-only-database-key) even with this flag.

Read-only requests never create attestation keys. If the server has no attestation key yet, `SHOW ATTESTATION PUBLIC KEY`, `PROVE TRACE`, `PROVE ERASURE`, `VERIFY PROOF` and `VERIFY COMPLIANCE` return `403` until a writable request has created the key. Without a TDE master key, the server keeps a key it creates in memory only and does not write it to disk. After every restart these statements return `403` again until a writable request creates a new key. A plaintext key file already present under `kms/` is still loaded at startup when no master key is set. With a TDE master key, the key is stored encrypted under `kms/` and loaded at startup.

## Command reference

The [Studio server](https://github.com/future-agi/trajectdb/blob/main/studio/server.py) provides these options.

| Flag | Environment variable | Behavior |
|---|---|---|
| `--host` | `TRAJECTDB_STUDIO_HOST` | Listen on `127.0.0.1` by default. A non-loopback bind requires an explicit secret. |
| `--port` | `TRAJECTDB_STUDIO_PORT` | Serve the browser UI on `5050` by default. |
| `--target` | `TRAJECTDB_URL` | Default HTTP endpoint (`http://127.0.0.1:4318`, matching `trajectdb serve`'s default port). Saved profiles can select a different endpoint. |
| `--secret` | `TRAJECTDB_STUDIO_SECRET` | Override the random per-launch Studio secret. |
| `--open` | — | Open the Browser UI URL in the default browser. |
| `--read-only` | — | Restrict proxy routes and request server-side read-only checks. |
| `--insecure` | — | Disable upstream TLS certificate verification. Avoid this for remote databases. |
| `--version` | — | Print the Studio version and exit. |

## Keyboard shortcuts

| Shortcut | Action |
|---|---|
| Cmd/Ctrl+Enter | Run the selection or tab |
| Shift+Cmd/Ctrl+E | Explain the selection or tab |
| Ctrl+Space | Show autocomplete |
| Cmd/Ctrl+K | Open the command palette |
| `/` | Focus the explorer filter outside text inputs |
| Ctrl+B | Toggle the explorer |
| Alt+T | New SQL tab. Some macOS keyboards produce a different character with Option+T. Use the new-tab button there. |
| Esc | Close dialogs and autocomplete |

## Uninstall

Stop Studio and run the installer from the checkout.

<!-- illustrative -->
```bash
./studio/install.sh --uninstall
```

This leaves saved profiles, unencrypted tokens and SQL in browser storage. Follow the [separate deletion steps](studio-troubleshooting.md#remove-saved-data) to purge them.
