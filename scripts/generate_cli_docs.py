#!/usr/bin/env python3
"""Generate reference pages from TrajectDB's Rust dispatch, parser and limits."""
import argparse
from functools import cache
from math import prod
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
REPO = "https://github.com/future-agi/trajectdb/blob/main/src/"


@cache
def source(name):
    return (ROOT / f"src/{name}.rs").read_text()


def location(name, match):
    line = source(name).count("\n", 0, match.start()) + 1
    return f"[{name}.rs:{line}]({REPO}{name}.rs#L{line})"


COMMANDS = {
    "serve": "Open a storage node and start protocol listeners.",
    "reader": "Mount object-store prefixes for read-only queries.",
    "coordinator": "Route requests to shards and merge results.",
    "raft": "Start a control-plane peer.",
    "compactor": "Compact remote segments once or on a schedule.",
    "pg-mirror": "Consume a PostgreSQL logical replication slot.",
    "gc": "Reclaim unreferenced objects after the grace period.",
    "healthcheck": "Probe a URL and check its response status.",
    "flush": "Ask the remote node to flush buffered data.",
    "migrate": "Plan, validate, inspect status or apply migrations with `up`.",
    "backup": "Snapshot local state. In remote mode the server owns the output path.",
    "restore": "Install a verified snapshot in a stopped database directory.",
    "verify-backup": "Check a local backup against its manifest.",
    "verify-compliance": "Verify online or saved evidence with a trusted public key.",
    "audit-upgrade": "Verify a legacy v1 audit archive and initialize a checkpointed ledger offline.",
    "doctor": "Inspect local state or query the remote diagnostic endpoint.",
    "check-table": "Check a table’s stored parts.",
    "shell": "Start an interactive SQL session.",
    "query": "Run one SQL statement or a file.",
    "ingest": "Read a local spans or OTLP file.",
    "bulk-convert": "Build shards from input files, with optional companion data.",
    "demo": "Seed a development dataset.",
    "quickstart": "Run a loopback demo, optionally with seed data.",
    "bench": "Run local developer benchmarks.",
    "stats": "Read statistics for a local database.",
    "compact": "Compact storage locally or request remote compaction.",
    "rebuild-fst": "Rebuild text index sidecars on flushed segments.",
    "pack": "Archive a stopped directory into a .tdb file.",
    "unpack": "Expand a .tdb file into a separate directory.",
    "scrub": "Check local storage integrity.",
}

# Defaults with a common interpretation across the relevant command parsers.
DEFAULTS = {
    "nvme-cache-gb": "Unset (MiB options apply)", "rate-limit-rps": "Off",
    "pg-max-conns": "256 connections", "drain-secs": "2 s",
    "clickhouse-tcp-port": "0 (off)", "kms-cache-ttl-secs": "300 s",
    "block-cache-mb": "64 MiB", "block-cache-bytes": "67,108,864 bytes",
    "max-query-ms": "30,000 ms", "max-query-memory-mb": "256 MiB",
    "wal-fsync-every": "1 (sync each append or group)", "scrub-interval-secs": "3,600 s",
    "manifest-poll-ms": "500 ms", "nvme-cache-mb": "4,096 MiB if enabled",
    "nvme-cache-max-mb": "Alias of --nvme-cache-mb", "object-store-prefix": "trajectdb",
    "multi-raft-heartbeat-ms": "40 ms", "multi-raft-election-timeout-ms": "300 ms",
    "max-fanin-mb": "64 MiB", "shard-connect-timeout-ms": "1,500 ms",
    "pg-port": "5432", "pg-tls-mode": "prefer", "pg-db": "postgres", "pg-user": "postgres", "compat-columns": "peerdb",
    "max-tx-buffer-mb": "64 MiB", "max-tx-buffer-ops": "250,000 operations",
    "tx-spill-threshold-mb": "32 MiB", "max-tx-spill-mb": "4,096 MiB",
    "flush-max-rows": "4,096 rows", "flush-interval-ms": "250 ms",
    "status-interval-secs": "10 s", "max-slot-lag-mb": "4,096 MiB",
    "pgoutput-proto-version": "1", "kms-key-id": "trajectdb-master",
}
OVERRIDES = {
    "raft": {"id": "POD_NAME ordinal + 1, otherwise required"},
    "pg-mirror": {"metrics-bind": "Off. Falls back to --health-bind",
                  "health-bind": "Alias for --metrics-bind", "snapshot-parallelism": "1 worker", "error-policy": "fail-closed",
                  "dlq-table": "_trajectdb_cdc_dlq with dead-letter policy",
                  "checkpoint": "./pg_mirror_&lt;slot&gt;.pgcd"},
    "serve": {"gc-grace-secs": "3,600 s (minimum 60 s)",
              "pii-redact": "Off. Filters [span fields and SQL previews](../operations/production-deployment.md#span-redaction).",
              "copy-allowed-dir": "`backups/` and `exports/` under the data directory",
              "workers": "16", "bind": "127.0.0.1:4318", "data": "./trajectdb_data",
              "node-id": "POD_NAME, HOSTNAME, then node-0. With --object-store-primary, the first start saves it to object_store_node_id under --data and reuses it",
              "compression-profile": "balanced"},
    "reader": {"workers": "16", "bind": "127.0.0.1:4318", "data": "Temporary directory",
               "node-id": "POD_NAME, HOSTNAME, then reader-0"},
    "coordinator": {"workers": "32", "bind": "0.0.0.0:4318 (bind guard applies)"},
    "demo": {"data": "./trajectdb_data"},
    "quickstart": {"bind": "127.0.0.1:4318", "pg-bind": "127.0.0.1:5432",
                   "data": "./trajectdb_quickstart"},
}


# These values come directly from the Rust parser. A changed expression must
# be reviewed instead of silently degrading an operational default to Unset.
LITERAL_DEFAULTS = {
    "raft": {"bind": " (non-loopback, requires mutual TLS by default)", "data": ""},
    "compactor": {"interval-secs": " s", "gc-grace-secs": " s", "keep-manifests": " manifests",
                  "max-segments": " segments", "max-rows": " rows", "worker-id": ""},
    "gc": {"gc-grace-secs": " s", "keep-manifests": " manifests"},
    "healthcheck": {"url": "", "timeout-secs": " s"},
    "flush": {"url": "", "timeout-secs": " s"},
    "serve": {"multi-raft-sni": ""},
    "coordinator": {"multi-raft-sni": ""},
    "query": {"format": " (also json, tsv, csv)"},
}


def literal_default(body, flag):
    match = re.search(
        rf'\.val(?:_or_env)?\(\s*"--{re.escape(flag)}"[^;]*?'
        r'(?:\.unwrap_or\(([\d_]+)\)|\.unwrap_or_else\(\|\|\s*(?:PathBuf::from\()?"([^"]+)")',
        body)
    if not match:
        raise ValueError(f"Review the Rust default for --{flag}")
    return f"{int(match[1]):,}" if match[1] else match[2]


def parser_defaults(name, body, values):
    result = {}
    for flag, suffix in LITERAL_DEFAULTS.get(name, {}).items():
        if "--" + flag not in values:
            raise ValueError(f"Missing {name} --{flag} in parser")
        result[flag] = literal_default(body, flag) + suffix
    if name == "compactor":
        result["worker-id"] = "POD_NAME, HOSTNAME, then " + result["worker-id"]
        if 'env::temp_dir().join(format!("trajectdb_compactor_{worker_id}"))' not in body:
            raise ValueError("Review default compactor scratch path")
        result["scratch-dir"] = "OS temporary directory / `trajectdb_compactor_{worker_id}`"
    elif name == "coordinator":
        result["multi-raft-sni"] += " (after --raft-sni and its environment fallback)"
    elif name == "bench":
        counts = {}
        for m in re.finditer(
            r'flag_val\(args,\s*"--(\w+)"\)[\s\S]{0,80}?unwrap_or\(([\d_]+)\)|count\("--(\w+)",\s*([\d_]+)\)',
            body,
        ):
            k = m.group(1) or m.group(3)
            v = m.group(2) or m.group(4)
            counts[k] = v
        for flag in ("traces", "turns"):
            result[flag] = str(int(counts[flag]))
    for flag in ("s3-access-key-env", "s3-secret-key-env", "s3-session-token-env"):
        if "--" + flag in values:
            result[flag] = "Variable name `" + literal_default(source("bin/trajectdb"), flag) + "`"
    return result


def repeated_values(code):
    """Collect literal multi-value reads. Fail if Rust switches to dynamic flag names."""
    calls = re.findall(r'\.\s*vals\s*\(([^)]*)\)', code)
    names = set()
    for arg in calls:
        value = re.fullmatch(r'\s*"(--[\w-]+)"\s*,?\s*', arg)
        if not value:
            raise ValueError(f"Cannot classify repeated CLI argument {arg!r}")
        names.add(value[1])
    return names


def preparsed_values(prefix):
    """bulk-convert collects repeatable options before calling ParsedArgs::parse."""
    return set(re.findall(r'\btok\s*==\s*"(--[\w-]+)"', prefix))


def command_specs():
    code = source("bin/trajectdb")
    functions = dict(re.findall(r"^fn (\w+)\(.*?\n(.*?)^\}", code, re.M | re.S))
    functions["from_parsed"] = code.split("impl CliHttpOpts {", 1)[1].split("\n}", 1)[0]
    cors_helper = functions["parse_cors_allow_origins"]
    cors_env = re.findall(r'"(TRAJECTDB_CORS_ALLOW_ORIGINS?)"', cors_helper)
    if not cors_env:
        raise ValueError("Update the repeatable CORS mappings")
    for names, function in re.findall(r'^ +("[^\n]+?") => (cmd_\w+)\(', functions["main"], re.M):
        name, *aliases = re.findall(r'"([^"]+)"', names)
        # Internal SDK helpers for embedded bundle/session lock protocols.
        if function in {"cmd_embedded_bundle", "cmd_embedded_session"}:
            continue
        body = functions[function]
        if name in {"pack", "unpack"}:
            yield name, aliases, [], [], {}, body
            continue
        if name == "demo":
            yield name, aliases, ["--data"], [], {"--data": "TRAJECTDB_DATA_DIR"}, body
            continue
        if name == "bench":
            yield name, aliases, ["--traces", "--turns"], [], {}, body
            continue
        parsed = re.search(r"ParsedArgs::parse\([^,]+,\s*&\[([^\]]*)\],\s*&\[([^\]]*)\]", body)
        if not parsed:
            raise ValueError(f"{name}: cannot extract parser")
        values, switches = (re.findall(r'"(-[\w-]+)"', group) for group in parsed.groups())
        values += sorted(preparsed_values(body[:parsed.start()]))
        if 'a == "--help"' in body[:parsed.start()]:
            switches += ["--help", "-h"]
        # Resolve helper calls for shared TLS, storage, and client configuration.
        used = body
        for helper in re.findall(r"\b(\w+)\(\s*&parsed\b", body):
            used += "\n" + functions.get(helper, "")
        if "CliHttpOpts::from_parsed" in body:
            used += functions["resolve_cli_api_key"]
        environments = dict(re.findall(
            r'(?:val|bool)_or_env\(\s*"([^"]+)",\s*"([A-Z_0-9]+)"', used))
        if "parse_cors_allow_origins(&parsed)" in body:
            for flag in repeated_values(cors_helper):
                environments[flag] = ", ".join(cors_env)
        if name == "serve":
            if 'env::var("TRAJECTDB_GC_GRACE_SECS")' not in body:
                raise ValueError("Review stateless GC grace precedence")
            environments["--gc-grace-secs"] += ", TRAJECTDB_GC_GRACE_SECS"
        # WAN configuration declares its flag/environment pairs in a table.
        if "parsed.val_or_env(flag, var)" in used:
            environments.update(re.findall(
                r'\("(--wan-[\w-]+)",\s*"(TRAJECTDB_WAN_[A-Z_0-9]+)"\)', used))
        # The coordinator's positive-integer closure forwards its arguments to val_or_env.
        if "parsed.val_or_env(flag, variable)" in body:
            environments.update(re.findall(r'positive\(\s*"(--[\w-]+)",\s*"([A-Z_0-9]+)"', body))
        # Lake flags fall back to comma-separated variables in lake_policy, which a command
        # reaches directly or through open_local_sql.
        if "--lake-local-root" in values:
            if "lake_policy(" not in used:
                raise ValueError(f"{name}: review how the lake flags reach lake_policy")
            lake_env = re.findall(
                r'settings\(parsed\.vals\("(--lake-[\w-]+)"\),\s*"([A-Z_0-9]+)"\)',
                functions["lake_policy"])
            if len(lake_env) != 2:
                raise ValueError("Review the lake access environment mappings")
            environments.update(lake_env)
        for flag in values + switches:
            suffix = flag.lstrip("-").upper().replace("-", "_")
            if suffix == "DATA":
                suffix = "DATA_DIR"
            if f'env::var("TRAJECTDB_{suffix}")' in used:
                environments.setdefault(flag, f"TRAJECTDB_{suffix}")
        yield name, aliases, values, switches, environments, body


def cli_and_config(binary):
    cli = ["""# Command-line reference

This page describes the development build. Check `trajectdb --version` and `trajectdb --help` on the installed binary. A package with a matching version string can have a different command set. The Unix-only `embedded-open` and `embedded-pack` actions are internal SDK helpers. The [dispatcher](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) also accepts `help` and `version`. Follow each command link for the parser’s flag table.

## Commands {#commands}

| Command | Alias | Purpose |
| --- | --- | --- |"""]
    config = ["""# Configuration

Use `--flag value` or `--flag=value` for value options. Enable a switch with `--flag` or an equals form such as `--flag=true`, `--flag=1` or `--flag=yes`. The parser accepts these true values case-insensitively. Other equals values do not set the switch and do not cancel a previous flag or a true environment setting.

For directly mapped values, an explicit option generally takes precedence over a nonempty environment variable. On `serve` the GC grace setting checks `--gc-grace-secs`, `TRAJECTDB_STATELESS_GC_GRACE_SECS` and `TRAJECTDB_GC_GRACE_SECS` in that order. The [stateless minimum](https://github.com/future-agi/trajectdb/blob/main/src/storage/stateless_ingest.rs) is 60 seconds.

The [CLI parser](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) registers the options below. The environment column records direct lookups. A dash indicates no direct mapping found. **Unset** means no value supplied to the parser. A command may require a value or derive it later from the selected backend. `-mb` size options use MiB, `-ms` milliseconds and `-secs` seconds.

## Credential inputs {#credentials}

`--s3-access-key-env`, `--s3-secret-key-env` and `--s3-session-token-env` take environment **variable names**. The [object-store setup](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) reads `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` respectively by default. Have the deployment environment provide the values. Keep secrets out of process arguments.

For client commands using `resolve_cli_api_key`, `--api-key-file` accepts a raw key or a file with `role:key` lines. The first `admin`, `superuser` or `root` entry wins, otherwise the first non-comment entry wins. `flush` uses the same selection rule. Supply a dedicated single-key file to limit access.

`pg-mirror` reads one raw key from `--api-key-file`. It does not parse a server role list. Check [authentication and TLS](../getting-started/authentication.md) for the separate server configuration.

## Worker limits {#workers}

| Listener | Effective count from `--workers` |
| --- | --- |
| [HTTP on serve and reader](https://github.com/future-agi/trajectdb/blob/main/src/server/http.rs) | Clamped to 2–256 |
| [gRPC on serve](https://github.com/future-agi/trajectdb/blob/main/src/server/grpc.rs) | Clamped to 2–128 |
| [Coordinator HTTP](https://github.com/future-agi/trajectdb/blob/main/src/cluster/coordinator.rs) | Clamped to 4–256 |

## Path and size options {#paths}

`--copy-allowed-dir` overrides the storage server's default copy roots (`backups/` and `exports/` under the data directory). See [backup and restore](../operations/backup-restore-pitr.md).

| Default root | Operations |
| --- | --- |
| `backups/` | [Backups, tape archives and PITR](../operations/backup-restore-pitr.md) |
| `exports/` | `COPY` exports and local `iceberg` / external files read or written under the allowed root ([`ENGINE =` external tables](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs)) |

For NVMe capacity, `--nvme-cache-gb` and then `TRAJECTDB_NVME_CACHE_GB` are checked before the MiB options. Use only one unit. Positive fractional GiB values are accepted.

## Server and embedded settings {#embedded}

| Setting | `serve` | Embedded `DbConfig::new` |
| --- | --- | --- |
| WAL sync | `--wal-fsync-every 1`, each append or group | `EveryN(64)`, measured in [WAL records](https://github.com/future-agi/trajectdb/blob/main/src/storage/wal.rs) |
| Query timeout | `--max-query-ms 30000` | 30 s |
| Query memory | `--max-query-memory-mb 256` | 256 MiB |
| Block cache | `--block-cache-mb 64` | 64 MiB |
| HTTP | `--bind 127.0.0.1:4318` | No listener |

### Embedded fields

The following [constructor expressions](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) apply before caller overrides.

| Field | Initial value |
| --- | --- |"""]
    constructor = source("engine").split("impl DbConfig {", 1)[1].split("\n        }\n", 1)[0]
    for field, value in re.findall(r"^ {12}(\w+): (.*?)(?:,| \{)$", constructor, re.M):
        if field == "auto_tenant_compaction":
            value = "disabled"
        config.append(f"| `{field}` | `{value}` |")
    names = set()
    multi_values = repeated_values(source("bin/trajectdb"))
    registered_values = set()
    for name, aliases, values, switches, environments, body in command_specs():
        names.add(name)
        alias = ", ".join(f"`{a}`" for a in aliases) or "—"
        cli.append(f"| [`{name}`](../reference/configuration.md#{name}) | {alias} | {COMMANDS[name]} |")
        config.append(f"\n## `{name}` {{#{name}}}\n")
        if not values and not switches:
            config.append("`" + re.search(r"usage: ([^\"]+)", body)[1] + "`")
            continue
        registered_values.update(values)
        defaults = parser_defaults(name, body, values)
        repeatable = multi_values | preparsed_values(body.split("ParsedArgs::parse(", 1)[0])
        config.extend(["| Flag | Kind | Environment | Default or omission |", "| --- | --- | --- | --- |"])
        for flag in sorted(set(values + switches)):
            key = flag.lstrip("-")
            switch = flag in switches
            fallback = DEFAULTS.get(key, "Off" if switch else "Unset")
            default = defaults.get(key, OVERRIDES.get(name, {}).get(key, fallback))
            if key == "timeout-secs" and (m := re.search(r"CliHttpOpts::from_parsed\(&parsed, (\d+)", body)):
                default = m[1] + " s"
            env = ", ".join(f"`{var}`" for var in environments[flag].split(", ")) if flag in environments else "—"
            kind = "switch" if switch else "value"
            if flag in repeatable and not switch:
                kind = "repeatable"
            config.append(f"| `{flag}` | {kind} | {env} | {default} |")
    if missing := multi_values - registered_values:
        raise ValueError(f"Unregistered repeatable CLI flags: {sorted(missing)}")
    if names != set(COMMANDS):
        raise ValueError(f"command catalogue mismatch: {names ^ set(COMMANDS)}")
    if binary:
        output = subprocess.run([binary, "--help"], check=True, capture_output=True, text=True)
        advertised = set(re.findall(r"^trajectdb ([a-z][\w-]+)", output.stdout, re.M))
        if not advertised or advertised - names:
            raise ValueError(f"unexpected command help: {advertised - names}")
    cli.append("""
## Start a node {#serve}

Follow the [quickstart](../getting-started/quickstart.md) for a loopback server. For remote traffic, configure [TLS and authentication](../getting-started/authentication.md). `serve` defaults to a 30 s query deadline, 256 MiB per query and a 64 MiB block cache. The deadline includes parsing and lock waits. A committed write can still return success after the deadline. See [configuration](../reference/configuration.md#embedded) for units and embedded settings. Both `compactor` and `gc` process stateless manifests and run grace-period orphan cleanup on the selected prefixes.

## Reader {#reader}

A reader needs an object store and the writer prefixes to mount: `--object-store-prefixes` or `TRAJECTDB_OBJECT_STORE_PREFIXES` (the flag wins), or `--object-store-prefix` for a single shard. A plain comma-separated list `P0,P1,...` numbers shards by list position. For Multi-Raft shards, give each prefix its logical shard ID as `ID=PREFIX,...` and repeat the ID for every replica prefix; if any entry starts with a numeric `ID=`, every entry must use that form and no prefix may repeat. For `X-TrajectDB-Target-Shard: ID` the reader serves the replica whose published Raft checkpoint names that shard, highest applied index first, and returns 404 if it does not mount the ID or no replica has published a checkpoint for it. In either form, a prefix that a Multi-Raft writer has tagged serves only its own group ID. With `multiRaft.enabled`, the Helm chart renders the `ID=PREFIX` form, grouping each `multiRaft.replicasPerShard` consecutive pods under one ID.

See the [reader flag table](../reference/configuration.md#reader). Set `--nvme-cache-dir` to a writable local cache and `--nvme-cache-mb 16384` for a 16 GiB budget. An explicit block cache budget is divided across mounted shards. `--manifest-poll-ms` controls polling frequency. Cold reads can lag until a writer flushes and the reader refreshes.

For `serve` and `reader`, choose a durable `--audit-log-path` or retain the default ledger under `--data`. The [archival procedure](../operations/enterprise-security.md#siem-log-growth-and-archival) covers retention, checkpoints and verification. The CLI has no automatic audit rotation command.

## Verify compliance {#verify-compliance}

For offline verification, use `trajectdb verify-compliance --bundle evidence.json --public-key attestation_pk.json`. Pass `--bundle -` for standard input. The input may be a raw bundle or the saved HTTP report, up to 16 MiB.

The online command `trajectdb verify-compliance --url http://127.0.0.1:4318 --public-key ./attestation_pk.json` fetches the report and verifies it using a previously trusted public key. For remote use select HTTPS, provide the CA and pass a protected `--api-key-file`. Fetching the key from the same server does not establish its identity independently.

The public key verifies the evidence signature. Neither `--fetch-attestation-key` nor offline verification checks a hardware quote. The default report leaves `tee_attestation_verified` false, even when a quote is attached. See [hardware attestation scope](../operations/enterprise-security.md#hardware-attestation) for the Rust library API.

## Query and interactive shell {#query}

`query` accepts a SQL argument or `-f` with a SQL file. `--format` defaults to `table` and also accepts `json`, `tsv` and `csv`. Use `shell` for a session. End SQL with a semicolon and enter each meta-command on a line of its own with an empty input buffer.

| Command | Action |
| --- | --- |
| `:help`, `\\?` | List available commands. |
| `\\dt`, `\\d table_name`, `\\l` | List tables, describe a table or list databases. |
| `:stats` | Display storage statistics. |
| `\\q`, `:q`, `:quit`, `exit`, `quit` | End the session. |

## PostgreSQL mirror {#pg-mirror}

The v1.12.0 release tag predates [pg-mirror](../guides/postgresql-cdc.md). Check `trajectdb pg-mirror --help` on your build for `--heartbeat-interval-secs`, `--max-slot-lag-hard-abort-mb` and `--allow-rebootstrap-on-missing-checkpoint`. Logical heartbeat emission, hard lag abort and missing-checkpoint rebootstrap are off by default.

PostgreSQL 15–17 is the targeted source range. The defaults are `pgoutput` v1 and one snapshot worker. Protocols 2–4 and parallel initial snapshots are optional. Keyless `REPLICA IDENTITY FULL` tables are unsupported. `DROP COLUMN` drops the destination column and records the name as retired in the checkpoint. Adding that name back drops and re-adds the destination column empty.

To [rebuild the mirror](../guides/postgresql-cdc.md#rebuild-with-a-replacement-slot) while preserving the original slot as a fallback, stop the existing consumer and start `pg-mirror` with an unused `--slot NEW_SLOT`, a fresh `--checkpoint` path and a clean destination (new `--data`, `--target-prefix` or `--target-database`), then drop the old slot in PostgreSQL only after verification. When `--slot` exists without a checkpoint, `pg-mirror` fails closed by default; `--allow-rebootstrap-on-missing-checkpoint` (`TRAJECTDB_PG_ALLOW_REBOOTSTRAP_ON_MISSING_CHECKPOINT`) explicitly truncates mirrored destination tables, drops and recreates the existing slot, and runs a fresh snapshot.

`pg-mirror` accepts a static key ring for encrypted checkpoints. External key providers are unavailable on this command. `--flush-interval-ms` has a 10 ms minimum. `--status-interval-secs` has a one-second minimum.

Use `--metrics-bind` for the separate HTTP monitor serving `/metrics`, `/readyz`, `/health`, `/healthz` and `/status`. The alias `--health-bind` applies only when neither the metrics flag nor its environment setting supplies an address. Keep this listener private.

Choose a separate checkpoint per slot. Checkpoint encryption is optional and periodic remote backups can lag the local checkpoint. Restarting an incomplete late-table backfill truncates that destination. When the destination is shared with another `--table-route-override` source, the restart stops the mirror with an error naming the table instead, and the destination must be rebuilt. Exceeding a [transaction limit](../reference/limits.md) with no remaining spill capacity stops the mirror. A snapshot or late-table backfill row over the 64 MiB [COPY row limit](../reference/limits.md) also stops the mirror with an error naming the table. The slot continues to retain WAL. Check lag, resolve the error and verify destination data before switching readers.

## Local and remote maintenance {#maintenance}

Use `--data-dir` for a stopped local directory and `--url` for a remote server where supported. Online `backup --url` requires authentication and an admin key. Pass a fresh name such as `--out snap-01`. The default location is `<data_dir>/backups/snap-01` on the server. A server configured with `--copy-allowed-dir` resolves the name under that directory instead. Use the reported `backup_dir` when verifying on the server. Offline `backup --data-dir` accepts a local destination path. Follow [backup and restore](../operations/backup-restore-pitr.md) before changing live data. See [schema migrations](../operations/schema-migrations.md) for the migration sequence.

The local `scrub` command checks local files only. For stateless objects, use online `VERIFY INTEGRITY` or the node's admin scrub endpoint. Set `--scrub-interval-secs 0` to disable background checks.

For an encrypted remote catalog, supply `gc` with the matching `--kms-key-file` or `--kms-key-env`. The [catalog reader](https://github.com/future-agi/trajectdb/blob/main/src/storage/compactor.rs) needs those keys to read `CATV3` roots before pruning `CATL3` leaves. Keep a verified backup and review [maintenance](../operations/maintenance-and-compaction.md) before running garbage collection.

## Shutdown and Kubernetes probes {#shutdown}

On Unix, `SIGINT` and `SIGTERM` start shutdown. [`serve`](https://github.com/future-agi/trajectdb/blob/main/src/bin/trajectdb.rs) starts draining enabled listeners, waits `--drain-secs` and stops listeners and background work before the final database flush. During drain, `/readyz` reports 503 and gRPC health reports that the service is unavailable. Allow additional time for WAL, content, evaluation and configured object-store I/O.

`reader` and `coordinator` also drain before stopping their listeners. `raft`, `compactor` and `pg-mirror` have their own stop procedures and do not accept `--drain-secs`.

The [shard chart](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/templates/shards.yaml) probes `/readyz` and `/healthz` on the health listener. Its `preStop` hook calls `flush` on the storage listener. For a manual equivalent, supply the shard’s HTTPS base URL, CA, client certificate and key paths, and a protected admin key file.

<!-- illustrative -->
```bash
trajectdb flush --url "$SHARD_URL/api/v1/admin/flush" --ca-cert "$CA_FILE" \\
  --client-cert "$CLIENT_CERT" --client-key "$CLIENT_KEY" \\
  --api-key-file "$ADMIN_KEY_FILE" --timeout-secs 45
```

A flush does not replace an off-node backup. See [production deployment](../operations/production-deployment.md) and the [security model](../operations/security-model.md).

## Native Edge ownership {#edge}

Native persistent opens, including encrypted opens, reserve both the snapshot and WAL
until the handle closes. A competing persistent open from the CLI or an SDK fails
immediately with `already open`. When a WAL exists, even `stats`, `query`,
`sync-manifest` and `export-ndjson` open the database for recovery. Close the owner
first. Flushing or checkpointing does not release ownership. A Rust clone is detached
from the file. After its original owner writes or checkpoints, the stale clone
rejects writes and checkpoints.

The OS releases the locks on process exit, including after a crash. The empty
`.tedge.lock` and `.tedge.wal.lock` files remain. A standalone snapshot save,
including creation or ingestion without a WAL, also leaves a `<destination>.lock`
file after the write lock is released. These files are reused. Their presence does
not mean the database is open. Do not delete them while a handle or save is active.
Persistent opens and standalone saves fail if the filesystem does not support the
required exclusive locks.

Build the edge CLI and libraries for local storage, encrypted snapshots and peer sync.

### Persistent Edge capacity and capture {#persistent-edge-capacity-and-capture}

An Edge file has a **256 MiB uncompressed snapshot limit** and **32 MiB WAL record limit** (up to 256 MiB plus 1 KiB WAL size). Telemetry writes check capacity before appending, so a write may return `edge store full` before the file reaches its nominal limit. Existing records stay in place. Export and rotate to a fresh path when the store fills. Checkpointing frees WAL space while retaining snapshot records.

Applying a peer sync page writes one WAL record for each Merkle node it adds, including nodes whose spans arrive on a later page, so a later turn that extends a synced conversation still replays after a crash. Readers from before this record type refuse such a WAL instead of skipping it. Before downgrading, open the file with the current binary and run a checkpoint.

The native C and C++ open calls use a 4 MiB initial checkpoint interval when the threshold argument is zero. With automatic checkpoints enabled, the interval grows to at least one quarter of the estimated snapshot size once the estimate reaches 4 MiB. A zero interval set later via `configure_wal` disables automatic checkpoints. Use `wal_sync` or flush the WAL to request disk sync. Acknowledgment with buffered writes alone does not guarantee power-loss durability.

## Limits

| Exit status | Interpretation |
| --- | --- |
| `0` | The command returned successfully. For probes and flush requests the HTTP response was in the success range. |
| `1` | The command returned an error, for example an unknown flag, a refused bind, a failed SQL query, migration drift during validation, a backup verification failure or a non-success probe response. |

Inspect the output as well. In particular, local `scrub` can print an unhealthy report and return zero. `check-table` reports an error if its checked parts fail. Positional archive commands require two paths.

See also the [HTTP API](http-rest-api.md), [ClickHouse TCP](clickhouse-native-tcp.md) and [PGwire and Flight SQL](pgwire-and-flight-sql.md) references.

## Not supported

Offline evidence verification requires a trusted public key. The `reader` command does not accept writes.""")
    config.append("""
## Engine environment settings {#engine-environment}

| Variable | Effect when set |
| --- | --- |
| `TRAJECTDB_SPILL_MEMORY_MB` | Positive MiB threshold for supported spill paths. [`effective_spill_threshold_bytes`](https://github.com/future-agi/trajectdb/blob/main/src/query/executor.rs) prefers an explicit threshold, then this variable, then half the active query budget with a 16 KiB floor. |
| `TRAJECTDB_DISABLE_HEDGE` | Use `1` to disable speculative range requests. |
| `TRAJECTDB_HEDGE_MIN_MS`, `TRAJECTDB_HEDGE_MAX_MS` | [`HedgeConfig::from_env`](https://github.com/future-agi/trajectdb/blob/main/src/storage/object_store.rs) defaults to 180 and 1,500 ms. The minimum is at least 1 ms and the maximum cannot fall below it. |
| `TRAJECTDB_HEDGE_MAX_RATIO_PCT` | Default 15 percent concurrent hedge budget, capped at 100 percent. |
| `TRAJECTDB_DISABLE_IO_URING` | Set to `1` to disable [Linux io_uring](https://github.com/future-agi/trajectdb/blob/main/src/storage/io_uring_io.rs). |

## Other environment inputs {#environment}

`TRAJECTDB_API_KEYS` appends server key entries. `TRAJECTDB_API_KEY` supplies a client key on supported commands. The names below also occur in the CLI implementation, including shared helpers and provider-specific lookups. Their presence alone does not enable a provider.
""")
    for key in sorted(set(re.findall(r'env::var\("([A-Z][A-Z0-9_]+)"', source("bin/trajectdb").split("#[cfg(test)]\nmod tests")[0]))):
        config.append(f"- `{key}`")
    return "\n".join(cli), "\n".join(config)

# File, Rust constant or field, human label, unit, consequence at the limit.
LIMITS = [
    ("storage/columnar_seg", "ROW_GROUP_ROWS", "Span row group", "rows", "Start a new group when the row or raw-byte threshold is reached."),
    ("storage/columnar_seg", "ROW_GROUP_MAX_RAW_BYTES", "Row group raw data", "MiB", "An oversized row can occupy its own group."),
    ("storage/columnar_seg", "GRANULE_ROWS", "Sparse mark stride", "rows", "Each mark summarizes a granule."),
    ("storage/attr_store", "TAIL_BUCKETS_V2", "Attribute overflow", "buckets", "Additional paths share hashed buckets."),
    ("storage/stateless_ingest", "DEFAULT_MAX_RETRY_BYTES", "Stateless retry budget", "MiB", "Backpressure can reject writes when the buffer fills."),
    ("storage/stateless_ingest", "flush_interval_ms", "Stateless async flush interval", "ms", "Trigger a flush of buffered spans. Outages can delay publication."),
    ("engine", "MAX_SECONDARY_FIELD_BYTES", "In-memory index text per field", "KiB", "Index a bounded text prefix."),
    ("engine", "MAX_SECONDARY_TEXT_BYTES_PER_SPAN", "In-memory index text per span", "KiB", "Limit text passed to the hot indexes."),
    ("storage/attr_store", "MAX_ATTR_KEYS_PER_SPAN", "Flattened keys per span", "keys", "Further keys are omitted from the shredded index."),
    ("storage/attr_store", "DEFAULT_MAX_DYNAMIC_PATHS", "Dynamic paths", "paths", "Additional paths go to overflow storage."),
    ("storage/attr_store", "MAX_ATTR_NESTING_DEPTH", "Object nesting", "levels", "A deeper object is stored as a canonical string."),
    ("server/http", "MAX_BODY_BYTES", "HTTP body on wire", "MiB", "Oversized request rejected."),
    ("server/http", "MAX_DECOMPRESSED_HTTP_BODY_BYTES", "HTTP decoded body", "MiB", "Decompression stops at the limit."),
    ("server/routes", "MAX_INGEST_BATCH_SPANS", "JSON ingest request", "spans", "Split the batch before retry."),
    ("ingest/otlp", "MAX_OTLP_SPANS_PER_REQUEST", "OTLP decoder", "spans", "The decoder rejects an oversized request."),
    ("server/routes", "MAX_HTTP_BLOB_DECODED_BYTES", "HTTP blob upload", "MiB", "Decoded upload rejected."),
    ("server/routes", "MAX_HTTP_IMAGE_PIXELS", "HTTP image", "pixels", "Resize before upload."),
    ("server/grpc", "MAX_GRPC_MSG_BYTES", "gRPC message", "MiB", "Message rejected."),
    ("server/grpc", "MAX_GRPC_DECOMPRESSED_BYTES", "gRPC decoded data", "MiB", "Reduce the uncompressed batch."),
    ("server/grpc", "MAX_FLIGHT_RESULT_ROWS", "Flight result", "rows", "Limit or partition the query."),
    ("server/grpc", "MAX_FLIGHT_MESSAGE_BYTES", "Flight response", "MiB", "Select fewer columns or rows."),
    ("server/grpc", "MAX_FLIGHT_INGEST_ROWS", "Flight DoPut", "rows", "Split input batches."),
    ("server/grpc", "MAX_FLIGHT_INGEST_BYTES", "Flight DoPut", "MiB", "Reduce the batch size."),
    ("engine", "max_entries", "Idempotency-Key cache", "entries", "Old entries can be evicted during subsequent checks."),
    ("engine", "ttl", "Completed response retention", "s", "A later retry can execute again. Restart clears the cache."),
    ("engine", "MAX_INMEM_FULLTEXT_DOCS", "Hot full-text index", "documents", "An incomplete index can require a scan."),
    ("engine", "MAX_AUTO_SKETCH_HNSW_NODES", "Automatic sketch index", "nodes", "Automatic indexing stops. Explicit vectors have separate behavior."),
    ("storage/materialized_views", "SEEN_MEM_SPILL_THRESHOLD", "Materialized view seen spans", "entries", "Spill to sorted storage, not a fixed deduplication window."),
    ("engine", "max_query_ms", "Query deadline", "ms", "Cooperative cancellation at a deadline check."),
    ("engine", "max_query_memory_bytes", "Query memory budget", "MiB", "Accounted operators can fail. This is not an RSS cap."),
    ("cluster/coordinator", "max_fanin_bytes", "Coordinator fan-in", "MiB", "Reduce the gathered result or review --max-fanin-mb."),
    ("storage/wal", "DEFAULT_WAL_ARCHIVE_MAX_SEGMENTS", "WAL archive count", "segments", "The oldest history is pruned."),
    ("storage/wal", "DEFAULT_WAL_ARCHIVE_MAX_BYTES", "WAL archive size", "MiB", "Byte pressure also prunes history."),
    ("streaming/pg_cdc", "max_tx_buffer_bytes", "pg-mirror without spill", "MiB", "Buffered transaction exceeding the budget fails."),
    ("streaming/pg_cdc", "max_tx_buffer_ops", "pg-mirror buffer", "operations", "Spill if enabled, otherwise fail."),
    ("bin/trajectdb", "cfg.tx_spill_threshold_bytes", "pg-mirror CLI spill threshold", "MiB", "Begin disk spill. Set --tx-spill-threshold-mb 0 to disable."),
    ("streaming/pg_cdc", "max_tx_spill_bytes", "pg-mirror transaction spill", "MiB", "Stop the transaction before exceeding the disk ceiling."),
    ("streaming/pg_cdc", "MAX_PG_COPY_LINE_BYTES", "pg-mirror COPY row", "MiB", "A snapshot or backfill row over the limit stops the mirror with an error naming the table. Hex-encoded bytea counts about twice its size."),
]


def limits():
    lines = ["""# Limits

These defaults apply to this checkout. Each layer checks its own budget. A transport can reject input before it reaches an ingest or query handler. Check [configuration](configuration.md) for overrides.

| Resource | Value | Behavior | Source |
| --- | ---: | --- | --- |"""]
    for file, symbol, label, unit, consequence in LIMITS:
        prefix = r"const " + symbol + r": \w+ =" if symbol.isupper() else re.escape(symbol) + r"(?: =|:)"
        pattern = r"\b" + prefix + r" (?:Some\(|std::time::Duration::from_secs\()?([\d_* ]+)\)?[,;]"
        match = re.search(pattern, source(file))
        if not match:
            raise ValueError(f"{file}: cannot find numeric expression for {symbol}")
        value = prod(int(n) for n in match[1].split("*"))
        if unit in {"MiB", "KiB"}:
            scale = 1024 ** (2 if unit == "MiB" else 1)
            if value % scale:
                raise ValueError(f"{symbol}: no longer a multiple of {unit}")
            value //= scale
        lines.append(f"| {label} | {value:,} {unit} | {consequence} | {location(file, match)} |")
    lines.append("""
## Retention and retries {#retention}

`TRAJECTDB_WAL_ARCHIVE_MAX_SEGMENTS` and `TRAJECTDB_WAL_ARCHIVE_MAX_BYTES` bound local retention. See [backup and restore](../operations/backup-restore-pitr.md) before relying on point-in-time recovery. A local idempotency cache is neither durable nor shared by all nodes. Use stable record identifiers and verify ambiguous writes before retrying.""")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, help="cross-check live --help output")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    cli, config = cli_and_config(args.binary)
    stale = []
    for path, text in [("interfaces/cli-reference.md", cli), ("reference/configuration.md", config),
                       ("reference/limits.md", limits())]:
        page = ROOT / "docs" / path
        content = "<!-- Generated by scripts/generate_cli_docs.py -->\n\n" + text + "\n"
        if args.check:
            if not page.is_file() or page.read_text() != content:
                stale.append(path)
        else:
            page.write_text(content)
    if stale:
        raise SystemExit("Run scripts/generate_cli_docs.py to update " + ", ".join(stale))


if __name__ == "__main__":
    main()
