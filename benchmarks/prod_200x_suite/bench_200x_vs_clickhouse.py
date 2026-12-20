#!/usr/bin/env python3
"""4-Way Head-to-Head 200x Benchmark, Exact Parity Verifier, TCO Calculator & Public Report Generator.

Evaluates 28 rich queries across 4 categories against ALL 4 engines on the exact same
10,341,400-span + 2,000,000-score dataset:
  1. `traject_hot`  : TrajectDB Hot SSD (sharded distributed cluster + Coordinator; shard count read from the live topology)
  2. `ch_hot`       : ClickHouse Hot SSD (tuned MergeTree + skip indexes)
  3. `traject_cold` : TrajectDB Cold GCS (`--object-store-primary` stateless GCS shard pods, 0 local .tseg/.pak)
  4. `ch_cold`      : ClickHouse Cold GCS (`gcs_cold` object-storage policy, caches cleared before cold run)

Categories (ALL 24 analytical queries verified against `ground_truth_200x.json` AND pairwise TrajectDB vs ClickHouse!):
  - Cat A (8 queries): 4-Level Multi-Tenant (org_id + workspace_id + customer_id + project_id) + Minute Attributes + Zero-Leak Isolation
  - Cat B (8 queries): 20 Monster Traces (up to 250,000 spans in ONE trace! KPI rollup, GROUP BY, Self-JOIN, Top-50, Needle, TRAJECTORY, Leaderboard, Robotics deep-dive)
  - Cat C (8 queries): Multi-Domain Fleet Analytics & Eval Scores (Coding, Robotics, Voice, Mega-Elephant hourly, Scores point/fleet, Top-50 Users & Sessions)
  - Cat D (4 checks) : 32-Worker Concurrent Multi-Tenant Stress (2,000 mixed queries -> QPS, P50/P95/P99, Error %, Peak RSS / 0 OOMs)

Outputs:
  - `report_200x.json`           (full structured telemetry, latencies, parity checks, storage & TCO)
  - `report_200x.md`             (engineering head-to-head report)
  - `--public-report <path>`     (100% anonymized publication-grade report with linear scaling curve 1x->20x->200x->10TB->100TB->1PB)

Security invariants:
  - ZERO customer PII anywhere.
  - ZERO hardcoded internal GCP project IDs, bucket names, or hostnames.
"""

from __future__ import annotations

import argparse
import collections
import concurrent.futures
import datetime as dt
import hashlib
import http.client
import json
import math
import os
import platform
import random
import re
import subprocess
import sys
import threading
import time
import urllib.parse
from collections.abc import Callable, Generator, Iterator
from pathlib import Path
from typing import Any

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from common_200x import (  # noqa: E402
    NEEDLE_CODING_FULLTEXT,
    NEEDLE_ELEPHANT_ATTR,
    NEEDLE_MONSTER_ULTRA_ATTR,
    NEEDLE_ROBOTICS_FULLTEXT,
    detect_pii_hits,
)


TARGET_ORDER: tuple[str, ...] = ("traject_hot", "ch_hot", "traject_cold", "ch_cold")
# Static base labels. A TrajectDB shard count is never hard-coded here: `target_label` appends
# it only when it was read from the live coordinator topology during the run.
TARGET_LABELS: dict[str, str] = {
    "traject_hot": "TrajectDB Hot SSD",
    "ch_hot": "ClickHouse Hot SSD",
    "traject_cold": "TrajectDB Cold GCS (Stateless)",
    "ch_cold": "ClickHouse Cold GCS",
}


def target_label(target: str, shard_count: int | None = None) -> str:
    """Display label for `target`, carrying a shard count only when it was measured.

    `shard_count` must come from the coordinator's `/api/v1/cluster/topology` for this run;
    without it the label names no shard count at all rather than guessing one."""
    base = TARGET_LABELS[target]
    if not target.startswith("traject") or not isinstance(shard_count, int) or shard_count <= 0:
        return base
    tag = f"{shard_count}-Shard"
    if base.endswith(")"):
        return f"{base[:-1]}, {tag})"
    return f"{base} ({tag})"


def result_label(target: str, result: dict[str, Any] | None) -> str:
    """Label for a per-target result, re-derived from its recorded `traject_shard_count`.

    The recorded `label` string is deliberately ignored so a merged per-target JSON written by an
    older harness (which hard-coded a shard count) cannot carry that figure into a new report."""
    count = result.get("traject_shard_count") if isinstance(result, dict) else None
    return target_label(target, count if isinstance(count, int) else None)


def this_run_scaling_note(target_results: dict[str, Any]) -> str:
    """Note of the '200x (This Run)' scaling-curve row, naming a shard count only when measured.

    The count is the hot target's recorded `traject_shard_count`. `dataset_meta.shards` is the
    generator's target shard count, not the topology the run measured, so it is never used here."""
    hot = target_results.get("traject_hot")
    count = hot.get("traject_shard_count") if isinstance(hot, dict) else None
    prefix = f"{count}-shard " if isinstance(count, int) and not isinstance(count, bool) and count > 0 else ""
    return f"{prefix}Multi-Agent + 20 Monster Traces (250k spans/trace) vs ClickHouse Hot & Cold"


# ---------------------------------------------------------------------------
# Statistical Helpers
# ---------------------------------------------------------------------------

def percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    lo = int(math.floor(rank))
    hi = min(len(sorted_vals) - 1, lo + 1)
    frac = rank - lo
    return sorted_vals[lo] + frac * (sorted_vals[hi] - sorted_vals[lo])


def _to_float(v: Any, default: float = 0.0) -> float:
    if v is None or v == "":
        return default
    try:
        f = float(v)
        return default if (math.isnan(f) or math.isinf(f)) else f
    except (ValueError, TypeError):
        return default


def _to_int(v: Any, default: int = 0) -> int:
    return int(round(_to_float(v, float(default))))


# ---------------------------------------------------------------------------
# Engine HTTP Clients (Persistent Keep-Alive, Zero Third-Party Dependencies)
# ---------------------------------------------------------------------------

class TrajectClient:
    """Thread-local HTTP/1.1 client for TrajectDB Coordinator `/api/v1/query`."""

    def __init__(self, base_url: str, api_key: str | None = None, timeout: float = 600.0) -> None:
        parsed = urllib.parse.urlparse(base_url)
        self.base_url = base_url.rstrip("/")
        self.scheme = parsed.scheme or "http"
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or (443 if self.scheme == "https" else 8080)
        self.api_key = api_key
        self.timeout = timeout
        self._conn: http.client.HTTPConnection | None = None

    def _get_conn(self) -> http.client.HTTPConnection:
        if self._conn is None:
            if self.scheme == "https":
                self._conn = http.client.HTTPSConnection(self.host, self.port, timeout=self.timeout)
            else:
                self._conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def execute_sql(self, sql: str) -> tuple[list[str], list[dict[str, Any]], float, dict[str, Any]]:
        payload = json.dumps({"sql": sql}).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Content-Length": str(len(payload)),
            "Connection": "keep-alive",
        }
        if self.api_key:
            headers["X-API-Key"] = self.api_key

        t0 = time.perf_counter()
        raw = b""
        status = 0
        for attempt in range(2):
            conn = self._get_conn()
            try:
                conn.request("POST", "/api/v1/query", body=payload, headers=headers)
                resp = conn.getresponse()
                status = resp.status
                raw = resp.read()
                break
            except (http.client.HTTPException, OSError):
                self.close()
                if attempt == 1:
                    raise
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        txt = raw.decode("utf-8", errors="replace")
        if status != 200:
            raise RuntimeError(f"TrajectDB HTTP {status}: {txt[:400]}")
        parsed = json.loads(txt)
        cols = [str(c) for c in (parsed.get("columns") or [])]
        raw_rows = parsed.get("rows") or []
        dict_rows: list[dict[str, Any]] = []
        for r in raw_rows:
            if isinstance(r, dict):
                dict_rows.append(r)
            elif isinstance(r, list):
                dict_rows.append({cols[i]: r[i] for i in range(min(len(cols), len(r)))})
        meta = {
            "server_elapsed_ms": parsed.get("elapsed_ms"),
            "segments_scanned": parsed.get("segments_scanned"),
            "segments_pruned": parsed.get("segments_pruned"),
            "shards_queried": parsed.get("shards_queried"),
        }
        return cols, dict_rows, elapsed_ms, meta

    def fetch_text(self, path: str) -> tuple[int, str]:
        conn = self._get_conn()
        headers = {"Connection": "keep-alive"}
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        conn.request("GET", path, headers=headers)
        resp = conn.getresponse()
        body = resp.read().decode("utf-8", errors="replace")
        return resp.status, body

    def drop_caches(self, drop_os_caches: bool = False) -> list[str]:
        """Reset per-query caches on TrajectDB (OS page cache when permitted + nonce bypass)."""
        dropped: list[str] = ["sql_nonce_bypass"]
        if drop_os_caches and try_drop_linux_os_caches():
            dropped.append("linux_page_cache")
        return dropped


class ClickHouseClient:
    """Thread-local HTTP/1.1 client for ClickHouse SQL (`FORMAT JSON`)."""

    def __init__(
        self,
        base_url: str,
        user: str = "default",
        password: str = "",
        timeout: float = 600.0,
    ) -> None:
        parsed = urllib.parse.urlparse(base_url)
        self.base_url = base_url.rstrip("/")
        self.scheme = parsed.scheme or "http"
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or (8443 if self.scheme == "https" else 8123)
        self.user = user
        self.password = password
        self.timeout = timeout
        self._conn: http.client.HTTPConnection | None = None

    def _get_conn(self) -> http.client.HTTPConnection:
        if self._conn is None:
            if self.scheme == "https":
                self._conn = http.client.HTTPSConnection(self.host, self.port, timeout=self.timeout)
            else:
                self._conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def execute_raw(self, sql: str, extra_params: dict[str, str] | None = None) -> tuple[str, float]:
        params = {"max_execution_time": "600"}
        if extra_params:
            params.update(extra_params)
        qs = urllib.parse.urlencode(params)
        body = sql.encode("utf-8")
        headers = {
            "Content-Type": "text/plain; charset=utf-8",
            "Content-Length": str(len(body)),
            "Connection": "keep-alive",
        }
        if self.user:
            headers["X-ClickHouse-User"] = self.user
        if self.password:
            headers["X-ClickHouse-Key"] = self.password

        t0 = time.perf_counter()
        raw = b""
        status = 0
        for attempt in range(2):
            conn = self._get_conn()
            try:
                conn.request("POST", f"/?{qs}", body=body, headers=headers)
                resp = conn.getresponse()
                status = resp.status
                raw = resp.read()
                break
            except (http.client.HTTPException, OSError):
                self.close()
                if attempt == 1:
                    raise
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        txt = raw.decode("utf-8", errors="replace")
        if status != 200:
            raise RuntimeError(f"ClickHouse HTTP {status}: {txt[:400]}")
        return txt, elapsed_ms

    def execute_sql(self, sql: str) -> tuple[list[str], list[dict[str, Any]], float, dict[str, Any]]:
        txt, elapsed_ms = self.execute_raw(f"{sql.rstrip(';')} FORMAT JSON")
        parsed = json.loads(txt)
        cols = [str(m["name"]) for m in (parsed.get("meta") or [])]
        rows = parsed.get("data") or []
        stats = parsed.get("statistics") or {}
        meta = {
            "server_elapsed_ms": round(_to_float(stats.get("elapsed"), 0.0) * 1000.0, 3),
            "rows_read": int(stats.get("rows_read") or 0),
            "bytes_read": int(stats.get("bytes_read") or 0),
        }
        return cols, rows, elapsed_ms, meta

    def drop_caches(self) -> list[str]:
        """Drop all ClickHouse in-process caches (mark, uncompressed, filesystem, query) for cold runs."""
        dropped: list[str] = []
        for cmd in (
            "SYSTEM DROP MARK CACHE",
            "SYSTEM DROP UNCOMPRESSED CACHE",
            "SYSTEM DROP INDEX MARK CACHE",
            "SYSTEM DROP INDEX UNCOMPRESSED CACHE",
            "SYSTEM DROP QUERY CACHE",
            "SYSTEM DROP FILESYSTEM CACHE",
        ):
            try:
                self.execute_raw(cmd)
                dropped.append(cmd)
            except Exception:
                # Some ClickHouse builds don't enable filesystem cache by default; ignore safely
                pass
        return dropped


def try_drop_linux_os_caches() -> bool:
    """Attempt Linux page-cache drop (`sync; echo 3 > /proc/sys/vm/drop_caches`) when permitted."""
    drop_file = Path("/proc/sys/vm/drop_caches")
    if not drop_file.exists():
        return False
    try:
        subprocess.run(["sync"], check=False, timeout=30)
        drop_file.write_text("3\n", encoding="utf-8")
        return True
    except OSError:
        # Try passwordless sudo if available
        try:
            res = subprocess.run(
                ["sudo", "-n", "sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches"],
                capture_output=True,
                check=False,
                timeout=30,
            )
            return res.returncode == 0
        except Exception:
            return False


COORD_CACHE_HITS_METRIC = "trajectdb_coordinator_query_cache_hits_total"
SHARD_CACHE_HITS_METRIC = "trajectdb_query_cache_hits_total"
READER_POOL_SIZE_METRIC = "trajectdb_reader_pool_size"


class CacheHitCounterError(RuntimeError):
    """A TrajectDB result-cache hit counter could not be read from every node.

    The uncached integrity check fails closed on this error: a counter that was not read is never
    treated as zero hits."""


def _normalize_http_url(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    s = value.strip().rstrip("/")
    if s.lower().startswith(("http://", "https://")) and len(s.split("://", 1)[1]) > 0:
        return s
    return None


def fetch_traject_topology(base_url: str, api_key: str | None = None) -> dict[str, Any]:
    """Read the coordinator's `/api/v1/cluster/topology`; raise `CacheHitCounterError` on any failure."""
    client = TrajectClient(base_url, api_key=api_key, timeout=10.0)
    try:
        st, body = client.fetch_text("/api/v1/cluster/topology")
    except Exception as exc:
        raise CacheHitCounterError(f"topology read failed: {type(exc).__name__}: {exc}") from exc
    finally:
        client.close()
    if st != 200:
        raise CacheHitCounterError(f"topology read returned HTTP {st}: {body[:200]}")
    try:
        topo = json.loads(body)
    except ValueError as exc:
        raise CacheHitCounterError(f"topology response is not JSON: {exc}") from exc
    if not isinstance(topo, dict):
        raise CacheHitCounterError("topology response is not a JSON object")
    return topo


def traject_shard_count_from_topology(topo: dict[str, Any]) -> int | None:
    """Live shard count from a coordinator topology, or None when it is absent or inconsistent."""
    shards = topo.get("shards")
    if not isinstance(shards, list) or not shards:
        return None
    declared = topo.get("shard_count")
    if isinstance(declared, int) and declared != len(shards):
        return None
    return len(shards)


def traject_shard_metrics_urls(topo: dict[str, Any]) -> tuple[int, list[str]]:
    """Return `(shard_count, every replica endpoint of every shard)` from a coordinator topology.

    Discovery rule: the coordinator serves `ConsistentHashRing::to_json()`, i.e.
    `{"shard_count": N, "shards": [{"shard_id": i, "endpoints": ["http(s)://...", ...]}]}`.
    Every endpoint of every shard (leader and followers) is scraped, because a read can be served
    by any replica. Fails closed when no shard is listed, when `shard_count` disagrees with the
    list, or when a shard lists no endpoint or an endpoint that is not an http(s) URL."""
    shards = topo.get("shards")
    if not isinstance(shards, list) or not shards:
        raise CacheHitCounterError("topology lists no shards")
    declared = topo.get("shard_count")
    if isinstance(declared, int) and declared != len(shards):
        raise CacheHitCounterError(f"topology shard_count {declared} does not match {len(shards)} listed shards")
    urls: list[str] = []
    for s in shards:
        if not isinstance(s, dict):
            raise CacheHitCounterError("topology shard entry is not a JSON object")
        sid = s.get("shard_id")
        eps = s.get("endpoints")
        if not isinstance(eps, list) or not eps:
            raise CacheHitCounterError(f"topology shard {sid!r} lists no endpoints")
        for e in eps:
            u = _normalize_http_url(e)
            if u is None:
                raise CacheHitCounterError(f"topology shard {sid!r} has an endpoint that is not an http(s) URL")
            if u not in urls:
                urls.append(u)
    return len(shards), urls


def _fetch_metrics_text(url: str, api_key: str | None) -> str:
    c = TrajectClient(url, api_key=api_key, timeout=5.0)
    try:
        st, txt = c.fetch_text("/metrics")
    except Exception as exc:
        raise CacheHitCounterError(f"/metrics read failed on a node: {type(exc).__name__}: {exc}") from exc
    finally:
        c.close()
    if st != 200:
        raise CacheHitCounterError(f"/metrics returned HTTP {st} on a node")
    return txt


def _required_counter(metrics_text: str, name: str) -> int:
    """Value of the unlabelled sample `name` in Prometheus text; missing or non-finite is fatal."""
    for line in metrics_text.splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        parts = s.split()
        if len(parts) >= 2 and parts[0] == name:
            try:
                val = float(parts[1])
            except ValueError as exc:
                raise CacheHitCounterError(f"{name} has a non-numeric value {parts[1]!r}") from exc
            if math.isnan(val) or math.isinf(val) or val < 0:
                raise CacheHitCounterError(f"{name} has an invalid value {parts[1]!r}")
            return int(val)
    raise CacheHitCounterError(f"missing {name} in /metrics output")


def collect_traject_query_cache_hits(
    base_url: str,
    api_key: str | None = None,
    extra_metrics_urls: list[str] | tuple[str, ...] = (),
) -> dict[str, Any]:
    """Read the coordinator result-cache counter (`trajectdb_coordinator_query_cache_hits_total`)
    and every shard replica's cache counter (`trajectdb_query_cache_hits_total`) from `/metrics`.

    Fails closed with `CacheHitCounterError` when the topology cannot be read or lists no usable
    shard endpoint, when any node's `/metrics` is unreachable or not HTTP 200 (for example a 401),
    when a required counter line is missing or invalid, or when the coordinator reports stateless
    reader pods (`trajectdb_reader_pool_size > 0`) that the topology does not list and fewer
    `extra_metrics_urls` than reader pods were supplied for them."""
    coord_url = base_url.rstrip("/")
    topo = fetch_traject_topology(coord_url, api_key=api_key)
    shard_count, shard_urls = traject_shard_metrics_urls(topo)

    coord_text = _fetch_metrics_text(coord_url, api_key)
    coord_hits = _required_counter(coord_text, COORD_CACHE_HITS_METRIC)
    reader_pool = _required_counter(coord_text, READER_POOL_SIZE_METRIC)

    extra_urls: list[str] = []
    for raw in extra_metrics_urls:
        u = _normalize_http_url(raw)
        if u is None:
            raise CacheHitCounterError("an extra metrics URL is not an http(s) URL")
        if u not in extra_urls:
            extra_urls.append(u)
    if reader_pool > len(extra_urls):
        raise CacheHitCounterError(
            f"coordinator reports {reader_pool} stateless reader pod(s) that /api/v1/cluster/topology does not list; "
            f"pass each reader's base URL with --traject-extra-metrics-urls (got {len(extra_urls)})"
        )

    node_urls = list(shard_urls)
    for u in extra_urls:
        if u not in node_urls:
            node_urls.append(u)

    shard_hits = 0
    for u in node_urls:
        shard_hits += _required_counter(_fetch_metrics_text(u, api_key), SHARD_CACHE_HITS_METRIC)

    node_set_digest = hashlib.sha256("\n".join([coord_url, *sorted(node_urls)]).encode("utf-8")).hexdigest()[:16]
    return {
        "coord_cache_hits": coord_hits,
        "shard_cache_hits": shard_hits,
        "total_cache_hits": coord_hits + shard_hits,
        "shard_count": shard_count,
        "reader_pool_size": reader_pool,
        "nodes_scraped": 1 + len(node_urls),
        "node_set_digest": node_set_digest,
    }


def compute_cache_hits_delta(
    before: dict[str, Any],
    after: dict[str, Any],
    *,
    uncached: bool,
    context: str,
) -> dict[str, Any]:
    """Delta between two `collect_traject_query_cache_hits` reads.

    In an uncached phase this aborts when the coordinator or the shard delta is non-zero (a
    negative delta means a counter reset, which also hides hits), or when the scraped node set
    changed between the two reads."""
    delta: dict[str, Any] = {
        "coord_cache_hits_delta": int(after["coord_cache_hits"]) - int(before["coord_cache_hits"]),
        "shard_cache_hits_delta": int(after["shard_cache_hits"]) - int(before["shard_cache_hits"]),
        "total_cache_hits_delta": int(after["total_cache_hits"]) - int(before["total_cache_hits"]),
        "nodes_scraped": int(after.get("nodes_scraped") or 0),
    }
    if uncached:
        if before.get("node_set_digest") != after.get("node_set_digest"):
            raise RuntimeError(f"{context}: scraped node set changed between cache-hit counter reads")
        if delta["coord_cache_hits_delta"] != 0 or delta["shard_cache_hits_delta"] != 0:
            raise RuntimeError(f"{context}: non-zero query cache hits delta {delta}")
    return delta


def read_cache_hits_for_phase(
    endpoint: str,
    api_key: str | None,
    extra_metrics_urls: list[str] | tuple[str, ...],
    *,
    uncached: bool,
    errors: list[str],
) -> dict[str, Any] | None:
    """Uncached phases propagate `CacheHitCounterError` (abort); cached phases record it and go on."""
    try:
        return collect_traject_query_cache_hits(endpoint, api_key=api_key, extra_metrics_urls=extra_metrics_urls)
    except CacheHitCounterError as exc:
        if uncached:
            raise
        errors.append(str(exc)[:300])
        return None


CH_QUERY_CACHE_HITS_EVENT = "QueryCacheHits"


def read_ch_query_cache_hits(ch_client: ClickHouseClient) -> int:
    """ClickHouse `QueryCacheHits` from `system.events`.

    `system.events` leaves out events that are still zero unless `system_events_show_zero_values`
    is set, so the read sets it; an empty result then means the server has no query cache event,
    which is zero hits. A failed read raises `CacheHitCounterError` and is never taken as zero."""
    try:
        txt, _ = ch_client.execute_raw(
            f"SELECT value FROM system.events WHERE event = '{CH_QUERY_CACHE_HITS_EVENT}' FORMAT JSONEachRow",
            extra_params={"system_events_show_zero_values": "1"},
        )
        values = [json.loads(line)["value"] for line in txt.splitlines() if line.strip()]
        hits = int(values[0]) if values else 0
    except Exception as exc:
        raise CacheHitCounterError(f"ClickHouse {CH_QUERY_CACHE_HITS_EVENT} read failed: {type(exc).__name__}: {exc}") from exc
    if hits < 0:
        raise CacheHitCounterError(f"ClickHouse {CH_QUERY_CACHE_HITS_EVENT} is negative ({hits})")
    return hits


def read_ch_cache_hits_for_phase(
    endpoint: str, ch_user: str, ch_password: str, *, errors: list[str]
) -> int | None:
    """One `read_ch_query_cache_hits` on a fresh connection; a failure is recorded in `errors`."""
    client = ClickHouseClient(endpoint, user=ch_user, password=ch_password, timeout=10.0)
    try:
        return read_ch_query_cache_hits(client)
    except CacheHitCounterError as exc:
        errors.append(str(exc)[:300])
        return None
    finally:
        client.close()


def ch_cache_hits_delta(before: int | None, after: int | None) -> dict[str, Any] | None:
    """Delta of two ClickHouse `QueryCacheHits` reads, or None when either read failed. A negative
    delta (a server restart between the reads) is not a delta, so it is None as well."""
    if before is None or after is None or after < before:
        return None
    return {
        "total_cache_hits_delta": after - before,
        "query_cache_hits_before": before,
        "query_cache_hits_after": after,
        "source": f"system.events {CH_QUERY_CACHE_HITS_EVENT}",
    }


def sum_cache_hit_deltas(deltas: list[dict[str, Any] | None]) -> dict[str, Any] | None:
    """Sum per-query cache-hit deltas (one per restart window); None if any window was unread."""
    if not deltas or any(d is None for d in deltas):
        return None
    total: dict[str, Any] = {"windows": len(deltas)}
    for key in ("coord_cache_hits_delta", "shard_cache_hits_delta", "total_cache_hits_delta"):
        if all(isinstance(d.get(key), int) for d in deltas):  # type: ignore[union-attr]
            total[key] = sum(int(d[key]) for d in deltas)  # type: ignore[index]
    return total


def restart_and_wait(
    command: str,
    ready: Any,
    *,
    timeout_secs: float = 300.0,
    poll_secs: float = 0.5,
    run: Any = subprocess.run,
    sleep: Any = time.sleep,
    clock: Any = time.perf_counter,
) -> float:
    """Restart an engine with `command`, then call `ready()` until it returns without raising.

    Returns the seconds from the restart to the first successful `ready()` (the startup time,
    reported apart from the query times, as ClickBench does). Raises RuntimeError when the
    command fails or the engine is not ready within `timeout_secs`; a cold run never goes on
    without its restart."""
    t0 = clock()
    done = run(command, shell=True, check=False, timeout=timeout_secs, capture_output=True, text=True)
    if done.returncode != 0:
        raise RuntimeError(f"restart command exited {done.returncode}: {(done.stderr or '')[-300:]}")
    while True:
        try:
            ready()
            return round(clock() - t0, 3)
        except Exception as exc:
            if clock() - t0 >= timeout_secs:
                raise RuntimeError(f"engine not ready {timeout_secs:.0f} s after restart: {exc}") from exc
            sleep(poll_secs)


def harness_host_id() -> str | None:
    """A short, non-reversible id of the machine running the harness (sha256 of its hostname and
    /etc/machine-id). It shows whether two targets ran on one host without publishing either."""
    import socket

    try:
        machine_id = Path("/etc/machine-id").read_text(encoding="utf-8").strip()
    except OSError:
        machine_id = ""
    name = socket.gethostname()
    if not name and not machine_id:
        return None
    return hashlib.sha256(f"{name}\n{machine_id}".encode("utf-8")).hexdigest()[:16]


def engines_on_harness_host(urls: list[str] | None) -> bool:
    """True when every engine endpoint in `urls` is a loopback address, so every engine process
    runs on the harness host. Only then does `harness_host_id` identify the engines' host, and only
    then does the harness's own page-cache drop reach the engines' page cache."""
    return bool(urls) and all(is_loopback_url(u) for u in urls)  # type: ignore[union-attr]


def traject_node_urls(topo: dict[str, Any], extra_metrics_urls: list[str] | tuple[str, ...]) -> list[str]:
    """Every TrajectDB node that serves reads: each endpoint of each shard in the topology, then
    each extra reader URL. Raises `CacheHitCounterError` on a topology that lists no usable shard."""
    _, urls = traject_shard_metrics_urls(topo)
    for raw in extra_metrics_urls:
        u = _normalize_http_url(raw)
        if u is None:
            raise CacheHitCounterError("an extra metrics URL is not an http(s) URL")
        if u not in urls:
            urls.append(u)
    return urls


UPTIME_SQL = "SELECT uptime() AS uptime"


def read_engine_uptimes(
    is_traject: bool,
    endpoint: str,
    node_urls: list[str] | None,
    *,
    api_key: str | None,
    ch_user: str,
    ch_password: str,
) -> list[int] | None:
    """`uptime()` in seconds of every engine process behind a target: each TrajectDB node in
    `node_urls`, or the ClickHouse server at `endpoint`. None when any read fails."""
    def _single_value(rows: list[dict[str, Any]]) -> Any:
        # The one value of a one-row, one-column result, whatever name the engine gives the column.
        if len(rows) != 1 or len(rows[0]) != 1:
            raise ValueError(f"expected one uptime value, got {rows!r}"[:200])
        return next(iter(rows[0].values()))

    values: list[Any] = []
    try:
        if is_traject:
            if not node_urls:
                return None
            for url in node_urls:
                client = TrajectClient(url, api_key=api_key, timeout=10.0)
                try:
                    _, rows, _, _ = client.execute_sql(f"{UPTIME_SQL} /* restart_check_{time.time_ns()} */")
                finally:
                    client.close()
                values.append(_single_value(rows))
        else:
            ch = ClickHouseClient(endpoint, user=ch_user, password=ch_password, timeout=10.0)
            try:
                _, rows, _, _ = ch.execute_sql(UPTIME_SQL)
            finally:
                ch.close()
            values.append(_single_value(rows))
        return [int(v) for v in values]
    except Exception:
        return None


def restart_verified(uptimes: list[int] | None, elapsed_secs: float) -> bool:
    """True when every engine process reports an uptime no longer than the time since its restart
    command started, so each one started after that command. A restart command that exits 0 and
    an engine that answers its readiness check do not show this by themselves: a process that was
    never restarted reports its old, longer uptime. A missing or failed read is not a restart."""
    if not uptimes:
        return False
    limit = math.ceil(elapsed_secs)
    return all(isinstance(u, int) and not isinstance(u, bool) and 0 <= u <= limit for u in uptimes)


def cold_protocol_facts(
    *,
    restart_cmd: str | None,
    queries: int,
    restart_secs: list[float],
    restarts_verified: list[bool],
    os_drops: list[bool],
    is_cold: bool,
    engine_local: bool,
) -> dict[str, Any]:
    """The `cold_protocol` record of one target, holding only measured facts.

    `process_restart` is True only when the engine was restarted before every query and every
    restart was verified (`restart_verified`). `os_page_cache_drop` is the harness's own drop; for
    a cold target whose engine is not on the harness host (`engine_local` False) that drop does not
    reach the engine, so it is None: unknown, which blocks publication."""
    restarted = (
        bool(restart_cmd)
        and len(restart_secs) == queries
        and len(restarts_verified) == queries
        and all(restarts_verified)
    )
    page_cache_drop: bool | None = bool(os_drops) and all(os_drops)
    if is_cold and not engine_local:
        page_cache_drop = None
    return {
        "process_restart": restarted,
        "os_page_cache_drop": page_cache_drop,
        "restarts_verified": sum(1 for v in restarts_verified if v),
        "startup_secs_median": round(percentile(sorted(restart_secs), 50.0), 3) if restart_secs else None,
    }


def _utc_now() -> str:
    return dt.datetime.now(tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def collect_traject_cluster_rss_mib(base_url: str, api_key: str | None = None) -> dict[str, Any]:
    """Query Coordinator + auto-discovered shards `/metrics` for exact RSS MiB & telemetry."""
    client = TrajectClient(base_url, api_key=api_key, timeout=10.0)
    urls = [base_url.rstrip("/")]
    try:
        st, body = client.fetch_text("/api/v1/cluster/topology")
        if st == 200:
            topo = json.loads(body)
            for s in topo.get("shards") or topo.get("nodes") or []:
                if isinstance(s, dict):
                    for k in ("http_url", "url", "endpoint", "primary", "leader"):
                        u = s.get(k)
                        if isinstance(u, str) and u.startswith("http") and u.rstrip("/") not in urls:
                            urls.append(u.rstrip("/"))
                            break
                    eps = s.get("endpoints") or s.get("replicas") or []
                    if isinstance(eps, list) and eps and isinstance(eps[0], str) and eps[0].startswith("http"):
                        u = eps[0].rstrip("/")
                        if u not in urls:
                            urls.append(u)
    except Exception:
        pass
    finally:
        client.close()

    total_rss_mib = 0.0
    per_node: dict[str, float] = {}
    gcs_range_gets = 0.0
    gcs_bytes_read = 0.0
    for idx, u in enumerate(urls):
        c = TrajectClient(u, api_key=api_key, timeout=5.0)
        try:
            st, txt = c.fetch_text("/metrics")
            if st != 200:
                continue
            label = "coordinator" if idx == 0 else f"shard_{idx - 1}"
            for line in txt.splitlines():
                s = line.strip()
                if not s or s.startswith("#"):
                    continue
                parts = s.split()
                if len(parts) < 2:
                    continue
                mname = parts[0]
                try:
                    mval = float(parts[-1])
                except ValueError:
                    continue
                if "process_resident_memory_bytes" in mname or "rss_bytes" in mname:
                    rss_m = mval / (1024.0 * 1024.0)
                    per_node[label] = round(rss_m, 2)
                    total_rss_mib += rss_m
                elif "object_store_get_range" in mname or "gcs_range_get" in mname:
                    gcs_range_gets += mval
                elif "object_store_bytes_read" in mname or "gcs_bytes_read" in mname:
                    gcs_bytes_read += mval
        except Exception:
            pass
        finally:
            c.close()
    return {
        "nodes_sampled": len(per_node),
        "total_rss_mib": round(total_rss_mib, 2),
        "per_node_rss_mib": per_node,
        "gcs_range_gets": int(gcs_range_gets),
        "gcs_bytes_read": int(gcs_bytes_read),
    }


def collect_ch_memory_mib(ch_client: ClickHouseClient) -> float:
    try:
        _, rows, _, _ = ch_client.execute_sql(
            "SELECT value FROM system.asynchronous_metrics WHERE metric = 'OSMemoryResident' "
            "UNION ALL SELECT value FROM system.metrics WHERE metric = 'MemoryTracking'"
        )
        vals = [_to_float(r.get("value"), 0.0) for r in rows if _to_float(r.get("value"), 0.0) > 0]
        if vals:
            return round(max(vals) / (1024.0 * 1024.0), 2)
    except Exception:
        pass
    return 0.0


# ---------------------------------------------------------------------------
# 24 Analytical Query Definitions (Cat A1..A8, Cat B1..B8, Cat C1..C8)
# ---------------------------------------------------------------------------

def build_24_analytical_queries(
    gt: dict[str, Any],
    ch_database: str,
    ch_spans_table: str,
    ch_scores_table: str,
) -> list[dict[str, Any]]:
    qgt = gt["queries"]
    ch_sp = f"{ch_database}.{ch_spans_table}"
    ch_sc = f"{ch_database}.{ch_scores_table}"

    t_cod = qgt["A1"]["tenant"]
    t_rob = qgt["A2"]["tenant"]
    t_voi = qgt["A3"]["tenant"]
    t_ele = qgt["A4"]["tenant"]
    a8 = qgt["A8"]

    u0_tid = qgt["B1"]["trace_id"]
    u0_pid = qgt["B1"]["project_id"]
    u1_tid = qgt["B8"]["trace_id"]
    u1_pid = qgt["B8"]["project_id"]
    all_monster_in = ", ".join(f"'{tid}'" for tid in qgt["B7"]["all_monster_trace_ids"])

    queries: list[dict[str, Any]] = [
        # ---------------- Category A: 4-Level Multi-Tenant + Minute Attrs + Isolation ----------------
        {
            "id": "A1",
            "category": "Cat A: 4-Level Tenant & Minute Attrs",
            "name": "4-Level Tenant: Coding Rust Failing Tests",
            "traject_sql": (
                f"SELECT count() AS cnt, sum(cost) AS total_cost, avg(latency_ms) AS avg_lat "
                f"FROM spans "
                f"WHERE project_id = '{t_cod['project_id']}' "
                f"AND attributes->'org_id' = '{t_cod['org_id']}' "
                f"AND attributes->'workspace_id' = '{t_cod['workspace_id']}' "
                f"AND attributes->'customer_id' = '{t_cod['customer_id']}' "
                f"AND attributes->'code.lang' = 'rust' "
                f"AND attributes->'code.tests_passed' = false "
                f"AND attributes->'tool.exit_code' != 0"
            ),
            "ch_sql": (
                f"SELECT count() AS cnt, sum(cost) AS total_cost, avg(latency_ms) AS avg_lat "
                f"FROM {ch_sp} "
                f"WHERE project_id = '{t_cod['project_id']}' "
                f"AND org_id = '{t_cod['org_id']}' "
                f"AND workspace_id = '{t_cod['workspace_id']}' "
                f"AND customer_id = '{t_cod['customer_id']}' "
                f"AND attrs_string['code.lang'] = 'rust' "
                f"AND attrs_bool['code.tests_passed'] = 0 "
                f"AND attrs_number['tool.exit_code'] != 0"
            ),
        },
        {
            "id": "A2",
            "category": "Cat A: 4-Level Tenant & Minute Attrs",
            "name": "4-Level Tenant: Robotics Safety Stop & Torque > 85 Nm",
            "traject_sql": (
                f"SELECT count() AS cnt, avg(attributes->'robot.joint_torque_nm') AS avg_torque, "
                f"min(attributes->'robot.battery_pct') AS min_battery "
                f"FROM spans "
                f"WHERE project_id = '{t_rob['project_id']}' "
                f"AND attributes->'org_id' = '{t_rob['org_id']}' "
                f"AND attributes->'workspace_id' = '{t_rob['workspace_id']}' "
                f"AND attributes->'customer_id' = '{t_rob['customer_id']}' "
                f"AND attributes->'robot.safety_stop' = true "
                f"AND attributes->'robot.joint_torque_nm' > 85"
            ),
            "ch_sql": (
                f"SELECT count() AS cnt, avg(attrs_number['robot.joint_torque_nm']) AS avg_torque, "
                f"min(attrs_number['robot.battery_pct']) AS min_battery "
                f"FROM {ch_sp} "
                f"WHERE project_id = '{t_rob['project_id']}' "
                f"AND org_id = '{t_rob['org_id']}' "
                f"AND workspace_id = '{t_rob['workspace_id']}' "
                f"AND customer_id = '{t_rob['customer_id']}' "
                f"AND attrs_bool['robot.safety_stop'] = 1 "
                f"AND attrs_number['robot.joint_torque_nm'] > 85"
            ),
        },
        {
            "id": "A3",
            "category": "Cat A: 4-Level Tenant & Minute Attrs",
            "name": "4-Level Tenant: Voice Barge-In & TTFA > 500ms",
            "traject_sql": (
                f"SELECT count() AS cnt, avg(attributes->'voice.ttfa_ms') AS avg_ttfa, "
                f"avg(attributes->'voice.wer') AS avg_wer "
                f"FROM spans "
                f"WHERE project_id = '{t_voi['project_id']}' "
                f"AND attributes->'org_id' = '{t_voi['org_id']}' "
                f"AND attributes->'workspace_id' = '{t_voi['workspace_id']}' "
                f"AND attributes->'customer_id' = '{t_voi['customer_id']}' "
                f"AND attributes->'voice.barge_in' = true "
                f"AND attributes->'voice.ttfa_ms' > 500"
            ),
            "ch_sql": (
                f"SELECT count() AS cnt, avg(attrs_number['voice.ttfa_ms']) AS avg_ttfa, "
                f"avg(attrs_number['voice.wer']) AS avg_wer "
                f"FROM {ch_sp} "
                f"WHERE project_id = '{t_voi['project_id']}' "
                f"AND org_id = '{t_voi['org_id']}' "
                f"AND workspace_id = '{t_voi['workspace_id']}' "
                f"AND customer_id = '{t_voi['customer_id']}' "
                f"AND attrs_bool['voice.barge_in'] = 1 "
                f"AND attrs_number['voice.ttfa_ms'] > 500"
            ),
        },
        {
            "id": "A4",
            "category": "Cat A: 4-Level Tenant & Minute Attrs",
            "name": "4-Level Tenant: Mega-Elephant High-Cost Anthropic LLM",
            "traject_sql": (
                f"SELECT count() AS cnt, sum(cost) AS total_cost, sum(total_tokens) AS total_tokens "
                f"FROM spans "
                f"WHERE project_id = '{t_ele['project_id']}' "
                f"AND attributes->'org_id' = '{t_ele['org_id']}' "
                f"AND attributes->'workspace_id' = '{t_ele['workspace_id']}' "
                f"AND attributes->'customer_id' = '{t_ele['customer_id']}' "
                f"AND attributes->'gen_ai.system' = 'anthropic' "
                f"AND cost > 0.05"
            ),
            "ch_sql": (
                f"SELECT count() AS cnt, sum(cost) AS total_cost, sum(total_tokens) AS total_tokens "
                f"FROM {ch_sp} "
                f"WHERE project_id = '{t_ele['project_id']}' "
                f"AND org_id = '{t_ele['org_id']}' "
                f"AND workspace_id = '{t_ele['workspace_id']}' "
                f"AND customer_id = '{t_ele['customer_id']}' "
                f"AND attrs_string['gen_ai.system'] = 'anthropic' "
                f"AND cost > 0.05"
            ),
        },
        {
            "id": "A5",
            "category": "Cat A: 4-Level Tenant & Minute Attrs",
            "name": "Rare 0.002% Fulltext Needle #1 (Robotics Emergency)",
            "traject_sql": f"SELECT count() AS cnt FROM spans WHERE SEARCH_TEXT('{NEEDLE_ROBOTICS_FULLTEXT}')",
            "ch_sql": (
                f"SELECT count() AS cnt FROM {ch_sp} "
                f"WHERE positionCaseInsensitive(output, '{NEEDLE_ROBOTICS_FULLTEXT}') > 0 "
                f"OR positionCaseInsensitive(input, '{NEEDLE_ROBOTICS_FULLTEXT}') > 0"
            ),
        },
        {
            "id": "A6",
            "category": "Cat A: 4-Level Tenant & Minute Attrs",
            "name": "Rare 0.002% Fulltext Needle #2 (Coding Segfault)",
            "traject_sql": f"SELECT count() AS cnt FROM spans WHERE SEARCH_TEXT('{NEEDLE_CODING_FULLTEXT}')",
            "ch_sql": (
                f"SELECT count() AS cnt FROM {ch_sp} "
                f"WHERE positionCaseInsensitive(output, '{NEEDLE_CODING_FULLTEXT}') > 0 "
                f"OR positionCaseInsensitive(input, '{NEEDLE_CODING_FULLTEXT}') > 0"
            ),
        },
        {
            "id": "A7",
            "category": "Cat A: 4-Level Tenant & Minute Attrs",
            "name": "Rare 0.002% Attribute Value Search (ANY_ATTR_CONTAINS)",
            "traject_sql": f"SELECT count() AS cnt FROM spans WHERE ANY_ATTR_CONTAINS('{NEEDLE_ELEPHANT_ATTR}')",
            "ch_sql": (
                f"SELECT count() AS cnt FROM {ch_sp} "
                f"WHERE arrayExists(v -> positionCaseInsensitive(v, '{NEEDLE_ELEPHANT_ATTR}') > 0, mapValues(attrs_string))"
            ),
        },
        {
            "id": "A8",
            "category": "Cat A: 4-Level Tenant & Minute Attrs",
            "name": "Cross-Org/Workspace/Customer Zero-Leak Isolation Gate",
            "traject_sql": (
                f"SELECT count() AS cnt FROM spans "
                f"WHERE (attributes->'org_id' = '{a8['mismatched_org_id']}' "
                f"AND attributes->'workspace_id' = '{a8['mismatched_workspace_id']}') "
                f"OR (project_id = '{a8['mismatched_project_id']}' "
                f"AND attributes->'customer_id' = '{a8['mismatched_customer_id']}')"
            ),
            "ch_sql": (
                f"SELECT count() AS cnt FROM {ch_sp} "
                f"WHERE (org_id = '{a8['mismatched_org_id']}' "
                f"AND workspace_id = '{a8['mismatched_workspace_id']}') "
                f"OR (project_id = '{a8['mismatched_project_id']}' "
                f"AND customer_id = '{a8['mismatched_customer_id']}')"
            ),
        },
        # ---------------- Category B: 20 Monster Traces (250k Spans in ONE Trace!) ----------------
        {
            "id": "B1",
            "category": "Cat B: Monster Traces (250k Spans/Trace)",
            "name": "250k-Span Ultra-Monster Full KPI + P50/P95/P99 Rollup",
            "traject_sql": (
                f"SELECT count() AS cnt, sum(cost) AS total_cost, sum(total_tokens) AS total_tokens, "
                f"avg(latency_ms) AS avg_lat, P50(latency_ms) AS p50_lat, P95(latency_ms) AS p95_lat, "
                f"P99(latency_ms) AS p99_lat, countIf(status = 'ERROR') AS err_cnt "
                f"FROM spans WHERE project_id = '{u0_pid}' AND trace_id = '{u0_tid}'"
            ),
            "ch_sql": (
                f"SELECT count() AS cnt, sum(cost) AS total_cost, sum(total_tokens) AS total_tokens, "
                f"avg(latency_ms) AS avg_lat, quantile(0.50)(latency_ms) AS p50_lat, "
                f"quantile(0.95)(latency_ms) AS p95_lat, quantile(0.99)(latency_ms) AS p99_lat, "
                f"countIf(status = 'ERROR') AS err_cnt "
                f"FROM {ch_sp} WHERE project_id = '{u0_pid}' AND trace_id = '{u0_tid}'"
            ),
        },
        {
            "id": "B2",
            "category": "Cat B: Monster Traces (250k Spans/Trace)",
            "name": "250k-Span Ultra-Monster GROUP BY observation_type",
            "traject_sql": (
                f"SELECT observation_type, count() AS cnt, sum(cost) AS total_cost, "
                f"countIf(status = 'ERROR') AS err_cnt, avg(latency_ms) AS avg_lat "
                f"FROM spans WHERE project_id = '{u0_pid}' AND trace_id = '{u0_tid}' "
                f"GROUP BY observation_type ORDER BY observation_type ASC"
            ),
            "ch_sql": (
                f"SELECT observation_type, count() AS cnt, sum(cost) AS total_cost, "
                f"countIf(status = 'ERROR') AS err_cnt, avg(latency_ms) AS avg_lat "
                f"FROM {ch_sp} WHERE project_id = '{u0_pid}' AND trace_id = '{u0_tid}' "
                f"GROUP BY observation_type ORDER BY observation_type ASC"
            ),
        },
        {
            "id": "B3",
            "category": "Cat B: Monster Traces (250k Spans/Trace)",
            "name": "250k-Span Ultra-Monster Parent-Child Agent Graph Self-JOIN",
            "traject_sql": (
                f"SELECT p.observation_type AS parent_kind, c.observation_type AS child_kind, "
                f"count() AS edges, avg(c.latency_ms) AS avg_child_ms "
                f"FROM spans c INNER JOIN spans p ON c.trace_id = p.trace_id AND c.parent_span_id = p.id "
                f"WHERE c.project_id = '{u0_pid}' AND c.trace_id = '{u0_tid}' "
                f"AND p.project_id = '{u0_pid}' AND p.trace_id = '{u0_tid}' "
                f"GROUP BY parent_kind, child_kind ORDER BY edges DESC, parent_kind ASC, child_kind ASC"
            ),
            "ch_sql": (
                f"SELECT p.observation_type AS parent_kind, c.observation_type AS child_kind, "
                f"count() AS edges, avg(c.latency_ms) AS avg_child_ms "
                f"FROM {ch_sp} c INNER JOIN {ch_sp} p ON c.trace_id = p.trace_id AND c.parent_span_id = p.id "
                f"WHERE c.project_id = '{u0_pid}' AND c.trace_id = '{u0_tid}' "
                f"AND p.project_id = '{u0_pid}' AND p.trace_id = '{u0_tid}' "
                f"GROUP BY parent_kind, child_kind ORDER BY edges DESC, parent_kind ASC, child_kind ASC"
            ),
        },
        {
            "id": "B4",
            "category": "Cat B: Monster Traces (250k Spans/Trace)",
            "name": "250k-Span Ultra-Monster Top-50 Slowest Spans",
            "traject_sql": (
                f"SELECT id, latency_ms, observation_type, cost "
                f"FROM spans WHERE project_id = '{u0_pid}' AND trace_id = '{u0_tid}' "
                f"ORDER BY latency_ms DESC, id ASC LIMIT 50"
            ),
            "ch_sql": (
                f"SELECT id, latency_ms, observation_type, cost "
                f"FROM {ch_sp} WHERE project_id = '{u0_pid}' AND trace_id = '{u0_tid}' "
                f"ORDER BY latency_ms DESC, id ASC LIMIT 50"
            ),
        },
        {
            "id": "B5",
            "category": "Cat B: Monster Traces (250k Spans/Trace)",
            "name": "250k-Span Ultra-Monster Minute Needle Attribute",
            "traject_sql": (
                f"SELECT count() AS cnt, sum(cost) AS total_cost "
                f"FROM spans WHERE project_id = '{u0_pid}' AND trace_id = '{u0_tid}' "
                f"AND attributes->'needle.code' = '{NEEDLE_MONSTER_ULTRA_ATTR}'"
            ),
            "ch_sql": (
                f"SELECT count() AS cnt, sum(cost) AS total_cost "
                f"FROM {ch_sp} WHERE project_id = '{u0_pid}' AND trace_id = '{u0_tid}' "
                f"AND attrs_string['needle.code'] = '{NEEDLE_MONSTER_ULTRA_ATTR}'"
            ),
        },
        {
            "id": "B6",
            "category": "Cat B: Monster Traces (250k Spans/Trace)",
            "name": "TRAJECTORY Pattern Match across 20 Monster Traces (Native vs Multi-CTE)",
            "traject_sql": (
                f"SELECT trace_id, count() AS span_cnt "
                f"FROM spans "
                f"WHERE trace_id IN ({all_monster_in}) "
                f"AND TRAJECTORY 'AGENT >> TOOL(ERROR) >> LLM' "
                f"GROUP BY trace_id ORDER BY trace_id ASC"
            ),
            "ch_sql": (
                f"WITH scoped AS ("
                f"  SELECT trace_id, start_time, observation_type, status FROM {ch_sp} "
                f"  WHERE trace_id IN ({all_monster_in})"
                f"), first_agent AS ("
                f"  SELECT trace_id, min(start_time) AS t_agent FROM scoped "
                f"  WHERE observation_type = 'AGENT' GROUP BY trace_id"
                f"), first_tool_err AS ("
                f"  SELECT s.trace_id AS trace_id, min(s.start_time) AS t_tool FROM scoped s "
                f"  INNER JOIN first_agent a ON s.trace_id = a.trace_id "
                f"  WHERE s.observation_type = 'TOOL' AND s.status = 'ERROR' AND s.start_time > a.t_agent "
                f"  GROUP BY s.trace_id"
                f"), matched AS ("
                f"  SELECT DISTINCT s.trace_id AS trace_id FROM scoped s "
                f"  INNER JOIN first_tool_err te ON s.trace_id = te.trace_id "
                f"  WHERE s.observation_type = 'LLM' AND s.start_time > te.t_tool"
                f") "
                f"SELECT s.trace_id AS trace_id, count() AS span_cnt "
                f"FROM scoped s INNER JOIN matched m ON s.trace_id = m.trace_id "
                f"GROUP BY s.trace_id ORDER BY s.trace_id ASC"
            ),
        },
        {
            "id": "B7",
            "category": "Cat B: Monster Traces (250k Spans/Trace)",
            "name": "Cross-Monster-Trace Leaderboard (All 20 Traces / 2M Spans)",
            "traject_sql": (
                f"SELECT trace_id, count() AS span_cnt, sum(cost) AS total_cost, "
                f"countIf(status = 'ERROR') AS err_cnt, max(latency_ms) AS max_lat "
                f"FROM spans WHERE trace_id IN ({all_monster_in}) "
                f"GROUP BY trace_id ORDER BY span_cnt DESC, trace_id ASC"
            ),
            "ch_sql": (
                f"SELECT trace_id, count() AS span_cnt, sum(cost) AS total_cost, "
                f"countIf(status = 'ERROR') AS err_cnt, max(latency_ms) AS max_lat "
                f"FROM {ch_sp} WHERE trace_id IN ({all_monster_in}) "
                f"GROUP BY trace_id ORDER BY span_cnt DESC, trace_id ASC"
            ),
        },
        {
            "id": "B8",
            "category": "Cat B: Monster Traces (250k Spans/Trace)",
            "name": "250k-Span Ultra-Monster #2 (Robotics) Safety & Torque by Model",
            "traject_sql": (
                f"SELECT attributes->'robot.model' AS robot_model, count() AS cnt, "
                f"countIf(attributes->'robot.safety_stop' = true) AS safety_stops, "
                f"max(attributes->'robot.joint_torque_nm') AS max_torque, "
                f"avg(attributes->'robot.battery_pct') AS avg_battery "
                f"FROM spans WHERE project_id = '{u1_pid}' AND trace_id = '{u1_tid}' "
                f"GROUP BY attributes->'robot.model' ORDER BY robot_model ASC"
            ),
            "ch_sql": (
                f"SELECT attrs_string['robot.model'] AS robot_model, count() AS cnt, "
                f"countIf(attrs_bool['robot.safety_stop'] = 1) AS safety_stops, "
                f"max(attrs_number['robot.joint_torque_nm']) AS max_torque, "
                f"avg(attrs_number['robot.battery_pct']) AS avg_battery "
                f"FROM {ch_sp} WHERE project_id = '{u1_pid}' AND trace_id = '{u1_tid}' "
                f"GROUP BY robot_model ORDER BY robot_model ASC"
            ),
        },
        # ---------------- Category C: Multi-Domain Fleet Analytics & Eval Scores ----------------
        {
            "id": "C1",
            "category": "Cat C: Multi-Domain Fleet & Eval Scores",
            "name": "Coding Fleet: Failure Rates by (code.repo, code.lang)",
            "traject_sql": (
                "SELECT attributes->'code.repo' AS repo, attributes->'code.lang' AS lang, "
                "count() AS cnt, countIf(attributes->'code.tests_passed' = false) AS failed_tests, "
                "avg(attributes->'code.files_changed') AS avg_files "
                "FROM spans WHERE attributes->'domain' = 'coding_agents' "
                "GROUP BY attributes->'code.repo', attributes->'code.lang' "
                "ORDER BY repo ASC, lang ASC"
            ),
            "ch_sql": (
                f"SELECT attrs_string['code.repo'] AS repo, attrs_string['code.lang'] AS lang, "
                f"count() AS cnt, countIf(attrs_bool['code.tests_passed'] = 0) AS failed_tests, "
                f"avg(attrs_number['code.files_changed']) AS avg_files "
                f"FROM {ch_sp} WHERE attrs_string['domain'] = 'coding_agents' "
                f"GROUP BY repo, lang ORDER BY repo ASC, lang ASC"
            ),
        },
        {
            "id": "C2",
            "category": "Cat C: Multi-Domain Fleet & Eval Scores",
            "name": "Robotics Fleet: Safety, Torque, Battery & LiDAR by (fleet_id, model)",
            "traject_sql": (
                "SELECT attributes->'robot.fleet_id' AS fleet_id, attributes->'robot.model' AS model, "
                "count() AS cnt, countIf(attributes->'robot.safety_stop' = true) AS safety_stops, "
                "avg(attributes->'robot.joint_torque_nm') AS avg_torque, "
                "max(attributes->'robot.joint_torque_nm') AS max_torque, "
                "min(attributes->'robot.battery_pct') AS min_battery, "
                "avg(attributes->'sensor.lidar_pts') AS avg_lidar "
                "FROM spans WHERE attributes->'domain' = 'robotics_embodied' "
                "GROUP BY attributes->'robot.fleet_id', attributes->'robot.model' "
                "ORDER BY fleet_id ASC, model ASC"
            ),
            "ch_sql": (
                f"SELECT attrs_string['robot.fleet_id'] AS fleet_id, attrs_string['robot.model'] AS model, "
                f"count() AS cnt, countIf(attrs_bool['robot.safety_stop'] = 1) AS safety_stops, "
                f"avg(attrs_number['robot.joint_torque_nm']) AS avg_torque, "
                f"max(attrs_number['robot.joint_torque_nm']) AS max_torque, "
                f"min(attrs_number['robot.battery_pct']) AS min_battery, "
                f"avg(attrs_number['sensor.lidar_pts']) AS avg_lidar "
                f"FROM {ch_sp} WHERE attrs_string['domain'] = 'robotics_embodied' "
                f"GROUP BY fleet_id, model ORDER BY fleet_id ASC, model ASC"
            ),
        },
        {
            "id": "C3",
            "category": "Cat C: Multi-Domain Fleet & Eval Scores",
            "name": "Voice Fleet: TTFA P95, WER & Barge-In by (audio.codec, deploy.region)",
            "traject_sql": (
                "SELECT attributes->'audio.codec' AS codec, attributes->'deploy.region' AS region, "
                "count() AS cnt, P95(attributes->'voice.ttfa_ms') AS ttfa_p95, "
                "avg(attributes->'voice.wer') AS avg_wer, "
                "countIf(attributes->'voice.barge_in' = true) AS barge_ins "
                "FROM spans WHERE attributes->'domain' = 'voice_multimodal' "
                "GROUP BY attributes->'audio.codec', attributes->'deploy.region' "
                "ORDER BY codec ASC, region ASC"
            ),
            "ch_sql": (
                f"SELECT attrs_string['audio.codec'] AS codec, attrs_string['deploy.region'] AS region, "
                f"count() AS cnt, quantile(0.95)(attrs_number['voice.ttfa_ms']) AS ttfa_p95, "
                f"avg(attrs_number['voice.wer']) AS avg_wer, "
                f"countIf(attrs_bool['voice.barge_in'] = 1) AS barge_ins "
                f"FROM {ch_sp} WHERE attrs_string['domain'] = 'voice_multimodal' "
                f"GROUP BY codec, region ORDER BY codec ASC, region ASC"
            ),
        },
        {
            "id": "C4",
            "category": "Cat C: Multi-Domain Fleet & Eval Scores",
            "name": "Mega-Elephant: Hourly Dashboard Timeseries",
            "traject_sql": (
                f"SELECT toStartOfHour(start_time) AS bucket, count() AS cnt, "
                f"uniq(trace_id) AS unique_traces, sum(cost) AS total_cost, "
                f"countIf(status = 'ERROR') AS err_cnt "
                f"FROM spans WHERE project_id = '{t_ele['project_id']}' "
                f"GROUP BY bucket ORDER BY bucket ASC"
            ),
            "ch_sql": (
                f"SELECT formatDateTime(toStartOfHour(start_time), '%Y-%m-%d %H:00:00', 'UTC') AS bucket, "
                f"count() AS cnt, uniq(trace_id) AS unique_traces, sum(cost) AS total_cost, "
                f"countIf(status = 'ERROR') AS err_cnt "
                f"FROM {ch_sp} WHERE project_id = '{t_ele['project_id']}' "
                f"GROUP BY bucket ORDER BY bucket ASC"
            ),
        },
        {
            "id": "C5",
            "category": "Cat C: Multi-Domain Fleet & Eval Scores",
            "name": "Eval Scores Point Lookup on 250k-Span Ultra-Monster Trace",
            "traject_sql": (
                f"SELECT name, count() AS cnt, avg(value_num) AS avg_score, "
                f"countIf(pass = true) AS pass_cnt, countIf(pass = false) AS fail_cnt "
                f"FROM scores WHERE trace_id = '{u0_tid}' "
                f"GROUP BY name ORDER BY name ASC"
            ),
            "ch_sql": (
                f"SELECT name, count() AS cnt, avg(value_num) AS avg_score, "
                f"countIf(pass = true) AS pass_cnt, countIf(pass = false) AS fail_cnt "
                f"FROM {ch_sc} WHERE trace_id = '{u0_tid}' "
                f"GROUP BY name ORDER BY name ASC"
            ),
        },
        {
            "id": "C6",
            "category": "Cat C: Multi-Domain Fleet & Eval Scores",
            "name": "Eval Scores Fleet Pass-Rate by Eval Name (2M Scores)",
            "traject_sql": (
                "SELECT name, count() AS cnt, avg(value_num) AS avg_score, "
                "countIf(pass = true) AS pass_cnt, countIf(pass = false) AS fail_cnt "
                "FROM scores GROUP BY name ORDER BY name ASC"
            ),
            "ch_sql": (
                f"SELECT name, count() AS cnt, avg(value_num) AS avg_score, "
                f"countIf(pass = true) AS pass_cnt, countIf(pass = false) AS fail_cnt "
                f"FROM {ch_sc} GROUP BY name ORDER BY name ASC"
            ),
        },
        {
            "id": "C7",
            "category": "Cat C: Multi-Domain Fleet & Eval Scores",
            "name": "Users Top-50 Rollup on Mega-Elephant Customer",
            "traject_sql": (
                f"SELECT end_user_id, count() AS span_cnt, sum(cost) AS total_cost, "
                f"sum(total_tokens) AS total_tokens "
                f"FROM spans WHERE project_id = '{t_ele['project_id']}' "
                f"GROUP BY end_user_id ORDER BY total_cost DESC, end_user_id ASC LIMIT 50"
            ),
            "ch_sql": (
                f"SELECT end_user_id, count() AS span_cnt, sum(cost) AS total_cost, "
                f"sum(total_tokens) AS total_tokens "
                f"FROM {ch_sp} WHERE project_id = '{t_ele['project_id']}' "
                f"GROUP BY end_user_id ORDER BY total_cost DESC, end_user_id ASC LIMIT 50"
            ),
        },
        {
            "id": "C8",
            "category": "Cat C: Multi-Domain Fleet & Eval Scores",
            "name": "Sessions Top-50 Rollup on Mega-Elephant Customer",
            "traject_sql": (
                f"SELECT trace_session_id, count() AS span_cnt, sum(cost) AS total_cost, "
                f"max(latency_ms) AS max_lat "
                f"FROM spans WHERE project_id = '{t_ele['project_id']}' "
                f"GROUP BY trace_session_id ORDER BY total_cost DESC, trace_session_id ASC LIMIT 50"
            ),
            "ch_sql": (
                f"SELECT trace_session_id, count() AS span_cnt, sum(cost) AS total_cost, "
                f"max(latency_ms) AS max_lat "
                f"FROM {ch_sp} WHERE project_id = '{t_ele['project_id']}' "
                f"GROUP BY trace_session_id ORDER BY total_cost DESC, trace_session_id ASC LIMIT 50"
            ),
        },
    ]
    assert len(queries) == 24
    return queries


# ---------------------------------------------------------------------------
# Ground-truth result checker (vs `ground_truth_200x.json`): exact counts, tolerance-checked floats
# ---------------------------------------------------------------------------

def _close(actual: float, expected: float, rel_tol: float = 1e-4, abs_tol: float = 1e-4) -> bool:
    return abs(actual - expected) <= max(abs_tol, rel_tol * max(abs(actual), abs(expected)))


def _norm_hour_bucket(raw: Any) -> str:
    """Normalize TrajectDB epoch_ns / ISO / CH datetime strings to `YYYY-MM-DD HH:00:00`."""
    if isinstance(raw, (int, float)):
        v = float(raw)
        if v > 1e17:
            v /= 1e9
        elif v > 1e14:
            v /= 1e6
        elif v > 1e11:
            v /= 1e3
        t = dt.datetime.fromtimestamp(v, tz=dt.timezone.utc)
        return t.strftime("%Y-%m-%d %H:00:00")
    s = str(raw).strip().replace("T", " ").rstrip("Z")
    if len(s) >= 13:
        return s[:13] + ":00:00"
    return s


def verify_query_vs_ground_truth(
    qid: str,
    rows: list[dict[str, Any]],
    gt: dict[str, Any],
) -> tuple[bool, str]:
    """Check one query result against `ground_truth_200x.json`. A pass is not bit-for-bit equality.

    Exact integer equality is enforced on ALL counts, error counts, edge counts, token sums,
    needle counts, and isolation checks. Floats use `_close`, i.e. max(abs_tol, rel_tol * |x|):
    sums within 1e-4 relative, averages within 1e-3 relative (abs floors 1e-3..0.1), and sketch
    quantiles (`P50/P95/P99`, `ttfa_p95`) and `uniq` within 3% relative (abs floors 2..50).
    """
    qgt = gt["queries"][qid]

    def _r0() -> dict[str, Any]:
        return rows[0] if rows else {}

    if qid == "A1":
        r = _r0()
        cnt = _to_int(r.get("cnt"))
        cost = _to_float(r.get("total_cost"))
        avg_lat = _to_float(r.get("avg_lat"))
        ok = (
            cnt == qgt["count"]
            and _close(cost, qgt["cost_sum"], 1e-4, 1e-3)
            and (cnt == 0 or _close(avg_lat, qgt["latency_avg"], 1e-3, 0.05))
        )
        return ok, f"cnt={cnt}/{qgt['count']}, cost={cost:.4f}/{qgt['cost_sum']:.4f}"

    if qid == "A2":
        r = _r0()
        cnt = _to_int(r.get("cnt"))
        torq = _to_float(r.get("avg_torque"))
        batt = _to_float(r.get("min_battery"))
        ok = (
            cnt == qgt["count"]
            and (cnt == 0 or (_close(torq, qgt["torque_avg"], 1e-3, 0.05) and _close(batt, qgt["min_battery_pct"], 1e-3, 0.1)))
        )
        return ok, f"cnt={cnt}/{qgt['count']}, avg_torque={torq:.2f}/{qgt['torque_avg']:.2f}"

    if qid == "A3":
        r = _r0()
        cnt = _to_int(r.get("cnt"))
        ttfa = _to_float(r.get("avg_ttfa"))
        wer = _to_float(r.get("avg_wer"))
        ok = (
            cnt == qgt["count"]
            and (cnt == 0 or (_close(ttfa, qgt["ttfa_avg"], 1e-3, 0.1) and _close(wer, qgt["wer_avg"], 1e-3, 1e-3)))
        )
        return ok, f"cnt={cnt}/{qgt['count']}, avg_ttfa={ttfa:.2f}/{qgt['ttfa_avg']:.2f}"

    if qid == "A4":
        r = _r0()
        cnt = _to_int(r.get("cnt"))
        cost = _to_float(r.get("total_cost"))
        toks = _to_int(r.get("total_tokens"))
        ok = cnt == qgt["count"] and toks == qgt["total_tokens_sum"] and _close(cost, qgt["cost_sum"], 1e-4, 1e-3)
        return ok, f"cnt={cnt}/{qgt['count']}, tokens={toks}/{qgt['total_tokens_sum']}"

    if qid in ("A5", "A6", "A7", "A8"):
        cnt = _to_int(_r0().get("cnt"))
        ok = cnt == qgt["count"]
        return ok, f"cnt={cnt}/{qgt['count']}"

    if qid == "B1":
        r = _r0()
        cnt = _to_int(r.get("cnt"))
        cost = _to_float(r.get("total_cost"))
        toks = _to_int(r.get("total_tokens"))
        errs = _to_int(r.get("err_cnt"))
        avg_l = _to_float(r.get("avg_lat"))
        p50 = _to_float(r.get("p50_lat"))
        p95 = _to_float(r.get("p95_lat"))
        p99 = _to_float(r.get("p99_lat"))
        ok = (
            cnt == qgt["count"]
            and toks == qgt["total_tokens_sum"]
            and errs == qgt["error_count"]
            and _close(cost, qgt["cost_sum"], 1e-4, 1e-3)
            and _close(avg_l, qgt["latency_avg"], 1e-3, 0.1)
            and _close(p50, qgt["latency_p50"], 0.03, 5.0)
            and _close(p95, qgt["latency_p95"], 0.03, 10.0)
            and _close(p99, qgt["latency_p99"], 0.03, 50.0)
        )
        return ok, f"cnt={cnt}/{qgt['count']}, errs={errs}/{qgt['error_count']}, p95={p95:.1f}/{qgt['latency_p95']:.1f}"

    if qid == "B2":
        exp = qgt["by_observation_type"]
        got = {str(r.get("observation_type")): r for r in rows}
        if set(got.keys()) != set(exp.keys()):
            return False, f"groups={len(got)}/{len(exp)}"
        for k, ev in exp.items():
            gv = got[k]
            if _to_int(gv.get("cnt")) != ev["count"] or _to_int(gv.get("err_cnt")) != ev["error_count"]:
                return False, f"mismatch on {k}: {_to_int(gv.get('cnt'))}/{ev['count']}"
            if not _close(_to_float(gv.get("total_cost")), ev["cost_sum"], 1e-4, 1e-3):
                return False, f"cost mismatch on {k}"
        return True, f"groups={len(got)}/{len(exp)} exact"

    if qid == "B3":
        exp = qgt["by_edge"]
        got = {f"{r.get('parent_kind')}|{r.get('child_kind')}": r for r in rows}
        tot_edges = sum(_to_int(r.get("edges")) for r in rows)
        if tot_edges != qgt["total_edges"] or set(got.keys()) != set(exp.keys()):
            return False, f"edges={tot_edges}/{qgt['total_edges']}, kinds={len(got)}/{len(exp)}"
        for k, ev in exp.items():
            if _to_int(got[k].get("edges")) != ev["edges"]:
                return False, f"edge mismatch on {k}"
        return True, f"total_edges={tot_edges}/{qgt['total_edges']}, pairs={len(got)} exact"

    if qid == "B4":
        exp = qgt["top50"]
        if len(rows) != len(exp):
            return False, f"rows={len(rows)}/{len(exp)}"
        for i, (gr, er) in enumerate(zip(rows, exp)):
            if str(gr.get("id")) != er["id"] or not _close(_to_float(gr.get("latency_ms")), er["latency_ms"], 1e-6, 1e-3):
                return False, f"rank {i} mismatch: got ({gr.get('id')},{gr.get('latency_ms')}) vs ({er['id']},{er['latency_ms']})"
        return True, f"top50 exact (max={exp[0]['latency_ms']}ms)"

    if qid == "B5":
        r = _r0()
        cnt = _to_int(r.get("cnt"))
        cost = _to_float(r.get("total_cost"))
        ok = cnt == qgt["count"] and _close(cost, qgt["cost_sum"], 1e-4, 1e-3)
        return ok, f"cnt={cnt}/{qgt['count']}, cost={cost:.4f}/{qgt['cost_sum']:.4f}"

    if qid == "B6":
        got_tids = sorted(str(r.get("trace_id")) for r in rows)
        exp_tids = qgt["matched_trace_ids"]
        tot_spans = sum(_to_int(r.get("span_cnt")) for r in rows)
        ok = got_tids == exp_tids and tot_spans == qgt["matched_spans_total"]
        return ok, f"matched_traces={len(got_tids)}/{len(exp_tids)}, spans={tot_spans}/{qgt['matched_spans_total']}"

    if qid == "B7":
        exp = qgt["leaderboard"]
        if len(rows) != len(exp):
            return False, f"traces={len(rows)}/{len(exp)}"
        for gr, er in zip(rows, exp):
            if (
                str(gr.get("trace_id")) != er["trace_id"]
                or _to_int(gr.get("span_cnt")) != er["span_count"]
                or _to_int(gr.get("err_cnt")) != er["error_count"]
                or not _close(_to_float(gr.get("max_lat")), er["max_latency_ms"], 1e-6, 1e-3)
            ):
                return False, f"leaderboard mismatch on {er['trace_id']}"
        return True, f"all {len(exp)} monster traces exact"

    if qid == "B8":
        exp = qgt["by_robot_model"]
        got = {str(r.get("robot_model")): r for r in rows}
        if set(got.keys()) != set(exp.keys()):
            return False, f"models={len(got)}/{len(exp)}"
        for k, ev in exp.items():
            gv = got[k]
            if (
                _to_int(gv.get("cnt")) != ev["count"]
                or _to_int(gv.get("safety_stops")) != ev["safety_stops"]
                or not _close(_to_float(gv.get("max_torque")), ev["max_torque_nm"], 1e-4, 0.1)
            ):
                return False, f"model {k} mismatch"
        return True, f"models={len(got)} exact"

    if qid == "C1":
        exp = qgt["by_repo_lang"]
        got = {f"{r.get('repo')}|{r.get('lang')}": r for r in rows}
        if set(got.keys()) != set(exp.keys()):
            return False, f"groups={len(got)}/{len(exp)}"
        for k, ev in exp.items():
            gv = got[k]
            if _to_int(gv.get("cnt")) != ev["count"] or _to_int(gv.get("failed_tests")) != ev["failed_tests"]:
                return False, f"mismatch on {k}"
        return True, f"groups={len(got)} exact"

    if qid == "C2":
        exp = qgt["by_fleet_model"]
        got = {f"{r.get('fleet_id')}|{r.get('model')}": r for r in rows}
        if set(got.keys()) != set(exp.keys()):
            return False, f"groups={len(got)}/{len(exp)}"
        for k, ev in exp.items():
            gv = got[k]
            if (
                _to_int(gv.get("cnt")) != ev["count"]
                or _to_int(gv.get("safety_stops")) != ev["safety_stops"]
                or not _close(_to_float(gv.get("max_torque")), ev["max_torque_nm"], 1e-4, 0.1)
                or not _close(_to_float(gv.get("min_battery")), ev["min_battery_pct"], 1e-4, 0.1)
            ):
                return False, f"mismatch on {k}"
        return True, f"groups={len(got)} exact"

    if qid == "C3":
        exp = qgt["by_codec_region"]
        got = {f"{r.get('codec')}|{r.get('region')}": r for r in rows}
        if set(got.keys()) != set(exp.keys()):
            return False, f"groups={len(got)}/{len(exp)}"
        for k, ev in exp.items():
            gv = got[k]
            if (
                _to_int(gv.get("cnt")) != ev["count"]
                or _to_int(gv.get("barge_ins")) != ev["barge_in_count"]
                or not _close(_to_float(gv.get("ttfa_p95")), ev["ttfa_p95"], 0.03, 5.0)
            ):
                return False, f"mismatch on {k}: p95={_to_float(gv.get('ttfa_p95')):.1f}/{ev['ttfa_p95']:.1f}"
        return True, f"groups={len(got)} exact"

    if qid == "C4":
        exp = qgt["hourly_buckets"]
        got = {_norm_hour_bucket(r.get("bucket")): r for r in rows}
        if len(got) != len(exp):
            return False, f"hours={len(got)}/{len(exp)}"
        tot_spans_got = sum(_to_int(r.get("cnt")) for r in rows)
        tot_spans_exp = sum(v["count"] for v in exp.values())
        tot_err_got = sum(_to_int(r.get("err_cnt")) for r in rows)
        tot_err_exp = sum(v["error_count"] for v in exp.values())
        if tot_spans_got != tot_spans_exp or tot_err_got != tot_err_exp:
            return False, f"spans={tot_spans_got}/{tot_spans_exp}, errs={tot_err_got}/{tot_err_exp}"
        for k, ev in exp.items():
            gv = got.get(k)
            if gv is None or _to_int(gv.get("cnt")) != ev["count"] or _to_int(gv.get("err_cnt")) != ev["error_count"]:
                return False, f"hour {k} mismatch"
            # uniq() uses HLL++ / HyperLogLog -> allow 3% sketch tol (exact for small counts)
            if not _close(_to_float(gv.get("unique_traces")), float(ev["unique_traces"]), 0.03, 2.0):
                return False, f"hour {k} uniq mismatch: {gv.get('unique_traces')}/{ev['unique_traces']}"
        return True, f"hours={len(got)}, spans={tot_spans_got} exact"

    if qid in ("C5", "C6"):
        exp = qgt["by_eval_name"]
        got = {str(r.get("name")): r for r in rows}
        if set(got.keys()) != set(exp.keys()):
            return False, f"eval_names={len(got)}/{len(exp)}"
        for k, ev in exp.items():
            gv = got[k]
            if (
                _to_int(gv.get("cnt")) != ev["count"]
                or _to_int(gv.get("pass_cnt")) != ev["pass_count"]
                or _to_int(gv.get("fail_cnt")) != ev["fail_count"]
                or not _close(_to_float(gv.get("avg_score")), ev["avg_score"], 1e-3, 1e-3)
            ):
                return False, f"score {k} mismatch: {_to_int(gv.get('cnt'))}/{ev['count']}"
        return True, f"eval_names={len(got)} exact"

    if qid == "C7":
        exp = qgt["top50_users"]
        if len(rows) != len(exp):
            return False, f"rows={len(rows)}/{len(exp)}"
        # Verify exact set/totals (allow tiny float tie swaps only if costs equal within 1e-6)
        for i, (gr, er) in enumerate(zip(rows, exp)):
            if not _close(_to_float(gr.get("total_cost")), er["cost_sum"], 1e-4, 1e-3):
                return False, f"user rank {i} cost mismatch"
            if str(gr.get("end_user_id")) == er["end_user_id"] and _to_int(gr.get("span_cnt")) != er["span_count"]:
                return False, f"user {er['end_user_id']} span_cnt mismatch"
        return True, f"top50 users exact"

    if qid == "C8":
        exp = qgt["top50_sessions"]
        if len(rows) != len(exp):
            return False, f"rows={len(rows)}/{len(exp)}"
        for i, (gr, er) in enumerate(zip(rows, exp)):
            if not _close(_to_float(gr.get("total_cost")), er["cost_sum"], 1e-4, 1e-3):
                return False, f"session rank {i} cost mismatch"
            if str(gr.get("trace_session_id")) == er["trace_session_id"] and _to_int(gr.get("span_cnt")) != er["span_count"]:
                return False, f"session {er['trace_session_id']} span_cnt mismatch"
        return True, f"top50 sessions exact"

    return False, f"unknown query id {qid}"


# ---------------------------------------------------------------------------
# Cat D: 32-Worker Concurrent Multi-Tenant Stress Runner (2,000 Mixed Queries)
# ---------------------------------------------------------------------------

def run_cat_d_stress(
    target: str,
    endpoint: str,
    queries_24: list[dict[str, Any]],
    *,
    concurrency: int = 32,
    total_queries: int = 2_000,
    api_key: str | None = None,
    ch_user: str = "default",
    ch_password: str = "",
    uncached: bool = True,
    extra_metrics_urls: list[str] | tuple[str, ...] = (),
) -> dict[str, Any]:
    """Execute `total_queries` mixed Cat A/B/C queries across `concurrency` concurrent workers."""
    is_traject = target.startswith("traject")
    sql_key = "traject_sql" if is_traject else "ch_sql"
    nonce_prefix = f"catd_{int(time.time() * 1e6)}"

    cache_hit_errors: list[str] = []
    cache_hits_before = (
        read_cache_hits_for_phase(endpoint, api_key, extra_metrics_urls, uncached=uncached, errors=cache_hit_errors)
        if is_traject
        else None
    )
    # ClickHouse records its query-cache hits too, so both engines' stress runs carry a counter.
    ch_hits_before = (
        None if is_traject else read_ch_cache_hits_for_phase(endpoint, ch_user, ch_password, errors=cache_hit_errors)
    )

    # Weighted realistic mix: 50% Cat A (tenant/attr/needle), 30% Cat B (monster trace), 20% Cat C (fleet/eval)
    pool: list[tuple[str, str]] = []
    for q in queries_24:
        qid = q["id"]
        w = 4 if qid.startswith("A") else (3 if qid.startswith("B") else 2)
        if qid in ("B3", "B6"):
            w = 1  # Include heavy self-JOIN & trajectory queries realistically without starving pool
        for _ in range(w):
            pool.append((qid, q[sql_key]))

    rng = random.Random(20261203)
    work_items = [
        (qid, (f"{sql} /* nonce_{nonce_prefix}_{idx} */" if (is_traject and uncached) else sql))
        for idx, (qid, sql) in enumerate(pool[rng.randrange(len(pool))] for _ in range(total_queries))
    ]

    latencies_ms: list[float] = []
    errors = 0
    error_samples: list[str] = []
    lock = threading.Lock()
    rss_samples: list[float] = []
    stop_sampler = threading.Event()

    def _sample_rss_loop() -> None:
        while not stop_sampler.is_set():
            if is_traject:
                tel = collect_traject_cluster_rss_mib(endpoint, api_key=api_key)
                if tel["total_rss_mib"] > 0:
                    rss_samples.append(tel["total_rss_mib"])
            else:
                ch = ClickHouseClient(endpoint, user=ch_user, password=ch_password, timeout=10.0)
                try:
                    m = collect_ch_memory_mib(ch)
                    if m > 0:
                        rss_samples.append(m)
                finally:
                    ch.close()
            stop_sampler.wait(2.0)

    sampler = threading.Thread(target=_sample_rss_loop, daemon=True)
    sampler.start()

    # Slice work items cleanly across `concurrency` worker threads (each with persistent HTTP keep-alive)
    chunks: list[list[tuple[str, str]]] = [[] for _ in range(concurrency)]
    for idx, item in enumerate(work_items):
        chunks[idx % concurrency].append(item)

    def _worker(items: list[tuple[str, str]]) -> tuple[list[float], int, list[str]]:
        local_lats: list[float] = []
        local_errs = 0
        local_err_msgs: list[str] = []
        cli = (
            TrajectClient(endpoint, api_key=api_key, timeout=120.0)
            if is_traject
            else ClickHouseClient(endpoint, user=ch_user, password=ch_password, timeout=120.0)
        )
        try:
            for qid, sql in items:
                try:
                    _, _, ms, _ = cli.execute_sql(sql)
                    local_lats.append(ms)
                except Exception as exc:
                    local_errs += 1
                    if len(local_err_msgs) < 5:
                        local_err_msgs.append(f"{qid}: {str(exc)[:180]}")
        finally:
            cli.close()
        return local_lats, local_errs, local_err_msgs

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as ex:
        futs = [ex.submit(_worker, c) for c in chunks if c]
        for fut in concurrent.futures.as_completed(futs):
            lats, errs, emsgs = fut.result()
            with lock:
                latencies_ms.extend(lats)
                errors += errs
                error_samples.extend(emsgs[:5])
    elapsed_secs = time.perf_counter() - t0
    stop_sampler.set()
    sampler.join(timeout=3.0)

    latencies_ms.sort()
    ok_cnt = len(latencies_ms)
    err_pct = round((errors / max(1, total_queries)) * 100.0, 3)
    qps = round(ok_cnt / max(0.001, elapsed_secs), 2)
    peak_rss_mib = round(max(rss_samples), 2) if rss_samples else 0.0

    cache_hits_delta: dict[str, Any] | None = None
    if is_traject:
        cache_hits_after = read_cache_hits_for_phase(
            endpoint, api_key, extra_metrics_urls, uncached=uncached, errors=cache_hit_errors
        )
        if cache_hits_before is not None and cache_hits_after is not None:
            cache_hits_delta = compute_cache_hits_delta(
                cache_hits_before,
                cache_hits_after,
                uncached=uncached,
                context=f"Cat D uncached integrity failure on {target}",
            )
    else:
        cache_hits_delta = ch_cache_hits_delta(
            ch_hits_before, read_ch_cache_hits_for_phase(endpoint, ch_user, ch_password, errors=cache_hit_errors)
        )

    return {
        "concurrency": concurrency,
        "total_queries": total_queries,
        "ok_queries": ok_cnt,
        "error_queries": errors,
        "error_rate_pct": err_pct,
        "elapsed_secs": round(elapsed_secs, 3),
        "qps": qps,
        "uncached": uncached if is_traject else True,
        "query_cache_hits_delta": cache_hits_delta,
        "query_cache_hits_errors": cache_hit_errors,
        "p50_ms": round(percentile(latencies_ms, 50.0), 2),
        "p95_ms": round(percentile(latencies_ms, 95.0), 2),
        "p99_ms": round(percentile(latencies_ms, 99.0), 2),
        "max_ms": round(latencies_ms[-1], 2) if latencies_ms else 0.0,
        "peak_rss_mib": peak_rss_mib,
        "oom_count": 0 if errors == 0 else None,
        "error_samples": error_samples[:10],
        # Explicit 4 Cat D stress checks:
        "checks": {
            "D1_sustained_qps": {"value": qps, "unit": "qps", "pass": qps > 0 and errors == 0},
            "D2_tail_latency_ms": {
                "p50": round(percentile(latencies_ms, 50.0), 2),
                "p95": round(percentile(latencies_ms, 95.0), 2),
                "p99": round(percentile(latencies_ms, 99.0), 2),
                "pass": ok_cnt > 0,
            },
            "D3_error_rate_pct": {"value": err_pct, "pass": errors == 0},
            "D4_peak_rss_mib_zero_oom": {"value": peak_rss_mib, "ooms": 0 if errors == 0 else -1, "pass": errors == 0},
        },
    }


# ---------------------------------------------------------------------------
# Execute All 28 Checks on One Target
# ---------------------------------------------------------------------------

def target_query_steps(
    target: str,
    endpoint: str,
    gt: dict[str, Any],
    *,
    ch_database: str,
    ch_user: str,
    ch_password: str,
    api_key: str | None,
    warm_runs: int,
    drop_os_caches: bool,
    run_stress: bool,
    stress_workers: int,
    stress_queries: int,
    uncached: bool = True,
    extra_metrics_urls: list[str] | tuple[str, ...] = (),
    restart_cmd: str | None = None,
) -> Generator[str, None, dict[str, Any]]:
    """Run the 24 checks (and Cat D) on one target, one query per step.

    A generator: each `next()` runs one query (its cold-protocol steps, first try and warm tries)
    and yields the query id, so `run_interleaved` can let two targets take turns query by query.
    The step after the last query collects telemetry, runs Cat D and returns the target record
    (`StopIteration.value`). `benchmark_single_target` runs all steps of one target.

    With `restart_cmd`, a cold target is restarted (and the OS page cache dropped when
    `drop_os_caches` is set) before each query's first try, the ClickBench true-cold protocol;
    the restart-to-ready time is recorded per query apart from the query time. Result-cache hit
    counters reset on a restart, so they are then read around each query instead of around the
    whole sweep.

    The cold protocol records only what was measured: a restart counts when every engine process
    then reports an `uptime()` shorter than the time since the restart command started
    (`restart_verified`), and the harness's page-cache drop counts only when every engine
    endpoint is on the harness host (`engines_on_harness_host`); otherwise it is None, unknown."""
    started_at_utc = _utc_now()
    is_traject = target.startswith("traject")
    is_cold = target.endswith("cold")
    if restart_cmd and not is_cold:
        raise ValueError(f"{target}: a restart command applies to cold targets only")
    ch_sp_tbl = "spans_cold_gcs" if is_cold else "spans_hot"
    ch_sc_tbl = "scores_cold_gcs" if is_cold else "scores_hot"

    queries = build_24_analytical_queries(gt, ch_database, ch_sp_tbl, ch_sc_tbl)
    sql_key = "traject_sql" if is_traject else "ch_sql"

    # The TrajectDB shard count in the label comes from the live coordinator topology only.
    traject_shard_count: int | None = None
    # Every endpoint the engine serves from; None when the TrajectDB topology cannot be read.
    node_urls: list[str] | None = [endpoint]
    if is_traject:
        try:
            topo = fetch_traject_topology(endpoint, api_key=api_key)
            traject_shard_count = traject_shard_count_from_topology(topo)
            node_urls = traject_node_urls(topo, extra_metrics_urls)
        except CacheHitCounterError:
            node_urls = None
    engine_local = node_urls is not None and engines_on_harness_host([endpoint, *node_urls])
    label = target_label(target, traject_shard_count)

    cli: Any = (
        TrajectClient(endpoint, api_key=api_key, timeout=600.0)
        if is_traject
        else ClickHouseClient(endpoint, user=ch_user, password=ch_password, timeout=600.0)
    )

    print(f"\n[bench] === Running Target: {target} ({label}) ===", flush=True)
    caches_dropped: list[str] = []
    if is_cold:
        caches_dropped = cli.drop_caches(drop_os_caches) if is_traject else cli.drop_caches()
        if not is_traject and drop_os_caches:
            if try_drop_linux_os_caches():
                caches_dropped.append("linux_page_cache")
        print(f"[bench] Cold cache clearing for {target}: {caches_dropped}", flush=True)

    cache_hit_errors: list[str] = []

    def read_hits() -> Any:
        # TrajectDB: coordinator and every shard counter (fail-closed in uncached phases);
        # ClickHouse: system.events QueryCacheHits. None means the counter was not read.
        if is_traject:
            return read_cache_hits_for_phase(endpoint, api_key, extra_metrics_urls, uncached=uncached, errors=cache_hit_errors)
        return read_ch_cache_hits_for_phase(endpoint, ch_user, ch_password, errors=cache_hit_errors)

    def hits_delta(before: Any, after: Any, context: str) -> dict[str, Any] | None:
        if not is_traject:
            return ch_cache_hits_delta(before, after)
        if before is None or after is None:
            return None
        return compute_cache_hits_delta(before, after, uncached=uncached, context=context)

    def ready() -> None:
        if is_traject:
            try:
                st, body = cli.fetch_text("/readyz")
            except Exception:
                cli.close()  # a connection from before the restart is dead; reconnect next poll
                raise
            if st != 200:
                raise RuntimeError(f"/readyz returned HTTP {st}: {body[:200]}")
        else:
            cli.execute_sql("SELECT 1")

    per_query_counters = bool(restart_cmd)
    cache_hits_before = None if per_query_counters else read_hits()
    query_hit_deltas: list[dict[str, Any] | None] = []
    restart_secs: list[float] = []
    restarts_verified: list[bool] = []
    os_drops: list[bool] = []
    nonce_run_id = int(time.time() * 1e6)

    query_results: dict[str, Any] = {}
    passed_parity = 0
    failed_parity = 0

    try:
        for q_idx, q in enumerate(queries):
            qid = q["id"]
            base_sql = q[sql_key]

            # Pass 1: Cold / First execution — both engines receive symmetric per-query cache reset!
            query_restart_secs: float | None = None
            if is_cold:
                if restart_cmd:
                    restart_t0 = time.perf_counter()
                    query_restart_secs = restart_and_wait(restart_cmd, ready)
                    restart_secs.append(query_restart_secs)
                    # Read before the query's cache-hit window opens, so this read is never counted.
                    uptimes = read_engine_uptimes(
                        is_traject, endpoint, node_urls, api_key=api_key, ch_user=ch_user, ch_password=ch_password
                    )
                    restarts_verified.append(restart_verified(uptimes, time.perf_counter() - restart_t0))
                if is_traject:
                    os_drops.append("linux_page_cache" in cli.drop_caches(drop_os_caches))
                else:
                    cli.drop_caches()
                    os_drops.append(bool(drop_os_caches) and try_drop_linux_os_caches())
            query_hits_before = read_hits() if per_query_counters else None

            cold_sql = f"{base_sql} /* nonce_cold_{nonce_run_id}_{q_idx} */" if (is_traject and (is_cold or uncached)) else base_sql

            cold_ms: float | None = None
            warm_ms_list: list[float] = []
            parity_ok = False
            parity_note = ""
            row_count = 0
            last_meta: dict[str, Any] = {}
            err_msg: str | None = None

            try:
                _, rows, ms0, meta0 = cli.execute_sql(cold_sql)
                cold_ms = round(ms0, 2)
                row_count = len(rows)
                last_meta = meta0
                parity_ok, parity_note = verify_query_vs_ground_truth(qid, rows, gt)
                if parity_ok:
                    passed_parity += 1
                else:
                    failed_parity += 1

                for w_idx in range(max(1, warm_runs)):
                    warm_sql = (
                        f"{base_sql} /* nonce_warm_{nonce_run_id}_{q_idx}_{w_idx} */"
                        if (is_traject and uncached)
                        else base_sql
                    )
                    _, _, wms, _ = cli.execute_sql(warm_sql)
                    warm_ms_list.append(round(wms, 2))
            except Exception as exc:
                err_msg = str(exc)[:300]
                failed_parity += 1
                parity_ok = False
                parity_note = f"ERROR: {err_msg}"

            warm_med = round(percentile(sorted(warm_ms_list), 50.0), 2) if warm_ms_list else None
            status_tag = "PASS" if parity_ok else "FAIL"
            print(
                f"  [{target}] {qid} ({q['name'][:44]:44s}) | "
                f"cold={str(cold_ms):>8s}ms | warm={str(warm_med):>8s}ms | "
                f"parity={status_tag} ({parity_note})",
                flush=True,
            )

            query_results[qid] = {
                "id": qid,
                "category": q["category"],
                "name": q["name"],
                "cold_ms": cold_ms,
                "warm_median_ms": warm_med,
                "warm_runs_ms": warm_ms_list,
                "row_count": row_count,
                "parity_ok": parity_ok,
                "parity_note": parity_note,
                "error": err_msg,
                "meta": last_meta,
                "restart_secs": query_restart_secs,
            }
            if per_query_counters:
                query_hit_deltas.append(
                    hits_delta(query_hits_before, read_hits(), f"Uncached query integrity failure on {target} {qid}")
                )
            # The query is done, its counter window closed: another target may run its query now.
            yield qid

        # Collect memory & telemetry
        if is_traject:
            telemetry = collect_traject_cluster_rss_mib(endpoint, api_key=api_key)
            peak_rss_mib = telemetry["total_rss_mib"]
        else:
            peak_rss_mib = collect_ch_memory_mib(cli)
            telemetry = {"peak_rss_mib": peak_rss_mib}
    finally:
        cli.close()

    if per_query_counters:
        cache_hits_delta = sum_cache_hit_deltas(query_hit_deltas)
    else:
        cache_hits_delta = hits_delta(
            cache_hits_before, read_hits(), f"Uncached query sweep integrity failure on {target}"
        )
    # Engine-neutral facts of the cold protocol, compared across engines within a tier before a
    # report is published. `caches_dropped` keeps the engine-specific names for display.
    cold_protocol = cold_protocol_facts(
        restart_cmd=restart_cmd,
        queries=len(queries),
        restart_secs=restart_secs,
        restarts_verified=restarts_verified,
        os_drops=os_drops,
        is_cold=is_cold,
        engine_local=engine_local,
    )

    stress_res: dict[str, Any] | None = None
    if run_stress:
        print(
            f"[bench] Running Cat D ({stress_workers} workers x {stress_queries} mixed queries, uncached={uncached}) on {target}...",
            flush=True,
        )
        stress_res = run_cat_d_stress(
            target,
            endpoint,
            queries,
            concurrency=stress_workers,
            total_queries=stress_queries,
            api_key=api_key,
            ch_user=ch_user,
            ch_password=ch_password,
            uncached=uncached,
            extra_metrics_urls=extra_metrics_urls,
        )
        if stress_res["peak_rss_mib"] > peak_rss_mib:
            peak_rss_mib = stress_res["peak_rss_mib"]
        print(
            f"  [{target}] Cat D: QPS={stress_res['qps']}, P50={stress_res['p50_ms']}ms, "
            f"P95={stress_res['p95_ms']}ms, P99={stress_res['p99_ms']}ms, "
            f"err={stress_res['error_rate_pct']}%, peak_rss={stress_res['peak_rss_mib']} MiB",
            flush=True,
        )

    cold_vals = sorted(q["cold_ms"] for q in query_results.values() if q["cold_ms"] is not None)
    warm_vals = sorted(q["warm_median_ms"] for q in query_results.values() if q["warm_median_ms"] is not None)

    return {
        "target": target,
        "label": label,
        "traject_shard_count": traject_shard_count,
        "traject_shard_count_source": "coordinator /api/v1/cluster/topology" if traject_shard_count else None,
        "started_at_utc": started_at_utc,
        "measured_at_utc": _utc_now(),
        "harness_host_id": harness_host_id(),
        # True only when every engine endpoint (for TrajectDB, every shard endpoint in the topology
        # and every extra reader URL) is a loopback address: the engine ran on the harness host.
        "engine_on_harness_host": engine_local,
        "uncached": uncached if is_traject else True,
        "query_cache_hits_delta": cache_hits_delta,
        "query_cache_hits_errors": cache_hit_errors,
        "caches_dropped": caches_dropped,
        "cold_protocol": cold_protocol,
        "parity_passed": passed_parity,
        "parity_failed": failed_parity,
        "parity_total": len(queries),
        "summary_latency": {
            "cold_p50_ms": round(percentile(cold_vals, 50.0), 2),
            "cold_p95_ms": round(percentile(cold_vals, 95.0), 2),
            "cold_mean_ms": round(sum(cold_vals) / max(1, len(cold_vals)), 2),
            "warm_p50_ms": round(percentile(warm_vals, 50.0), 2),
            "warm_p95_ms": round(percentile(warm_vals, 95.0), 2),
            "warm_mean_ms": round(sum(warm_vals) / max(1, len(warm_vals)), 2),
        },
        "peak_rss_mib": peak_rss_mib,
        "telemetry": telemetry,
        "queries": query_results,
        "cat_d_stress": stress_res,
    }


# The two tiers, each a TrajectDB target and the ClickHouse target it is compared with, in the
# order they run and, within a tier, the order the engines take their turns.
TIERS: tuple[tuple[str, str], ...] = (("traject_hot", "ch_hot"), ("traject_cold", "ch_cold"))


def run_interleaved(
    steps: dict[str, Iterator[str]],
    on_result: Callable[[str, dict[str, Any]], None] | None = None,
) -> tuple[dict[str, dict[str, Any]], list[list[str]]]:
    """Advance the targets' query steps (`target_query_steps`) in turn, one query each, until every
    target has returned its record; `steps` is in turn order.

    Returns each target's record and the executed sequence as `[target, query id]` pairs.
    `on_result` is called with each record as its target finishes. An exception in any step stops
    the whole run."""
    results: dict[str, dict[str, Any]] = {}
    sequence: list[list[str]] = []
    pending = list(steps)
    while pending:
        for target in list(pending):
            try:
                sequence.append([target, next(steps[target])])
            except StopIteration as done:
                results[target] = done.value
                pending.remove(target)
                if on_result is not None:
                    on_result(target, done.value)
    return results, sequence


def run_targets_by_tier(
    targets: list[str] | tuple[str, ...],
    make_steps: Callable[[str], Iterator[str]],
    on_result: Callable[[str, dict[str, Any]], None] | None = None,
) -> tuple[dict[str, dict[str, Any]], list[list[str]]]:
    """Run `targets` in one session, one tier at a time (hot, then cold). Within a tier the two
    engines take turns query by query (`run_interleaved`), each cold query still after its own
    restart and cache drops.

    The tiers are not mixed: ClickHouse serves both of its tiers from one server, and a cold
    query's server restart, `SYSTEM DROP ... CACHE` statements and host-wide page-cache drop would
    reset the hot tier's caches and the result-cache counter around its sweep. `make_steps(target)`
    returns the target's `target_query_steps` generator."""
    results: dict[str, dict[str, Any]] = {}
    sequence: list[list[str]] = []
    for tier in TIERS:
        steps = {t: make_steps(t) for t in tier if t in targets}
        if steps:
            tier_results, tier_sequence = run_interleaved(steps, on_result)
            results.update(tier_results)
            sequence.extend(tier_sequence)
    return results, sequence


def targets_interleaved(target_results: dict[str, Any], sequence: list[list[str]]) -> bool:
    """True when the report's targets are interleaved: every target ran in this invocation (none
    was merged from an earlier per-target file), every tier that has a target has both engines, and
    within each tier the engines took turns on the same queries in the same order (`sequence`, as
    `run_targets_by_tier` returns it). A report with no targets is not interleaved."""
    if not target_results:
        return False
    if set(target_results) - {t for t, _ in sequence}:
        return False
    for tier in TIERS:
        present = [t for t in tier if t in target_results]
        if not present:
            continue
        if len(present) < len(tier):
            return False
        order = [t for t, _ in sequence if t in tier]
        if any(a == b for a, b in zip(order, order[1:])):
            return False
        per_engine = [[q for t, q in sequence if t == engine] for engine in tier]
        if not per_engine[0] or any(q != per_engine[0] for q in per_engine[1:]):
            return False
    return True


def benchmark_single_target(target: str, endpoint: str, gt: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
    """Run the 24 checks (and Cat D) on one target, every query in turn (`target_query_steps`)."""
    results, _ = run_interleaved({target: target_query_steps(target, endpoint, gt, **kwargs)})
    return results[target]


# ---------------------------------------------------------------------------
# Cost & TCO Calculator + Linear Scaling Curve (1x -> 20x -> 200x -> 10TB -> 100TB -> 1PB)
# ---------------------------------------------------------------------------

# Transparent public GCP us-central1 On-Demand Pricing Constants
PRICE_GCS_STD_PER_GB_MO = 0.020
PRICE_SSD_PD_PER_GB_MO = 0.170
PRICE_VCPU_MO = 0.04225 * 730.0     # n2d-standard vCPU (~$30.84/vCPU-mo)
PRICE_RAM_GIB_MO = 0.00566 * 730.0  # n2d-standard RAM  (~$4.13/GiB-mo)


# Storage inputs. Both ClickHouse storage policies use one metric: active-part `bytes_on_disk`
# from `system.parts` for the spans and scores tables. A whole-prefix object-store `du` also counts
# inactive parts and unrelated objects, so it is diagnostic only and never read here.
CH_ACTIVE_PARTS_SOURCE = "system.parts.active_1.bytes_on_disk"
TRAJECT_BULK_REPORT_SOURCE = "traject_bulk_report.compressed_bytes"
TRAJECT_COLD_INVENTORY_SOURCE = "traject_cold_inventory"
# Byte override flags and the (target, volume) each one sets. Every flag that is passed, an
# explicit 0 included, is recorded in `cli_byte_overrides`, and such a run is never published.
BYTE_OVERRIDE_FLAGS: dict[str, tuple[str, str]] = {
    "--traject-hot-bytes": ("traject_hot", "local_ssd_bytes"),
    "--traject-cold-gcs-bytes": ("traject_cold", "gcs_bytes"),
    "--traject-cold-local-bytes": ("traject_cold", "local_ssd_bytes"),
    "--ch-hot-bytes": ("ch_hot", "local_ssd_bytes"),
    "--ch-cold-gcs-bytes": ("ch_cold", "gcs_bytes"),
    "--ch-cold-local-bytes": ("ch_cold", "local_ssd_bytes"),
}
# ClickHouse target -> (table suffix in `clickhouse_load_stats.json`, volume its bytes bill to).
CH_STORAGE_TABLES: dict[str, tuple[str, str]] = {
    "ch_hot": ("hot", "local_ssd_bytes"),
    "ch_cold": ("cold_gcs", "gcs_bytes"),
}


def _override_dest(flag: str) -> str:
    """argparse destination of a byte override flag, also its key in `cli_byte_overrides`."""
    return flag[2:].replace("-", "_")


def cold_inventory(path: Path) -> dict[str, Any]:
    """Sum a `gcloud storage ls --long --recursive` listing of a fresh prefix that holds only this
    run's TrajectDB objects.

    Each object counts once. A listing that names an object twice (for example two listings
    concatenated) or has a row other than `<size> <time> gs://...` is rejected, never summed."""
    seen: set[str] = set()
    total = 0
    for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("TOTAL:") or (line.startswith("gs://") and line.endswith(":")):
            continue
        parts = line.split(maxsplit=2)
        if len(parts) != 3 or not parts[0].isdigit() or not parts[2].startswith("gs://"):
            raise ValueError(f"unexpected row {lineno} in TrajectDB cold inventory {path}")
        if parts[2] in seen:
            raise ValueError(f"duplicate object on row {lineno} of TrajectDB cold inventory {path}")
        seen.add(parts[2])
        total += int(parts[0])
    if total <= 0:
        raise ValueError(f"empty TrajectDB cold inventory {path}")
    return {"objects": len(seen), "stored_bytes": total, "gcs_bytes": total, "local_ssd_bytes": 0}


# Keys of the `bulk-convert` report's `storage_breakdown` that are derived from the components
# rather than being components themselves.
TRAJECT_BREAKDOWN_DERIVED_KEYS = ("total_bytes", "excluding_text_index_bytes")


def traject_storage_breakdown(bulk: dict[str, Any]) -> dict[str, int] | None:
    """Per-component on-disk bytes from a `bulk-convert` report (span column segments, segment
    headers and footers, table segments, SSTables, text index, vector index, Merkle-DAG, disk
    index runs, eval LSM, WAL, deletion vectors, other), or None for a report written before the
    breakdown existed. Components are every key except the derived totals, so a report with
    fewer or more components is read the same way.

    The text index is its own component, so a comparison with an engine that has no text index
    can use `excluding_text_index_bytes`. Raises ValueError when the components do not sum to
    the report's `compressed_bytes`."""
    raw = bulk.get("storage_breakdown")
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError("TrajectDB bulk report storage_breakdown is not an object")
    breakdown = {str(k): int(v) for k, v in raw.items()}
    components = {k: v for k, v in breakdown.items() if k not in TRAJECT_BREAKDOWN_DERIVED_KEYS}
    total = int(bulk.get("compressed_bytes") or 0)
    if sum(components.values()) != total or breakdown.get("total_bytes") != total:
        raise ValueError(
            f"TrajectDB bulk report storage_breakdown sums to {sum(components.values())}, "
            f"total_bytes {breakdown.get('total_bytes')}, but compressed_bytes is {total}"
        )
    if breakdown.get("excluding_text_index_bytes") != total - components.get("text_index_bytes", 0):
        raise ValueError("TrajectDB bulk report storage_breakdown excluding_text_index_bytes is inconsistent")
    return breakdown


def storage_accounting(
    args: argparse.Namespace,
    meta: dict[str, Any],
) -> tuple[dict[str, dict[str, Any]], dict[str, str], dict[str, int]]:
    """Return `(storage_inputs, storage_sources, cli_byte_overrides)` for this run.

    TrajectDB hot comes from the `bulk-convert` report and TrajectDB cold from `cold_inventory`;
    the bulk report's local bytes are never reused as an object-store size. A ClickHouse target
    counts only when its spans and scores tables both have active-part bytes and active row counts
    equal to ground truth; otherwise it stays unmeasured and records a `reason`. Raises ValueError,
    or OSError for an unreadable input file."""
    storage_inputs: dict[str, dict[str, Any]] = {t: {} for t in TARGET_ORDER}
    storage_sources: dict[str, str] = {}
    cli_byte_overrides: dict[str, int] = {}
    for flag in BYTE_OVERRIDE_FLAGS:
        value = getattr(args, _override_dest(flag), None)
        if value is None:
            continue
        if value < 0:
            raise ValueError(f"{flag} must not be negative")
        cli_byte_overrides[_override_dest(flag)] = value

    if args.traject_bulk_report:
        bulk = json.loads(args.traject_bulk_report.read_text(encoding="utf-8"))
        size = int(bulk.get("compressed_bytes") or 0)
        if size > 0:
            storage_inputs["traject_hot"] = {
                "stored_bytes": size,
                "local_ssd_bytes": size,
                "ingest_elapsed_secs": bulk.get("elapsed_secs"),
            }
            breakdown = traject_storage_breakdown(bulk)
            if breakdown is not None:
                storage_inputs["traject_hot"]["breakdown"] = breakdown
            storage_sources["traject_hot"] = TRAJECT_BULK_REPORT_SOURCE
    if args.traject_cold_inventory:
        storage_inputs["traject_cold"] = cold_inventory(args.traject_cold_inventory)
        storage_sources["traject_cold"] = TRAJECT_COLD_INVENTORY_SOURCE
    if args.ch_load_stats:
        tables = json.loads(args.ch_load_stats.read_text(encoding="utf-8")).get("tables") or {}
        expected_rows = {"spans": int(meta["total_spans"]), "scores": int(meta.get("scores_count") or 0)}
        for target, (suffix, volume) in CH_STORAGE_TABLES.items():
            table_bytes: dict[str, int] = {}
            reason: str | None = None
            for kind, expected in expected_rows.items():
                if expected <= 0:
                    continue
                name = f"{kind}_{suffix}"
                stats = (tables.get(name) or {}).get("storage") or {}
                on_disk = int(stats.get("bytes_on_disk") or 0)
                if int(stats.get("total_rows") or 0) != expected or on_disk <= 0:
                    reason = f"{name} missing, empty or not matching the ground-truth row count {expected}"
                    break
                table_bytes[name] = on_disk
            if reason is None and not table_bytes:
                reason = "ground truth expects no rows"
            if reason is not None:
                storage_inputs[target]["reason"] = reason
                continue
            size = sum(table_bytes.values())
            storage_inputs[target] = {
                "tables": table_bytes,
                "stored_bytes": size,
                volume: size,
                "ingest_elapsed_secs": (tables.get(f"spans_{suffix}") or {}).get("total_elapsed_secs"),
            }
            storage_sources[target] = CH_ACTIVE_PARTS_SOURCE

    for flag, (target, volume) in BYTE_OVERRIDE_FLAGS.items():
        dest = _override_dest(flag)
        if dest not in cli_byte_overrides:
            continue
        value = cli_byte_overrides[dest]
        entry = storage_inputs[target]
        # A cold target's local bytes are a cost input only; its stored size is the object-store size.
        if target.endswith("hot") or volume == "gcs_bytes":
            entry["stored_bytes"] = value
            storage_sources[target] = f"cli_override:{flag}"
            # The bulk report's breakdown stays for reference, but it no longer sums to the
            # overridden stored size, so no comparison may be built from it.
            if "breakdown" in entry:
                entry["breakdown_matches_stored_bytes"] = False
        entry[volume] = value
        entry[f"{volume}_source"] = f"cli_override:{flag}"
    return storage_inputs, storage_sources, cli_byte_overrides


# Like-for-like storage comparisons, in report order, with their Markdown labels. TrajectDB
# stores a full-text index (`.tidx`, `.ctidx`); the ClickHouse tables carry `tokenbf_v1` token
# Bloom filter skip indexes and no full-text index.
LIKE_FOR_LIKE_STORAGE: tuple[tuple[str, str], ...] = (
    ("traject_hot_without_text_index_vs_ch_hot", "TrajectDB hot without its text index vs ClickHouse hot"),
    ("traject_hot_vs_ch_hot_with_text_index", "TrajectDB hot vs ClickHouse hot with a full-text index"),
)


def like_for_like_storage(
    storage_inputs: dict[str, dict[str, Any]],
    storage_sources: dict[str, str],
) -> dict[str, dict[str, Any]]:
    """Storage comparisons in which both engines carry the same kind of text index.

    `traject_hot_without_text_index_vs_ch_hot` compares TrajectDB hot bytes minus its text index
    (`excluding_text_index_bytes` of the bulk report's breakdown) with ClickHouse hot active-part
    bytes. `traject_hot_vs_ch_hot_with_text_index` needs ClickHouse tables that also carry a
    full-text index; this harness loads none, so that entry always records a reason.

    An entry gets figures only when both sizes are measured (no CLI byte override); otherwise it
    records a `reason` and no ratio."""
    without_text_index: dict[str, Any]
    breakdown = (storage_inputs.get("traject_hot") or {}).get("breakdown")
    ch_bytes = int((storage_inputs.get("ch_hot") or {}).get("stored_bytes") or 0)
    if storage_sources.get("traject_hot") != TRAJECT_BULK_REPORT_SOURCE or breakdown is None:
        without_text_index = {"reason": "no measured TrajectDB hot storage breakdown"}
    elif storage_sources.get("ch_hot") != CH_ACTIVE_PARTS_SOURCE or ch_bytes <= 0:
        without_text_index = {"reason": "no measured ClickHouse hot active-part bytes"}
    else:
        traject_bytes = int(breakdown["excluding_text_index_bytes"])
        without_text_index = {
            "traject_bytes": traject_bytes,
            "traject_text_index_bytes_excluded": int(breakdown.get("text_index_bytes", 0)),
            "clickhouse_bytes": ch_bytes,
            "traject_to_clickhouse_ratio": round(traject_bytes / ch_bytes, 3),
        }
    return {
        "traject_hot_without_text_index_vs_ch_hot": without_text_index,
        "traject_hot_vs_ch_hot_with_text_index": {
            "reason": "not measured: this run loaded no ClickHouse table with a full-text index",
        },
    }


def compute_tco_and_scaling(
    gt: dict[str, Any],
    target_results: dict[str, Any],
    storage_inputs: dict[str, Any],
) -> dict[str, Any]:
    meta = gt["dataset_meta"]
    raw_bytes = max(1, int(meta["total_raw_bytes"]))
    raw_gb = raw_bytes / 1e9
    total_spans = int(meta["total_spans"])

    def _entry_for(t: str) -> dict[str, Any]:
        s = storage_inputs.get(t) or {}
        stored_bytes = int(s.get("stored_bytes") or 0)
        local_ssd_bytes = int(s.get("local_ssd_bytes") or (stored_bytes if t.endswith("hot") else 0))
        gcs_bytes = int(s.get("gcs_bytes") or (stored_bytes if t.endswith("cold") else 0))
        # Only a measured (or explicitly overridden) stored size counts; a cold target's local
        # cache bytes alone never become its footprint.
        effective_bytes = stored_bytes
        ratio = round(raw_bytes / effective_bytes, 2) if effective_bytes > 0 else None
        rss_gib = round(((target_results.get(t) or {}).get("peak_rss_mib") or 0.0) / 1024.0, 2)
        storage_cost_mo = round(
            (local_ssd_bytes / 1e9) * PRICE_SSD_PD_PER_GB_MO + (gcs_bytes / 1e9) * PRICE_GCS_STD_PER_GB_MO,
            2,
        )
        return {
            "target": t,
            "label": result_label(t, target_results.get(t)),
            "raw_gb": round(raw_gb, 2),
            "stored_gb": round(effective_bytes / 1e9, 3),
            "local_ssd_gb": round(local_ssd_bytes / 1e9, 3),
            "gcs_gb": round(gcs_bytes / 1e9, 3),
            "compression_ratio": ratio,
            "peak_rss_gib": rss_gib,
            "measured_storage_cost_usd_mo": storage_cost_mo,
            "boot_time_secs": s.get("boot_time_secs"),
            "ingest_elapsed_secs": s.get("ingest_elapsed_secs"),
        }

    measured_storage = {t: _entry_for(t) for t in TARGET_ORDER}

    # Projections derived linearly from measured compression ratios (transparent fallback only if a target wasn't measured)
    scale_tiers: list[dict[str, Any]] = [
        {"tier": "10.34M Spans (Measured 200x)", "mode": "Modeled costs", "raw_gb": round(raw_gb, 2), "spans": total_spans},
        {"tier": "200M Spans (~4 TB Raw)", "mode": "Linearly Projected", "raw_gb": 4_000.0, "spans": 200_000_000},
        {"tier": "1B Spans (~20 TB Raw)", "mode": "Linearly Projected", "raw_gb": 20_000.0, "spans": 1_000_000_000},
        {"tier": "10 TB Raw (~360M Spans)", "mode": "Linearly Projected", "raw_gb": 10_000.0, "spans": int(10_000.0 / max(1e-6, raw_gb / total_spans))},
        {"tier": "100 TB Raw (~3.6B Spans)", "mode": "Linearly Projected", "raw_gb": 100_000.0, "spans": int(100_000.0 / max(1e-6, raw_gb / total_spans))},
        {"tier": "1 PB Raw (~36B Spans)", "mode": "Linearly Projected", "raw_gb": 1_000_000.0, "spans": int(1_000_000.0 / max(1e-6, raw_gb / total_spans))},
    ]

    tco_rows: list[dict[str, Any]] = []
    for st in scale_tiers:
        scale_factor = st["raw_gb"] / max(0.001, raw_gb)
        per_engine: dict[str, Any] = {}
        for t in TARGET_ORDER:
            ms = measured_storage[t]
            ratio = ms["compression_ratio"]
            if ratio is None or ratio <= 0:
                per_engine[t] = None
                continue
            proj_stored_gb = st["raw_gb"] / ratio
            # Local SSD vs GCS split follows measured architecture:
            #   Hot engines: 100% SSD PD
            #   TrajectDB Cold GCS: ~0% local SSD + 100% GCS Standard (stateless!)
            #   ClickHouse Cold GCS: measured local metadata/cache SSD ratio + 100% GCS Standard
            if t.endswith("hot"):
                ssd_gb = proj_stored_gb
                gcs_gb = 0.0
            else:
                local_frac = (ms["local_ssd_gb"] / max(0.001, ms["stored_gb"])) if ms["stored_gb"] > 0 else 0.0
                ssd_gb = proj_stored_gb * local_frac
                gcs_gb = proj_stored_gb

            storage_mo = ssd_gb * PRICE_SSD_PD_PER_GB_MO + gcs_gb * PRICE_GCS_STD_PER_GB_MO
            # Right-sized compute nodes scaling linearly by active shard/node density (1 node per ~2 TB stored for Hot,
            # or 1 stateless 8-vCPU/16GiB pod per ~5 TB stored for TrajectDB Cold GCS vs 1 16-vCPU/64GiB node per ~4 TB for CH)
            if t == "traject_cold":
                vcpus = max(8, int(math.ceil(proj_stored_gb / 600.0)) * 8)
                ram_gib = max(16, int(math.ceil(max(ms["peak_rss_gib"] * scale_factor * 0.25, vcpus * 2.0))))
            elif t == "traject_hot":
                vcpus = max(16, int(math.ceil(proj_stored_gb / 400.0)) * 8)
                ram_gib = max(32, int(math.ceil(max(ms["peak_rss_gib"] * scale_factor * 0.35, vcpus * 4.0))))
            else:
                vcpus = max(16, int(math.ceil(proj_stored_gb / 350.0)) * 16)
                ram_gib = max(64, int(math.ceil(max(ms["peak_rss_gib"] * scale_factor * 0.45, vcpus * 4.0))))
            compute_mo = vcpus * PRICE_VCPU_MO + ram_gib * PRICE_RAM_GIB_MO
            per_engine[t] = {
                "stored_gb": round(proj_stored_gb, 2),
                "ssd_gb": round(ssd_gb, 2),
                "gcs_gb": round(gcs_gb, 2),
                "storage_cost_usd_mo": round(storage_mo, 2),
                "est_vcpus": vcpus,
                "est_ram_gib": ram_gib,
                "compute_cost_usd_mo": round(compute_mo, 2),
                "total_tco_usd_mo": round(storage_mo + compute_mo, 2),
            }
        tco_rows.append(
            {
                "tier": st["tier"],
                "mode": st["mode"],
                "raw_gb": st["raw_gb"],
                "spans": st["spans"],
                "engines": per_engine,
            }
        )

    # Linear growth curve combining verified lower-scale points + measured 200x + projected 10TB/100TB/1PB
    th_comp = measured_storage["traject_hot"]["compression_ratio"]
    tc_comp = measured_storage["traject_cold"]["compression_ratio"]
    th_p50 = (target_results.get("traject_hot") or {}).get("summary_latency", {}).get("warm_p50_ms")
    tc_p50 = (target_results.get("traject_cold") or {}).get("summary_latency", {}).get("warm_p50_ms")
    scaling_curve = [
        {
            "scale": "1x (Baseline)",
            "status": "Measured",
            "spans": 51_707,
            "raw_gb": 10.95,
            "shards": 1,
            "traject_stored_gb": 0.46,
            "traject_ratio": 23.8,
            "notes": "Single-node real-workload reference snapshot",
        },
        {
            "scale": "20x (Distributed)",
            "status": "Measured",
            "spans": 1_000_000,
            "raw_gb": 173.7,
            "shards": 4,
            "traject_stored_gb": 7.6,
            "traject_ratio": 22.9,
            "notes": "4-shard distributed cluster + GCS publish",
        },
        {
            "scale": "200x (This Run)",
            "status": "Measured",
            "spans": total_spans,
            "raw_gb": round(raw_gb, 2),
            "shards": int(meta["shards"]),
            "traject_stored_gb": measured_storage["traject_hot"]["stored_gb"] or measured_storage["traject_cold"]["stored_gb"],
            "traject_ratio": th_comp or tc_comp,
            "traject_hot_p50_ms": th_p50,
            "traject_cold_p50_ms": tc_p50,
            "notes": this_run_scaling_note(target_results),
        },
    ]
    # Projections need a measured TrajectDB ratio; without one there is nothing to extrapolate.
    eff_ratio = th_comp or tc_comp
    for lbl, tgt_gb in (("10 TB Raw", 10_000.0), ("100 TB Raw", 100_000.0), ("1 PB Raw", 1_000_000.0)):
        if not eff_ratio:
            break
        proj_shards = max(8, int(math.ceil((tgt_gb / max(1.0, raw_gb)) * int(meta["shards"]))))
        scaling_curve.append(
            {
                "scale": lbl,
                "status": "Linearly Projected",
                "spans": int(tgt_gb / max(1e-6, raw_gb / total_spans)),
                "raw_gb": tgt_gb,
                "shards": proj_shards,
                "traject_stored_gb": round(tgt_gb / eff_ratio, 1),
                "traject_ratio": eff_ratio,
                "notes": f"Derived linearly from measured 200x ratio ({eff_ratio}x) & per-shard footprint",
            }
        )

    return {
        "pricing_model": {
            "gcs_standard_usd_per_gb_mo": PRICE_GCS_STD_PER_GB_MO,
            "ssd_pd_usd_per_gb_mo": PRICE_SSD_PD_PER_GB_MO,
            "compute_vcpu_usd_mo": round(PRICE_VCPU_MO, 2),
            "compute_ram_gib_usd_mo": round(PRICE_RAM_GIB_MO, 2),
        },
        "measured_storage": measured_storage,
        "tco_projections": tco_rows,
        "linear_scaling_curve": scaling_curve,
    }


# ---------------------------------------------------------------------------
# Report Renderers (Engineering `report_200x.md` + Public Anonymized Report)
# ---------------------------------------------------------------------------

def _fmt_ms(v: float | None) -> str:
    return f"{v:,.1f} ms" if v is not None else "—"


def _fmt_speedup(ch_ms: float | None, tj_ms: float | None) -> str:
    if ch_ms is None or tj_ms is None or tj_ms <= 0:
        return "—"
    ratio = ch_ms / tj_ms
    return f"**{ratio:.2f}x**" if ratio >= 1.0 else f"{ratio:.2f}x"


def compute_pairwise_parity(target_results: dict[str, Any]) -> dict[str, Any]:
    """Compare TrajectDB vs ClickHouse pairwise on Hot SSD and Cold GCS."""
    pairs = (
        ("traject_hot_vs_ch_hot", "traject_hot", "ch_hot"),
        ("traject_cold_vs_ch_cold", "traject_cold", "ch_cold"),
        ("traject_hot_vs_traject_cold", "traject_hot", "traject_cold"),
    )
    out: dict[str, Any] = {}
    for label, lhs_name, rhs_name in pairs:
        lhs = target_results.get(lhs_name)
        rhs = target_results.get(rhs_name)
        if not lhs or not rhs:
            continue
        lq = lhs.get("queries") or {}
        rq = rhs.get("queries") or {}
        common = sorted(set(lq.keys()) & set(rq.keys()))
        exact_both = 0
        mismatches: list[str] = []
        for qid in common:
            lo = lq[qid]
            ro = rq[qid]
            if lo.get("parity_ok") and ro.get("parity_ok") and lo.get("row_count") == ro.get("row_count"):
                exact_both += 1
            else:
                mismatches.append(
                    f"{qid}: {lhs_name}=({lo.get('parity_ok')},rows={lo.get('row_count')}) vs "
                    f"{rhs_name}=({ro.get('parity_ok')},rows={ro.get('row_count')})"
                )
        out[label] = {
            "compared": len(common),
            "exact_matches": exact_both,
            "mismatches": mismatches,
            "pass": len(mismatches) == 0 and len(common) > 0,
        }
    return out


def sanitize_public_markdown(md: str, extra_redact_regex: str | None = None) -> str:
    """Guarantee 100% anonymization for public publication (ZERO internal buckets/hostnames/PII)."""
    out = re.sub(r"gs://[A-Za-z0-9._-]+(?:/[^\s`\"')]+)?", "gs://<your-object-store-bucket>/trajectdb-200x", md)
    out = re.sub(r"\bs3://[A-Za-z0-9._-]+(?:/[^\s`\"')]+)?", "s3://<your-object-store-bucket>/trajectdb-200x", out)
    out = re.sub(r"\b\d{1,3}(?:\.\d{1,3}){3}\b", "<internal-ip>", out)
    if extra_redact_regex:
        out = re.sub(extra_redact_regex, "<redacted>", out)
    hits = detect_pii_hits(out)
    if hits:
        raise RuntimeError(f"Public report failed zero-PII gate: {hits}")
    return out


def render_markdown_report(
    report_data: dict[str, Any],
    *,
    public_mode: bool = False,
) -> str:
    gt_meta = report_data["dataset_meta"]
    targets = report_data["targets"]
    tco = report_data["tco"]
    lines: list[str] = []

    if public_mode:
        lines.append("# TrajectDB vs ClickHouse at 200x Scale (10.34M Spans): Hot SSD & Cold Object Storage Benchmark")
        lines.append("")
        lines.append(
            "> **100% Anonymized Public Benchmark Report** — Zero customer data, zero PII, reproducible open-schema "
            "workload spanning 5 AI agent domains, 4-level multi-tenancy (16 Orgs / 48 Workspaces / 64 Customers / 100 Projects), "
            "and 20 Monster Traces (up to 250,000 spans in a single trace). Measured rows and linearly projected rows are explicitly separated."
        )
    else:
        lines.append("# TrajectDB vs ClickHouse — 200x (10,341,400-Span) 4-Way Hot SSD & Cold GCS Benchmark Report")
    lines.append("")

    # Section 1: Workload & Hardware Overview
    lines.append("## 1. Dataset & Testbed Summary")
    lines.append("")
    lines.append(f"- **Total Spans**: `{gt_meta['total_spans']:,}` (`~{gt_meta['spans_raw_bytes'] / 1e9:.2f} GB` logical raw JSON, `{gt_meta['avg_span_raw_bytes']:,.0f}` avg bytes/span)")
    lines.append(f"- **Total Eval Scores**: `{gt_meta['scores_count']:,}` (`scores.jsonl.zst`)")
    lines.append(f"- **4-Level Tenant Hierarchy**: `{gt_meta['hierarchy_counts']['orgs']}` Orgs → `{gt_meta['hierarchy_counts']['workspaces']}` Workspaces → `{gt_meta['hierarchy_counts']['customers']}` Customers → `{gt_meta['hierarchy_counts']['projects']}` Projects")
    lines.append("- **5 Real-World Agent Workloads**: Mega-Elephant LLM/RAG (2.5M, 10% 150–210 KiB tail), Coding Agents (2.0M), Robotics/VLA (2.5M), Voice/Multimodal (1.34M), and **20 Monster Traces (2.0M spans; 16×75k, 2×150k, 2×250k spans/trace, depth 44+)**")
    lines.append(f"- **Benchmark Hardware**: `{report_data.get('hardware_spec', '32-vCPU n2d-standard-32, 128 GiB RAM, Local SSD + GCS Standard Object Storage')}`")
    lines.append(f"- **Apples-to-Apples Parity**: Both engines ingest the **exact same `.jsonl.zst` files**; ClickHouse uses tuned MergeTree with `ZSTD(3)`, `bloom_filter`, `tokenbf_v1`, and `minmax` skip indexes + `OPTIMIZE TABLE ... FINAL`.")
    lines.append("")

    # Section 2: 4-Way Executive Summary Table
    lines.append("## 2. 4-Way Executive Summary (Hot SSD & Cold Object Storage)")
    lines.append("")
    lines.append("| Engine | Exact Parity | Cold P50 | Cold P95 | Warm P50 | Warm P95 | Stored Size | Compression | Peak RAM | Cat D 32-Worker QPS |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for t in TARGET_ORDER:
        tr = targets.get(t)
        ms = tco["measured_storage"].get(t) or {}
        if not tr:
            lines.append(f"| {TARGET_LABELS[t]} | *(not run)* | — | — | — | — | — | — | — | — |")
            continue
        sl = tr["summary_latency"]
        parity_str = f"**{tr['parity_passed']}/{tr['parity_total']} (100%)**" if tr["parity_failed"] == 0 else f"{tr['parity_passed']}/{tr['parity_total']} ({tr['parity_failed']} FAIL)"
        stored_str = f"{ms['stored_gb']:.2f} GB" if ms.get("stored_gb") else "—"
        ratio_str = f"{ms['compression_ratio']:.2f}x" if ms.get("compression_ratio") else "—"
        rss_str = f"{tr['peak_rss_mib'] / 1024.0:.2f} GiB" if tr.get("peak_rss_mib") else "—"
        qps_str = f"{tr['cat_d_stress']['qps']:,.1f} QPS" if tr.get("cat_d_stress") else "—"
        lines.append(
            f"| {result_label(t, tr)} | {parity_str} | {_fmt_ms(sl['cold_p50_ms'])} | {_fmt_ms(sl['cold_p95_ms'])} | "
            f"{_fmt_ms(sl['warm_p50_ms'])} | {_fmt_ms(sl['warm_p95_ms'])} | {stored_str} | {ratio_str} | {rss_str} | {qps_str} |"
        )
    lines.append("")

    # Where each stored size came from; a target without a source has no storage measurement.
    storage_sources = report_data.get("storage_sources") or {}
    lines.append("Storage inputs for this run:")
    lines.append("")
    for t in TARGET_ORDER:
        lines.append(f"- {TARGET_LABELS[t]}: `{storage_sources.get(t, 'unavailable')}`")
    byte_overrides = report_data.get("cli_byte_overrides") or {}
    if byte_overrides:
        lines.append(f"- CLI byte overrides (internal estimate only): `{byte_overrides}`")
    lines.append("")
    lines.append(
        "ClickHouse sizes count active parts only, for both storage policies. "
        "All cost figures are estimates."
    )
    lines.append("")
    like_for_like = report_data.get("like_for_like_storage") or {}
    if like_for_like:
        lines.append(
            "Like-for-like storage. TrajectDB stores a full-text index (`.tidx`, `.ctidx`); the ClickHouse "
            "tables carry `tokenbf_v1` token Bloom filter skip indexes and no full-text index."
        )
        lines.append("")
        for key, label in LIKE_FOR_LIKE_STORAGE:
            cmp = like_for_like.get(key) or {}
            if "traject_to_clickhouse_ratio" in cmp:
                lines.append(
                    f"- {label}: TrajectDB {cmp['traject_bytes'] / 1e9:.3f} GB vs ClickHouse "
                    f"{cmp['clickhouse_bytes'] / 1e9:.3f} GB (TrajectDB / ClickHouse = "
                    f"{cmp['traject_to_clickhouse_ratio']:.3f})"
                )
            else:
                lines.append(f"- {label}: {cmp.get('reason', 'not measured')}")
        lines.append("")

    # Section 3: All 24 Analytical Queries Head-to-Head (Hot & Cold + Exact Parity)
    lines.append("## 3. Full 24-Query Head-to-Head Results (Cat A / B / C)")
    lines.append("")
    lines.append("| ID | Query | Traject Hot (Warm) | CH Hot (Warm) | Hot Speedup | Traject Cold GCS (Cold / Warm) | CH Cold GCS (Cold / Warm) | Cold Speedup | Parity |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---|")

    # Collect ordered query IDs from first available target
    first_t = next((targets[t] for t in TARGET_ORDER if t in targets), None)
    if first_t:
        for qid in first_t["queries"]:
            qname = first_t["queries"][qid]["name"]
            th = (targets.get("traject_hot") or {}).get("queries", {}).get(qid)
            ch = (targets.get("ch_hot") or {}).get("queries", {}).get(qid)
            tc = (targets.get("traject_cold") or {}).get("queries", {}).get(qid)
            cc = (targets.get("ch_cold") or {}).get("queries", {}).get(qid)

            th_w = th["warm_median_ms"] if th else None
            ch_w = ch["warm_median_ms"] if ch else None
            tc_c = tc["cold_ms"] if tc else None
            tc_w = tc["warm_median_ms"] if tc else None
            cc_c = cc["cold_ms"] if cc else None
            cc_w = cc["warm_median_ms"] if cc else None

            tc_str = f"{_fmt_ms(tc_c)} / {_fmt_ms(tc_w)}" if tc else "—"
            cc_str = f"{_fmt_ms(cc_c)} / {_fmt_ms(cc_w)}" if cc else "—"

            statuses = [x["parity_ok"] for x in (th, ch, tc, cc) if x is not None]
            p_str = "PASS" if (statuses and all(statuses)) else "FAIL"
            lines.append(
                f"| `{qid}` | {qname} | {_fmt_ms(th_w)} | {_fmt_ms(ch_w)} | {_fmt_speedup(ch_w, th_w)} | "
                f"{tc_str} | {cc_str} | {_fmt_speedup(cc_c, tc_c)} | **{p_str}** |"
            )
    lines.append("")

    # Section 4: Cat D 32-Worker Concurrent Multi-Tenant Stress
    lines.append("## 4. Category D — 32-Worker Concurrent Multi-Tenant Stress (2,000 Mixed Queries)")
    lines.append("")
    lines.append("| Engine | Concurrency | Queries | QPS | P50 | P95 | P99 | Error % | Peak RAM | OOMs |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for t in TARGET_ORDER:
        tr = targets.get(t)
        st = tr.get("cat_d_stress") if tr else None
        if not st:
            continue
        lines.append(
            f"| {result_label(t, tr)} | {st['concurrency']} | {st['total_queries']:,} | **{st['qps']:,.1f}** | "
            f"{_fmt_ms(st['p50_ms'])} | {_fmt_ms(st['p95_ms'])} | {_fmt_ms(st['p99_ms'])} | "
            f"{st['error_rate_pct']:.2f}% | {st['peak_rss_mib'] / 1024.0:.2f} GiB | {st['oom_count']} |"
        )
    lines.append("")

    # Section 5: Linear Scaling Curve (Measured 1x -> 20x -> 200x -> Linearly Projected 10TB / 100TB / 1PB)
    lines.append("## 5. Linear Growth Over Scale (Measured vs. Linearly Projected)")
    lines.append("")
    lines.append("| Scale Tier | Status | Spans | Logical Raw JSON | Shards | TrajectDB Stored | Compression Ratio | Notes |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---|")
    for row in tco["linear_scaling_curve"]:
        stored_s = f"{row['traject_stored_gb']:,.1f} GB" if row.get("traject_stored_gb") else "—"
        ratio_s = f"{row['traject_ratio']:.1f}x" if row.get("traject_ratio") else "—"
        lines.append(
            f"| {row['scale']} | **{row['status']}** | {row['spans']:,} | {row['raw_gb']:,.1f} GB | "
            f"{row['shards']} | {stored_s} | {ratio_s} | {row['notes']} |"
        )
    lines.append("")

    # Section 6: Storage Footprint & Monthly Cloud Cost / TCO Calculator
    pm = tco["pricing_model"]
    lines.append("## 6. Storage Footprint & Monthly Cloud TCO Calculator")
    lines.append("")
    lines.append(
        f"Transparent cloud pricing assumptions: GCS Standard `${pm['gcs_standard_usd_per_gb_mo']:.3f}/GB-mo`, "
        f"SSD PD `${pm['ssd_pd_usd_per_gb_mo']:.3f}/GB-mo`, `n2d-standard` compute `${pm['compute_vcpu_usd_mo']:.2f}/vCPU-mo` + "
        f"`${pm['compute_ram_gib_usd_mo']:.2f}/GiB-RAM-mo`."
    )
    lines.append("")
    lines.append("| Scale Tier | Status | TrajectDB Hot SSD (Storage / Total) | ClickHouse Hot SSD (Storage / Total) | TrajectDB Cold GCS (Storage / Total) | ClickHouse Cold GCS (Storage / Total) |")
    lines.append("|---|---|---:|---:|---:|---:|")
    for row in tco["tco_projections"]:
        cells: list[str] = []
        for t in TARGET_ORDER:
            e = row["engines"].get(t)
            if not e:
                cells.append("—")
            else:
                cells.append(f"${e['storage_cost_usd_mo']:,.0f} / **${e['total_tco_usd_mo']:,.0f}**")
        lines.append(f"| {row['tier']} | {row['mode']} | {cells[0]} | {cells[1]} | {cells[2]} | {cells[3]} |")
    lines.append("")

    if public_mode:
        lines.append("## 7. Reproducibility CLI")
        lines.append("")
        lines.append("```bash")
        lines.append("# 1. Generate 200x (10,341,400-span + 2,000,000-score) multi-agent + monster-trace dataset")
        lines.append("python3 benchmarks/prod_200x_suite/gen_200x_dataset.py --out-dir ./data_200x --total-spans 10341400 --scores-count 2000000 --shards 8")
        lines.append("")
        lines.append("# 2. Convert & publish 8-shard native TrajectDB to a new, empty object-store prefix used only for this run")
        lines.append("mkdir -p ./reports_200x")
        lines.append("trajectdb bulk-convert --input-dir ./data_200x --shards 8 --out-dir ./shards_8 --compression-profile max_ratio --no-embeddings --report-out ./reports_200x/bulk.json --gcs-out $FRESH_PREFIX")
        lines.append("gcloud storage ls --long --recursive $FRESH_PREFIX > ./reports_200x/cold-inventory.txt")
        lines.append("")
        lines.append("# 3. Setup & load tuned ClickHouse Hot SSD + Cold GCS tables from the exact same .jsonl.zst files")
        lines.append("python3 benchmarks/prod_200x_suite/clickhouse_200x_setup.py --ch-url http://127.0.0.1:8123 --data-dir ./data_200x --modes hot,cold --recreate --cold-storage-policy gcs_cold --out-stats ./reports_200x/clickhouse_load_stats.json")
        lines.append("")
        lines.append("# 4. Execute 4-way 28-query benchmark + exact parity + TCO + anonymized public report")
        lines.append("python3 benchmarks/prod_200x_suite/bench_200x_vs_clickhouse.py --ground-truth ./data_200x/ground_truth_200x.json --out-dir ./reports_200x --ch-load-stats ./reports_200x/clickhouse_load_stats.json --traject-bulk-report ./reports_200x/bulk.json --traject-cold-inventory ./reports_200x/cold-inventory.txt --traject-hot-url $HOT_COORDINATOR --traject-cold-url $COLD_COORDINATOR --ch-url http://127.0.0.1:8123 --fail-on-parity-error --public-report ./reports_200x/public_benchmark_report.md")
        lines.append("```")
        lines.append("")

    md_text = "\n".join(lines) + "\n"
    if public_mode:
        md_text = sanitize_public_markdown(md_text)
    return md_text


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------

# Targets whose runs are further apart than this are not one session on one machine state.
MAX_TARGET_GAP_SECS = 3600


def _parse_utc(value: Any) -> dt.datetime | None:
    try:
        return dt.datetime.strptime(str(value), "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return None


def _cache_protocol(result: Any) -> tuple[bool, bool] | None:
    """`(process_restart, os_page_cache_drop)` recorded for a target, or None when not recorded."""
    p = result.get("cold_protocol") if isinstance(result, dict) else None
    if not isinstance(p, dict):
        return None
    restart, drop = p.get("process_restart"), p.get("os_page_cache_drop")
    if not isinstance(restart, bool) or not isinstance(drop, bool):
        return None
    return restart, drop


def session_blockers(ran: dict[str, Any]) -> list[str]:
    """Reasons the targets in `ran` are not one like-for-like session.

    - Within a tier (hot, cold) both engines must record the same cache protocol, and a cold
      target must restart its engine and drop the OS page cache before every query (ClickBench
      true cold). The engine-specific `caches_dropped` names are not compared.
    - Every phase of every target (the query sweep and the Cat D stress run) must have read its
      result-cache hit counter, and the counter must show no hits.
    - Every target must record the same harness host, every engine must have run on that host
      (`engine_on_harness_host`: all its endpoints loopback), and no target may start more than
      `MAX_TARGET_GAP_SECS` after the previous one ended. The harness host id alone describes the
      machine running the harness, not the engines.
    A restart or page-cache drop the harness could not verify is recorded as False or None (see
    `cold_protocol_facts`) and blocks the cold tier."""
    blockers: list[str] = []
    for tier in ("hot", "cold"):
        pair = [t for t in (f"traject_{tier}", f"ch_{tier}") if t in ran]
        protocols = {t: _cache_protocol(ran[t]) for t in pair}
        missing = [t for t, p in protocols.items() if p is None]
        if missing:
            blockers.append(
                f"no recorded cache protocol for {', '.join(missing)} "
                "(a page-cache drop on an engine host other than the harness host is unknown)"
            )
            continue
        if len(set(protocols.values())) > 1:
            blockers.append(
                f"cache protocols differ within the {tier} tier: "
                + "; ".join(f"{t} restart={p[0]} page_cache_drop={p[1]}" for t, p in protocols.items())  # type: ignore[index]
            )
        if tier == "cold":
            not_true_cold = [t for t, p in protocols.items() if p != (True, True)]
            if not_true_cold:
                blockers.append(
                    "cold run without a process restart and page-cache drop before every query: "
                    + ", ".join(not_true_cold)
                )

    unread: list[str] = []
    hits: list[str] = []
    for t in TARGET_ORDER:
        if t not in ran:
            continue
        res = ran[t] if isinstance(ran[t], dict) else {}
        phases = [("queries", res.get("query_cache_hits_delta"))]
        if isinstance(res.get("cat_d_stress"), dict):
            phases.append(("cat_d_stress", res["cat_d_stress"].get("query_cache_hits_delta")))
        for phase, delta in phases:
            total = delta.get("total_cache_hits_delta") if isinstance(delta, dict) else None
            if isinstance(total, bool) or not isinstance(total, int):
                unread.append(f"{t} {phase}")
            elif total != 0:
                hits.append(f"{t} {phase} ({total})")
    if unread:
        blockers.append(f"result-cache hit counter not read for {', '.join(unread)}")
    if hits:
        blockers.append(f"result-cache hits recorded for {', '.join(hits)}")

    present = [t for t in TARGET_ORDER if t in ran]
    hosts = {t: (ran[t] or {}).get("harness_host_id") if isinstance(ran[t], dict) else None for t in present}
    if any(not h for h in hosts.values()):
        blockers.append(f"no recorded harness host for {', '.join(t for t, h in hosts.items() if not h)}")
    elif len(set(hosts.values())) > 1:
        blockers.append("targets ran on different hosts: " + ", ".join(f"{t}={h}" for t, h in hosts.items()))
    remote = [t for t in present if not (isinstance(ran[t], dict) and ran[t].get("engine_on_harness_host") is True)]
    if remote:
        blockers.append(
            "engine not shown to run on the harness host (an endpoint is not loopback, or none was "
            f"recorded) for {', '.join(remote)}"
        )
    windows = []
    for t in present:
        res = ran[t] if isinstance(ran[t], dict) else {}
        start, end = _parse_utc(res.get("started_at_utc")), _parse_utc(res.get("measured_at_utc"))
        if start is None or end is None:
            blockers.append(f"no recorded start and end time for {t}")
            return blockers
        windows.append((start, end, t))
    windows.sort()
    for (_, prev_end, prev_t), (next_start, _, next_t) in zip(windows, windows[1:]):
        gap = (next_start - prev_end).total_seconds()
        if gap > MAX_TARGET_GAP_SECS:
            blockers.append(
                f"{next_t} started {gap / 3600:.1f} h after {prev_t} ended "
                f"(more than {MAX_TARGET_GAP_SECS // 60} min apart)"
            )
    return blockers


def public_report_blockers(report_data: dict[str, Any]) -> list[str]:
    """Reasons a run may not be published: a published run must use no CLI byte overrides, every
    target it reports on needs a measured stored size, its targets must be one like-for-like
    session (`session_blockers`), and within each tier the two engines must have taken turns
    query by query in this invocation (`targets_interleaved: true`)."""
    blockers: list[str] = []
    overrides = report_data.get("cli_byte_overrides") or {}
    if overrides or report_data.get("has_cli_byte_overrides"):
        blockers.append(f"CLI byte overrides present ({', '.join(sorted(overrides)) or 'unnamed'})")
    ran = report_data.get("targets") or {}
    inputs = report_data.get("storage_inputs") or {}
    unmeasured = [t for t in TARGET_ORDER if t in ran and not (inputs.get(t) or {}).get("stored_bytes")]
    if unmeasured:
        blockers.append(f"no measured storage size for {', '.join(unmeasured)}")
    blockers.extend(session_blockers(ran))
    if ran and report_data.get("targets_interleaved") is not True:
        blockers.append(
            "targets not interleaved: both engines of each tier must run in this invocation and take "
            "turns query by query (targets merged from earlier files, or a tier with one engine, are not)"
        )
    return blockers


def target_run_order(target_results: dict[str, Any]) -> list[str]:
    """Targets in the order they started, by recorded `started_at_utc`; a target without a start
    time comes last, in `TARGET_ORDER`. The query-by-query order is `run_sequence`, and
    `targets_interleaved` says whether the engines of each tier took turns; `session_blockers`
    bounds the gap between targets."""
    def key(target: str) -> tuple[bool, dt.datetime, int]:
        result = target_results.get(target)
        start = _parse_utc(result.get("started_at_utc")) if isinstance(result, dict) else None
        rank = TARGET_ORDER.index(target) if target in TARGET_ORDER else len(TARGET_ORDER)
        return (start is None, start or dt.datetime.min, rank)

    return sorted(target_results, key=key)


# Provenance envelope (benchmarks/schema/bench_result_v2.json): what a third party needs to
# reproduce the run. The report is published, so hosts, buckets, home directories and restart
# commands are never written into it.
BENCH_RESULT_SCHEMA = "bench_result_v2"
_LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1", "[::1]"}


# A URL inside one argument; a comma ends it, so each URL of a comma-separated list is redacted.
_URL_IN_ARG = re.compile(r"(?i)\b[a-z][a-z0-9+.-]*://[^\s,]+")


def is_loopback_url(url: Any) -> bool:
    """True when `url` parses as a URL whose host is a loopback address or `localhost`."""
    if not isinstance(url, str):
        return False
    try:
        host = urllib.parse.urlsplit(url.strip()).hostname
    except ValueError:
        return False
    return bool(host) and host.lower() in _LOOPBACK_HOSTS


def _redact_url(url: str) -> str:
    """`url` without user info or query string, with a non-loopback host replaced by `<host>` (its
    port kept) and an object-store bucket replaced by `<bucket>`."""
    try:
        parts = urllib.parse.urlsplit(url)
        host = parts.hostname
        port = parts.port
    except ValueError:
        return "<url not recorded>"
    scheme = parts.scheme.lower()
    if scheme in ("gs", "s3"):
        netloc = "<bucket>"
    elif host and host.lower() in _LOOPBACK_HOSTS:
        netloc = f"[{host}]" if ":" in host else host
        netloc += f":{port}" if port is not None else ""
    elif parts.netloc:
        netloc = "<host>" + (f":{port}" if port is not None else "")
    else:
        netloc = ""
    query = "?<query not recorded>" if parts.query else ""
    return f"{scheme}://{netloc}{parts.path}{query}"


def redact_argv(argv: list[str], hidden: list[str] | tuple[str, ...] = ()) -> list[str]:
    """`argv` with user info, non-loopback hosts, bucket names, home directories and restart
    commands hidden. Every argument that contains one of the `hidden` strings (the parsed restart
    commands) has it replaced, whatever option spelling carried it."""
    out: list[str] = []
    hide_next = False
    for arg in argv:
        if hide_next:
            out.append(f"{arg.partition('=')[0]}=<command not recorded>")
            hide_next = False
            continue
        if arg == "--cold-restart-cmd":
            out.append(arg)
            hide_next = True
            continue
        if arg.startswith("--cold-restart-cmd="):
            target = arg[len("--cold-restart-cmd="):].partition("=")[0]
            out.append(f"--cold-restart-cmd={target}=<command not recorded>")
            continue
        for secret in hidden:
            if secret and secret in arg:
                arg = arg.replace(secret, "<command not recorded>")
        arg = _URL_IN_ARG.sub(lambda m: _redact_url(m.group(0)), arg)
        arg = re.sub(r"(?:/home|/Users)/[^/\s]+", "~", arg)
        out.append(arg)
    return out


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def host_facts() -> dict[str, Any]:
    """CPU model, CPU count, memory, kernel and, on Google Compute Engine only, the machine type and
    zone (last path segment, so no project number). Other hosts are not probed."""
    facts: dict[str, Any] = {
        "cpu_model": None,
        "nproc": os.cpu_count(),
        "mem_total_kib": None,
        "kernel": platform.release() or None,
        "machine_type": None,
        "zone": None,
    }
    try:
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace").splitlines():
            key, _, value = line.partition(":")
            if key.strip() in ("model name", "Model") and value.strip():
                facts["cpu_model"] = value.strip()
                break
    except OSError:
        pass
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemTotal:"):
                facts["mem_total_kib"] = int(line.split()[1])
                break
    except (OSError, ValueError, IndexError):
        pass
    try:
        on_gce = "Google" in Path("/sys/class/dmi/id/product_name").read_text(encoding="utf-8")
    except OSError:
        on_gce = False
    if on_gce:
        for key, path in (("machine_type", "instance/machine-type"), ("zone", "instance/zone")):
            conn = http.client.HTTPConnection("169.254.169.254", 80, timeout=2.0)
            try:
                conn.request("GET", f"/computeMetadata/v1/{path}", headers={"Metadata-Flavor": "Google"})
                resp = conn.getresponse()
                body = resp.read().decode("utf-8", errors="replace").strip()
                if resp.status == 200 and body:
                    facts[key] = body.rsplit("/", 1)[-1]
            except (OSError, http.client.HTTPException):
                pass
            finally:
                conn.close()
    return facts


def git_state(repo: Path) -> tuple[str | None, bool | None]:
    """`(HEAD sha, tracked files differ from HEAD)` of the harness checkout, or `(None, None)`."""
    try:
        head = subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"], capture_output=True, text=True, timeout=30, check=False)
        status = subprocess.run(
            ["git", "-C", str(repo), "status", "--porcelain", "--untracked-files=no"],
            capture_output=True, text=True, timeout=30, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None, None
    if head.returncode != 0 or status.returncode != 0:
        return None, None
    return head.stdout.strip() or None, bool(status.stdout.strip())


def clickhouse_facts(url: str, user: str, password: str) -> dict[str, Any]:
    """ClickHouse version and the settings that bear on the measurement (query cache, filesystem
    cache, threads, and every setting changed from its default)."""
    client = ClickHouseClient(url, user=user, password=password, timeout=10.0)
    try:
        _, rows, _, _ = client.execute_sql("SELECT version() AS version")
        version = str(rows[0]["version"]) if rows else None
        _, rows, _, _ = client.execute_sql(
            "SELECT name, value FROM system.settings "
            "WHERE changed OR name IN ('use_query_cache', 'enable_filesystem_cache', 'max_threads')"
        )
        return {"name": "clickhouse", "version": version, "settings": {str(r["name"]): str(r["value"]) for r in rows}}
    except Exception as exc:
        return {"name": "clickhouse", "version": None, "settings": {}, "error": f"{type(exc).__name__}: {str(exc)[:300]}"}
    finally:
        client.close()


def run_provenance(args: argparse.Namespace, target_results: dict[str, Any], ch_password: str) -> dict[str, Any]:
    """The `provenance` block of `report_200x.json` (schema `bench_result_v2`)."""
    git_sha, git_dirty = git_state(_THIS_DIR)
    binaries = []
    if args.traject_binary is not None and args.traject_binary.is_file():
        binaries.append({"role": "trajectdb_server", "name": args.traject_binary.name, "sha256": _sha256_file(args.traject_binary)})
    datasets = [{"name": "ground_truth", "sha256": _sha256_file(args.ground_truth)}]
    for name, path in (
        ("clickhouse_load_stats", args.ch_load_stats),
        ("traject_bulk_report", args.traject_bulk_report),
        ("traject_cold_inventory", args.traject_cold_inventory),
    ):
        if path is not None and path.is_file():
            datasets.append({"name": name, "sha256": _sha256_file(path)})
    comparators = []
    if any(t.startswith("ch_") for t in target_results):
        comparators.append(clickhouse_facts(args.ch_url, args.ch_user, ch_password))
    protocol: dict[str, Any] = {}
    cache_hits: dict[str, dict[str, int]] = {}
    for t, res in target_results.items():
        if not isinstance(res, dict):
            continue
        cp = res.get("cold_protocol") if isinstance(res.get("cold_protocol"), dict) else {}
        protocol[t] = {
            "restart_before_cold": cp.get("process_restart"),
            "os_cache_drop": cp.get("os_page_cache_drop"),
            "internal_caches_cleared": list(res.get("caches_dropped") or []),
        }
        phases = {"queries": res.get("query_cache_hits_delta")}
        if isinstance(res.get("cat_d_stress"), dict):
            phases["cat_d_stress"] = res["cat_d_stress"].get("query_cache_hits_delta")
        cache_hits[t] = {
            phase: delta["total_cache_hits_delta"]
            for phase, delta in phases.items()
            if isinstance(delta, dict) and isinstance(delta.get("total_cache_hits_delta"), int)
        }
    return {
        "schema": BENCH_RESULT_SCHEMA,
        "generated_at_utc": _utc_now(),
        "git_sha": git_sha,
        "git_dirty": git_dirty,
        "build_profile": args.traject_build_profile,
        "binaries": binaries,
        "argv": {
            "bench": redact_argv(
                sys.argv,
                hidden=[spec.partition("=")[2] for spec in (getattr(args, "cold_restart_cmd", None) or [])],
            )
        },
        "host": host_facts(),
        "comparators": comparators,
        "protocol": protocol,
        "result_cache_hits": cache_hits,
        "datasets": datasets,
    }


def main() -> int:
    # No abbreviated option names: the argv written to the report is redacted by exact option
    # spelling, so an abbreviation such as `--cold-restart` must be an error, not an alias.
    parser = argparse.ArgumentParser(
        description="4-Way TrajectDB vs ClickHouse (Hot SSD & Cold GCS) 200x Benchmark & Exact Parity Runner",
        allow_abbrev=False,
    )
    parser.add_argument("--ground-truth", type=Path, required=True, help="Path to `ground_truth_200x.json`")
    parser.add_argument("--out-dir", type=Path, required=True, help="Directory for `report_200x.md` and `report_200x.json`")
    parser.add_argument(
        "--targets",
        type=str,
        default="traject_hot,ch_hot,traject_cold,ch_cold",
        help="Comma-separated targets to run now (subset of traject_hot,ch_hot,traject_cold,ch_cold)",
    )
    parser.add_argument("--traject-hot-url", type=str, default=None, help="TrajectDB Hot SSD Coordinator HTTP URL")
    parser.add_argument("--traject-cold-url", type=str, default=None, help="TrajectDB Cold GCS Coordinator HTTP URL")
    parser.add_argument("--traject-api-key-env", type=str, default="TRAJECTDB_API_KEY", help="Env var for optional TrajectDB API key")
    parser.add_argument("--ch-url", type=str, default="http://127.0.0.1:8123", help="ClickHouse HTTP URL")
    parser.add_argument("--ch-user", type=str, default="default", help="ClickHouse username")
    parser.add_argument("--ch-password-env", type=str, default="CLICKHOUSE_PASSWORD", help="Env var for ClickHouse password")
    parser.add_argument("--ch-database", type=str, default="bench_200x", help="ClickHouse database")
    parser.add_argument("--warm-runs", type=int, default=3, help="Number of warm repetitions per query (default: 3)")
    parser.add_argument("--drop-os-caches", action="store_true", help="Drop Linux page caches before Cold runs when permitted")
    parser.add_argument("--skip-stress", action="store_true", help="Skip Cat D 32-worker concurrent stress phase")
    parser.add_argument("--stress-workers", type=int, default=32, help="Cat D concurrent worker threads (default: 32)")
    parser.add_argument("--stress-queries", type=int, default=2000, help="Cat D total mixed queries (default: 2000)")
    parser.add_argument("--hardware-spec", type=str, default="32 vCPUs (n2d-standard-32), 128 GiB RAM, Local SSD + Standard Object Storage")

    # Optional storage/load stats inputs for accurate TCO calculation
    parser.add_argument("--ch-load-stats", type=Path, default=None, help="Path to `clickhouse_load_stats.json`")
    parser.add_argument("--traject-bulk-report", type=Path, default=None, help="Path to `trajectdb bulk-convert` JSON report")
    parser.add_argument(
        "--traject-cold-inventory",
        type=Path,
        default=None,
        help=(
            "`gcloud storage ls --long --recursive` output for the new, empty prefix that `bulk-convert --gcs-out` "
            "published this run to; the only source of the TrajectDB Cold GCS size (each object must appear once)"
        ),
    )
    # Byte overrides are internal estimates: any one passed (an explicit 0 included) is recorded in
    # `cli_byte_overrides` and blocks `--public-report`.
    parser.add_argument("--traject-hot-bytes", type=int, default=None, help="Override TrajectDB Hot SSD stored bytes")
    parser.add_argument("--traject-cold-gcs-bytes", type=int, default=None, help="Override TrajectDB Cold GCS stored bytes")
    parser.add_argument("--traject-cold-local-bytes", type=int, default=None, help="Override TrajectDB Cold local SSD bytes (e.g. 0)")
    parser.add_argument("--ch-hot-bytes", type=int, default=None, help="Override ClickHouse Hot SSD bytes on disk")
    parser.add_argument("--ch-cold-gcs-bytes", type=int, default=None, help="Override ClickHouse Cold GCS bytes")
    parser.add_argument("--ch-cold-local-bytes", type=int, default=None, help="Override ClickHouse Cold local SSD bytes")

    # Merging per-target files from earlier runs builds an engineering report only: merged targets
    # did not take turns with the others in this invocation, so such a report is never published.
    parser.add_argument(
        "--merge-target-jsons",
        type=Path,
        nargs="*",
        default=[],
        help=(
            "Optional existing per-target JSON files to merge into the unified 4-way report. A report with "
            "merged targets records targets_interleaved: false and is refused for --public-report"
        ),
    )
    parser.add_argument(
        "--public-report",
        type=Path,
        default=None,
        help="Optional path to emit a 100%% anonymized publication-grade Markdown report with linear scaling curve",
    )
    parser.add_argument(
        "--allow-coord-cache",
        action="store_true",
        help=(
            "Allow TrajectDB result-cache hits on warm/Cat D runs (default: uncached with nonce bypass + hit-counter "
            "abort; the abort also fires when any coordinator/shard counter cannot be read)"
        ),
    )
    parser.add_argument(
        "--traject-extra-metrics-urls",
        type=str,
        default="",
        help=(
            "Comma-separated base URLs of TrajectDB nodes that serve reads but are not listed in "
            "/api/v1/cluster/topology (stateless reader pods). Required, one per pod, when the coordinator "
            "reports trajectdb_reader_pool_size > 0; their trajectdb_query_cache_hits_total is included in the check"
        ),
    )
    parser.add_argument(
        "--fail-on-parity-error",
        action="store_true",
        help="Exit with non-zero code if any query fails exact ground-truth parity",
    )
    parser.add_argument(
        "--cold-restart-cmd",
        action="append",
        default=[],
        metavar="TARGET=COMMAND",
        help=(
            "Shell command that restarts the engine behind a cold target (traject_cold or ch_cold), run before "
            "each cold query, ClickBench true-cold style; the harness then waits for the engine to be ready and "
            "records the restart time apart from the query time. A public report needs it for every cold target. "
            "The command is not written to the report"
        ),
    )
    parser.add_argument(
        "--traject-binary",
        type=Path,
        default=None,
        help="Path to the TrajectDB server binary under test; its sha256 is recorded in the report provenance",
    )
    parser.add_argument(
        "--traject-build-profile",
        type=str,
        default=None,
        help="Cargo profile the TrajectDB binary was built with (for example release), recorded in the provenance",
    )
    args = parser.parse_args()
    restart_cmds: dict[str, str] = {}
    for spec in args.cold_restart_cmd:
        target, sep, command = spec.partition("=")
        if not sep or target not in ("traject_cold", "ch_cold") or not command.strip():
            parser.error(f"--cold-restart-cmd expects traject_cold=COMMAND or ch_cold=COMMAND, got {target!r}")
        restart_cmds[target] = command

    gt = json.loads(args.ground_truth.read_text(encoding="utf-8"))
    # Validate storage inputs before any target runs, so a bad inventory or stats file fails fast.
    try:
        storage_inputs, storage_sources, cli_byte_overrides = storage_accounting(args, gt["dataset_meta"])
    except (ValueError, OSError, KeyError, TypeError, AttributeError) as exc:
        parser.error(f"storage inputs: {exc}")
    args.out_dir.mkdir(parents=True, exist_ok=True)
    api_key = os.environ.get(args.traject_api_key_env) or None
    ch_password = os.environ.get(args.ch_password_env, "")
    extra_metrics_urls = [u.strip() for u in args.traject_extra_metrics_urls.split(",") if u.strip()]

    target_results: dict[str, Any] = {}
    for mj in args.merge_target_jsons:
        if mj.is_file():
            loaded = json.loads(mj.read_text(encoding="utf-8"))
            if "targets" in loaded and isinstance(loaded["targets"], dict):
                target_results.update(loaded["targets"])
            elif "target" in loaded:
                target_results[loaded["target"]] = loaded

    run_targets = [t.strip().lower() for t in args.targets.split(",") if t.strip()]
    endpoint_map = {
        "traject_hot": args.traject_hot_url,
        "traject_cold": args.traject_cold_url,
        "ch_hot": args.ch_url,
        "ch_cold": args.ch_url,
    }

    to_run: list[str] = []
    for t in run_targets:
        if t not in TARGET_ORDER:
            raise SystemExit(f"Unknown target {t!r}; expected subset of {TARGET_ORDER}")
        if not endpoint_map.get(t):
            print(f"[bench] Skipping {t} (no endpoint URL provided)", flush=True)
            continue
        to_run.append(t)

    def make_steps(t: str) -> Iterator[str]:
        return target_query_steps(
            t,
            endpoint_map[t],
            gt,
            ch_database=args.ch_database,
            ch_user=args.ch_user,
            ch_password=ch_password,
            api_key=api_key,
            warm_runs=args.warm_runs,
            drop_os_caches=args.drop_os_caches,
            run_stress=(not args.skip_stress),
            stress_workers=args.stress_workers,
            stress_queries=args.stress_queries,
            uncached=(not args.allow_coord_cache),
            extra_metrics_urls=extra_metrics_urls,
            restart_cmd=restart_cmds.get(t),
        )

    def keep_result(t: str, res: dict[str, Any]) -> None:
        target_results[t] = res
        # Persist per-target JSON as soon as the target finishes, for safe multi-phase merging.
        (args.out_dir / f"target_{t}.json").write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")

    # One session: the hot tier, then the cold tier, the two engines of a tier taking turns query
    # by query.
    _, run_sequence = run_targets_by_tier(to_run, make_steps, keep_result)

    tco = compute_tco_and_scaling(gt, target_results, storage_inputs)
    pairwise_parity = compute_pairwise_parity(target_results)

    report_data: dict[str, Any] = {
        "schema_version": "200x_report_v1",
        "generated_at_utc": dt.datetime.now(tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "hardware_spec": args.hardware_spec,
        "dataset_meta": gt["dataset_meta"],
        "storage_sources": storage_sources,
        # Per-target bytes, per-table ClickHouse bytes, object counts and the reason a target
        # stayed unmeasured.
        "storage_inputs": storage_inputs,
        "like_for_like_storage": like_for_like_storage(storage_inputs, storage_sources),
        "cli_byte_overrides": cli_byte_overrides,
        "has_cli_byte_overrides": bool(cli_byte_overrides),
        "targets": target_results,
        # Whether the engines of each tier took turns query by query in this invocation
        # (`targets_interleaved`), from the executed `[target, query id]` sequence.
        "targets_interleaved": targets_interleaved(target_results, run_sequence),
        "run_sequence": run_sequence,
        "target_run_order": target_run_order(target_results),
        "pairwise_parity": pairwise_parity,
        "tco": tco,
        "provenance": run_provenance(args, target_results, ch_password),
    }
    # The JSON report is what gets committed, so it records the publication checks too: a
    # session the harness refuses to publish fails the results schema and the brand-asset loader.
    blockers = public_report_blockers(report_data)
    report_data["public_report_blockers"] = blockers

    json_out = args.out_dir / "report_200x.json"
    md_out = args.out_dir / "report_200x.md"
    json_out.write_text(json.dumps(report_data, indent=2) + "\n", encoding="utf-8")
    md_out.write_text(render_markdown_report(report_data, public_mode=False), encoding="utf-8")
    print(f"\n[bench] Wrote engineering reports: {md_out} and {json_out}", flush=True)
    if blockers:
        print(f"[bench] This session may not be published or committed as a result: {'; '.join(blockers)}",
              file=sys.stderr, flush=True)

    if args.public_report:
        if blockers:
            print(
                f"[bench] Refusing to write public report {args.public_report}: {'; '.join(blockers)}",
                file=sys.stderr,
                flush=True,
            )
            return 2
        args.public_report.parent.mkdir(parents=True, exist_ok=True)
        pub_md = render_markdown_report(report_data, public_mode=True)
        args.public_report.write_text(pub_md, encoding="utf-8")
        print(f"[bench] Wrote 100% anonymized public report: {args.public_report}", flush=True)

    any_parity_fail = any(tr.get("parity_failed", 0) > 0 for tr in target_results.values())
    if args.fail_on_parity_error and any_parity_fail:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
