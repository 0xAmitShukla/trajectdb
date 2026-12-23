"""Regression tests for the 200x harness cache-hit integrity check and target labels.

Run from the repository root (stdlib only, loopback HTTP stubs, no TrajectDB or ClickHouse):

    python3 -m unittest benchmarks/prod_200x_suite/test_bench_200x_cache_hits.py -v
"""
from __future__ import annotations

import http.server
import json
import sys
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bench_200x_vs_clickhouse as bench  # noqa: E402


class _Node:
    """One loopback HTTP server answering GET requests from a mutable `routes` table."""

    def __init__(self, routes: dict[str, tuple[int, str]] | None = None) -> None:
        self.routes: dict[str, tuple[int, str]] = dict(routes or {})
        node = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802 (stdlib hook name)
                status, body = node.routes.get(self.path, (404, "not found"))
                data = body.encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args: object) -> None:
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def _coord_metrics(hits: int, reader_pool: int = 0) -> str:
    return (
        "# TYPE trajectdb_coordinator_query_cache_hits_total counter\n"
        f"trajectdb_coordinator_query_cache_hits_total {hits}\n"
        "# TYPE trajectdb_reader_pool_size gauge\n"
        f"trajectdb_reader_pool_size {reader_pool}\n"
    )


def _shard_metrics(hits: int) -> str:
    return (
        "# TYPE trajectdb_query_cache_hits_total counter\n"
        f"trajectdb_query_cache_hits_total {hits}\n"
        "# TYPE trajectdb_queries_total counter\n"
        "trajectdb_queries_total 99\n"
    )


def _topology(shard_endpoints: list[list[str]]) -> str:
    return json.dumps(
        {
            "shard_count": len(shard_endpoints),
            "vnodes_per_shard": 128,
            "total_ring_tokens": 128 * len(shard_endpoints),
            "shards": [{"shard_id": i, "endpoints": eps} for i, eps in enumerate(shard_endpoints)],
        }
    )


class CacheHitCollectorFailsClosed(unittest.TestCase):
    def setUp(self) -> None:
        self.nodes: list[_Node] = []
        # Shard 0 has a leader and a follower; shard 1 has a single replica.
        self.s0a = self._node({"/metrics": (200, _shard_metrics(5))})
        self.s0b = self._node({"/metrics": (200, _shard_metrics(7))})
        self.s1 = self._node({"/metrics": (200, _shard_metrics(11))})
        self.coord = self._node(
            {
                "/api/v1/cluster/topology": (200, _topology([[self.s0a.url, self.s0b.url], [self.s1.url]])),
                "/metrics": (200, _coord_metrics(3)),
            }
        )

    def tearDown(self) -> None:
        for n in self.nodes:
            n.close()

    def _node(self, routes: dict[str, tuple[int, str]]) -> _Node:
        n = _Node(routes)
        self.nodes.append(n)
        return n

    def test_reads_coordinator_and_every_shard_replica(self) -> None:
        got = bench.collect_traject_query_cache_hits(self.coord.url)
        self.assertEqual(got["coord_cache_hits"], 3)
        # Follower replicas are scraped too, not only endpoints[0].
        self.assertEqual(got["shard_cache_hits"], 5 + 7 + 11)
        self.assertEqual(got["total_cache_hits"], 3 + 5 + 7 + 11)
        self.assertEqual(got["shard_count"], 2)
        self.assertEqual(got["nodes_scraped"], 4)

    def test_shard_metrics_401_fails_closed(self) -> None:
        self.s0b.routes["/metrics"] = (401, "unauthorized")
        with self.assertRaises(bench.CacheHitCounterError):
            bench.collect_traject_query_cache_hits(self.coord.url)

    def test_coordinator_metrics_non_200_fails_closed(self) -> None:
        self.coord.routes["/metrics"] = (503, "draining")
        with self.assertRaises(bench.CacheHitCounterError):
            bench.collect_traject_query_cache_hits(self.coord.url)

    def test_missing_shard_counter_fails_closed(self) -> None:
        self.s1.routes["/metrics"] = (200, "trajectdb_queries_total 4\n")
        with self.assertRaises(bench.CacheHitCounterError):
            bench.collect_traject_query_cache_hits(self.coord.url)

    def test_missing_coordinator_counter_fails_closed(self) -> None:
        self.coord.routes["/metrics"] = (200, "trajectdb_reader_pool_size 0\n")
        with self.assertRaises(bench.CacheHitCounterError):
            bench.collect_traject_query_cache_hits(self.coord.url)

    def test_non_numeric_counter_fails_closed(self) -> None:
        self.s0a.routes["/metrics"] = (200, "trajectdb_query_cache_hits_total NaN\n")
        with self.assertRaises(bench.CacheHitCounterError):
            bench.collect_traject_query_cache_hits(self.coord.url)

    def test_topology_error_fails_closed(self) -> None:
        self.coord.routes["/api/v1/cluster/topology"] = (401, '{"error":"unauthorized"}')
        with self.assertRaises(bench.CacheHitCounterError):
            bench.collect_traject_query_cache_hits(self.coord.url)

    def test_topology_without_shards_fails_closed(self) -> None:
        self.coord.routes["/api/v1/cluster/topology"] = (200, json.dumps({"shard_count": 0, "shards": []}))
        with self.assertRaises(bench.CacheHitCounterError):
            bench.collect_traject_query_cache_hits(self.coord.url)

    def test_non_http_shard_endpoint_fails_closed(self) -> None:
        self.coord.routes["/api/v1/cluster/topology"] = (200, _topology([["shard://0"], [self.s1.url]]))
        with self.assertRaises(bench.CacheHitCounterError):
            bench.collect_traject_query_cache_hits(self.coord.url)

    def test_unreachable_shard_fails_closed(self) -> None:
        dead = _Node()
        dead_url = dead.url
        dead.close()
        self.coord.routes["/api/v1/cluster/topology"] = (200, _topology([[self.s0a.url], [dead_url]]))
        with self.assertRaises(bench.CacheHitCounterError):
            bench.collect_traject_query_cache_hits(self.coord.url)

    def test_unlisted_reader_pods_require_extra_urls(self) -> None:
        r0 = self._node({"/metrics": (200, _shard_metrics(13))})
        r1 = self._node({"/metrics": (200, _shard_metrics(17))})
        self.coord.routes["/metrics"] = (200, _coord_metrics(3, reader_pool=2))
        with self.assertRaises(bench.CacheHitCounterError):
            bench.collect_traject_query_cache_hits(self.coord.url)
        with self.assertRaises(bench.CacheHitCounterError):
            bench.collect_traject_query_cache_hits(self.coord.url, extra_metrics_urls=[r0.url])
        got = bench.collect_traject_query_cache_hits(self.coord.url, extra_metrics_urls=[r0.url, r1.url])
        self.assertEqual(got["shard_cache_hits"], 5 + 7 + 11 + 13 + 17)
        self.assertEqual(got["nodes_scraped"], 6)

    def test_cached_phase_records_error_instead_of_zero(self) -> None:
        self.s1.routes["/metrics"] = (401, "unauthorized")
        errors: list[str] = []
        got = bench.read_cache_hits_for_phase(self.coord.url, None, (), uncached=False, errors=errors)
        self.assertIsNone(got)
        self.assertEqual(len(errors), 1)
        with self.assertRaises(bench.CacheHitCounterError):
            bench.read_cache_hits_for_phase(self.coord.url, None, (), uncached=True, errors=[])


class CacheHitDeltaAbort(unittest.TestCase):
    @staticmethod
    def _read(coord: int, shard: int, digest: str = "d1") -> dict[str, object]:
        return {
            "coord_cache_hits": coord,
            "shard_cache_hits": shard,
            "total_cache_hits": coord + shard,
            "nodes_scraped": 3,
            "node_set_digest": digest,
        }

    def test_zero_delta_passes(self) -> None:
        d = bench.compute_cache_hits_delta(self._read(4, 9), self._read(4, 9), uncached=True, context="t")
        self.assertEqual(d["total_cache_hits_delta"], 0)
        self.assertEqual(d["nodes_scraped"], 3)

    def test_coordinator_hit_aborts(self) -> None:
        with self.assertRaises(RuntimeError):
            bench.compute_cache_hits_delta(self._read(4, 9), self._read(5, 9), uncached=True, context="t")

    def test_shard_hit_aborts(self) -> None:
        with self.assertRaises(RuntimeError):
            bench.compute_cache_hits_delta(self._read(4, 9), self._read(4, 10), uncached=True, context="t")

    def test_offsetting_reset_aborts(self) -> None:
        # +1 coordinator hit hidden by a shard counter reset still sums to 0; it must abort.
        with self.assertRaises(RuntimeError):
            bench.compute_cache_hits_delta(self._read(4, 9), self._read(5, 8), uncached=True, context="t")

    def test_node_set_change_aborts(self) -> None:
        with self.assertRaises(RuntimeError):
            bench.compute_cache_hits_delta(self._read(4, 9), self._read(4, 9, "d2"), uncached=True, context="t")

    def test_cached_phase_reports_without_abort(self) -> None:
        d = bench.compute_cache_hits_delta(self._read(4, 9), self._read(6, 12), uncached=False, context="t")
        self.assertEqual(d["coord_cache_hits_delta"], 2)
        self.assertEqual(d["shard_cache_hits_delta"], 3)


class PublicReportRefusesByteOverrides(unittest.TestCase):
    def test_overrides_block_publication(self) -> None:
        blocked = bench.public_report_blockers(
            {"cli_byte_overrides": {"ch_cold_gcs_bytes": 114_060_000_000}, "has_cli_byte_overrides": True}
        )
        self.assertEqual(len(blocked), 1)
        self.assertIn("ch_cold_gcs_bytes", blocked[0])

    def test_clean_run_may_publish(self) -> None:
        self.assertEqual(bench.public_report_blockers({"cli_byte_overrides": {}, "has_cli_byte_overrides": False}), [])


class TargetLabelsCarryMeasuredShardCount(unittest.TestCase):
    def test_no_hard_coded_shard_count(self) -> None:
        for label in bench.TARGET_LABELS.values():
            self.assertNotIn("Shard", label)

    def test_label_uses_live_shard_count(self) -> None:
        self.assertEqual(bench.target_label("traject_hot", 4), "TrajectDB Hot SSD (4-Shard)")
        self.assertEqual(bench.target_label("traject_cold", 4), "TrajectDB Cold GCS (Stateless, 4-Shard)")
        self.assertEqual(bench.target_label("traject_hot", None), "TrajectDB Hot SSD")
        self.assertEqual(bench.target_label("ch_hot", 4), "ClickHouse Hot SSD")

    def test_merged_result_label_ignores_recorded_string(self) -> None:
        old = {"target": "traject_hot", "label": "TrajectDB Hot SSD (8-Shard)"}
        self.assertEqual(bench.result_label("traject_hot", old), "TrajectDB Hot SSD")
        new = {"target": "traject_hot", "label": "x", "traject_shard_count": 4}
        self.assertEqual(bench.result_label("traject_hot", new), "TrajectDB Hot SSD (4-Shard)")

    def test_scaling_note_names_only_a_measured_shard_count(self) -> None:
        # TRA-2: the '200x (This Run)' note once took dataset_meta.shards, the generator's target.
        tail = "Multi-Agent + 20 Monster Traces (250k spans/trace) vs ClickHouse Hot & Cold"
        self.assertEqual(bench.this_run_scaling_note({"traject_hot": {"traject_shard_count": 4}}), f"4-shard {tail}")
        self.assertEqual(bench.this_run_scaling_note({"traject_hot": {"label": "TrajectDB Hot SSD (8-Shard)"}}), tail)
        self.assertEqual(bench.this_run_scaling_note({"traject_hot": None}), tail)
        self.assertEqual(bench.this_run_scaling_note({}), tail)

    def test_shard_count_from_topology(self) -> None:
        topo = json.loads(_topology([["http://a:1"], ["http://b:1"], ["http://c:1"], ["http://d:1"]]))
        self.assertEqual(bench.traject_shard_count_from_topology(topo), 4)
        topo["shard_count"] = 8
        self.assertIsNone(bench.traject_shard_count_from_topology(topo))
        self.assertIsNone(bench.traject_shard_count_from_topology({}))


class ClickHouseQueryCacheCounter(unittest.TestCase):
    class FakeClickHouse:
        def __init__(self, body: str = "", exc: Exception | None = None) -> None:
            self.body = body
            self.exc = exc
            self.calls: list[tuple[str, object]] = []

        def execute_raw(self, sql: str, extra_params: dict[str, str] | None = None) -> tuple[str, float]:
            self.calls.append((sql, extra_params))
            if self.exc is not None:
                raise self.exc
            return self.body, 1.0

    def test_reads_query_cache_hits_with_zero_values_shown(self) -> None:
        ch = self.FakeClickHouse('{"value":"7"}\n')
        self.assertEqual(bench.read_ch_query_cache_hits(ch), 7)
        sql, params = ch.calls[0]
        self.assertIn("system.events", sql)
        self.assertIn("QueryCacheHits", sql)
        self.assertEqual(params, {"system_events_show_zero_values": "1"})

    def test_absent_event_is_zero_but_failed_read_is_not(self) -> None:
        self.assertEqual(bench.read_ch_query_cache_hits(self.FakeClickHouse("")), 0)
        with self.assertRaises(bench.CacheHitCounterError):
            bench.read_ch_query_cache_hits(self.FakeClickHouse(exc=RuntimeError("ClickHouse HTTP 500: boom")))
        with self.assertRaises(bench.CacheHitCounterError):
            bench.read_ch_query_cache_hits(self.FakeClickHouse("not json\n"))

    def test_clickhouse_delta_is_none_when_unread_or_reset(self) -> None:
        self.assertEqual(bench.ch_cache_hits_delta(5, 5)["total_cache_hits_delta"], 0)
        self.assertEqual(bench.ch_cache_hits_delta(5, 9)["total_cache_hits_delta"], 4)
        self.assertIsNone(bench.ch_cache_hits_delta(None, 5))
        self.assertIsNone(bench.ch_cache_hits_delta(5, None))
        # A restart between the reads resets the counter; that hides hits, so it is no delta.
        self.assertIsNone(bench.ch_cache_hits_delta(9, 2))

    def test_per_query_windows_sum_and_fail_closed(self) -> None:
        total = bench.sum_cache_hit_deltas([{"total_cache_hits_delta": 0}, {"total_cache_hits_delta": 2}])
        self.assertEqual(total["total_cache_hits_delta"], 2)
        self.assertEqual(total["windows"], 2)
        self.assertIsNone(bench.sum_cache_hit_deltas([{"total_cache_hits_delta": 0}, None]))
        self.assertIsNone(bench.sum_cache_hit_deltas([]))


class TrajectStorageBreakdown(unittest.TestCase):
    @staticmethod
    def _bulk(text_index: int = 300, other: int = 7) -> dict:
        components = {
            "column_segments_bytes": 1000,
            "table_sstables_bytes": 200,
            "text_index_bytes": text_index,
            "vector_index_bytes": 0,
            "merkle_dag_bytes": 90,
            "eval_lsm_bytes": 40,
            "wal_bytes": 3,
            "other_bytes": other,
        }
        total = sum(components.values())
        breakdown = dict(components, total_bytes=total, excluding_text_index_bytes=total - text_index)
        return {"compressed_bytes": total, "storage_breakdown": breakdown}

    def test_breakdown_is_kept_when_it_sums_to_compressed_bytes(self) -> None:
        bulk = self._bulk()
        got = bench.traject_storage_breakdown(bulk)
        self.assertEqual(got["total_bytes"], 1640)
        self.assertEqual(got["excluding_text_index_bytes"], 1340)
        self.assertEqual(got["text_index_bytes"], 300)

    def test_report_without_breakdown_is_none(self) -> None:
        self.assertIsNone(bench.traject_storage_breakdown({"compressed_bytes": 10}))

    def test_breakdown_that_does_not_sum_is_refused(self) -> None:
        bulk = self._bulk()
        bulk["compressed_bytes"] += 1
        with self.assertRaises(ValueError):
            bench.traject_storage_breakdown(bulk)
        bulk = self._bulk()
        bulk["storage_breakdown"]["other_bytes"] += 5
        with self.assertRaises(ValueError):
            bench.traject_storage_breakdown(bulk)
        bulk = self._bulk()
        bulk["storage_breakdown"]["excluding_text_index_bytes"] = bulk["compressed_bytes"]
        with self.assertRaises(ValueError):
            bench.traject_storage_breakdown(bulk)


if __name__ == "__main__":
    unittest.main()
