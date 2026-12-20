"""Regression tests for the 200x harness storage inputs (TRA-24).

Tiny deterministic fixtures drive `bench_200x_vs_clickhouse.py` with no targets, so no TrajectDB,
ClickHouse or object store is needed (stdlib only). Run from the repository root:

    python3 -m unittest benchmarks/prod_200x_suite/test_storage_accounting.py -v
"""
from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bench_200x_vs_clickhouse as bench  # noqa: E402
import clickhouse_200x_setup as ch_setup  # noqa: E402

_HARNESS = Path(__file__).resolve().with_name("bench_200x_vs_clickhouse.py")
_OVERRIDE_FLAGS = (
    "--traject-hot-bytes",
    "--traject-cold-gcs-bytes",
    "--traject-cold-local-bytes",
    "--ch-hot-bytes",
    "--ch-cold-gcs-bytes",
    "--ch-cold-local-bytes",
)


class StorageAccounting(unittest.TestCase):
    def setUp(self) -> None:
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.truth = {
            "dataset_meta": {
                "total_spans": 10,
                "scores_count": 2,
                "shards": 1,
                "total_raw_bytes": 1_000_000_000,
                "spans_raw_bytes": 900_000_000,
                "avg_span_raw_bytes": 90_000_000,
                "hierarchy_counts": {"orgs": 1, "workspaces": 1, "customers": 1, "projects": 1},
            }
        }
        # Both diagnostic whole-prefix keys (old and new name) must be ignored by the report.
        self.stats = {
            "cold_gcs_measured_bytes": 999_999_999,
            "diagnostic_prefix_du_bytes": 999_999_999,
            "tables": {
                table: {"storage": {"bytes_on_disk": size, "total_rows": 10 if table.startswith("spans") else 2}}
                for table, size in (
                    ("spans_hot", 70_000_000),
                    ("scores_hot", 10_000_000),
                    ("spans_cold_gcs", 60_000_000),
                    ("scores_cold_gcs", 11_000_000),
                )
            },
        }
        # TrajectDB bulk-convert report; a test may add a `storage_breakdown`.
        self.bulk: dict = {"compressed_bytes": 50_000_000}

    def run_report(self, *extra: str, fail: bool = False) -> dict:
        for filename, obj in (("gt.json", self.truth), ("ch.json", self.stats), ("bulk.json", self.bulk)):
            (self.root / filename).write_text(json.dumps(obj), encoding="utf-8")
        proc = subprocess.run(
            [
                sys.executable,
                "-I",
                str(_HARNESS),
                "--targets",
                "",
                "--ground-truth",
                "gt.json",
                "--out-dir",
                ".",
                "--ch-load-stats",
                "ch.json",
                "--traject-bulk-report",
                "bulk.json",
                *extra,
            ],
            cwd=self.root,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        if fail:
            self.assertNotEqual(proc.returncode, 0, proc.stdout)
            self.assertFalse((self.root / "public.md").exists())
            return {"stderr": proc.stderr}
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads((self.root / "report_200x.json").read_text(encoding="utf-8"))

    def test_same_active_parts_metric_and_diagnostic_du_ignored(self) -> None:
        report = self.run_report()
        measured = report["tco"]["measured_storage"]
        self.assertEqual(measured["ch_hot"]["stored_gb"], 0.08)
        self.assertEqual(measured["ch_cold"]["stored_gb"], 0.071)
        self.assertEqual(report["cli_byte_overrides"], {})
        self.assertFalse(report["has_cli_byte_overrides"])
        for target in ("ch_hot", "ch_cold"):
            self.assertEqual(report["storage_sources"][target], bench.CH_ACTIVE_PARTS_SOURCE)
        self.assertEqual(
            report["storage_inputs"]["ch_cold"]["tables"],
            {"spans_cold_gcs": 60_000_000, "scores_cold_gcs": 11_000_000},
        )
        self.assertEqual(report["storage_inputs"]["traject_hot"]["stored_bytes"], 50_000_000)
        self.assertEqual(report["storage_sources"]["traject_hot"], bench.TRAJECT_BULK_REPORT_SOURCE)
        # The bulk report's local bytes are not an object-store size: no inventory, no cold size.
        self.assertNotIn("stored_bytes", report["storage_inputs"]["traject_cold"])
        self.assertNotIn("traject_cold", report["storage_sources"])
        self.assertIsNone(measured["traject_cold"]["compression_ratio"])

    def test_explicit_overrides_recorded_and_publication_refused(self) -> None:
        for flag in _OVERRIDE_FLAGS:
            key = flag[2:].replace("-", "_")
            report = self.run_report(flag, "123456789")
            self.assertEqual(report["cli_byte_overrides"], {key: 123456789})
            self.assertTrue(report["has_cli_byte_overrides"])
            refused = self.run_report(flag, "123456789", "--public-report", "public.md", fail=True)
            self.assertIn("override", refused["stderr"])
        # An explicit 0 is an override too.
        report = self.run_report("--ch-cold-local-bytes", "0")
        self.assertEqual(report["cli_byte_overrides"], {"ch_cold_local_bytes": 0})
        refused = self.run_report("--ch-cold-local-bytes", "0", "--public-report", "public.md", fail=True)
        self.assertIn("override", refused["stderr"])

    def test_cold_local_override_alone_is_not_a_stored_size(self) -> None:
        report = self.run_report("--traject-cold-local-bytes", "123456789")
        self.assertNotIn("stored_bytes", report["storage_inputs"]["traject_cold"])
        self.assertIsNone(report["tco"]["measured_storage"]["traject_cold"]["compression_ratio"])

    def test_negative_override_rejected_before_any_report(self) -> None:
        refused = self.run_report("--ch-hot-bytes", "-5", fail=True)
        self.assertIn("negative", refused["stderr"])
        self.assertFalse((self.root / "report_200x.json").exists())

    def test_missing_scores_or_row_mismatch_never_counted_as_full_load(self) -> None:
        del self.stats["tables"]["scores_hot"]
        self.stats["tables"]["scores_cold_gcs"]["storage"]["total_rows"] = 1
        report = self.run_report()
        for target, table in (("ch_hot", "scores_hot"), ("ch_cold", "scores_cold_gcs")):
            self.assertNotIn("stored_bytes", report["storage_inputs"][target])
            self.assertIn(table, report["storage_inputs"][target]["reason"])
            self.assertNotIn(target, report["storage_sources"])
            self.assertIsNone(report["tco"]["measured_storage"][target]["compression_ratio"])

    def test_cold_inventory_counts_each_object_once(self) -> None:
        inventory = self.root / "inventory.txt"
        row = "  42000000  2025-01-01T00:00:00Z  gs://fixture/shard_0/a\n"
        inventory.write_text(
            "gs://fixture/shard_0/:\n"
            + row
            + row.replace("42000000", "3000000").replace("/a", "/b")
            + "TOTAL: 2 objects, 45000000 bytes\n",
            encoding="utf-8",
        )
        report = self.run_report("--traject-cold-inventory", "inventory.txt")
        cold = report["storage_inputs"]["traject_cold"]
        self.assertEqual(cold["stored_bytes"], 45_000_000)
        self.assertEqual(cold["gcs_bytes"], 45_000_000)
        self.assertEqual(cold["local_ssd_bytes"], 0)
        self.assertEqual(cold["objects"], 2)
        self.assertEqual(report["storage_sources"]["traject_cold"], bench.TRAJECT_COLD_INVENTORY_SOURCE)

    def test_duplicate_inventory_object_fails_before_any_report(self) -> None:
        inventory = self.root / "inventory.txt"
        row = "  42000000  2025-01-01T00:00:00Z  gs://fixture/shard_0/a\n"
        inventory.write_text(row + row, encoding="utf-8")
        refused = self.run_report("--traject-cold-inventory", "inventory.txt", fail=True)
        self.assertIn("duplicate", refused["stderr"])
        self.assertFalse((self.root / "report_200x.json").exists())

    @staticmethod
    def bulk_with_breakdown() -> dict:
        """A bulk report whose breakdown sums to its 50 MB `compressed_bytes`, 8 MB of it text index."""
        components = {
            "column_segments_bytes": 30_000_000,
            "segment_frames_bytes": 1_000_000,
            "text_index_bytes": 8_000_000,
            "merkle_dag_bytes": 6_000_000,
            "disk_index_bytes": 2_000_000,
            "deletion_vectors_bytes": 0,
            "other_bytes": 3_000_000,
        }
        total = sum(components.values())
        breakdown = dict(components, total_bytes=total, excluding_text_index_bytes=total - 8_000_000)
        return {"compressed_bytes": total, "storage_breakdown": breakdown}

    def test_bulk_breakdown_is_recorded_and_compared_without_text_index(self) -> None:
        self.bulk = self.bulk_with_breakdown()
        report = self.run_report()
        hot = report["storage_inputs"]["traject_hot"]
        self.assertEqual(hot["stored_bytes"], 50_000_000)
        self.assertEqual(hot["breakdown"], self.bulk["storage_breakdown"])
        self.assertNotIn("breakdown_matches_stored_bytes", hot)
        like = report["like_for_like_storage"]
        # TrajectDB 50 MB minus its 8 MB text index against ClickHouse hot active parts (70 + 10 MB).
        self.assertEqual(
            like["traject_hot_without_text_index_vs_ch_hot"],
            {
                "traject_bytes": 42_000_000,
                "traject_text_index_bytes_excluded": 8_000_000,
                "clickhouse_bytes": 80_000_000,
                "traject_to_clickhouse_ratio": 0.525,
            },
        )
        self.assertIn("full-text index", like["traject_hot_vs_ch_hot_with_text_index"]["reason"])
        md = (self.root / "report_200x.md").read_text(encoding="utf-8")
        self.assertIn(
            "TrajectDB hot without its text index vs ClickHouse hot: TrajectDB 0.042 GB vs ClickHouse 0.080 GB",
            md,
        )

    def test_report_without_breakdown_has_no_like_for_like_figures(self) -> None:
        report = self.run_report()
        self.assertNotIn("breakdown", report["storage_inputs"]["traject_hot"])
        for cmp in report["like_for_like_storage"].values():
            self.assertEqual(list(cmp), ["reason"])

    def test_inconsistent_bulk_breakdown_fails_before_any_report(self) -> None:
        self.bulk = self.bulk_with_breakdown()
        self.bulk["storage_breakdown"]["other_bytes"] += 1
        refused = self.run_report(fail=True)
        self.assertIn("storage_breakdown", refused["stderr"])
        self.assertFalse((self.root / "report_200x.json").exists())

    def test_hot_byte_override_marks_the_breakdown_as_not_matching(self) -> None:
        self.bulk = self.bulk_with_breakdown()
        report = self.run_report("--traject-hot-bytes", "123456789")
        hot = report["storage_inputs"]["traject_hot"]
        self.assertEqual(hot["stored_bytes"], 123456789)
        self.assertEqual(hot["breakdown"]["total_bytes"], 50_000_000)
        self.assertIs(hot["breakdown_matches_stored_bytes"], False)
        self.assertEqual(list(report["like_for_like_storage"]["traject_hot_without_text_index_vs_ch_hot"]), ["reason"])
        # Every other override leaves TrajectDB hot and its breakdown as measured.
        for flag in _OVERRIDE_FLAGS:
            if flag == "--traject-hot-bytes":
                continue
            with self.subTest(flag=flag):
                hot = self.run_report(flag, "123456789")["storage_inputs"]["traject_hot"]
                self.assertEqual(hot["stored_bytes"], 50_000_000)
                self.assertEqual(hot["breakdown"], self.bulk["storage_breakdown"])
                self.assertNotIn("breakdown_matches_stored_bytes", hot)


class ColdInventoryParser(unittest.TestCase):
    def setUp(self) -> None:
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "inventory.txt"

    def test_unexpected_row_rejected(self) -> None:
        self.path.write_text("not-a-size  2025-01-01T00:00:00Z  gs://fixture/a\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "unexpected row"):
            bench.cold_inventory(self.path)
        self.path.write_text("  42  2025-01-01T00:00:00Z  /local/file\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "unexpected row"):
            bench.cold_inventory(self.path)

    def test_empty_inventory_rejected(self) -> None:
        self.path.write_text("TOTAL: 0 objects, 0 bytes\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "empty"):
            bench.cold_inventory(self.path)


def clean_target(start: str = "2026-12-15T10:00:00Z", end: str = "2026-12-15T10:20:00Z", *, cold: bool = False, host: str = "h1") -> dict:
    """A target record that passes every session check: same host, engine on the harness host,
    counters read with no hits, and (for a cold target) a restart and page-cache drop before
    every query."""
    return {
        "started_at_utc": start,
        "measured_at_utc": end,
        "harness_host_id": host,
        "engine_on_harness_host": True,
        "cold_protocol": {"process_restart": cold, "os_page_cache_drop": cold},
        "query_cache_hits_delta": {"total_cache_hits_delta": 0},
        "cat_d_stress": {"qps": 1.0, "query_cache_hits_delta": {"total_cache_hits_delta": 0}},
    }


class RefusedSessionIsRecordedInTheJson(unittest.TestCase):
    def test_refused_session_records_its_blockers(self) -> None:
        # The 3 Dec defect: TrajectDB cold without a cache drop beside a ClickHouse cold run that
        # dropped its caches. The harness writes the blockers into report_200x.json itself.
        harness = _HARNESS.read_text(encoding="utf-8")
        self.assertIn('report_data["public_report_blockers"] = blockers', harness)
        targets = {
            "traject_cold": clean_target("2026-12-15T10:00:00Z", "2026-12-15T10:20:00Z", cold=True),
            "ch_cold": clean_target("2026-12-15T10:21:00Z", "2026-12-15T10:40:00Z", cold=True),
        }
        targets["traject_cold"]["cold_protocol"] = {"process_restart": False, "os_page_cache_drop": False}
        blocked = bench.public_report_blockers({
            "cli_byte_overrides": {},
            "has_cli_byte_overrides": False,
            "targets": targets,
            "storage_inputs": {t: {"stored_bytes": 5} for t in targets},
        })
        self.assertTrue(any("differ within the cold tier" in b for b in blocked), blocked)


class PublicReportNeedsMeasuredStorage(unittest.TestCase):
    def test_target_without_stored_size_blocks_publication(self) -> None:
        # The targets carry clean session records, so storage is the only reason left.
        report = {
            "cli_byte_overrides": {},
            "has_cli_byte_overrides": False,
            "targets": {"traject_hot": clean_target(), "ch_hot": clean_target()},
            "targets_interleaved": True,
            "storage_inputs": {"traject_hot": {"stored_bytes": 5}, "ch_hot": {"reason": "scores_hot missing"}},
        }
        blocked = bench.public_report_blockers(report)
        self.assertEqual(len(blocked), 1)
        self.assertIn("ch_hot", blocked[0])
        report["storage_inputs"]["ch_hot"] = {"stored_bytes": 7}
        self.assertEqual(bench.public_report_blockers(report), [])


class PublicReportNeedsOneLikeForLikeSession(unittest.TestCase):
    def report(self) -> dict:
        targets = {
            "traject_hot": clean_target("2026-12-15T10:00:00Z", "2026-12-15T10:20:00Z"),
            "ch_hot": clean_target("2026-12-15T10:21:00Z", "2026-12-15T10:40:00Z"),
            "traject_cold": clean_target("2026-12-15T10:41:00Z", "2026-12-15T11:30:00Z", cold=True),
            "ch_cold": clean_target("2026-12-15T11:31:00Z", "2026-12-15T12:20:00Z", cold=True),
        }
        return {
            "cli_byte_overrides": {},
            "has_cli_byte_overrides": False,
            "targets": targets,
            "targets_interleaved": True,
            "storage_inputs": {t: {"stored_bytes": 5} for t in targets},
        }

    def test_clean_session_may_publish(self) -> None:
        self.assertEqual(bench.public_report_blockers(self.report()), [])

    def test_targets_not_interleaved_block(self) -> None:
        # Each target running its whole query set before the next one starts is not interleaved,
        # and a report that does not record the flag is not shown to be interleaved either.
        for value in (False, None, "true"):
            with self.subTest(targets_interleaved=value):
                report = self.report()
                report["targets_interleaved"] = value
                blocked = bench.public_report_blockers(report)
                self.assertEqual(len(blocked), 1, blocked)
                self.assertIn("targets not interleaved", blocked[0])
        report = self.report()
        del report["targets_interleaved"]
        self.assertTrue(any("targets not interleaved" in b for b in bench.public_report_blockers(report)))

    def test_asymmetric_cache_drops_block(self) -> None:
        # The 3 Dec runs: ClickHouse cold dropped its caches, TrajectDB cold dropped none.
        report = self.report()
        report["targets"]["traject_cold"]["cold_protocol"] = {"process_restart": False, "os_page_cache_drop": False}
        blocked = bench.public_report_blockers(report)
        self.assertTrue(any("differ within the cold tier" in b for b in blocked), blocked)
        self.assertTrue(any("without a process restart" in b and "traject_cold" in b for b in blocked), blocked)
        # Engine-specific `caches_dropped` names alone never block a matching protocol.
        report = self.report()
        report["targets"]["ch_cold"]["caches_dropped"] = ["SYSTEM DROP MARK CACHE"]
        report["targets"]["traject_cold"]["caches_dropped"] = ["sql_nonce_bypass"]
        self.assertEqual(bench.public_report_blockers(report), [])

    def test_cold_without_true_cold_protocol_blocks(self) -> None:
        report = self.report()
        for t in ("traject_cold", "ch_cold"):
            report["targets"][t]["cold_protocol"] = {"process_restart": False, "os_page_cache_drop": True}
        blocked = bench.public_report_blockers(report)
        self.assertEqual(len(blocked), 1, blocked)
        self.assertIn("traject_cold, ch_cold", blocked[0])
        del report["targets"]["ch_cold"]["cold_protocol"]
        self.assertTrue(any("no recorded cache protocol for ch_cold" in b for b in bench.public_report_blockers(report)))

    def test_unread_clickhouse_cache_counter_blocks(self) -> None:
        for phase in ("queries", "cat_d_stress"):
            with self.subTest(phase=phase):
                report = self.report()
                if phase == "queries":
                    report["targets"]["ch_hot"]["query_cache_hits_delta"] = None
                else:
                    report["targets"]["ch_hot"]["cat_d_stress"]["query_cache_hits_delta"] = None
                blocked = bench.public_report_blockers(report)
                self.assertEqual(blocked, [f"result-cache hit counter not read for ch_hot {phase}"])

    def test_result_cache_hits_block(self) -> None:
        report = self.report()
        report["targets"]["traject_cold"]["cat_d_stress"]["query_cache_hits_delta"] = {"total_cache_hits_delta": 1999}
        self.assertEqual(bench.public_report_blockers(report),
                         ["result-cache hits recorded for traject_cold cat_d_stress (1999)"])

    def test_host_mismatch_blocks(self) -> None:
        report = self.report()
        report["targets"]["ch_cold"]["harness_host_id"] = "h2"
        blocked = bench.public_report_blockers(report)
        self.assertEqual(len(blocked), 1, blocked)
        self.assertIn("different hosts", blocked[0])
        report["targets"]["ch_cold"]["harness_host_id"] = None
        self.assertIn("no recorded harness host for ch_cold", bench.public_report_blockers(report)[0])

    def test_targets_hours_apart_block(self) -> None:
        # The 3 Dec runs: ClickHouse measured at 03:13Z, TrajectDB from 08:36Z.
        report = self.report()
        report["targets"]["traject_hot"].update(started_at_utc="2026-12-03T08:36:00Z", measured_at_utc="2026-12-03T09:00:00Z")
        report["targets"]["ch_hot"].update(started_at_utc="2026-12-03T03:09:00Z", measured_at_utc="2026-12-03T03:13:00Z")
        for t in ("traject_cold", "ch_cold"):
            report["targets"][t].update(started_at_utc="2026-12-03T09:01:00Z", measured_at_utc="2026-12-03T09:30:00Z")
        blocked = bench.public_report_blockers(report)
        self.assertEqual(len(blocked), 1, blocked)
        self.assertIn("traject_hot started 5.4 h after ch_hot ended", blocked[0])
        del report["targets"]["ch_hot"]["started_at_utc"]
        self.assertIn("no recorded start and end time for ch_hot", bench.public_report_blockers(report))

    def test_engine_off_the_harness_host_blocks(self) -> None:
        # One harness host for every target says nothing about where the engines ran.
        report = self.report()
        report["targets"]["traject_cold"]["engine_on_harness_host"] = False
        blocked = bench.public_report_blockers(report)
        self.assertEqual(len(blocked), 1, blocked)
        self.assertIn("engine not shown to run on the harness host", blocked[0])
        self.assertIn("traject_cold", blocked[0])
        del report["targets"]["traject_cold"]["engine_on_harness_host"]
        self.assertTrue(any("harness host" in b and "traject_cold" in b for b in bench.public_report_blockers(report)))

    def test_unknown_page_cache_drop_on_a_remote_engine_blocks(self) -> None:
        report = self.report()
        report["targets"]["traject_cold"]["cold_protocol"] = {"process_restart": True, "os_page_cache_drop": None}
        blocked = bench.public_report_blockers(report)
        self.assertTrue(any("no recorded cache protocol for traject_cold" in b for b in blocked), blocked)


class EngineSideColdProtocol(unittest.TestCase):
    """The cold protocol records what was measured on the engines, not on the harness machine."""

    def facts(self, **overrides: object) -> dict:
        args: dict = {
            "restart_cmd": "restart-engine",
            "queries": 2,
            "restart_secs": [3.0, 4.0],
            "restarts_verified": [True, True],
            "os_drops": [True, True],
            "is_cold": True,
            "engine_local": True,
        }
        args.update(overrides)
        return bench.cold_protocol_facts(**args)

    def test_remote_endpoint_page_cache_drop_is_unknown(self) -> None:
        self.assertTrue(bench.engines_on_harness_host(["http://127.0.0.1:8123", "http://localhost:9000", "http://[::1]:1"]))
        self.assertFalse(bench.engines_on_harness_host(["http://127.0.0.1:8123", "http://10.0.0.5:8123"]))
        self.assertFalse(bench.engines_on_harness_host([]))
        self.assertFalse(bench.engines_on_harness_host(None))
        self.assertIs(self.facts()["os_page_cache_drop"], True)
        # The harness dropped its own page cache, but the engine is on another host.
        self.assertIsNone(self.facts(engine_local=False)["os_page_cache_drop"])
        # A hot target drops nothing, wherever its engine runs.
        self.assertIs(self.facts(is_cold=False, engine_local=False, os_drops=[])["os_page_cache_drop"], False)
        # TrajectDB: every shard endpoint and every extra reader URL counts, not the coordinator alone.
        topo = {"shard_count": 2, "shards": [{"shard_id": 0, "endpoints": ["http://127.0.0.1:7001"]},
                                             {"shard_id": 1, "endpoints": ["http://10.0.0.7:7001"]}]}
        nodes = bench.traject_node_urls(topo, ["http://127.0.0.1:7100"])
        self.assertEqual(nodes, ["http://127.0.0.1:7001", "http://10.0.0.7:7001", "http://127.0.0.1:7100"])
        self.assertFalse(bench.engines_on_harness_host(["http://127.0.0.1:7000", *nodes]))

    def test_stale_uptime_after_restart_is_not_a_restart(self) -> None:
        # Restart command started 4.2 s ago: a fresh process reports at most 5 s of uptime.
        self.assertTrue(bench.restart_verified([3, 4], 4.2))
        self.assertTrue(bench.restart_verified([5], 4.2))
        # A shard that was never restarted still reports its old uptime.
        self.assertFalse(bench.restart_verified([3, 86_400], 4.2))
        self.assertFalse(bench.restart_verified(None, 4.2))
        self.assertFalse(bench.restart_verified([], 4.2))
        self.assertFalse(self.facts(restarts_verified=[True, False])["process_restart"])
        self.assertFalse(self.facts(restarts_verified=[True])["process_restart"])
        facts = self.facts()
        self.assertIs(facts["process_restart"], True)
        self.assertEqual(facts["restarts_verified"], 2)

    def test_uptime_read_failure_is_none(self) -> None:
        # No TrajectDB node URL (unreadable topology) and an unreachable ClickHouse are no reading.
        self.assertIsNone(bench.read_engine_uptimes(True, "http://127.0.0.1:9", None, api_key=None, ch_user="default", ch_password=""))
        self.assertIsNone(bench.read_engine_uptimes(False, "http://127.0.0.1:9", None, api_key=None, ch_user="default", ch_password=""))


class InactivePartsWait(unittest.TestCase):
    class FakeClient:
        def __init__(self, responses: list[list[dict]]) -> None:
            self.responses = list(responses)
            self.sql: list[str] = []

        def query_json(self, sql: str) -> list[dict]:
            self.sql.append(sql)
            return self.responses.pop(0) if len(self.responses) > 1 else self.responses[0]

    def setUp(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, secs: float) -> None:
        self.sleeps.append(secs)
        self.now += secs

    def test_wait_polls_until_inactive_parts_are_gone(self) -> None:
        client = self.FakeClient([
            [{"table": "spans_cold_gcs", "inactive": "3"}, {"table": "scores_cold_gcs", "inactive": "1"}],
            [{"table": "spans_cold_gcs", "inactive": "1"}, {"table": "scores_cold_gcs", "inactive": "0"}],
            [{"table": "spans_cold_gcs", "inactive": "0"}, {"table": "scores_cold_gcs", "inactive": "0"}],
        ])
        record = ch_setup.wait_for_inactive_parts_cleanup(
            client, "bench_200x", ["spans_cold_gcs", "scores_cold_gcs"],
            timeout_secs=600.0, poll_secs=10.0, sleep=self.sleep, clock=self.clock,
        )
        self.assertTrue(record["complete"])
        self.assertEqual(record["polls"], 3)
        self.assertEqual(record["inactive_parts_at_start"], {"scores_cold_gcs": 1, "spans_cold_gcs": 3})
        self.assertEqual(record["inactive_parts_remaining"], {})
        self.assertEqual(self.sleeps, [10.0, 10.0])
        self.assertIn("countIf(active = 0)", client.sql[0])
        self.assertIn("'spans_cold_gcs'", client.sql[0])
        self.assertIn("database = 'bench_200x'", client.sql[0])

    def test_wait_gives_up_after_timeout_and_reports_remaining(self) -> None:
        client = self.FakeClient([[{"table": "spans_cold_gcs", "inactive": "2"}]])
        record = ch_setup.wait_for_inactive_parts_cleanup(
            client, "bench_200x", ["spans_cold_gcs"],
            timeout_secs=25.0, poll_secs=10.0, sleep=self.sleep, clock=self.clock,
        )
        self.assertFalse(record["complete"])
        self.assertEqual(record["inactive_parts_remaining"], {"spans_cold_gcs": 2})
        self.assertEqual(self.sleeps, [10.0, 10.0, 5.0])
        self.assertEqual(record["waited_secs"], 25.0)

    def test_remote_bytes_read_failure_is_recorded_not_zero(self) -> None:
        class Failing:
            def query_json(self, sql: str) -> list[dict]:
                raise RuntimeError("ClickHouse HTTP 404: UNKNOWN_TABLE")

        record = ch_setup.collect_remote_active_bytes(Failing(), "bench_200x", "spans_cold_gcs")
        self.assertNotIn("remote_bytes", record)
        self.assertIn("UNKNOWN_TABLE", record["error"])
        ok = ch_setup.collect_remote_active_bytes(
            self.FakeClient([[{"remote_bytes": "4096", "remote_objects": "3"}]]), "bench_200x", "spans_cold_gcs"
        )
        self.assertEqual((ok["remote_bytes"], ok["remote_objects"]), (4096, 3))


class ColdRestartProtocol(unittest.TestCase):
    def test_restart_waits_for_ready_and_returns_startup_time(self) -> None:
        now = [0.0]
        calls: list[str] = []
        attempts = [0]

        def run(cmd: str, **_kw: object) -> subprocess.CompletedProcess:
            calls.append(cmd)
            now[0] += 2.0
            return subprocess.CompletedProcess(cmd, 0, "", "")

        def ready() -> None:
            attempts[0] += 1
            if attempts[0] < 3:
                raise ConnectionRefusedError("not yet")

        def sleep(secs: float) -> None:
            now[0] += secs

        secs = bench.restart_and_wait("restart-engine", ready, poll_secs=0.5, run=run, sleep=sleep, clock=lambda: now[0])
        self.assertEqual(calls, ["restart-engine"])
        self.assertEqual(attempts[0], 3)
        self.assertEqual(secs, 3.0)

    def test_failed_restart_or_never_ready_aborts(self) -> None:
        def failing(cmd: str, **_kw: object) -> subprocess.CompletedProcess:
            return subprocess.CompletedProcess(cmd, 1, "", "unit not found")

        with self.assertRaisesRegex(RuntimeError, "exited 1"):
            bench.restart_and_wait("restart-engine", lambda: None, run=failing)
        now = [0.0]

        def ok(cmd: str, **_kw: object) -> subprocess.CompletedProcess:
            return subprocess.CompletedProcess(cmd, 0, "", "")

        def never() -> None:
            raise ConnectionRefusedError("down")

        def sleep(secs: float) -> None:
            now[0] += secs

        with self.assertRaisesRegex(RuntimeError, "not ready"):
            bench.restart_and_wait("restart-engine", never, timeout_secs=3.0, run=ok, sleep=sleep, clock=lambda: now[0])


class ReportProvenance(unittest.TestCase):
    def test_argv_redaction_hides_hosts_buckets_homes_and_restart_commands(self) -> None:
        argv = bench.redact_argv([
            "/home/alice/tdb/benchmarks/prod_200x_suite/bench_200x_vs_clickhouse.py",
            "--traject-cold-url", "http://10.1.2.3:8080",
            "--ch-url=http://127.0.0.1:8123",
            "--out-dir", "gs://private-bucket/runs/1",
            "--cold-restart-cmd", "ch_cold=ssh bench-vm-7 sudo systemctl restart clickhouse-server",
            "--cold-restart-cmd=traject_cold=sudo systemctl restart trajectdb",
        ])
        self.assertEqual(argv, [
            "~/tdb/benchmarks/prod_200x_suite/bench_200x_vs_clickhouse.py",
            "--traject-cold-url", "http://<host>:8080",
            "--ch-url=http://127.0.0.1:8123",
            "--out-dir", "gs://<bucket>/runs/1",
            "--cold-restart-cmd", "ch_cold=<command not recorded>",
            "--cold-restart-cmd=traject_cold=<command not recorded>",
        ])

    def test_argv_redaction_drops_user_info_every_listed_host_and_any_restart_spelling(self) -> None:
        command = "ssh bench-vm-7 sudo systemctl restart trajectdb"
        argv = bench.redact_argv(
            [
                "--ch-url", "http://user:pw@10.0.0.5:8123",
                "--ch-url=http://admin:secret@127.0.0.1:8123/?password=x",
                "--traject-extra-metrics-urls", "http://10.0.0.5:9100,http://10.0.0.6:9100,http://localhost:9100",
                "--cold-restart", f"traject_cold={command}",
                f"--cold-restart=traject_cold={command}",
            ],
            hidden=[command],
        )
        self.assertEqual(argv, [
            "--ch-url", "http://<host>:8123",
            "--ch-url=http://127.0.0.1:8123/?<query not recorded>",
            "--traject-extra-metrics-urls", "http://<host>:9100,http://<host>:9100,http://localhost:9100",
            "--cold-restart", "traject_cold=<command not recorded>",
            "--cold-restart=traject_cold=<command not recorded>",
        ])
        for leaked in ("pw", "secret", "10.0.0.5", "10.0.0.6", "bench-vm-7"):
            self.assertFalse(any(leaked in a for a in argv), leaked)

    def test_abbreviated_option_is_rejected(self) -> None:
        # Redaction keys on exact option names, so the parser must not accept abbreviations.
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        (root / "gt.json").write_text(json.dumps({"dataset_meta": {}}), encoding="utf-8")
        proc = subprocess.run(
            [sys.executable, "-I", str(_HARNESS), "--targets", "", "--ground-truth", "gt.json", "--out-dir", ".",
             "--cold-restart", "traject_cold=ssh bench-vm-7 sudo systemctl restart trajectdb"],
            cwd=root, capture_output=True, text=True, timeout=120, check=False,
        )
        self.assertEqual(proc.returncode, 2, proc.stderr)
        self.assertIn("--cold-restart", proc.stderr)
        self.assertFalse((root / "report_200x.json").exists())

    def test_report_records_provenance(self) -> None:
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        truth = {
            "dataset_meta": {
                "total_spans": 10,
                "scores_count": 2,
                "shards": 1,
                "total_raw_bytes": 1_000_000_000,
                "spans_raw_bytes": 900_000_000,
                "avg_span_raw_bytes": 90_000_000,
                "hierarchy_counts": {"orgs": 1, "workspaces": 1, "customers": 1, "projects": 1},
            }
        }
        (root / "gt.json").write_text(json.dumps(truth), encoding="utf-8")
        proc = subprocess.run(
            [sys.executable, "-I", str(_HARNESS), "--targets", "", "--ground-truth", "gt.json", "--out-dir", "."],
            cwd=root, capture_output=True, text=True, timeout=120, check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        written = json.loads((root / "report_200x.json").read_text(encoding="utf-8"))
        # The committed JSON carries the publication checks, not only the optional Markdown.
        self.assertEqual(written["public_report_blockers"], [])
        prov = written["provenance"]
        self.assertEqual(prov["schema"], "bench_result_v2")
        self.assertEqual(prov["datasets"][0]["name"], "ground_truth")
        self.assertEqual(prov["datasets"][0]["sha256"], hashlib.sha256((root / "gt.json").read_bytes()).hexdigest())
        self.assertIn("--targets", prov["argv"]["bench"])
        for key in ("git_sha", "git_dirty", "build_profile", "binaries", "host", "comparators", "protocol", "result_cache_hits"):
            self.assertIn(key, prov)

    def test_report_records_sequential_target_order(self) -> None:
        # The report records the order the targets started in, the executed query sequence and
        # whether the engines took turns; a report with no targets is not interleaved.
        results = {
            "ch_hot": {"started_at_utc": "2026-12-03T10:30:00Z"},
            "ch_cold": {},
            "traject_hot": {"started_at_utc": "2026-12-03T10:00:00Z"},
            "traject_cold": {"started_at_utc": "not a time"},
        }
        self.assertEqual(bench.target_run_order(results), ["traject_hot", "ch_hot", "traject_cold", "ch_cold"])
        self.assertEqual(bench.target_run_order({}), [])
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        truth = {
            "dataset_meta": {
                "total_spans": 10,
                "scores_count": 2,
                "shards": 1,
                "total_raw_bytes": 1_000_000_000,
                "spans_raw_bytes": 900_000_000,
                "avg_span_raw_bytes": 90_000_000,
                "hierarchy_counts": {"orgs": 1, "workspaces": 1, "customers": 1, "projects": 1},
            }
        }
        (root / "gt.json").write_text(json.dumps(truth), encoding="utf-8")
        proc = subprocess.run(
            [sys.executable, "-I", str(_HARNESS), "--targets", "", "--ground-truth", "gt.json", "--out-dir", "."],
            cwd=root, capture_output=True, text=True, timeout=120, check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        written = json.loads((root / "report_200x.json").read_text(encoding="utf-8"))
        self.assertIs(written["targets_interleaved"], False)
        self.assertEqual(written["run_sequence"], [])
        self.assertEqual(written["target_run_order"], [])


def fake_steps(target: str, queries: list[str], log: list[tuple[str, str]]):
    """A stand-in for `target_query_steps`: logs and yields each query, then returns a record."""
    for qid in queries:
        log.append((target, qid))
        yield qid
    log.append((target, "done"))
    return {"target": target, "queries": list(queries)}


class TargetsTakeTurnsWithinATier(unittest.TestCase):
    QUERIES = ["Q01", "Q02", "Q03"]

    def test_engines_alternate_query_by_query(self) -> None:
        log: list[tuple[str, str]] = []
        finished: list[str] = []
        results, sequence = bench.run_interleaved(
            {t: fake_steps(t, self.QUERIES, log) for t in ("traject_hot", "ch_hot")},
            lambda t, _res: finished.append(t),
        )
        self.assertEqual(sequence, [
            ["traject_hot", "Q01"], ["ch_hot", "Q01"],
            ["traject_hot", "Q02"], ["ch_hot", "Q02"],
            ["traject_hot", "Q03"], ["ch_hot", "Q03"],
        ])
        # Every query of both engines ran before either target's final step (telemetry, Cat D).
        self.assertEqual(log[:6], [(t, q) for t, q in sequence])
        self.assertEqual(log[6:], [("traject_hot", "done"), ("ch_hot", "done")])
        self.assertEqual(finished, ["traject_hot", "ch_hot"])
        self.assertEqual(results["ch_hot"], {"target": "ch_hot", "queries": self.QUERIES})

    def test_tiers_run_one_after_the_other_hot_first(self) -> None:
        log: list[tuple[str, str]] = []
        results, sequence = bench.run_targets_by_tier(
            ["ch_cold", "traject_cold", "ch_hot", "traject_hot"],
            lambda t: fake_steps(t, self.QUERIES, log),
        )
        self.assertEqual(sorted(results), ["ch_cold", "ch_hot", "traject_cold", "traject_hot"])
        tiers = [t.rsplit("_", 1)[1] for t, _ in sequence]
        self.assertEqual(tiers, ["hot"] * 6 + ["cold"] * 6)
        self.assertEqual(sequence[6:8], [["traject_cold", "Q01"], ["ch_cold", "Q01"]])
        # No cold step (restart, cache drops) runs while a hot target still has queries left.
        self.assertLess(log.index(("ch_hot", "done")), log.index(("traject_cold", "Q01")))
        self.assertTrue(bench.targets_interleaved(results, sequence))

    def test_benchmark_single_target_runs_every_step(self) -> None:
        log: list[tuple[str, str]] = []
        original = bench.target_query_steps
        bench.target_query_steps = lambda t, _ep, _gt, **_kw: fake_steps(t, self.QUERIES, log)
        try:
            result = bench.benchmark_single_target("ch_hot", "http://127.0.0.1:8123", {}, warm_runs=1)
        finally:
            bench.target_query_steps = original
        self.assertEqual(result, {"target": "ch_hot", "queries": self.QUERIES})
        self.assertEqual(log[-1], ("ch_hot", "done"))

    def test_interleaving_is_read_from_what_ran(self) -> None:
        hot = {"traject_hot": {}, "ch_hot": {}}
        turns = [["traject_hot", "Q01"], ["ch_hot", "Q01"], ["traject_hot", "Q02"], ["ch_hot", "Q02"]]
        self.assertTrue(bench.targets_interleaved(hot, turns))
        # One target's whole query set before the other's: not interleaved.
        sequential = [["traject_hot", "Q01"], ["traject_hot", "Q02"], ["ch_hot", "Q01"], ["ch_hot", "Q02"]]
        self.assertFalse(bench.targets_interleaved(hot, sequential))
        # The engines ran different queries at the same turn.
        self.assertFalse(bench.targets_interleaved(hot, [["traject_hot", "Q01"], ["ch_hot", "Q02"]]))
        # A target merged from an earlier per-target file did not run in this invocation.
        self.assertFalse(bench.targets_interleaved(hot, [["traject_hot", "Q01"]]))
        # A tier with one engine has nothing to take turns with.
        cold_alone = dict(hot, traject_cold={})
        self.assertFalse(bench.targets_interleaved(cold_alone, turns + [["traject_cold", "Q01"]]))
        self.assertFalse(bench.targets_interleaved({}, []))


if __name__ == "__main__":
    unittest.main()
