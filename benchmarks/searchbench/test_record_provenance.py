"""Tests for record_provenance.py: the provenance block of a SearchBench result file.

Run from the repository root:

    python3 -m unittest benchmarks/searchbench/test_record_provenance.py -v

Standard library only. Each block is checked against benchmarks/schema/bench_result_v2.json with
the schema check of scripts/check_docs_site.py.
"""
import hashlib
import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

_HERE = Path(__file__).resolve().parent
_ROOT = _HERE.parents[1]
_SPEC = importlib.util.spec_from_file_location("record_provenance", _HERE / "record_provenance.py")
rp = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(rp)


def _docs_gate():
    """scripts/check_docs_site.py, whose schema check validates committed result files."""
    scripts = _ROOT / "scripts"
    if str(scripts) not in sys.path:
        sys.path.insert(0, str(scripts))
    spec = importlib.util.spec_from_file_location("check_docs_site", scripts / "check_docs_site.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


HOST = {
    "cpu_model": "Neoverse-V2", "nproc": 16, "mem_total_kib": 65_000_000,
    "kernel": "6.8.0", "machine_type": "c4a-standard-16", "zone": "europe-west3-a",
}
INVOCATION = {
    "argv": ["searchbench_1b_gcs", "bench-gcs", "--uri", "gs://<bucket>/p", "--out", "/home/alice/r.json"],
    "binary_name": "searchbench_1b_gcs",
    "binary_sha256": "ab" * 32,
    "git_sha": "c" * 40,
    "build_profile": "release opt-level 3",
    "debug_assertions": False,
}


def report(**overrides):
    """A report in the shape `searchbench_1b_gcs bench-gcs` writes, with a result-cache counter."""
    data = {
        "completed": True,
        "invocation": dict(INVOCATION),
        "benchmark_config": {
            "rounds": 3, "tries": 3, "cold_mount_per_query": True,
            "enable_query_cache": False, "block_cache_bytes": 0,
        },
        "query_cache_hits": 0,
    }
    data.update(overrides)
    return data


class SearchBenchProvenance(unittest.TestCase):
    def provenance(self, data, tmp):
        path = Path(tmp) / "report.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        queries = Path(tmp) / "queries.sql"
        queries.write_text("SELECT 1", encoding="utf-8")
        return rp.searchbench_provenance(
            data, path, [("queries", queries)],
            argv=["record_provenance.py", "--report", "/home/alice/r.json"],
            # The checkout is at the commit the binary was built from.
            git=("c" * 40, False), host=dict(HOST),
        )

    def schema_errors(self, prov):
        schema = json.loads((_ROOT / "benchmarks/schema/bench_result_v2.json").read_text(encoding="utf-8"))
        return list(_docs_gate().schema_errors({"provenance": prov}, schema))

    def test_recorded_report_passes_the_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            data = report()
            prov = self.provenance(data, tmp)
            report_sha = hashlib.sha256((Path(tmp) / "report.json").read_bytes()).hexdigest()
        self.assertEqual(self.schema_errors(prov), [])
        self.assertEqual(prov["git_sha"], "c" * 40)
        self.assertEqual(prov["binary_problems"], [])
        self.assertEqual(prov["binaries"], [{
            "role": "searchbench_1b_gcs", "name": "searchbench_1b_gcs", "sha256": "ab" * 32,
            "git_sha": "c" * 40, "build_profile": "release opt-level 3", "debug_assertions": False,
        }])
        self.assertEqual(prov["build_profile"], "release opt-level 3")
        self.assertEqual(
            prov["argv"]["searchbench_1b_gcs"],
            ["searchbench_1b_gcs", "bench-gcs", "--uri", "gs://<bucket>/p", "--out", "~/r.json"],
        )
        self.assertEqual(prov["argv"]["record_provenance"], ["record_provenance.py", "--report", "~/r.json"])
        self.assertEqual(prov["protocol"], {"trajectdb": {
            "restart_before_cold": False, "os_cache_drop": False, "internal_caches_cleared": ["database_mount"],
        }})
        self.assertEqual(prov["result_cache_hits"], {"trajectdb": {"queries": 0}})
        self.assertEqual(prov["datasets"], [
            {"name": "searchbench_report_json", "sha256": report_sha},
            {"name": "queries", "sha256": hashlib.sha256(b"SELECT 1").hexdigest()},
        ])
        self.assertEqual(prov["comparators"], [])

    def test_unrecorded_facts_fail_the_schema(self):
        no_counter = report()
        del no_counter["query_cache_hits"]
        one_mount_per_round = report()
        one_mount_per_round["benchmark_config"]["cold_mount_per_query"] = False
        cases = {
            "no invocation": (report(invocation=None), [
                "$.provenance.binaries: needs at least 1 items",
                "$.provenance.build_profile: expected string",
            ]),
            "binary built from another commit": (report(invocation=dict(INVOCATION, git_sha="e" * 40)), [
                "$.provenance.binaries: needs at least 1 items",
            ]),
            "no result-cache counter": (no_counter, [
                "$.provenance.result_cache_hits.trajectdb: needs at least 1 entries",
            ]),
            "no benchmark_config": (report(benchmark_config=None), [
                "$.provenance.protocol.trajectdb.restart_before_cold: expected boolean",
                "$.provenance.protocol.trajectdb.os_cache_drop: expected boolean",
            ]),
        }
        for label, (data, expected) in cases.items():
            with self.subTest(label), tempfile.TemporaryDirectory() as tmp:
                errors = "\n".join(self.schema_errors(self.provenance(data, tmp)))
                for message in expected:
                    self.assertIn(message, errors)
        with tempfile.TemporaryDirectory() as tmp:
            prov = self.provenance(one_mount_per_round, tmp)
        # One mount per round: later queries reuse it, so nothing is cleared before each of them.
        self.assertEqual(prov["protocol"]["trajectdb"]["internal_caches_cleared"], [])

    def test_main_writes_the_report_with_its_provenance(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "report.json"
            src.write_text(json.dumps(report()), encoding="utf-8")
            queries = Path(tmp) / "queries.sql"
            queries.write_text("SELECT 1", encoding="utf-8")
            out = Path(tmp) / "results" / "20261215" / "c4a-standard-16.json"
            with mock.patch.object(rp.cp, "git_state", return_value=("c" * 40, False)):
                rc = rp.main(["--report", str(src), "--dataset", f"queries={queries}", "--out-json", str(out)])
            written = json.loads(out.read_text(encoding="utf-8"))
            with mock.patch.object(rp.cp, "git_state", return_value=("d" * 40, False)):
                refused = rp.main(["--report", str(src), "--out-json", str(Path(tmp) / "other.json")])
        self.assertEqual(rc, 0)
        self.assertEqual(written["completed"], True)
        self.assertEqual(written["invocation"], INVOCATION)
        self.assertEqual(written["provenance"]["binaries"][0]["sha256"], "ab" * 32)
        self.assertEqual([d["name"] for d in written["provenance"]["datasets"]], ["searchbench_report_json", "queries"])
        self.assertIn("--dataset", written["provenance"]["argv"]["record_provenance"])
        # A binary built from another commit than this checkout: written, but refused.
        self.assertEqual(refused, 1)


if __name__ == "__main__":
    unittest.main()
