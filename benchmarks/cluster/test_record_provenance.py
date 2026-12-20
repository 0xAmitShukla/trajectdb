"""Tests for record_provenance.py: the provenance block of a cluster benchmark result file.

Run from the repository root:

    python3 -I benchmarks/cluster/test_record_provenance.py -v

Standard library only. Each block is checked against benchmarks/schema/bench_result_v2.json with
the schema check of scripts/check_docs_site.py.
"""
import copy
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
_SPEC = importlib.util.spec_from_file_location("cluster_record_provenance", _HERE / "record_provenance.py")
rp = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(rp)

SHA = "c" * 40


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
    "cpu_model": "AMD EPYC 7B13", "nproc": 32, "mem_total_kib": 131_000_000,
    "kernel": "6.8.0", "machine_type": "n2d-standard-32", "zone": "europe-west3-a",
}
INVOCATION = {
    "argv": ["multinode_cluster_bench", "--coord", "<host-0>:4320", "--require-uncached",
             "--out-json", "~/out/report.json"],
    "binary_name": "multinode_cluster_bench",
    "binary_sha256": "ab" * 32,
    "git_sha": SHA,
    "build_profile": "release opt-level 3",
    "debug_assertions": False,
}
COORDINATOR_CMD = ("./target/release/trajectdb coordinator --bind 10.0.0.5:4320 "
                   "--shards 0=http://10.0.0.3:4401,1=http://shard1.internal:4402 --no-coord-query-cache")
SHARD0_CMD = ("./target/release/trajectdb serve --data /home/alice/shard0 --node-id shard-0 "
              "--bind 10.0.0.3:4401 --disable-query-cache")


def node(endpoint, delta=0):
    return {"endpoint": endpoint, "version": "1.4.0", "git_sha": SHA, "query_cache_enabled": 0,
            "query_cache_hits_before": 5, "query_cache_hits_after": 5 + delta,
            "query_cache_hits_delta": delta, "errors": []}


def report(**overrides):
    """A report in the shape multinode_cluster_bench writes, from an uncached run."""
    data = {
        "shards": 2, "total_spans": 50_000, "total_queries": 53_025, "scatter_gather_qps": 3532.3,
        "coord_scatter_queries_delta": 53_025, "coord_query_cache_hits_delta": 0, "errors": 0,
        "require_uncached": True, "unique_nonce": True,
        "argv": list(INVOCATION["argv"]),
        "invocation": dict(INVOCATION),
        "client_build": {"version": "1.4.0", "git_sha": SHA},
        "coordinator": {"endpoint": "<host-0>:4320", "version": "1.4.0", "git_sha": SHA, "query_cache_enabled": 0},
        "coord_reader_routed_queries_delta": 0,
        "shard_nodes": [node("http://<host-1>:4401"), node("http://<host-2>:4402")],
        "shard_query_cache_hits_delta": 0,
        "same_build_on_every_node": True,
        "uncached_violations": [],
        "uncached_verified": True,
    }
    data.update(overrides)
    return data


class RedactionTests(unittest.TestCase):
    def test_hosts_buckets_and_home_directories_are_hidden(self):
        cases = {
            "10.0.0.3:4401": "<host>:4401",
            "--bind=shard0.internal:4401": "--bind=<host>:4401",
            "0=http://10.0.0.3:4401,1=http://shard1.internal:4402": "0=http://<host>:4401,1=http://<host>:4402",
            "http://user:secret@10.0.0.9:80/x": "http://<host>:80/x",
            "[fd00::3]:4401": "<host>:4401",
            "reach 10.0.0.7 directly": "reach <host> directly",
            "/home/alice/shard0": "~/shard0",
            "gs://my-bucket/prefix": "gs://<bucket>/prefix",
            # Loopback, the any-address bind and the client's own placeholders stay.
            "127.0.0.1:4320": "127.0.0.1:4320",
            "http://localhost:4401": "http://localhost:4401",
            "[::1]:4401": "[::1]:4401",
            "0.0.0.0:4320": "0.0.0.0:4320",
            "http://<host-1>:4401": "http://<host-1>:4401",
            "<host-0>:4320": "<host-0>:4320",
            # Not hosts.
            "--duration-secs": "--duration-secs",
            "./target/release/trajectdb": "./target/release/trajectdb",
            "v1.4.0": "v1.4.0",
        }
        for arg, want in cases.items():
            with self.subTest(arg=arg):
                self.assertEqual(rp.redact(arg), want)


class ClusterProvenance(unittest.TestCase):
    def provenance(self, data, tmp, *, server=True, git=(SHA, False)):
        path = Path(tmp) / "report.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        commands = Path(tmp) / "commands.txt"
        commands.write_text(COORDINATOR_CMD + "\n", encoding="utf-8")
        server_binary = None
        if server:
            server_binary = Path(tmp) / "trajectdb"
            server_binary.write_bytes(b"server binary")
        return rp.cluster_provenance(
            data, path,
            server_binary=server_binary,
            processes=[("coordinator", COORDINATOR_CMD), ("shard0", SHARD0_CMD)],
            datasets=[("commands_txt", commands)],
            argv=["record_provenance.py", "--report", "/home/alice/out/report.json"],
            git=git, host=dict(HOST),
        )

    def schema_errors(self, prov):
        schema = json.loads((_ROOT / "benchmarks/schema/bench_result_v2.json").read_text(encoding="utf-8"))
        return list(_docs_gate().schema_errors({"provenance": prov}, schema))

    def test_uncached_run_passes_the_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            prov = self.provenance(report(), tmp)
            report_sha = hashlib.sha256((Path(tmp) / "report.json").read_bytes()).hexdigest()
            commands_sha = hashlib.sha256((Path(tmp) / "commands.txt").read_bytes()).hexdigest()
        self.assertEqual(self.schema_errors(prov), [])
        self.assertEqual(prov["problems"], [])
        self.assertEqual(prov["git_sha"], SHA)
        self.assertEqual(prov["build_profile"], "release opt-level 3")
        self.assertEqual(prov["binaries"], [
            {"role": "multinode_cluster_bench", "name": "multinode_cluster_bench", "sha256": "ab" * 32,
             "git_sha": SHA, "build_profile": "release opt-level 3", "debug_assertions": False},
            {"role": "trajectdb_server", "name": "trajectdb",
             "sha256": hashlib.sha256(b"server binary").hexdigest(), "git_sha": SHA},
        ])
        self.assertEqual(prov["argv"]["multinode_cluster_bench"], INVOCATION["argv"])
        self.assertEqual(prov["argv"]["record_provenance"], ["record_provenance.py", "--report", "~/out/report.json"])
        self.assertEqual(prov["argv"]["coordinator"], [
            "./target/release/trajectdb", "coordinator", "--bind", "<host>:4320",
            "--shards", "0=http://<host>:4401,1=http://<host>:4402", "--no-coord-query-cache",
        ])
        self.assertEqual(prov["argv"]["shard0"], [
            "./target/release/trajectdb", "serve", "--data", "~/shard0", "--node-id", "shard-0",
            "--bind", "<host>:4401", "--disable-query-cache",
        ])
        self.assertEqual(prov["result_cache_hits"], {
            "coordinator": {"soak": 0}, "shard_0": {"soak": 0}, "shard_1": {"soak": 0},
        })
        self.assertEqual(prov["protocol"], {"trajectdb_cluster": {
            "restart_before_cold": False, "os_cache_drop": False, "internal_caches_cleared": [],
        }})
        self.assertEqual(prov["comparators"], [])
        self.assertEqual(prov["datasets"], [
            {"name": "cluster_bench_report_json", "sha256": report_sha},
            {"name": "commands_txt", "sha256": commands_sha},
        ])
        # No address of any host is written anywhere in the block.
        text = json.dumps(prov)
        for leaked in ("10.0.0.", "shard1.internal", "alice", "secret"):
            self.assertNotIn(leaked, text)

    def test_runs_that_cannot_be_published_fail_the_schema(self):
        cached = report(
            shard_nodes=[node("http://<host-1>:4401"), node("http://<host-2>:4402", delta=3)],
            shard_query_cache_hits_delta=3,
            uncached_verified=False,
            uncached_violations=["http://<host-2>:4402: shard query result cache answered 3 queries"],
        )
        unread = copy.deepcopy(report(uncached_verified=False, uncached_violations=["shard counters not read"]))
        unread["shard_nodes"][1]["query_cache_hits_delta"] = None
        mixed_builds = report(same_build_on_every_node=False)
        old_nodes = report(coordinator={"endpoint": "<host-0>:4320", "version": "1.3.0", "git_sha": "e" * 40,
                                        "query_cache_enabled": 0})
        cases = {
            "a shard cache answered queries": (dict(data=cached), "answered 3 queries"),
            "a shard counter was not read": (dict(data=unread), "not shown to be uncached"),
            "nodes on different builds": (dict(data=mixed_builds), "same_build_on_every_node"),
            "nodes built from another commit": (dict(data=old_nodes), "built from commit " + "e" * 40),
            "client built from another commit": (dict(data=report(), git=("d" * 40, False)), "harness checkout"),
            "client without an invocation block": (dict(data=report(invocation=None)), "no invocation block"),
            "server binary not hashed": (dict(data=report(), server=False), "no --server-binary"),
        }
        for label, (kwargs, reason) in cases.items():
            with self.subTest(label), tempfile.TemporaryDirectory() as tmp:
                data = kwargs.pop("data")
                prov = self.provenance(data, tmp, **kwargs)
                self.assertTrue(any(reason in p for p in prov["problems"]), prov["problems"])
                self.assertEqual(prov["binaries"], [])
                errors = "\n".join(self.schema_errors(prov))
                self.assertIn("$.provenance.binaries: needs at least 1 items", errors)
                self.assertIn("$.provenance.build_profile: expected string", errors)
        with tempfile.TemporaryDirectory() as tmp:
            prov = self.provenance(unread, tmp)
        # A counter the client could not read is never recorded as zero hits.
        self.assertEqual(prov["result_cache_hits"]["shard_1"], {})
        self.assertIn("$.provenance.result_cache_hits.shard_1: needs at least 1 entries",
                      self.schema_errors(prov))

    def test_main_writes_the_report_with_its_provenance(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "report.json"
            src.write_text(json.dumps(report()), encoding="utf-8")
            server = Path(tmp) / "trajectdb"
            server.write_bytes(b"server binary")
            out = Path(tmp) / "results" / "20261216" / "n2d-standard-32.json"
            argv = ["--report", str(src), "--server-binary", str(server),
                    "--process", f"coordinator={COORDINATOR_CMD}", "--process", f"shard0={SHARD0_CMD}",
                    "--out-json", str(out)]
            with mock.patch.object(rp.cp, "git_state", return_value=(SHA, False)), \
                    mock.patch.object(rp.cp, "host_facts", return_value=dict(HOST)):
                rc = rp.main(argv)
            written = json.loads(out.read_text(encoding="utf-8"))
            with mock.patch.object(rp.cp, "git_state", return_value=(SHA, False)), \
                    mock.patch.object(rp.cp, "host_facts", return_value=dict(HOST)):
                refused = rp.main(["--report", str(src), "--out-json", str(Path(tmp) / "other.json")])
        self.assertEqual(rc, 0)
        self.assertEqual(written["invocation"], INVOCATION)
        self.assertEqual(written["total_queries"], 53_025)
        self.assertEqual([b["role"] for b in written["provenance"]["binaries"]],
                         ["multinode_cluster_bench", "trajectdb_server"])
        self.assertEqual(self.schema_errors(written["provenance"]), [])
        self.assertIn("--server-binary", written["provenance"]["argv"]["record_provenance"])
        self.assertNotIn("10.0.0.", json.dumps(written))
        # Without --server-binary: written, but refused.
        self.assertEqual(refused, 1)


if __name__ == "__main__":
    unittest.main()
