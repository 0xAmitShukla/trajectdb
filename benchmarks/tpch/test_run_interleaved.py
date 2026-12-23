"""Tests for benchmarks/tpch/run_interleaved.py (standard library only; DuckDB is stubbed).

Run from the repository root:

    python3 -I benchmarks/tpch/test_run_interleaved.py -v
"""
import argparse
import hashlib
import importlib.util
import io
import json
import sys
import tempfile
import types
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

_SPEC = importlib.util.spec_from_file_location(
    "run_interleaved", Path(__file__).with_name("run_interleaved.py")
)
ri = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(ri)

_JITTER = (-1.0, -0.5, 0.0, 0.5, 1.0)


def _tdb_report(qnum, runs, sql=None, rows=None, row_count=1, q11_fraction=None, open_ms=12.0):
    q = {
        "index": qnum,
        "id": f"Q{qnum:02d}",
        "sql": sql or f"SELECT {qnum}",
        "status": "OK",
        "runs_ms": list(runs),
        "row_count": row_count,
    }
    if rows is not None:
        q["rows"] = rows
    if q11_fraction is not None:
        q["q11_fraction"] = q11_fraction
    return {
        "completed": True,
        "query_cache_hits": 0,
        "scale_factor": 10.0,
        "open_ms": open_ms,
        "config": {"drop_os_caches": True, "cache_clear_mode": "per_query"},
        "queries": [q],
    }


def _duck_out(runs, rows=None, digest="d0", row_count=1):
    out = {"connect_ms": 3.0, "runs_ms": list(runs), "row_count": row_count, "result_digest": digest}
    if rows is not None:
        out["rows"] = rows
    return out


class Orchestration(unittest.TestCase):
    def test_first_engine_alternates_by_round_and_each_trial_is_a_new_process(self):
        seen_sql = []

        def tdb(r, q):
            return _tdb_report(q, [10.0 + r, 5.0, 5.0])

        def duck(r, q, sql):
            seen_sql.append((r, q, sql))
            return _duck_out([20.0 + r, 9.0, 9.0])

        drops = []
        data, events = ri.run_rounds([1, 6], 4, tdb, duck, lambda: drops.append(1))
        self.assertEqual(
            events,
            [
                (0, 1, "trajectdb"), (0, 1, "duckdb"), (0, 6, "trajectdb"), (0, 6, "duckdb"),
                (1, 1, "duckdb"), (1, 1, "trajectdb"), (1, 6, "duckdb"), (1, 6, "trajectdb"),
                (2, 1, "trajectdb"), (2, 1, "duckdb"), (2, 6, "trajectdb"), (2, 6, "duckdb"),
                (3, 1, "duckdb"), (3, 1, "trajectdb"), (3, 6, "duckdb"), (3, 6, "trajectdb"),
            ],
        )
        # The page cache is dropped before every trial process of both engines.
        self.assertEqual(len(drops), len(events))
        # DuckDB runs the SQL that TrajectDB ran in round 0, even in rounds where it goes first.
        self.assertEqual({sql for _, q, sql in seen_sql if q == 6}, {"SELECT 6"})
        self.assertEqual(len(data[1]["trajectdb"]), 4)
        self.assertEqual(len(data[1]["duckdb"]), 4)
        self.assertEqual(ri.first_engine(0), "trajectdb")
        self.assertEqual(ri.first_engine(1), "duckdb")

    def test_sql_change_between_rounds_is_rejected(self):
        def tdb(r, q):
            return _tdb_report(q, [1.0, 1.0], sql="SELECT old" if r == 0 else "SELECT new")

        with self.assertRaises(ValueError):
            ri.run_rounds([11], 3, tdb, lambda r, q, sql: _duck_out([1.0, 1.0]))

    def test_tpch_bench_command_runs_one_query_per_process(self):
        args = argparse.Namespace(
            tpch_bench=Path("/b/tpch_bench"), data_dir=Path("/d"), tries=3, sf=10.0, drop_os_caches=True
        )
        cmd = ri.tdb_command(args, 6, Path("/o/r.json"), save_rows=True)
        self.assertEqual(cmd[:2], ["/b/tpch_bench", "--skip-load"])
        for pair in (["--queries", "6"], ["--tries", "3"], ["--sf", "10.0"], ["--out-json", "/o/r.json"]):
            i = cmd.index(pair[0])
            self.assertEqual(cmd[i:i + 2], pair)
        self.assertIn("--clear-cache-per-query", cmd)
        self.assertIn("--drop-os-caches", cmd)
        self.assertNotIn("--no-rows", cmd)
        self.assertIn("--no-rows", ri.tdb_command(args, 6, Path("/o/r.json"), save_rows=False))
        args.drop_os_caches = False
        args.sf = None
        cmd = ri.tdb_command(args, 6, Path("/o/r.json"), save_rows=True)
        self.assertNotIn("--drop-os-caches", cmd)
        self.assertNotIn("--sf", cmd)

    def test_duckdb_command_starts_this_file_as_a_worker(self):
        args = argparse.Namespace(python=Path("/usr/bin/python3"), duckdb_db=Path("/t/x.duckdb"), tries=4, drop_os_caches=True)
        cmd = ri.duck_command(args, Path("/t/q01.sql"), save_rows=True)
        self.assertEqual(cmd[0], "/usr/bin/python3")
        self.assertTrue(cmd[1].endswith("run_interleaved.py"))
        self.assertEqual(cmd[2], "duckdb-worker")
        self.assertIn("--drop-os-caches", cmd)
        self.assertIn("--rows", cmd)
        self.assertNotIn("--rows", ri.duck_command(args, Path("/t/q01.sql"), save_rows=False))

    def test_query_selection(self):
        self.assertEqual(ri.parse_queries("1-3,6,Q14"), [1, 2, 3, 6, 14])
        self.assertEqual(ri.parse_queries("22,1"), [1, 22])
        for bad in ("0", "23", "5-2", "", "x"):
            with self.assertRaises(ValueError, msg=bad):
                ri.parse_queries(bad)


class TrialReports(unittest.TestCase):
    def _write(self, tmp, payload):
        p = Path(tmp) / "r.json"
        p.write_text(json.dumps(payload), encoding="utf-8")
        return p

    def test_report_is_checked_before_its_times_are_used(self):
        with tempfile.TemporaryDirectory() as tmp:
            good = _tdb_report(6, [1.0, 2.0, 3.0])
            self.assertEqual(ri.read_tdb_report(self._write(tmp, good), 6, 3), good)
            bad_cases = []
            hits = json.loads(json.dumps(good))
            hits["query_cache_hits"] = 2
            bad_cases.append(hits)
            failed = json.loads(json.dumps(good))
            failed["queries"][0]["status"] = "ERROR"
            bad_cases.append(failed)
            short = json.loads(json.dumps(good))
            short["queries"][0]["runs_ms"] = [1.0]
            bad_cases.append(short)
            other = _tdb_report(7, [1.0, 2.0, 3.0])
            bad_cases.append(other)
            partial = json.loads(json.dumps(good))
            partial["completed"] = False
            bad_cases.append(partial)
            for payload in bad_cases:
                with self.assertRaises(ri.TrialError, msg=json.dumps(payload)):
                    ri.read_tdb_report(self._write(tmp, payload), 6, 3)

    def test_duckdb_output_needs_every_try(self):
        out = ri.parse_duck_output("noise\n" + json.dumps(_duck_out([1.0, 2.0, 3.0])) + "\n", 3)
        self.assertEqual(out["runs_ms"], [1.0, 2.0, 3.0])
        for text in ("", "not json", json.dumps(_duck_out([1.0]))):
            with self.assertRaises(ri.TrialError):
                ri.parse_duck_output(text, 3)


def _entry(qnum, rounds, t_center, d_center, rows=([1, 2.5],), duck_rows=None, digests=None,
           duck_counts=None, tdb_counts=None, **kw):
    """Trials of both engines for one query: `rounds` processes of 3 tries each."""
    tdb = []
    duck = []
    for r in range(rounds):
        j = _JITTER[r % len(_JITTER)]
        tdb.append(_tdb_report(
            qnum,
            [t_center * 3 + j, t_center + j, t_center - j],
            rows=[list(x) for x in rows] if r == 0 else None,
            row_count=(tdb_counts[r] if tdb_counts else 1),
            **kw,
        ))
        duck.append(_duck_out(
            [d_center * 3 + j, d_center + j, d_center - j],
            rows=[list(x) for x in (duck_rows or rows)] if r == 0 else None,
            digest=(digests[r] if digests else "same"),
            row_count=(duck_counts[r] if duck_counts else 1),
        ))
    return {"sql": f"SELECT {qnum}", "trajectdb": tdb, "duckdb": duck}


class Report(unittest.TestCase):
    def test_cold_and_hot_samples_and_verdicts(self):
        rec, verdict, row = ri.query_record(1, _entry(1, 5, 50.0, 100.0), 10.0, 5)
        t, d = rec["trajectdb"], rec["duckdb_2_0_1"]
        # One cold sample per round (first try of each process), the later tries are hot.
        self.assertEqual(len(t["cold_trials_ms"]), 5)
        self.assertEqual(len(t["hot_ms"]), 10)
        self.assertEqual(len(d["cold_trials_ms"]), 5)
        self.assertEqual(t["cold_ms"], 150.0)
        self.assertEqual(d["hot_min_ms"], 99.0)
        self.assertEqual(t["parity"], "PASS")
        self.assertEqual(t["startup_ms"], [12.0] * 5)
        self.assertEqual(d["startup_ms"], [3.0] * 5)
        self.assertEqual(rec["first_engine_by_round"], ["trajectdb", "duckdb", "trajectdb", "duckdb", "trajectdb"])
        self.assertEqual(verdict["hot"]["verdict"], "win")
        self.assertEqual(verdict["cold"]["verdict"], "win")
        self.assertEqual(row[0], "Q01")
        self.assertTrue(row[1])
        self.assertEqual(row[2]["cold"], (t["cold_trials_ms"], d["cold_trials_ms"]))

    def test_too_few_rounds_give_no_cold_verdict(self):
        _, verdict, _ = ri.query_record(1, _entry(1, 3, 50.0, 100.0), 10.0, 5)
        self.assertEqual(verdict["cold"]["verdict"], "insufficient_samples")
        self.assertEqual(verdict["hot"]["verdict"], "win")

    def test_result_change_between_rounds_fails_parity(self):
        # A row count that changes between rounds fails parity, for either engine.
        for kw in ({"duck_counts": [1, 1, 2, 1, 1]}, {"tdb_counts": [1, 1, 1, 3, 1]}):
            rec, verdict, row = ri.query_record(3, _entry(3, 5, 50.0, 100.0, **kw), 10.0, 5)
            self.assertEqual(rec["trajectdb"]["parity"], "FAIL", kw)
            self.assertIn("row count changed between rounds", rec["trajectdb"]["parity_note"])
            self.assertEqual(verdict["hot"]["verdict"], "invalid")
            self.assertFalse(row[1])
        # A DuckDB digest that changes (the last bit of a float sum) is recorded, not a failure.
        rec, verdict, row = ri.query_record(3, _entry(3, 5, 50.0, 100.0, digests=["a", "a", "b", "a", "a"]), 10.0, 5)
        self.assertEqual(rec["trajectdb"]["parity"], "PASS")
        self.assertIs(rec["duckdb_2_0_1"]["result_digest_stable"], False)
        self.assertEqual(verdict["hot"]["verdict"], "win")
        self.assertTrue(row[1])
        rec, _, _ = ri.query_record(3, _entry(3, 5, 50.0, 100.0), 10.0, 5)
        self.assertIs(rec["duckdb_2_0_1"]["result_digest_stable"], True)

    def test_different_results_fail_parity(self):
        entry = _entry(3, 5, 50.0, 100.0, duck_rows=([1, 9.5],))
        rec, verdict, _ = ri.query_record(3, entry, 10.0, 5)
        self.assertEqual(rec["trajectdb"]["parity"], "FAIL")
        self.assertEqual(verdict["cold"]["verdict"], "invalid")

    def test_q11_at_the_sf1_fraction_is_invalid(self):
        entry = _entry(11, 5, 50.0, 100.0, q11_fraction=0.0001)
        rec, verdict, row = ri.query_record(11, entry, 10.0, 5)
        self.assertFalse(rec["q11_fraction_valid"])
        self.assertEqual(verdict["hot"]["verdict"], "invalid")
        self.assertFalse(row[1])
        ok = _entry(11, 5, 50.0, 100.0, q11_fraction=0.00001)
        rec, verdict, _ = ri.query_record(11, ok, 10.0, 5)
        self.assertTrue(rec["q11_fraction_valid"])
        self.assertEqual(verdict["hot"]["verdict"], "win")

    def test_statistics_record_interleaving_and_protocol_records_restarts(self):
        v = {"hot": {"verdict": "win"}, "cold": {"verdict": "tie"}}
        stats = ri.interleaved_statistics([v, v], min_samples=5, rounds=5, tries=3)
        self.assertIs(stats["engines_interleaved"], True)
        self.assertIn("5 x 2", stats["hot_samples"])
        self.assertEqual(stats["duckdb_cold_trials"], 5)
        self.assertEqual(stats["trajectdb_cold_trials"], 5)
        self.assertTrue(stats["claims"]["cold"]["undefeated_supported"])
        prov = {"protocol": {
            "trajectdb": {"restart_before_cold": False, "os_cache_drop": True, "internal_caches_cleared": ["block_cache"]},
            "duckdb": {"restart_before_cold": False, "os_cache_drop": True, "internal_caches_cleared": ["buffer_pool"]},
        }}
        ri.interleaved_protocol(prov, True)
        self.assertEqual(
            prov["protocol"]["trajectdb"],
            {"restart_before_cold": True, "os_cache_drop": True, "internal_caches_cleared": ["block_cache"]},
        )
        self.assertEqual(
            prov["protocol"]["duckdb"],
            {"restart_before_cold": True, "os_cache_drop": True, "internal_caches_cleared": ["buffer_pool"]},
        )

    def test_tables_generator_reads_the_report(self):
        gen_spec = importlib.util.spec_from_file_location(
            "gen_tpch_tables", Path(__file__).resolve().parents[2] / "scripts" / "gen_tpch_tables.py"
        )
        gen = importlib.util.module_from_spec(gen_spec)
        gen_spec.loader.exec_module(gen)
        rec, _, _ = ri.query_record(1, _entry(1, 5, 50.0, 100.0), 10.0, 5)
        text = gen.build_tables({"scale_factor": 10.0, "queries": [rec]})
        self.assertIn("| Q01 | 1 | PASS | 49.00 | 99.00 | 2.020x | win | 150.00 | 300.00 | 2.000x | win |", text)

    def test_sums_leave_out_invalid_queries_for_both_engines(self):
        good, _, _ = ri.query_record(1, _entry(1, 5, 50.0, 100.0), 10.0, 5)
        q11, _, _ = ri.query_record(11, _entry(11, 5, 50.0, 100.0, q11_fraction=0.0001), 10.0, 5)
        bad, _, _ = ri.query_record(3, _entry(3, 5, 50.0, 100.0, duck_rows=([1, 9.5],)), 10.0, 5)
        records = [good, q11, bad]
        # The same rule as scripts/gen_tpch_tables.py: a Q11 at the SF1 fraction and a query that
        # failed parity are left out of both engines' sums and geometric means.
        self.assertEqual(ri.invalid_query_ids(records), ["Q11", "Q03"])
        for side in ("trajectdb", "duckdb_2_0_1"):
            summary = ri.summary_of(records, side)
            self.assertEqual(summary["queries_in_sums"], 1, side)
            self.assertEqual(summary["hot_min_sum_ms"], good[side]["hot_min_ms"], side)
            self.assertEqual(summary["cold_median_sum_ms"], good[side]["cold_ms"], side)
            self.assertAlmostEqual(summary["hot_min_geomean_ms"], good[side]["hot_min_ms"], places=3, msg=side)


class _StubCursor:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return self._rows


class _StubConnection:
    def __init__(self, log):
        self._log = log

    def execute(self, sql):
        self._log.append(sql)
        return _StubCursor([(1, 2.5)])

    def close(self):
        self._log.append("close")


class DuckdbWorker(unittest.TestCase):
    def test_worker_times_every_try_on_one_connection(self):
        with tempfile.TemporaryDirectory() as tmp:
            sql_file = Path(tmp) / "q.sql"
            sql_file.write_text("SELECT 1", encoding="utf-8")
            log = []
            connects = []
            stub = types.ModuleType("duckdb")
            stub.__version__ = "stub"

            def connect(path, read_only=False):
                connects.append((path, read_only))
                return _StubConnection(log)

            stub.connect = connect
            buf = io.StringIO()
            with mock.patch.dict(sys.modules, {"duckdb": stub}), \
                    mock.patch.object(ri.cp, "require_cache_drop") as drop, \
                    redirect_stdout(buf):
                rc = ri.main(["duckdb-worker", "--db", str(Path(tmp) / "x.duckdb"), "--sql-file", str(sql_file),
                              "--tries", "3", "--drop-os-caches", "--rows"])
            self.assertEqual(rc, 0)
            drop.assert_called_once_with()
            out = json.loads(buf.getvalue().strip().splitlines()[-1])
        self.assertEqual(len(out["runs_ms"]), 3)
        self.assertEqual(out["rows"], [[1, 2.5]])
        self.assertEqual(out["row_count"], 1)
        self.assertEqual(out["result_digest"], ri.cp.rows_digest([[1, 2.5]]))
        self.assertEqual(connects, [(str(Path(tmp) / "x.duckdb"), True)])
        self.assertEqual(log, ["SELECT 1", "SELECT 1", "SELECT 1", "close"])

    def test_worker_stops_when_the_cache_drop_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            sql_file = Path(tmp) / "q.sql"
            sql_file.write_text("SELECT 1", encoding="utf-8")
            log = []
            stub = types.ModuleType("duckdb")
            stub.__version__ = "stub"
            stub.connect = lambda *_a, **_k: _StubConnection(log)
            with mock.patch.dict(sys.modules, {"duckdb": stub}), \
                    mock.patch.object(ri.cp, "drop_os_caches", return_value=False), \
                    redirect_stdout(io.StringIO()):
                rc = ri.main(["duckdb-worker", "--db", "x", "--sql-file", str(sql_file), "--tries", "3",
                              "--drop-os-caches"])
        self.assertEqual(rc, 2)
        self.assertEqual(log, ["close"])


_ROOT = Path(__file__).resolve().parents[2]
_HOST = {
    "cpu_model": "Neoverse-V2", "nproc": 16, "mem_total_kib": 65_000_000,
    "kernel": "6.8.0", "machine_type": "c4a-standard-16", "zone": "europe-west3-a",
}
_INVOCATION = {
    "argv": ["tpch_bench", "--data-dir", "~/tpch"], "binary_name": "tpch_bench",
    "binary_sha256": "ab" * 32, "git_sha": "c" * 40, "build_profile": "release opt-level 3",
    "debug_assertions": False,
}


def _docs_gate():
    """scripts/check_docs_site.py, whose schema check validates committed result files."""
    scripts = _ROOT / "scripts"
    if str(scripts) not in sys.path:
        sys.path.insert(0, str(scripts))
    spec = importlib.util.spec_from_file_location("check_docs_site", scripts / "check_docs_site.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _SettingsConnection:
    def execute(self, sql):
        return _StubCursor([("4",)] if "current_setting" in sql else [])

    def close(self):
        pass


class _FakeTrials:
    """Stands in for `_run`. A `tpch_bench` trial writes the one-query report the real binary
    writes, with its `invocation` block; a DuckDB trial prints its result line. Both engines return
    the same rows, and TrajectDB takes half DuckDB's time on every try. Q11 runs at the SF1
    fraction, so it is invalid at SF10."""

    def __init__(self):
        self.calls = []

    def __call__(self, cmd, what):
        self.calls.append(what)
        jitter = _JITTER[len(self.calls) % len(_JITTER)]
        tries = int(cmd[cmd.index("--tries") + 1])
        if "duckdb-worker" in cmd:
            out = _duck_out([300.0 + jitter] + [100.0 + jitter] * (tries - 1))
            if "--rows" in cmd:
                out["rows"] = [[1, 2.5]]
            return types.SimpleNamespace(returncode=0, stdout="log line\n" + json.dumps(out) + "\n", stderr="")
        qnum = int(cmd[cmd.index("--queries") + 1])
        report = _tdb_report(
            qnum,
            [150.0 + jitter] + [50.0 + jitter] * (tries - 1),
            rows=None if "--no-rows" in cmd else [[1, 2.5]],
            q11_fraction=0.0001 if qnum == 11 else None,
        )
        report["invocation"] = dict(_INVOCATION)
        Path(cmd[cmd.index("--out-json") + 1]).write_text(json.dumps(report), encoding="utf-8")
        return types.SimpleNamespace(returncode=0, stdout="", stderr="")


class Main(unittest.TestCase):
    def test_main_writes_a_report_that_passes_the_results_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pq = root / "pq"
            for tbl in ri.cp.TPCH_TABLES:
                (pq / tbl).mkdir(parents=True)
                (pq / tbl / "part-0.parquet").write_bytes(tbl.encode())
            out_json = root / "out.json"
            argv = [
                "--tpch-bench", str(root / "tpch_bench"), "--data-dir", str(root / "tdb"),
                "--parquet-dir", str(pq), "--out-json", str(out_json),
                "--sf", "10", "--rounds", "5", "--tries", "3", "--queries", "1,11",
            ]
            stub = types.ModuleType("duckdb")
            stub.__version__ = "stub"
            stub.connect = lambda *_a, **_k: _SettingsConnection()
            trials = _FakeTrials()
            # The harness checkout is at the commit the binary records; the host is described.
            with mock.patch.dict(sys.modules, {"duckdb": stub}), \
                    mock.patch.object(ri, "_run", trials), \
                    mock.patch.object(ri.cp, "load_duckdb_from_parquet", return_value=(1.5, 4096)), \
                    mock.patch.object(ri.cp, "git_state", return_value=("c" * 40, False)), \
                    mock.patch.object(ri.cp, "host_facts", return_value=dict(_HOST)), \
                    redirect_stdout(io.StringIO()):
                rc = ri.main(argv)
            self.assertEqual(rc, 0)
            report = json.loads(out_json.read_text(encoding="utf-8"))
            first_trial = root / "out_runs" / "round00_q01.json"
            first_sha = hashlib.sha256(first_trial.read_bytes()).hexdigest()
            self.assertEqual(len(list((root / "out_runs").glob("round*_q*.json"))), 10)
        # 5 rounds x 2 queries x 2 engines, one process each.
        self.assertEqual(len(trials.calls), 20)
        schema = json.loads((_ROOT / "benchmarks/schema/bench_result_v2.json").read_text(encoding="utf-8"))
        self.assertEqual(list(_docs_gate().schema_errors(report, schema)), [])
        self.assertEqual(sorted(report["significance"]), ["cold", "hot"])

        prov = report["provenance"]
        # The driver's own command line is recorded under its own name, not the checker's.
        self.assertNotIn("check_tpch_parity", prov["argv"])
        recorded = prov["argv"]["run_interleaved"]
        self.assertTrue(recorded[0].endswith("run_interleaved.py"), recorded)
        self.assertEqual(recorded[recorded.index("--rounds") + 1], "5")
        self.assertEqual(prov["argv"]["duckdb_trial"][2], "duckdb-worker")
        self.assertEqual(prov["argv"]["tpch_bench"], _INVOCATION["argv"])
        self.assertIn({"name": "tpch_bench_json", "sha256": first_sha}, prov["datasets"])
        self.assertIs(prov["protocol"]["trajectdb"]["restart_before_cold"], True)
        self.assertIs(prov["protocol"]["duckdb"]["restart_before_cold"], True)

        # Q11 ran at the SF1 fraction: it is reported but left out of both engines' sums.
        summary = report["summary"]
        self.assertEqual(summary["invalid_queries_excluded"], ["Q11"])
        q01 = next(q for q in report["queries"] if q["id"] == "Q01")
        for side, key in (("trajectdb", "trajectdb"), ("duckdb_2_0_1_same_vm", "duckdb_2_0_1")):
            self.assertEqual(summary[side]["queries_in_sums"], 1, side)
            self.assertEqual(summary[side]["hot_min_sum_ms"], q01[key]["hot_min_ms"], side)
            self.assertEqual(summary[side]["cold_median_sum_ms"], q01[key]["cold_ms"], side)
        self.assertEqual(summary["trajectdb"]["queries_passed"], 2)


class TrialReportLocation(unittest.TestCase):
    def test_trial_reports_never_go_under_a_results_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for inside in (
                "benchmarks/tpch/results",
                "benchmarks/tpch/results/20261216/c4a-standard-16_runs",
                "benchmarks/searchbench/results/20261216/c4a-standard-16/runs",
            ):
                self.assertIsNotNone(ri.runs_dir_problem(root / inside), inside)
            for outside in ("out_runs", "benchmarks/tpch/c4a_runs", "results/20261216/x_runs", "benchmarks/results/x"):
                self.assertIsNone(ri.runs_dir_problem(root / outside), outside)

            # A report written into a results directory would put its default trial-report
            # directory beside it; the driver stops before any trial or directory is created.
            day = root / "benchmarks/tpch/results/20261216"
            base = ["--tpch-bench", "tb", "--data-dir", "d", "--parquet-dir", "p",
                    "--out-json", str(day / "c4a-standard-16.json")]
            for extra in ([], ["--runs-dir", str(day / "runs")]):
                err = io.StringIO()
                with mock.patch.object(ri, "_run", side_effect=AssertionError("no trial may run")), \
                        redirect_stderr(err):
                    rc = ri.main(base + extra)
                self.assertEqual(rc, 2, extra)
                self.assertIn("--runs-dir", err.getvalue())
                self.assertFalse(day.exists(), extra)


if __name__ == "__main__":
    unittest.main()
