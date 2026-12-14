"""Regression tests for check_tpch_parity.py cache-drop handling.

Run from the repository root:

    python3 -m unittest benchmarks/tpch/test_check_tpch_parity.py -v

DuckDB is not needed: `main()` imports it lazily, and the test that calls
`main()` substitutes a stub module.
"""
import argparse
import importlib.util
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

_SPEC = importlib.util.spec_from_file_location(
    "check_tpch_parity", Path(__file__).with_name("check_tpch_parity.py")
)
cp = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(cp)


class CacheDropFailsClosed(unittest.TestCase):
    def test_failed_drop_raises(self):
        with mock.patch.object(cp, "drop_os_caches", return_value=False):
            with self.assertRaises(cp.CacheDropError):
                cp.require_cache_drop()

    def test_successful_drop_passes(self):
        with mock.patch.object(cp, "drop_os_caches", return_value=True) as drop:
            cp.require_cache_drop()
        drop.assert_called_once_with()

    def test_main_stops_before_loading_when_drop_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            tdb_json = Path(tmp) / "tdb.json"
            tdb_json.write_text(json.dumps({"queries": []}), encoding="utf-8")
            out_json = Path(tmp) / "out.json"
            argv = [
                "check_tpch_parity.py",
                "--tdb-json", str(tdb_json),
                "--parquet-dir", tmp,
                "--out-json", str(out_json),
                "--bench-duckdb",
                "--drop-os-caches",
            ]
            stub = types.ModuleType("duckdb")
            stub.__version__ = "stub"
            with mock.patch.dict(sys.modules, {"duckdb": stub}), \
                    mock.patch.object(sys, "argv", argv), \
                    mock.patch.object(cp, "drop_os_caches", return_value=False), \
                    mock.patch.object(cp, "load_duckdb_from_parquet") as load:
                rc = cp.main()
            self.assertEqual(rc, 2)
            load.assert_not_called()
            self.assertFalse(out_json.exists())


class RunConfigRecorded(unittest.TestCase):
    def test_records_drop_settings_and_tpch_bench_config(self):
        args = argparse.Namespace(drop_os_caches=True, bench_duckdb=True, tries=3)
        tdb = {"config": {"drop_os_caches": True, "tries": 3}}
        cfg = cp.build_run_config(tdb, args, 23)
        self.assertIs(cfg["drop_os_caches"], True)
        self.assertEqual(cfg["duckdb_os_cache_drops_succeeded"], 23)
        self.assertIs(cfg["bench_duckdb"], True)
        self.assertEqual(cfg["duckdb_tries"], 3)
        self.assertEqual(cfg["trajectdb"], {"drop_os_caches": True, "tries": 3})

    def test_records_explicit_false_when_not_requested(self):
        args = argparse.Namespace(drop_os_caches=False, bench_duckdb=False, tries=3)
        cfg = cp.build_run_config({}, args, 0)
        self.assertIs(cfg["drop_os_caches"], False)
        self.assertEqual(cfg["duckdb_os_cache_drops_succeeded"], 0)
        self.assertEqual(cfg["duckdb_tries"], 1)
        self.assertIsNone(cfg["trajectdb"])


if __name__ == "__main__":
    unittest.main()
