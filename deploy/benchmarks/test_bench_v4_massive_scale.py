"""Regression checks for the Suite 5a Iceberg export path in bench_v4_massive_scale.py.

Run: python3 -m unittest deploy/benchmarks/test_bench_v4_massive_scale.py
"""

import importlib.util
import inspect
import tempfile
import unittest
from pathlib import Path

# Load the module by file path so the test runs from any working directory.
_spec = importlib.util.spec_from_file_location(
    "bench_v4", Path(__file__).with_name("bench_v4_massive_scale.py")
)
bench = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bench)


class IcebergExportSandboxTests(unittest.TestCase):
    def test_export_target_is_inside_the_default_export_directory(self):
        # The server confines local Iceberg exports to <data_dir>/exports unless it is started
        # with --copy-allowed-dir, which the benchmark does not pass.
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "db"
            target = bench.iceberg_export_dir(data_dir)
            sandbox = (data_dir / "exports").resolve()
            self.assertEqual(target.parent.resolve(), sandbox)
            self.assertNotIn("..", target.parts)
            self.assertFalse(target.name.startswith("."))

    def test_suite_exports_through_the_sandboxed_target(self):
        # The committed run stopped with HTTP 400 because the suite exported to tmp/iceberg_out,
        # next to the data directory instead of inside its exports directory.
        source = inspect.getsource(bench.bench_suite_1_and_2_one_million_spans)
        self.assertIn('iceberg_export_dir(tmp / "db")', source)
        self.assertNotIn('tmp / "iceberg_out"', source)


if __name__ == "__main__":
    unittest.main()
