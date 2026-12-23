"""Storage accounting tests use a private fixture, with no Parquet download."""

import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

# The dataset runner bootstraps PyArrow at import. Storage accounting needs no Arrow.
with patch.dict(sys.modules, {"pyarrow": MagicMock(), "pyarrow.parquet": MagicMock()}):
    from bench_real_world_datasets import collect_storage_report


class StorageAccounting(unittest.TestCase):
    def test_non_wal_footprint_and_source_denominator(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, size in {
                "segments/1.tseg": 42, "segments/1.tidx": 250, "chunks/pack": 81,
                "segments/other": 7, "indexes/subdir/graph": 20, "eval_lsm/1": 5,
                "catalog": 10, "wal/1": 1000, "wal_archive/2": 2000,
            }.items():
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(bytes(size))
            report = collect_storage_report(root, 200, 1234, 2000, 10)
            self.assertEqual(report["total_persistent_bytes"], 415)
            self.assertEqual(report["source_file_bytes"], 200)
            self.assertEqual(report["persistent_over_source_file_x"], 415 / 200)
            (root / "segments/1.tidx").unlink()
            report = collect_storage_report(root, 200, 1234, 2000, 10)
            self.assertEqual(report["total_persistent_bytes"], 165)
            self.assertEqual(report["persistent_over_source_file_x"], 165 / 200)


if __name__ == "__main__":
    unittest.main()
