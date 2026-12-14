"""Regression checks for Suite 3 storage denominators and gzip direction."""

import json
import unittest
from pathlib import Path

import bench_v4_massive_scale as bench


class MerkleStorageTests(unittest.TestCase):
    def test_larger_smaller_and_equal(self):
        self.assertEqual(bench.gzip_comparison(0.25), "4.00x larger than gzip-6")
        self.assertEqual(bench.gzip_comparison(1), "same size as gzip-6")
        self.assertEqual(bench.gzip_comparison(2), "2.00x smaller than gzip-6")

    def test_committed_sizes_and_ratios(self):
        data = json.loads(Path(__file__).with_name("latest_v4_results.json").read_text())
        suite = data["suite_3_merkle_100k"]
        self.assertEqual(suite["spans"], 100_000)
        self.assertAlmostEqual(suite["vs_gzip_x"], suite["gzip_mb"] / suite["tdb_storage_mb"])
        self.assertAlmostEqual(suite["vs_raw_x"], suite["raw_mb"] / suite["tdb_storage_mb"])
        self.assertIn("raw_over_total_disk_x", suite)
        self.assertAlmostEqual(suite["raw_over_total_disk_x"], suite["raw_mb"] / suite["total_disk_mb"])
        self.assertAlmostEqual(suite["gzip_over_total_disk_x"], suite["gzip_mb"] / suite["total_disk_mb"])
        by_entry = suite["disk_bytes_by_entry"]
        self.assertEqual(sum(by_entry.values()), suite["total_disk_bytes"])
        self.assertEqual(suite["total_disk_mb"] * 2**20, suite["total_disk_bytes"])
        self.assertEqual(suite["tdb_storage_mb"] * 2**20, by_entry["segments"] + by_entry["chunks"])
        self.assertGreater(suite["merkle_logical_over_physical_x"], 0)
