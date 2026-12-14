"""Run with TRAJECTDB_BINARY set to exercise restart and corruption over HTTP."""

import json
import os
import unittest
from pathlib import Path
from unittest.mock import patch

import bench_lossless_codecs as bench


class PublishedResultsTests(unittest.TestCase):
    def test_balanced_measurements(self):
        directory = Path(__file__).resolve().parent
        docs = directory.parents[1] / "docs"
        result = json.loads((directory / "codec_benchmark_results.json").read_text())
        self.assertEqual(result["profile"], "balanced")
        self.assertEqual(result["stats_telemetry"]["compression_profile"], "balanced")
        images = [x for x in result["items"] if x["kind"] == "image"]
        self.assertEqual(len(images), 7)
        for image in images:
            prefix = "fd01_td01_" if image["is_delta"] else "ti01_"
            self.assertIn(image["codec"], {prefix + c for c in ("raw", "rle", "lz4_fast", "zstd")})
        for doc in ("architecture/lossless-compression.md", "benchmarks/real-world-benchmarks.md"):
            lines = (docs / doc).read_text().splitlines()
            for item in sorted(result["items"], key=lambda x: x["kind"] != "image"):
                codec = item.get("codec") or item["media_format"]
                row = (
                    f"| {item['label']} | `{codec}` | `{item['raw_bytes']:,} B` | "
                    f"`{item['stored_bytes']:,} B` | `{item['ratio']:.2f}×` |"
                )
                self.assertTrue(row in lines, f"{doc} differs from the result for {item['label']}")
        sdk = (docs / "getting-started/sdks-and-ingestion.md").read_text()
        response = next(line for line in sdk.splitlines() if line.startswith('# -> {"codec":'))
        example = json.loads(response.removeprefix("# -> "))
        for key in ("codec", "is_delta", "raw_bytes", "stored_bytes"):
            self.assertEqual(example[key], images[0][key])
        self.assertEqual(example["compression_ratio"], images[0]["ratio"])


class IntegrityTests(unittest.TestCase):
    def test_named_and_positional_rows(self):
        for row in ({"healthy": True, "corruptions": 0}, [True, 1, 0, 34, 0]):
            self.assertEqual(bench.check_integrity({"rows": [row]}), row)

    def test_requires_both_fields(self):
        for row in (
            {"healthy": False, "corruptions": 0},
            {"healthy": True, "corruptions": 1},
            {"healthy": True},
            [True, 1, 0, 34, 1],
            [False, 1, 0, 34, 0],
            [True],
        ):
            with self.subTest(row=row), self.assertRaisesRegex(AssertionError, "VERIFY INTEGRITY"):
                bench.check_integrity({"rows": [row]})


@unittest.skipUnless(os.environ.get("TRAJECTDB_BINARY"), "requires a built trajectdb binary")
class RestartTests(unittest.TestCase):
    def setUp(self):
        binary = patch.object(bench, "BINARY", Path(os.environ["TRAJECTDB_BINARY"]).resolve())
        binary.start()
        self.addCleanup(binary.stop)

    def test_clean_restart(self):
        result = bench.run_benchmark()
        self.assertEqual(len(result["items"]), 12)
        reference = json.loads(Path(__file__).with_name("codec_benchmark_results.json").read_text())

        def image_sizes(run):
            return [(x["label"], x["codec"], x["stored_bytes"]) for x in run["items"] if x["kind"] == "image"]

        self.assertEqual(image_sizes(result), image_sizes(reference))

    def test_corrupt_segment_before_restart(self):
        start_server = bench.start_server
        starts = 0

        def start(data_dir, *args, **kwargs):
            nonlocal starts
            starts += 1
            if starts == 2:
                segment = next((data_dir / "segments").glob("*.tseg"))
                with segment.open("r+b") as handle:
                    offset = segment.stat().st_size // 2
                    handle.seek(offset)
                    byte = handle.read(1)[0]
                    handle.seek(offset)
                    handle.write(bytes([byte ^ 1]))
            return start_server(data_dir, *args, **kwargs)

        with patch.object(bench, "start_server", start):
            with self.assertRaisesRegex(AssertionError, "VERIFY INTEGRITY"):
                bench.run_benchmark()
        self.assertEqual(starts, 2)
