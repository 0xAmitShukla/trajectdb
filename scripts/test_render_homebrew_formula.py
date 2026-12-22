#!/usr/bin/env python3
"""Unit tests for scripts/render_homebrew_formula.py."""

from __future__ import annotations

import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import render_homebrew_formula as rhf  # noqa: E402

SAMPLE_SUMS = "\n".join(
    [
        f"{'a' * 64}  trajectdb-v1.13.0-darwin-arm64.tar.gz",
        f"{'b' * 64}  trajectdb-v1.13.0-linux-arm64.tar.gz",
        f"{'c' * 64}  trajectdb-v1.13.0-linux-amd64.tar.gz",
        f"{'d' * 64}  trajectdb-v1.13.0-windows-amd64.zip",
    ]
)


class RenderHomebrewFormulaTests(unittest.TestCase):
    def test_renders_all_platforms_and_version_check(self) -> None:
        sums = rhf.parse_sha256sums(SAMPLE_SUMS)
        formula = rhf.render_formula("v1.13.0", "future-agi/trajectdb", sums)
        self.assertIn('version "1.13.0"', formula)
        self.assertIn("depends_on arch: :arm64", formula)
        self.assertIn(f'sha256 "{"a" * 64}"', formula)
        self.assertIn(f'sha256 "{"b" * 64}"', formula)
        self.assertIn(f'sha256 "{"c" * 64}"', formula)
        self.assertIn('assert_equal "trajectdb 1.13.0"', formula)
        self.assertNotIn("windows-amd64", formula)

    def test_rejects_missing_platform(self) -> None:
        sums = rhf.parse_sha256sums(f"{'a' * 64}  trajectdb-v1.13.0-darwin-arm64.tar.gz\n")
        with self.assertRaises(ValueError):
            rhf.render_formula("v1.13.0", "future-agi/trajectdb", sums)

    def test_rejects_conflicting_checksums(self) -> None:
        bad = f"{'a' * 64}  trajectdb-v1.13.0-darwin-arm64.tar.gz\n{'f' * 64}  trajectdb-v1.13.0-darwin-arm64.tar.gz\n"
        with self.assertRaises(ValueError):
            rhf.parse_sha256sums(bad)

    def test_rejects_invalid_tag_or_repo(self) -> None:
        sums = rhf.parse_sha256sums(SAMPLE_SUMS)
        with self.assertRaises(ValueError):
            rhf.render_formula("1.13.0", "future-agi/trajectdb", sums)
        with self.assertRaises(ValueError):
            rhf.render_formula("v1.13.0", "bad/repo/extra", sums)

    def test_cli_writes_output_file(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sums_file = pathlib.Path(td) / "SHA256SUMS.txt"
            out_file = pathlib.Path(td) / "trajectdb.rb"
            sums_file.write_text(SAMPLE_SUMS + "\n", encoding="utf-8")
            rc = rhf.main(["--version", "1.13.0", "--sha256sums", str(sums_file), "--out", str(out_file)])
            self.assertEqual(rc, 0)
            self.assertIn('version "1.13.0"', out_file.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
