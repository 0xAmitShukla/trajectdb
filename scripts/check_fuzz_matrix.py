#!/usr/bin/env python3
"""Verify .github/workflows/fuzz.yml matrix targets match fuzz/fuzz_targets/*.rs."""

from __future__ import annotations

import pathlib
import sys
import yaml


def main() -> int:
    targets_dir = pathlib.Path("fuzz/fuzz_targets")
    workflow_path = pathlib.Path(".github/workflows/fuzz.yml")

    disk_targets = sorted(p.stem for p in targets_dir.glob("*.rs"))
    data = yaml.safe_load(workflow_path.read_text(encoding="utf-8"))
    matrix_targets = sorted(data["jobs"]["fuzz"]["strategy"]["matrix"]["target"])

    if disk_targets != matrix_targets:
        missing = sorted(set(disk_targets) - set(matrix_targets))
        extra = sorted(set(matrix_targets) - set(disk_targets))
        print(
            f"ERROR: fuzz.yml matrix mismatch! missing={missing} extra={extra}",
            file=sys.stderr,
        )
        return 1

    print(f"OK: fuzz.yml matrix matches all {len(disk_targets)} fuzz/fuzz_targets/*.rs")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
