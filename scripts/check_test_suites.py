#!/usr/bin/env python3
"""Verify that every tests/*.rs integration test is registered in Cargo.toml or a suite harness."""

from __future__ import annotations

import glob
import os
import re
import sys


def main() -> int:
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    cargo_toml_path = os.path.join(repo_root, "Cargo.toml")
    tests_dir = os.path.join(repo_root, "tests")

    with open(cargo_toml_path, "r", encoding="utf-8") as f:
        cargo_toml = f.read()

    if not re.search(r"^\s*autotests\s*=\s*false\s*$", cargo_toml, re.M):
        print("FAIL: Cargo.toml must set `autotests = false` when using grouped test suites.", file=sys.stderr)
        return 1

    # Parse explicit [[test]] paths from Cargo.toml
    test_blocks = re.findall(r"\[\[test\]\](.*?)(?=\n\[|\Z)", cargo_toml, re.S)
    cargo_test_paths: set[str] = set()
    for block in test_blocks:
        m_path = re.search(r'^\s*path\s*=\s*"([^"]+)"', block, re.M)
        if m_path:
            cargo_test_paths.add(os.path.normpath(m_path.group(1)))

    all_top_rs = {
        os.path.basename(p) for p in glob.glob(os.path.join(tests_dir, "*.rs"))
    }
    suite_files = sorted(f for f in all_top_rs if f.startswith("suite_"))
    if not suite_files:
        print("FAIL: no tests/suite_*.rs harness files found.", file=sys.stderr)
        return 1

    errors: list[str] = []

    # Every suite_*.rs must be registered as a [[test]] target in Cargo.toml
    for sf in suite_files:
        rel = os.path.normpath(os.path.join("tests", sf))
        if rel not in cargo_test_paths:
            errors.append(f"Suite harness {rel} is missing a [[test]] entry in Cargo.toml")

    # Standalone [[test]] targets (non-suite tests/*.rs explicitly listed in Cargo.toml)
    standalone_files: set[str] = set()
    for rel in cargo_test_paths:
        if os.path.dirname(rel) == "tests":
            base = os.path.basename(rel)
            if not base.startswith("suite_"):
                standalone_files.add(base)
                if base not in all_top_rs:
                    errors.append(f"Cargo.toml [[test]] path {rel} does not exist")

    # Parse #[path = "..."] inclusions in each suite_*.rs
    included_by: dict[str, list[str]] = {}
    for sf in suite_files:
        with open(os.path.join(tests_dir, sf), "r", encoding="utf-8") as f:
            text = f.read()
        for m in re.finditer(r'#\[path\s*=\s*"([^"]+)"\]\s*mod\s+([A-Za-z0-9_]+)\s*;', text):
            rel_inc = m.group(1)
            target_path = os.path.normpath(os.path.join(tests_dir, rel_inc))
            if not os.path.isfile(target_path):
                errors.append(f"tests/{sf}: #[path = \"{rel_inc}\"] points to missing file")
                continue
            # Only track top-level tests/*.rs inclusions (ignore support/ helper modules)
            if os.path.dirname(rel_inc) == "":
                included_by.setdefault(rel_inc, []).append(sf)

    # Check every non-suite, non-standalone tests/*.rs is included exactly once
    expected_grouped = sorted(all_top_rs - set(suite_files) - standalone_files)
    for fname in expected_grouped:
        owners = included_by.get(fname, [])
        if len(owners) == 0:
            errors.append(
                f"Orphaned integration test tests/{fname}: register it in one tests/suite_*.rs "
                f"(or add a standalone [[test]] entry in Cargo.toml if process isolation is required)"
            )
        elif len(owners) > 1:
            errors.append(f"Duplicate registration of tests/{fname} in suites: {owners}")

        # Grouped modules must not retain crate-level #![cfg(...)] inner attributes
        with open(os.path.join(tests_dir, fname), "r", encoding="utf-8") as f:
            for lineno, line in enumerate(f, 1):
                if re.match(r"^\s*#!\[cfg\(", line):
                    errors.append(
                        f"tests/{fname}:{lineno}: hoist inner {line.strip()} to #[cfg(...)] on its mod declaration in {owners}"
                    )

    # Standalone files must not also be included in any suite
    for fname in sorted(standalone_files):
        if fname in included_by:
            errors.append(
                f"tests/{fname} is both a standalone [[test]] in Cargo.toml and included in {included_by[fname]}"
            )

    if errors:
        for err in errors:
            print(f"FAIL: {err}", file=sys.stderr)
        return 1

    print(
        f"OK: {len(expected_grouped)} grouped tests across {len(suite_files)} suites + "
        f"{len(standalone_files)} standalone [[test]] targets = "
        f"{len(expected_grouped) + len(standalone_files)} integration test files verified "
        f"({len(suite_files) + len(standalone_files)} total [[test]] binaries)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
