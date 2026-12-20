#!/usr/bin/env python3
"""Print the installation guide's release size sentence from a release's size manifests.

Reads the `artifacts-<platform>.json` files that `scripts/release_artifacts_manifest.py` writes,
one per platform of a single release, and prints one Markdown sentence that gives, for each
platform, the size of the named binary, its linkage and the size of its archive, in exact bytes.
Platforms are listed in name order. Every manifest must have the same tag, each platform may
appear once, and each manifest must list exactly one artifact with the binary's name, with
positive sizes and a linkage the writer records. Otherwise the script exits with status 2 and
prints nothing on standard output.

    python3 scripts/gen_release_size_line.py \\
      artifacts-linux-amd64.json artifacts-linux-arm64.json artifacts-darwin-arm64.json

Standard library only.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

LINKAGES = ("dynamic", "static-pie", "static", "unknown")


class SizeLineError(ValueError):
    """A manifest is unreadable, inconsistent with the others or lacks a field the sentence needs."""


def positive_bytes(entry: dict[str, Any], key: str, where: str) -> int:
    value = entry.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise SizeLineError(f"{where}: {key} must be a positive integer, not {value!r}")
    return value


def platform_sizes(manifest: Any, name: str, where: str) -> tuple[str, str, int, str, int]:
    """Return (tag, platform, binary bytes, linkage, archive bytes) for `name` in one manifest."""
    if not isinstance(manifest, dict):
        raise SizeLineError(f"{where}: not a manifest object")
    tag, platform = manifest.get("tag"), manifest.get("platform")
    if not isinstance(tag, str) or not tag:
        raise SizeLineError(f"{where}: no tag")
    if not isinstance(platform, str) or not platform:
        raise SizeLineError(f"{where}: no platform")
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list):
        raise SizeLineError(f"{where}: no artifacts list")
    matches = [a for a in artifacts if isinstance(a, dict) and a.get("name") == name]
    if len(matches) != 1:
        raise SizeLineError(f"{where}: lists {len(matches)} artifacts named {name}, expected 1")
    entry = matches[0]
    linkage = entry.get("linkage")
    if linkage not in LINKAGES:
        raise SizeLineError(f"{where}: linkage {linkage!r} is not one of {', '.join(LINKAGES)}")
    return (
        tag,
        platform,
        positive_bytes(entry, "binary_bytes", where),
        linkage,
        positive_bytes(entry, "archive_bytes", where),
    )


def size_line(manifests: list[tuple[str, Any]], name: str = "trajectdb") -> str:
    """Render the sentence from (source, manifest) pairs of one release."""
    if not manifests:
        raise SizeLineError("no manifest given")
    rows = [platform_sizes(manifest, name, where) for where, manifest in manifests]
    tags = sorted({row[0] for row in rows})
    if len(tags) != 1:
        raise SizeLineError(f"manifests are for different tags: {', '.join(tags)}")
    platforms = [row[1] for row in rows]
    repeated = sorted({p for p in platforms if platforms.count(p) > 1})
    if repeated:
        raise SizeLineError(f"platform listed more than once: {', '.join(repeated)}")
    parts = [
        f"{binary:,} bytes on `{platform}` (`{linkage}` linkage, {archive:,}-byte archive)"
        for _, platform, binary, linkage, archive in sorted(rows, key=lambda row: row[1])
    ]
    listed = parts[0] if len(parts) == 1 else ", ".join(parts[:-1]) + " and " + parts[-1]
    return (
        f"In release `{tags[0]}`, the `{name}` binary is {listed}, as recorded in the "
        "release's `artifacts-<platform>.json` assets."
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Print the installation guide's release size sentence from size manifests."
    )
    ap.add_argument(
        "manifests",
        nargs="+",
        type=Path,
        help="artifacts-<platform>.json files of one release, one per platform",
    )
    ap.add_argument("--name", default="trajectdb", help="Binary to report (default: trajectdb)")
    args = ap.parse_args(argv)
    try:
        loaded = [(str(path), json.loads(path.read_text(encoding="utf-8"))) for path in args.manifests]
        line = size_line(loaded, args.name)
    except (OSError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    print(line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
