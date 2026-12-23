#!/usr/bin/env python3
"""Write the size and checksum manifest for one release target.

For each packaged binary the manifest records the binary's size and SHA-256, its archive's name,
size and SHA-256, the output of `file -b` when `file` is installed, and the linkage read from the
binary itself: `dynamic` (an ELF file with a PT_INTERP program header, or a Mach-O file),
`static-pie` (ELF with PT_DYNAMIC but no PT_INTERP), `static` (ELF with neither) or `unknown`.
It exits with status 2, and writes nothing, when a file is missing or empty.

    python3 scripts/release_artifacts_manifest.py \\
      --tag v1.2.3 --target x86_64-unknown-linux-gnu --platform linux-amd64 \\
      --entry trajectdb dist-full/trajectdb trajectdb-v1.2.3-linux-amd64.tar.gz \\
      --entry trajectdb-edge dist-edge/trajectdb-edge trajectdb-edge-v1.2.3-linux-amd64.tar.gz \\
      --out artifacts-linux-amd64.json

`scripts/gen_release_size_line.py` prints the installation guide's size sentence from the
manifests of all platforms of one release. Standard library only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import struct
import subprocess
import sys
from pathlib import Path
from typing import Any

PT_DYNAMIC = 2
PT_INTERP = 3
MACHO_MAGICS = {
    b"\xfe\xed\xfa\xce",
    b"\xce\xfa\xed\xfe",
    b"\xfe\xed\xfa\xcf",
    b"\xcf\xfa\xed\xfe",
    b"\xca\xfe\xba\xbe",
}


class ManifestError(ValueError):
    """A listed file is missing, empty or unreadable."""


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def elf_program_header_types(data: bytes) -> list[int] | None:
    """Return the p_type of every ELF program header, or None when `data` is not ELF."""
    if len(data) < 52 or data[:4] != b"\x7fELF":
        return None
    elf_class, elf_data = data[4], data[5]
    if elf_class not in (1, 2) or elf_data not in (1, 2):
        return None
    order = "<" if elf_data == 1 else ">"
    if elf_class == 2:
        if len(data) < 64:
            return None
        (phoff,) = struct.unpack_from(order + "Q", data, 0x20)
        phentsize, phnum = struct.unpack_from(order + "HH", data, 0x36)
    else:
        (phoff,) = struct.unpack_from(order + "I", data, 0x1C)
        phentsize, phnum = struct.unpack_from(order + "HH", data, 0x2A)
    types = []
    for i in range(phnum):
        start = phoff + i * phentsize
        if phentsize < 4 or start + phentsize > len(data):
            return None
        (p_type,) = struct.unpack_from(order + "I", data, start)
        types.append(p_type)
    return types


def linkage_of(path: Path) -> str:
    with path.open("rb") as f:
        head = f.read(4)
        if head in MACHO_MAGICS:
            return "dynamic"
        if head != b"\x7fELF":
            return "unknown"
        f.seek(0)
        data = f.read()
    types = elf_program_header_types(data)
    if types is None:
        return "unknown"
    if PT_INTERP in types:
        return "dynamic"
    if PT_DYNAMIC in types:
        return "static-pie"
    return "static"


def file_description(path: Path) -> str | None:
    if shutil.which("file") is None:
        return None
    res = subprocess.run(["file", "-b", str(path)], capture_output=True, text=True, check=False, timeout=60)
    if res.returncode != 0:
        return None
    return res.stdout.strip() or None


def sized_file(path: Path, role: str) -> int:
    if not path.is_file():
        raise ManifestError(f"{role} {path} does not exist")
    size = path.stat().st_size
    if size <= 0:
        raise ManifestError(f"{role} {path} is empty")
    return size


def manifest_entry(name: str, binary: Path, archive: Path) -> dict[str, Any]:
    binary_bytes = sized_file(binary, "binary")
    archive_bytes = sized_file(archive, "archive")
    return {
        "name": name,
        "binary_bytes": binary_bytes,
        "binary_sha256": sha256_of(binary),
        "linkage": linkage_of(binary),
        "file": file_description(binary),
        "archive": archive.name,
        "archive_bytes": archive_bytes,
        "archive_sha256": sha256_of(archive),
    }


def build_manifest(tag: str, target: str, platform: str, entries: list[tuple[str, Path, Path]]) -> dict[str, Any]:
    if not entries:
        raise ManifestError("no --entry given")
    return {
        "tag": tag,
        "target": target,
        "platform": platform,
        "artifacts": [manifest_entry(name, binary, archive) for name, binary, archive in entries],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Write the size and checksum manifest for one release target.")
    ap.add_argument("--tag", required=True)
    ap.add_argument("--target", required=True, help="Rust target triple")
    ap.add_argument("--platform", required=True, help="Platform name used in archive names")
    ap.add_argument(
        "--entry",
        nargs=3,
        action="append",
        metavar=("NAME", "BINARY", "ARCHIVE"),
        help="A packaged binary and its archive (repeatable)",
    )
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args(argv)
    entries = [(name, Path(binary), Path(archive)) for name, binary, archive in args.entry or []]
    try:
        manifest = build_manifest(args.tag, args.target, args.platform, entries)
    except (ManifestError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    args.out.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    for entry in manifest["artifacts"]:
        print(
            f"{entry['name']}: binary {entry['binary_bytes']} bytes ({entry['linkage']}), "
            f"{entry['archive']} {entry['archive_bytes']} bytes"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
