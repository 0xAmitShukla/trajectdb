"""Tests for scripts/release_artifacts_manifest.py and scripts/gen_release_size_line.py.

Run from the repository root:

    python3 scripts/test_release_artifacts_manifest.py -v

tests/release_artifacts_manifest.rs runs this file in the Rust suite. Standard library only.
"""

import contextlib
import hashlib
import importlib.util
import io
import json
import struct
import tempfile
import unittest
from pathlib import Path
from unittest import mock


def _load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(f"{name}.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ram = _load("release_artifacts_manifest")
gsl = _load("gen_release_size_line")

PT_LOAD, PT_DYNAMIC, PT_INTERP, PT_PHDR = 1, 2, 3, 6


def elf64_le(types):
    header = bytearray(64)
    header[0:4] = b"\x7fELF"
    header[4], header[5], header[6] = 2, 1, 1
    struct.pack_into("<Q", header, 0x20, 64)
    struct.pack_into("<HH", header, 0x36, 56, len(types))
    return bytes(header) + b"".join(struct.pack("<I", t) + bytes(52) for t in types)


def elf32_be(types):
    header = bytearray(52)
    header[0:4] = b"\x7fELF"
    header[4], header[5], header[6] = 1, 2, 1
    struct.pack_into(">I", header, 0x1C, 52)
    struct.pack_into(">HH", header, 0x2A, 32, len(types))
    return bytes(header) + b"".join(struct.pack(">I", t) + bytes(28) for t in types)


class Linkage(unittest.TestCase):
    def _linkage(self, data):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "bin"
            p.write_bytes(data)
            return ram.linkage_of(p)

    def test_linkage_comes_from_the_program_headers(self):
        self.assertEqual(self._linkage(elf64_le([PT_PHDR, PT_INTERP, PT_LOAD, PT_DYNAMIC])), "dynamic")
        self.assertEqual(self._linkage(elf64_le([PT_PHDR, PT_LOAD, PT_DYNAMIC])), "static-pie")
        self.assertEqual(self._linkage(elf64_le([PT_LOAD, PT_LOAD])), "static")
        self.assertEqual(self._linkage(elf32_be([PT_INTERP, PT_LOAD])), "dynamic")
        self.assertEqual(self._linkage(elf32_be([PT_LOAD])), "static")

    def test_macho_is_dynamic_and_other_files_are_unknown(self):
        self.assertEqual(self._linkage(b"\xcf\xfa\xed\xfe" + bytes(60)), "dynamic")
        self.assertEqual(self._linkage(b"#!/bin/sh\necho hi\n"), "unknown")
        truncated = elf64_le([PT_INTERP])[:80]
        self.assertEqual(self._linkage(truncated), "unknown")


class Manifest(unittest.TestCase):
    def _files(self, tmp, binary=b"binary-bytes", archive=b"archive-bytes!"):
        b = Path(tmp) / "trajectdb"
        a = Path(tmp) / "trajectdb-v1.2.3-linux-amd64.tar.gz"
        b.write_bytes(binary)
        a.write_bytes(archive)
        return b, a

    def test_records_sizes_checksums_and_linkage(self):
        with tempfile.TemporaryDirectory() as tmp:
            b, a = self._files(tmp, binary=elf64_le([PT_INTERP, PT_LOAD]))
            with mock.patch.object(ram, "file_description", return_value="ELF 64-bit LSB pie executable"):
                m = ram.build_manifest("v1.2.3", "x86_64-unknown-linux-gnu", "linux-amd64", [("trajectdb", b, a)])
            entry = m["artifacts"][0]
            self.assertEqual(
                (m["tag"], m["target"], m["platform"]),
                ("v1.2.3", "x86_64-unknown-linux-gnu", "linux-amd64"),
            )
            self.assertEqual(entry["name"], "trajectdb")
            self.assertEqual(entry["binary_bytes"], len(b.read_bytes()))
            self.assertEqual(entry["binary_sha256"], hashlib.sha256(b.read_bytes()).hexdigest())
            self.assertEqual(entry["linkage"], "dynamic")
            self.assertEqual(entry["file"], "ELF 64-bit LSB pie executable")
            self.assertEqual(entry["archive"], a.name)
            self.assertEqual(entry["archive_bytes"], len(b"archive-bytes!"))
            self.assertEqual(entry["archive_sha256"], hashlib.sha256(b"archive-bytes!").hexdigest())

    def test_main_writes_the_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            b, a = self._files(tmp)
            out = Path(tmp) / "artifacts-linux-amd64.json"
            argv = [
                "--tag", "v1.2.3", "--target", "x86_64-unknown-linux-gnu", "--platform", "linux-amd64",
                "--entry", "trajectdb", str(b), str(a), "--out", str(out),
            ]
            with mock.patch.object(ram, "file_description", return_value=None):
                self.assertEqual(ram.main(argv), 0)
            data = json.loads(out.read_text(encoding="utf-8"))
            self.assertEqual([e["binary_bytes"] for e in data["artifacts"]], [len(b"binary-bytes")])
            self.assertEqual([e["archive_bytes"] for e in data["artifacts"]], [len(b"archive-bytes!")])

    def test_missing_or_empty_files_fail_and_write_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "artifacts.json"
            empty_bin, archive = self._files(tmp, binary=b"")
            base = ["--tag", "v1", "--target", "t", "--platform", "p", "--out", str(out)]
            cases = [
                base + ["--entry", "trajectdb", str(empty_bin), str(archive)],
                base + ["--entry", "trajectdb", str(archive), str(Path(tmp) / "missing.tar.gz")],
                base,
            ]
            for argv in cases:
                with mock.patch.object(ram, "file_description", return_value=None):
                    self.assertEqual(ram.main(argv), 2, argv)
                self.assertFalse(out.exists(), argv)


class SizeLine(unittest.TestCase):
    # (platform, target, binary bytes, archive bytes, first bytes of the binary)
    PLATFORMS = (
        ("linux-arm64", "aarch64-unknown-linux-gnu", 3000, 1300, elf64_le([PT_PHDR, PT_LOAD, PT_DYNAMIC])),
        ("darwin-arm64", "aarch64-apple-darwin", 2000, 1200, b"\xcf\xfa\xed\xfe"),
        ("linux-amd64", "x86_64-unknown-linux-gnu", 4000, 1400, elf64_le([PT_PHDR, PT_INTERP, PT_LOAD])),
    )

    def _manifests(self, tmp, tag="v1.2.3"):
        # The manifest writer produces the fixtures, so the renderer reads exactly what it writes.
        paths = []
        for platform, target, binary_len, archive_len, head in self.PLATFORMS:
            d = Path(tmp) / platform
            d.mkdir()
            b = d / "trajectdb"
            b.write_bytes(head + bytes(binary_len - len(head)))
            a = d / f"trajectdb-{tag}-{platform}.tar.gz"
            a.write_bytes(b"a" * archive_len)
            out = Path(tmp) / f"artifacts-{platform}.json"
            argv = [
                "--tag", tag, "--target", target, "--platform", platform,
                "--entry", "trajectdb", str(b), str(a), "--out", str(out),
            ]
            with mock.patch.object(ram, "file_description", return_value=None), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(ram.main(argv), 0, argv)
            paths.append(out)
        return paths

    def _run(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = gsl.main(argv)
        return code, out.getvalue(), err.getvalue()

    def test_size_line_reads_the_writer_manifests(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = self._manifests(tmp)
            code, out, err = self._run([str(p) for p in paths])
        self.assertEqual((code, err), (0, ""))
        self.assertEqual(
            out,
            "In release `v1.2.3`, the `trajectdb` binary is "
            "2,000 bytes on `darwin-arm64` (`dynamic` linkage, 1,200-byte archive), "
            "4,000 bytes on `linux-amd64` (`dynamic` linkage, 1,400-byte archive) and "
            "3,000 bytes on `linux-arm64` (`static-pie` linkage, 1,300-byte archive), "
            "as recorded in the release's `artifacts-<platform>.json` assets.\n",
        )

    def test_size_line_rejects_inconsistent_or_incomplete_manifests(self):
        with tempfile.TemporaryDirectory() as tmp:
            good = self._manifests(tmp)[0]
            base = json.loads(good.read_text(encoding="utf-8"))

            def variant(label, change):
                data = json.loads(json.dumps(base))
                change(data)
                path = Path(tmp) / f"{label}.json"
                path.write_text(json.dumps(data), encoding="utf-8")
                return str(path)

            not_json = Path(tmp) / "not-json.json"
            not_json.write_text("{", encoding="utf-8")
            cases = [
                [str(good), variant("other-tag", lambda d: d.update(tag="v1.2.4", platform="linux-riscv64"))],
                [str(good), str(good)],
                [variant("zero-binary", lambda d: d["artifacts"][0].update(binary_bytes=0))],
                [variant("no-archive-bytes", lambda d: d["artifacts"][0].pop("archive_bytes"))],
                [variant("text-size", lambda d: d["artifacts"][0].update(binary_bytes="3000"))],
                [variant("bad-linkage", lambda d: d["artifacts"][0].update(linkage="maybe"))],
                [variant("no-tag", lambda d: d.pop("tag"))],
                [variant("two-entries", lambda d: d["artifacts"].append(dict(d["artifacts"][0])))],
                ["--name", "trajectdb-edge", str(good)],
                [str(not_json)],
                [str(Path(tmp) / "missing.json")],
            ]
            for argv in cases:
                code, out, err = self._run(argv)
                self.assertEqual(code, 2, argv)
                self.assertEqual(out, "", argv)
                self.assertTrue(err.startswith("ERROR: "), (argv, err))


if __name__ == "__main__":
    unittest.main()
