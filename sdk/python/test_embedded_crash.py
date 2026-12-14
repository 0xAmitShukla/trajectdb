"""Verify an unsaved embedded write survives SIGKILL and recovers on Python reopen."""
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import unittest

import trajectdb


def _find_lib():
    if os.environ.get("TRAJECTDB_LIB"):
        return os.environ["TRAJECTDB_LIB"]
    repo = Path(__file__).resolve().parents[2]
    names = ("libtrajectdb.so", "libtrajectdb.dylib", "trajectdb.dll")
    for profile in ("release", "debug"):
        for name in names:
            cand = repo / "target" / profile / name
            if cand.is_file():
                return str(cand)
    return None


def child(path):
    lib = _find_lib()
    db = trajectdb.open(path, lib_path=lib)
    try:
        trajectdb.open(path, lib_path=lib)
    except trajectdb.TrajectEmbeddedError as exc:
        if "already locked" not in str(exc):
            raise
    else:
        raise AssertionError("duplicate open succeeded")
    report = db.ingest_span({"trace_id": f"{1:032x}", "name": "before_exit"})
    if report.get("ingested") != 1:
        raise AssertionError(report)
    print("ACK", flush=True)
    sys.stdin.readline()


class EmbeddedCrash(unittest.TestCase):
    @unittest.skipUnless(_find_lib(), "build libtrajectdb or set TRAJECTDB_LIB")
    def test_unsaved_write_survives_process_termination(self):
        lib = _find_lib()
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "a.tdb")
            with subprocess.Popen(
                [sys.executable, __file__, "--child", path],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            ) as proc:
                try:
                    self.assertEqual(proc.stdout.readline().strip(), "ACK")
                    with self.assertRaisesRegex(trajectdb.TrajectEmbeddedError, "already locked"):
                        trajectdb.open(path, lib_path=lib)
                finally:
                    proc.kill()
                    proc.wait(timeout=30)
            with trajectdb.open(path, lib_path=lib) as db:
                rows = db.query("SELECT name FROM spans")["rows"]
                self.assertEqual(rows, [{"name": "before_exit"}])
            self.assertEqual(list(Path(tmp).glob(".a.tdb.work.*")), [])


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--child":
        child(sys.argv[2])
    else:
        unittest.main()
