"""Check native embedded close using a sparse file in a disposable work tree."""
from pathlib import Path
import os
import tempfile
import unittest

import trajectdb


class EmbeddedLimitTest(unittest.TestCase):
    @unittest.skipUnless(os.name == "posix" and os.environ.get("TRAJECTDB_LIB"), "set TRAJECTDB_LIB to the local cdylib")
    def test_oversized_close_keeps_recovery_data(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "sample.tdb"
            def open_db():
                return trajectdb.EmbeddedTrajectDb(str(path), lib_path=os.environ["TRAJECTDB_LIB"])

            with open_db() as db:
                db.ingest_span({"trace_id": f"{1:032x}", "name": "first"})
            original = path.read_bytes()
            db = open_db()
            db.ingest_span({"trace_id": f"{2:032x}", "name": "second"})
            work, = path.parent.glob(".sample.tdb.work.*")
            sparse = work / "filler.bin"
            with sparse.open("wb") as out:
                out.truncate(33 << 29)
            with self.assertRaisesRegex(trajectdb.TrajectEmbeddedError, "16 GiB"):
                db.save()
            self.assertEqual(path.read_bytes(), original)
            with self.assertRaisesRegex(trajectdb.TrajectEmbeddedError, "16 GiB") as raised:
                db.close()
            self.assertIn(str(work), str(raised.exception))
            self.assertTrue(sparse.is_file())
            self.assertEqual(path.read_bytes(), original)
            sparse.unlink()
            with open_db() as recovered:
                self.assertEqual(recovered.query("SELECT name FROM spans")["row_count"], 2)
            with open_db() as reopened:
                self.assertEqual(reopened.query("SELECT name FROM spans")["row_count"], 2)


if __name__ == "__main__":
    unittest.main()
