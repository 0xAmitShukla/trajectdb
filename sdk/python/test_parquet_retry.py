"""Exercise streaming retries and publication failures without network access."""
import http.client
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from trajectdb import TrajectClient, TrajectHttpError, _KeepAlivePool

BODY = b"PAR1" + bytes(range(256)) * 768 + b"PAR1"
OLD = b"previous valid export"


def connection(mode="ok"):
    conn = Mock(spec=http.client.HTTPConnection)
    response = conn.getresponse.return_value
    response.status = {"bad_sql": 400, "redirect": 302}.get(mode, 200)
    response.getheaders.return_value = [("Content-Length", str(len(BODY)))]
    if mode == "reset":
        response.read.side_effect = [BODY[:65536], ConnectionResetError()]
    elif mode == "short":
        response.read.side_effect = [BODY[:65536], b""]
    else:
        response.read.side_effect = io.BytesIO(BODY).read
    return conn


class ParquetRetryTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dst = Path(tmp.name) / "export.parquet"
        self.client = TrajectClient("http://127.0.0.1:1", max_retries=1, backoff_base_secs=0)
        self.addCleanup(self.client.close)

    def export(self, *attempts):
        with patch.object(_KeepAlivePool, "acquire", side_effect=[connection(mode) for mode in attempts]):
            self.assertEqual(self.client.export_parquet("SELECT 1", out_path=str(self.dst)), b"")

    def assert_file(self, expected):
        self.assertEqual(list(self.dst.parent.iterdir()), [self.dst])
        self.assertEqual(self.dst.stat().st_size, len(expected))
        self.assertEqual(self.dst.read_bytes(), expected)

    def test_clean_new_file_and_replacement(self):
        self.export("ok")
        self.assert_file(BODY)
        self.dst.write_bytes(OLD)
        self.export("ok")
        self.assert_file(BODY)

    def test_published_file_mode_follows_destination_or_umask(self):
        self.export("ok")
        umask = os.umask(0)
        os.umask(umask)
        self.assertEqual(self.dst.stat().st_mode & 0o777, 0o666 & ~umask)
        self.dst.chmod(0o640)
        self.export("ok")
        self.assertEqual(self.dst.stat().st_mode & 0o777, 0o640)

    def test_retry_restarts_at_offset_zero(self):
        self.export("reset", "ok")
        self.assert_file(BODY)

    def test_exhausted_attempts_leave_prior_export(self):
        self.dst.write_bytes(OLD)
        with self.assertRaises(ConnectionResetError):
            self.export("reset", "reset")
        self.assert_file(OLD)

    def test_unexpected_eof_is_not_success(self):
        self.dst.write_bytes(OLD)
        with self.assertRaises(http.client.IncompleteRead):
            self.export("short", "short")
        self.assert_file(OLD)

    def test_unsuccessful_http_response_preserves_file(self):
        self.dst.write_bytes(OLD)
        for mode in ("bad_sql", "redirect"):
            with self.subTest(mode=mode):
                with self.assertRaises(TrajectHttpError):
                    self.export(mode)
                self.assert_file(OLD)

    def test_failed_replace_leaves_old_file_and_removes_temp(self):
        self.dst.write_bytes(OLD)
        with patch("os.replace", side_effect=PermissionError()), self.assertRaises(PermissionError):
            self.export("ok")
        self.assert_file(OLD)


if __name__ == "__main__":
    unittest.main()
