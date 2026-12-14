"""Cursor coverage across storage paths using a fresh loopback server per test."""

from importlib.util import find_spec
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest
from unittest.mock import Mock

from trajectdb import TorchTrajectoryDataset, TrajectClient

SQL = "SELECT start_ns, span_id, trace_id, name FROM spans"
T0 = 1700000000000000000


def span(trace, sid=1, offset=0):
    return dict(trace_id=f"{trace:032x}", span_id=f"{sid:016x}", start_ns=T0 + offset, name=f"item-{trace}")


def key(row):
    return row["start_ns"], row["span_id"], row["trace_id"]


class CursorUnitTest(unittest.TestCase):
    def test_identical_keys_on_both_sides_of_boundary_raise(self):
        client = Mock()
        client.query.return_value = {"columns": ["start_ns", "span_id", "trace_id"],
                                     "rows": [span(1), span(1)]}
        with self.assertRaisesRegex(ValueError, "unique"):
            list(TorchTrajectoryDataset(client, SQL, page_size=1))

    def test_custom_keys_lookahead_detects_non_unique_pair(self):
        client = Mock()
        client.query.return_value = {"columns": ["t", "id"], "rows": [[1, "a"], [1, "a"]]}
        with self.assertRaisesRegex(ValueError, "unique"):
            list(TorchTrajectoryDataset(client, "SELECT t, id FROM events", page_size=1,
                                        keyset_time_col="t", keyset_id_col="id"))

    def test_explicit_limit_and_group_are_single_queries(self):
        for sql in ("SELECT name FROM spans LIMIT 1", "SELECT name FROM spans GROUP BY name"):
            client = Mock()
            client.query.return_value = {"columns": ["name"], "rows": [["test"]]}
            self.assertEqual(list(TorchTrajectoryDataset(client, sql)), [{"name": "test"}])
            client.query.assert_called_once_with(sql)

    def test_string_cursor_literal_doubles_quotes_only(self):
        client = Mock()
        client.query.side_effect = [{"columns": ["t", "id"], "rows": [[1, "a\\b'c"], [2, "z"]]},
                                    {"columns": ["t", "id"], "rows": [[2, "z"]]}]
        rows = list(TorchTrajectoryDataset(client, "SELECT t, id FROM events",
                                           keyset_columns=("t", "id"), page_size=1))
        self.assertEqual(rows, [{"t": 1, "id": "a\\b'c"}, {"t": 2, "id": "z"}])
        self.assertIn("id > 'a\\b''c'", client.query.call_args_list[1].args[0])


class TrajectoryPagingTest(unittest.TestCase):
    def setUp(self):
        repo = Path(__file__).resolve().parents[2]
        binary = Path(os.environ.get("TRAJECTDB_BIN", repo / "target/release/trajectdb"))
        if not binary.is_file():
            binary = repo / "target/debug/trajectdb"
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            address = f"127.0.0.1:{sock.getsockname()[1]}"
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        proc = subprocess.Popen([binary, "serve", "--data", tmp.name, "--bind", address,
                                 "--workers", "4", "--drain-secs", "0"],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(proc.wait, timeout=10)
        self.addCleanup(proc.terminate)
        self.client = TrajectClient(f"http://{address}", max_retries=0)
        self.addCleanup(self.client.close)
        for _ in range(200):
            try:
                self.client.health()
                return
            except OSError:
                time.sleep(.05)
        self.fail("local server did not start")

    def test_tied_spans(self):
        self.client.ingest_spans([span(11), span(10)])
        for size in (2, 1):
            rows = list(TorchTrajectoryDataset(self.client, SQL, page_size=size))
            self.assertEqual([key(x) for x in rows], [key(span(10)), key(span(11))])
        self.client.ingest_spans([span(12)])
        rows = list(TorchTrajectoryDataset(self.client, SQL, page_size=2))
        self.assertEqual([key(x) for x in rows], [key(span(10)), key(span(11)), key(span(12))])

    def test_duplicate_live_keys_are_rejected_when_visible(self):
        self.client.ingest_spans([span(1), span(1)])
        rows = self.client.query(SQL)["rows"]
        data = TorchTrajectoryDataset(self.client, SQL, page_size=1)
        # Some deployments enable read-time LWW and expose one logical row.
        if len(rows) == 1:
            self.assertEqual(list(data), rows)
        else:
            self.assertEqual(len(rows), 2)
            with self.assertRaisesRegex(ValueError, "unique"):
                list(data)

    def test_distinct_span_ids_retain_the_previous_order(self):
        fixture = [span(10 - sid, sid) for sid in range(5, 0, -1)]
        self.client.ingest_spans(fixture)
        data = TorchTrajectoryDataset(self.client, SQL, page_size=1)
        self.assertEqual(list(map(key, data)), sorted(map(key, fixture)))

    def test_missing_trace_projection_reports_the_required_column(self):
        self.client.ingest_spans([span(10), span(11)])
        with self.assertRaisesRegex(ValueError, "trace_id"):
            list(TorchTrajectoryDataset(self.client, "SELECT start_ns, span_id, name FROM spans", page_size=1))

    def test_mixed_spans_before_and_after_flush(self):
        fixture = [span(4), span(2), span(6), span(5, 4, 1), span(1, 3), span(3, 2, -1)]
        self.client.ingest_spans(fixture)
        for mode in ("memory", "flushed", "mixed"):
            if mode == "flushed":
                self.client.flush()
            if mode == "mixed":
                fixture.append(span(7))
                self.client.ingest_spans([fixture[-1]])
            expected = sorted(map(key, fixture))
            count = self.client.query("SELECT count() AS n FROM spans")["rows"][0]["n"]
            for size in range(1, 6):
                with self.subTest(size=size, mode=mode):
                    rows = list(TorchTrajectoryDataset(self.client, SQL, page_size=size))
                    self.assertEqual(len(rows), count)
                    self.assertEqual(list(map(key, rows)), expected)
                    self.assertEqual(len({(r["trace_id"], r["span_id"]) for r in rows}), count)

    def test_custom_tuple_and_existing_where(self):
        self.client.query("CREATE TABLE events (t Int64, id String, seq Int64) ENGINE = MergeTree ORDER BY seq")
        self.client.query("INSERT INTO events VALUES (1,'a',2), (1,'a',1), (2,'b',3), (9,'z',4)")
        data = TorchTrajectoryDataset(self.client, "SELECT t, id, seq FROM events WHERE t = 1 OR t = 2",
                                      keyset_columns=("t", "id", "seq"), page_size=1,
                                      transform=lambda r: r["seq"])
        self.assertEqual(list(data), [1, 2, 3])

    @unittest.skipUnless(find_spec("pyarrow"), "optional PyArrow unavailable")
    def test_arrow_preserves_ties(self):
        self.client.ingest_spans([span(10), span(11)])
        rows = list(TorchTrajectoryDataset(self.client, SQL, use_arrow=True))
        self.assertEqual(sorted(map(key, rows)), [key(span(10)), key(span(11))])


if __name__ == "__main__":
    unittest.main()
