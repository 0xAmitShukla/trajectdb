#!/usr/bin/env python3
"""Unit tests for UTC timestamp extraction, exact ns parsing, and shadow-diff timestamp parity.

ClickHouse prints `DateTime` / `DateTime64(N, 'Asia/Kolkata')` values as offset-less local wall
clock strings under its default `date_time_output_format=simple`. Without `session_timezone=UTC`
and `date_time_output_format=iso`, the migrator parses local wall-clock strings as UTC and shifts
every `start_ns` / `end_ns` by the zone offset (e.g. +19,800s for `Asia/Kolkata`).

Run with:
    python3 -m unittest discover -s deploy/migration -p 'test_clickhouse_utc_timestamps.py' -v
"""

import datetime as dt
import http.server
import importlib.util
import json
import sys
import threading
import unittest
import urllib.parse
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

HERE = Path(__file__).resolve().parent
MIGRATE_PY = HERE / "clickhouse_to_trajectdb.py"

spec = importlib.util.spec_from_file_location("clickhouse_to_trajectdb_utc_ts", MIGRATE_PY)
assert spec and spec.loader
mig = importlib.util.module_from_spec(spec)
sys.modules["clickhouse_to_trajectdb_utc_ts"] = mig
spec.loader.exec_module(mig)

_EPOCH_UTC = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
_DELTA_2026_01_02 = dt.datetime(2026, 1, 2, 0, 0, 0, tzinfo=dt.timezone.utc) - _EPOCH_UTC
BASE_SEC = _DELTA_2026_01_02.days * 86_400 + _DELTA_2026_01_02.seconds
BASE_NS = BASE_SEC * 1_000_000_000
IST_SHIFT_NS = 19_800 * 1_000_000_000


class RecordingClickHouseHandler(http.server.BaseHTTPRequestHandler):
    """Simulates a ClickHouse server with non-UTC local timezone (`Asia/Kolkata`).

    Returns unambiguous ISO-8601 UTC strings when `date_time_output_format=iso` and
    `session_timezone=UTC` are supplied, and offset-less `Asia/Kolkata` local text otherwise.
    """

    seen_requests: List[Tuple[Dict[str, List[str]], str]] = []

    def log_message(self, *args) -> None:
        pass

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length).decode("utf-8")
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        type(self).seen_requests.append((qs, body))

        is_iso_utc = (
            qs.get("date_time_output_format") == ["iso"]
            and qs.get("session_timezone") == ["UTC"]
        )
        if is_iso_utc:
            rows = [
                {
                    "id": "0000000000000001",
                    "trace_id": "00000000000000000000000000000001",
                    "kind_label": "DateTime",
                    "start_time": "2026-01-02T00:00:00Z",
                    "end_time": "2026-01-02T00:00:01Z",
                },
                {
                    "id": "0000000000000002",
                    "trace_id": "00000000000000000000000000000001",
                    "kind_label": "DateTime64(3)",
                    "start_time": "2026-01-02T00:00:00.123Z",
                    "end_time": "2026-01-02T00:00:01.456Z",
                },
                {
                    "id": "0000000000000003",
                    "trace_id": "00000000000000000000000000000001",
                    "kind_label": "DateTime64(9)",
                    "start_time": "2026-01-02T00:00:00.123456789Z",
                    "end_time": "2026-01-02T00:00:01.987654321Z",
                },
            ]
        else:
            rows = [
                {
                    "id": "0000000000000001",
                    "trace_id": "00000000000000000000000000000001",
                    "kind_label": "DateTime",
                    "start_time": "2026-01-02 05:30:00",
                    "end_time": "2026-01-02 05:30:01",
                },
                {
                    "id": "0000000000000002",
                    "trace_id": "00000000000000000000000000000001",
                    "kind_label": "DateTime64(3)",
                    "start_time": "2026-01-02 05:30:00.123",
                    "end_time": "2026-01-02 05:30:01.456",
                },
                {
                    "id": "0000000000000003",
                    "trace_id": "00000000000000000000000000000001",
                    "kind_label": "DateTime64(9)",
                    "start_time": "2026-01-02 05:30:00.123456789",
                    "end_time": "2026-01-02 05:30:01.987654321",
                },
            ]

        payload = ("\n".join(json.dumps(r) for r in rows) + "\n").encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


class MockNonUtcClickHouse:
    def __enter__(self) -> "MockNonUtcClickHouse":
        RecordingClickHouseHandler.seen_requests = []
        self.server = http.server.ThreadingHTTPServer(
            ("127.0.0.1", 0), RecordingClickHouseHandler
        )
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        return self

    def __exit__(self, *exc) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    @property
    def seen_requests(self) -> List[Tuple[Dict[str, List[str]], str]]:
        return RecordingClickHouseHandler.seen_requests


class TestClickHouseUtcQuerySettings(unittest.TestCase):
    def test_query_requests_utc_session_and_iso_output_format(self):
        with MockNonUtcClickHouse() as ch_srv:
            client = mig.ClickHouseClient(ch_srv.url, max_retries=1, timeout_secs=5.0)
            rows = client.query_json_each_row("SELECT * FROM spans")

        self.assertEqual(len(ch_srv.seen_requests), 1)
        qs, body = ch_srv.seen_requests[0]
        self.assertEqual(qs.get("session_timezone"), ["UTC"])
        self.assertEqual(qs.get("date_time_output_format"), ["iso"])
        self.assertIn("date_time_output_format='iso'", body)

        mapped = [mig.map_clickhouse_span(r) for r in rows]
        self.assertEqual(mapped[0]["start_ns"], BASE_NS)
        self.assertEqual(mapped[0]["end_ns"], BASE_NS + 1_000_000_000)
        self.assertEqual(mapped[1]["start_ns"], BASE_NS + 123_000_000)
        self.assertEqual(mapped[1]["end_ns"], BASE_NS + 1_456_000_000)
        self.assertEqual(mapped[2]["start_ns"], BASE_NS + 123_456_789)
        self.assertEqual(mapped[2]["end_ns"], BASE_NS + 1_987_654_321)


class TestParseTimestampToNs(unittest.TestCase):
    def test_iso_utc_and_non_utc_offsets_exact_ns(self):
        cases = [
            ("2026-01-02T00:00:00Z", BASE_NS),
            ("2026-01-02T00:00:00.123Z", BASE_NS + 123_000_000),
            ("2026-01-02T00:00:00.123456789Z", BASE_NS + 123_456_789),
            ("2026-01-02t00:00:00.123456789z", BASE_NS + 123_456_789),
            ("2026-01-02T05:30:00.123456789+05:30", BASE_NS + 123_456_789),
            ("2026-01-02T05:30:00.123456789+0530", BASE_NS + 123_456_789),
            ("2026-01-02T05:00:00+05", BASE_NS),
            ("2026-01-01T19:00:00.123456789-05:00", BASE_NS + 123_456_789),
            ("2026-01-02 05:30:00.123456789+05:30", BASE_NS + 123_456_789),
            ("2026-01-02", BASE_NS),
        ]
        for raw, expected in cases:
            with self.subTest(raw=raw):
                self.assertEqual(mig.parse_timestamp_to_ns(raw), expected)

    def test_numeric_epoch_strings_preserve_full_nanosecond_precision(self):
        target_ns = BASE_NS + 123_456_789
        self.assertEqual(mig.parse_timestamp_to_ns(str(target_ns)), target_ns)
        self.assertEqual(mig.parse_timestamp_to_ns(target_ns), target_ns)
        self.assertEqual(mig.parse_timestamp_to_ns(f"{BASE_SEC}.123456789"), target_ns)
        self.assertEqual(mig.parse_timestamp_to_ns(f"{BASE_SEC * 1_000 + 123}.456789"), target_ns)
        self.assertEqual(
            mig.parse_timestamp_to_ns(f"{BASE_SEC * 1_000_000 + 123_456}.789"), target_ns
        )
        self.assertEqual(mig.parse_timestamp_to_ns(str(BASE_SEC)), BASE_NS)

    def test_invalid_fractional_timestamp_returns_none(self):
        self.assertIsNone(mig.parse_timestamp_to_ns("2026-01-02T00:00:00.abcZ"))
        self.assertIsNone(mig.parse_timestamp_to_ns("2026-01-02T00:00:00.Z"))

    def test_format_ns_to_utc_ch_timestamp(self):
        self.assertEqual(
            mig.format_ns_to_utc_ch_timestamp(BASE_NS + 123_456_789),
            "2026-01-02 00:00:00.123456789",
        )
        self.assertEqual(
            mig.format_ns_to_utc_ch_timestamp(BASE_NS),
            "2026-01-02 00:00:00.000000000",
        )


class TestKeysetPaginationAndCutoffUtc(unittest.TestCase):
    def test_span_keyset_cursor_uses_explicit_utc_datetime64_literal(self):
        captured: List[str] = []

        class StubCH(mig.ClickHouseClient):
            def query_json_each_row(self, sql: str) -> List[Dict[str, Any]]:
                captured.append(sql)
                return []

        ch = StubCH("http://127.0.0.1:8123")
        for last_ts, expected_lit in [
            ("2026-01-02T00:00:00Z", "2026-01-02 00:00:00.000000000"),
            ("2026-01-02T00:00:00.123Z", "2026-01-02 00:00:00.123000000"),
            ("2026-01-02T00:00:00.123456789Z", "2026-01-02 00:00:00.123456789"),
            ("2026-01-02T05:30:00.123456789+05:30", "2026-01-02 00:00:00.123456789"),
            ("2026-01-02T05:30:00.123456789+0530", "2026-01-02 00:00:00.123456789"),
        ]:
            with self.subTest(last_ts=last_ts):
                captured.clear()
                ch.fetch_batch_keyset(
                    table="spans",
                    partition_mode="all",
                    partition_key="all",
                    batch_size=100,
                    last_ts=last_ts,
                    last_id="000000000000000a",
                )
                self.assertEqual(len(captured), 1)
                expected_expr = f"toDateTime64('{expected_lit}', 9, 'UTC')"
                self.assertIn(
                    f"(start_time > {expected_expr} OR "
                    f"(start_time = {expected_expr} AND id > '000000000000000a'))",
                    captured[0],
                )
                self.assertNotIn(f"'{last_ts}'", captured[0])

    def test_cutoff_ts_normalizes_non_utc_offset_and_preserves_nanoseconds(self):
        eff_std = mig.compute_effective_cutoff_ts("2026-01-02T05:30:00+05:30", overlap_secs=30)
        self.assertEqual(eff_std, "2026-01-02 00:00:30.000000")
        self.assertEqual(
            mig.cutoff_predicate_for_table("spans", eff_std),
            "`start_time` <= toDateTime64('2026-01-02 00:00:30.000000', 6, 'UTC')",
        )

        eff_compact = mig.compute_effective_cutoff_ts("2026-01-02T05:30:00+0530", overlap_secs=0)
        self.assertEqual(eff_compact, "2026-01-02 00:00:00.000000")

        eff_ns = mig.compute_effective_cutoff_ts(
            "2026-01-02T05:30:00.123456789+05:30", overlap_secs=0
        )
        self.assertEqual(eff_ns, "2026-01-02 00:00:00.123456789")
        self.assertEqual(
            mig.cutoff_predicate_for_table("spans", eff_ns),
            "`start_time` <= toDateTime64('2026-01-02 00:00:00.123456789', 9, 'UTC')",
        )


class StubShadowCH(mig.ClickHouseClient):
    def __init__(
        self,
        samples: Sequence[Dict[str, Any]],
        columns: Optional[Sequence[str]] = ("id", "trace_id", "start_time", "end_time", "model"),
    ) -> None:
        super().__init__("http://127.0.0.1:8123")
        self.samples = list(samples)
        self.columns = list(columns) if columns is not None else []
        self.queries: List[str] = []

    def get_table_columns(self, table: str) -> List[str]:
        return list(self.columns)

    def query_json_each_row(self, sql: str) -> List[Dict[str, Any]]:
        self.queries.append(sql)
        if "AS total_rows" in sql:
            return [{"total_rows": len(self.samples)}]
        if "AS error_count" in sql:
            return [{"error_count": 0}]
        if "AS distinct_traces" in sql:
            return [{"distinct_traces": 1}]
        if "GROUP BY model" in sql:
            return [
                {
                    "model": "gpt-4o",
                    "cnt": len(self.samples),
                    "total_cost": 0.0,
                    "total_input_tokens": 0,
                    "total_output_tokens": 0,
                }
            ]
        return list(self.samples)


class StubShadowTDB(mig.TrajectDbClient):
    def __init__(self, rows_by_span_id: Dict[str, Dict[str, Any]]) -> None:
        super().__init__("http://127.0.0.1:4318")
        self.rows_by_span_id = rows_by_span_id
        self.queries: List[str] = []

    def query_sql(self, sql: str) -> List[Dict[str, Any]]:
        self.queries.append(sql)
        if "AS total_rows" in sql:
            return [{"total_rows": len(self.rows_by_span_id)}]
        if "AS error_count" in sql:
            return [{"error_count": 0}]
        if "AS distinct_traces" in sql:
            return [{"distinct_traces": 1}]
        if "GROUP BY model" in sql:
            return [
                {
                    "model": "gpt-4o",
                    "cnt": len(self.rows_by_span_id),
                    "total_cost": 0.0,
                    "total_input_tokens": 0,
                    "total_output_tokens": 0,
                }
            ]
        for sid, row in self.rows_by_span_id.items():
            if f"span_id = '{sid}'" in sql:
                return [row]
        return []


class TestShadowDiffTimestampVerification(unittest.TestCase):
    def _base_sample(self, end_ns: Optional[Any] = str(BASE_NS + 1_987_654_321)) -> Dict[str, Any]:
        return {
            "id": "0000000000000001",
            "trace_id": "00000000000000000000000000000001",
            "model": "gpt-4o",
            "status": "OK",
            "cost": 0.0,
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "start_ns": str(BASE_NS + 123_456_789),
            "end_ns": end_ns,
        }

    def _base_tdb_row(
        self,
        start_ns: Optional[int] = BASE_NS + 123_456_789,
        end_ns: Optional[int] = BASE_NS + 1_987_654_321,
    ) -> Dict[str, Any]:
        return {
            "span_id": "0000000000000001",
            "trace_id": "00000000000000000000000000000001",
            "model": "gpt-4o",
            "status": "OK",
            "cost_usd": 0.0,
            "input_tokens": 0,
            "output_tokens": 0,
            "start_ns": start_ns,
            "end_ns": end_ns,
        }

    def test_shadow_diff_queries_unix_nano_and_passes_on_exact_match(self):
        ch = StubShadowCH([self._base_sample()])
        tdb = StubShadowTDB({"0000000000000001": self._base_tdb_row()})
        report = mig.run_shadow_diff(ch, tdb, tables=["spans"], sample_size=5)

        sample_ch_sql = [q for q in ch.queries if "ORDER BY start_time ASC, id ASC" in q][0]
        self.assertIn("toUnixTimestamp64Nano(toDateTime64(start_time, 9)) AS start_ns", sample_ch_sql)
        self.assertIn("toUnixTimestamp64Nano(toDateTime64(end_time, 9)) AS end_ns", sample_ch_sql)

        sample_tdb_sql = [q for q in tdb.queries if "WHERE span_id =" in q][0]
        self.assertIn("start_ns", sample_tdb_sql)
        self.assertIn("end_ns", sample_tdb_sql)

        self.assertTrue(report["parity_ok"])
        self.assertEqual(report["checks"]["sample_point_lookups"]["matched"], 1)
        self.assertEqual(report["checks"]["sample_point_lookups"]["mismatches"], 0)

    def test_shadow_diff_fails_on_ist_shifted_start_ns(self):
        ch = StubShadowCH([self._base_sample()])
        tdb = StubShadowTDB(
            {"0000000000000001": self._base_tdb_row(start_ns=BASE_NS + 123_456_789 + IST_SHIFT_NS)}
        )
        report = mig.run_shadow_diff(ch, tdb, tables=["spans"], sample_size=5)

        self.assertFalse(report["parity_ok"])
        self.assertEqual(report["checks"]["sample_point_lookups"]["mismatches"], 1)
        self.assertEqual(
            report["diffs"][0]["clickhouse"]["start_ns"], BASE_NS + 123_456_789
        )

    def test_shadow_diff_fails_on_single_nanosecond_shift(self):
        ch = StubShadowCH([self._base_sample()])
        tdb = StubShadowTDB(
            {"0000000000000001": self._base_tdb_row(start_ns=BASE_NS + 123_456_790)}
        )
        report = mig.run_shadow_diff(ch, tdb, tables=["spans"], sample_size=5)

        self.assertFalse(report["parity_ok"])
        self.assertEqual(report["checks"]["sample_point_lookups"]["mismatches"], 1)

    def test_shadow_diff_fails_on_shifted_end_ns(self):
        ch = StubShadowCH([self._base_sample()])
        tdb = StubShadowTDB(
            {"0000000000000001": self._base_tdb_row(end_ns=BASE_NS + 1_987_654_321 + IST_SHIFT_NS)}
        )
        report = mig.run_shadow_diff(ch, tdb, tables=["spans"], sample_size=5)

        self.assertFalse(report["parity_ok"])
        self.assertEqual(report["checks"]["sample_point_lookups"]["mismatches"], 1)
        self.assertEqual(
            report["diffs"][0]["clickhouse"]["end_ns"], BASE_NS + 1_987_654_321
        )

    def test_shadow_diff_fails_on_missing_target_start_ns(self):
        ch = StubShadowCH([self._base_sample()])
        tdb = StubShadowTDB({"0000000000000001": self._base_tdb_row(start_ns=None)})
        report = mig.run_shadow_diff(ch, tdb, tables=["spans"], sample_size=5)

        self.assertFalse(report["parity_ok"])
        self.assertEqual(report["checks"]["sample_point_lookups"]["mismatches"], 1)

    def test_shadow_diff_skips_null_end_ns(self):
        ch = StubShadowCH([self._base_sample(end_ns=None)])
        tdb = StubShadowTDB({"0000000000000001": self._base_tdb_row(end_ns=BASE_NS + 123_456_789)})
        report = mig.run_shadow_diff(ch, tdb, tables=["spans"], sample_size=5)

        self.assertTrue(report["parity_ok"])
        self.assertEqual(report["checks"]["sample_point_lookups"]["matched"], 1)

    def test_shadow_diff_without_system_columns_still_checks_start_ns(self):
        ch = StubShadowCH([self._base_sample(end_ns=None)], columns=None)
        tdb = StubShadowTDB(
            {"0000000000000001": self._base_tdb_row(start_ns=BASE_NS + 123_456_789 + IST_SHIFT_NS)}
        )
        report = mig.run_shadow_diff(ch, tdb, tables=["spans"], sample_size=5)

        sample_ch_sql = [q for q in ch.queries if "ORDER BY start_time ASC, id ASC" in q][0]
        self.assertIn("toUnixTimestamp64Nano(toDateTime64(start_time, 9)) AS start_ns", sample_ch_sql)
        self.assertFalse(report["parity_ok"])
        self.assertEqual(report["checks"]["sample_point_lookups"]["mismatches"], 1)


if __name__ == "__main__":
    unittest.main()
