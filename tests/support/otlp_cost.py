"""Run with TRAJECTDB_BIN=... python3 tests/support/otlp_cost.py."""
from pathlib import Path
import tempfile
from cluster_serve import api, node, port, query


CASES = [
    # Reads, writes, optional supplied price, expected price.
    (0, 8000, None, .051),
    (3000, 5000, None, .04065),
    (8000, 0, None, .0234),
    (0, 0, None, .045),
    (7000, 5000, None, .06585),
    (0, 8000, .5, .5),
    (3000, 5000, .5, .5),
    (8000, 0, .5, .5),
]


def send(addr, index, wire, reads, writes, supplied):
    name = f"{wire}-{index:02}"
    span = dict(name=name, kind="LLM", model="claude-sonnet-4",
                input_tokens=10000, output_tokens=1000, cache_read_tokens=reads,
                cache_write_tokens=writes, trace_id=f"{index:032x}", span_id=f"{index:016x}",
                start_ns=1733990000000000000, end_ns=1733990001000000000)
    if supplied is not None:
        span["cost_usd"] = supplied
    if wire == "otlp":
        attrs = [{"key": "gen_ai.request.model", "value": {"stringValue": span["model"]}}]
        for key, value in [("input_tokens", 10000), ("output_tokens", 1000),
                           ("cache_read.input_tokens", reads), ("cache_creation.input_tokens", writes)]:
            attrs.append({"key": "gen_ai.usage." + key, "value": {"intValue": value}})
        if supplied is not None:
            attrs.append({"key": "gen_ai.usage.cost_usd", "value": {"doubleValue": supplied}})
        payload = dict(name=name, traceId=span["trace_id"], spanId=span["span_id"],
                       startTimeUnixNano=str(span["start_ns"]), endTimeUnixNano=str(span["end_ns"]),
                       attributes=attrs)
        api(addr, "/v1/traces", {"resourceSpans": [{"scopeSpans": [{"spans": [payload]}]}]})
    elif wire == "historical":
        # Restoring a materialized span, including a historically unpriced
        # zero, must not turn it into a new estimate.
        api(addr, "/api/v1/internal/shard/import", [span])
    else:
        suffix = "?dedup_span_id=1" if wire == "dedup" else ""
        api(addr, "/api/v1/spans" + suffix, span)
    return name


def test(mode):
    with tempfile.TemporaryDirectory() as tmp:
        addr = port()
        root = Path(tmp)
        flags = []
        if mode != "local":
            flags = ["--stateless-s3", "--object-store-dir", root / "objects",
                     "--object-store-prefix", "costs", "--stateless-s3-durability", mode]
        expected = {}
        with node(root / "writer", addr, flags=flags):
            for reads, writes, supplied, cost in CASES:
                for wire in ["otlp", "native", "dedup"]:
                    name = send(addr, len(expected)+1, wire, reads, writes, supplied)
                    expected[name] = cost
            for historical in [0.0, .075]:
                name = send(addr, len(expected)+1, "historical", 0, 8000, historical)
                expected[name] = historical
            api(addr, "/api/v1/admin/flush", {})
        # A fresh cache forces stateless reads to use persisted data.
        with node(root / ("writer" if mode == "local" else "reader"), addr, flags=flags):
            rows = query(addr, "SELECT name, input_tokens, output_tokens, cost_usd FROM spans ORDER BY name")
            assert len(rows) == len(expected), rows
            assert {row["name"] for row in rows} == set(expected)
            wrong = []
            for row in rows:
                name = row["name"]
                print(mode, name, row["cost_usd"], "expected", expected[name])
                assert (row["input_tokens"], row["output_tokens"]) == (10000, 1000)
                if abs(row["cost_usd"] - expected[name]) > 1e-9:
                    wrong.append((mode, name, row["cost_usd"], expected[name]))
            return wrong


if __name__ == "__main__":
    failures = [failure for mode in ["local", "sync", "async"] for failure in test(mode)]
    assert not failures, failures
