# Verification beyond counts

## Aggregate parity spot-check

Run the [spot-check command](production-cutover-runbook.md) on a frozen copy before dual-write. The [comparison logic](https://github.com/future-agi/trajectdb/blob/main/deploy/migration/clickhouse_to_trajectdb.py) checks only the **first span table** in the selection. Each applicable check must pass for exit status `0`. Status `2` indicates a difference. Treat execution errors separately and inspect the JSON report.

| Check | What the migrator compares |
| --- | --- |
| Total rows | ClickHouse `FINAL` count and destination span count |
| Errors | Counts of recognized error statuses and destination `ERROR` rows |
| Traces | Distinct trace IDs |
| Model aggregates | Per-model count, sum of input and output tokens, and cost sum with `--float-tolerance` |
| Span lookups | The oldest `--sample-size` spans ordered by `start_time, id`. It looks up the span ID and checks the trace ID, model, status, input tokens, output tokens and cost. |
| Scores and annotations | Their combined row count against the destination scores count |
| Custom tables | A row count for each table |

The oldest rows are a biased sample. Reused span IDs across traces can be reported as duplicates. The spot-check omits attributes, input messages, output text and individual score and custom-table values.

## Align the comparison window

In the [current migrator](https://github.com/future-agi/trajectdb/blob/main/deploy/migration/clickhouse_to_trajectdb.py), `--shadow-diff` applies the same effective cutoff (`--cutoff-ts` plus `--overlap-secs`, inclusive, UTC) to the count and aggregate queries on both sides. ClickHouse queries filter each source table's timestamp column. TrajectDB queries filter `spans.start_time`, `scores.created_at` and each custom table's timestamp column. Span lookups match by span ID.

When uncertain, compare isolated snapshots containing only the intended time window. Avoid writing to those snapshots during comparison.

## Check every UTC day

1. Freeze inputs at a known position. For each source table and tenant, export the logical rows for a UTC day using inclusive midnight and exclusive next midnight. For the last partial day honor the inclusive effective cutoff. Include a separate bucket for missing times. Read source `FINAL` and resolve destination versions and tombstones.
2. Apply the [column map](clickhouse-source-schema.md) to source rows. Preserve nulls, distinguish empty strings, normalize timestamps to epoch nanoseconds and serialize JSON objects with sorted keys. Keep array and message order. Agree on cost precision before comparing.
3. Compare sorted records grouped by tenant, trace and span ID, score ID or the complete custom-table key. Include version, deletion state, metadata, attributes, messages, outputs and score values. Check both key multiplicities and content. Also reconcile tombstones separately wherever `FINAL` hides them.
4. Record row counts, missing and extra keys, value differences and checksums per day. Investigate mismatching days by splitting the key range. Repeat for late arrivals and for writes around the boundary. Save hashes and reports according to your data retention policy.

For a bounded day, export the normalized rows as `source.jsonl` and `target.jsonl` into a private directory. Each line must contain a JSON object under the same destination column names. This comparison retains duplicates. It fails on empty exports so a missing input cannot give a false pass. Check genuinely empty days against a separate source count.

<!-- illustrative -->
```bash
python3 - <<'PY'
import collections
import hashlib
import json

def digests(path):
    counts = collections.Counter()
    with open(path, encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError("expected a JSON object")
            data = json.dumps(row, sort_keys=True, separators=(",", ":"), allow_nan=False)
            counts[hashlib.sha256(data.encode()).hexdigest()] += 1
    if not counts:
        raise ValueError(f"no rows in {path}")
    return counts

source = digests("source.jsonl")
target = digests("target.jsonl")
print("missing", sum((source - target).values()), "extra", sum((target - source).values()))
raise SystemExit(0 if source == target else 2)
PY
```

## Limits

The comparison stores unique row digests in memory. Split large days into identical disjoint key ranges before comparison. Ensure exact decimals and large numeric identifiers are represented as normalized strings to avoid rounding in the JSON parser. Matching hashes do not prove that normalization or the source selection was correct.

## Not supported

The aggregate check does not validate application query behavior. [Replay representative reads](../MIGRATION_CLICKHOUSE.md) and test rollback before switching readers.
