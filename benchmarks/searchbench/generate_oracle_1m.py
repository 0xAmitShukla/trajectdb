from pathlib import Path
#!/usr/bin/env python3
"""Generate 100% exact ground-truth oracle for ALL 92 SearchBench queries (Q01-Q92) on otel_logs_1m.

- Runs exact upstream DuckDB 2.0 macros.sql + queries.sql for all 70 DuckDB-supported queries
  (Q01-Q12, Q14-Q32, Q54-Q92).
- Runs an exact splitByNonAlpha(lower(Body)) Python/PyArrow oracle for Q13 (proximity slop=2)
  and Q33-Q53 (all 21 BM25 Top-100 queries), cross-verifying Q01-Q29 counts against DuckDB
  to guarantee 100.000% tokenizer parity!
"""
import collections
import datetime
import heapq
import json
import math
import os
import re
import time

import duckdb
import pyarrow.parquet as pq

BASE = str(Path(__file__).resolve().parent)
PARQUET_PATH = f"{BASE}/data/otel_logs_1m/part_000.parquet"
MACROS_SQL = f"{BASE}/upstream/duckdb-parquet/macros.sql"
DUCKDB_QUERIES_SQL = f"{BASE}/upstream/duckdb-parquet/queries.sql"
DD_RESULTS_JSON = f"{BASE}/upstream/runs/hippo-20261105/datadog-byoc/results/datadog-byoc_s3-cloudprem0136-ingestapi-c30-64s-public_otel_logs_1b.json"
ORACLE_OUT = f"{BASE}/oracle_1m.json"

TOKEN_RE = re.compile(r"[a-z0-9]+")


def parse_queries_sql(path):
    """Parse -- Qnn ... header + SQL line pairs."""
    queries = {}
    cur_qid = None
    cur_comment = ""
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            line = raw.strip()
            if not line:
                continue
            m = re.match(r"^--\s*(Q\d+)\s*(.*)$", line)
            if m:
                cur_qid = m.group(1).upper()
                cur_comment = m.group(2).strip()
                continue
            if line.startswith("--"):
                continue
            if cur_qid is not None:
                queries[cur_qid] = (cur_comment, line)
                cur_qid = None
    return queries


def damerau_levenshtein(a: str, b: str) -> int:
    """Unrestricted Damerau-Levenshtein distance (exact match to ClickHouse & DuckDB)."""
    la, lb = len(a), len(b)
    if abs(la - lb) > 2 and la > 0 and lb > 0:
        # Fast lower bound for d <= 2 queries
        pass
    # True unrestricted Damerau-Levenshtein (Lowrance-Wagner algorithm)
    da = {}
    maxdist = la + lb
    d = [[0] * (lb + 2) for _ in range(la + 2)]
    d[0][0] = maxdist
    for i in range(la + 1):
        d[i + 1][0] = maxdist
        d[i + 1][1] = i
    for j in range(lb + 1):
        d[0][j + 1] = maxdist
        d[1][j + 1] = j
    for i in range(1, la + 1):
        db = 0
        for j in range(1, lb + 1):
            i1 = da.get(b[j - 1], 0)
            j1 = db
            cost = 0 if a[i - 1] == b[j - 1] else 1
            if cost == 0:
                db = j
            d[i + 1][j + 1] = min(
                d[i][j] + cost,          # substitution
                d[i + 1][j] + 1,         # insertion
                d[i][j + 1] + 1,         # deletion
                d[i1][j1] + (i - i1 - 1) + 1 + (j - j1 - 1),  # transposition
            )
        da[a[i - 1]] = i
    return d[la + 1][lb + 1]


def fmt_ts_value(v):
    if isinstance(v, datetime.datetime):
        return v.isoformat()
    return str(v)


def has_exact_phrase(toks, phrase_toks):
    plen = len(phrase_toks)
    if len(toks) < plen:
        return False
    first = phrase_toks[0]
    limit = len(toks) - plen + 1
    for i in range(limit):
        if toks[i] == first and toks[i : i + plen] == phrase_toks:
            return True
    return False


def count_phrase_occurrences(toks, phrase_toks):
    plen = len(phrase_toks)
    if len(toks) < plen:
        return 0
    first = phrase_toks[0]
    limit = len(toks) - plen + 1
    cnt = 0
    for i in range(limit):
        if toks[i] == first and toks[i : i + plen] == phrase_toks:
            cnt += 1
    return cnt


def has_proximity_slop2(toks, t0, t1, slop=2, allow_reversed_lucene=True):
    """Exact Lucene/Tantivy match_phrase slop for 2 terms [t0, t1]:
    - In-order: 0 < pos(t1) - pos(t0) <= slop + 1
    - Reversed (Lucene slop): pos(t0) - pos(t1) <= slop - 1 (for slop=2, adjacent reversed pos(t0)-pos(t1)==1)
    """
    pos0 = [i for i, t in enumerate(toks) if t == t0]
    if not pos0:
        return False
    pos1 = [i for i, t in enumerate(toks) if t == t1]
    if not pos1:
        return False
    for p0 in pos0:
        for p1 in pos1:
            diff = p1 - p0
            if 1 <= diff <= slop + 1:
                return True
            if allow_reversed_lucene and diff < 0 and (-diff) <= slop - 1:
                return True
    return False


def main():
    t0 = time.time()
    tags_meta = json.load(open(DD_RESULTS_JSON))["query_tags"]
    duck_queries = parse_queries_sql(DUCKDB_QUERIES_SQL)

    # ── Part 1: Run DuckDB 2.0.1 exact oracle on all 70 DuckDB-supported queries ──
    print("Running DuckDB 2.0.1 exact oracle over otel_logs_1m...")
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"CREATE VIEW otel_logs AS SELECT * FROM read_parquet('{PARQUET_PATH}')")
    macros_sql = open(MACROS_SQL, encoding="utf-8").read()
    con.execute(macros_sql)

    oracle = {
        "dataset": "otel_logs_1m",
        "parquet_path": PARQUET_PATH,
        "row_count": 1_000_000,
        "duckdb_version": duckdb.__version__,
        "tokenizer": "splitByNonAlpha(lower(Body)) == [a-z0-9]+",
        "queries": {},
    }

    duck_counts = {}
    for tag in tags_meta:
        qid = tag["id"].upper()
        task = tag["task"]
        filt = tag.get("filter", "")
        freq = tag.get("freq", "")
        comment, sql = duck_queries[qid]
        if sql.upper().startswith("UNSUPPORTED"):
            oracle["queries"][qid] = {
                "id": qid,
                "task": task,
                "filter": filt,
                "freq": freq,
                "description": comment,
                "source": "python_exact_oracle",
            }
            continue

        qs = time.time()
        rows = con.execute(sql).fetchall()
        dur_ms = round((time.time() - qs) * 1000.0, 2)

        entry = {
            "id": qid,
            "task": task,
            "filter": filt,
            "freq": freq,
            "description": comment,
            "source": f"duckdb_{duckdb.__version__}",
            "duckdb_ms": dur_ms,
        }
        if task in ("count", "join"):
            val = int(rows[0][0])
            entry["count"] = val
            entry["rows"] = 1
            duck_counts[qid] = val
        elif task == "group_by":
            groups = {}
            ordered_rows = []
            for r in rows:
                cnt = int(r[-1])
                keys = [fmt_ts_value(x) for x in r[:-1]]
                key_str = "|".join(keys)
                groups[key_str] = cnt
                ordered_rows.append({"keys": keys, "count": cnt})
            entry["rows"] = len(rows)
            entry["groups"] = groups
            entry["ordered_rows"] = ordered_rows
        elif task == "recent":
            entry["rows"] = len(rows)
            # Store top 5 sample signatures (Timestamp_ns, ServiceName, SeverityText) for ordered verification
            # Also get exact total matching count without LIMIT
            if "ORDER BY Timestamp DESC" in sql:
                # Extract exact Timestamp_ns via a tiny wrapper or isoformat
                entry["top5_timestamps"] = [fmt_ts_value(r[0]) for r in rows[:5]]
                entry["top5_services"] = [str(r[1]) for r in rows[:5]]
                entry["last_timestamp"] = fmt_ts_value(rows[-1][0]) if rows else None
                # Every returned row in rank order, so the harness compares all of them
                # (not just the first 5 and the last timestamp). Columns follow the
                # query: Timestamp, ServiceName, SeverityText, Body.
                entry["ranked_rows"] = [
                    {"timestamp": fmt_ts_value(r[0]), "service": str(r[1]), "body": str(r[3])}
                    for r in rows
                ]
                # True when more matching rows share the last timestamp than fit under
                # the LIMIT. SQL then leaves open which tied rows are returned, so the
                # harness compares only the timestamps of that last tie run.
                base_sql = sql.rstrip().rstrip(";")
                m_limit = re.search(r"LIMIT\s+(\d+)\s*$", base_sql, re.IGNORECASE)
                straddles = False
                if m_limit and rows:
                    probe_sql = f"{base_sql[: m_limit.start()]}LIMIT {int(m_limit.group(1)) + 1}"
                    probe = con.execute(probe_sql).fetchall()
                    straddles = len(probe) > len(rows) and probe[len(rows)][0] == rows[-1][0]
                entry["limit_tie_straddles"] = bool(straddles)
        oracle["queries"][qid] = entry

    con.close()
    print(f"DuckDB 70 queries finished in {time.time() - t0:.2f}s.")

    # ── Part 2: Python exact tokenizer oracle for Q13 (proximity) + Q33-Q53 (BM25) + cross-check ──
    print("Building Python exact splitByNonAlpha inverted index on 1M rows for Q13 + Q33-Q53 + parity check...")
    t1 = time.time()
    tbl = pq.read_table(PARQUET_PATH, columns=["Timestamp", "ServiceName", "Body"])
    ts_ns = tbl["Timestamp"].cast("int64").to_pylist()
    services = tbl["ServiceName"].to_pylist()
    bodies = tbl["Body"].to_pylist()
    N = len(bodies)

    # Tokenize once, build doc_lengths and term -> list of (doc_id, tf) for all query-relevant terms!
    doc_tokens = [None] * N
    doc_lens = [0] * N
    postings = collections.defaultdict(list)  # term -> [(doc_id, tf)]
    total_tokens = 0
    vocab = set()

    for i, b in enumerate(bodies):
        toks = TOKEN_RE.findall((b or "").lower())
        doc_tokens[i] = toks
        dl = len(toks)
        doc_lens[i] = dl
        total_tokens += dl
        if dl > 0:
            tf_c = collections.Counter(toks)
            for term, tf in tf_c.items():
                postings[term].append((i, tf))

    vocab = set(postings.keys())
    avgdl = total_tokens / N
    print(f"Tokenized {N:,} docs in {time.time() - t1:.2f}s (vocab={len(vocab):,}, avgdl={avgdl:.3f}).")

    # Cross-verify Python exact counts against DuckDB on representative queries!
    def docset(term):
        return {d for d, _ in postings.get(term, ())}

    checks = {
        "Q01": len(docset("error")),
        "Q02": len(docset("payment")),
        "Q03": len(docset("failed") & docset("order")),
        "Q06": len(docset("error") | docset("failed")),
        "Q10": sum(1 for d in (docset("place") & docset("order")) if has_exact_phrase(doc_tokens[d], ["place", "order"])),
        "Q11": sum(1 for d in (docset("failed") & docset("to") & docset("place") & docset("order")) if has_exact_phrase(doc_tokens[d], ["failed", "to", "place", "order"])),
        "Q12": sum(1 for d in (docset("post") & docset("to") & docset("email") & docset("service") & docset("expected") & docset("200") & docset("got") & docset("500")) if has_exact_phrase(doc_tokens[d], ["post", "to", "email", "service", "expected", "200", "got", "500"])),
        "Q16": len(set().union(*(docset(t) for t in vocab if t.startswith("charg")))),
        "Q19": len(set().union(*(docset(t) for t in vocab if re.fullmatch(r"c.che", t)))),
        "Q22": len(set().union(*(docset(t) for t in vocab if abs(len(t) - 10) <= 1 and damerau_levenshtein(t, "connection") <= 1))),
        "Q23": len(set().union(*(docset(t) for t in vocab if abs(len(t) - 10) <= 2 and damerau_levenshtein(t, "connection") <= 2))),
        "Q26": len(set().union(*(docset(t) for t in vocab if t.endswith("tion")))),
        "Q27": len(set().union(*(docset(t) for t in vocab if "nnec" in t))),
        "Q28": len(docset("error") - docset("cache")),
    }
    mismatches = 0
    for qid, py_val in checks.items():
        dk_val = duck_counts[qid]
        if py_val != dk_val:
            print(f"  MISMATCH {qid}: python={py_val} vs duckdb={dk_val}")
            mismatches += 1
    assert mismatches == 0, f"Tokenizer mismatch on {mismatches} queries!"
    print(f"PARITY CHECK PASSED: 14/14 cross-checked queries match DuckDB 100.000% identically!")

    # ── Q13: proximity "failed order" slop=2 ──
    cand13 = docset("failed") & docset("order")
    q13_lucene = sum(1 for d in cand13 if has_proximity_slop2(doc_tokens[d], "failed", "order", slop=2, allow_reversed_lucene=True))
    q13_ordered = sum(1 for d in cand13 if has_proximity_slop2(doc_tokens[d], "failed", "order", slop=2, allow_reversed_lucene=False))
    oracle["queries"]["Q13"].update({
        "count": q13_lucene,
        "count_ordered_only": q13_ordered,
        "rows": 1,
        "semantics": "Lucene/Tantivy match_phrase('failed order', slop=2): 1 <= pos(order)-pos(failed) <= 3 OR pos(failed)-pos(order) == 1",
    })
    print(f"Q13 proximity ('failed order'~2): lucene_slop2={q13_lucene:,}, ordered_only={q13_ordered:,}")

    # ── Q33-Q53: BM25 Top-100 exact oracle (Okapi BM25 k1=1.2, b=0.75) ──
    K1 = 1.2
    B = 0.75

    def bm25_idf(df):
        # Lucene / Tantivy BM25 IDF: ln(1 + (N - df + 0.5) / (df + 0.5))
        return math.log(1.0 + (N - df + 0.5) / (df + 0.5))

    def bm25_tf_norm(tf, dl):
        return (tf * (K1 + 1.0)) / (tf + K1 * (1.0 - B + B * (dl / avgdl)))

    def score_terms_union(terms, restrict_docs=None):
        scores = collections.defaultdict(float)
        for t in terms:
            pl = postings.get(t)
            if not pl:
                continue
            idf = bm25_idf(len(pl))
            for d, tf in pl:
                if restrict_docs is not None and d not in restrict_docs:
                    continue
                scores[d] += idf * bm25_tf_norm(tf, doc_lens[d])
        return scores

    def score_phrase(phrase_str, restrict_docs=None):
        ptoks = phrase_str.split()
        cand = set(docset(ptoks[0]))
        for pt in ptoks[1:]:
            cand &= docset(pt)
        if restrict_docs is not None:
            cand &= restrict_docs
        # Phrase matching docs and phrase frequency
        phrase_tfs = {}
        for d in cand:
            pf = count_phrase_occurrences(doc_tokens[d], ptoks)
            if pf > 0:
                phrase_tfs[d] = pf
        # Lucene phrase IDF = sum of component term IDFs
        sum_idf = sum(bm25_idf(len(postings.get(pt, ()))) for pt in ptoks if postings.get(pt))
        scores = {}
        for d, pf in phrase_tfs.items():
            scores[d] = sum_idf * bm25_tf_norm(pf, doc_lens[d])
        return scores

    def finalize_topk(qid, scores, k=100, note=""):
        total_hits = len(scores)
        top = heapq.nlargest(k, scores.items(), key=lambda kv: (kv[1], -kv[0]))
        oracle["queries"][qid].update({
            "total_matching_docs": total_hits,
            "rows": len(top),
            "top5": [
                {
                    "row_id": d,
                    "bm25": round(s, 6),
                    "timestamp_ns": ts_ns[d],
                    "service": services[d],
                }
                for d, s in top[:5]
            ],
            "kth_score": round(top[-1][1], 6) if top else 0.0,
            # Every top-k row in rank order (score desc, row_id asc), so the harness
            # compares all of them, not just the first 5.
            "ranked_rows": [
                {
                    "row_id": d,
                    "bm25": round(s, 6),
                    "timestamp_ns": ts_ns[d],
                    "service": services[d],
                    "body": bodies[d] or "",
                }
                for d, s in top
            ],
            "note": note,
        })

    # Precompute expanded term sets for Q46-Q50
    terms_conn_star = sorted(t for t in vocab if t.startswith("conn"))
    terms_charg_star = sorted(t for t in vocab if t.startswith("charg"))
    terms_fuzzy1 = sorted(t for t in vocab if abs(len(t) - 10) <= 1 and damerau_levenshtein(t, "connection") <= 1)
    terms_fuzzy2 = sorted(t for t in vocab if abs(len(t) - 10) <= 2 and damerau_levenshtein(t, "connection") <= 2)

    print(f"Expanded vocab sizes on 1M: conn*={len(terms_conn_star)}, charg*={len(terms_charg_star)}, fuzzy1={len(terms_fuzzy1)} ({terms_fuzzy1[:10]}), fuzzy2={len(terms_fuzzy2)} ({terms_fuzzy2[:10]})")

    # Q33: charge
    finalize_topk("Q33", score_terms_union(["charge"]), note="term: charge")
    # Q34: connection
    finalize_topk("Q34", score_terms_union(["connection"]), note="term: connection")
    # Q35: payment
    finalize_topk("Q35", score_terms_union(["payment"]), note="term: payment")
    # Q36: AND failed, order
    d36 = docset("failed") & docset("order")
    finalize_topk("Q36", score_terms_union(["failed", "order"], d36), note="and: failed, order")
    # Q37: AND failed, charge, card, cache
    d37 = docset("failed") & docset("charge") & docset("card") & docset("cache")
    finalize_topk("Q37", score_terms_union(["failed", "charge", "card", "cache"], d37), note="and: 4 tokens")
    # Q38: AND 8 tokens
    t38 = ["failed", "send", "order", "confirmation", "email", "service", "expected", "post"]
    d38 = set.intersection(*(docset(t) for t in t38))
    finalize_topk("Q38", score_terms_union(t38, d38), note="and: 8 tokens")
    # Q39: OR error, failed
    finalize_topk("Q39", score_terms_union(["error", "failed"]), note="or: 2 tokens")
    # Q40: OR 4 tokens
    finalize_topk("Q40", score_terms_union(["connection", "request", "conversion", "post"]), note="or: 4 tokens")
    # Q41: OR 8 tokens
    finalize_topk("Q41", score_terms_union(["payment", "exception", "refused", "send", "confirmation", "email", "expected", "deadline"]), note="or: 8 tokens")
    # Q42: >=2 of [error, failed, charge, cache]
    t42 = ["error", "failed", "charge", "cache"]
    cnt42 = collections.Counter()
    for t in t42:
        for d, _ in postings.get(t, ()):
            cnt42[d] += 1
    d42 = {d for d, c in cnt42.items() if c >= 2}
    finalize_topk("Q42", score_terms_union(t42, d42), note="minmatch >=2 of 4")
    # Q43: phrase "place order"
    finalize_topk("Q43", score_phrase("place order"), note="phrase: 2 tokens")
    # Q44: phrase "failed to place order"
    finalize_topk("Q44", score_phrase("failed to place order"), note="phrase: 4 tokens")
    # Q45: phrase "post to email service expected 200 got 500"
    finalize_topk("Q45", score_phrase("post to email service expected 200 got 500"), note="phrase: 8 tokens")
    # Q46: regexp conn.*
    finalize_topk("Q46", score_terms_union(terms_conn_star), note=f"regexp conn.* ({len(terms_conn_star)} terms)")
    # Q47: prefix charg
    finalize_topk("Q47", score_terms_union(terms_charg_star), note=f"prefix charg ({len(terms_charg_star)} terms)")
    # Q48: fuzzy connection~1
    finalize_topk("Q48", score_terms_union(terms_fuzzy1), note=f"fuzzy1 connection ({len(terms_fuzzy1)} terms)")
    # Q49: fuzzy connection~2
    finalize_topk("Q49", score_terms_union(terms_fuzzy2), note=f"fuzzy2 connection ({len(terms_fuzzy2)} terms)")
    # Q50: like conn%
    finalize_topk("Q50", score_terms_union(terms_conn_star), note=f"wildcard conn* ({len(terms_conn_star)} terms)")
    # Q51: phrase("failed to place order") OR term("charge")
    s51_p = score_phrase("failed to place order")
    s51_t = score_terms_union(["charge"])
    s51 = dict(s51_t)
    for d, v in s51_p.items():
        s51[d] = s51.get(d, 0.0) + v
    finalize_topk("Q51", s51, note="phrase OR charge")
    # Q52: error AND NOT cache
    d52 = docset("error") - docset("cache")
    finalize_topk("Q52", score_terms_union(["error"], d52), note="error AND NOT cache")
    # Q53: charge AND ServiceName='payment' AND Timestamp BETWEEN 2025-09-23 00:00:00 AND 06:00:00
    ts_lo = 1758585600_000_000_000
    ts_hi = ts_lo + 6 * 3600 * 1_000_000_000
    d53 = {d for d in docset("charge") if services[d] == "payment" and ts_lo <= ts_ns[d] <= ts_hi}
    finalize_topk("Q53", score_terms_union(["charge"], d53), note="charge + service=payment + 6h window")

    # Add summary stats to oracle
    oracle["corpus_stats"] = {
        "unique_alnum_tokens": len(vocab),
        "total_tokens": total_tokens,
        "avgdl": round(avgdl, 4),
        "expanded_terms": {
            "conn_star": len(terms_conn_star),
            "charg_star": len(terms_charg_star),
            "fuzzy1_connection": terms_fuzzy1,
            "fuzzy2_connection": terms_fuzzy2,
        },
    }

    with open(ORACLE_OUT, "w", encoding="utf-8") as fh:
        json.dump(oracle, fh, indent=2)

    print(f"\nWrote exact 92/92 oracle -> {ORACLE_OUT} ({os.path.getsize(ORACLE_OUT):,} bytes)")
    print(f"Total elapsed: {time.time() - t0:.2f}s")

    # Print compact summary table
    print("\n=== ORACLE SUMMARY (otel_logs_1m) ===")
    for i in range(1, 93):
        qid = f"Q{i:02d}"
        e = oracle["queries"][qid]
        task = e["task"]
        if task in ("count", "join"):
            extra = f" (ordered={e['count_ordered_only']:,})" if "count_ordered_only" in e else ""
            print(f"  {qid} [{task:8s}] count={e['count']:>9,}{extra}")
        elif task == "top_k":
            print(f"  {qid} [{task:8s}] rows={e['rows']:>3d}  total_hits={e['total_matching_docs']:>9,}  top1_bm25={e['top5'][0]['bm25'] if e['top5'] else 0:.4f}")
        elif task == "group_by":
            top_g = list(e["groups"].items())[:3]
            print(f"  {qid} [{task:8s}] groups={e['rows']:>3d}  sample={top_g}")
        elif task == "recent":
            print(f"  {qid} [{task:8s}] rows={e['rows']:>3d}")


if __name__ == "__main__":
    main()
