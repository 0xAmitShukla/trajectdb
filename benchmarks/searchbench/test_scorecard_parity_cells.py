"""1B scorecard Parity cells must match the committed JSON statuses.

Run from the repository root:

    python3 -m unittest benchmarks/searchbench/test_scorecard_parity_cells.py -v
"""
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent

SCORECARDS = {
    "SCORECARD_1B_GCP_VS_DATADOG.md": "gcp_1b_gcs_c4a_standard_16.json",
    "SCORECARD_1B_GCP_V2_INVENTIONS.md": "gcp_1b_gcs_v2_inventions_c4a_standard_16.json",
    "SCORECARD_1B_GCP_V3_FINAL.md": "gcp_1b_gcs_v3_c4a_standard_16.json",
}

# The per-query section heading, and a row of its table: the row starts with the
# query id and ends with the Parity cell.
SECTION_RE = re.compile(r"^## \d+\. (Complete|Full) Per-Query 1B Table")
ROW_RE = re.compile(r"^\| (Q\d\d) \|.*\| ([^|]+?) \|$")


def per_query_section(text):
    lines = []
    inside = False
    for line in text.splitlines():
        if line.startswith("## "):
            inside = bool(SECTION_RE.match(line))
            continue
        if inside:
            lines.append(line)
    return lines

# Acceptance check 2: these claims may appear only if every claimed query has a
# non-NO_ORACLE status in the cited JSON, which is not the case for any 1B run.
FORBIDDEN = re.compile(
    r"BIT-EXACT \(bounds\)|92/92 verified across|programmatically cross-checked|Bit-for-Bit 1B Result Parity"
)


class ScorecardParityCells(unittest.TestCase):
    def test_every_parity_cell_equals_json_status(self):
        for md_name, json_name in SCORECARDS.items():
            with self.subTest(scorecard=md_name):
                statuses = {
                    qid: ent["status"]
                    for qid, ent in json.loads((ROOT / json_name).read_text(encoding="utf-8"))["results"].items()
                }
                cells = {}
                for line in per_query_section((ROOT / md_name).read_text(encoding="utf-8")):
                    m = ROW_RE.match(line)
                    if m:
                        self.assertNotIn(m.group(1), cells, f"{md_name}: duplicate row for {m.group(1)}")
                        cells[m.group(1)] = m.group(2).strip()
                self.assertEqual(sorted(cells), sorted(statuses), f"{md_name}: query ids differ from {json_name}")
                for qid, cell in cells.items():
                    self.assertEqual(cell, statuses[qid], f"{md_name} {qid}: Parity cell vs {json_name} status")

    def test_no_unbacked_parity_claims(self):
        for md_name in SCORECARDS:
            text = (ROOT / md_name).read_text(encoding="utf-8")
            hits = [line for line in text.splitlines() if FORBIDDEN.search(line)]
            self.assertEqual(hits, [], f"{md_name}: unbacked parity claim")


if __name__ == "__main__":
    unittest.main()
