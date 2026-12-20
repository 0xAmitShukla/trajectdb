"""Tests for recompute_searchbench.py.

Run from the repository root:

    python3 -I benchmarks/searchbench/test_recompute_searchbench.py -v
"""
import copy
import json
import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import recompute_searchbench as rs  # noqa: E402

V3_JSON = ROOT / "gcp_1b_gcs_v3_c4a_standard_16.json"
V3_SCORECARD = ROOT / "SCORECARD_1B_GCP_V3_FINAL.md"


def load_v3():
    return json.loads(V3_JSON.read_text(encoding="utf-8"))


def load_scorecard():
    return V3_SCORECARD.read_text(encoding="utf-8")


def synthetic_report():
    """One shared query, three rounds. Per round (mount, first try): (100, 50), (300, 10),
    (200, 400). Paired sums are 150, 310 and 600, so the true cold time is 310 ms. The median
    mount (200) plus the median first try (50) would give 250 ms, which no round measured."""
    return {
        "geomean_ms": {
            "shared_57_cold": 50.0,
            "shared_57_hot": 5.0,
            "all_cold": 50.0,
            "all_hot": 5.0,
            "shared_57_true_cold": 310.0,
            "all_true_cold": 310.0,
        },
        "results": {
            "Q01": {
                "shared_57": True,
                "cold_ms": 50.0,
                "hot_ms": 5.0,
                "mount_ms": 200.0,
                "rounds_timings_ms": [[50.0, 5.0, 5.0], [10.0, 5.0, 5.0], [400.0, 5.0, 5.0]],
                "rounds": [
                    {"mount_ms": 100.0, "try0_ms": 50.0},
                    {"mount_ms": 300.0, "try0_ms": 10.0},
                    {"mount_ms": 200.0, "try0_ms": 400.0},
                ],
                "true_cold_ms": 310.0,
            }
        },
    }


class PairedMount(unittest.TestCase):
    def test_each_mount_pairs_with_its_own_first_try(self):
        rounds = synthetic_report()["results"]["Q01"]["rounds"]
        self.assertEqual(rs.paired_true_cold(rounds), 310.0)
        self.assertEqual(rs.paired_true_cold(rounds[:2]), 230.0)
        self.assertIsNone(rs.paired_true_cold([]))

    def test_synthetic_report_recomputes_without_drift(self):
        figures = rs.recompute_figures(synthetic_report())
        self.assertEqual(figures["drift"], [])
        self.assertEqual(figures["unverifiable"], [])
        self.assertTrue(figures["true_cold"]["available"])
        self.assertEqual(figures["geomean_ms"]["shared_57_true_cold"], 310.0)

    def test_median_plus_median_is_reported_as_drift(self):
        report = synthetic_report()
        report["results"]["Q01"]["true_cold_ms"] = 250.0
        report["geomean_ms"]["all_true_cold"] = 250.0
        drift = rs.recompute_figures(report)["drift"]
        self.assertTrue(any(d.startswith("results.Q01.true_cold_ms") for d in drift), drift)
        self.assertTrue(any(d.startswith("geomean_ms.all_true_cold") for d in drift), drift)

    def test_round_pairs_must_match_the_stored_first_tries(self):
        report = synthetic_report()
        report["results"]["Q01"]["rounds"][1]["try0_ms"] = 400.0
        report["results"]["Q01"]["rounds"][2]["try0_ms"] = 10.0
        drift = rs.recompute_figures(report)["drift"]
        self.assertTrue(any(d.startswith("results.Q01.rounds") for d in drift), drift)


class CommittedV3Report(unittest.TestCase):
    def test_mount_excluded_figures_match_the_json(self):
        figures = rs.recompute_figures(load_v3())
        self.assertEqual(figures["drift"], [])
        gm = figures["geomean_ms"]
        # The geomeans the V3 scorecard cites, all excluding the per-query mount.
        for key, expected in (
            ("shared_57_cold", 68.24),
            ("shared_57_hot", 40.34),
            ("all_cold", 136.7),
            ("all_hot", 82.77),
        ):
            self.assertAlmostEqual(gm[key], expected, delta=rs.TOLERANCE_MS, msg=key)

    def test_no_figure_including_the_mount_can_be_recomputed(self):
        figures = rs.recompute_figures(load_v3())
        self.assertFalse(figures["true_cold"]["available"])
        self.assertIn("geomean_ms.shared_57_cold_incl_mount", figures["unverifiable"])
        self.assertIn("geomean_ms.all_cold_incl_mount", figures["unverifiable"])
        self.assertNotIn("shared_57_true_cold", figures["geomean_ms"])
        wins = rs.recompute(load_v3())["published_reference_wins"]
        for name, entry in wins.items():
            self.assertNotIn("true_cold", entry, name)

    def test_published_reference_win_counts(self):
        out = rs.recompute(load_v3())
        self.assertEqual(out["drift"], [])
        wins = out["published_reference_wins"]
        # (engine, supported, cold shared-57, hot shared-57, cold supported, hot supported),
        # each count as (wins, compared). Cold excludes the per-query mount.
        expected = [
            ("Datadog BYOC 0.1.36", 77, (57, 57), (57, 57), (68, 77), (72, 77)),
            ("ClickHouse 26.10", 70, (57, 57), (57, 57), (70, 70), (70, 70)),
            ("DuckDB 2.0", 70, (57, 57), (57, 57), (70, 70), (70, 70)),
            ("OpenSearch 3.8", 83, (57, 57), None, (83, 83), (50, 83)),
        ]
        for name, supported, c57, h57, csup, hsup in expected:
            with self.subTest(engine=name):
                entry = wins[name]
                self.assertEqual(entry["supported"], supported)
                self.assertTrue(entry["label"].startswith("Published reference"))
                cold, hot = entry["cold_excluding_mount"], entry["hot"]
                self.assertEqual((cold["shared_57"]["wins"], cold["shared_57"]["compared"]), c57)
                if h57 is not None:
                    self.assertEqual((hot["shared_57"]["wins"], hot["shared_57"]["compared"]), h57)
                self.assertEqual((cold["supported"]["wins"], cold["supported"]["compared"]), csup)
                self.assertEqual((hot["supported"]["wins"], hot["supported"]["compared"]), hsup)

    def test_datadog_losses_are_the_ones_the_scorecard_lists(self):
        dd = rs.recompute(load_v3())["published_reference_wins"]["Datadog BYOC 0.1.36"]
        self.assertEqual(
            dd["cold_excluding_mount"]["supported"]["losses"],
            ["Q13", "Q36", "Q37", "Q39", "Q40", "Q41", "Q42", "Q46", "Q50"],
        )
        self.assertEqual(dd["hot"]["supported"]["losses"], ["Q13", "Q36", "Q37", "Q39", "Q42"])

    def test_a_changed_stored_figure_is_drift(self):
        report = load_v3()
        changed = copy.deepcopy(report)
        changed["results"]["Q03"]["cold_ms"] += 1.0
        changed["geomean_ms"]["shared_57_cold"] = 60.0
        drift = rs.recompute_figures(changed)["drift"]
        self.assertTrue(any(d.startswith("results.Q03.cold_ms") for d in drift), drift)
        self.assertTrue(any(d.startswith("geomean_ms.shared_57_cold") for d in drift), drift)


def printed(expected: float, decimals: int) -> float:
    """Tolerance for a figure the scorecard prints with `decimals` decimals: half a unit in the
    last printed digit, plus 0.05% for the per-query rounding of the stored values."""
    return 0.5 * 10.0 ** -decimals + 0.0005 * expected


class ScorecardFiguresFromV3(unittest.TestCase):
    """Every expected value below is copied from SCORECARD_1B_GCP_V3_FINAL.md (Cold excludes the
    per-query metadata mount), so a change to the JSON that moves a figure away from its printed
    value fails here. Only test_scorecard_prints_the_cited_figures reads the scorecard: it fails
    when one of the headline figures it lists is no longer printed there."""

    @classmethod
    def setUpClass(cls):
        cls.out = rs.recompute(load_v3())

    def test_scorecard_prints_the_cited_figures(self):
        text = load_scorecard()
        wins = self.out["published_reference_wins"]

        def cold_and_hot(entry, subset):
            cold, hot = entry["cold_excluding_mount"][subset], entry["hot"][subset]
            return f"`{cold['wins']}/{cold['compared']}` Cold & `{hot['wins']}/{hot['compared']}` Hot"

        opensearch_cold = wins["OpenSearch 3.8"]["cold_excluding_mount"]["supported"]
        cited = [
            # Section 2, 57 Shared row: TrajectDB V3 Cold / Hot, Datadog BYOC Cold / Hot, and the
            # V3 vs Datadog and V3 vs ClickHouse ratios (the values the tests below assert).
            "68.24 / 40.34",
            "515.2 / 344.4",
            "7.55× / 8.54×",
            "19.69× / 22.41×",
            # Section 2: the All 92 Queries row and the 77 Datadog-shared ratios.
            "136.7 / 82.77",
            "5.38× / 6.49×",
            # Win counts in the header, built from the counts recomputed from the JSON:
            # `57/57` and `68/77` / `72/77` vs Datadog BYOC, `70/70` vs ClickHouse, `83/83` Cold
            # vs OpenSearch.
            cold_and_hot(wins["Datadog BYOC 0.1.36"], "shared_57"),
            cold_and_hot(wins["Datadog BYOC 0.1.36"], "supported"),
            cold_and_hot(wins["ClickHouse 26.10"], "supported"),
            f"`{opensearch_cold['wins']}/{opensearch_cold['compared']}` Cold",
        ]
        for figure in cited:
            with self.subTest(figure=figure):
                self.assertIn(figure, text)

    def test_group_geomeans_match_the_per_group_table(self):
        groups = self.out["group_geomean_ms"]
        # (group, queries, (cold, decimals), (hot, decimals)): section 2, TrajectDB V3 column.
        expected = [
            ("shared_57", 57, (68.24, 2), (40.34, 2)),
            ("all_92", 92, (136.7, 1), (82.77, 2)),
            ("count_shared", 28, (44.25, 2), (20.34, 2)),
            ("count_all", 32, (54.04, 2), (25.27, 2)),
            ("bm25_all", 21, (451.0, 1), (244.3, 1)),
            ("group_by_shared", 13, (63.00, 2), (40.04, 2)),
            ("group_by_all", 14, (64.99, 2), (41.76, 2)),
            ("recent_ordered", 8, (206.7, 1), (172.3, 1)),
            ("recent_unordered", 8, (116.8, 1), (105.1, 1)),
            ("self_join", 9, (578.7, 1), (550.2, 1)),
        ]
        self.assertEqual(sorted(groups), sorted(name for name, *_ in expected))
        for name, queries, (cold, cd), (hot, hd) in expected:
            with self.subTest(group=name):
                self.assertEqual(groups[name]["queries"], queries)
                self.assertAlmostEqual(groups[name]["cold_ms"], cold, delta=printed(cold, cd))
                self.assertAlmostEqual(groups[name]["hot_ms"], hot, delta=printed(hot, hd))

    def assert_versus(self, got, wins, ours, ref, speedup):
        """`wins` is (wins, compared); `ours`, `ref` and `speedup` are (value, decimals)."""
        self.assertEqual((got["wins"], got["compared"]), wins)
        self.assertAlmostEqual(got["geomean_ms"], ours[0], delta=printed(*ours))
        self.assertAlmostEqual(got["reference_geomean_ms"], ref[0], delta=printed(*ref))
        self.assertAlmostEqual(got["speedup"], speedup[0], delta=printed(*speedup))

    def test_supported_set_geomeans_and_speedups(self):
        wins = self.out["published_reference_wins"]
        dd, ch = wins["Datadog BYOC 0.1.36"], wins["ClickHouse 26.10"]
        # Section 1a: the 57-shared set and each engine's own supported set.
        self.assert_versus(dd["cold_excluding_mount"]["shared_57"], (57, 57), (68.24, 2), (515.2, 1), (7.55, 2))
        self.assert_versus(dd["hot"]["shared_57"], (57, 57), (40.34, 2), (344.4, 1), (8.54, 2))
        self.assert_versus(dd["cold_excluding_mount"]["supported"], (68, 77), (109.34, 2), (588.3, 1), (5.38, 2))
        self.assert_versus(dd["hot"]["supported"], (72, 77), (65.20, 2), (423.0, 1), (6.49, 2))
        self.assert_versus(ch["cold_excluding_mount"]["shared_57"], (57, 57), (68.24, 2), (1343.4, 1), (19.69, 2))
        self.assert_versus(ch["hot"]["shared_57"], (57, 57), (40.34, 2), (904.1, 1), (22.41, 2))
        self.assert_versus(ch["cold_excluding_mount"]["supported"], (70, 70), (93.62, 2), (1747.9, 1), (18.67, 2))
        self.assert_versus(ch["hot"]["supported"], (70, 70), (58.20, 2), (1230.1, 1), (21.14, 2))

    def test_group_win_counts_and_speedups(self):
        wins = self.out["published_reference_wins"]
        dd, ch = wins["Datadog BYOC 0.1.36"]["groups"], wins["ClickHouse 26.10"]["groups"]
        # Section 6: faster than Datadog BYOC on 13/13 Group-By, 8/8 Recent ORDERED, 8/8 Recent
        # UNORDERED and 28/28 shared Count queries, Cold and Hot.
        for name, n in (("group_by_shared", 13), ("recent_ordered", 8), ("recent_unordered", 8), ("count_shared", 28)):
            with self.subTest(group=name):
                self.assertEqual(dd[name]["queries"], n)
                for tier in ("cold_excluding_mount", "hot"):
                    self.assertEqual((dd[name][tier]["wins"], dd[name][tier]["compared"]), (n, n))
        # Section 2 ratio columns: BM25 over the 19 Datadog-supported queries, Group-By against
        # both engines, and the 9 Self-Joins against ClickHouse. The BM25 losses are the
        # Q33-Q53 entries of the Datadog loss lists above: 8 Cold, 4 Hot.
        self.assertEqual(dd["bm25_all"]["queries"], 19)
        self.assert_versus(dd["bm25_all"]["cold_excluding_mount"], (11, 19), (412.3, 1), (904.2, 1), (2.19, 2))
        self.assert_versus(dd["bm25_all"]["hot"], (15, 19), (245.6, 1), (790.8, 1), (3.22, 2))
        self.assert_versus(dd["group_by_shared"]["cold_excluding_mount"], (13, 13), (63.00, 2), (546.3, 1), (8.67, 2))
        self.assert_versus(dd["group_by_shared"]["hot"], (13, 13), (40.04, 2), (387.5, 1), (9.68, 2))
        self.assertEqual(ch["group_by_all"]["queries"], 14)
        self.assert_versus(ch["group_by_all"]["cold_excluding_mount"], (14, 14), (64.99, 2), (1403.8, 1), (21.60, 2))
        self.assert_versus(ch["group_by_all"]["hot"], (14, 14), (41.76, 2), (1015.8, 1), (24.32, 2))
        self.assertEqual(ch["self_join"]["queries"], 9)
        self.assert_versus(ch["self_join"]["cold_excluding_mount"], (9, 9), (578.7, 1), (3928.1, 1), (6.79, 2))
        self.assert_versus(ch["self_join"]["hot"], (9, 9), (550.2, 1), (3170.0, 1), (5.76, 2))

    def test_a_changed_per_query_value_moves_its_group(self):
        changed = load_v3()
        changed["results"]["Q84"]["rounds_timings_ms"] = [[t * 2 for t in r] for r in changed["results"]["Q84"]["rounds_timings_ms"]]
        groups = rs.recompute(changed)["group_geomean_ms"]
        self.assertGreater(groups["self_join"]["cold_ms"], self.out["group_geomean_ms"]["self_join"]["cold_ms"] * 1.05)
        self.assertEqual(groups["count_all"], self.out["group_geomean_ms"]["count_all"])


WITHDRAWN_MARK = "**Withdrawn:**"
STRUCK = re.compile(r"~~[^~]+~~")
SENTENCE_END = re.compile(r"\.(?=\s|$)")


def withdrawal_spans(line):
    """(start, end) of each sentence in `line` that opens with `**Withdrawn:**`. The sentence
    ends at the first period followed by whitespace or by the end of the line."""
    spans = []
    start = line.find(WITHDRAWN_MARK)
    while start != -1:
        end_match = SENTENCE_END.search(line, start + len(WITHDRAWN_MARK))
        end = end_match.end() if end_match else len(line)
        spans.append((start, end))
        start = line.find(WITHDRAWN_MARK, end)
    return spans


def mount_claim_violations(text, withdrawn_figures):
    """Lines of `text` that state a withdrawn time including the per-query mount as a claim.

    A figure in `withdrawn_figures` may appear only struck through (`~~...~~`) or inside a
    sentence that opens with `**Withdrawn:**`. Outside those places, a line that mentions a time
    including the mount (`(+mount`, or `incl` together with `mount`) must not say it beats
    another engine."""
    violations = []
    for lineno, line in enumerate(text.splitlines(), 1):
        # Blank out struck text and withdrawal sentences, keeping the other offsets.
        live = STRUCK.sub(lambda m: " " * len(m.group()), line)
        for start, end in withdrawal_spans(live):
            live = live[:start] + " " * (end - start) + live[end:]
        for figure in withdrawn_figures:
            if figure in live:
                violations.append(f"line {lineno}: {figure} is neither struck through nor withdrawn")
        lower = live.lower()
        mentions_mount_time = "(+mount" in lower or ("incl" in lower and "mount" in lower)
        if mentions_mount_time and "beat" in lower:
            violations.append(f"line {lineno}: a time including the mount is said to beat another engine")
    return violations


class ScorecardMountWithdrawal(unittest.TestCase):
    """The V3 scorecard's earlier claim that a cold time including the per-query mount beats the
    published references stays withdrawn. The JSON stores no per-round mount times, so no such
    time can be recomputed from it (see CommittedV3Report)."""

    def withdrawn_figures(self):
        gm = load_v3()["geomean_ms"]
        figures = [f"{gm[key]:.2f}" for key in ("shared_57_cold_incl_mount", "all_cold_incl_mount")]
        self.assertEqual(figures, ["472.24", "603.09"])
        return figures

    def test_mount_inclusive_claim_stays_withdrawn(self):
        text = load_scorecard()
        figures = self.withdrawn_figures()
        self.assertEqual(mount_claim_violations(text, figures), [])
        # The withdrawal notice stays on record and names the withdrawn figure.
        notes = [line[start:end] for line in text.splitlines() for start, end in withdrawal_spans(line)]
        self.assertTrue(any(figures[0] in note for note in notes), notes)

    def test_withdrawal_check_catches_a_restored_claim(self):
        figures = self.withdrawn_figures()
        allowed = [
            "| V3 | **`68.24 ms`** *(~~`472.24 ms`~~ withdrawn)* | **`136.70` *(~~603.09~~ withdrawn)* |",
            "**Withdrawn:** the claim that V3 (+mount, `472.24 ms`) beats Datadog BYOC (`515.2 ms`). "
            "The *(+mount)* figures are not true cold times.",
            "Faster on 9/9 Self-Joins, beating ClickHouse (Cold excludes the per-query mount).",
        ]
        for line in allowed:
            with self.subTest(line=line):
                self.assertEqual(mount_claim_violations(line, figures), [])
        refused = [
            "| V3 | **`68.24 ms`** *(`472.24 ms`)* |",
            "All-92 cold including the mount: 603.09 ms.",
            "**Withdrawn:** an earlier figure. V3 (+mount) beats Datadog BYOC.",
            "V3 cold including the per-query mount beats Datadog BYOC.",
        ]
        for line in refused:
            with self.subTest(line=line):
                self.assertNotEqual(mount_claim_violations(line, figures), [])
        # Removing the strike-through from the committed scorecard is caught too.
        text = load_scorecard()
        restored = text.replace("~~`472.24 ms`~~", "`472.24 ms`")
        self.assertNotEqual(restored, text)
        self.assertNotEqual(mount_claim_violations(restored, figures), [])


if __name__ == "__main__":
    unittest.main()
