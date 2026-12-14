"""Validate quoted peak-throughput comparisons against the archived observations."""
import json
from pathlib import Path
import unittest


class Scorecard(unittest.TestCase):
    def test_peak_throughput_pairs(self):
        root = Path(__file__).parent
        data = json.loads((root / "gcp_cohere_1m_c4a_standard_16.json").read_text())
        text = (root / "SCORECARD_COHERE_1M_GCP.md").read_text()
        exact = next(row for row in data["trajectdb"]["modes"] if row["mode"] == "tiv2_b4_exact")
        tj = {row["nprobe"]: row for row in exact["sweep"]}
        qd = {row["hnsw_ef"]: row for row in data["qdrant_v1_20_3"]["sweep"]}
        lance = {(config["index_type"], row["nprobes"], row["refine_factor"]): row
                 for config in data["lancedb_0_42_1"]["configs"] for row in config["sweep"]}
        comparisons = [
            (tj[48], qd[64]),
            (tj[48], lance["IVF_HNSW_SQ", 96, 10]),
            (tj[64], lance["IVF_PQ", 128, 20]),
            (tj[96], qd[128]),
            (tj[96], qd[256]),
        ]
        for a, b in comparisons:
            self.assertGreaterEqual(a["recall_at_10"] + 0.005, b["recall_at_10"])
            ratio = f"{a['peak_qps'] / b['peak_qps']:.3g}x"
            line = next((line for line in text.splitlines() if ratio in line), None)
            self.assertIsNotNone(line, ratio)
            for row in [a, b]:
                self.assertIn(f"{row['recall_at_10']:.4f}", line)
                self.assertIn(f"{row['peak_qps']:,.0f}", line)
                self.assertIn(f"{row['peak_qps_threads']}T", line)
        self.assertNotIn("19.4x", text)
        self.assertNotIn("9.41x", text)
        self.assertIn("TrajectDB-only", text)
        self.assertIn("cannot be reproduced from this repository", text)
        for block in ("qdrant_v1_20_3", "lancedb_0_42_1"):
            self.assertIn("cannot be reproduced from this repository", data[block]["provenance"])
        for engine in data["environment"]["reference_engines"]:
            self.assertIn("cannot be reproduced from this repository", engine)


if __name__ == "__main__":
    unittest.main()
