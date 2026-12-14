#!/usr/bin/env python3
"""Unit tests for the post-soak audit helpers in accelerated_endurance_soak.py.

Run: python3 -m unittest deploy/benchmarks/test_accelerated_endurance_soak.py
"""
import importlib.util
import unittest
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "soak", Path(__file__).with_name("accelerated_endurance_soak.py")
)
soak = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(soak)


def sid(n: int) -> str:
    return f"{n:016x}"


def cluster(n_per_shard=1000):
    ids = [[sid(s * n_per_shard + i + 1) for i in range(n_per_shard)] for s in range(4)]
    acked = {x for shard in ids for x in shard}
    return acked, ids, sum(len(x) for x in ids)


class AuditDurability(unittest.TestCase):
    def test_clean_cluster_passes(self):
        acked, ids, count = cluster()
        fig = soak.audit_durability(acked, ids, count)
        self.assertEqual(fig["lost_acknowledged_spans"], 0)
        self.assertEqual(fig["duplicate_span_ids"], 0)
        self.assertEqual(fig["audited_span_ids"], 4000)

    def test_unacked_extra_rows_are_reported_not_failed(self):
        acked, ids, count = cluster()
        ids[0].append(sid(999_999))
        fig = soak.audit_durability(acked, ids, count + 1)
        self.assertEqual(fig["unacknowledged_spans_present"], 1)

    def test_mutation_a_duplicated_batches_fail(self):
        # every acked batch posted twice -> each span_id stored twice
        acked, ids, _ = cluster()
        ids[1] = ids[1] + ids[1][:25]
        with self.assertRaisesRegex(soak.SoakAuditError, "DUPLICATE"):
            soak.audit_durability(acked, ids, sum(len(x) for x in ids))

    def test_mutation_b_fake_acks_hidden_by_same_number_of_extras_fail(self):
        # 0.1% fake acked ids never written, balanced by the same number of unacked extras:
        # COUNT(*) >= acked would pass, the full-set check must not.
        acked, ids, count = cluster()
        fake = {sid(5_000_000 + i) for i in range(4)}
        extra = [sid(6_000_000 + i) for i in range(4)]
        ids[2] = ids[2] + extra
        with self.assertRaisesRegex(soak.SoakAuditError, "LOST"):
            soak.audit_durability(acked | fake, ids, count + len(extra))

    def test_coord_count_mismatch_fails(self):
        acked, ids, count = cluster()
        with self.assertRaisesRegex(soak.SoakAuditError, "sum\\(per_shard_counts\\)"):
            soak.audit_durability(acked, ids, count + 7)


class AuditResourceBound(unittest.TestCase):
    def flat(self, v, n=8, t0=20.0):
        return [(t0 + 5 * i, v) for i in range(n)]

    def test_flat_samples_pass(self):
        status, d = soak.audit_resource_bound(self.flat(140), 18.0)
        self.assertEqual(status, "checked")
        self.assertEqual(d["baseline"], 140)

    def test_mutation_c_fd_sample_3x_baseline_fails(self):
        samples = self.flat(140) + [(70.0, 420)]
        with self.assertRaisesRegex(soak.SoakAuditError, "exceeds"):
            soak.audit_resource_bound(samples, 18.0)

    def test_end_above_bound_fails(self):
        samples = self.flat(100, n=4) + [(60.0, 300)]
        with self.assertRaises(soak.SoakAuditError):
            soak.audit_resource_bound(samples, 18.0)

    def test_unavailable_baseline_is_skipped_not_passed(self):
        status, d = soak.audit_resource_bound(self.flat(0), 18.0)
        self.assertEqual(status, "skipped")
        self.assertIn("reason", d)

    def test_too_few_samples_skipped(self):
        status, _ = soak.audit_resource_bound([(30.0, 100.0)], 18.0)
        self.assertEqual(status, "skipped")


if __name__ == "__main__":
    unittest.main()
