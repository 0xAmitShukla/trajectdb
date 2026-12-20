#!/usr/bin/env python3
"""Unit tests for the post-soak audit helpers in accelerated_endurance_soak.py.

Run: python3 -m unittest deploy/benchmarks/test_accelerated_endurance_soak.py
"""
import importlib.util
import inspect
import time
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


class FakeProc:
    def __init__(self, pid, alive=True):
        self.pid = pid
        self.alive = alive

    def poll(self):
        return None if self.alive else -9


class ResourceSamplerTests(unittest.TestCase):
    def test_sampling_continues_while_the_caller_blocks(self):
        # The verified run lost every sample after T+45s because sampling shared the main loop
        # with a rebalance request that blocked for more than 40s.
        procs = [FakeProc(1), FakeProc(2), None, FakeProc(3), FakeProc(4)]
        rss, fds = [], []
        sampler = soak.ResourceSampler(
            lambda: procs, rss, fds, time.perf_counter(), interval=0.02,
            rss_fn=lambda pid: 100.0, fd_fn=lambda pid: 30,
        ).start()
        time.sleep(0.5)  # the caller is stuck in a long chaos step
        sampler.stop()
        self.assertGreaterEqual(len(rss), 3)
        self.assertEqual(len(fds), len(rss))
        self.assertEqual(rss[0][1], 400.0)
        self.assertEqual(fds[0][1], 120)
        times = [t for t, _ in rss]
        self.assertEqual(times, sorted(times))

    def test_sample_now_returns_its_time(self):
        ticks = iter([10.0, 12.3])
        rss, fds = [], []
        sampler = soak.ResourceSampler(
            lambda: [FakeProc(1), FakeProc(2, alive=False)], rss, fds, 0.0,
            rss_fn=lambda pid: 50.0, fd_fn=lambda pid: 7, clock=lambda: next(ticks),
        )
        self.assertEqual(sampler.sample_now(), 10.0)
        self.assertEqual(sampler.sample_now(), 12.3)
        self.assertEqual(rss, [(10.0, 50.0), (12.3, 50.0)])
        self.assertEqual(fds, [(10.0, 7), (12.3, 7)])

    def test_failed_fd_reading_is_not_recorded_as_a_sample(self):
        # open_fds returns -1 when lsof fails; counting that as 0 would fake a flat FD curve.
        rss, fds = [], []
        sampler = soak.ResourceSampler(
            lambda: [FakeProc(1), FakeProc(2)], rss, fds, 0.0,
            rss_fn=lambda pid: 50.0, fd_fn=lambda pid: -1 if pid == 2 else 9,
        )
        sampler.sample_now()
        self.assertEqual(len(rss), 1)
        self.assertEqual(fds, [])
        self.assertEqual(sampler.fd_failures, 1)

    def test_failed_rss_reading_is_not_recorded_as_a_sample(self):
        # rss_mb returns -1.0 when ps fails; adding 0 for a live process would lower the sample
        # and could fail the bound with a low baseline or hide growth with a low peak.
        rss, fds = [], []
        sampler = soak.ResourceSampler(
            lambda: [FakeProc(1), FakeProc(2)], rss, fds, 0.0,
            rss_fn=lambda pid: -1.0 if pid == 2 else 50.0, fd_fn=lambda pid: 9,
        )
        sampler.sample_now()
        self.assertEqual(rss, [])
        self.assertEqual(len(fds), 1)
        self.assertEqual(sampler.rss_failures, 1)
        self.assertEqual(sampler.fd_failures, 0)

    def test_stopped_process_adds_zero_rss_without_a_failure(self):
        rss, fds = [], []
        sampler = soak.ResourceSampler(
            lambda: [FakeProc(1), FakeProc(2, alive=False), None], rss, fds, 0.0,
            rss_fn=lambda pid: 50.0, fd_fn=lambda pid: 9, clock=lambda: 0.0,
        )
        sampler.sample_now()
        self.assertEqual(rss, [(0.0, 50.0)])
        self.assertEqual(sampler.rss_failures, 0)

    def test_main_reports_rss_sample_failures(self):
        self.assertIn('"rss_sample_failures": sampler.rss_failures', inspect.getsource(soak.main))


class BitRotProbe(unittest.TestCase):
    def test_unhealthy_scrub_is_detection(self):
        raw = b'{"healthy":false,"corruptions":["segments/a.tseg: crc32c mismatch"]}'
        self.assertTrue(soak.bitrot_scrub_detected(200, raw))

    def test_listed_corruption_is_detection(self):
        self.assertTrue(soak.bitrot_scrub_detected(200, b'{"healthy":true,"corruptions":["x"]}'))

    def test_healthy_scrub_is_not_detection(self):
        self.assertFalse(soak.bitrot_scrub_detected(200, b'{"healthy":true,"corruptions":[]}'))

    def test_non_200_scrub_fails_the_run(self):
        # A 500 from the scrub, or any other status, used to count as detection.
        with self.assertRaisesRegex(soak.SoakAuditError, "HTTP 500"):
            soak.bitrot_scrub_detected(500, b'{"error":"boom"}')

    def test_undecodable_or_shapeless_scrub_answer_fails_the_run(self):
        with self.assertRaisesRegex(soak.SoakAuditError, "not JSON"):
            soak.bitrot_scrub_detected(200, b"<html>")
        with self.assertRaisesRegex(soak.SoakAuditError, "healthy"):
            soak.bitrot_scrub_detected(200, b'{"corrupted_files":1}')

    def test_probe_that_exited_non_zero_is_detection(self):
        self.assertIn("exit 1", soak.bitrot_probe_refused_start(1, "port 1"))

    def test_probe_still_running_or_exited_zero_fails_the_run(self):
        # A probe that timed out or lost a port race used to count as detection.
        with self.assertRaisesRegex(soak.SoakAuditError, "neither became ready nor exited"):
            soak.bitrot_probe_refused_start(None, "port 1")
        with self.assertRaisesRegex(soak.SoakAuditError, "exited 0"):
            soak.bitrot_probe_refused_start(0, "port 1")

    def test_main_fails_closed_on_a_segment_too_small_to_flip(self):
        source = inspect.getsource(soak.main)
        self.assertIn("if len(data) <= 64:", source)
        self.assertIn("bitrot_scrub_detected(st_s, raw_s)", source)
        self.assertIn("bitrot_probe_refused_start(", source)


class PostRebalanceSchedule(unittest.TestCase):
    def test_instant_rebalance_keeps_the_planned_schedule(self):
        plan = soak.post_rebalance_schedule(90, 49.5)
        self.assertAlmostEqual(plan["chaos4_at"], 67.5)
        self.assertAlmostEqual(plan["chaos5_at"], 79.2)
        self.assertAlmostEqual(plan["end_at"], 90.0)

    def test_slow_rebalance_moves_chaos_4_5_and_the_end_after_it(self):
        # The verified run's rebalance started at T+49.6s and returned after the 90s window,
        # so the second SIGKILL and the bit-rot probe never ran.
        done = 125.0
        plan = soak.post_rebalance_schedule(90, done)
        self.assertAlmostEqual(plan["chaos4_at"], done + 18.0)
        self.assertAlmostEqual(plan["chaos5_at"], done + 29.7)
        self.assertAlmostEqual(plan["end_at"], done + 40.5)
        self.assertLess(plan["chaos4_at"], plan["chaos5_at"])
        self.assertLess(plan["chaos5_at"], plan["end_at"])


def all_events():
    return [{"t": 1.0, "event": name, "status": "ok"} for name in soak.REQUIRED_CHAOS_EVENTS]


CHECKED = ("checked", {"baseline": 100, "peak": 120, "end": 110, "bound": 2.5})
SKIPPED = ("skipped", {"reason": "fewer than 2 samples after baseline"})
AUDIT = ["every_acked_span_id_present", "no_duplicate_span_ids"]


class BuildVerdict(unittest.TestCase):
    def test_pass_only_when_every_step_and_check_ran(self):
        checks, verdict, code = soak.build_verdict(all_events(), AUDIT, CHECKED, CHECKED, True)
        self.assertEqual(code, 0)
        self.assertTrue(verdict.startswith("PASS"))
        self.assertIn("chaos:bitrot_1bit_flip_crc32c_detected", checks)
        self.assertIn("chaos:sigkill_shard_0_post_rebalance", checks)
        self.assertIn("every_acked_span_id_present", checks)
        self.assertTrue(any(c.startswith("rss_within_") for c in checks))
        self.assertTrue(any(c.startswith("open_fds_within_") for c in checks))

    def test_chaos_steps_that_did_not_run_fail_the_run(self):
        # The verified run listed the bit-rot check although Chaos 4 and Chaos 5 never ran.
        events = all_events()[:3]
        with self.assertRaisesRegex(soak.SoakAuditError, "bitrot_1bit_flip_crc32c_detected"):
            soak.build_verdict(events, AUDIT, CHECKED, CHECKED, True)

    def test_chaos_step_without_ok_status_does_not_count(self):
        events = all_events()
        events[-1]["status"] = "failed"
        with self.assertRaisesRegex(soak.SoakAuditError, "did not run"):
            soak.build_verdict(events, AUDIT, CHECKED, CHECKED, True)

    def test_skipped_rss_bound_fails(self):
        with self.assertRaisesRegex(soak.SoakAuditError, "RSS bound was not checked"):
            soak.build_verdict(all_events(), AUDIT, SKIPPED, CHECKED, True)

    def test_skipped_fd_bound_fails_when_lsof_is_installed(self):
        # The verified run passed with both bounds "skipped" although lsof was sampling FDs.
        with self.assertRaisesRegex(soak.SoakAuditError, "open-FD bound was not checked"):
            soak.build_verdict(all_events(), AUDIT, CHECKED, SKIPPED, True)

    def test_without_lsof_the_verdict_is_incomplete_not_pass(self):
        checks, verdict, code = soak.build_verdict(all_events(), AUDIT, CHECKED, SKIPPED, False)
        self.assertEqual(code, 2)
        self.assertNotIn("PASS", verdict.upper())
        self.assertFalse(any(c.startswith("open_fds_within_") for c in checks))

    def test_main_builds_the_verdict_and_schedule_from_what_ran(self):
        source = inspect.getsource(soak.main)
        self.assertIn("build_verdict(", source)
        self.assertIn("post_rebalance_schedule(", source)
        self.assertIn("ResourceSampler(", source)
        self.assertNotIn('"verdict": "PASS', source)
        self.assertNotIn("duration * 0.6", source)


if __name__ == "__main__":
    unittest.main()
