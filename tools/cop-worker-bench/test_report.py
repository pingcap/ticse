# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

import copy
import json
from pathlib import Path
import tempfile
import unittest

import run


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.profile = json.loads((Path(__file__).parent / "profiles/smoke.json").read_text())
        self.profile.update(victim_qps=1, offender_qps=1, steady_secs=1,
                            burst_secs=1, recovery_secs=1)

    def sample(self, tenant, identifier, due, finish, outcome="ok", dispatch=None):
        return {"id": identifier, "tenant": tenant, "keyspace": 1 if tenant == "victim" else 2,
                "phase": "steady" if due < 1 else "burst" if due < 2 else "recovery",
                "due_s": due, "finish_s": finish, "outcome": outcome,
                "dispatch_s": due if dispatch is None else dispatch,
                "pool": None, "process_ns": 0, "http_status": 200}

    def summarize(self, samples):
        with tempfile.TemporaryDirectory() as path:
            path = Path(path)
            run.write_json(path / "fixture.json", {"arm": "off", "profile": self.profile,
                           "latency_scope": "HTTP"})
            (path / "samples.jsonl").write_text("".join(json.dumps(s) + "\n" for s in samples))
            return run.summarize_arm(path)

    def samples(self):
        return [self.sample("victim", 0, 0, .1), self.sample("victim", 1, 1, 2.2),
                self.sample("victim", 2, 2, 2.1), self.sample("offender", 0, 1, 2.5)]

    def test_arrival_cohort_and_completion_window_are_distinct(self):
        result = self.summarize(self.samples())["tenants"]["victim"]
        self.assertAlmostEqual(result["burst"]["http_success_ms"]["p99"], 1200)
        self.assertEqual(result["burst"]["completed_in_window"], 0)
        self.assertEqual(result["burst"]["outstanding_at_end"], 1)
        self.assertEqual(result["recovery"]["completed_in_window"], 2)
        self.assertEqual(result["recovery"]["offered"], 1)

    def test_censored_and_timeouts_are_not_successful_latencies(self):
        samples = self.samples()
        samples[1].update(outcome="censored", finish_s=8, dispatch_s=None)
        samples[2].update(outcome="timeout", finish_s=5)
        result = self.summarize(samples)["tenants"]["victim"]
        self.assertEqual(result["burst"]["http_success_ms"]["n"], 0)
        self.assertEqual(result["burst"]["censored_age_lower_bound_ms"], [7000])
        self.assertEqual(result["recovery"]["outstanding_at_end"], 2)
        self.assertEqual(result["recovery"]["outcomes"], {"timeout": 1})

    def test_generator_lag_is_separate_from_http_latency(self):
        samples = self.samples()
        samples[1]["dispatch_s"] = 1.5
        result = self.summarize(samples)["tenants"]["victim"]["burst"]
        self.assertAlmostEqual(result["http_success_ms"]["p99"], 700)
        self.assertAlmostEqual(result["offered_success_ms"]["p99"], 1200)
        self.assertEqual(result["generator_lag_ms"]["p99"], 500)

    def test_missing_and_duplicate_samples_reject_summary(self):
        for samples in (self.samples()[:-1], self.samples() + self.samples()[:1]):
            with self.assertRaises(ValueError):
                self.summarize(samples)

    def test_profile_drift_rejects_summary(self):
        samples = self.samples()
        samples[1]["due_s"] = 1.1
        with self.assertRaises(ValueError):
            self.summarize(samples)

    def test_timeline_preserves_late_completions_and_censoring(self):
        samples = self.samples()
        samples[1].update(outcome="censored", finish_s=8)
        points = run.timeline(samples, 3)["victim"]
        self.assertEqual([p["offered"] for p in points], [1, 1, 1])
        self.assertEqual([p["completed"] for p in points], [1, 0, 1])
        self.assertEqual([p["outstanding"] for p in points], [0, 1, 1])

    def test_comparison_subtracts_each_arms_own_baseline(self):
        off = self.summarize(self.samples())
        on = copy.deepcopy(off)
        on["tenants"]["victim"]["steady"]["http_success_ms"]["p99"] = 200
        on["tenants"]["victim"]["burst"]["http_success_ms"]["p99"] = 400
        comparison = run.compare(off, on)["p99"]
        self.assertAlmostEqual(comparison["off_burst_minus_steady_ms"], 1100)
        self.assertEqual(comparison["on_burst_minus_steady_ms"], 200)
        self.assertAlmostEqual(comparison["inflation_reduction_ms"], 900)
        on["profile"]["victim_qps"] = 2
        with self.assertRaises(ValueError):
            run.compare(off, on)

    def test_quantiles_and_profile_validation(self):
        self.assertEqual(run.quantiles([]), {"n": 0, "p50": None, "p99": None, "p999": None})
        self.assertEqual(run.quantiles(list(range(1, 1001)))["p999"], 999)
        run.validate_profile(self.profile)
        run.validate_profile(dict(self.profile, warm_ia=True))
        run.validate_profile(dict(self.profile, warm_ia=False))
        with self.assertRaises(ValueError):
            run.validate_profile(dict(self.profile, warm_ia=1))
        for key, value in (("threads", 0), ("victim_qps", float("nan")),
                           ("victim_qps", -1), ("timeout_ms", 1.5)):
            with self.assertRaises(ValueError):
                run.validate_profile(dict(self.profile, **{key: value}))

    def test_cpu_uses_matching_threads_and_reports_partial_coverage(self):
        points = []
        for at, process, worker in ((.1, 0, 0), (.9, 100, 50), (1.1, 500, 450)):
            points.append({"unix_s": 100 + at, "process_cpu_ticks": process,
                           "threads": [{"tid": 7, "name": "worker-server", "cpu_ticks": worker}]})
        result = run.phase_cpu(points, self.profile, 100, 100)
        self.assertAlmostEqual(result["steady"]["coverage_s"], .8)
        self.assertAlmostEqual(result["steady"]["process_cores"], 1.25)
        self.assertAlmostEqual(result["steady"]["worker_server_cores"], .625)
        self.assertIsNone(result["burst"]["process_cores"])


if __name__ == "__main__":
    unittest.main()
