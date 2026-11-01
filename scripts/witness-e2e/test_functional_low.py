#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Bound functional faults independently of capacity/cost acceptance."""

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from test_harness import config, render, run, write_slo_policy
from compare import validate_density_contract
from witness_profile import FUNCTIONAL_FULL_PEER_LIMIT, fault_mode


class FunctionalLowTests(unittest.TestCase):
    def experiment(self, directory, shape="2:2:1"):
        args = config(directory)
        args.shape = shape
        args.density_mode = "functional-low"
        with mock.patch.dict(os.environ, {"WITNESS_S3_KEY_ID": "fixture-key",
                                         "WITNESS_S3_SECRET_KEY": "fixture-secret"}):
            manifest, identity = render.render(args)
        args.output.mkdir()
        for name, value in (("identity.json", identity), ("testbed.json", manifest)):
            (args.output / name).write_text(json.dumps(value))
        experiment = run.Experiment(args.output)
        experiment.state["stores"] = {
            "1": {"capability": "full-v1"}, "2": {"capability": "full-v1"},
            "5": {"capability": "log-only-v1"}}
        return experiment

    def test_render_freezes_functional_bound_without_calibration(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment = self.experiment(Path(raw))
            identity = experiment.identity
            self.assertEqual(identity["functional_full_peer_limit"], FUNCTIONAL_FULL_PEER_LIMIT)
            self.assertIsNone(identity["full_region_limit"])
            self.assertIsNone(identity["full_region_calibration_sha256"])
            fault_mode(identity)

    def test_functional_run_cannot_claim_calibrated_comparison(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment = self.experiment(Path(raw))
            with self.assertRaisesRegex(RuntimeError, "invalid density mode"):
                validate_density_contract(experiment.identity)

    def test_render_rejects_calibration_policy_manual_limit_and_legacy(self):
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            for field, value in (("full_region_limit", 1000),
                                 ("full_region_calibration", directory / "missing.json"),
                                 ("slo_policy", write_slo_policy(directory)),
                                 ("shape", "legacy")):
                with self.subTest(field=field):
                    args = config(directory)
                    args.shape = "2:2:1"
                    args.density_mode = "functional-low"
                    setattr(args, field, value)
                    with self.assertRaisesRegex(ValueError, "functional-low"):
                        render.render(args)

    def test_fault_mode_rejects_tampered_functional_identity(self):
        with tempfile.TemporaryDirectory() as raw:
            identity = self.experiment(Path(raw)).identity
            for field, value in (("functional_full_peer_limit", 1000),
                                 ("functional_full_peer_limit", True),
                                 ("functional_full_peer_limit", None),
                                 ("slo_policy_sha256", "a" * 64),
                                 ("full_region_calibration_sha256", "b" * 64),
                                 ("full_region_limit", 1000)):
                with self.subTest(field=field):
                    with self.assertRaisesRegex(RuntimeError, "fixed density contract"):
                        fault_mode({**identity, field: value})

    def test_fault_preflight_checks_all_regions_n_minus_one_and_each_full(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment = self.experiment(Path(raw))
            for regions, peers, passes in ((192, 96, True), (256, 256, True),
                                            (257, 128, False), (100, 257, False)):
                census = {"region_count": regions, "peer_counts": {
                    "1": peers, "2": peers, "5": regions}}
                with self.subTest(regions=regions, peers=peers), \
                        mock.patch.object(experiment, "census", return_value=census):
                    if passes:
                        self.assertEqual(experiment.fault_preflight(), census)
                        proof = json.loads((experiment.directory / "functional-fault-preflight.json").read_text())
                        self.assertFalse(proof["capacity_calibrated"])
                        self.assertEqual(proof["census"], census)
                    else:
                        with self.assertRaisesRegex(RuntimeError, "functional.*bound"):
                            experiment.fault_preflight()

    def test_functional_faults_still_reject_active_workload_before_cluster_access(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment = self.experiment(Path(raw))
            experiment.save("steady-intent-active.json", {"schema_version": 1})
            with mock.patch.object(experiment, "census") as census, \
                    self.assertRaisesRegex(RuntimeError, "steady window"):
                experiment.fault_preflight()
            census.assert_not_called()

    def test_invalid_functional_bound_fails_before_cluster_access(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment = self.experiment(Path(raw))
            experiment.identity["functional_full_peer_limit"] = 257
            with mock.patch.object(experiment, "census") as census, \
                    self.assertRaisesRegex(RuntimeError, "fixed density contract"):
                experiment.fault_preflight()
            census.assert_not_called()

    def test_targeted_recovery_can_use_a_bounded_grouped_functional_run(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment = self.experiment(Path(raw))
            with mock.patch.object(experiment, "fault_preflight"), \
                    mock.patch.object(experiment, "table_regions", return_value=[]) as regions, \
                    self.assertRaisesRegex(RuntimeError, "single probe-table Region"):
                experiment.recovery(snapshot=False, pd_down=True)
            regions.assert_called_once_with()

    def test_targeted_recovery_rejects_a_functional_three_full_topology(self):
        with tempfile.TemporaryDirectory() as raw:
            experiment = self.experiment(Path(raw), "2:2:2")
            with mock.patch.object(experiment, "fault_preflight"), \
                    mock.patch.object(experiment, "table_regions") as regions, \
                    self.assertRaisesRegex(RuntimeError, "requires a witness topology"):
                experiment.recovery(snapshot=True, pd_down=True)
            regions.assert_not_called()


if __name__ == "__main__":
    unittest.main()
