#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Offline checks for resource-spec identity across render and calibration."""

import copy
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from test_harness import config, render, write_calibration, write_slo_policy
from slo_policy import load_calibration
from compare import compare_runs
from witness_profile import (
    validate_store_pod_resources, validate_workload_pods, workload_profile_resources,
)


SECRETS = {"WITNESS_S3_KEY_ID": "fixture-key-id",
           "WITNESS_S3_SECRET_KEY": "fixture-secret"}


class StoreResourceProfileTests(unittest.TestCase):
    def test_benchmark_reserves_driver_and_sql_capacity_without_changing_tikv(self):
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            args = config(directory)
            args.shape = '2:2:1'
            args.density_mode = 'high'
            args.slo_policy = write_slo_policy(directory)
            with mock.patch.dict(os.environ, SECRETS):
                _, light = render.render(args)
                args.workload_profile = 'benchmark'
                manifest, benchmark = render.render(args)
            self.assertEqual(benchmark['workload_profile'], 'benchmark')
            self.assertEqual(light['store_resources'], benchmark['store_resources'])
            items = {item['name']: item['spec'] for item in manifest['items']}
            self.assertEqual(items['benchtoolset']['container']['resources']['requests'],
                             {'cpu': '2', 'memory': '2Gi'})
            self.assertEqual(items['tc']['tidb']['requests'], {'cpu': '4', 'memory': '8Gi'})
            self.assertEqual(items['system']['tidb']['requests'], {'cpu': '1', 'memory': '2Gi'})
            self.assertEqual(benchmark['resource_envelope']['actual']['cpu']
                             - light['resource_envelope']['actual']['cpu'], 4.75)
            self.assertEqual(benchmark['resource_envelope']['scheduler']['cpu']
                             - light['resource_envelope']['scheduler']['cpu'], 4)

    def test_workload_profile_binds_actual_pod_identity_request_and_limit(self):
        resources = workload_profile_resources('benchmark')
        pods = {}
        bindings = {}
        for role, container in (('client', 'benchtoolset'), ('tidb', 'tidb')):
            pods[role] = {'uid': 'uid-' + role, 'images': {container: 'pinned-image'}}
            bindings[role] = {'pod': role, 'uid': 'uid-' + role, 'container': container,
                              'resources': {'requests': dict(resources[role]), 'limits': dict(resources[role])}}
        validate_workload_pods(bindings, pods, 'benchmark')
        for role in ('client', 'tidb'):
            for field in ('uid', 'requests', 'limits'):
                with self.subTest(role=role, field=field):
                    changed = copy.deepcopy(bindings)
                    if field == 'uid':
                        changed[role]['uid'] = 'replaced-pod'
                    else:
                        changed[role]['resources'][field]['cpu'] = '250m'
                    with self.assertRaises(ValueError):
                        validate_workload_pods(changed, pods, 'benchmark')
        with self.assertRaises(ValueError):
            workload_profile_resources('unknown')

    def test_comparison_rejects_different_sql_and_driver_profiles(self):
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            policy = write_slo_policy(directory)
            arms = []
            for run_id, shape, profile in (('witness-workload', '2:2:1', 'benchmark'),
                                           ('control-workload', '2:2:2', 'light')):
                args = config(directory)
                args.run_id = run_id
                args.shape = shape
                args.density_mode = 'high'
                args.slo_policy = policy
                args.workload_profile = profile
                with mock.patch.dict(os.environ, SECRETS):
                    _, identity = render.render(args)
                path = directory / run_id
                path.mkdir()
                (path / 'identity.json').write_text(json.dumps(identity))
                arms.append(path)
            with self.assertRaisesRegex(RuntimeError, 'workload_profile'):
                compare_runs(*arms)

    def test_runtime_pod_request_and_limit_match_frozen_role(self):
        expected = {"cpu": "4", "memory": "16Gi"}
        actual = {"requests": {"cpu": "4000m", "memory": "16384Mi"},
                  "limits": {"cpu": "4", "memory": "17179869184"}}
        self.assertEqual(validate_store_pod_resources(actual, expected), actual)
        actual["limits"]["memory"] = "8Gi"
        with self.assertRaisesRegex(ValueError, "limits differ"):
            validate_store_pod_resources(actual, expected)

    def test_heterogeneous_profile_is_rendered_and_frozen(self):
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            args = config(directory)
            args.shape = "2:2:1"
            args.density_mode = "high"
            args.slo_policy = write_slo_policy(directory)
            args.full_tikv_cpu = "8"
            args.full_tikv_memory = "32Gi"
            args.witness_tikv_cpu = "4"
            args.witness_tikv_memory = "16Gi"
            with mock.patch.dict(os.environ, SECRETS):
                manifest, identity = render.render(args)
            components = {item["name"]: item["spec"]["tikv"] for item in manifest["items"]
                          if item["type"] == "TIDB_CLUSTER" and "tikv" in item["spec"]}
            for name in ("tc", "full-b"):
                self.assertEqual(components[name]["requests"]["cpu"], "8")
                self.assertEqual(components[name]["requests"]["memory"], "32Gi")
            self.assertEqual(components["logs"]["requests"]["cpu"], "4")
            self.assertEqual(components["logs"]["requests"]["memory"], "16Gi")
            self.assertEqual(identity["store_resources"], {
                "full": {"cpu": "8", "memory": "32Gi"},
                "witness": {"cpu": "4", "memory": "16Gi"},
            })
            self.assertEqual(identity["resource_envelope"]["scheduler"]["cpu"], 45.5)

    def test_witness_cannot_request_more_cpu_or_memory_than_full(self):
        invalid = (
            ("witness_tikv_cpu", "9"),
            ("witness_tikv_memory", "33Gi"),
            ("full_tikv_cpu", "0"),
            ("full_tikv_memory", "0Gi"),
            ("witness_tikv_cpu", "-1"),
        )
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            for field, value in invalid:
                with self.subTest(field=field, value=value):
                    args = config(directory)
                    args.full_tikv_cpu = "8"
                    args.full_tikv_memory = "32Gi"
                    args.witness_tikv_cpu = "4"
                    args.witness_tikv_memory = "16Gi"
                    setattr(args, field, value)
                    with self.assertRaises(ValueError):
                        render.render(args)

    def test_low_density_rejects_calibration_from_different_store_spec(self):
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            args = config(directory)
            args.shape = "2:2:1"
            args.density_mode = "low"
            args.full_region_calibration = write_calibration(directory, args, args.shape)
            with mock.patch.dict(os.environ, SECRETS):
                _, identity = render.render(args)
            self.assertEqual(identity["full_region_limit"], 10)
            for field, value in (("full_tikv_cpu", "8"), ("full_tikv_memory", "32Gi"),
                                 ("witness_tikv_cpu", "2"), ("witness_tikv_memory", "8Gi"),
                                 ("workload_profile", "benchmark")):
                with self.subTest(field=field):
                    setattr(args, field, value)
                    with self.assertRaisesRegex(ValueError, "calibration source differs"):
                        render.render(args)
                    delattr(args, field)

            evidence = json.loads(args.full_region_calibration.read_text())
            del evidence["source_identity"]["store_resources"]
            args.full_region_calibration.write_text(json.dumps(evidence))
            with self.assertRaisesRegex(ValueError, "exact source identity"):
                load_calibration(args.full_region_calibration)

    def test_comparison_rejects_a_different_full_request(self):
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            policy = write_slo_policy(directory)
            witness_args = config(directory)
            witness_args.run_id = "witness-resource-profile"
            witness_args.shape = "2:2:1"
            witness_args.density_mode = "high"
            witness_args.slo_policy = policy
            witness_args.full_tikv_cpu = "8"
            witness_args.full_tikv_memory = "32Gi"
            control_args = config(directory)
            control_args.run_id = "control-resource-profile"
            control_args.shape = "2:2:2"
            control_args.density_mode = "high"
            control_args.slo_policy = policy
            with mock.patch.dict(os.environ, SECRETS):
                _, witness_identity = render.render(witness_args)
                _, control_identity = render.render(control_args)
            witness_dir = directory / "witness"
            control_dir = directory / "control"
            witness_dir.mkdir()
            control_dir.mkdir()
            (witness_dir / "identity.json").write_text(json.dumps(witness_identity))
            (control_dir / "identity.json").write_text(json.dumps(control_identity))
            with self.assertRaisesRegex(RuntimeError, "Full Store resources differ"):
                compare_runs(witness_dir, control_dir)


if __name__ == "__main__":
    unittest.main()
