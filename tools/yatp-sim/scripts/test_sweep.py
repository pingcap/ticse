from __future__ import annotations

import importlib.util
import os
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).with_name("sweep.py")
SPEC = importlib.util.spec_from_file_location("yatp_sim_sweep", SCRIPT)
sweep = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(sweep)


class SweepTest(unittest.TestCase):
    def test_fixed_overrides_preserve_compound_settings(self) -> None:
        arguments, canonical = sweep.fixed_override_args(
            ["read-pool.workers=3"],
            [["victim", "count=2"]],
            [
                ["offender", "table-miss", "model.sync-wait-us=250000"],
                [
                    "offender",
                    "table-miss",
                    "model.sync-wait-every-quanta=11",
                ],
            ],
        )

        self.assertEqual(
            arguments,
            [
                "--set",
                "read-pool.workers=3",
                "--set-keyspace",
                "victim",
                "count=2",
                "--set-task",
                "offender",
                "table-miss",
                "model.sync-wait-us=250000",
                "--set-task",
                "offender",
                "table-miss",
                "model.sync-wait-every-quanta=11",
            ],
        )
        self.assertEqual(canonical[0]["scope"], "global")
        self.assertEqual(canonical[1]["scope"], "keyspace")
        self.assertEqual(canonical[2]["task"], "table-miss")

    def test_build_points_pairs_repeat_seeds_across_sweeps(self) -> None:
        points = sweep.build_points(
            [("load/fixed-cpu:qps", ["2970", "2980"])],
            2,
            repeat_seed_base=20260826,
            cpuset="0,2,4,6",
        )

        self.assertEqual(
            [point["repeat_seed"] for point in points],
            [20260826, 20260827, 20260826, 20260827],
        )
        self.assertEqual(len({point["key"] for point in points}), 4)

    def test_legacy_point_key_is_unchanged_without_new_options(self) -> None:
        values = {"read-pool.workers": "3"}
        self.assertEqual(
            sweep.point_key(values, 1),
            sweep.point_key(values, 1, [], None, None, None),
        )

    def test_validation_contract_changes_point_key(self) -> None:
        values = {"load/fixed-cpu:qps": "2980"}
        unchecked = sweep.point_key(values, 1)
        checked = sweep.point_key(
            values,
            1,
            validation={"require_zero_suppression": True},
        )
        self.assertNotEqual(unchecked, checked)

    def test_normalize_cpu_set(self) -> None:
        self.assertEqual(sweep.normalize_cpu_set("0,2-4,6"), (0, 2, 3, 4, 6))
        with self.assertRaises(ValueError):
            sweep.normalize_cpu_set("4-2")

    def test_build_command_applies_fixed_then_axis_then_repeat_seed(self) -> None:
        point = {
            "axes": {"offender/table-miss:model.sync-wait-us": "250000"},
            "repeat": 2,
            "repeat_seed": 20260827,
        }
        command = sweep.build_command(
            point,
            Path("/bench/yatp-sim"),
            Path("/bench/workload.toml"),
            Path("/evidence/point"),
            [
                "--set-task",
                "offender",
                "table-miss",
                "model.sync-wait-every-quanta=11",
            ],
            "0,2,4,6",
        )

        self.assertEqual(command[:3], ["taskset", "-c", "0,2,4,6"])
        fixed_index = command.index("model.sync-wait-every-quanta=11")
        axis_index = command.index("model.sync-wait-us=250000")
        seed_index = command.index("random-seed=20260827")
        self.assertLess(fixed_index, axis_index)
        self.assertLess(axis_index, seed_index)
        self.assertEqual(command[-1], "report-path=/evidence/point/report.html")

    def test_validate_summary_enforces_frozen_identity_and_arrivals(self) -> None:
        summary = {
            "run_manifest": {
                "effective_cpuset": "0,2,4,6",
                "source_dirty": False,
                "source_commit": "abc123",
            },
            "summary": {
                "total": {
                    "tasks": [
                        {"keyspace_name": "workspace", "suppressed": 0},
                        {"keyspace_name": "offender", "suppressed": 0},
                    ]
                }
            },
        }

        self.assertEqual(
            sweep.validate_summary(
                summary,
                "0,2,4,6",
                require_clean_source=True,
                expected_source_commit="abc123",
                require_zero_suppression=True,
            ),
            [],
        )
        summary["summary"]["total"]["tasks"][1]["suppressed"] = 7
        summary["run_manifest"]["source_dirty"] = True
        problems = sweep.validate_summary(
            summary,
            "0,2,4,6",
            require_clean_source=True,
            expected_source_commit="abc123",
            require_zero_suppression=True,
        )
        self.assertIn("source worktree is dirty", problems)
        self.assertIn("generator suppression is non-zero: 7", problems)

    def test_run_point_validates_fake_schema_v2_output(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binary = root / "fake-yatp-sim"
            binary.write_text(
                """#!/usr/bin/env python3
import json
import sys

assignments = {}
for index, argument in enumerate(sys.argv):
    if argument == "--set":
        field, value = sys.argv[index + 1].split("=", 1)
        assignments[field] = value
summary = {
    "schema_version": 2,
    "config": {"duration": "1s"},
    "run_manifest": {
        "effective_cpuset": "0,2,4,6",
        "source_dirty": False,
        "source_commit": "abc123",
    },
    "summary": {"total": {"tasks": [{"suppressed": 0}]}},
}
with open(assignments["summary-path"], "w", encoding="utf-8") as output:
    json.dump(summary, output)
with open(assignments["report-path"], "w", encoding="utf-8") as output:
    output.write("report")
"""
            )
            os.chmod(binary, 0o755)
            config = root / "workload.toml"
            config.write_text('duration = "1s"\n')
            output = root / "evidence"
            point = {
                "axes": {},
                "repeat": 1,
                "repeat_seed": 20260826,
                "key": "fakepoint",
            }

            manifest = sweep.run_point(
                point,
                1,
                binary,
                config,
                output,
                5.0,
                [],
                [],
                None,
                True,
                "abc123",
                True,
            )

            self.assertEqual(manifest["status"], "success")
            self.assertEqual(manifest["repeat_seed"], 20260826)
            self.assertIsNotNone(manifest["summary_sha256"])
            self.assertIsNotNone(manifest["report_sha256"])
            resumed = sweep.run_point(
                point,
                1,
                binary,
                config,
                output,
                5.0,
                [],
                [],
                None,
                True,
                "abc123",
                True,
            )
            self.assertTrue(resumed["resumed"])


if __name__ == "__main__":
    unittest.main()
