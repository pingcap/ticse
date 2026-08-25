from __future__ import annotations

import subprocess
import unittest
from pathlib import Path

DETAILS_JSON = Path(__file__).parent.parent / "tikv_details.json"


class InstanceLegendContractsTest(unittest.TestCase):
    def test_per_instance_series_include_instance_in_legend(self):
        result = subprocess.run(
            [
                "jq",
                "-r",
                r"""[.. | objects | .targets[]?] as $targets |
                ["tikv_concurrency_manager_max_ts",
                 "tikv_concurrency_manager_max_ts_limit",
                 "tikv_pressure_stall_average",
                 "tikv_scheduler_tokio_pool_mean_first_poll_delay_seconds",
                 "tikv_scheduler_tokio_pool_mean_idle_duration_seconds",
                 "tikv_scheduler_tokio_pool_mean_poll_duration_seconds",
                 "tikv_scheduler_tokio_pool_mean_scheduled_duration_seconds",
                 "tikv_tokio_pool_mean_first_poll_delay_seconds",
                 "tikv_tokio_pool_mean_idle_duration_seconds",
                 "tikv_tokio_pool_mean_poll_duration_seconds",
                 "tikv_tokio_pool_mean_scheduled_duration_seconds"] as $direct |
                [$targets[] | . as $target | select(
                    ($target.expr | test("by \\([^)]*instance")) or
                    any($direct[]; . as $metric |
                        ($target.expr | contains($metric))))] as $per_instance |
                ($per_instance | length > 0) and
                all($per_instance[];
                    ((.legendFormat // "") | contains("instance")))""",
                str(DETAILS_JSON),
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "true")


if __name__ == "__main__":
    _ = unittest.main()
