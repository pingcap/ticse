# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json
import unittest

from controller import Policy


class PolicyTests(unittest.TestCase):
    def test_sustained_pressure_and_recovery(self):
        for pressure in ([(10, 1, 0)] * 2, [(10, 9, 1), (10, 10, 0)]):
            policy = Policy()
            idle = [(10, 10, 0)] * 2
            self.assertEqual(policy.decide(0, 2, pressure), 2)
            self.assertEqual(policy.decide(10, 2, idle), 2)
            self.assertEqual(policy.decide(20, 2, pressure), 2)
            self.assertEqual(policy.decide(50, 2, pressure), 3)
            policy.last_change = 50
            self.assertEqual(policy.decide(55, 3, pressure), 3)
            self.assertEqual(policy.decide(60, 3, []), 3)
            self.assertEqual(policy.decide(65, 3, idle + idle[:1]), 3)
            self.assertEqual(policy.decide(365, 3, idle + idle[:1]), 2)

    def test_bounds_and_missing_data(self):
        policy = Policy(minimum=2, maximum=2)
        for sample in ([], [(0, 0, 0)] * 2, [(10, 0, 0)] * 2, [(10, 10, 0)] * 2):
            for now in (0, 600):
                self.assertEqual(policy.decide(now, 2, sample), 2)

    def test_single_worker_requires_distinct_scrapes(self):
        from unittest.mock import patch

        policy = Policy()
        for now, stamp, worker, desired in [
            (0, 0, "a", 1), (5, 0, "a", 1), (10, 10, "b", 1), (15, 15, "b", 2)
        ]:
            with patch("controller.time.monotonic", return_value=now):
                self.assertEqual(policy.observe({"ip": worker}, [(10, 2, 0)], [stamp]), desired)

    def test_cooldown_and_short_burst(self):
        p = Policy()
        self.assertEqual(p.decide(0, 1, [(10, 5, 1)]), 1)
        self.assertEqual(p.decide(5, 1, [(10, 10, 0)]), 1)
        p.last_change = 5
        for t in (10, 34, 35):
            self.assertEqual(p.decide(t, 2, [(10, 5, 1)] * 2), 3 if t == 35 else 2)

    def test_stale_metric_holds_replicas(self):
        from unittest.mock import patch
        from controller import METRICS, read_metrics

        rows = [{"metric": {"instance": "a", "__name__": "tikv_worker_limiter_" + m},
                 "value": [100, "1"]} for m in METRICS]
        stamps = [{"metric": {"instance": "a"}, "value": [100, "85"]}]
        with patch("controller.time.time", return_value=100), patch(
            "controller.urlopen"
        ) as query:
            query.return_value.__enter__.return_value.read.side_effect = [
                json.dumps({"data": {"result": data}}) for data in (rows, stamps)
            ]
            self.assertEqual(read_metrics("http://localhost", {"a": "id"}), ([], []))
