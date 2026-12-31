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

from controller import Policy, Sample, parse_args


class PolicyTests(unittest.TestCase):
    def test_policy_arguments(self):
        args, policy = parse_args(["demo"])
        self.assertFalse(args.apply)
        self.assertEqual(vars(policy), vars(Policy()))
        args, policy = parse_args(["demo", "--apply", "--maximum", "3", "--up-window", "10"])
        self.assertTrue(args.apply)
        self.assertEqual((policy.maximum, policy.up_window), (3, 10))

    def test_out_of_range_replicas_hold_direction(self):
        for count, available in [(3, 0), (1, 10)]:
            policy = Policy(minimum=2, maximum=2)
            samples = [Sample(10, available, 0, 0)] * count
            self.assertEqual(policy.decide(0, count, samples), count)
            self.assertEqual(policy.decide(301, count, samples), count)

    def test_sustained_pressure_and_recovery(self):
        for pressure in ([Sample(10, 1, 0, 0)] * 2, [Sample(10, 9, 1, 0), Sample(10, 10, 0, 0)]):
            policy = Policy()
            idle = [Sample(10, 10, 0, 0)] * 2
            self.assertEqual(policy.decide(0, 2, pressure), 2)
            self.assertEqual(policy.decide(10, 2, idle), 2)
            self.assertEqual(policy.decide(20, 2, pressure), 2)
            self.assertEqual(policy.decide(50, 2, pressure), 3)
            policy.last_change = 50
            self.assertEqual(policy.decide(55, 3, pressure), 3)
            self.assertEqual(policy.decide(60, 3, []), 3)
            self.assertEqual(policy.decide(65, 3, idle + idle[:1]), 3)
            self.assertEqual(policy.decide(365, 3, idle + idle[:1]), 2)

    def test_fair_rejections_restart_idle_window(self):
        policy = Policy()
        for now, rejected, desired in [(0, 0, 2), (300, 7, 2), (600, 0, 2),
                                       (899, 0, 2), (900, 0, 1)]:
            samples = [Sample(32, 30, 0, rejected), Sample(32, 30, 0, 0)]
            self.assertEqual(policy.decide(now, 2, samples), desired)

    def test_missing_scrape_clears_idle_baseline(self):
        policy = Policy()
        idle = [Sample(32, 32, 0, 0)] * 2
        for now, samples, desired in [(0, idle, 2), (299, [], 2), (300, idle, 2),
                                      (599, idle, 2), (600, idle, 1)]:
            self.assertEqual(policy.decide(now, 2, samples), desired)

    def test_bounds_and_missing_data(self):
        policy = Policy(minimum=2, maximum=2)
        for sample in ([], [Sample(0, 0, 0, 0)] * 2, [Sample(10, 0, 0, 0)] * 2, [Sample(10, 10, 0, 0)] * 2):
            for now in (0, 600):
                self.assertEqual(policy.decide(now, 2, sample), 2)

    def test_single_worker_requires_distinct_scrapes(self):
        from unittest.mock import patch

        policy = Policy()
        for now, stamp, worker, desired in [
            (0, 0, "a", 1), (5, 0, "a", 1), (10, 10, "b", 1), (15, 15, "b", 2)
        ]:
            with patch("controller.time.monotonic", return_value=now):
                self.assertEqual(policy.observe({"ip": worker}, [Sample(10, 2, 0, 0)], [stamp]), desired)

    def test_cooldown_and_short_burst(self):
        p = Policy()
        self.assertEqual(p.decide(0, 1, [Sample(10, 5, 1, 0)]), 1)
        self.assertEqual(p.decide(5, 1, [Sample(10, 10, 0, 0)]), 1)
        p.last_change = 5
        for t in (10, 34, 35):
            self.assertEqual(p.decide(t, 2, [Sample(10, 5, 1, 0)] * 2), 3 if t == 35 else 2)

    def test_optional_zero_counter_requires_complete_gauges(self):
        from unittest.mock import patch
        from controller import METRICS, REJECTIONS, read_metrics

        def row(name, value):
            return {"metric": {"instance": "a", "__name__": name}, "value": [100, str(value)]}

        rows = [row("tikv_worker_limiter_" + m, v) for m, v in zip(METRICS, (32, 30, 0))]
        for gauges, expected in [(rows, [Sample(32, 30, 0, 0)]),
                                 (rows + [row(REJECTIONS, 8)], [Sample(32, 30, 0, 8)]),
                                 (rows[:-1], [])]:
            with patch("controller.time.time", return_value=100), patch("controller.urlopen") as query:
                query.return_value.__enter__.return_value.read.side_effect = [
                    json.dumps({"data": {"result": data}}) for data in ([row("stamp", 99)], gauges, [row("stamp", 99)])
                ]
                self.assertEqual(read_metrics("http://localhost", {"a": "id"})[0], expected)
                self.assertIn(REJECTIONS, query.call_args_list[1][0][0])

    def test_recovery_scrape_between_queries_discards_pressure(self):
        from unittest.mock import patch
        from controller import METRICS, read_metrics

        def row(name, value):
            return {"metric": {"instance": "a", "__name__": name}, "value": [100, str(value)]}

        busy = [row("tikv_worker_limiter_" + m, v) for m, v in zip(METRICS, (32, 0, 1))]
        with patch("controller.time.time", return_value=100), patch("controller.urlopen") as query:
            query.return_value.__enter__.return_value.read.side_effect = [
                json.dumps({"data": {"result": data}})
                for data in ([row("stamp", 94)], busy, [row("stamp", 99)])
            ]
            self.assertEqual(read_metrics("http://localhost", {"a": "id"}), ([], []))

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
                json.dumps({"data": {"result": data}}) for data in (stamps, rows, stamps)
            ]
            self.assertEqual(read_metrics("http://localhost", {"a": "id"}), ([], []))


    def test_failed_post_resize_read_preserves_cooldown(self):
        from unittest.mock import patch
        from controller import main

        args, policy = parse_args(["demo", "--apply"])
        workers = {"a": "one", "b": "two"}
        idle = [Sample(32, 32, 0, 0)] * 2
        with patch("controller.parse_args", return_value=(args, policy)), patch(
            "controller.Compose"
        ) as compose, patch("controller.read_metrics", return_value=(idle, [300, 300])), patch(
            "controller.time.monotonic", return_value=300
        ), patch("controller.time.sleep", side_effect=StopIteration), patch("builtins.print"):
            policy.observe = lambda *_: 1
            compose.return_value.workers.side_effect = [workers, RuntimeError("cannot read replicas")]
            with self.assertRaises(StopIteration):
                main()
            compose.return_value.resize.assert_called_once_with(workers, 1)
        busy = [Sample(32, 0, 1, 0)]
        self.assertEqual(policy.decide(305, 1, busy), 1)
        self.assertEqual(policy.decide(310, 1, busy), 1)
        self.assertEqual(policy.decide(330, 1, busy), 2)


class ResizeTests(unittest.TestCase):
    def setUp(self):
        from unittest.mock import patch
        from controller import Compose

        self.compose = Compose("test")
        self.workers = {"10.0.0.1:19000": "peer", "10.0.0.2:19000": "target"}
        self.probe = ("exec", "-T", "copr-router", "wget", "-T", "3", "-t", "1",
                      "-qO", "/dev/null", "http://10.0.0.1:19000/readyz")
        compose_run = patch.object(self.compose, "run")
        docker_run = patch("controller.subprocess.run")
        self.addCleanup(compose_run.stop)
        self.addCleanup(docker_run.stop)
        self.compose_run = compose_run.start()
        self.docker = docker_run.start()

    def test_scale_in_checks_ready_peer_then_stops_and_removes_worker(self):
        from unittest.mock import Mock, call

        operations = Mock()
        operations.attach_mock(self.compose_run, "probe")
        operations.attach_mock(self.docker, "docker")
        self.compose.resize(self.workers, 1)
        self.assertEqual(operations.mock_calls, [
            call.probe(*self.probe),
            call.docker(["docker", "stop", "-t", "60", "target"], check=True),
            call.docker(["docker", "rm", "-v", "target"], check=True),
        ])

    def test_scale_in_holds_without_ready_peer(self):
        from subprocess import CalledProcessError

        self.compose_run.side_effect = CalledProcessError(1, self.probe)
        with self.assertRaisesRegex(RuntimeError, "no ready peer"):
            self.compose.resize(self.workers, 1)
        self.compose_run.assert_called_once_with(*self.probe)
        self.docker.assert_not_called()

    def test_scale_in_does_not_remove_worker_when_stop_fails(self):
        from subprocess import CalledProcessError

        stop = ["docker", "stop", "-t", "60", "target"]
        self.docker.side_effect = CalledProcessError(1, stop)
        with self.assertRaises(CalledProcessError):
            self.compose.resize(self.workers, 1)
        self.docker.assert_called_once_with(stop, check=True)

    def test_stopped_worker_blocks_scaling_even_with_a_healthy_status(self):
        from unittest.mock import patch

        self.compose_run.return_value = "target"
        stopped = {"Id": "target", "State": {"Running": False, "Health": {"Status": "healthy"}}}
        with patch("controller.subprocess.check_output", return_value=json.dumps([stopped])):
            with self.assertRaisesRegex(RuntimeError, "waiting for removal of stopped worker target"):
                self.compose.workers()

    def test_scale_up_respects_running_router_capacity(self):
        from unittest.mock import call

        self.compose_run.return_value = "2"
        workers = {"10.0.0.1:19000": "peer"}
        slots = call("exec", "-T", "copr-router", "printenv", "COPR_ROUTER_SLOTS")
        with self.assertRaisesRegex(RuntimeError, "exceed the 2 HAProxy slots"):
            self.compose.resize(workers, 3)
        self.assertEqual(self.compose_run.call_args_list, [slots])
        self.compose_run.reset_mock()
        self.compose.resize(workers, 2)
        self.assertEqual(self.compose_run.call_args_list, [
            slots,
            call("up", "-d", "--no-deps", "--no-recreate", "--wait",
                 "--scale", "copr-worker=2", "copr-worker"),
        ])
