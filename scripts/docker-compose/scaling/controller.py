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

"""Scale the Compose coprocessor pool from per-worker Prometheus samples."""

import argparse
import json
import subprocess
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parent.parent
METRICS = ("global_permits_limit", "global_available_permits", "exhausted_keyspaces")


class Policy:
    def __init__(self, minimum=1, maximum=5, high=.8, low=.4, fraction=.5,
                 up_window=30, down_window=300, cooldown=60):
        self.minimum, self.maximum = minimum, maximum
        self.high, self.low, self.fraction = high, low, fraction
        self.up_window, self.down_window, self.cooldown = up_window, down_window, cooldown
        self.last_change = float("-inf")
        self.since = {}

    def decide(self, now, count, samples):
        if len(samples) != count or not count:
            self.since.clear()
            return count
        capacity = sum(limit for limit, _, _ in samples)
        if any(limit <= 0 or available < 0 or available > limit or exhausted < 0
               for limit, available, exhausted in samples):
            self.since.clear()
            return count
        usage = 1 - sum(available for _, available, _ in samples) / capacity
        fraction = sum(exhausted > 0 for _, _, exhausted in samples) / count
        conditions = dict(global_busy=usage >= self.high, keyspace_busy=fraction >= self.fraction,
                          idle=usage < self.low and fraction == 0)
        for name, active in conditions.items():
            if active:
                self.since.setdefault(name, now)
            else:
                self.since.pop(name, None)
        if now - self.last_change < self.cooldown:
            return count
        if any(now - self.since.get(k, now) >= self.up_window
               for k in ("global_busy", "keyspace_busy")):
            return min(self.maximum, count + 1)
        if now - self.since.get("idle", now) >= self.down_window:
            return max(self.minimum, count - 1)
        return count


def read_metrics(url, workers):
    def fetch(expr):
        with urlopen(url + "/api/v1/query?" + urlencode({"query": expr}), timeout=4) as response:
            return json.load(response)["data"]["result"]

    values = {}
    for metric in METRICS:
        expr = 'tikv_worker_limiter_' + metric + '{job="coprocessor-worker",type="coprocessor"}'
        fresh = expr + ' and (time() - timestamp(' + expr + ') < 15)'
        values[metric] = {row["metric"]["instance"]: int(row["value"][1]) for row in fetch(fresh)}
        if set(values[metric]) != set(workers):
            return []
    return [tuple(values[m][ip] for m in METRICS) for ip in workers]


class Compose:
    def __init__(self, project):
        self.cmd = ["docker", "compose", "-p", project, "-f", "docker-compose.yml", "-f", "benchmark.yml"]

    def run(self, *args):
        return subprocess.check_output(self.cmd + list(args), cwd=ROOT, text=True).strip()

    def workers(self):
        ids = self.run("ps", "--all", "-q", "copr-worker").split()
        if not ids:
            raise RuntimeError("empty worker pool")
        containers = json.loads(subprocess.check_output(["docker", "inspect", *ids]))
        workers = {}
        for container in containers:
            if container["State"]["Health"]["Status"] != "healthy":
                raise RuntimeError("waiting for healthy replicas")
            network, = container["NetworkSettings"]["Networks"].values()
            workers[network["IPAddress"] + ":19000"] = container["Id"]
        return workers

    def resize(self, workers, desired):
        if desired > len(workers):
            self.run("up", "-d", "--no-deps", "--no-recreate", "--wait",
                     "--scale", f"copr-worker={desired}", "copr-worker")
            return
        address, container = next(reversed(workers.items()))
        ip = address.split(":")[0]
        marker = ROOT / "scaling" / ("drain-" + ip)
        marker.touch()
        try:
            for _ in range(60):
                if self.run("exec", "-T", "copr-router", "wget", "-qO-", "http://localhost:19000/idle/" + ip) == "idle":
                    subprocess.run(["docker", "stop", "-t", "60", container], check=True)
                    subprocess.run(["docker", "rm", "-v", container], check=True)
                    return
                time.sleep(1)
            raise RuntimeError("drain timed out")
        finally:
            marker.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("project")
    parser.add_argument("--prometheus", default="http://127.0.0.1:9090")
    parser.add_argument("--apply", action="store_true")
    for key, default in vars(Policy()).items():
        if key not in ("last_change", "since"):
            parser.add_argument("--" + key.replace("_", "-"), type=type(default), default=default)
    args = parser.parse_args()
    compose = Compose(args.project)
    policy = Policy(**{key: value for key, value in vars(args).items()
                       if key not in ("project", "prometheus", "apply")})
    if not 0 < policy.fraction <= 1 or not 0 <= policy.low < policy.high <= 1:
        parser.error("invalid utilization thresholds")
    if min(policy.up_window, policy.down_window, policy.cooldown) <= 0:
        parser.error("durations must be positive")
    if not 1 <= policy.minimum <= policy.maximum:
        parser.error("invalid replica range")
    while True:
        try:
            workers = compose.workers()
            samples = read_metrics(args.prometheus, workers)
            desired = policy.decide(time.monotonic(), len(workers), samples)
            print(f"workers={workers.keys()} samples={samples} desired={desired}", flush=True)
            if args.apply and desired != len(workers):
                compose.resize(workers, desired)
                policy.last_change = time.monotonic()
                policy.since.clear()
        except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError, KeyError) as error:
            policy.since.clear()
            print(f"holding replicas: {error}", flush=True)
        time.sleep(5)


if __name__ == "__main__":
    main()
