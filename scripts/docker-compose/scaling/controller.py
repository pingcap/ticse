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
from collections import namedtuple
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parent.parent
METRICS = ("global_permits_limit", "global_available_permits", "exhausted_keyspaces")
REJECTIONS = "tikv_worker_coprocessor_capacity_rejections_total"
Sample = namedtuple("Sample", "limit available exhausted rejections")


class Policy:
    def __init__(self, minimum=1, maximum=5, high=.8, low=.4, fraction=.5,
                 up_window=5, down_window=300, cooldown=30):
        self.minimum, self.maximum = minimum, maximum
        self.high, self.low, self.fraction = high, low, fraction
        self.up_window, self.down_window, self.cooldown = up_window, down_window, cooldown
        self.last_change = float("-inf")
        self.since = {}
        self.members = ()
        self.rejections = None
        self.first_scrape = {}
        self.signals = {}

    def observe(self, workers, samples, timestamps):
        members = tuple(sorted(workers.items()))
        if members != self.members:
            self.since.clear()
            self.members = members
            self.rejections = None
        return self.decide(time.monotonic(), len(workers), samples, timestamps)

    def decide(self, now, count, samples, timestamps=None):
        self.signals = {}
        if len(samples) != count or not count:
            self.since.clear()
            self.rejections = None
            return count
        capacity = sum(row.limit for row in samples)
        if any(row.limit <= 0 or not 0 <= row.available <= row.limit or row.exhausted < 0
               or row.rejections < 0 for row in samples):
            self.since.clear()
            self.rejections = None
            return count
        usage = 1 - sum(row.available for row in samples) / capacity
        fraction = sum(row.exhausted > 0 for row in samples) / count
        # Fair-pool rejection can occur with spare semaphore capacity.
        rejections = tuple(row.rejections for row in samples)
        if rejections != self.rejections:
            self.since.pop("idle", None)
        self.rejections = rejections
        conditions = dict(global_busy=usage >= self.high, keyspace_busy=fraction >= self.fraction,
                          idle=usage < self.low and fraction == 0)
        self.signals = dict(utilization=usage, exhausted_fraction=fraction)
        # The latest first scrape and earliest current scrape bound the
        # interval supported by observations from every replica.
        first = max(timestamps) if timestamps else now
        latest = min(timestamps) if timestamps else now
        for name, active in conditions.items():
            if active:
                if name not in self.since:
                    self.since[name] = now
                    self.first_scrape[name] = first
            else:
                self.since.pop(name, None)
        self.signals["duration"] = {
            k: max(0, min(now - t, latest - self.first_scrape[k]))
            for k, t in self.since.items()
        }
        if now - self.last_change < self.cooldown:
            return count
        if any(self.signals["duration"].get(k, 0) >= self.up_window
               for k in ("global_busy", "keyspace_busy")):
            return count + 1 if count < self.maximum else count
        if self.signals["duration"].get("idle", 0) >= self.down_window:
            return count - 1 if count > self.minimum else count
        return count


def read_metrics(url, workers):
    query_time = time.time()

    def fetch(expr):
        with urlopen(url + "/api/v1/query?" + urlencode({"query": expr, "time": query_time}), timeout=4) as response:
            return json.load(response)["data"]["result"]

    expr = '{__name__=~"tikv_worker_limiter_(' + '|'.join(METRICS) + ')",job="coprocessor-worker",type="coprocessor"}'
    expr += ' or ' + REJECTIONS + '{job="coprocessor-worker"}'

    # All three gauges come from one scrape. Select one to avoid duplicate
    # label sets when timestamp() removes the metric name.
    stamp_query = 'timestamp(tikv_worker_limiter_global_permits_limit{job="coprocessor-worker",type="coprocessor"})'

    def timestamps():
        return {r["metric"]["instance"]: float(r["value"][1]) for r in fetch(stamp_query)}

    times = timestamps()
    rows = fetch(expr)
    values = {}
    for row in rows:
        labels = row["metric"]
        key = (labels["instance"], labels["__name__"])
        if key in values:
            return [], []
        values[key] = int(row["value"][1])
    replicas = sorted(workers)
    expected = {(ip, "tikv_worker_limiter_" + metric) for ip in replicas for metric in METRICS}
    # The worker omits zero counters. Require all capacity gauges as well.
    for ip in replicas:
        values.setdefault((ip, REJECTIONS), 0)
        expected.add((ip, REJECTIONS))
    if set(values) != expected:
        return [], []
    # A scrape can commit between instant queries even at a fixed evaluation time.
    if times != timestamps():
        return [], []
    if set(times) != set(workers) or any(not 0 <= query_time - t < 15 for t in times.values()):
        return [], []
    samples = [
        Sample(*(values[ip, "tikv_worker_limiter_" + m] for m in METRICS), values[ip, REJECTIONS])
        for ip in replicas
    ]
    return samples, [times[ip] for ip in replicas]


class Compose:
    def __init__(self, project):
        self.cmd = ["docker", "compose", "-p", project, "-f", "docker-compose.yml"]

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

    def router_status(self, route, ip):
        return self.run("exec", "-T", "copr-router", "wget", "-T", "3", "-t", "1",
                        "-qO-", f"http://127.0.0.1:19000/{route}/{ip}")

    def reconcile(self):
        for marker in (ROOT / "scaling").glob("drain-*"):
            ip = marker.name[len("drain-"):]
            if self.router_status("removed", ip) != "removed":
                raise RuntimeError(f"waiting for removal of {ip}")
            marker.unlink(missing_ok=True)

    def resize(self, workers, desired):
        if desired > len(workers):
            self.run("up", "-d", "--no-deps", "--no-recreate", "--wait",
                     "--scale", f"copr-worker={desired}", "copr-worker")
            return
        address, container = next(reversed(workers.items()))
        ip = address.split(":")[0]
        marker = ROOT / "scaling" / ("drain-" + ip)
        if self.router_status("idle", ip) != "available":
            raise RuntimeError("no ready peer for scale-in")
        marker.touch(exist_ok=False)
        stopping = False
        try:
            for _ in range(60):
                status = self.router_status("idle", ip)
                if status == "unsafe":
                    raise RuntimeError("lost ready peer during drain")
                if status == "idle":
                    stopping = True
                    subprocess.run(["docker", "stop", "-t", "60", container], check=True)
                    subprocess.run(["docker", "rm", "-v", container], check=True)
                    return
                time.sleep(1)
            raise RuntimeError("drain timed out")
        finally:
            if not stopping:
                marker.unlink(missing_ok=True)


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("project")
    parser.add_argument("--decision-log", type=Path)
    parser.add_argument("--prometheus", default="http://127.0.0.1:9090")
    parser.add_argument("--apply", action="store_true")
    defaults = Policy()
    options = ("minimum", "maximum", "high", "low", "fraction", "up_window", "down_window", "cooldown")
    for key in options:
        default = getattr(defaults, key)
        parser.add_argument("--" + key.replace("_", "-"), type=type(default), default=default)
    args = parser.parse_args(argv)
    policy = Policy(**{key: getattr(args, key) for key in options})
    if not 0 < policy.fraction <= 1 or not 0 <= policy.low < policy.high <= 1:
        parser.error("invalid utilization thresholds")
    if min(policy.up_window, policy.down_window, policy.cooldown) <= 0:
        parser.error("durations must be positive")
    if not 1 <= policy.minimum <= policy.maximum:
        parser.error("invalid replica range")
    return args, policy


def main():
    args, policy = parse_args()
    compose = Compose(args.project)
    while True:
        event = dict(time=time.time(), action="hold")
        try:
            if args.apply:
                compose.reconcile()
            workers = compose.workers()
            samples, stamps = read_metrics(args.prometheus, workers)
            desired = policy.observe(workers, samples, stamps)
            event.update(workers=sorted(workers), samples=samples, timestamps=stamps,
                         current=len(workers), desired=desired, **policy.signals)
            print(f"workers={workers.keys()} samples={samples} desired={desired}", flush=True)
            if not policy.signals:
                event["reason"] = "missing or invalid capacity samples"
            if args.apply and desired != len(workers):
                event["action"] = "resize"
                compose.resize(workers, desired)
                policy.last_change = time.monotonic()
                policy.since.clear()
                compose.reconcile()
                event.update(completed=time.time(), replicas=len(compose.workers()))
        except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError, KeyError) as error:
            policy.since.clear()
            policy.rejections = None
            event["error"] = str(error)
            print(f"holding replicas: {error}", flush=True)
        if args.decision_log:
            try:
                with args.decision_log.open("a") as log:
                    print(json.dumps(event), file=log)
            except OSError as error:
                print(f"decision log failed: {error}", flush=True)
        time.sleep(5)


if __name__ == "__main__":
    main()
