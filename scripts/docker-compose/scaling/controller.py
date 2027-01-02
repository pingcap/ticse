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
import math
import subprocess
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parent.parent
POLL_SECONDS = 5
COOLDOWN_SECONDS = 30
SCALE_IN_SECONDS = 300
JOB = '{job="coprocessor-worker"}'
CPU_QUERY = (
    f'rate(process_cpu_seconds_total{JOB}[30s]) / tikv_worker_cpu_cores_quota{JOB}'
    f' and (up{JOB} == 1) and (time() - timestamp(up{JOB}) < 15)'
)


def average_cpu(url, workers):
    query = urlencode({"query": CPU_QUERY})
    with urlopen(f"{url}/api/v1/query?{query}", timeout=4) as response:
        rows = json.load(response)["data"]["result"]
    usage = {row["metric"]["instance"]: float(row["value"][1]) for row in rows}
    if len(rows) != len(workers) or usage.keys() != workers.keys():
        raise RuntimeError("waiting for CPU samples from all workers")
    if any(not math.isfinite(value) or value < 0 for value in usage.values()):
        raise RuntimeError("invalid worker CPU usage")
    return round(math.fsum(usage.values()) / len(workers), 12)


class Compose:
    def __init__(self, project):
        self.cmd = ["docker", "compose", "-p", project, "-f", "docker-compose.yml"]

    def run(self, *args):
        return subprocess.check_output(self.cmd + list(args), cwd=ROOT, text=True).strip()

    def workers(self):
        ids = self.run("ps", "--all", "--no-trunc", "-q", "copr-worker").split()
        if not ids:
            raise RuntimeError("empty worker pool")
        containers = json.loads(subprocess.check_output(["docker", "inspect", *ids]))
        workers = {}
        for container in containers:
            state = container["State"]
            if not state["Running"]:
                raise RuntimeError(f"waiting for removal of stopped worker {container['Id']}")
            if state["Health"]["Status"] != "healthy":
                raise RuntimeError("waiting for healthy replicas")
            network, = container["NetworkSettings"]["Networks"].values()
            workers[network["IPAddress"] + ":19000"] = container["Id"]
        return workers

    def worker_ready(self, address):
        try:
            self.run("exec", "-T", "copr-router", "wget", "-T", "3", "-t", "1",
                     "-qO", "/dev/null", f"http://{address}/readyz")
        except subprocess.CalledProcessError:
            return False
        return True

    def resize(self, workers, desired):
        if desired > len(workers):
            slots = int(self.run("exec", "-T", "copr-router", "printenv", "COPR_ROUTER_SLOTS"))
            if desired > slots:
                raise RuntimeError(f"{desired} workers exceed the {slots} HAProxy slots")
            self.run("up", "-d", "--no-deps", "--no-recreate", "--wait",
                     "--scale", f"copr-worker={desired}", "copr-worker")
            return

        address, container = next(reversed(workers.items()))
        if not any(peer != address and self.worker_ready(peer) for peer in workers):
            raise RuntimeError("no ready peer for scale-in")
        subprocess.run(["docker", "stop", "-t", "60", container], check=True)
        subprocess.run(["docker", "rm", "-v", container], check=True)


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("project")
    parser.add_argument("--decision-log", type=Path)
    parser.add_argument("--prometheus", default="http://127.0.0.1:9090")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--minimum", type=int, default=1)
    parser.add_argument("--maximum", type=int, default=5)
    args = parser.parse_args(argv)
    if not 1 <= args.minimum <= args.maximum:
        parser.error("invalid replica range")
    return args


def main():
    args = parse_args()
    compose = Compose(args.project)
    previous_workers = {}
    idle_since = None
    cooldown_until = 0
    while True:
        event = dict(time=time.time(), action="hold")
        try:
            workers = compose.workers()
            count = len(workers)
            cpu = average_cpu(args.prometheus, workers)
            # Assume the same load is redistributed across equal-quota workers.
            projected = round(cpu * count / (count - 1), 12) if count > 1 else None
            now = time.monotonic()
            if workers != previous_workers:
                idle_since = None
                previous_workers = workers
            if count > args.minimum and projected < 0.60:
                if idle_since is None:
                    idle_since = now
            else:
                idle_since = None

            desired = count
            if now >= cooldown_until:
                if cpu > 0.80 and count < args.maximum:
                    desired += 1
                elif idle_since is not None and now - idle_since >= SCALE_IN_SECONDS:
                    desired -= 1

            event.update(workers=sorted(workers), current=count, desired=desired,
                         average_cpu=cpu, projected_cpu=projected)
            if args.apply and desired != count:
                event["action"] = "resize"
                compose.resize(workers, desired)
                cooldown_until = time.monotonic() + COOLDOWN_SECONDS
                idle_since = None
                event.update(completed=time.time(), replicas=len(compose.workers()))
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError,
                KeyError, TypeError, IndexError) as error:
            idle_since = None
            event["error"] = str(error)
        line = json.dumps(event)
        print(line, flush=True)
        if args.decision_log:
            try:
                with args.decision_log.open("a") as log:
                    print(line, file=log)
            except OSError as error:
                print(f"decision log failed: {error}", flush=True)
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
