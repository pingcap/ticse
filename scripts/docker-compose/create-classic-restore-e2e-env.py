#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
# Modifications Copyright 2026 PingCAP, Inc.

"""Resolve the existing smoke stack into an isolated two-Worker E2E project.

This only writes configuration. It never starts, stops, or deletes containers.
The output contains local test credentials and must remain private.
"""

import argparse
import copy
import json
import os
from pathlib import Path
import re
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--manual-worker-registration", action="store_true",
                        help="disable Worker heartbeats for proxy-controlled fault cases")
    args = parser.parse_args()
    if not re.fullmatch(r"classic-restore-e2e-[a-z0-9-]+", args.project):
        parser.error("project must start with classic-restore-e2e-")
    directory = Path(__file__).resolve().parent
    command = ["docker", "compose"]
    for name in ("docker-compose.yml", "docker-compose.classic-restore.yml",
                 "docker-compose.restore-region.yml"):
        command.extend(["-f", str(directory / name)])
    command.extend(["config", "--format", "json"])
    environment = dict(os.environ, TIKV_COMPOSE_IMAGE=args.image)
    config = json.loads(subprocess.check_output(command, env=environment))
    config["name"] = args.project
    # Resolved Compose configs contain explicit names; changing only the
    # project would otherwise keep using the original cluster's volumes.
    for category in ("networks", "volumes"):
        for name, value in config[category].items():
            value["name"] = f"{args.project}_{name}"
            if value.get("external"):
                raise ValueError(f"refusing external {category}: {name}")
    services = config["services"]
    second = copy.deepcopy(services["tikv-worker"])
    second["volumes"] = [
        dict(volume, source="tikv-worker-2-data")
        if volume["type"] == "volume" else volume
        for volume in second["volumes"]
    ]
    services["tikv-worker-2"] = second
    if args.manual_worker_registration:
        for name in ("tikv-worker", "tikv-worker-2"):
            registration = "s/^register = false/register = true/"
            if not any(registration in arg for arg in services[name]["command"]):
                raise ValueError(f"Worker registration command changed: {name}")
            services[name]["command"] = [
                argument.replace(registration,
                                 "s/^register = false/register = false/")
                for argument in services[name]["command"]
            ]
    config["volumes"]["tikv-worker-2-data"] = {
        "name": f"{args.project}_tikv-worker-2-data"
    }
    ports = {
        "minio": {9000: 39000, 9001: 39001},
        "pd": {2379: 32379, 2380: 32380},
        "tidb-system": {4000: 34000, 10080: 30080},
        "tidb-normal": {4000: 34001, 10080: 30081},
        "tikv-worker": {19000: 39010},
        "tikv-worker-2": {19000: 39011},
    }
    for index in range(1, 4):
        ports[f"tikv-{index}"] = {20160: 30160 + index, 20180: 30180 + index}
    for name, service in services.items():
        service.pop("container_name", None)
        service["ports"] = [
            {"host_ip": "127.0.0.1", "target": target,
             "published": str(published), "protocol": "tcp"}
            for target, published in ports.get(name, {}).items()
        ]
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as output:
        os.chmod(args.output, 0o600)
        json.dump(config, output, indent=2)
        output.write("\n")
    print(args.output)


if __name__ == "__main__":
    main()
