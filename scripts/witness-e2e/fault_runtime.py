#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Prepare reversible namespace-local process faults without rebuilding images.

Only the owned TiDBClusters' Operator reconciliation is paused. Services keep
running and PD scheduling remains active. Original commands/strategies are
restored before reconciliation is resumed; PVCs and resource requests never
change. This instrumentation is for low-density test clusters only.
"""

import argparse
import copy
import hashlib
import json
from pathlib import Path
import re
import time

from native_probe import require_idle
from witness_profile import fault_mode


ROOT = Path(__file__).resolve().parent
JOURNAL = "fault-runtime.json"
ANNOTATION = "witness-e2e-init-sha256"


def wrapped_command(original):
    """Pass the original argv to a waiting, signal-forwarding shell."""
    allowed = (["/bin/sh", "/usr/local/bin/tikv_start_script.sh"],
               ["/bin/sh", "/usr/local/bin/pd_start_script.sh"])
    if original not in allowed:
        raise RuntimeError("unrecognized service startup command; refusing to wrap it")
    service = (["--writable-tikv-config", "/etc/tikv/tikv.toml", *original]
               if original == allowed[0] else original)
    return ["/bin/sh", "-c", (ROOT / "test-init.sh").read_text(),
            "witness-e2e-test-init", *service]


class FaultRuntime:
    def __init__(self, experiment):
        self.e = experiment
        fault_mode(experiment.identity)
        require_idle(experiment)
        if experiment.suspended or experiment.policies:
            raise RuntimeError("restore active faults before preparing process instrumentation")
        experiment.verify_owner()
        self.identity = {key: experiment.state[key] for key in
                         ("run_id", "namespace", "owner_uid", "tikv_sha", "pd_sha")}
        self.wrapper_sha = hashlib.sha256((ROOT / "test-init.sh").read_bytes()).hexdigest()
        path = experiment.directory / JOURNAL
        if path.exists():
            self.journal = json.loads(path.read_text())
            if (self.journal.get("identity") != self.identity
                    or self.journal.get("wrapper_sha256") != self.wrapper_sha):
                raise RuntimeError("process instrumentation journal identity differs")
        else:
            self.journal = None

    def get(self, kind, name):
        return json.loads(self.e.kubectl(["get", kind, name, "-o", "json"]))

    def save(self):
        self.e.save(JOURNAL, self.journal)

    def patch(self, kind, name, current, operations):
        self.e.verify_owner()
        prefix = [{"op": "test", "path": "/metadata/uid", "value": current["metadata"]["uid"]},
                  {"op": "test", "path": "/metadata/resourceVersion",
                   "value": current["metadata"]["resourceVersion"]}]
        self.e.kubectl(["patch", kind, name, "--type=json", "-p",
                        json.dumps(prefix + operations)])

    def inventory(self):
        targets = {}
        for store in self.e.state["stores"].values():
            targets[store["pod"]] = ("tikv", "tikv-server", self.identity["tikv_sha"])
        for pod in self.e.state["pd_pods"]:
            targets[pod] = ("pd", "pd-server", self.identity["pd_sha"])
        if not targets:
            raise RuntimeError("no inventoried service pods")
        clusters = {}
        statefulsets = {}
        for pod_name, (container_name, binary, source) in sorted(targets.items()):
            pod = self.get("pod", pod_name)
            owner = pod["metadata"].get("ownerReferences", [])
            if len(owner) != 1 or owner[0]["kind"] != "StatefulSet":
                raise RuntimeError("service Pod is not owned by one StatefulSet")
            name = owner[0]["name"]
            stateful = self.get("statefulset", name)
            if stateful["metadata"]["uid"] != owner[0]["uid"]:
                raise RuntimeError("service StatefulSet identity differs")
            tc_owner = stateful["metadata"].get("ownerReferences", [])
            if (len(tc_owner) != 1 or tc_owner[0]["kind"] != "TidbCluster"
                    or tc_owner[0]["name"] not in self.e.identity["cluster_names"]):
                raise RuntimeError("service StatefulSet is outside the owned TiDBClusters")
            tc_name = tc_owner[0]["name"]
            tc = self.get("tidbcluster", tc_name)
            if tc["metadata"]["uid"] != tc_owner[0]["uid"]:
                raise RuntimeError("service TiDBCluster identity differs")
            clusters[tc_name] = {"uid": tc["metadata"]["uid"],
                                 "paused_present": "paused" in tc["spec"],
                                 "paused": tc["spec"].get("paused", False)}
            containers = stateful["spec"]["template"]["spec"]["containers"]
            index = next(i for i, value in enumerate(containers) if value["name"] == container_name)
            original = containers[index]["command"]
            wrapped_command(original)
            if stateful["spec"]["updateStrategy"]["type"] != "RollingUpdate":
                raise RuntimeError("process instrumentation requires a rolling StatefulSet")
            annotations = stateful["spec"]["template"]["metadata"].get("annotations", {})
            if ANNOTATION in annotations:
                raise RuntimeError("service already has unrelated process instrumentation")
            item = statefulsets.setdefault(name, {
                "uid": stateful["metadata"]["uid"], "cluster": tc_name,
                "container": container_name, "container_index": index,
                "command": original, "image": containers[index]["image"],
                "strategy": copy.deepcopy(stateful["spec"]["updateStrategy"]),
                "annotations_present": "annotations" in stateful["spec"]["template"]["metadata"],
                "binary": binary, "source": source, "pods": []})
            item["pods"].append(pod_name)
        return clusters, statefulsets

    def wait_runtime(self, item, *, wrapped):
        deadline = time.monotonic() + 600
        command = wrapped_command(item["command"]) if wrapped else item["command"]
        while True:
            self.e.verify_owner()
            complete = []
            for name in item["pods"]:
                encoded = self.e.kubectl(["get", "pod", name, "--ignore-not-found=true", "-o", "json"])
                if not encoded.strip():
                    continue
                pod = json.loads(encoded)
                container = next(c for c in pod["spec"]["containers"] if c["name"] == item["container"])
                if (container.get("command") != command or container["image"] != item["image"]
                        or not self.e.ready(pod)):
                    continue
                output = self.e.kubectl(["exec", name, "-c", item["container"], "--",
                                         "/" + item["binary"], "--version"])
                if not re.search(r"^Git Commit Hash:\s*" + re.escape(item["source"]) + r"\s*$",
                                 output, re.MULTILINE):
                    raise RuntimeError("instrumentation changed a service binary source")
                pid = self.e.kubectl(["exec", name, "-c", item["container"], "--",
                                      "sh", "-c", 'pidof "$1" || test "$?" -eq 1',
                                      "sh", item["binary"]]).strip()
                if not pid:
                    # A Pod without a readiness probe can be Ready while its
                    # original startup script still waits to launch the binary.
                    continue
                if not re.fullmatch(r"[1-9][0-9]*", pid) or (wrapped and pid == "1"):
                    raise RuntimeError("service is not an independently stoppable child")
                complete.append({"pod": name, "pod_uid": pod["metadata"]["uid"], "pid": pid})
            if len(complete) == len(item["pods"]):
                return complete
            if time.monotonic() >= deadline:
                raise RuntimeError("instrumentation rollout pending; inspect the same owned testbed")
            time.sleep(3)

    def roll(self, name, item, *, wrapped):
        self.e.verify_owner()
        tc = self.get("tidbcluster", item["cluster"])
        if tc["metadata"]["uid"] != self.journal["clusters"][item["cluster"]]["uid"] or not tc["spec"].get("paused"):
            raise RuntimeError("owned TiDBCluster reconciliation is not paused")
        current = self.get("statefulset", name)
        if current["metadata"]["uid"] != item["uid"]:
            raise RuntimeError("owned StatefulSet was replaced")
        index = item["container_index"]
        container = current["spec"]["template"]["spec"]["containers"][index]
        desired = wrapped_command(item["command"]) if wrapped else item["command"]
        alternate = item["command"] if wrapped else wrapped_command(item["command"])
        if (container["name"] != item["container"] or container["image"] != item["image"]
                or container["command"] not in (desired, alternate)):
            raise RuntimeError("service command or image changed outside this operation")
        strategy = copy.deepcopy(item["strategy"])
        strategy.setdefault("rollingUpdate", {})["partition"] = 0
        if current["spec"]["updateStrategy"] not in (item["strategy"], strategy):
            raise RuntimeError("service rolling strategy changed outside this operation")
        metadata = current["spec"]["template"]["metadata"]
        remove_marker = not wrapped and metadata.get("annotations", {}).get(ANNOTATION) == self.wrapper_sha
        if container["command"] != desired or remove_marker:
            operations = [{"op": "test", "path": f"/spec/template/spec/containers/{index}/command", "value": container["command"]},
                          {"op": "replace", "path": f"/spec/template/spec/containers/{index}/command", "value": desired},
                          {"op": "replace", "path": "/spec/updateStrategy", "value": strategy}]
            if wrapped:
                if "annotations" not in metadata:
                    operations.append({"op": "add", "path": "/spec/template/metadata/annotations", "value": {}})
                operations.append({"op": "add", "path": "/spec/template/metadata/annotations/" + ANNOTATION,
                                   "value": self.wrapper_sha})
            elif metadata.get("annotations", {}).get(ANNOTATION) == self.wrapper_sha:
                path = "/spec/template/metadata/annotations"
                if item["annotations_present"] or set(metadata["annotations"]) != {ANNOTATION}:
                    path += "/" + ANNOTATION
                operations.append({"op": "remove", "path": path})
            self.patch("statefulset", name, current, operations)
        evidence = self.wait_runtime(item, wrapped=wrapped)
        item["runtime"] = evidence
        self.save()
        if not wrapped:
            current = self.get("statefulset", name)
            self.patch("statefulset", name, current,
                       [{"op": "replace", "path": "/spec/updateStrategy", "value": item["strategy"]}])

    def prepare(self):
        if self.journal is None:
            clusters, statefulsets = self.inventory()
            self.journal = {"schema_version": 1, "identity": self.identity,
                            "wrapper_sha256": self.wrapper_sha, "phase": "preparing",
                            "clusters": clusters, "statefulsets": statefulsets}
            self.save()
        if self.journal["phase"] not in ("preparing", "prepared"):
            raise RuntimeError("instrumentation is restoring/restored; do not restart it")
        for name, item in self.journal["clusters"].items():
            current = self.get("tidbcluster", name)
            if current["metadata"]["uid"] != item["uid"]:
                raise RuntimeError("owned TiDBCluster was replaced")
            if not current["spec"].get("paused"):
                self.patch("tidbcluster", name, current,
                           [{"op": "add", "path": "/spec/paused", "value": True}])
        for name, item in self.journal["statefulsets"].items():
            self.roll(name, item, wrapped=True)
        self.journal["phase"] = "prepared"
        self.save()
        return {"phase": "prepared", "wrapper_sha256": self.wrapper_sha,
                "runtime": {name: item["runtime"] for name, item in self.journal["statefulsets"].items()}}

    def restore(self):
        if self.journal is None or self.journal["phase"] == "restored":
            return {"phase": "restored"}
        self.journal["phase"] = "restoring"
        self.save()
        untouched = set()
        for cluster, item in self.journal["clusters"].items():
            current = self.get("tidbcluster", cluster)
            if current["metadata"]["uid"] != item["uid"]:
                raise RuntimeError("owned TiDBCluster was replaced before restoration")
            if current["spec"].get("paused"):
                continue
            if item["paused"]:
                raise RuntimeError("previously paused reconciliation changed outside this operation")
            # Preparation may stop before pausing every cluster. Untouched
            # clusters need no rollback; never pause unrelated running work.
            for name, target in self.journal["statefulsets"].items():
                if target["cluster"] != cluster:
                    continue
                stateful = self.get("statefulset", name)
                container = stateful["spec"]["template"]["spec"]["containers"][target["container_index"]]
                if (stateful["metadata"]["uid"] != target["uid"]
                        or container["command"] != target["command"]
                        or stateful["spec"]["updateStrategy"] != target["strategy"]
                        or ANNOTATION in stateful["spec"]["template"]["metadata"].get("annotations", {})):
                    raise RuntimeError("unpaused cluster has changed instrumentation; inspect before restoring")
            untouched.add(cluster)
        for name, item in self.journal["statefulsets"].items():
            if item["cluster"] not in untouched:
                self.roll(name, item, wrapped=False)
        for name, item in self.journal["clusters"].items():
            if name in untouched:
                continue
            current = self.get("tidbcluster", name)
            if current["metadata"]["uid"] != item["uid"] or not current["spec"].get("paused"):
                raise RuntimeError("owned reconciliation state changed before restoration")
            operation = ({"op": "replace", "path": "/spec/paused", "value": item["paused"]}
                         if item["paused_present"] else {"op": "remove", "path": "/spec/paused"})
            self.patch("tidbcluster", name, current, [operation])
        self.journal["phase"] = "restored"
        self.save()
        return {"phase": "restored"}


def main():
    from run import Experiment

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("prepare", "restore"))
    parser.add_argument("--directory", required=True, type=Path)
    args = parser.parse_args()
    runtime = FaultRuntime(Experiment(args.directory))
    print(json.dumps(getattr(runtime, args.command)(), sort_keys=True))


if __name__ == "__main__":
    main()
