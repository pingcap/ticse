#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Run isolated pool experiments, requiring evidence for every recovery step."""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import hashlib
import datetime as dt
import json
import math
import os
from pathlib import Path
import re
import subprocess
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request


ROOT = Path(__file__).resolve().parent
IDENTITY_FIELDS = ("run_id", "namespace", "tikv_sha", "pd_sha")
STATE_FIELDS = ("store_id", "peer_id", "region_id", "is_witness", "raft_role", "term",
                "last_index", "persisted_index", "commit_index", "applied_index",
                "control_applied_index", "data_persisted_log_index", "truncated_index",
                "has_data_shard")
HTTP_SCRIPT = r'''
import json,sys,urllib.request
p=json.load(sys.stdin)
body=p.get('body')
q=urllib.request.Request(p['url'],data=None if body is None else json.dumps(body).encode(),method=p['method'],headers={'Content-Type':'application/json'})
with urllib.request.urlopen(q,timeout=p['timeout']) as r:
 print(r.read().decode() or 'null')
'''
SQL_SCRIPT = r'''
import json,sys,pymysql
p=json.load(sys.stdin)
c=pymysql.connect(host=p['host'],port=4000,user=p['user'],password=p['password'],autocommit=True,connect_timeout=10,read_timeout=60,write_timeout=60)
with c:
 with c.cursor(pymysql.cursors.DictCursor) as cur:
  cur.execute(p['sql']); print(json.dumps(cur.fetchall(),default=str))
'''


def utc() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def command(args, *, input_data=None, timeout=120, cwd=None):
    result = subprocess.run(args, input=input_data, capture_output=True, text=True, timeout=timeout, cwd=cwd)
    if result.returncode:
        # Full command lines may contain credentials. Report only executable
        # and a bounded stderr; secrets travel through stdin, never argv.
        raise RuntimeError(f"{args[0]} exited {result.returncode}: {result.stderr[:500]}")
    return result.stdout


def reader_dfs_config(dfs, identity):
    """Return only public reader-mode evidence for this run's immutable namespace."""
    expected = {"backend": "s3", "prefix": identity["dfs_prefix"],
                "s3-endpoint": "http://minio:9000", "s3-bucket": identity["dfs_bucket"],
                "s3-region": "us-east-1", "immutable-gc": True}
    if not isinstance(dfs, dict):
        raise RuntimeError("missing effective DFS reader configuration")
    observed = {key: dfs.get(key) for key in expected}
    if observed != expected or observed["immutable-gc"] is not True:
        raise RuntimeError("DFS reader mode or namespace differs from this run's immutable MinIO")
    return observed


def worker_startup_config(logs):
    """Parse the effective post-env config from one current-container startup."""
    records = []
    decoder = json.JSONDecoder()
    for line in logs.splitlines():
        if "using config" not in line:
            continue
        try:
            fragment = line.split("config:", 1)[1].lstrip() if "config:" in line else line[line.index("{"):]
            value, _ = decoder.raw_decode(fragment)
            if isinstance(value, dict) and "config" in value:
                value = value["config"]
            if isinstance(value, str):
                value = json.loads(value)
            if not isinstance(value, dict) or not isinstance(value.get("dfs"), dict):
                raise ValueError("missing DFS config")
            records.append(value)
        except (ValueError, IndexError, TypeError) as error:
            raise RuntimeError("cannot parse current worker's effective startup config") from error
    if len(records) != 1:
        raise RuntimeError("require one current-worker effective startup config record")
    return records[0]


class Experiment:
    def __init__(self, directory: Path):
        self.directory = directory.resolve()
        self.identity = json.loads((directory / "identity.json").read_text())
        self.kubeconfig = directory / "kubeconfig.yml"
        self.state_file = directory / "environment.json"
        self.state = json.loads(self.state_file.read_text()) if self.state_file.exists() else {}
        self.phase_name = "setup"
        self.suspended = list(self.state.get("suspended", []))
        self.policies = list(self.state.get("policies", []))
        self.database = "witness_e2e_" + self.identity["run_id"].replace("-", "_")
        if not re.fullmatch(r"witness_e2e_[a-z0-9_]+", self.database):
            raise ValueError("unsafe database identifier")
        self.csv_path = directory / "windows.csv"

    def save(self, name, value):
        path = self.directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".tmp")
        with temporary.open("w") as output:
            output.write(json.dumps(value, indent=2) + "\n")
            output.flush()
            os.fsync(output.fileno())
        temporary.chmod(0o600)
        temporary.replace(path)

    def kubectl(self, args, **kwargs):
        namespace = self.state.get("namespace")
        if not namespace or not namespace.startswith("witness-e2e-" + self.identity["run_id"] + "-"):
            raise RuntimeError("namespace does not belong to this run")
        return command(["kubectl", "--kubeconfig", str(self.kubeconfig), "--request-timeout=30s",
                        "-n", namespace, *args], **kwargs)

    def save_faults(self):
        self.state["suspended"] = self.suspended
        self.state["policies"] = self.policies
        self.save("environment.json", self.state)

    def verify_owner(self):
        payload = self.rms("GET", "/api/v1/testbeds/" + self.state["namespace"])
        name = payload.get("name") or payload.get("testbed", {}).get("name")
        if name != self.state["namespace"]:
            raise RuntimeError("RMS testbed identity mismatch; refusing operation")
        pool = payload.get("resourcepool") or payload.get("resourcePool")
        if isinstance(pool, dict):
            pool = pool.get("name")
        if pool != self.identity["pool"]:
            raise RuntimeError("RMS testbed resource pool mismatch")
        # UID is a namespace-local object we own; it survives script restarts,
        # and rejects a newly allocated namespace with a reused name.
        marker = json.loads(self.kubectl(["get", "configmap", "witness-e2e-owner", "-o", "json"]))
        if marker["metadata"]["uid"] != self.state["owner_uid"]:
            raise RuntimeError("owner marker UID mismatch")
        if marker["data"] != {key: self.state[key] for key in IDENTITY_FIELDS}:
            raise RuntimeError("owner marker provenance mismatch")

    def api(self, base, method, path, body=None):
        config = Path(os.environ.get("TCCTL_CONFIG", str(Path.home() / ".tcctl.yml")))
        match = re.search(r"^token:\s*(\S+)\s*$", config.read_text(), re.MULTILINE)
        if not match:
            raise RuntimeError("missing existing TCMS token in TCCTL_CONFIG")
        token = match.group(1).strip("\"'")
        request = urllib.request.Request(base + path, method=method,
                                         data=None if body is None else json.dumps(body).encode(),
                                         headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=30) as response:
            text = response.read()
            return json.loads(text) if text else None

    def rms(self, method, path, body=None):
        return self.api(self.identity.get("rms_url", "http://10.2.12.58:30007"), method, path, body)

    def pool_capacity(self):
        """Use TPS's live capacity minus non-testbed and every testbed occupation."""
        body = {"resourcePool": self.identity["pool"]}
        status = self.rms("GET", "/api/v1/resource-pool/status", body)
        occupations = self.rms("GET", "/api/v1/resource-pool/testbeds-resource", body)
        fields = {"cpu": "core", "memory": "byte", "fastDisk": "count"}

        def resource(value):
            # Go omits zero scalar fields, but always emits the resource objects.
            if not isinstance(value, dict) or any(not isinstance(value.get(key), dict) for key in fields):
                raise RuntimeError("incomplete RMS resource accounting; refusing allocation")
            result = {key: value[key].get(field, 0) for key, field in fields.items()}
            if any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0
                   for v in result.values()):
                raise RuntimeError("invalid RMS resource accounting; refusing allocation")
            return result

        if not isinstance(status, dict) or not isinstance(occupations, dict):
            raise RuntimeError("missing RMS resource accounting; refusing allocation")
        total = resource(status.get("totalResource"))
        non_testbed = resource(status.get("nonTestbedOccupation"))
        testbeds = occupations.get("testbedsOccupation")
        if not isinstance(testbeds, dict):
            raise RuntimeError("missing RMS testbed occupations; refusing allocation")
        occupied = {key: 0 for key in fields}
        for value in testbeds.values():
            for key, amount in resource(value).items():
                occupied[key] += amount
        free = {key: total[key] - non_testbed[key] - occupied[key] for key in fields}
        # TCMS rounds each fractional container CPU up, then adds two synthetic
        # monitors and the SDK. Actual Pods remain bounded by discovery at 7 CPU.
        required = {"cpu": 11.5, "memory": 25076 * 1024**2, "fastDisk": 3}
        evidence = {"at": utc(), "total": total, "non_testbed": non_testbed,
                    "testbed_count": len(testbeds), "testbed_occupation": occupied,
                    "free": free, "scheduler_request": required}
        self.save("capacity-before.json", evidence)
        if any(not math.isfinite(free[key]) or free[key] < amount for key, amount in required.items()):
            raise RuntimeError("pool lacks the simulated 11.5 CPU / 25076 MiB / 3 fast disks; refusing allocation or preemption")
        return evidence

    def tcms(self, path):
        return self.api(self.identity.get("tcms_url", "https://tcms.pingcap.net"), "GET", path)

    def create(self, pr_url):
        allocation = self.directory / "allocation.json"
        if self.state or self.kubeconfig.exists() or allocation.exists():
            raise RuntimeError("run already submitted; use adopt, never create a second allocation")
        if not re.fullmatch(r"https://github.com/[^/]+/[^/]+/pull/[0-9]+", pr_url):
            raise ValueError("pass the draft PR containing this exact harness before creating resources")
        self.pool_capacity()
        self.identity["harness_pr"] = pr_url
        self.save("identity.json", self.identity)
        self.save("allocation.json", {"phase": "submission-started", "at": utc(),
                   "run_id": self.identity["run_id"],
                   "manifest_sha256": hashlib.sha256((self.directory / "testbed.json").read_bytes()).hexdigest()})
        # --background submits a TCMS ONE_SHOT and returns its execution URL.
        # It does not generate a kubeconfig. Preserve stderr immediately, as
        # tcctl logs the returned URL there rather than on stdout.
        log_path = self.directory / "create.log"
        with log_path.open("x") as log:
            log_path.chmod(0o600)
            process = subprocess.Popen(["tcctl", "testbed", "create", "--background", "--rms", self.identity["rms"],
                                        "--config", os.environ.get("TCCTL_CONFIG", str(Path.home() / ".tcctl.yml")),
                                        "-f", str(self.directory / "testbed.json")],
                                       cwd=self.directory, stdout=log, stderr=subprocess.STDOUT)
            try:
                result = process.wait(timeout=120)
            except subprocess.TimeoutExpired:
                process.terminate()
                process.wait(timeout=15)
                raise RuntimeError("submission timed out; inspect the private journal and adopt before retrying")
        if result:
            raise RuntimeError("submission failed; inspect private create.log; do not resubmit blindly")
        self.adopt()

    def adopt(self):
        journal_path = self.directory / "allocation.json"
        journal = json.loads(journal_path.read_text())
        expected_hash = hashlib.sha256((self.directory / "testbed.json").read_bytes()).hexdigest()
        if journal.get("run_id") != self.identity["run_id"] or journal.get("manifest_sha256") != expected_hash:
            raise RuntimeError("allocation manifest provenance changed")
        execution_id = journal.get("execution_id")
        if execution_id is None:
            text = (self.directory / "create.log").read_text()
            ids = set(re.findall(r"https://tcms\.pingcap\.net/dashboard/executions/plan/(\d+)", text))
            if len(ids) != 1:
                raise RuntimeError("cannot identify exactly one submitted execution; no automatic resubmission")
            execution_id = int(ids.pop())
            journal.update(phase="submitted", execution_id=execution_id)
            self.save("allocation.json", journal)
        deadline = time.monotonic() + 1800
        while True:
            response = self.tcms(f"/api/v1/testbeds/info?plan_exec_id={execution_id}&count=2")
            items = response.get("data") or []
            if len(items) > 1:
                raise RuntimeError("execution allocated multiple testbeds; refusing ambiguous takeover")
            if items:
                assigned = items[0]
                pool = assigned.get("resourcePool", {})
                name = assigned.get("name", "")
                prefix = "witness-e2e-" + self.identity["run_id"] + "-"
                if not name.startswith(prefix) or pool.get("name") != self.identity["pool"] or pool.get("id") != self.identity["pool_id"]:
                    raise RuntimeError("TCMS assignment differs from this isolated run")
                self.state.update({**{key: self.identity[key] for key in ("run_id", "tikv_sha", "pd_sha")},
                                   "namespace": name, "execution_id": execution_id, "assignment_verified": True})
                self.save("environment.json", self.state)
                journal.update(phase="assigned", namespace=name)
                self.save("allocation.json", journal)
                if assigned.get("status") == "READY":
                    break
            execution = self.tcms(f"/api/v1/plan-executions/{execution_id}")
            if execution.get("status") in ("FAILURE", "FAILED", "ERROR", "CANCELLED", "TIMED_OUT"):
                raise RuntimeError("TCMS allocation failed; clean up the exact journaled assignment")
            if time.monotonic() > deadline:
                raise RuntimeError("allocation timed out; journal retained for adopt/cleanup; no resubmission")
            time.sleep(5)
        if not self.kubeconfig.exists():
            # tcctl get writes .env, output and kubeconfig.yml in cwd. Keep all
            # three inside the mode-0700 run directory, never the repository.
            output = command(["tcctl", "testbed", "get", "-p", str(execution_id), "--rms", self.identity["rms"],
                              "--config", os.environ.get("TCCTL_CONFIG", str(Path.home() / ".tcctl.yml"))],
                             cwd=self.directory, timeout=120)
            (self.directory / "takeover.log").write_text(output)
        for path in (self.kubeconfig, self.directory / ".env", self.directory / "output", self.directory / "takeover.log"):
            if path.exists():
                path.chmod(0o600)
        context = json.loads(command(["kubectl", "--kubeconfig", str(self.kubeconfig), "config", "view", "-o", "json"]))
        contexts = {item["name"]: item["context"] for item in context["contexts"]}
        if contexts[context["current-context"]].get("namespace") != self.state["namespace"]:
            raise RuntimeError("scoped kubeconfig namespace differs from verified assignment")
        if "owner_uid" not in self.state:
            marker = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "witness-e2e-owner"},
                      "data": {key: self.state[key] for key in IDENTITY_FIELDS}}
            try:
                self.kubectl(["create", "-f", "-"], input_data=json.dumps(marker))
            except RuntimeError:
                # A crash may follow create before journaling the marker UID.
                # Never overwrite it; accept only our exact provenance.
                pass
            marker = json.loads(self.kubectl(["get", "configmap", "witness-e2e-owner", "-o", "json"]))
            if marker["data"] != {key: self.state[key] for key in IDENTITY_FIELDS}:
                raise RuntimeError("existing owner marker differs from this run")
            self.state["owner_uid"] = marker["metadata"]["uid"]
            self.save("environment.json", self.state)
        self.verify_owner()
        journal.update(phase="owned")
        self.save("allocation.json", journal)

    def remote(self, script, value):
        return self.kubectl(["exec", "-i", self.state["client_pod"], "-c", "benchtoolset", "--",
                             "python3.8", "-c", script], input_data=json.dumps(value))

    def http(self, url, method="GET", body=None, timeout=10, json_response=True):
        text = self.remote(HTTP_SCRIPT, {"url": url, "method": method,
                                         "body": body, "timeout": timeout})
        return json.loads(text) if json_response else text

    def pd(self, path, method="GET", body=None):
        return self.http("http://tc-pd:2379" + path, method, body)

    def sql(self, text):
        if "WITNESS_SQL_PASSWORD" not in os.environ:
            raise RuntimeError("set WITNESS_SQL_PASSWORD explicitly; an empty password is allowed for this isolated test")
        return json.loads(self.remote(SQL_SCRIPT, {"host": "tc-tidb", "user": os.environ.get("WITNESS_SQL_USER", "root"),
                                                  "password": os.environ["WITNESS_SQL_PASSWORD"], "sql": text}))

    def discover(self):
        self.verify_owner()
        pods = json.loads(self.kubectl(["get", "pods", "-o", "json"]))["items"]
        clients = [p for p in pods if p["metadata"]["name"].startswith("benchtoolset-") and self.ready(p)]
        if len(clients) != 1:
            raise RuntimeError("require exactly one ready, run-owned benchtoolset")
        monitors = json.loads(self.kubectl(["get", "tidbmonitors", "tc", "logs", "-o", "json"]))["items"]
        if len(monitors) != 2 or any(item["spec"].get("replicas") != 0 for item in monitors):
            raise RuntimeError("RMS/operator did not preserve the zero-replica monitor budget")
        def cpu(value):
            value = str(value)
            return float(value[:-1]) / 1000 if value.endswith("m") else float(value)
        cpu_request = 0.0
        for pod in pods:
            if pod.get("status", {}).get("phase") in ("Succeeded", "Failed"):
                continue
            spec = pod["spec"]
            regular = sum(cpu(c.get("resources", {}).get("requests", {}).get("cpu", "0")) for c in spec.get("containers", []))
            init = max((cpu(c.get("resources", {}).get("requests", {}).get("cpu", "0")) for c in spec.get("initContainers", [])), default=0.0)
            cpu_request += max(regular, init) + cpu(spec.get("overhead", {}).get("cpu", "0"))
        if cpu_request > 7.0 + 1e-9:
            raise RuntimeError("actual namespace CPU requests exceed the 7 CPU functional budget")
        self.state["actual_requested_cpu"] = cpu_request
        self.state["client_pod"] = clients[0]["metadata"]["name"]
        self.state["pods"] = {p["metadata"]["name"]: {"uid": p["metadata"]["uid"], "node": p["spec"].get("nodeName"),
                             "images": {c["name"]: c.get("imageID") for c in p.get("status", {}).get("containerStatuses", [])}}
                             for p in pods}
        stores = self.pd("/pd/api/v1/stores").get("stores", [])
        self.state["stores"] = {}
        for item in stores:
            store = item["store"]
            host = store["address"].removeprefix("http://").split(":")[0].split(".")[0]
            if host not in self.state["pods"]:
                raise RuntimeError("PD store is outside the run-owned pod inventory")
            labels = {i["key"]: i["value"] for i in store.get("labels", [])}
            capability = labels.get("cse-store-capability")
            if capability not in ("full-v1", "log-only-v1"):
                raise RuntimeError("every Store must advertise an explicit immutable capability")
            runtime_config = self.http("http://" + store["status_address"].removeprefix("http://") + "/config")
            expected_mode = "full" if capability == "full-v1" else "log-only"
            if runtime_config.get("raftstore", {}).get("store-capability") != expected_mode:
                raise RuntimeError("PD declaration differs from the local immutable Store mode")
            reader_dfs_config(runtime_config.get("dfs"), self.identity)
            if not self.ready(next(p for p in pods if p["metadata"]["name"] == host)):
                raise RuntimeError("Store pod is not ready")
            if not any("sha256:" in str(value) for value in self.state["pods"][host]["images"].values()):
                raise RuntimeError("Store runtime image digest is unavailable")
            self.state["stores"][str(store["id"])] = {"pod": host, "capability": capability,
                                                        "status_address": store["status_address"], "address": store["address"]}
            version = self.kubectl(["exec", host, "-c", "tikv", "--", "/tikv-server", "--version"])
            if self.identity["tikv_sha"] not in version:
                raise RuntimeError("TiKV binary does not match the frozen source SHA")
        roles = [s["capability"] for s in self.state["stores"].values()]
        if roles.count("full-v1") != 3 or roles.count("log-only-v1") != 2:
            raise RuntimeError("require exactly three Full and two Log Stores")
        full_hosts = [self.state["pods"][s["pod"]]["node"] for s in self.state["stores"].values() if s["capability"] == "full-v1"]
        if len(set(full_hosts)) != 3:
            raise RuntimeError("Full data replicas must occupy three different hosts")
        pd_pods = [p["metadata"]["name"] for p in pods if p["metadata"]["name"].startswith("tc-pd-")]
        if len(pd_pods) != 1:
            raise RuntimeError("this bounded test profile requires exactly one PD")
        for pod in pd_pods:
            version = self.kubectl(["exec", pod, "-c", "pd", "--", "/pd-server", "--version"])
            if self.identity["pd_sha"] not in version:
                raise RuntimeError("PD binary does not match the frozen source SHA")
        workers = [p["metadata"]["name"] for p in pods if p["metadata"]["name"].startswith("tikv-worker-")]
        if len(workers) != 1:
            raise RuntimeError("require exactly one matching TiKV remote worker")
        worker = next(p for p in pods if p["metadata"]["name"] == workers[0])
        self.state["worker_reader"] = self.worker_reader_evidence(worker)
        self.state["pd_pods"] = pd_pods
        self.state["keyspace_id"] = self.pd("/pd/api/v2/keyspaces/witness_e2e")["id"]
        self.save("environment.json", self.state)
        self.save("discovery.json", {**self.state, "at": utc()})

    def worker_reader_evidence(self, pod):
        """Verify the real worker process used by copr, compaction and native BR."""
        name = pod["metadata"]["name"]
        container = next(c for c in pod["spec"]["containers"] if c["name"] == "tikv-worker")
        if container.get("image") != self.identity["images"]["worker"]:
            raise RuntimeError("worker pod image differs from the frozen run image")
        expected_env = {"DFS_BACKEND": "s3", "DFS_PREFIX": self.identity["dfs_prefix"],
                        "DFS_S3_BUCKET": self.identity["dfs_bucket"], "DFS_S3_ENDPOINT": "http://minio:9000",
                        "DFS_S3_REGION": "us-east-1", "DFS_IMMUTABLE_GC": "true"}
        environment = {item["name"]: item.get("value") for item in container.get("env", [])
                       if item.get("name") in expected_env}
        if environment != expected_env:
            raise RuntimeError("worker pod lacks the exact immutable-reader environment")
        status = next(c for c in pod["status"]["containerStatuses"] if c["name"] == "tikv-worker")
        started = status.get("state", {}).get("running", {}).get("startedAt")
        image_id = status.get("imageID", "")
        if not started or not status.get("containerID") or "sha256:" not in image_id:
            raise RuntimeError("worker lacks current-container identity or runtime image digest")
        declared_image = self.identity["images"]["worker"]
        if "@sha256:" in declared_image and not image_id.endswith(declared_image.rsplit("@", 1)[1]):
            raise RuntimeError("worker runtime digest differs from the frozen digest")
        version = self.kubectl(["exec", name, "-c", "tikv-worker", "--", "/tikv-worker", "--version"])
        if self.identity["tikv_sha"] not in version:
            raise RuntimeError("remote worker binary does not match the TiKV source SHA")
        logs = self.kubectl(["logs", name, "-c", "tikv-worker", "--timestamps=true", "--since-time=" + started])
        config = worker_startup_config(logs)
        effective = reader_dfs_config(config.get("dfs"), self.identity)
        self.http("http://tikv-worker:19000/metrics", json_response=False)
        return {"at": utc(), "pod": name, "pod_uid": pod["metadata"]["uid"],
                "container_id": status["containerID"], "container_started_at": started,
                "image": declared_image, "image_id": image_id, "binary_sha": self.identity["tikv_sha"],
                "environment": environment, "effective_dfs": effective,
                "evidence_source": "current-container startup config after environment override",
                "http_ready": True,
                "consumer_config_contract": "shared worker DFS and native BR backup/restore config clones"}

    def verify_gc_readers(self, collector, collector_config):
        """Recheck every deployed reader immediately before concurrent GC starts."""
        self.verify_owner()
        pods = json.loads(self.kubectl(["get", "pods", "-o", "json"]))["items"]
        workers = [pod for pod in pods if pod["metadata"]["name"].startswith("tikv-worker-")]
        if len(workers) != 1:
            raise RuntimeError("require exactly one current remote worker before GC")
        evidence = {"at": utc(), "worker": self.worker_reader_evidence(workers[0]), "stores": {}}
        for store_id, store in self.state["stores"].items():
            config = self.http("http://" + store["status_address"].removeprefix("http://") + "/config")
            dfs = reader_dfs_config(config.get("dfs"), self.identity)
            version = self.kubectl(["exec", store["pod"], "-c", "tikv", "--", "/tikv-server", "--version"])
            if self.identity["tikv_sha"] not in version:
                raise RuntimeError("a GC namespace Store no longer matches the frozen CSE source")
            evidence["stores"][store_id] = {"pod": store["pod"], "binary_sha": self.identity["tikv_sha"], "dfs": dfs}
        version = self.kubectl(["exec", collector["pod"], "-c", "tikv", "--", "/cse-ctl", "--version"])
        if self.identity["tikv_sha"] not in version:
            raise RuntimeError("GC collector binary differs from the namespace reader source")
        evidence["collector"] = {"pod": collector["pod"], "binary_sha": self.identity["tikv_sha"],
                                 "dfs": reader_dfs_config(collector_config.get("dfs"), self.identity)}
        self.save("gc-readers.json", evidence)

    @staticmethod
    def ready(pod):
        return any(c.get("type") == "Ready" and c.get("status") == "True" for c in pod.get("status", {}).get("conditions", []))

    def placement(self):
        rules = []
        for name, count, witness, capability in (("full", 2, False, "full-v1"), ("log", 1, True, "log-only-v1")):
            rules.append({"group_id": "witness-e2e", "id": name, "role": "voter", "count": count,
                          "is_witness": witness, "label_constraints": [{"key": "cse-store-capability", "op": "in", "values": [capability]}]})
        self.pd("/pd/api/v1/config/placement-rule?partial", "POST", [{"group_id": "witness-e2e", "group_index": 100,
                                                                   "group_override": True, "rules": rules}])

    def table_regions(self):
        rows = self.sql(f"SHOW TABLE `{self.database}`.`probe` REGIONS")
        return [int({k.lower(): v for k, v in row.items()}["region_id"]) for row in rows]

    def region(self, region_id):
        return self.pd(f"/pd/api/v1/region/id/{region_id}")

    def local(self, store_id, region_id):
        store = self.state["stores"][str(store_id)]
        path = self.identity["state_url"].format(region_id=region_id)
        state = self.http("http://" + store["status_address"].removeprefix("http://") + path)
        if state.get("schema_version") != 1 or any(k not in state for k in STATE_FIELDS):
            raise RuntimeError("BLOCKED: local diagnostic API lacks the versioned recovery evidence contract")
        if state["region_id"] != region_id or state["store_id"] != store_id:
            raise RuntimeError("local peer diagnostic identity mismatch")
        if state["is_witness"] and state["has_data_shard"]:
            raise RuntimeError("LogOnly peer materialized a user-data shard")
        self.record("peer-state", store_id=store_id, region_id=region_id, **{k: state[k] for k in STATE_FIELDS if k not in ("store_id", "region_id")})
        return state

    def record(self, event, **value):
        entry = {**{key: self.state.get(key, self.identity.get(key)) for key in IDENTITY_FIELDS},
                 "at": utc(), "phase": self.phase_name, "event": event, **value}
        with (self.directory / "events.jsonl").open("a") as output:
            output.write(json.dumps(entry) + "\n")
        columns = [*IDENTITY_FIELDS, "at", "phase", "event", "store_id", "region_id", "raft_role", "last_index", "commit_index", "truncated_index"]
        existed = self.csv_path.exists()
        with self.csv_path.open("a", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=columns, extrasaction="ignore")
            if not existed:
                writer.writeheader()
            writer.writerow(entry)

    def wait(self, callback, message, timeout=120):
        deadline = time.monotonic() + timeout
        while True:
            value = callback()
            if value:
                return value
            if time.monotonic() >= deadline:
                raise RuntimeError(message)
            time.sleep(0.2)

    def compatible(self, region):
        peers = region.get("peers", [])
        if len(peers) != 3 or sum(bool(p.get("is_witness")) for p in peers) != 1:
            return False
        for p in peers:
            role = p.get("role_name", "Voter" if p.get("role", 0) == 0 else "Learner")
            expected = "log-only-v1" if p.get("is_witness") else "full-v1"
            if role != "Voter" or self.state["stores"][str(p["store_id"])]["capability"] != expected:
                return False
        return not region.get("pending_peers") and not region.get("down_peers")

    def smoke(self):
        self.phase_name = "smoke"
        self.sql(f"CREATE DATABASE IF NOT EXISTS `{self.database}`")
        self.sql(f"CREATE TABLE IF NOT EXISTS `{self.database}`.`probe` (id BIGINT PRIMARY KEY, v VARBINARY(32768))")
        self.sql(f"INSERT INTO `{self.database}`.`probe` VALUES (1, REPEAT('baseline',128)) ON DUPLICATE KEY UPDATE v=VALUES(v)")
        for region_id in self.table_regions():
            self.wait(lambda: self.compatible(self.region(region_id)), "2F1W placement did not converge")
        result = self.sql(f"SELECT COUNT(*) AS n, SUM(CRC32(v)) AS checksum FROM `{self.database}`.`probe`")
        self.record("sql-checksum", result=result)
        self.save("checksum.json", result)
        for region_id in self.table_regions():
            for peer in self.region(region_id)["peers"]:
                self.local(peer["store_id"], region_id)

    def isolate(self, store_id):
        store = self.state["stores"][str(store_id)]
        name = "witness-e2e-" + self.identity["run_id"] + "-" + str(store_id)
        # Keep the local status port reachable; Raft and KV port 20160 is
        # denied in both directions, including stale persistent connections
        # when the network plugin enforces policy for established traffic.
        policy = {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
                  "metadata": {"name": name, "labels": {"witness-e2e-run": self.identity["run_id"]}},
                  "spec": {"podSelector": {"matchLabels": {"statefulset.kubernetes.io/pod-name": store["pod"]}},
                           "policyTypes": ["Ingress", "Egress"],
                           "ingress": [{"ports": [{"protocol": "TCP", "port": 20180}]}],
                           "egress": [{"ports": [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}]}]}}
        self.policies.append(name)
        self.save_faults()
        self.kubectl(["create", "-f", "-"], input_data=json.dumps(policy))
        self.record("isolate", store_id=store_id, policy=name)
        return name

    def unisolate(self, name):
        self.kubectl(["delete", "networkpolicy", name, "--wait=true", "--ignore-not-found=true"])
        self.policies.remove(name)
        self.save_faults()
        self.record("unisolate", policy=name)

    def suspend(self, pod, container, binary):
        if pod not in self.state["pods"] or binary not in ("pd-server", "tikv-server"):
            raise RuntimeError("refusing to suspend a process outside this run")
        identity = self.container_identity(pod, container)
        # Resolve exactly one process, then pin Linux's process start time so
        # a restarted container or reused PID can never receive the signal.
        script = '''p=$(pidof "$1")
case "$p" in ''|*[!0-9]*) exit 1;; esac
printf '%s\\n' "$p"
awk '{print $22}' "/proc/$p/stat"
test "$(cat "/proc/$p/comm")" = "$1"'''
        process = self.kubectl(["exec", pod, "-c", container, "--", "sh", "-ec", script, "sh", binary]).splitlines()
        if len(process) != 2 or any(not re.fullmatch(r"[1-9][0-9]*", value) for value in process):
            raise RuntimeError("cannot identify one exact run-owned process")
        entry = {"pod": pod, "container": container, "binary": binary,
                 "pid": process[0], "start_ticks": process[1], **identity}
        if self.container_identity(pod, container) != identity:
            raise RuntimeError("container changed before process suspension")
        self.suspended.append(entry)
        self.save_faults()
        script = '''test "$(awk '{print $22}' "/proc/$1/stat")" = "$2"
test "$(cat "/proc/$1/comm")" = "$3"
kill -STOP "$1"'''
        self.kubectl(["exec", pod, "-c", container, "--", "sh", "-ec", script, "sh",
                      entry["pid"], entry["start_ticks"], binary])
        self.record("suspend", **entry)

    def container_identity(self, pod, container):
        """Read the live identity of one inventoried, namespace-owned container."""
        if pod not in self.state["pods"]:
            raise RuntimeError("process pod is outside this run")
        value = json.loads(self.kubectl(["get", "pod", pod, "-o", "json"]))
        status = next((item for item in value.get("status", {}).get("containerStatuses", [])
                       if item["name"] == container), None)
        if not status or not status.get("containerID") or not status.get("state", {}).get("running"):
            raise RuntimeError("cannot identify the live fault-injection container")
        return {"pod_uid": value["metadata"]["uid"], "container_id": status["containerID"]}

    def resume_process(self, entry):
        """Resume only the journaled process, leaving any replacement untouched."""
        if not isinstance(entry, dict) or entry.get("binary") not in ("pd-server", "tikv-server"):
            raise RuntimeError("fault journal lacks an exact process identity")
        if any(not re.fullmatch(r"[1-9][0-9]*", str(entry.get(key, ""))) for key in ("pid", "start_ticks")):
            raise RuntimeError("fault journal has an invalid process identity")
        identity = self.container_identity(entry["pod"], entry["container"])
        if identity != {key: entry[key] for key in ("pod_uid", "container_id")}:
            return "container-replaced"
        script = '''if test ! -e "/proc/$1/stat"; then echo gone; exit 0; fi
if test "$(awk '{print $22}' "/proc/$1/stat")" != "$2"; then echo pid-replaced; exit 0; fi
test "$(cat "/proc/$1/comm")" = "$3"
kill -CONT "$1"
echo resumed'''
        result = self.kubectl(["exec", entry["pod"], "-c", entry["container"], "--", "sh", "-ec",
                               script, "sh", entry["pid"], entry["start_ticks"], entry["binary"]]).strip()
        if result not in ("resumed", "gone", "pid-replaced"):
            raise RuntimeError("process restoration did not return exact identity evidence")
        return result

    def restore_faults(self):
        failures = []
        for entry in reversed(self.suspended[:]):
            try:
                result = self.resume_process(entry)
                self.suspended.remove(entry)
                self.save_faults()
                self.record("process-restored", outcome=result, **entry)
            except Exception as error:
                failures.append(str(error))
        for name in self.policies[:]:
            try:
                self.unisolate(name)
            except Exception as error:
                failures.append(str(error))
        if failures:
            raise RuntimeError("fault cleanup failed: " + "; ".join(failures))

    def capture_metrics(self, label):
        """Keep raw counter/RSS snapshots tied to this run's Store identities."""
        if not re.fullmatch(r"[a-z0-9-]+", label):
            raise ValueError("unsafe observation label")
        relative = Path("artifacts") / "metrics" / (label + "-" + str(time.time_ns()))
        directory = self.directory / relative
        directory.mkdir(parents=True)
        for store_id, store in self.state["stores"].items():
            text = self.http("http://" + store["status_address"].removeprefix("http://") + "/metrics",
                             json_response=False)
            (directory / (store_id + ".prom")).write_text(self.redact_text(text))
        self.save(str(relative / "identity.json"), {"at": utc(), "label": label,
                  "source_sha": self.identity["tikv_sha"], "stores": self.state["stores"]})
        self.record("metrics-snapshot", label=label, path=str(relative))

    def recovery(self, *, snapshot, pd_down):
        self.phase_name = "snapshot-recovery" if snapshot else "log-recovery"
        write_marker = str(time.time_ns())
        region_ids = self.table_regions()
        if len(region_ids) != 1:
            raise RuntimeError("recovery fixture requires a single probe-table Region before split tests")
        region_id = region_ids[0]
        region = self.region(region_id)
        if not self.compatible(region):
            raise RuntimeError("recovery fixture is not healthy 2F1W")
        self.capture_metrics("before-" + self.phase_name)
        leader = region["leader"]
        witness = next(p for p in region["peers"] if p.get("is_witness"))
        follower = next(p for p in region["peers"] if not p.get("is_witness") and p["id"] != leader["id"])
        f0 = self.local(follower["store_id"], region_id)
        log_cursor = self.log_cursor(witness["store_id"])
        policy = self.isolate(follower["store_id"])
        try:
            # Confirm isolation actually prevents advancing logs. Kubernetes
            # plugin behavior is not assumed from successful policy creation.
            self.sql(f"INSERT INTO `{self.database}`.`probe` SELECT 100 + seq, REPEAT('lagging-{write_marker}',1000) FROM (SELECT 1 seq UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) AS s ON DUPLICATE KEY UPDATE v=CONCAT(VALUES(v), 'x')")
            expected = self.local(leader["store_id"], region_id)["commit_index"]
            w = self.wait(lambda: (s if (s := self.local(witness["store_id"], region_id))["control_applied_index"] >= expected else None), "W did not retain acknowledged writes")
            f = self.local(follower["store_id"], region_id)
            if f["last_index"] >= expected:
                raise RuntimeError("network isolation did not hold F behind acknowledged writes")
            expected_checksum = self.sql(f"SELECT COUNT(*) n, SUM(CRC32(v)) checksum FROM `{self.database}`.`probe`")
            if snapshot:
                rows = self.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{self.database}' AND table_name='probe'")
                table_id = int(rows[0]["TIDB_TABLE_ID"])
                address = self.state["stores"][str(leader["store_id"])]["status_address"]
                self.http("http://" + address + "/flush?" + urllib.parse.urlencode({"keyspace_id": self.state["keyspace_id"], "table_id": table_id}), "POST", timeout=70, json_response=False)
                w = self.wait(lambda: (s if (s := self.local(witness["store_id"], region_id))["truncated_index"] > f["last_index"] else None), "W did not truncate logs needed by F", timeout=180)
            elif w["truncated_index"] > f["last_index"]:
                raise RuntimeError("log-recovery fixture already requires a snapshot; reject wrong scenario")
            self.record("recovery-boundary", region_id=region_id, leader=leader, witness=witness,
                        follower=follower, follower_last_index=f["last_index"], expected_commit=expected,
                        witness_truncated_index=w["truncated_index"], expect_snapshot=snapshot)
            outage_started = time.monotonic()
            self.isolate(leader["store_id"])
            # Freezing L makes the original leader completely inert even if
            # the cluster network plugin does not terminate existing streams.
            self.suspend(self.state["stores"][str(leader["store_id"])]["pod"], "tikv", "tikv-server")
            if pd_down:
                for pod in self.state["pd_pods"]:
                    self.suspend(pod, "pd", "pd-server")
                try:
                    self.pd("/pd/api/v1/stores")
                except (RuntimeError, subprocess.TimeoutExpired):
                    self.record("pd-unavailable")
                else:
                    raise RuntimeError("PD outage was not effective")
            self.unisolate(policy)
            repair_started = time.monotonic()
            # W may transfer before the polling interval. Require its durable
            # structured logs below even if the temporary role is not sampled.
            def recovered():
                self.local(witness["store_id"], region_id)
                f_state = self.local(follower["store_id"], region_id)
                applied_index = f_state["applied_index"]
                if (f_state["raft_role"] == "Leader"
                        and f_state["has_data_shard"]
                        and applied_index is not None
                        and applied_index >= expected
                        and f_state["term"] > f0["term"]):
                    return f_state
                return None
            recovered_state = self.wait(recovered, "F did not recover and automatically become leader", timeout=120)
            self.record("full-recovered", **recovered_state,
                        outage_to_full_ready_seconds=time.monotonic() - outage_started,
                        repair_after_unisolation_seconds=time.monotonic() - repair_started)
            self.recovery_logs(witness["store_id"], region_id, follower["id"], snapshot, log_cursor)
        finally:
            self.restore_faults()
        self.wait(lambda: self.compatible(self.region(region_id)), "Region did not recover after fault cleanup")
        actual = self.sql(f"SELECT COUNT(*) n, SUM(CRC32(v)) checksum FROM `{self.database}`.`probe`")
        if actual != expected_checksum:
            raise RuntimeError("acknowledged SQL data changed across recovery")
        self.sql(f"INSERT INTO `{self.database}`.`probe` VALUES (9000, 'after-recovery') ON DUPLICATE KEY UPDATE v=VALUES(v)")
        self.record("sql-available-after-pd-restore", checksum=actual)
        self.capture_metrics("after-" + self.phase_name)

    def log_cursor(self, store_id):
        pod = self.state["stores"][str(store_id)]["pod"]
        path = self.identity["tikv_log_path"]
        text = self.kubectl(["exec", pod, "-c", "tikv", "--", "sh", "-ec",
                             'stat -c "%d:%i" "$1"; wc -c < "$1"', "sh", path])
        lines = text.splitlines()
        if len(lines) != 2 or not re.fullmatch(r"[0-9]+:[0-9]+", lines[0]):
            raise RuntimeError("cannot capture the real TiKV log file identity")
        return {"pod": pod, "inode": lines[0], "offset": int(lines[1]), "at": utc()}

    def recovery_logs(self, store_id, region_id, target_peer, snapshot, cursor):
        pod = self.state["stores"][str(store_id)]["pod"]
        current = self.log_cursor(store_id)
        if current["inode"] != cursor["inode"] or current["offset"] < cursor["offset"]:
            raise RuntimeError("TiKV recovery log rotated; retain evidence and rerun with a fresh window")
        text = self.kubectl(["exec", pod, "-c", "tikv", "--", "tail", "-c", "+" + str(cursor["offset"] + 1),
                             self.identity["tikv_log_path"]])
        self.save(self.phase_name + "-log-window.json", {**cursor, "end": current, "region_id": region_id,
                                                         "target_peer": target_peer})
        (self.directory / (self.phase_name + "-witness.log")).write_text(self.redact_text(text))
        # Match structured event data, not a cluster-wide counter or the final
        # presence of a Full leader. A missing diagnostic is a failed test.
        events = []
        for line in text.splitlines():
            candidate = line[line.find("{"):]
            try:
                value = json.loads(candidate)
            except ValueError:
                continue
            tag = re.fullmatch(r"\[(\d+):(\d+):(\d+)\]", str(value.get("tag", "")))
            exact_region = value.get("region_id") == region_id or (tag is not None and int(tag.group(2)) == region_id)
            if exact_region:
                events.append(value)
        elected = any(e.get("message", e.get("msg")) == "witness becomes temporary raft leader" for e in events)
        transferred = any(e.get("message", e.get("msg")) == "witness transfers leadership to recovered full voter"
                          and str(e.get("target")) == str(target_peer) for e in events)
        if not elected or not transferred:
            raise RuntimeError("missing same-Region W election / typed-transfer evidence")
        if snapshot:
            before = next(json.loads(line) for line in reversed((self.directory / "events.jsonl").read_text().splitlines())
                          if json.loads(line).get("event") == "recovery-boundary")
            if before["witness_truncated_index"] <= before["follower_last_index"]:
                raise RuntimeError("snapshot fixture had no real retained-log gap")
            current = self.local(self._follower_store(target_peer, region_id), region_id)
            if current["truncated_index"] < before["witness_truncated_index"]:
                raise RuntimeError("F did not install the snapshot boundary")

    def _follower_store(self, peer_id, region_id):
        # This lookup intentionally uses local state and works while PD is down.
        for store_id, value in self.state["stores"].items():
            if value["capability"] == "full-v1":
                try:
                    if self.local(int(store_id), region_id)["peer_id"] == peer_id:
                        return int(store_id)
                except RuntimeError:
                    continue
        raise RuntimeError("cannot find recovered F in local diagnostic inventory")

    def restart_witness(self):
        self.phase_name = "witness-restart"
        for region_id in self.table_regions():
            witness = next(p for p in self.region(region_id)["peers"] if p.get("is_witness"))
            store_id = witness["store_id"]
            before = self.local(store_id, region_id)
            pod = self.state["stores"][str(store_id)]["pod"]
            self.kubectl(["delete", "pod", pod, "--wait=true"])
            self.kubectl(["wait", "pod/" + pod, "--for=condition=Ready", "--timeout=180s"], timeout=190)
            after = self.local(store_id, region_id)
            if not after["is_witness"] or after["control_applied_index"] < before["control_applied_index"]:
                raise RuntimeError("W restart lost durable control state or capability")
            self.record("witness-restarted", region_id=region_id, store_id=store_id)
        self.smoke()

    def split_merge(self):
        self.phase_name = "split-merge"
        old_ids = self.table_regions()
        self.sql(f"SPLIT TABLE `{self.database}`.`probe` BETWEEN (0) AND (1000000) REGIONS 2")
        children = self.wait(lambda: (ids if len(ids := self.table_regions()) > len(old_ids) else None), "split did not create a child Region")
        for region_id in children:
            self.wait(lambda rid=region_id: self.compatible(self.region(rid)), "split child lost 2F1W roles")
        left, right = [self.region(i) for i in children[:2]]
        if left["end_key"] != right["start_key"]:
            left, right = right, left
        if left["end_key"] != right["start_key"]:
            raise RuntimeError("split children are not adjacent")
        self.pd("/pd/api/v1/operators", "POST", {"name": "merge-region", "source_region_id": left["id"], "target_region_id": right["id"]})
        merged = self.wait(lambda: len(self.table_regions()) == len(old_ids), "merge did not complete", timeout=180)
        self.record("split-merge-complete", old_ids=old_ids, children=children, merged=merged)
        self.smoke()

    def gc(self):
        self.phase_name = "concurrent-dfs-gc"
        region_id = self.table_regions()[0]
        region = self.region(region_id)
        witness = next(p for p in region["peers"] if p.get("is_witness"))
        store = self.state["stores"][str(witness["store_id"])]
        self.local(witness["store_id"], region_id)
        inventory_url = "http://" + store["status_address"] + "/kvengine/gc_file_refs"
        before = self.http(inventory_url)
        self.save("gc-before.json", before)
        # The command uses the existing TiKV config (including this run's
        # MinIO endpoint); production endpoints and shared DFS are forbidden.
        config_path = os.environ.get("WITNESS_TIKV_CONFIG_PATH")
        if not config_path:
            raise RuntimeError("BLOCKED: set WITNESS_TIKV_CONFIG_PATH to the generated TiKV startup config path")
        config = tomllib.loads(self.kubectl(["exec", store["pod"], "-c", "tikv", "--", "cat", config_path]))
        self.verify_gc_readers(store, config)
        def round_gc(round_id):
            workdir = "/tmp/witness-e2e-" + self.identity["run_id"] + "-gc-" + str(round_id)
            output = self.kubectl(["exec", store["pod"], "-c", "tikv", "--", "sh", "-ec",
                                   'mkdir -p "$1"; cd "$1"; exec /cse-ctl dfs-gc --config "$2" --pd=http://tc-pd:2379 --start-time-safe-interval=1s --gc-lifetime=1s',
                                   "sh", workdir, config_path], timeout=120)
            (self.directory / f"gc-round-{round_id}.log").write_text(output)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [pool.submit(round_gc, i) for i in range(2)]
            self.sql(f"INSERT INTO `{self.database}`.`probe` VALUES (9100, REPEAT('concurrent-gc',1000)) ON DUPLICATE KEY UPDATE v=VALUES(v)")
            for job in jobs:
                job.result()
        self.restart_witness()
        after = self.http(inventory_url)
        self.save("gc-after.json", after)
        self.record("concurrent-gc-survived-restart", outcome="functional-only", deterministic_marked_object_race="required separately")
        # This functional check does not pretend to prove the exact stale-GC
        # request / marked-object race; the separate deterministic failpoint
        # tests must supply those cases before the full suite is accepted.

    @staticmethod
    def redacted(value):
        if isinstance(value, list):
            return [Experiment.redacted(item) for item in value]
        if isinstance(value, dict):
            result = {key: Experiment.redacted(item) for key, item in value.items()}
            sensitive = re.compile(r"secret|password|token|access.?key|s3.?key|minio_root_user", re.IGNORECASE)
            for key in result:
                if sensitive.search(key):
                    result[key] = "[redacted]"
            if sensitive.search(str(result.get("name", ""))) and "value" in result:
                result["value"] = "[redacted]"
            return result
        return value

    @staticmethod
    def redact_text(text):
        for key in ("WITNESS_S3_KEY_ID", "WITNESS_S3_SECRET_KEY", "WITNESS_SQL_PASSWORD"):
            value = os.environ.get(key)
            if value:
                text = text.replace(value, "[redacted]")
        return text

    def collect(self):
        self.verify_owner()
        for name in ("pods", "events", "persistentvolumeclaims"):
            self.save("artifacts/" + name + ".json", self.redacted(json.loads(self.kubectl(["get", name, "-o", "json"]))))
        for pod, metadata in self.state.get("pods", {}).items():
            for container in metadata.get("images", {}):
                try:
                    text = self.kubectl(["logs", pod, "-c", container, "--timestamps=true"])
                    (self.directory / "artifacts" / (pod + "-" + container + ".log")).write_text(self.redact_text(text))
                except RuntimeError as error:
                    self.record("artifact-error", pod=pod, reason=str(error))
        self.save("artifacts/provenance.json", {**self.identity, **{key: self.state.get(key) for key in IDENTITY_FIELDS}, "at": utc()})

    def cleanup(self):
        if not self.state.get("assignment_verified") or not self.state.get("execution_id"):
            raise RuntimeError("no verified assignment to delete; adopt the submitted execution first")
        response = self.tcms(f"/api/v1/testbeds/info?plan_exec_id={self.state['execution_id']}&count=2")
        items = response.get("data") or []
        if len(items) != 1 or items[0].get("name") != self.state["namespace"]:
            raise RuntimeError("cleanup assignment identity mismatch")
        pool = items[0].get("resourcePool", {})
        if pool.get("id") != self.identity["pool_id"] or pool.get("name") != self.identity["pool"]:
            raise RuntimeError("cleanup resource pool mismatch")
        if self.state.get("owner_uid"):
            self.verify_owner()
            self.restore_faults()
            self.collect()
        elif self.suspended or self.policies:
            raise RuntimeError("unowned assignment unexpectedly has a fault journal")
        # Same exact-name DELETE as tcctl after stronger assignment checks.
        # Its old owner-filtered list may return false success without DELETE.
        self.rms("DELETE", "/api/v1/testbeds/" + self.state["namespace"] + "?onError=false")
        deadline = time.monotonic() + 300
        while True:
            try:
                self.rms("GET", "/api/v1/testbeds/" + self.state["namespace"])
            except urllib.error.HTTPError as error:
                if error.code == 404:
                    break
                raise
            if time.monotonic() > deadline:
                raise RuntimeError("RMS deletion is still pending; journal retained, do not claim cleanup complete")
            time.sleep(5)
        self.record("testbed-deleted")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("create", "adopt", "discover", "placement", "smoke", "recover-log", "recover-snapshot", "restart", "split-merge", "gc", "collect", "cleanup"))
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--published-pr")
    parser.add_argument("--pd-down", action="store_true")
    args = parser.parse_args()
    experiment = Experiment(args.directory)
    if args.command == "create":
        experiment.create(args.published_pr or "")
        return
    if args.command == "adopt":
        experiment.adopt()
        return
    if args.command != "cleanup":
        experiment.verify_owner()
    actions = {"discover": experiment.discover, "placement": experiment.placement, "smoke": experiment.smoke,
               "restart": experiment.restart_witness, "split-merge": experiment.split_merge,
               "gc": experiment.gc, "collect": experiment.collect, "cleanup": experiment.cleanup}
    if args.command.startswith("recover-"):
        experiment.recovery(snapshot=args.command == "recover-snapshot", pd_down=args.pd_down)
    else:
        actions[args.command]()


if __name__ == "__main__":
    main()
