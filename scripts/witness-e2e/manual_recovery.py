#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Run the PD-down witness recovery checks against a hand-built testbed.

`run.py` owns the full 2:2:1 allocation: frozen identity, manifest, submission
journal and harness-driven faults. Some validation happens on small hand-built
testbeds that only have a TiDBCluster and a kubeconfig, and that is what this
tool covers. It never allocates anything and never touches a shared resource:

* `instrument` moves the TiKV/PD start scripts behind a shell so the servers are
  not PID 1 (SIGSTOP on PID 1 is ignored), pauses only the named TiDBClusters so
  the operator does not fight the faults, and records every original value;
* `install-probe` copies the cached-RPC client into an owned Pod;
* `gc-watermark` temporarily lowers the witness raft-log GC watermark through the
  online config API, which only works while the Pod is instrumented because the
  config file is a read-only ConfigMap mount;
* `recover-log` reproduces the single-Region PD-down recovery and, with
  `--require-gap`, refuses to continue unless the witness really truncated past
  the lagging peer's last index;
* `restore` puts every instrumented StatefulSet, partition and pause flag back.

Every step appends to a journal, so a later `restore` works even after the
process that made the changes exited.
"""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import urllib.request

JOURNAL_VERSION = 1
PD_PORT = 12379
TIDB_PORT = 14000
W_STATUS_PORT = 22080
LAG_STATUS_PORT = 22081


class Journal:
    """Durable record of everything this tool changed."""

    def __init__(self, path):
        self.path = Path(path)
        if self.path.exists():
            self.data = json.loads(self.path.read_text())
            if self.data.get("schema_version") != JOURNAL_VERSION:
                raise RuntimeError("unexpected journal schema in %s" % self.path)
        else:
            self.data = {"schema_version": JOURNAL_VERSION, "clusters": {},
                         "statefulsets": {}, "watermarks": {}, "steps": []}

    def record(self, step, **values):
        entry = {"step": step, "at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), **values}
        self.data["steps"].append(entry)
        self.save()
        print(json.dumps(entry), flush=True)
        return entry

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_name(self.path.name + ".tmp")
        temporary.write_text(json.dumps(self.data, indent=2) + "\n")
        temporary.replace(self.path)


def classify_region(region, debug_state):
    """Split a 2F1W Region into the leader Full, the lagging Full and the witness.

    `region` is PD's `/pd/api/v1/region/id/<id>` body, `debug_state` is the
    witness-e2e state of any peer in that Region (it carries the leader peer id).
    """
    peers = region.get("peers") or []
    full = [peer for peer in peers if not peer.get("is_witness")]
    witness = [peer for peer in peers if peer.get("is_witness")]
    if len(full) != 2 or len(witness) != 1:
        raise ValueError("region is not 2F1W: %d full, %d witness" % (len(full), len(witness)))
    leader_peer = debug_state.get("leader_id")
    leader = next((peer for peer in full if peer["id"] == leader_peer), None)
    if leader is None:
        raise ValueError("leader peer %r is not a Full peer" % leader_peer)
    lagging = next(peer for peer in full if peer["id"] != leader["id"])
    return {"origin": leader, "lagging": lagging, "witness": witness[0],
            "full_peers": full, "epoch": debug_state.get("region_epoch")}


def probe_key(start_key_hex):
    """A key strictly inside the Region that still carries the API-v2 prefix.

    Keep this the same shape as the gap phase's bulk keys (`start + 0x00 +
    counter`); a shorter suffix can fall outside the range TiKV actually
    serves even though it sorts after the reported start key.
    """
    start = bytes.fromhex(start_key_hex)
    if len(start) < 5 or start[0:1] != b"x":
        raise ValueError("region start key is not an API-v2 key")
    return start + b"\x00" + (0).to_bytes(6, "big")


def check_timestamps(start_ts, commit_ts, read_ts):
    """Reject any prepared timestamp triple that cannot drive one 2PC."""
    values = (start_ts, commit_ts, read_ts)
    if any(not isinstance(value, int) or value <= 0 for value in values):
        raise ValueError("prepared timestamps must be positive integers")
    if not start_ts < commit_ts:
        raise ValueError("start_ts %d is not below commit_ts %d" % (start_ts, commit_ts))
    if read_ts <= commit_ts:
        raise ValueError("read_ts %d is not after commit_ts %d" % (read_ts, commit_ts))
    return values


def prewrite_guard(result, commit_ts):
    """Fail the run when the prewrite invalidated the prepared commit timestamp."""
    if not result.get("ok"):
        raise RuntimeError("prewrite failed: %s" % json.dumps(result)[:400])
    min_commit_ts = result.get("min_commit_ts") or 0
    if min_commit_ts > commit_ts:
        raise RuntimeError("min_commit_ts %d exceeds the prepared commit_ts %d"
                           % (min_commit_ts, commit_ts))
    return result


def gap_proven(lagging_last_index, witness_truncated_index):
    """The snapshot branch needs a real gap: F.last < W.truncated."""
    return witness_truncated_index > lagging_last_index


def restore_plan(journal_data):
    """Derive the exact StatefulSet/TiDBCluster reverts from the journal."""
    plan = []
    for name, item in sorted(journal_data["statefulsets"].items()):
        plan.append({"kind": "statefulset", "name": name,
                     "command": item["command"], "partition": item["partition"]})
    for name in sorted(journal_data["clusters"]):
        plan.append({"kind": "tidbcluster", "name": name, "paused": False})
    return plan


def parse_owner_episodes(lines):
    """Summarise witness drain-owner episodes from a TiKV JSON log tail.

    The freeze line carries `checkpoint_only`, which is the only field that
    distinguishes an ordinary retirement (`retire` branch, false) from a
    checkpoint handoff/seal (true). A long run of one-off owners with a
    checkpoint_only freeze means the witness keeps sealing without reclaiming.
    """
    owners = {}
    order = []
    for line in lines:
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        message = entry.get("message", "")
        owner_id = entry.get("owner_id")
        if message == "freeze active witness owner for physical reclamation" and owner_id:
            if owner_id not in owners:
                owners[owner_id] = {"freeze": {}, "phases": []}
                order.append(owner_id)
            owners[owner_id]["freeze"] = {
                "checkpoint_only": entry.get("checkpoint_only"),
                "region_id": entry.get("region_id"),
                "peer_id": entry.get("peer_id"),
                "required_data_index": entry.get("required_data_index"),
                "truncated_index": entry.get("truncated_index"),
                "control_applied_index": entry.get("control_applied_index"),
                "at": entry.get("time"),
            }
        elif message == "witness owner reclamation phase changed" and owner_id:
            if owner_id not in owners:
                owners[owner_id] = {"freeze": None, "phases": []}
                order.append(owner_id)
            owners[owner_id]["phases"].append(entry.get("phase"))
    checkpoint_only = sum(1 for owner in owners.values()
                          if (owner["freeze"] or {}).get("checkpoint_only") is True)
    retired = sum(1 for owner in owners.values()
                  if (owner["freeze"] or {}).get("checkpoint_only") is False)
    return {"episodes": len(owners), "checkpoint_only": checkpoint_only,
            "retire": retired, "owners": [owner for owner in
                                          (owners[key] for key in order[-5:])]}


class ManualEnvironment:
    """Kubeconfig-scoped operations on one hand-built testbed namespace."""

    def __init__(self, namespace, kubeconfig, evidence):
        self.namespace = namespace
        self.kubeconfig = str(kubeconfig)
        self.evidence = Path(evidence)
        self.evidence.mkdir(parents=True, exist_ok=True)
        self.journal = Journal(self.evidence / "manual-recovery-journal.json")
        self.forwards = []

    # -- plumbing -----------------------------------------------------------
    def kubectl(self, *args, stdin=None, timeout=180):
        command = ["kubectl", "--kubeconfig", self.kubeconfig, "-n", self.namespace, *args]
        return subprocess.run(command, input=stdin, capture_output=True, text=True, timeout=timeout)

    def exec_sh(self, pod, script, timeout=180):
        done = self.kubectl("exec", pod, "--", "sh", "-c", script, timeout=timeout)
        if done.returncode != 0:
            raise RuntimeError("exec on %s failed: %s" % (pod, done.stderr.strip()[:400]))
        return done.stdout.strip()

    def server_pid(self, pod, binary):
        """The images have no `pidof`, and the scan's exit status is its last test."""
        script = ('for p in /proc/[0-9]*; do c=$(cat $p/comm 2>/dev/null); '
                  'test "$c" = %s && echo "${p#/proc/}"; done; true' % binary)
        return self.kubectl("exec", pod, "--", "sh", "-c", script, timeout=60).stdout.strip()

    def process_state(self, pod, pid):
        return self.exec_sh(pod, "awk '{print $3}' /proc/%s/stat" % pid)

    def signal(self, pod, pid, name):
        self.exec_sh(pod, "kill -%s %s" % (name, pid))

    def wait(self, predicate, timeout, interval=2.0, description=""):
        deadline = time.time() + timeout
        while time.time() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(interval)
        raise TimeoutError("timed out waiting for %s" % description)

    def forward(self, target, local, remote):
        process = subprocess.Popen(
            ["kubectl", "--kubeconfig", self.kubeconfig, "port-forward", target,
             "%d:%d" % (local, remote), "-n", self.namespace, "--request-timeout=7200s"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.forwards.append(process)
        return process

    @staticmethod
    def http_json(url, payload=None, timeout=15):
        data = None if payload is None else json.dumps(payload).encode()
        request = urllib.request.Request(url, data=data,
                                         headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=timeout) as body:
            return json.loads(body.read().decode())

    def http_post(self, url, payload, timeout=30):
        """TiKV answers a successful online config update with an empty body."""
        request = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                         headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=timeout) as body:
            return body.read().decode()

    def http_ok(self, url):
        try:
            self.http_json(url)
            return True
        except Exception:
            return False

    # -- instrumentation ----------------------------------------------------
    def instrument(self, clusters):
        """Wrap TiKV/PD off PID 1 and pause only these TiDBClusters."""
        wrapper = (Path(__file__).resolve().parent / "test-init.sh").read_text()
        wrapper_sha = hashlib.sha256(wrapper.encode()).hexdigest()
        tikv_command = ["/bin/sh", "-c", wrapper, "witness-e2e-test-init", "--writable-tikv-config",
                        "/etc/tikv/tikv.toml", "/bin/sh", "/usr/local/bin/tikv_start_script.sh"]
        pd_command = ["/bin/sh", "-c", wrapper, "witness-e2e-test-init",
                      "/bin/sh", "/usr/local/bin/pd_start_script.sh"]
        for cluster in clusters:
            self.kubectl("patch", "tidbcluster", cluster, "--type", "merge",
                         "-p", json.dumps({"spec": {"paused": True}}))
            # Keep the first record: a re-run must not journal our own wrapper
            # as the original command.
            self.journal.data["clusters"].setdefault(cluster, {"paused": True})
        self.journal.save()
        instrumented = set()
        for sts_kind, command in (("tikv", tikv_command), ("pd", pd_command)):
            for cluster in clusters:
                for name in self.cluster_statefulsets(cluster, sts_kind):
                    current = json.loads(self.kubectl("get", "statefulset", name, "-o", "json").stdout)
                    partition = current["spec"]["updateStrategy"]["rollingUpdate"].get("partition", 0)
                    container = current["spec"]["template"]["spec"]["containers"][0]
                    self.journal.data["statefulsets"].setdefault(name, {
                        "command": container["command"], "partition": partition,
                        "cluster": cluster})
                    self.journal.save()
                    # The operator parks the partition at the replica count, so a
                    # template change alone never rolls the Pods.
                    self.kubectl("patch", "statefulset", name, "--type", "json", "-p", json.dumps([
                        {"op": "replace", "path": "/spec/template/spec/containers/0/command",
                         "value": command},
                        {"op": "replace", "path": "/spec/updateStrategy/rollingUpdate/partition",
                         "value": 0}]))
                    self.kubectl("rollout", "status", "sts/" + name, "--timeout=600s", timeout=620)
                    instrumented.add(cluster)
        missing = sorted(set(clusters) - instrumented)
        if missing:
            raise RuntimeError("clusters without a TiKV/PD StatefulSet: %s" % ", ".join(missing))
        return {"wrapper_sha256": wrapper_sha, "statefulsets": sorted(self.journal.data["statefulsets"])}

    def cluster_statefulsets(self, cluster, kind):
        """Find the TiKV/PD StatefulSets that belong to one TiDBCluster."""
        done = self.kubectl("get", "statefulset", "-o", "json")
        items = json.loads(done.stdout).get("items") or []
        suffix = {"tikv": "-tikv", "pd": "-pd"}[kind]
        names = []
        for item in items:
            owners = item["metadata"].get("ownerReferences") or []
            if len(owners) == 1 and owners[0]["kind"] == "TidbCluster" and owners[0]["name"] == cluster:
                names.append(item["metadata"]["name"])
        # A TiKV-only cluster (a Log Store group) legitimately has no PD.
        return sorted(name for name in names if name.endswith(suffix))

    def owner_episodes(self, pod, tail=4000):
        """Read and summarise the drain-owner episodes of one witness Pod."""
        done = self.kubectl("exec", pod, "--", "sh", "-c",
                            "tail -%d /var/lib/tikv/log/tikv.log" % tail, timeout=120)
        if done.returncode != 0:
            raise RuntimeError("cannot read the service log: %s" % done.stderr[:300])
        summary = parse_owner_episodes(done.stdout.splitlines())
        summary["pod"] = pod
        self.journal.record("owner_episodes", pod=pod, episodes=summary["episodes"],
                            checkpoint_only=summary["checkpoint_only"],
                            retire=summary["retire"])
        return summary

    def restore(self):
        for name, item in sorted(self.journal.data["statefulsets"].items()):
            self.kubectl("patch", "statefulset", name, "--type", "json", "-p", json.dumps([
                {"op": "replace", "path": "/spec/template/spec/containers/0/command",
                 "value": item["command"]},
                {"op": "replace", "path": "/spec/updateStrategy/rollingUpdate/partition",
                 "value": item["partition"]}]))
        # Partitions are back at the replica count, so roll once to apply the
        # original command, then park them again.
        for name, item in sorted(self.journal.data["statefulsets"].items()):
            self.kubectl("patch", "statefulset", name, "--type", "json", "-p", json.dumps([
                {"op": "replace", "path": "/spec/updateStrategy/rollingUpdate/partition", "value": 0}]))
        for name in sorted(self.journal.data["statefulsets"]):
            self.kubectl("rollout", "status", "sts/" + name, "--timeout=600s", timeout=620)
        for name, item in sorted(self.journal.data["statefulsets"].items()):
            self.kubectl("patch", "statefulset", name, "--type", "json", "-p", json.dumps([
                {"op": "replace", "path": "/spec/updateStrategy/rollingUpdate/partition",
                 "value": item["partition"]}]))
        for cluster in sorted(self.journal.data["clusters"]):
            self.kubectl("patch", "tidbcluster", cluster, "--type", "merge",
                         "-p", json.dumps({"spec": {"paused": False}}))
        self.journal.record("restored", statefulsets=sorted(self.journal.data["statefulsets"]))

    # -- cached RPC client --------------------------------------------------
    def install_probe(self, pod, binary, pod_path):
        """Copy the cached-RPC client in over exec stdin.

        The binary is not text, so this call cannot use the shared text-mode
        helper.
        """
        payload = Path(binary).read_bytes()
        command = ["kubectl", "--kubeconfig", self.kubeconfig, "-n", self.namespace,
                   "exec", "-i", pod, "--", "sh", "-c",
                   "cat > %s && chmod +x %s" % (pod_path, pod_path)]
        done = subprocess.run(command, input=payload, capture_output=True, timeout=300)
        if done.returncode != 0:
            raise RuntimeError("cannot install the probe: %s" % done.stderr[:300].decode())
        digest = hashlib.sha256(payload).hexdigest()
        self.journal.record("probe_installed", pod=pod, path=pod_path, sha256=digest)
        return digest

    def probe(self, pod, pod_path, namespace, cluster_id, keyspace_id, keyspace_name, requests):
        batch = {"namespace": namespace, "cluster_id": cluster_id, "keyspace_id": keyspace_id,
                 "keyspace_name": keyspace_name, "parallelism": 1, "requests": requests}
        done = self.kubectl("exec", "-i", pod, "--", pod_path, stdin=json.dumps(batch), timeout=180)
        if done.returncode != 0:
            raise RuntimeError("kv-probe failed: %s" % done.stderr[:400])
        return json.loads(done.stdout)["results"]

    # -- disk-pressure fixture ---------------------------------------------
    def set_gc_watermark(self, pod, percent, status_port=W_STATUS_PORT):
        """Lower the witness raft-log GC watermark through the online API."""
        self.forward("pod/" + pod, status_port, 20180)
        base = "http://127.0.0.1:%d" % status_port
        self.wait(lambda: self.http_ok(base + "/config"), 120, 2, "TiKV config endpoint")
        previous = self.http_json(base + "/config")["raftstore"]["witness-raft-disk-gc-high-watermark"]
        self.journal.data["watermarks"][pod] = previous
        self.journal.save()
        if percent is not None:
            try:
                self.http_post(base + "/config",
                               {"raftstore.witness-raft-disk-gc-high-watermark": percent})
            except Exception as error:
                raise RuntimeError(
                    "online config update failed (%s); the Pod must be instrumented with "
                    "--writable-tikv-config so the config file is writable" % error)
        current = self.http_json(base + "/config")["raftstore"]["witness-raft-disk-gc-high-watermark"]
        self.journal.record("gc_watermark", pod=pod, previous=previous, current=current)
        return {"previous": previous, "current": current}

    def restore_gc_watermark(self, pod, status_port=W_STATUS_PORT):
        previous = self.journal.data["watermarks"].get(pod)
        if previous is None:
            raise RuntimeError("no recorded watermark for %s" % pod)
        result = self.set_gc_watermark(pod, previous, status_port)
        return result

    # -- recovery scenario --------------------------------------------------
    def start_pd_forward(self):
        """Bring up PD and TiDB; the recovery needs both."""
        if getattr(self, "pd_forwarded", False):
            return
        self.forward("svc/tc-pd", PD_PORT, 2379)
        self.forward("pod/tc-tidb-0", TIDB_PORT, 4000)
        self.wait(lambda: self.http_ok("http://127.0.0.1:%d/pd/api/v1/cluster" % PD_PORT),
                  120, 2, "PD forward")
        self.wait(lambda: self.tcp_ok("127.0.0.1", TIDB_PORT), 180, 2, "TiDB forward")
        self.pd_forwarded = True

    @staticmethod
    def tcp_ok(host, port):
        import socket
        try:
            with socket.create_connection((host, port), timeout=2):
                return True
        except OSError:
            return False

    def start_witness_forward(self, witness_pod):
        self.start_pd_forward()
        self.forward("pod/" + witness_pod, W_STATUS_PORT, 20180)
        self.wait(lambda: self.http_ok("http://127.0.0.1:%d/config" % W_STATUS_PORT),
                  120, 2, "witness status forward")

    def pd_get(self, path):
        return self.http_json("http://127.0.0.1:%d%s" % (PD_PORT, path))

    def peer_state(self, port, region_id):
        return self.http_json("http://127.0.0.1:%d/debug/witness-e2e/regions/%d" % (port, region_id))

    @staticmethod
    def pod_of_address(address):
        """A TiKV advertise address starts with the Pod name."""
        return address.split(".")[0]

    def region_identity(self, region_id):
        """Peers, leader, epoch, addresses and the forwarded status ports."""
        self.start_pd_forward()
        region = self.pd_get("/pd/api/v1/region/id/%d" % region_id)
        stores = self.pd_get("/pd/api/v1/stores")["stores"]
        addresses = {item["store"]["id"]: item["store"]["address"] for item in stores}
        pods = {store_id: self.pod_of_address(address)
                for store_id, address in addresses.items()}
        witness_store = next(peer["store_id"] for peer in region["peers"] if peer.get("is_witness"))
        self.start_witness_forward(pods[witness_store])
        state = self.peer_state(W_STATUS_PORT, region_id)
        classified = classify_region(region, state)
        lagging_store = classified["lagging"]["store_id"]
        self.forward("pod/" + pods[lagging_store], LAG_STATUS_PORT, 20180)
        self.wait(lambda: self.http_ok("http://127.0.0.1:%d/debug/witness-e2e/regions/%d"
                                       % (LAG_STATUS_PORT, region_id)),
                  120, 2, "lagging Full status forward")
        identity = {"region_id": region_id, "epoch": classified["epoch"],
                    "addresses": addresses, "pods": pods,
                    "origin": {"store": classified["origin"]["store_id"],
                               "peer": classified["origin"]["id"]},
                    "lagging": {"store": lagging_store, "peer": classified["lagging"]["id"]},
                    "witness": {"store": witness_store, "peer": classified["witness"]["id"]}}
        self.journal.record("region_identity", **identity)
        return identity

    def reserve_ts(self, tidb_port=TIDB_PORT):
        """Reserve one legal TSO through a transaction that writes nothing."""
        import pymysql
        connection = pymysql.connect(host="127.0.0.1", port=tidb_port, user="root", password="",
                                     autocommit=False, connect_timeout=10)
        try:
            cursor = connection.cursor()
            cursor.execute("BEGIN")
            cursor.execute("SELECT @@tidb_current_ts")
            value = int(cursor.fetchone()[0])
        finally:
            connection.rollback()
            connection.close()
        if value <= 0:
            raise RuntimeError("reserved a zero timestamp")
        return value

    def write_rows(self, tidb_port=TIDB_PORT, rows=8, table="witness_probe.probe"):
        """Advance the Region log with committed SQL writes.

        A hand-built testbed starts without the fixture schema, so create it.
        """
        import pymysql
        database, _, name = table.partition(".")
        connection = pymysql.connect(host="127.0.0.1", port=tidb_port, user="root", password="",
                                     autocommit=True, connect_timeout=10)
        try:
            cursor = connection.cursor()
            cursor.execute("CREATE DATABASE IF NOT EXISTS " + database)
            cursor.execute("USE " + database)
            cursor.execute("CREATE TABLE IF NOT EXISTS " + name +
                           " (k INT PRIMARY KEY, v VARCHAR(64))")
            cursor.execute("SELECT COALESCE(MAX(k), 0) FROM " + name)
            next_key = cursor.fetchone()[0] + 1
            payload = [(next_key + index, "manual-recovery-%05d" % (next_key + index))
                       for index in range(rows)]
            cursor.executemany("INSERT IGNORE INTO " + name + " (k, v) VALUES (%s, %s)", payload)
        finally:
            connection.close()
        return rows

    def recover_log(self, region_id, probe_pod, probe_path, require_gap=False,
                    tidb_port=TIDB_PORT, wait_seconds=240, warm_after_release=False):
        """Stop the lagging Full, advance the log, fail PD down, then run the first 2PC."""
        identity = self.region_identity(region_id)
        lagging_pod = identity["pods"][identity["lagging"]["store"]]
        origin_pod = identity["pods"][identity["origin"]["store"]]
        pids = {pod: self.wait(lambda p=pod: self.server_pid(p, "tikv-server"), 300, 3, pod)
                for pod in (lagging_pod, origin_pod)}
        pd_pods = json.loads(self.kubectl("get", "pod", "-l", "app.kubernetes.io/component=pd",
                                          "-o", "json").stdout)["items"]
        if len(pd_pods) != 1:
            raise RuntimeError("expected exactly one PD Pod, found %d" % len(pd_pods))
        pd_pod = pd_pods[0]["metadata"]["name"]
        pd_pid = self.wait(lambda: self.server_pid(pd_pod, "pd-server"), 300, 3, pd_pod)
        for pod, pid in list(pids.items()) + [(pd_pod, pd_pid)]:
            if pid == "1":
                raise RuntimeError("%s runs its service as PID 1; run instrument first" % pod)

        key_b64 = base64.b64encode(
            probe_key(self.pd_get("/pd/api/v1/region/id/%d" % region_id)["start_key"])).decode()

        def route(kind, key=None, target="lagging", **extra):
            """Route to the lagging Full by default; the gap phase must use the live one."""
            peer = identity[target]
            request = {"id": "%s-%d" % (kind, int(time.time() * 1e6)), "kind": kind,
                       "address": identity["addresses"][peer["store"]],
                       "capability": "full-v1", "region_id": region_id,
                       "conf_ver": identity["epoch"]["conf_ver"],
                       "version": identity["epoch"]["version"],
                       "peer_id": peer["peer"], "store_id": peer["store"],
                       "key": key or key_b64, "timeout_ms": 3000}
            request.update(extra)
            return request

        # The keyspace id is encoded in the Region's own start key, so derive it
        # instead of assuming the workload keyspace.
        start_key = bytes.fromhex(
            self.pd_get("/pd/api/v1/region/id/%d" % region_id)["start_key"])
        keyspace_id = int.from_bytes(start_key[1:4], "big")
        route.argv = (probe_pod, probe_path, self.namespace,
                      self.pd_get("/pd/api/v1/cluster")["id"], keyspace_id, "witness_e2e")

        located_key, located_start = self.locate_region_key(route, region_id)
        key_b64 = base64.b64encode(located_key).decode()

        baseline_lag = self.peer_state(LAG_STATUS_PORT, region_id)
        self.signal(lagging_pod, pids[lagging_pod], "STOP")
        self.journal.record("lagging_full_stopped", pod=lagging_pod,
                            state=self.process_state(lagging_pod, pids[lagging_pod]),
                            last_index=baseline_lag["last_index"])

        written = self.write_rows(tidb_port)
        time.sleep(3)
        witness = self.peer_state(W_STATUS_PORT, region_id)
        self.journal.record("writes_while_lagging_stopped", rows=written,
                            w_last_index=witness["last_index"],
                            w_truncated_index=witness["truncated_index"])
        if require_gap and not gap_proven(baseline_lag["last_index"], witness["truncated_index"]):
            written, witness = self.advance_until_gap(region_id, located_start,
                                                      baseline_lag["last_index"], route)
            self.journal.record("advanced_for_gap", bytes_written=written,
                                w_last_index=witness["last_index"],
                                w_truncated_index=witness["truncated_index"],
                                data_persisted=witness.get("data_persisted_log_index"))
        if require_gap and not gap_proven(baseline_lag["last_index"], witness["truncated_index"]):
            self.signal(lagging_pod, pids[lagging_pod], "CONT")
            raise RuntimeError(
                "no log gap: witness truncated %d <= lagging last %d; lower the GC watermark "
                "fixture or write more" % (witness["truncated_index"], baseline_lag["last_index"]))

        start_ts = self.reserve_ts(tidb_port)
        time.sleep(2)
        commit_ts = self.reserve_ts(tidb_port)
        warm_start = self.reserve_ts(tidb_port)
        warm_commit = self.reserve_ts(tidb_port)
        read_ts = commit_ts + 1
        check_timestamps(start_ts, commit_ts, read_ts)
        self.journal.record("timestamps_reserved", start_ts=start_ts, commit_ts=commit_ts,
                            read_ts=read_ts)

        # The transaction scheduler bumps a Region's max_ts through PD before it
        # serves a write whose start_ts is newer than anything it has seen; with
        # PD stopped that call blocks for as long as the fault. A warm
        # transaction that ends past start_ts removes that dependency.
        warm_key = base64.b64encode(located_key + b"\x00warm").decode()
        warm_value = base64.b64encode(b"warm").decode()

        def warm_region(target):
            # The recovered leader can still be installing a large snapshot;
            # give the warm transaction the probe maximum and retry once.
            for attempt in range(2):
                try:
                    self.probe(*route.argv, [route(
                        "prewrite", key=warm_key, start_ts=warm_start, lock_ttl_ms=60000,
                        value=warm_value, target=target, timeout_ms=5000)])
                    warm = self.probe(*route.argv, [route(
                        "commit", key=warm_key, start_ts=warm_start, commit_ts=warm_commit,
                        target=target, timeout_ms=5000)])[0]
                except RuntimeError:
                    if attempt == 1:
                        raise
                    time.sleep(2)
                    continue
                if warm.get("ok"):
                    break
                if attempt == 1:
                    raise RuntimeError("warm commit failed: %s" % json.dumps(warm)[:300])
                time.sleep(2)
            self.journal.record("warmed_region_max_ts", warm_start=warm_start,
                                warm_commit=warm_commit, target=target)

        if not warm_after_release:
            warm_region("origin")

        self.signal(origin_pod, pids[origin_pod], "STOP")
        if not warm_after_release:
            self.signal(pd_pod, pd_pid, "STOP")
        self.journal.record("origin_full_stopped",
                            origin_state=self.process_state(origin_pod, pids[origin_pod]),
                            pd_state=self.process_state(pd_pod, pd_pid),
                            pd_stopped=not warm_after_release)
        self.signal(lagging_pod, pids[lagging_pod], "CONT")

        # The status server can block while the peer installs the snapshot, so
        # readiness is observed through the data path instead: a Get answered
        # by the released peer means it is serving again.
        def served():
            try:
                result = self.probe(*route.argv, [route("get", read_ts=read_ts)])[0]
            except Exception:
                return None
            error = result.get("region_error") or {}
            if error.get("not_leader") or error.get("key_not_in_region"):
                return None
            return result if result.get("ok") else None

        try:
            self.wait(served, wait_seconds, 2, "lagging Full to serve the Region again")
            state = None
            for attempt in range(30):
                try:
                    state = self.peer_state(LAG_STATUS_PORT, region_id)
                    break
                except Exception:
                    time.sleep(2)
            if state is not None:
                self.journal.record("recovered_state", state={key: state.get(key) for key in
                                                              ("raft_role", "leader_id", "last_index",
                                                               "applied_index", "truncated_index",
                                                               "has_data_shard")})
            else:
                self.journal.record("recovered_state", state=None,
                                    note="status endpoint stayed unavailable")

            if warm_after_release:
                warm_region("lagging")
                self.signal(pd_pod, pd_pid, "STOP")
                self.journal.record("pd_stopped_after_recovery",
                                    pd_state=self.process_state(pd_pod, pd_pid))

            value = b"manual-recovery:" + str(time.time()).encode()
            prewrite = None
            for attempt in range(3):
                try:
                    prewrite = prewrite_guard(self.probe(*route.argv, [route(
                        "prewrite", start_ts=start_ts, lock_ttl_ms=60000, timeout_ms=5000,
                        min_commit_ts=commit_ts, value=base64.b64encode(value).decode())])[0], commit_ts)
                    break
                except RuntimeError:
                    # The first request after an election can exceed the probe's
                    # per-RPC deadline; Prewrite is idempotent for one start_ts.
                    if attempt == 2:
                        raise
                    time.sleep(2)
            self.journal.record("prewrite", ok=True, elapsed_us=prewrite.get("elapsed_us"))
            still_down = {"origin": self.process_state(origin_pod, pids[origin_pod]),
                          "pd": self.process_state(pd_pod, pd_pid)}
            if still_down["origin"] != "T" or still_down["pd"] != "T":
                raise RuntimeError("a stopped process resumed before commit")
            self.journal.record("fault_still_active_before_commit", **still_down)

            commit = None
            for attempt in range(3):
                commit = self.probe(*route.argv, [route(
                    "commit", start_ts=start_ts, commit_ts=commit_ts, timeout_ms=5000)])[0]
                if commit.get("ok"):
                    break
                # The first commit after leadership moves can wait for the
                # witness to catch up; Commit is idempotent for one start_ts.
                if attempt == 2:
                    raise RuntimeError("commit failed: %s" % json.dumps(commit)[:400])
                time.sleep(2)
            read = self.probe(*route.argv, [route(
                "get", read_ts=read_ts, return_value=True, timeout_ms=5000)])[0]
            digest = hashlib.sha256(value).hexdigest()
            if not read.get("ok") or read.get("not_found") or read.get("value_sha256") != digest:
                raise RuntimeError("read back %s, expected %s" % (read.get("value_sha256"), digest))
            self.journal.record("committed_and_read", sha256=digest, elapsed_us=read.get("elapsed_us"))
        finally:
            # A failure must never leave the original leader and PD stopped: the
            # next step would silently run against a half-faulted cluster.
            self.signal(origin_pod, pids[origin_pod], "CONT")
            self.signal(pd_pod, pd_pid, "CONT")
            self.journal.record("processes_resumed",
                                origin_state=self.process_state(origin_pod, pids[origin_pod]),
                                pd_state=self.process_state(pd_pod, pd_pid))
        return {"recovered": (state or {}).get("last_index"), "sha256": digest}

    def locate_region_key(self, route, region_id):
        """Return a transaction key the leader reports as inside the Region.

        PD's `start_key` and the bounds TiKV validates are not the same
        encoding, so a key derived from PD can fall outside the served range.
        The `key_not_in_region` error carries the bounds TiKV actually uses.
        """
        start = bytes.fromhex(self.pd_get("/pd/api/v1/region/id/%d" % region_id)["start_key"])
        key = probe_key(start.hex())
        for _ in range(3):
            result = self.probe(*route.argv, [
                route("get", key=base64.b64encode(key).decode(),
                      read_ts=self.reserve_ts(), target="origin")])[0]
            error = (result.get("region_error") or {}).get("key_not_in_region")
            if not error:
                return key, start
            start = base64.b64decode(error["start_key"])
            end = base64.b64decode(error["end_key"])
            key = start + b"\x00\x00"
            if not start < key < end:
                raise RuntimeError("cannot derive a key inside Region %d" % region_id)
        raise RuntimeError("cannot place the transaction key inside Region %d" % region_id)

    def probe_with_retry(self, argv, requests, attempts=3):
        """A kubectl exec stream can reset mid-batch; the RPCs are idempotent."""
        for attempt in range(attempts):
            try:
                return self.probe(*argv, requests)
            except RuntimeError as error:
                transient = "connection reset" in str(error) or "Unhandled Error" in str(error)
                if attempt == attempts - 1 or not transient:
                    raise
                time.sleep(2)

    def advance_until_gap(self, region_id, start_key, lagging_last_index, route,
                          gap_mb=160, seconds=600):
        """Write into the Region's own key range until the witness can truncate past the Full.

        SQL writes land in whichever Region owns the key, which is not the one
        under test, so this phase drives the cached RPC client: every key is
        derived from the Region's own start key.
        """
        prefix = start_key + b"\x00"
        state = self.peer_state(W_STATUS_PORT, region_id)
        # Large values keep the number of RPCs (and exec streams) small.
        value = base64.b64encode(b"gap-fill:" + b"g" * 59000).decode()
        written = 0
        counter = 0
        started = time.time()
        while written < gap_mb * 1_000_000 and time.time() - started < seconds:
            keys = []
            for _ in range(50):
                counter += 1
                keys.append(prefix + counter.to_bytes(6, "big"))
            start_ts = self.reserve_ts()
            # The client rejects duplicate request ids, so each key gets its own.
            prewrites = [route("prewrite", key=base64.b64encode(key).decode(), start_ts=start_ts,
                               lock_ttl_ms=60000, value=value, target="origin",
                               id="gw-%d-%d" % (counter, index))
                         for index, key in enumerate(keys)]
            results = self.probe_with_retry(route.argv, prewrites)
            accepted = [item for item in results if item.get("ok")]
            if not accepted:
                raise RuntimeError("gap bulk write failed: %s" % json.dumps(results[0])[:300])
            commit_ts = max(self.reserve_ts(), start_ts + 1)
            commits = [route("commit", key=base64.b64encode(key).decode(), start_ts=start_ts,
                             commit_ts=commit_ts, target="origin",
                             id="gc-%d-%d" % (counter, index))
                       for index, key in enumerate(keys[:len(accepted)])]
            self.probe_with_retry(route.argv, commits)
            written += len(accepted) * 59000
            state = self.peer_state(W_STATUS_PORT, region_id)
            if gap_proven(lagging_last_index, state["truncated_index"]):
                break
        return written, state

    def install_and_probe(self, argv, request):
        results = self.probe(*argv, [request])
        return results[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("instrument", "install-probe", "gc-watermark",
                                            "recover-log", "owner-episodes", "restore"))
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--kubeconfig", required=True, type=Path)
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--cluster", action="append", default=[],
                        help="TiDBCluster to instrument; repeat per cluster")
    parser.add_argument("--pod")
    parser.add_argument("--pod-path", default="/tmp/kv-probe")
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--percent", type=int)
    parser.add_argument("--restore-watermark", action="store_true")
    parser.add_argument("--region", type=int)
    parser.add_argument("--require-gap", action="store_true",
                        help="with recover-log, require F.last < W.truncated before continuing")
    parser.add_argument("--warm-after-release", action="store_true",
                        help="with recover-log, warm the Region max_ts on the recovered leader "
                             "before stopping PD (needed when a snapshot restore drops max_ts)")
    args = parser.parse_args()

    environment = ManualEnvironment(args.namespace, args.kubeconfig, args.evidence)
    if args.command == "instrument":
        if not args.cluster:
            parser.error("instrument requires at least one --cluster")
        print(json.dumps(environment.instrument(args.cluster)))
    elif args.command == "install-probe":
        if args.binary is None or args.pod is None:
            parser.error("install-probe requires --binary and --pod")
        print(json.dumps({"sha256": environment.install_probe(args.pod, args.binary, args.pod_path)}))
    elif args.command == "gc-watermark":
        if args.pod is None:
            parser.error("gc-watermark requires --pod")
        if args.restore_watermark:
            print(json.dumps(environment.restore_gc_watermark(args.pod)))
        else:
            if args.percent is None:
                parser.error("gc-watermark requires --percent or --restore-watermark")
            print(json.dumps(environment.set_gc_watermark(args.pod, args.percent)))
    elif args.command == "owner-episodes":
        if args.pod is None:
            parser.error("owner-episodes requires --pod")
        print(json.dumps(environment.owner_episodes(args.pod), indent=1))
    elif args.command == "recover-log":
        if args.region is None or args.pod is None:
            parser.error("recover-log requires --region and --pod")
        print(json.dumps(environment.recover_log(args.region, args.pod, args.pod_path,
                                                 require_gap=args.require_gap,
                                                 warm_after_release=args.warm_after_release)))
    else:
        environment.restore()


if __name__ == "__main__":
    main()
