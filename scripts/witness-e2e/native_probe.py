# Copyright 2026 PingCAP, Inc.
"""Prepare one real MVCC write and verify it through cached Full peer routes."""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import time

from witness_profile import fault_mode


TIMESTAMP_SCRIPT = r'''
import json,re,sys,pymysql
p=json.load(sys.stdin)
if not re.fullmatch(r'witness_e2e_[a-z0-9_]+',p['database']):raise ValueError('unsafe database')
if p['table'] not in ('probe','density_probe') or not isinstance(p['row'],int):raise ValueError('invalid anchor')
c=pymysql.connect(host=p['host'],port=4000,user=p['user'],password=p['password'],autocommit=True,connect_timeout=10,read_timeout=30,write_timeout=30)
try:
 c.begin()
 with c.cursor(pymysql.cursors.DictCursor) as cur:
  cur.execute('SELECT id FROM `'+p['database']+'`.`'+p['table']+'` WHERE id=%s',(p['row'],))
  if cur.fetchone() is None:raise RuntimeError('timestamp anchor is absent')
  cur.execute('SELECT @@tidb_current_ts AS ts');value=int(cur.fetchone()['ts'])
  if value<=0:raise RuntimeError('timestamp reservation returned zero')
 print(json.dumps({'timestamp':value}))
finally:
 c.rollback();c.close()
'''


def validate_installation(experiment, installation):
    """Bind the native executable path and digest to this namespace and owner."""
    if (installation.get("namespace") != experiment.state["namespace"]
            or installation.get("owner_uid") != experiment.state["owner_uid"]
            or not re.fullmatch(r"[0-9a-f]{64}", installation.get("binary_sha256", ""))
            or installation.get("remote_path") != "/tmp/witness-kv-probe-" + installation["binary_sha256"][:16]):
        raise RuntimeError("native probe installation identity mismatch")


class NativeWriteProbe:
    """Keep preparation durable before RPCs; the fault phase never calls PD/SQL.

    SQL creates the desired encoded row, which is copied through a native Get
    and restored before ordinary 2PC prewrite. A separate unlocked anchor gives
    real timestamps. Only the selected existing fixture row is modified.
    """

    JOURNAL = "native-write-journal.json"

    def __init__(self, experiment, installation, *, resume=False, label="default"):
        self.e = experiment
        self.installation = installation
        if not re.fullmatch(r"[a-z0-9-]{1,64}", label):
            raise ValueError("invalid native probe label")
        self.journal_name = self.JOURNAL if label == "default" else "native-write-" + label + "-journal.json"
        validate_installation(self.e, installation)
        self.identity = {key: self.e.state[key] for key in ("run_id", "namespace", "owner_uid", "tikv_sha", "pd_sha")}
        path = self.e.directory / self.journal_name
        if path.exists():
            if not resume:
                raise RuntimeError("native write journal exists; recover it before another probe")
            self.plan = json.loads(path.read_text())
            if (self.plan.get("identity") != self.identity
                    or self.plan.get("binary_sha256") != installation["binary_sha256"]
                    or self.plan.get("label", "default") != label):
                raise RuntimeError("native write journal belongs to another experiment")
            if self.plan.get("table") not in ("probe", "density_probe") or not isinstance(self.plan.get("row"), int):
                raise RuntimeError("native write journal has invalid fixture coordinates")
            for name in ("original", "desired"):
                if not re.fullmatch(r"(?:[0-9a-f]{2}){1,32768}", self.plan.get(name, "")):
                    raise RuntimeError("native write journal has invalid fixture values")
        elif resume:
            raise RuntimeError("native write journal does not exist")
        else:
            self.plan = {"schema_version": 1, "identity": self.identity,
                         "binary_sha256": installation["binary_sha256"], "label": label, "phase": "new"}

    def save(self, phase):
        self.plan["phase"] = phase
        self.e.save(self.journal_name, self.plan)

    def timestamp(self):
        """Reserve a real TSO using the separate, unlocked SQL anchor."""
        anchor = self.plan["anchor"]
        response = json.loads(self.e.remote(TIMESTAMP_SCRIPT, {
            "host": "tc-tidb-0.tc-tidb-peer", "user": os.environ.get("WITNESS_SQL_USER", "root"),
            "password": os.environ["WITNESS_SQL_PASSWORD"], "database": self.e.database,
            "table": anchor["table"], "row": anchor["row"],
        }))
        value = response.get("timestamp")
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise RuntimeError("native probe timestamp must be a real nonzero TSO")
        return value

    def row_value(self):
        rows = self.e.sql(f"SELECT HEX(v) AS value FROM `{self.e.database}`.`{self.plan['table']}` WHERE id={self.plan['row']}")
        if len(rows) != 1 or not re.fullmatch(r"(?:[0-9A-Fa-f]{2})*", str(rows[0].get("value", ""))):
            raise RuntimeError("native fixture row is absent or invalid")
        return rows[0]["value"].lower()

    def replace_value(self, expected, desired):
        """Use exact-value guards so cleanup never overwrites an unrelated write."""
        current = self.row_value()
        if current == desired:
            return
        if current != expected:
            raise RuntimeError("native fixture changed outside this transaction")
        self.e.sql(f"UPDATE `{self.e.database}`.`{self.plan['table']}` SET v=X'{desired}' "
                   f"WHERE id={self.plan['row']} AND v=X'{expected}'")
        if self.row_value() != desired:
            raise RuntimeError("native fixture compare-and-swap did not complete")

    def prepare(self, *, region, table, row, anchor_table, anchor_row, defer_prewrite=False):
        """Stage the row and reserve TSOs, optionally leaving Prewrite for recovery."""
        if self.plan["phase"] != "new" or table not in ("probe", "density_probe") or anchor_table not in ("probe", "density_probe"):
            raise RuntimeError("invalid native fixture preparation")
        if (isinstance(row, bool) or not isinstance(row, int) or isinstance(anchor_row, bool)
                or not isinstance(anchor_row, int) or (table, row) == (anchor_table, anchor_row)):
            raise RuntimeError("native fixture requires a distinct unlocked anchor")
        if not isinstance(defer_prewrite, bool):
            raise ValueError("defer_prewrite must be a boolean")
        peers = [peer for peer in region["peers"] if not peer.get("is_witness")]
        if not peers or any(self.e.state["stores"][str(peer["store_id"])]["capability"] != "full-v1" for peer in peers):
            raise RuntimeError("native fixture routes must be Full peers")
        cluster = self.e.pd("/pd/api/v1/cluster")
        keyspace = self.e.pd("/pd/api/v2/keyspaces/witness_e2e")
        table_rows = self.e.sql("SELECT TIDB_TABLE_ID AS table_id FROM information_schema.tables "
                                f"WHERE table_schema='{self.e.database}' AND table_name='{table}'")
        if len(table_rows) != 1:
            raise RuntimeError("native fixture table does not exist")
        table_id = int(table_rows[0]["table_id"])
        if not -(1 << 63) <= row < (1 << 63):
            raise ValueError("native fixture row handle is out of range")
        key = (b"x" + int(keyspace["id"]).to_bytes(3, "big") + b"t"
               + (table_id ^ (1 << 63)).to_bytes(8, "big") + b"_r"
               + ((row & ((1 << 64) - 1)) ^ (1 << 63)).to_bytes(8, "big"))
        self.plan.update(table=table, row=row, anchor={"table": anchor_table, "row": anchor_row},
                         cluster_id=int(cluster["id"]), keyspace_id=int(keyspace["id"]),
                         keyspace_name=keyspace["name"], region_id=region["id"], epoch=region["epoch"],
                         peers=peers, key=base64.b64encode(key).decode())
        original = self.row_value()
        if not original or len(original) > 65536:
            raise RuntimeError("native fixture payload must be within 1..32768 bytes")
        desired = secrets.token_bytes(min(32, len(original) // 2)).hex()
        desired = (desired * ((len(original) + len(desired) - 1) // len(desired)))[:len(original)]
        if desired == original:
            desired = bytes([int(original[:2], 16) ^ 1]).hex() + original[2:]
        self.plan.update(original=original, desired=desired)
        self.plan["read_ts"] = self.timestamp()
        value = self.rpc("get")
        self.require_ok(value)
        if value.get("not_found") or not value.get("value_sha256"):
            raise RuntimeError("native fixture has no original row image")
        self.plan.update(original_encoded_sha256=value["value_sha256"],
                         original_encoded_bytes=value["value_bytes"])
        self.save("stage-pending")
        self.replace_value(original, desired)
        self.plan["read_ts"] = self.timestamp()
        value = self.rpc("get", return_value=True)
        self.require_ok(value)
        encoded = base64.b64decode(value.get("value", ""), validate=True)
        if value.get("not_found") or bytes.fromhex(desired) not in encoded:
            raise RuntimeError("native Get did not return the distinct staged row")
        self.plan.update(value=base64.b64encode(encoded).decode(),
                         value_sha256=hashlib.sha256(encoded).hexdigest(), value_bytes=len(encoded))
        self.save("restore-pending")
        self.replace_value(desired, original)
        self.plan["start_ts"] = self.timestamp()
        if self.plan["start_ts"] <= self.plan["read_ts"]:
            raise RuntimeError("native start timestamp did not advance beyond SQL restoration")
        self.plan["read_ts"] = self.plan["start_ts"]
        value = self.rpc("get")
        self.require_ok(value)
        # Bind the entire row at start_ts, including columns untouched by the
        # temporary payload edit. A later concurrent write conflicts with the
        # optimistic prewrite; an earlier one must fail this image check.
        if (value.get("not_found") or value.get("value_sha256") != self.plan["original_encoded_sha256"]
                or value.get("value_bytes") != self.plan["original_encoded_bytes"]):
            raise RuntimeError("row changed before native prewrite")
        self.plan["defer_prewrite"] = defer_prewrite
        if not defer_prewrite:
            self._prewrite()
        commit = self.timestamp()
        read = self.timestamp()
        if (not self.plan["start_ts"] < commit < read
                or commit < self.plan.get("prewrite_result", {}).get("min_commit_ts", 0)):
            raise RuntimeError("native commit/read timestamp reservation is invalid")
        self.plan.update(commit_ts=commit, read_ts=read, prepared_at_unix_seconds=time.time())
        self.save("prewrite-ready" if defer_prewrite else "prepared")

    def _prewrite(self, *, failed_store=None):
        """Journal uncertain Prewrite before RPC so restart cleanup can roll it back."""
        # Preserve the first attempt's scope even when its reply was lost and a
        # later controller retries after a different fault boundary.
        timing = ("after-verified-fault" if failed_store is not None else "after-preparation")
        self.plan.setdefault("prewrite_timing", timing if self.plan.get("defer_prewrite") else "before-fault")
        self.save("prewrite-pending")
        value = self.rpc("prewrite", failed_store=failed_store)
        self.require_ok(value)
        self.plan.update(prewrite_result=value, prewritten_at_unix_seconds=time.time())
        self.save("prewritten")

    @staticmethod
    def require_ok(value):
        if (value.get("ok") is not True or value.get("error") or value.get("region_error")
                or value.get("key_errors")):
            raise RuntimeError("native RPC failed: " + json.dumps(value, sort_keys=True)[:2000])

    def rpc(self, kind, *, failed_store=None, return_value=False):
        """Route through cached Full peers and local status only, without PD or SQL."""
        peers = [peer for peer in self.plan["peers"] if peer["store_id"] != failed_store]
        for peer in peers:
            try:
                state = self.e.local(peer["store_id"], self.plan["region_id"])
            except RuntimeError:
                continue
            if (state.get("raft_role") == "Leader" and not state.get("is_witness")
                    and state.get("has_data_shard") and state.get("initialized")
                    and not state.get("applying_snapshot")):
                break
        else:
            return {"ok": False, "error": "no cached Full leader is ready"}
        request = {"id": "native-write", "kind": kind, "address": self.e.state["stores"][str(peer["store_id"])]["address"],
                   "capability": "full-v1", "region_id": self.plan["region_id"],
                   "conf_ver": self.plan["epoch"]["conf_ver"], "version": self.plan["epoch"]["version"],
                   "peer_id": peer["id"], "store_id": peer["store_id"], "key": self.plan["key"],
                   "timeout_ms": 2000, "return_value": return_value}
        for name in ("start_ts", "commit_ts", "read_ts"):
            if name in self.plan:
                request[name] = self.plan[name]
        if kind == "prewrite":
            request.update(value=self.plan["value"], lock_ttl_ms=1800000)
        payload = {"namespace": self.e.state["namespace"], "parallelism": 1, "requests": [request],
                   **{name: self.plan[name] for name in ("cluster_id", "keyspace_id", "keyspace_name")}}
        output = json.loads(self.e.kubectl(["exec", "-i", self.e.state["client_pod"], "-c", "benchtoolset", "--",
                                          self.installation["remote_path"]], input_data=json.dumps(payload), timeout=10))
        values = output.get("results")
        if not isinstance(values, list) or len(values) != 1 or values[0].get("id") != "native-write":
            raise RuntimeError("invalid native RPC response identity")
        return values[0]

    def verify_stopped(self, failed_store):
        """Fence Commit on exact stopped Full and PD process/container identities."""
        fault_mode(self.e.identity)
        store = self.e.state["stores"].get(str(failed_store))
        if (not store or store["capability"] != "full-v1"
                or not any(peer["store_id"] == failed_store for peer in self.plan["peers"])):
            raise RuntimeError("native fault gate requires an owned Full Store")
        required = [(store["pod"], "tikv-server"), *[(pod, "pd-server") for pod in self.e.state["pd_pods"]]]
        if len(required) < 2:
            raise RuntimeError("native PD-down gate requires inventoried PD processes")
        for pod, binary in required:
            entries = [entry for entry in self.e.suspended if entry["pod"] == pod and entry["binary"] == binary]
            if len(entries) != 1:
                raise RuntimeError("native Commit requires a journaled stopped Full and PD")
            entry = entries[0]
            if self.e.container_identity(pod, entry["container"]) != {key: entry[key] for key in ("pod_uid", "container_id")}:
                raise RuntimeError("fault container changed before native Commit")
            script = '''test "$(awk '{print $22}' "/proc/$1/stat")" = "$2"
test "$(cat "/proc/$1/comm")" = "$3"
case "$(awk '{print $3}' "/proc/$1/stat")" in T|t) echo stopped;; *) exit 1;; esac'''
            observed = self.e.kubectl(["exec", pod, "-c", entry["container"], "--", "sh", "-ec", script,
                                       "sh", entry["pid"], entry["start_ticks"], binary]).strip()
            if observed != "stopped":
                raise RuntimeError("native fault gate did not observe a stopped process")

    def validate_commit_window(self, timeout):
        """Check preparation and remaining lock lifetime without starting the fault."""
        phases = {"prepared", "commit-pending", "committed"}
        if self.plan.get("defer_prewrite") is True:
            phases.update(("prewrite-ready", "prewrite-pending", "prewritten"))
        if self.plan["phase"] not in phases or not 0 < timeout <= 600:
            raise RuntimeError("native transaction is not prepared or timeout is unbounded")
        origin = self.plan.get("prewritten_at_unix_seconds", self.plan.get("prepared_at_unix_seconds"))
        if not isinstance(origin, (int, float)) or isinstance(origin, bool):
            raise RuntimeError("native transaction preparation time is missing")
        age = time.time() - origin
        if not -60 <= age < 1800 - timeout - 30:
            raise RuntimeError("native prewrite lock has insufficient remaining lifetime")

    def commit_and_read(self, *, timeout=120, failed_store=None):
        """Prove a new committed value; the fault mode requires verified suspension.

        The elapsed interval starts after this call verifies the fault gate.
        The outer fault controller must also retain its original outage clock.
        """
        self.validate_commit_window(timeout)
        if failed_store is not None:
            self.verify_stopped(failed_store)
        started = time.monotonic()
        deferred = (self.plan.get("defer_prewrite") is True
                    and self.plan["phase"] in ("prewrite-ready", "prewrite-pending", "prewritten"))
        if deferred and failed_store is not None:
            self.plan.setdefault("prewrite_fault_gate_verified_at_unix_seconds", time.time())
        if not deferred:
            self.save("commit-pending" if self.plan["phase"] != "committed" else "committed")
        while time.monotonic() - started < timeout:
            try:
                if self.plan["phase"] in ("prewrite-ready", "prewrite-pending"):
                    self._prewrite(failed_store=failed_store)
                if self.plan["phase"] == "prewritten":
                    if self.plan["commit_ts"] < self.plan["prewrite_result"].get("min_commit_ts", 0):
                        # Reserved timestamps cannot be refreshed while PD is
                        # down. Abort instead of claiming a different Commit.
                        raise ValueError("reserved Commit TSO is below the recovered Prewrite minimum")
                    self.save("commit-pending")
                if self.plan["phase"] != "committed":
                    value = self.rpc("commit", failed_store=failed_store)
                    self.require_ok(value)
                    self.plan["commit_result"] = value
                    self.save("committed")
                value = self.rpc("get", failed_store=failed_store)
                self.require_ok(value)
            except (RuntimeError, json.JSONDecodeError, subprocess.TimeoutExpired) as error:
                self.plan["last_error"] = str(error)[:2000]
                self.e.save(self.journal_name, self.plan)
                time.sleep(0.2)
                continue
            if (value.get("not_found") or value.get("value_sha256") != self.plan["value_sha256"]
                    or value.get("value_bytes") != self.plan["value_bytes"]):
                raise RuntimeError("native read does not match the distinct committed row")
            if failed_store is not None:
                self.verify_stopped(failed_store)
            self.plan["read_result"] = value
            self.plan["elapsed_after_verified_gate_seconds"] = time.monotonic() - started
            self.save("verified")
            return {"region_id": self.plan["region_id"], "row": self.plan["row"],
                    "value_sha256": self.plan["value_sha256"], "value_bytes": self.plan["value_bytes"],
                    "pd_down": failed_store is not None,
                    "prewrite_timing": self.plan.get("prewrite_timing", "before-fault"),
                    "elapsed_after_verified_gate_seconds": self.plan["elapsed_after_verified_gate_seconds"]}
        raise RuntimeError("native commit/read did not complete within the bounded recovery interval")

    def cleanup(self, *, timeout=60):
        """After fault restoration, resolve any uncertain prewrite and restore the row."""
        if self.e.suspended or self.e.policies:
            raise RuntimeError("restore faults before native transaction cleanup")
        if not 0 < timeout <= 120:
            raise ValueError("native cleanup timeout must be within 1..120 seconds")
        if self.plan["phase"] == "cleaned" or "original" not in self.plan:
            return
        if "start_ts" in self.plan and "commit_result" not in self.plan:
            started = time.monotonic()
            while True:
                try:
                    rollback = self.rpc("rollback")
                    if rollback.get("ok"):
                        break
                    # A lost Commit reply can leave an already committed primary.
                    # Confirm its exact value before restoring SQL state.
                    if "commit_ts" not in self.plan:
                        self.require_ok(rollback)
                    value = self.rpc("get")
                    self.require_ok(value)
                    if (value.get("not_found") or value.get("value_sha256") != self.plan.get("value_sha256")
                            or value.get("value_bytes") != self.plan.get("value_bytes")):
                        raise RuntimeError("uncertain Commit could not be resolved during cleanup")
                    break
                except (RuntimeError, json.JSONDecodeError, subprocess.TimeoutExpired):
                    if time.monotonic() - started >= timeout:
                        raise
                    time.sleep(0.2)
        self.replace_value(self.plan["desired"], self.plan["original"])
        self.save("cleaned")


def cleanup_native_probes(probes):
    """Attempt every journaled transaction cleanup even if an earlier row fails."""
    failures = []
    for probe in probes:
        try:
            probe.cleanup()
        except Exception as error:
            failures.append(probe.journal_name + ": " + str(error))
    if failures:
        raise RuntimeError("native transaction cleanup failed: " + "; ".join(failures))


def restore_native_transactions(experiment, installation):
    """Resume all owned transaction journals after a stopped controller, then restore scheduling."""
    experiment.restore_faults()
    probes = []
    failures = []
    for path in sorted(experiment.directory.glob("native-write*-journal.json")):
        try:
            journal = json.loads(path.read_text())
            probe = NativeWriteProbe(experiment, installation, resume=True, label=journal.get("label", "default"))
            if probe.journal_name != path.name:
                raise RuntimeError("native journal filename does not match its label")
            probes.append(probe)
        except Exception as error:
            failures.append(path.name + ": " + str(error))
    try:
        try:
            cleanup_native_probes(probes)
        except Exception as error:
            failures.append(str(error))
    finally:
        experiment.restore_steady_scheduling()
    if failures:
        raise RuntimeError("native journal recovery failed: " + "; ".join(failures))
    return [probe.plan.get("label", "default") for probe in probes]


def require_idle(experiment):
    """Reject an active or unresolved steady write window and any active fault."""
    if experiment.suspended or experiment.policies:
        raise RuntimeError("native preparation refuses an active fault")
    for intent in experiment.directory.glob("steady-intent*.json"):
        result = intent.with_name(intent.name.replace("steady-intent", "steady", 1))
        if not result.exists():
            raise RuntimeError("native preparation refuses an active or unresolved steady window")


def install_probe(experiment, binary, build_proof):
    """Copy only the locally source-bound Linux/amd64 probe to the owned client Pod."""
    experiment.verify_owner()
    require_idle(experiment)
    proof = json.loads(build_proof.read_text())
    sources = Path(__file__).resolve().parent / "kv-probe"
    for name in ("main.go", "go.mod", "go.sum"):
        if hashlib.sha256((sources / name).read_bytes()).hexdigest() != proof.get("sources", {}).get(name):
            raise RuntimeError("native probe build proof does not match the current Go source")
    with binary.open("rb") as stream:
        header = stream.read(20)
        stream.seek(0)
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if (header[:6] != b"\x7fELF\x02\x01" or header[18:20] != b"\x3e\x00"
            or digest != proof.get("binary_sha256")):
        raise RuntimeError("native probe binary has an invalid architecture or digest")
    path = "/tmp/witness-kv-probe-" + digest[:16]
    evidence = {"namespace": experiment.state["namespace"], "owner_uid": experiment.state["owner_uid"],
                "binary_sha256": digest, "remote_path": path, "source_commit": proof["source_commit"]}
    artifact = experiment.directory / "artifacts/cached-kv-probe-install.json"
    if artifact.exists():
        old = json.loads(artifact.read_text())
        if any(old.get(key) != value for key, value in evidence.items()):
            raise RuntimeError("another native probe installation is already recorded")
    else:
        experiment.kubectl(["cp", str(binary), experiment.state["client_pod"] + ":" + path,
                            "-c", "benchtoolset"], timeout=120)
        experiment.kubectl(["exec", experiment.state["client_pod"], "-c", "benchtoolset", "--", "chmod", "700", path])
    actual = experiment.kubectl(["exec", experiment.state["client_pod"], "-c", "benchtoolset", "--",
                                 "sha256sum", path]).split()[0]
    if actual != digest:
        raise RuntimeError("installed native probe digest mismatch")
    if not artifact.exists():
        experiment.save("artifacts/cached-kv-probe-install.json", {
            **evidence, "at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "execution_id": experiment.state["execution_id"], "pod": experiment.state["client_pod"],
        })
    return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("smoke", "prepare", "commit", "cleanup", "cleanup-all"))
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--anchor-table", choices=("probe", "density_probe"), default="probe")
    parser.add_argument("--anchor-row", type=int, default=100)
    parser.add_argument("--failed-store", type=int)
    parser.add_argument("--label", default="default")
    args = parser.parse_args()
    # Import only at the executable boundary so run.py can use this lifecycle.
    from run import Experiment

    experiment = Experiment(args.directory)
    experiment.verify_owner()
    if args.command in ("cleanup", "cleanup-all"):
        experiment.restore_faults()
    installation = json.loads((args.directory / "artifacts/cached-kv-probe-install.json").read_text())
    validate_installation(experiment, installation)
    actual = experiment.kubectl(["exec", experiment.state["client_pod"], "-c", "benchtoolset", "--",
                                 "sha256sum", installation["remote_path"]]).split()[0]
    if actual != installation["binary_sha256"]:
        raise RuntimeError("native probe binary changed after installation")
    if args.command == "cleanup-all":
        labels = restore_native_transactions(experiment, installation)
        print(json.dumps({"cleaned_labels": labels, "schedule_restored": True}))
        return
    probe = NativeWriteProbe(experiment, installation, resume=args.command in ("commit", "cleanup"), label=args.label)
    if args.command in ("prepare", "smoke"):
        require_idle(experiment)
        if args.command == "prepare":
            experiment.fault_preflight()
        regions = experiment.table_regions("probe")
        if len(regions) != 1:
            raise RuntimeError("native probe requires the existing unsplit probe-table fixture")
        result = None
        try:
            probe.prepare(region=experiment.region(regions[0]), table="probe", row=1,
                          anchor_table=args.anchor_table, anchor_row=args.anchor_row)
            if args.command == "smoke":
                result = probe.commit_and_read()
        finally:
            if args.command == "smoke":
                probe.cleanup()
        if result is not None:
            experiment.save("native-write-smoke.json", {**result, "cleanup_verified": True,
                            "binary_sha256": installation["binary_sha256"]})
        print(json.dumps(result or {"phase": probe.plan["phase"], "region_id": probe.plan["region_id"]}))
    elif args.command == "commit":
        if args.failed_store is None:
            parser.error("commit requires --failed-store and verified stopped Full/PD processes")
        result = probe.commit_and_read(failed_store=args.failed_store)
        experiment.save("native-write-pd-down.json", result)
        print(json.dumps(result))
    else:
        probe.cleanup()
        print(json.dumps({"phase": probe.plan["phase"]}))


if __name__ == "__main__":
    main()
