# Copyright 2026 PingCAP, Inc.
"""Exercise the native write lifecycle with uncertain RPCs and stopped PD."""

import base64
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest
from unittest import mock

from native_probe import NativeWriteProbe, install_probe, require_idle, restore_native_transactions


class Fixture:
    def __init__(self, directory):
        self.directory = directory
        self.database = "witness_e2e_native_fixture"
        self.identity = {"density_mode": "low"}
        self.state = {"run_id": "native-fixture", "namespace": "witness-test", "owner_uid": "owned-uid", "execution_id": 123,
                      "tikv_sha": "a" * 40, "pd_sha": "b" * 40, "client_pod": "client-0",
                      "pd_pods": ["pd-0"], "stores": {
                          "11": {"pod": "full-0", "capability": "full-v1", "address": "full-0.test:20160"},
                          "22": {"pod": "full-1", "capability": "full-v1", "address": "full-1.test:20160"},
                          "33": {"pod": "log-0", "capability": "log-only-v1", "address": "log-0.test:20160"}}}
        self.installation = {"namespace": "witness-test", "owner_uid": "owned-uid", "binary_sha256": "c" * 64,
                             "remote_path": "/tmp/witness-kv-probe-" + "c" * 16}
        self.region = {"id": 91, "epoch": {"version": 3, "conf_ver": 4},
                       "peers": [{"id": 111, "store_id": 11}, {"id": 222, "store_id": 22},
                                 {"id": 333, "store_id": 33, "is_witness": True}]}
        self.original = b"original-fixture-row".hex()
        self.current = self.original
        self.tso = 10000
        self.events = []
        self.suspended = []
        self.policies = []
        self.stopped = False
        self.locked = False
        self.committed = False
        self.native_value = None
        self.lose_commit_reply = False
        self.lose_prewrite_reply = False
        self.min_commit_ts_override = None
        self.wrong_read = False
        self.extra_column = b""

    def save(self, name, value):
        path = self.directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))

    def pd(self, path):
        if self.stopped:
            raise AssertionError("native fault phase contacted PD")
        self.events.append("pd")
        return {"id": 1, "name": "witness_e2e"}

    def sql(self, text):
        if self.stopped:
            raise AssertionError("native fault phase used SQL/TSO")
        self.events.append("sql")
        if text.startswith("SELECT TIDB_TABLE_ID"):
            return [{"table_id": 17}]
        if text.startswith("SELECT HEX(v)"):
            return [{"value": self.current.upper()}]
        match = re.search("SET v=X'([0-9a-f]+)'.*AND v=X'([0-9a-f]+)'", text)
        if match and self.current == match[2]:
            self.current = match[1]
        return []

    def remote(self, script, value):
        if self.stopped:
            raise AssertionError("native fault phase reserved a new timestamp")
        if (value["table"], value["row"]) != ("probe", 100):
            raise AssertionError("timestamp preparation touched the locked row")
        self.events.append("timestamp")
        self.tso += 100
        return json.dumps({"timestamp": self.tso})

    def local(self, store_id, region_id):
        leader = 22 if self.stopped else 11
        return {"raft_role": "Leader" if store_id == leader else "Follower", "is_witness": False,
                "has_data_shard": True, "initialized": True, "applying_snapshot": False}

    def container_identity(self, pod, container):
        return {"pod_uid": pod + "-uid", "container_id": pod + "-container"}

    def stop(self):
        self.stopped = True
        self.suspended = [{"pod": pod, "container": container, "binary": binary, "pid": "17",
                           "start_ticks": "123", **self.container_identity(pod, container)}
                          for pod, container, binary in (("full-0", "tikv", "tikv-server"), ("pd-0", "pd", "pd-server"))]

    def restore(self):
        self.stopped = False
        self.suspended = []

    def kubectl(self, args, **kwargs):
        if "--" in args and args[args.index("--") + 1] == "sh":
            self.events.append("verified-stop")
            return "stopped" if self.stopped else "running"
        request = json.loads(kwargs["input_data"])["requests"][0]
        kind = request["kind"]
        self.events.append(kind)
        result = {"id": "native-write", "ok": True}
        if kind == "prewrite":
            if self.stopped and "verified-stop" not in self.events:
                raise AssertionError("Prewrite preceded verified stop")
            if self.current != self.original:
                raise AssertionError("SQL fixture was not restored before native prewrite")
            self.locked = True
            self.native_value = base64.b64decode(request["value"])
            self.desired = self.native_value.removeprefix(b"encoded:").hex()
            result["min_commit_ts"] = (self.min_commit_ts_override
                                       if self.min_commit_ts_override is not None else request["start_ts"] + 1)
            if self.lose_prewrite_reply:
                self.lose_prewrite_reply = False
                raise RuntimeError("Prewrite applied but transport reply was lost")
        elif kind == "commit":
            if self.stopped and (not self.suspended or "verified-stop" not in self.events):
                raise AssertionError("Commit preceded verified stop")
            self.committed = True
            self.locked = False
            self.current = self.desired
            if self.lose_commit_reply:
                self.lose_commit_reply = False
                raise RuntimeError("Commit applied but transport reply was lost")
        elif kind == "rollback":
            if self.committed:
                result.update(ok=False, key_errors=[{"abort": "already committed"}])
            else:
                self.locked = False
        elif kind == "get":
            if self.locked:
                result.update(ok=False, key_errors=[{"locked": {}}])
            else:
                raw = self.native_value if self.committed else b"encoded:" + bytes.fromhex(self.current) + self.extra_column
                digest = hashlib.sha256(raw).hexdigest()
                result.update(value_sha256="0" * 64 if self.wrong_read else digest, value_bytes=len(raw))
                if request["return_value"]:
                    result["value"] = base64.b64encode(raw).decode()
        return json.dumps({"results": [result]})


class NativeProbeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="native-probe-test-")
        self.addCleanup(self.temp.cleanup)
        self.e = Fixture(Path(self.temp.name))
        self.env = mock.patch.dict(os.environ, {"WITNESS_SQL_PASSWORD": ""})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.probe = NativeWriteProbe(self.e, self.e.installation)

    def prepare(self, **options):
        self.probe.prepare(region=self.e.region, table="probe", row=1,
                           anchor_table="probe", anchor_row=100, **options)

    def test_deferred_prewrite_starts_after_verified_fault_without_pd_or_sql(self):
        self.prepare(defer_prewrite=True)
        self.assertEqual(self.probe.plan['phase'], 'prewrite-ready')
        self.assertFalse(self.e.locked)
        self.assertNotIn('prewrite', self.e.events)
        self.e.stop()
        boundary = len(self.e.events)
        result = self.probe.commit_and_read(failed_store=11)
        after = self.e.events[boundary:]
        self.assertEqual(result['prewrite_timing'], 'after-verified-fault')
        self.assertTrue(result['pd_down'])
        self.assertLess(after.index('verified-stop'), after.index('prewrite'))
        self.assertLess(after.index('prewrite'), after.index('commit'))
        self.assertLess(after.index('commit'), after.index('get'))
        self.assertFalse({'pd', 'sql', 'timestamp'} & set(after))
        self.assertGreaterEqual(self.probe.plan['prewritten_at_unix_seconds'],
                                self.probe.plan['prewrite_fault_gate_verified_at_unix_seconds'])
        self.e.restore()
        self.probe.cleanup()
        self.assertEqual(self.e.current, self.e.original)

    def test_deferred_prewrite_requires_stopped_full_and_pd_before_writing(self):
        self.prepare(defer_prewrite=True)
        with self.assertRaisesRegex(RuntimeError, 'journaled stopped'):
            self.probe.commit_and_read(failed_store=11)
        self.assertNotIn('prewrite', self.e.events)
        self.assertNotIn('commit', self.e.events)

    def test_lost_deferred_prewrite_reply_is_rolled_back_after_controller_restart(self):
        self.prepare(defer_prewrite=True)
        self.e.stop()
        self.e.lose_prewrite_reply = True
        with mock.patch('native_probe.time.sleep', side_effect=InterruptedError('controller crashed')):
            with self.assertRaises(InterruptedError):
                self.probe.commit_and_read(failed_store=11)
        self.assertEqual(self.probe.plan['phase'], 'prewrite-pending')
        self.assertTrue(self.e.locked)
        self.e.restore()
        resumed = NativeWriteProbe(self.e, self.e.installation, resume=True)
        resumed.cleanup()
        self.assertFalse(self.e.locked)
        self.assertEqual(self.e.current, self.e.original)
        self.assertNotIn('commit', self.e.events)

    def test_deferred_prewrite_rejects_a_reserved_commit_below_the_server_minimum(self):
        self.prepare(defer_prewrite=True)
        self.e.min_commit_ts_override = self.probe.plan['commit_ts'] + 1
        self.e.stop()
        boundary = len(self.e.events)
        with self.assertRaisesRegex(ValueError, 'below the recovered Prewrite minimum'):
            self.probe.commit_and_read(failed_store=11)
        self.assertNotIn('commit', self.e.events)
        self.assertFalse({'pd', 'sql', 'timestamp'} & set(self.e.events[boundary:]))
        self.e.restore()
        self.probe.cleanup()
        self.assertFalse(self.e.locked)

    def test_deferred_prewrite_rejects_stale_timestamp_reservations_before_fault(self):
        self.prepare(defer_prewrite=True)
        self.probe.plan['prepared_at_unix_seconds'] -= 1790
        with self.assertRaisesRegex(RuntimeError, 'remaining lifetime'):
            self.probe.validate_commit_window(120)
        self.assertNotIn('prewrite', self.e.events)

    def test_prewrite_before_fault_cannot_be_relabeled_after_a_lost_commit_reply(self):
        self.prepare(defer_prewrite=True)
        self.e.lose_commit_reply = True
        with mock.patch('native_probe.time.sleep', side_effect=InterruptedError('controller crashed')):
            with self.assertRaises(InterruptedError):
                self.probe.commit_and_read()
        self.e.stop()
        boundary = len(self.e.events)
        resumed = NativeWriteProbe(self.e, self.e.installation, resume=True)
        result = resumed.commit_and_read(failed_store=11)
        self.assertEqual(result['prewrite_timing'], 'after-preparation')
        self.assertNotIn('prewrite', self.e.events[boundary:])
        self.e.restore()
        resumed.cleanup()

    def test_prewrite_is_durable_before_commit_timestamp_reservation(self):
        self.prepare()
        self.assertEqual(self.probe.plan["phase"], "prepared")
        self.assertEqual(self.e.current, self.e.original)
        self.assertTrue(self.e.locked)
        before, after = self.e.events[:self.e.events.index("prewrite")], self.e.events[self.e.events.index("prewrite") + 1:]
        self.assertEqual(before.count("timestamp"), 3)
        self.assertEqual(after, ["timestamp", "timestamp"])
        self.assertLess(self.probe.plan["start_ts"], self.probe.plan["commit_ts"])
        self.assertLess(self.probe.plan["commit_ts"], self.probe.plan["read_ts"])

    def test_pd_down_commit_and_read_use_only_cached_routes(self):
        self.prepare()
        self.e.stop()
        boundary = len(self.e.events)
        result = self.probe.commit_and_read(failed_store=11)
        self.assertTrue(result["pd_down"])
        self.assertEqual(self.probe.plan["phase"], "verified")
        self.assertNotIn("pd", self.e.events[boundary:])
        self.assertNotIn("sql", self.e.events[boundary:])
        self.assertNotIn("timestamp", self.e.events[boundary:])
        self.assertLess(self.e.events[boundary:].index("verified-stop"), self.e.events[boundary:].index("commit"))
        self.e.restore()
        self.probe.cleanup()
        self.assertEqual(self.e.current, self.e.original)

    def test_commit_requires_actual_stopped_processes_and_low_density(self):
        self.prepare()
        with self.assertRaisesRegex(RuntimeError, "journaled stopped"):
            self.probe.commit_and_read(failed_store=11)
        self.assertNotIn("commit", self.e.events)
        self.e.stop()
        self.e.identity["density_mode"] = "high"
        with self.assertRaisesRegex(RuntimeError, "steady-state"):
            self.probe.commit_and_read(failed_store=11)
        self.assertNotIn("commit", self.e.events)

    def test_replaced_container_cannot_satisfy_fault_gate(self):
        self.prepare()
        self.e.stop()
        self.e.suspended[0]["container_id"] = "old-container"
        with self.assertRaisesRegex(RuntimeError, "container changed"):
            self.probe.commit_and_read(failed_store=11)
        self.assertNotIn("commit", self.e.events)

    def test_restart_rolls_back_prepared_transaction(self):
        self.prepare()
        resumed = NativeWriteProbe(self.e, self.e.installation, resume=True)
        resumed.cleanup()
        self.assertFalse(self.e.locked)
        self.assertEqual(resumed.plan["phase"], "cleaned")
        self.assertEqual(self.e.current, self.e.original)

    def test_lost_commit_reply_can_be_cleaned_after_restart(self):
        self.prepare()
        self.e.lose_commit_reply = True
        with mock.patch("native_probe.time.sleep", side_effect=InterruptedError("controller crashed")):
            with self.assertRaises(InterruptedError):
                self.probe.commit_and_read()
        self.assertEqual(self.probe.plan["phase"], "commit-pending")
        resumed = NativeWriteProbe(self.e, self.e.installation, resume=True)
        resumed.cleanup()
        self.assertEqual(resumed.plan["phase"], "cleaned")
        self.assertEqual(self.e.current, self.e.original)

    def test_cleanup_restores_uncertain_sql_staging_without_a_native_lock(self):
        self.probe.plan.update(table="probe", row=1, original=self.e.original, desired=b"new-value".hex())
        self.probe.save("stage-pending")
        self.e.current = self.probe.plan["desired"]
        NativeWriteProbe(self.e, self.e.installation, resume=True).cleanup()
        self.assertEqual(self.e.current, self.e.original)
        self.assertNotIn("rollback", self.e.events)

    def test_cleanup_preserves_an_unrelated_row_change(self):
        self.prepare()
        self.e.current = b"another-writer".hex()
        with self.assertRaisesRegex(RuntimeError, "outside this transaction"):
            self.probe.cleanup()
        self.assertEqual(self.e.current, b"another-writer".hex())
        self.assertNotEqual(self.probe.plan["phase"], "cleaned")

    def test_wrong_read_digest_never_reports_recovery(self):
        self.prepare()
        self.e.wrong_read = True
        with self.assertRaisesRegex(RuntimeError, "distinct committed row"):
            self.probe.commit_and_read()
        self.assertNotEqual(self.probe.plan["phase"], "verified")

    def test_anchor_cannot_be_the_native_write_target(self):
        with self.assertRaisesRegex(RuntimeError, "distinct unlocked anchor"):
            self.probe.prepare(region=self.e.region, table="probe", row=1, anchor_table="probe", anchor_row=1)
        self.assertEqual(self.e.events, [])

    def test_staged_value_remains_distinct_when_random_bytes_match_original(self):
        with mock.patch("native_probe.secrets.token_bytes", return_value=bytes.fromhex(self.e.original)):
            self.prepare()
        self.assertNotEqual(self.probe.plan["original"], self.probe.plan["desired"])

    def test_restart_rejects_a_different_owner(self):
        self.prepare()
        self.e.state["owner_uid"] = "reused-namespace"
        installation = {**self.e.installation, "owner_uid": "reused-namespace"}
        with self.assertRaisesRegex(RuntimeError, "another experiment"):
            NativeWriteProbe(self.e, installation, resume=True)

    def test_separate_recovery_labels_keep_independent_transaction_journals(self):
        self.prepare()
        other = NativeWriteProbe(self.e, self.e.installation, label="snapshot-recovery-pd-down")
        other.plan.update(table="probe", row=2, original=self.e.original, desired=b"distinct-row".hex())
        other.save("stage-pending")
        first = NativeWriteProbe(self.e, self.e.installation, resume=True)
        resumed = NativeWriteProbe(self.e, self.e.installation, resume=True, label="snapshot-recovery-pd-down")
        self.assertEqual(first.plan["row"], 1)
        self.assertEqual(resumed.plan["row"], 2)
        self.assertNotEqual(first.journal_name, resumed.journal_name)

    def test_expiring_lock_refuses_commit_before_fault_gate(self):
        self.prepare()
        self.probe.plan["prewritten_at_unix_seconds"] -= 1790
        with self.assertRaisesRegex(RuntimeError, "remaining lifetime"):
            self.probe.commit_and_read()
        self.assertNotIn("commit", self.e.events)

    def test_commit_window_is_validated_before_starting_a_group_fault(self):
        self.prepare()
        before = list(self.e.events)
        self.probe.validate_commit_window(600)
        self.assertEqual(self.e.events, before)
        for timeout in [0, 601]:
            with self.subTest(timeout=timeout), self.assertRaisesRegex(RuntimeError, 'unbounded'):
                self.probe.validate_commit_window(timeout)
        self.probe.plan['prewritten_at_unix_seconds'] -= 1200
        with self.assertRaisesRegex(RuntimeError, 'remaining lifetime'):
            self.probe.validate_commit_window(600)
        self.assertEqual(self.e.events, before)

    def test_restart_cleans_all_journals_before_restoring_pd_scheduling(self):
        self.prepare()
        self.e.stop()
        restored = []

        def restore_schedule():
            self.assertFalse(self.e.stopped)
            journal = json.loads((self.e.directory / self.probe.journal_name).read_text())
            self.assertEqual(journal['phase'], 'cleaned')
            restored.append(True)

        with mock.patch.object(self.e, 'restore_faults', side_effect=self.e.restore, create=True), \
                mock.patch.object(self.e, 'restore_steady_scheduling', side_effect=restore_schedule, create=True):
            labels = restore_native_transactions(self.e, self.e.installation)
        self.assertEqual(labels, ['default'])
        self.assertEqual(restored, [True])
        self.assertFalse(self.e.locked)

    def test_bad_journal_does_not_skip_recovery_of_other_owned_transactions(self):
        self.prepare()
        bad = json.loads((self.e.directory / self.probe.journal_name).read_text())
        bad['identity']['owner_uid'] = 'another-owner'
        bad['label'] = 'foreign'
        path = self.e.directory / 'native-write-foreign-journal.json'
        path.write_text(json.dumps(bad))
        with mock.patch.object(self.e, 'restore_faults', side_effect=self.e.restore, create=True), \
                mock.patch.object(self.e, 'restore_steady_scheduling', create=True) as schedule, \
                self.assertRaisesRegex(RuntimeError, 'another experiment'):
            restore_native_transactions(self.e, self.e.installation)
        schedule.assert_called_once()
        self.assertEqual(json.loads((self.e.directory / self.probe.journal_name).read_text())['phase'], 'cleaned')
        self.assertEqual(json.loads(path.read_text()), bad)

    def test_transport_timeout_retries_an_idempotent_commit(self):
        self.prepare()
        original = self.probe.rpc
        calls = []
        def rpc(kind, **kwargs):
            calls.append(kind)
            if len(calls) == 1:
                raise subprocess.TimeoutExpired("kubectl", 10)
            return original(kind, **kwargs)
        with mock.patch.object(self.probe, "rpc", side_effect=rpc), mock.patch("native_probe.time.sleep"):
            self.probe.commit_and_read()
        self.assertEqual(calls, ["commit", "commit", "get"])

    def test_cleanup_retries_until_a_full_leader_is_available(self):
        self.prepare()
        original = self.probe.rpc
        calls = []
        def rpc(kind, **kwargs):
            calls.append(kind)
            if len(calls) == 1:
                return {"ok": False, "error": "no cached Full leader is ready"}
            if kind == "get":
                return {"ok": False, "key_errors": [{"locked": {}}]}
            return original(kind, **kwargs)
        with mock.patch.object(self.probe, "rpc", side_effect=rpc), mock.patch("native_probe.time.sleep"):
            self.probe.cleanup()
        self.assertEqual(calls, ["rollback", "get", "rollback"])
        self.assertFalse(self.e.locked)

    def test_preparation_waits_for_a_terminal_steady_window(self):
        (self.e.directory / "steady-intent-regions-1024.json").write_text("{}")
        with self.assertRaisesRegex(RuntimeError, "unresolved steady window"):
            require_idle(self.e)
        (self.e.directory / "steady-regions-1024.json").write_text("{}")
        require_idle(self.e)
        self.e.stop()
        with self.assertRaisesRegex(RuntimeError, "active fault"):
            require_idle(self.e)

    def test_prewrite_rejects_a_concurrent_change_to_another_column(self):
        original = self.e.remote
        calls = []
        def reserve(script, value):
            calls.append(value)
            if len(calls) == 3:
                self.e.extra_column = b"changed-version-column"
            return original(script, value)
        with mock.patch.object(self.e, "remote", side_effect=reserve):
            with self.assertRaisesRegex(RuntimeError, "row changed before native prewrite"):
                self.prepare()
        self.probe.cleanup()
        self.assertNotIn("prewrite", self.e.events)
        self.assertEqual(self.e.extra_column, b"changed-version-column")

    def test_installation_binds_source_binary_and_remote_digest(self):
        sources = Path(__file__).parent / "kv-probe"
        binary = self.e.directory / "probe"
        binary.write_bytes(b"\x7fELF\x02\x01" + b"\x00" * 12 + b"\x3e\x00" + b"fixture")
        digest = hashlib.sha256(binary.read_bytes()).hexdigest()
        proof = self.e.directory / "build-proof.json"
        proof.write_text(json.dumps({"source_commit": "d" * 40, "binary_sha256": digest,
                                    "sources": {name: hashlib.sha256((sources / name).read_bytes()).hexdigest()
                                                for name in ("main.go", "go.mod", "go.sum")}}))
        def kubectl(args, **kwargs):
            return digest + "  /tmp/probe" if "sha256sum" in args else ""
        with mock.patch.object(self.e, "verify_owner", create=True) as owner, \
                mock.patch.object(self.e, "kubectl", side_effect=kubectl) as kube:
            result = install_probe(self.e, binary, proof)
        owner.assert_called_once()
        self.assertEqual(result["binary_sha256"], digest)
        self.assertEqual(kube.call_args_list[0].args[0][0], "cp")
        self.assertTrue((self.e.directory / "artifacts/cached-kv-probe-install.json").exists())
        body = json.loads(proof.read_text())
        body["sources"]["main.go"] = "e" * 64
        proof.write_text(json.dumps(body))
        with mock.patch.object(self.e, "verify_owner", create=True), \
                mock.patch.object(self.e, "kubectl") as kube, \
                self.assertRaisesRegex(RuntimeError, "Go source"):
            install_probe(self.e, binary, proof)
        kube.assert_not_called()


if __name__ == "__main__":
    unittest.main()
