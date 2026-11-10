#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Check the hand-built-testbed recovery helpers without touching a cluster."""

import json
import unittest
from pathlib import Path
import tempfile

import manual_recovery


REGION = {
    "id": 170475,
    "start_key": "7800000174800000ff000000000d000000fc",
    "peers": [
        {"id": 170476, "store_id": 1},
        {"id": 170477, "store_id": 4},
        {"id": 170478, "store_id": 33, "is_witness": True},
    ],
}
STATE = {"leader_id": 170476, "region_epoch": {"version": 60, "conf_ver": 5}}


class ClassificationTest(unittest.TestCase):
    def test_splits_region_into_leader_lagging_and_witness(self):
        classified = manual_recovery.classify_region(REGION, STATE)
        self.assertEqual(classified["origin"]["id"], 170476)
        self.assertEqual(classified["lagging"]["id"], 170477)
        self.assertEqual(classified["witness"]["store_id"], 33)
        self.assertEqual(classified["epoch"], {"version": 60, "conf_ver": 5})

    def test_rejects_a_region_that_is_not_2f1w(self):
        region = json.loads(json.dumps(REGION))
        region["peers"] = region["peers"][:2]
        with self.assertRaises(ValueError):
            manual_recovery.classify_region(region, STATE)

    def test_rejects_a_leader_that_is_not_a_full_peer(self):
        state = dict(STATE, leader_id=170478)
        with self.assertRaises(ValueError):
            manual_recovery.classify_region(REGION, state)


class ProbeKeyTest(unittest.TestCase):
    def test_key_stays_inside_the_region_and_keeps_the_api_v2_prefix(self):
        key = manual_recovery.probe_key(REGION["start_key"])
        start = bytes.fromhex(REGION["start_key"])
        self.assertEqual(key[:4], start[:4])
        self.assertGreater(len(key), len(start))
        self.assertTrue(key > start)

    def test_rejects_a_region_key_without_the_api_v2_prefix(self):
        with self.assertRaises(ValueError):
            manual_recovery.probe_key("0000000174800000ff")


class TimestampTest(unittest.TestCase):
    def test_accepts_ordered_positive_timestamps(self):
        self.assertEqual(manual_recovery.check_timestamps(10, 20, 21), (10, 20, 21))

    def test_rejects_unordered_or_zero_timestamps(self):
        for triple in ((0, 20, 21), (20, 20, 21), (10, 20, 20), (-1, 20, 21)):
            with self.assertRaises(ValueError):
                manual_recovery.check_timestamps(*triple)


class PrewriteGuardTest(unittest.TestCase):
    def test_accepts_a_prewrite_without_a_later_min_commit_ts(self):
        result = {"ok": True, "min_commit_ts": 0}
        self.assertIs(manual_recovery.prewrite_guard(result, 100), result)

    def test_rejects_a_min_commit_ts_above_the_prepared_commit_ts(self):
        with self.assertRaises(RuntimeError):
            manual_recovery.prewrite_guard({"ok": True, "min_commit_ts": 101}, 100)

    def test_rejects_a_failed_prewrite(self):
        with self.assertRaises(RuntimeError):
            manual_recovery.prewrite_guard({"ok": False, "error": "region"}, 100)


class GapTest(unittest.TestCase):
    def test_gap_requires_the_witness_to_truncate_past_the_full(self):
        self.assertTrue(manual_recovery.gap_proven(115, 120))
        self.assertFalse(manual_recovery.gap_proven(115, 115))
        self.assertFalse(manual_recovery.gap_proven(115, 43))


class JournalTest(unittest.TestCase):
    def test_round_trips_and_derives_the_restore_plan(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "journal.json"
            journal = manual_recovery.Journal(path)
            journal.data["statefulsets"]["tc-tikv"] = {
                "command": ["/bin/sh", "/usr/local/bin/tikv_start_script.sh"], "partition": 2}
            journal.data["clusters"]["tc"] = {"paused": True}
            journal.save()

            reopened = manual_recovery.Journal(path)
            self.assertEqual(reopened.data["statefulsets"]["tc-tikv"]["partition"], 2)
            plan = manual_recovery.restore_plan(reopened.data)
            self.assertIn({"kind": "statefulset", "name": "tc-tikv",
                           "command": ["/bin/sh", "/usr/local/bin/tikv_start_script.sh"],
                           "partition": 2}, plan)
            self.assertIn({"kind": "tidbcluster", "name": "tc", "paused": False}, plan)

    def test_rejects_an_unknown_journal_schema(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "journal.json"
            path.write_text(json.dumps({"schema_version": 99}))
            with self.assertRaises(RuntimeError):
                manual_recovery.Journal(path)


class AddressTest(unittest.TestCase):
    def test_pod_name_is_the_leading_dns_label(self):
        address = ("logs-tikv-0.logs-tikv-peer.witness.svc.cluster.local:20160")
        self.assertEqual(manual_recovery.ManualEnvironment.pod_of_address(address), "logs-tikv-0")


if __name__ == "__main__":
    unittest.main()
