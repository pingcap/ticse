#!/usr/bin/env python3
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

"""Behavioral checks for fork isolation and concurrently appended rollouts."""

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import codex_runtime

THREAD_ID = "11111111-1111-4111-8111-111111111111"
PARENT_ID = "22222222-2222-4222-8222-222222222222"


def record(kind, **payload):
    """Build rollout records whose identical timestamps cannot prove ownership."""
    return {"type": kind, "timestamp": "2026-11-10T00:00:00Z", "payload": payload}


class CodexRuntimeTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name)
        self.path = self.home / "sessions" / f"rollout-test-{THREAD_ID}.jsonl"
        self.path.parent.mkdir()
        self.parent = [
            record("session_meta", id=THREAD_ID, agent_path="/root/child"),
            record("session_meta", id=PARENT_ID),
            record(
                "turn_context", turn_id="parent", model="parent-model", effort="low"
            ),
            record("token_usage_record", thread_id=PARENT_ID, turn_id="parent"),
        ]
        self.child = [
            record("event_msg", type="task_started", turn_id="child"),
            record("turn_context", turn_id="child", model="child-model", effort="high"),
            record("event_msg", thread_id=THREAD_ID, turn_id="child"),
            record("response_item", type="function_call", call_id="call"),
            record(
                "token_usage_record",
                thread_id=THREAD_ID,
                turn_id="child",
                usage={"input_tokens": 4302, "cached_input_tokens": 4000},
            ),
        ]
        environment = patch.dict(
            os.environ,
            {
                "CODEX_HOME": str(self.home),
                "CODEX_THREAD_ID": THREAD_ID,
                "CODEX_SESSION_ID": PARENT_ID,
            },
        )
        environment.start()
        self.addCleanup(environment.stop)

    def write(self, records, tail=""):
        self.path.write_text(
            "".join(json.dumps(item) + "\n" for item in records) + tail,
            encoding="utf-8",
        )

    def test_reports_child_settings_despite_inherited_parent_metadata(self):
        self.write(self.parent + self.child)
        result = codex_runtime.read_current()
        self.assertEqual(result["model"], "child-model")
        self.assertEqual(result["reasoning_effort"], "high")
        self.assertEqual(result["context_tokens"], 4302)
        self.assertEqual(
            result["identity"],
            {"thread_id": THREAD_ID, "turn_id": "child", "agent_path": "/root/child"},
        )
        self.assertEqual(result["source"]["path"], str(self.path.resolve()))

    def test_rejects_inherited_context_without_child_evidence(self):
        self.write(self.parent)
        with self.assertRaises(codex_runtime.RuntimeInfoNotReady):
            codex_runtime.read_rollout(self.path, THREAD_ID)

    def test_rejects_metadata_for_a_different_thread(self):
        self.write(self.parent[1:] + self.child)
        with self.assertRaises(codex_runtime.RuntimeInfoNotReady):
            codex_runtime.read_rollout(self.path, THREAD_ID)

    def test_never_falls_back_when_the_newest_turn_is_unverified(self):
        self.write(
            self.parent
            + self.child
            + [record("turn_context", turn_id="new", model="new-model", effort="low")]
        )
        with self.assertRaises(codex_runtime.RuntimeInfoNotReady):
            codex_runtime.read_rollout(self.path, THREAD_ID)

    def test_rejects_previous_context_after_a_new_turn_starts(self):
        self.write(
            self.parent
            + self.child
            + [record("event_msg", type="task_started", turn_id="new")]
        )
        with self.assertRaises(codex_runtime.RuntimeInfoNotReady):
            codex_runtime.read_rollout(self.path, THREAD_ID)

    def test_rejects_usage_recorded_before_the_latest_tool_call(self):
        self.write(
            self.parent
            + self.child
            + [record("response_item", type="custom_tool_call", call_id="next")]
        )
        with self.assertRaises(codex_runtime.RuntimeInfoNotReady):
            codex_runtime.read_rollout(self.path, THREAD_ID)

    def test_rejects_inherited_usage_from_another_thread(self):
        usage = self.child.pop()
        usage["payload"]["thread_id"] = PARENT_ID
        self.write(self.parent + self.child + [usage])
        with self.assertRaises(codex_runtime.RuntimeInfoNotReady):
            codex_runtime.read_rollout(self.path, THREAD_ID)

    def test_rejects_usage_without_input_tokens(self):
        del self.child[-1]["payload"]["usage"]["input_tokens"]
        self.write(self.parent + self.child)
        with self.assertRaises(ValueError):
            codex_runtime.read_rollout(self.path, THREAD_ID)

    def test_tolerates_an_incomplete_final_record(self):
        self.write(self.parent + self.child, '{"unfinished":')
        self.assertEqual(codex_runtime.read_current()["model"], "child-model")

    def test_missing_settings_are_not_replaced_with_parent_values(self):
        for field in ("model", "effort"):
            with self.subTest(field=field):
                original = self.child[1]["payload"].pop(field)
                self.write(self.parent + self.child)
                with self.assertRaises(ValueError):
                    codex_runtime.read_rollout(self.path, THREAD_ID)
                self.child[1]["payload"][field] = original

    def test_does_not_use_session_id_when_thread_id_is_missing(self):
        del os.environ["CODEX_THREAD_ID"]
        with self.assertRaises(ValueError):
            codex_runtime.read_current()

    def test_rejects_ambiguous_rollout_paths(self):
        self.write(self.parent + self.child)
        archive = self.home / "archived_sessions"
        archive.mkdir()
        (archive / self.path.name).write_bytes(self.path.read_bytes())
        with self.assertRaises(ValueError):
            codex_runtime.read_current()

    def test_retries_until_own_turn_evidence_is_written(self):
        self.write(self.parent + self.child[:-1])
        with patch.object(
            codex_runtime.time,
            "sleep",
            side_effect=lambda _: self.write(self.parent + self.child),
        ):
            self.assertEqual(codex_runtime.read_current()["model"], "child-model")

    def test_stops_retrying_when_identity_evidence_remains_missing(self):
        self.write(self.parent)
        with patch.object(codex_runtime.time, "sleep") as sleep:
            with self.assertRaises(codex_runtime.RuntimeInfoNotReady):
                codex_runtime.read_current()
            self.assertLessEqual(
                sum(call.args[0] for call in sleep.call_args_list), 3.0
            )


if __name__ == "__main__":
    unittest.main()
