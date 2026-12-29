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

"""Behavioral checks for subagent isolation and concurrently appended transcripts."""

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import claude_code_runtime

SESSION_ID = "11111111-1111-4111-8111-111111111111"
AGENT_ID = "a0123456789abcdef"
CALL_ID = "child-k3v9q7x2"
COMMAND = f"python3 runtime_info.py --harness claude-code --call-id {CALL_ID}"


def tool_call(tool_use_id, command, model="child-model", effort="high", **fields):
    """Build an assistant record issuing one shell tool call."""
    return {
        "type": "assistant",
        "sessionId": SESSION_ID,
        "effort": effort,
        "perTurnEffort": effort,
        "requestId": f"req-{tool_use_id}",
        "timestamp": "2026-11-10T00:00:00Z",
        "message": {
            "model": model,
            "usage": {
                "input_tokens": 2,
                "cache_creation_input_tokens": 300,
                "cache_read_input_tokens": 4000,
                "output_tokens": 16,
            },
            "content": [
                {"type": "tool_use", "id": tool_use_id, "input": {"command": command}}
            ],
        },
        **fields,
    }


def tool_result(tool_use_id):
    """Build the user record answering a tool call."""
    return {
        "type": "user",
        "message": {
            "content": [{"type": "tool_result", "tool_use_id": tool_use_id}]
        },
    }


class ClaudeCodeRuntimeTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name)
        project = self.home / "projects" / "-repo"
        self.main_path = project / f"{SESSION_ID}.jsonl"
        self.agent_path = project / SESSION_ID / "subagents" / f"agent-{AGENT_ID}.jsonl"
        self.agent_path.parent.mkdir(parents=True)
        # The parent passes the call ID in a spawn prompt, not a shell command.
        self.write(
            self.main_path,
            [
                {
                    "type": "assistant",
                    "message": {
                        "model": "parent-model",
                        "content": [
                            {
                                "type": "tool_use",
                                "id": "spawn",
                                "input": {"prompt": COMMAND},
                            }
                        ],
                    },
                }
            ],
        )
        self.child = [tool_call("child", COMMAND, agentId=AGENT_ID)]
        environment = patch.dict(
            os.environ,
            {"CLAUDE_CONFIG_DIR": str(self.home), "CLAUDE_CODE_SESSION_ID": SESSION_ID},
        )
        environment.start()
        self.addCleanup(environment.stop)

    def write(self, path, records, tail=""):
        path.write_text(
            "".join(json.dumps(item) + "\n" for item in records) + tail,
            encoding="utf-8",
        )

    def test_reports_subagent_settings_despite_shared_session_id(self):
        self.write(self.agent_path, self.child)
        result = claude_code_runtime.read_current(CALL_ID)
        self.assertEqual(result["model"], "child-model")
        self.assertEqual(result["reasoning_effort"], "high")
        self.assertEqual(result["context_tokens"], 4302)
        self.assertEqual(
            result["identity"],
            {"session_id": SESSION_ID, "tool_use_id": "child", "agent_id": AGENT_ID},
        )
        self.assertEqual(result["source"]["path"], str(self.agent_path.resolve()))

    def test_reports_main_agent_without_agent_id(self):
        self.write(self.main_path, [tool_call("main", COMMAND, model="parent-model")])
        result = claude_code_runtime.read_current(CALL_ID)
        self.assertEqual(result["model"], "parent-model")
        self.assertNotIn("agent_id", result["identity"])

    def test_ignores_other_agents_concurrent_calls(self):
        other = "other-m5x1c8v3"
        self.write(
            self.main_path,
            [tool_call("main", COMMAND.replace(CALL_ID, other), model="parent-model")],
        )
        self.write(self.agent_path, self.child)
        self.assertEqual(
            claude_code_runtime.read_current(CALL_ID)["model"], "child-model"
        )

    def test_matches_only_whole_call_id_tokens(self):
        self.write(self.agent_path, [tool_call("child", COMMAND + "x")])
        with self.assertRaises(claude_code_runtime.RuntimeInfoNotReady):
            claude_code_runtime.read_session([self.agent_path], CALL_ID)
        self.write(
            self.agent_path, [tool_call("child", f"run --call-id={CALL_ID}; echo")]
        )
        self.assertEqual(
            claude_code_runtime.read_session([self.agent_path], CALL_ID)["model"],
            "child-model",
        )

    def test_rejects_a_reused_call_id_from_an_answered_call(self):
        self.write(self.agent_path, self.child + [tool_result("child")])
        with self.assertRaises(claude_code_runtime.RuntimeInfoNotReady):
            claude_code_runtime.read_session([self.agent_path], CALL_ID)

    def test_rejects_a_call_id_pending_in_two_agents(self):
        self.write(self.main_path, [tool_call("main", COMMAND)])
        self.write(self.agent_path, self.child)
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            claude_code_runtime.read_current(CALL_ID)

    def test_missing_settings_are_errors(self):
        no_cache_read = tool_call("child", COMMAND)
        del no_cache_read["message"]["usage"]["cache_read_input_tokens"]
        for field, record in (
            ("usage", no_cache_read),
            ("model", tool_call("child", COMMAND, model=None)),
            ("effort", tool_call("child", COMMAND, effort=None)),
            ("conflict", {**tool_call("child", COMMAND), "perTurnEffort": "low"}),
        ):
            with self.subTest(field=field):
                self.write(self.agent_path, [record])
                with self.assertRaises(ValueError):
                    claude_code_runtime.read_session([self.agent_path], CALL_ID)

    def test_tolerates_an_incomplete_final_record(self):
        self.write(self.agent_path, self.child, '{"unfinished":')
        self.assertEqual(
            claude_code_runtime.read_current(CALL_ID)["model"], "child-model"
        )

    def test_rejects_call_ids_that_cannot_be_unique_literals(self):
        for call_id in ("short", "has space1", "$(uuidgen)"):
            with self.subTest(call_id=call_id):
                with self.assertRaises(ValueError):
                    claude_code_runtime.read_current(call_id)

    def test_requires_session_id(self):
        del os.environ["CLAUDE_CODE_SESSION_ID"]
        with self.assertRaises(ValueError):
            claude_code_runtime.read_current(CALL_ID)

    def test_retries_until_the_issuing_call_is_written(self):
        self.write(self.agent_path, [])
        with patch.object(
            claude_code_runtime.time,
            "sleep",
            side_effect=lambda _: self.write(self.agent_path, self.child),
        ):
            self.assertEqual(
                claude_code_runtime.read_current(CALL_ID)["model"], "child-model"
            )

    def test_stops_retrying_when_the_issuing_call_remains_missing(self):
        with patch.object(claude_code_runtime.time, "sleep") as sleep:
            with self.assertRaises(claude_code_runtime.RuntimeInfoNotReady):
                claude_code_runtime.read_current(CALL_ID)
            self.assertLessEqual(
                sum(call.args[0] for call in sleep.call_args_list), 3.0
            )


if __name__ == "__main__":
    unittest.main()
