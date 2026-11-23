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

"""Behavioral checks for agy identity isolation, stale metadata, and retries."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import agy_runtime

CONVERSATION_ID = "11111111-1111-4111-8111-111111111111"
OTHER_CONVERSATION_ID = "22222222-2222-4222-8222-222222222222"
TRAJECTORY_ID = "33333333-3333-4333-8333-333333333333"
COMMAND = "python3 -B runtime_info.py --harness agy"


def source_metadata(
    step_index=2,
    conversation_id=CONVERSATION_ID,
    tool_call_id="call_123",
    tool_name="run_command",
    command=COMMAND,
):
    """Build ANTIGRAVITY_SOURCE_METADATA for a running tool call."""
    return json.dumps(
        {
            "tool": {
                "conversationId": conversation_id,
                "stepIndex": step_index,
                "toolCall": {
                    "id": tool_call_id,
                    "name": tool_name,
                    "argumentsJson": json.dumps({"CommandLine": command}),
                },
            }
        }
    )


def planner_response(
    step_index=1,
    model="gemini-4-neon-high",
    input_tokens=4000,
    cache_read_tokens=8000,
    tool_calls=None,
    status="DONE",
    **fields,
):
    """Build a PLANNER_RESPONSE transcript record."""
    if tool_calls is None:
        tool_calls = [
            {"name": "run_command", "args": {"CommandLine": json.dumps(COMMAND)}}
        ]
    return {
        "step_index": step_index,
        "source": "MODEL",
        "type": "PLANNER_RESPONSE",
        "status": status,
        "created_at": "2026-11-20T13:20:00Z",
        "model": model,
        "input_tokens": input_tokens,
        "cache_read_tokens": cache_read_tokens,
        "output_tokens": 200,
        "tool_calls": tool_calls,
        **fields,
    }


def generic_result(step_index, status="DONE"):
    """Build a completed tool result record."""
    return {
        "step_index": step_index,
        "source": "MODEL",
        "type": "GENERIC",
        "status": status,
        "created_at": "2026-11-20T13:20:01Z",
        "content": "ok",
    }


class AgyRuntimeTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.app_dir = Path(directory.name)
        self.logs_dir = (
            self.app_dir
            / "brain"
            / CONVERSATION_ID
            / ".system_generated"
            / "logs"
        )
        self.logs_dir.mkdir(parents=True)
        self.path = self.logs_dir / "transcript.jsonl"
        self.full_path = self.logs_dir / "transcript_full.jsonl"
        self.records = [
            {
                "step_index": 0,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "created_at": "2026-11-20T13:19:59Z",
                "content": "check runtime info",
            },
            planner_response(),
        ]
        environment = patch.dict(
            os.environ,
            {
                "ANTIGRAVITY_APP_DATA_DIR": str(self.app_dir),
                "ANTIGRAVITY_CONVERSATION_ID": CONVERSATION_ID,
                "ANTIGRAVITY_TRAJECTORY_ID": TRAJECTORY_ID,
                "ANTIGRAVITY_SOURCE_METADATA": source_metadata(),
            },
        )
        environment.start()
        self.addCleanup(environment.stop)

    def write(self, path, records, tail=""):
        path.write_text(
            "".join(json.dumps(item) + "\n" for item in records) + tail,
            encoding="utf-8",
        )

    def test_reports_model_effort_tokens_and_identity(self):
        self.write(self.path, self.records)
        result = agy_runtime.read_current()
        self.assertEqual(result["model"], "gemini-4-neon-high")
        self.assertEqual(result["reasoning_effort"], "high")
        self.assertEqual(result["context_tokens"], 12000)
        self.assertEqual(
            result["identity"],
            {
                "conversation_id": CONVERSATION_ID,
                "step_index": 2,
                "tool_call_id": "call_123",
                "trajectory_id": TRAJECTORY_ID,
            },
        )
        self.assertEqual(
            result["source"],
            {
                "path": str(self.path.resolve()),
                "line": 2,
                "record_type": "PLANNER_RESPONSE",
                "step_index": 1,
                "timestamp": "2026-11-20T13:20:00Z",
            },
        )

    def test_supports_parallel_tool_calls_and_sibling_results(self):
        parallel_calls = [
            {"name": "read_file", "args": {"Path": json.dumps("/tmp/a")}},
            {"name": "run_command", "args": {"CommandLine": json.dumps(COMMAND)}},
            {"name": "read_file", "args": {"Path": json.dumps("/tmp/b")}},
        ]
        # Both sibling tool calls already completed before our run_command ends.
        self.write(
            self.path,
            [
                planner_response(step_index=10, tool_calls=parallel_calls),
                generic_result(11),
                generic_result(13),
            ],
        )
        with patch.dict(
            os.environ,
            {"ANTIGRAVITY_SOURCE_METADATA": source_metadata(step_index=12)},
        ):
            result = agy_runtime.read_current()
        self.assertEqual(result["identity"]["step_index"], 12)
        self.assertEqual(result["source"]["step_index"], 10)

    def test_extracts_effort_from_slug_and_parenthesized_display_names(self):
        cases = (
            ("gemini-4-neon-high", "high"),
            ("gemini-4-neon-xhigh", "xhigh"),
            ("claude-opus-5-5-medium", "medium"),
            ("gemini-3.8-flash-low", "low"),
            ("gpt-oss-120b-medium", "medium"),
            ("Gemini 4 Neon (High)", "high"),
            ("Gemini 4 Neon (XHigh)", "xhigh"),
        )
        for model, expected in cases:
            with self.subTest(model=model):
                self.assertEqual(agy_runtime.extract_reasoning_effort(model), expected)

    def test_rejects_models_without_known_reasoning_effort_tier(self):
        for model in (
            "gemini-pro-orchestrator-g1-pro",
            "gemini-pro-orchestrator-neon",
            "Orchestrator (Argon)",
            "high",
            "(High)",
        ):
            with self.subTest(model=model):
                with self.assertRaises(ValueError):
                    agy_runtime.extract_reasoning_effort(model)

    def test_reads_full_transcript_when_tool_calls_are_truncated(self):
        truncated = planner_response(
            tool_calls=[{"name": "run_command", "args": {"CommandLine": "truncated"}}],
            truncated_fields=["tool_calls"],
        )
        full = planner_response(
            tool_calls=[{"name": "run_command", "args": {"CommandLine": COMMAND}}]
        )
        self.write(self.path, [truncated])
        self.write(self.full_path, [full])
        result = agy_runtime.read_current()
        self.assertEqual(result["model"], "gemini-4-neon-high")

        mismatched = planner_response(
            tool_calls=[{"name": "run_command", "args": {"CommandLine": "echo wrong"}}]
        )
        self.write(self.full_path, [mismatched])
        with self.assertRaisesRegex(ValueError, "command does not match"):
            agy_runtime.read_current()

        # Uses the last matching record for step_index in transcript_full.jsonl.
        self.write(self.full_path, [mismatched, full])
        self.assertEqual(agy_runtime.read_current()["model"], "gemini-4-neon-high")

    def test_truncated_tool_calls_retries_and_fails_closed_without_full_transcript(self):
        truncated = planner_response(
            tool_calls=[{"name": "run_command", "args": {"CommandLine": "truncated"}}],
            truncated_fields=["tool_calls"],
        )
        full = planner_response(
            tool_calls=[{"name": "run_command", "args": {"CommandLine": COMMAND}}]
        )
        self.write(self.path, [truncated])
        with patch.object(agy_runtime.time, "sleep") as sleep:
            with self.assertRaises(agy_runtime.RuntimeInfoNotReady):
                agy_runtime.read_current()
            self.assertEqual(sleep.call_count, 5)

        with patch.object(
            agy_runtime.time,
            "sleep",
            side_effect=lambda _: self.write(self.full_path, [full]),
        ):
            self.assertEqual(agy_runtime.read_current()["model"], "gemini-4-neon-high")

    def test_truncated_sibling_tool_call_does_not_need_full_transcript(self):
        # Sibling write_file caused truncation, while our run_command entry is intact.
        truncated = planner_response(
            step_index=10,
            tool_calls=[
                {"name": "write_file", "args": {"Content": "<truncated>"}},
                {"name": "run_command", "args": {"CommandLine": json.dumps(COMMAND)}},
            ],
            truncated_fields=["tool_calls"],
        )
        self.write(self.path, [truncated])
        with patch.dict(
            os.environ,
            {"ANTIGRAVITY_SOURCE_METADATA": source_metadata(step_index=12)},
        ):
            self.assertEqual(agy_runtime.read_current()["model"], "gemini-4-neon-high")

    def test_rejects_malformed_truncated_fields(self):
        self.write(self.path, [planner_response(truncated_fields=123)])
        with self.assertRaisesRegex(ValueError, "truncated_fields"):
            agy_runtime.read_current()

    def test_retries_running_planner_with_zero_tokens_and_fails_fast_on_error(self):
        running = planner_response(
            status="RUNNING", input_tokens=0, cache_read_tokens=0
        )
        finalized = planner_response(
            status="DONE", input_tokens=4000, cache_read_tokens=8000
        )
        self.write(self.path, [running])
        with patch.object(
            agy_runtime.time,
            "sleep",
            side_effect=lambda _: self.write(self.path, [running, finalized]),
        ):
            self.assertEqual(agy_runtime.read_current()["context_tokens"], 12000)

        self.write(self.path, [planner_response(status="ERROR")])
        with patch.object(agy_runtime.time, "sleep") as sleep:
            with self.assertRaisesRegex(ValueError, "ended with status"):
                agy_runtime.read_current()
            sleep.assert_not_called()

    def test_rejects_stale_metadata_for_failed_or_cancelled_tool_call(self):
        for status in ("ERROR", "CANCELLED", "CANCELED"):
            with self.subTest(status=status):
                self.write(
                    self.path, self.records + [generic_result(2, status=status)]
                )
                with self.assertRaisesRegex(ValueError, "already completed"):
                    agy_runtime.read_current()

    def test_cli_dispatches_agy_and_rejects_call_id(self):
        self.write(self.path, self.records)
        script = Path(__file__).with_name("runtime_info.py")
        ok = subprocess.run(
            [sys.executable, "-B", str(script), "--harness", "agy"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(ok.returncode, 0, ok.stderr)
        payload = json.loads(ok.stdout)
        self.assertEqual(payload["harness"], "agy")
        self.assertEqual(payload["model"], "gemini-4-neon-high")
        self.assertEqual(payload["reasoning_effort"], "high")

        bad = subprocess.run(
            [
                sys.executable,
                "-B",
                str(script),
                "--harness",
                "agy",
                "--call-id",
                "probe-12345678",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(bad.returncode, 2)

    def test_rejects_mismatched_conversation_id_in_source_metadata(self):
        self.write(self.path, self.records)
        with patch.dict(
            os.environ,
            {
                "ANTIGRAVITY_SOURCE_METADATA": source_metadata(
                    conversation_id=OTHER_CONVERSATION_ID
                )
            },
        ):
            with self.assertRaisesRegex(ValueError, "does not match"):
                agy_runtime.read_current()

    def test_rejects_stale_metadata_for_completed_tool_call(self):
        self.write(self.path, self.records + [generic_result(2)])
        with self.assertRaisesRegex(ValueError, "already completed"):
            agy_runtime.read_current()

    def test_rejects_stale_metadata_when_newer_planner_response_exists(self):
        self.write(
            self.path,
            self.records
            + [planner_response(step_index=3, model="gemini-4-neon-low")],
        )
        with self.assertRaisesRegex(ValueError, "newer planner response"):
            agy_runtime.read_current()

    def test_rejects_mismatched_command_or_tool_name(self):
        self.write(
            self.path,
            [
                planner_response(
                    tool_calls=[
                        {"name": "run_command", "args": {"CommandLine": json.dumps("ls")}}
                    ]
                )
            ],
        )
        with self.assertRaisesRegex(ValueError, "command does not match"):
            agy_runtime.read_current()

        self.write(
            self.path,
            [planner_response(tool_calls=[{"name": "read_file", "args": {}}])],
        )
        with self.assertRaisesRegex(ValueError, "does not match"):
            agy_runtime.read_current()

    def test_rejects_missing_model_effort_or_token_usage(self):
        missing_input = planner_response()
        del missing_input["input_tokens"]
        missing_cache = planner_response()
        del missing_cache["cache_read_tokens"]
        for label, record in (
            ("model", planner_response(model="")),
            ("effort", planner_response(model="gemini-pro-orchestrator-neon")),
            ("input_tokens", missing_input),
            ("cache_read_tokens", missing_cache),
            ("bool_tokens", planner_response(input_tokens=True)),
        ):
            with self.subTest(field=label):
                self.write(self.path, [record])
                with self.assertRaises(ValueError):
                    agy_runtime.read_current()

    def test_tolerates_incomplete_final_record(self):
        self.write(self.path, self.records, '{"unfinished":')
        self.assertEqual(agy_runtime.read_current()["model"], "gemini-4-neon-high")

    def test_requires_conversation_id_and_source_metadata(self):
        for var in ("ANTIGRAVITY_CONVERSATION_ID", "ANTIGRAVITY_SOURCE_METADATA"):
            with self.subTest(var=var):
                env = dict(os.environ)
                del env[var]
                with patch.dict(os.environ, env, clear=True):
                    with self.assertRaises(ValueError):
                        agy_runtime.read_current()

    def test_retries_until_issuing_planner_response_is_written(self):
        # Prior turn only covers step 2; current call is at step 5.
        self.write(
            self.path,
            [
                planner_response(
                    step_index=1,
                    model="gemini-4-neon-low",
                    tool_calls=[
                        {"name": "run_command", "args": {"CommandLine": json.dumps("echo old")}}
                    ],
                ),
                generic_result(2),
            ],
        )
        updated = [
            planner_response(
                step_index=1,
                model="gemini-4-neon-low",
                tool_calls=[
                    {"name": "run_command", "args": {"CommandLine": json.dumps("echo old")}}
                ],
            ),
            generic_result(2),
            planner_response(step_index=4, model="gemini-4-neon-xhigh"),
        ]
        with patch.dict(
            os.environ,
            {"ANTIGRAVITY_SOURCE_METADATA": source_metadata(step_index=5)},
        ):
            with patch.object(
                agy_runtime.time,
                "sleep",
                side_effect=lambda _: self.write(self.path, updated),
            ):
                result = agy_runtime.read_current()
        self.assertEqual(result["model"], "gemini-4-neon-xhigh")
        self.assertEqual(result["reasoning_effort"], "xhigh")

    def test_stops_retrying_when_transcript_remains_missing(self):
        with patch.object(agy_runtime.time, "sleep") as sleep:
            with self.assertRaises(agy_runtime.RuntimeInfoNotReady):
                agy_runtime.read_current()
            self.assertLessEqual(
                sum(call.args[0] for call in sleep.call_args_list), 3.0
            )


if __name__ == "__main__":
    unittest.main()
