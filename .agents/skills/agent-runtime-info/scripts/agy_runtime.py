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

"""Read the settings of the Antigravity CLI (agy) request issuing this tool call.

Each agent and subagent runs in its own conversation with a distinct
ANTIGRAVITY_CONVERSATION_ID and transcript under
$ANTIGRAVITY_APP_DATA_DIR/brain/<conversation_id>/.system_generated/logs/.
ANTIGRAVITY_SOURCE_METADATA identifies the running tool step and command so the
adapter can verify the exact issuing PLANNER_RESPONSE without accepting stale
or inherited history.
"""

import json
import os
from pathlib import Path
import re
import time
from uuid import UUID

CONTEXT_USAGE_FIELDS = ("input_tokens", "cache_read_tokens")
KNOWN_EFFORTS = frozenset({"minimal", "low", "medium", "high", "xhigh", "max"})
FAILED_STEP_STATUSES = frozenset({"ERROR", "CANCELLED", "CANCELED"})
TERMINAL_TOOL_STATUSES = frozenset({"DONE"}) | FAILED_STEP_STATUSES
SUFFIX_EFFORT_PATTERN = re.compile(r"^.+-([A-Za-z]+)$")
PAREN_EFFORT_PATTERN = re.compile(r"^.+?\(([A-Za-z]+)\)$")


class RuntimeInfoNotReady(ValueError):
    """The issuing planner response has not been persisted to the transcript yet."""


def _is_nonnegative_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def extract_reasoning_effort(model: str) -> str:
    """Extract the reasoning effort tier embedded in an agy model name."""
    stripped = model.strip()
    for pattern in (SUFFIX_EFFORT_PATTERN, PAREN_EFFORT_PATTERN):
        match = pattern.match(stripped)
        if match:
            tier = match.group(1).lower()
            if tier in KNOWN_EFFORTS:
                return tier
    raise ValueError(
        f"Issuing request model {model!r} does not include a reasoning effort tier"
    )


def _command_matches(recorded: object, expected: str) -> bool:
    """Compare a transcript CommandLine arg against the metadata CommandLine.

    Compact transcript.jsonl encodes string args as JSON strings, while
    transcript_full.jsonl stores them unquoted.
    """
    if not isinstance(recorded, str):
        return False
    if recorded == expected:
        return True
    try:
        return json.loads(recorded) == expected
    except json.JSONDecodeError:
        return False


def _load_full_tool_calls(transcript_path: Path, step_index: int):
    """Read the latest untruncated tool_calls for `step_index` from transcript_full.jsonl."""
    full_path = transcript_path.with_name("transcript_full.jsonl")
    if not full_path.is_file():
        return None
    matched_tool_calls = None
    with full_path.open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, 1):
            if not line.endswith("\n"):
                break
            if '"PLANNER_RESPONSE"' not in line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(
                    f"Invalid full transcript JSON at line {line_number}: {error}"
                ) from None
            if (
                isinstance(record, dict)
                and record.get("type") == "PLANNER_RESPONSE"
                and _is_nonnegative_int(record.get("step_index"))
                and record["step_index"] == step_index
            ):
                matched_tool_calls = record.get("tool_calls")
    return matched_tool_calls


def _match_tool_call(
    tool_calls: object,
    offset: int,
    tool_step_index: int,
    tool_name: str,
    expected_command,
):
    """Validate `tool_calls[offset]` against the expected tool name and command.

    Returns None when valid, or a `(not_ready, message)` tuple describing the mismatch.
    """
    if not isinstance(tool_calls, list) or offset < 0 or offset >= len(tool_calls):
        return (
            True,
            "Issuing PLANNER_RESPONSE for this stepIndex has not been recorded yet",
        )
    tool_call = tool_calls[offset]
    if not isinstance(tool_call, dict) or tool_call.get("name") != tool_name:
        return (
            False,
            f"Transcript tool call at step {tool_step_index} does not match {tool_name!r}",
        )
    if expected_command is not None and tool_name == "run_command":
        args = tool_call.get("args") if isinstance(tool_call.get("args"), dict) else {}
        if not _command_matches(args.get("CommandLine"), expected_command):
            return (False, "Issuing tool call command does not match recorded transcript")
    return None


def parse_source_metadata(raw_metadata: str, conversation_id: str) -> dict:
    """Parse and validate ANTIGRAVITY_SOURCE_METADATA against conversation_id."""
    try:
        parsed = json.loads(raw_metadata)
    except json.JSONDecodeError as error:
        raise ValueError(f"Invalid ANTIGRAVITY_SOURCE_METADATA JSON: {error}") from None
    tool = parsed.get("tool") if isinstance(parsed, dict) else None
    if not isinstance(tool, dict):
        raise ValueError("ANTIGRAVITY_SOURCE_METADATA is missing tool metadata")
    meta_conversation_id = tool.get("conversationId")
    if meta_conversation_id != conversation_id:
        raise ValueError(
            "ANTIGRAVITY_SOURCE_METADATA conversationId does not match "
            "ANTIGRAVITY_CONVERSATION_ID"
        )
    step_index = tool.get("stepIndex")
    if not _is_nonnegative_int(step_index) or step_index == 0:
        raise ValueError("ANTIGRAVITY_SOURCE_METADATA does not record a valid stepIndex")
    tool_call = tool.get("toolCall")
    if not isinstance(tool_call, dict):
        raise ValueError("ANTIGRAVITY_SOURCE_METADATA is missing toolCall metadata")
    tool_call_id = tool_call.get("id")
    tool_name = tool_call.get("name")
    if not isinstance(tool_call_id, str) or not tool_call_id:
        raise ValueError("ANTIGRAVITY_SOURCE_METADATA is missing toolCall.id")
    if not isinstance(tool_name, str) or not tool_name:
        raise ValueError("ANTIGRAVITY_SOURCE_METADATA is missing toolCall.name")

    expected_command = None
    arguments_json = tool_call.get("argumentsJson")
    if arguments_json is not None:
        if not isinstance(arguments_json, str):
            raise ValueError("ANTIGRAVITY_SOURCE_METADATA argumentsJson is invalid")
        try:
            arguments = json.loads(arguments_json)
        except json.JSONDecodeError as error:
            raise ValueError(
                f"Invalid ANTIGRAVITY_SOURCE_METADATA argumentsJson: {error}"
            ) from None
        if isinstance(arguments, dict) and isinstance(
            arguments.get("CommandLine"), str
        ):
            expected_command = arguments["CommandLine"]

    return {
        "step_index": step_index,
        "tool_call_id": tool_call_id,
        "tool_name": tool_name,
        "expected_command": expected_command,
    }


def read_transcript(
    path: Path,
    conversation_id: str,
    tool_meta: dict,
    trajectory_id: str = "",
) -> dict:
    """Validate tool-call ownership and report the issuing PLANNER_RESPONSE."""
    tool_step_index = tool_meta["step_index"]
    tool_name = tool_meta["tool_name"]
    expected_command = tool_meta["expected_command"]

    issuing_planner = None
    try:
        stream = path.open(encoding="utf-8")
    except FileNotFoundError:
        raise RuntimeInfoNotReady("Transcript file has not been created yet") from None

    with stream:
        for line_number, line in enumerate(stream, 1):
            # A concurrent writer may not have finished the final record yet.
            if not line.endswith("\n"):
                break
            try:
                record = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(
                    f"Invalid transcript JSON at line {line_number}: {error}"
                ) from None
            if not isinstance(record, dict):
                raise ValueError(f"Invalid transcript record at line {line_number}")
            step_index = record.get("step_index")
            record_type = record.get("type")
            if (
                _is_nonnegative_int(step_index)
                and step_index == tool_step_index
                and record.get("status") in TERMINAL_TOOL_STATUSES
            ):
                raise ValueError(
                    "Issuing tool call is already completed; metadata is stale"
                )
            if record_type == "PLANNER_RESPONSE":
                if not _is_nonnegative_int(step_index):
                    raise ValueError(
                        f"Invalid PLANNER_RESPONSE step_index at line {line_number}"
                    )
                if step_index >= tool_step_index:
                    raise ValueError(
                        "A newer planner response exists after this tool call; "
                        "metadata is stale"
                    )
                issuing_planner = (line_number, record)

    if issuing_planner is None:
        raise RuntimeInfoNotReady(
            "Issuing PLANNER_RESPONSE has not been recorded yet"
        )

    line_number, record = issuing_planner
    planner_step_index = record["step_index"]
    truncated_fields = record.get("truncated_fields")
    if truncated_fields is not None and not isinstance(truncated_fields, list):
        raise ValueError("Invalid truncated_fields in issuing PLANNER_RESPONSE")
    tool_calls_truncated = bool(truncated_fields and "tool_calls" in truncated_fields)

    offset = tool_step_index - planner_step_index - 1
    mismatch = _match_tool_call(
        record.get("tool_calls"),
        offset,
        tool_step_index,
        tool_name,
        expected_command,
    )
    if mismatch is not None:
        if tool_calls_truncated:
            full_tool_calls = _load_full_tool_calls(path, planner_step_index)
            if full_tool_calls is None:
                raise RuntimeInfoNotReady(
                    "Untruncated tool_calls for issuing PLANNER_RESPONSE is not recorded yet"
                )
            mismatch = _match_tool_call(
                full_tool_calls,
                offset,
                tool_step_index,
                tool_name,
                expected_command,
            )
        if mismatch is not None:
            not_ready, message = mismatch
            if not_ready:
                raise RuntimeInfoNotReady(message)
            raise ValueError(message)

    status = record.get("status")
    if status in FAILED_STEP_STATUSES:
        raise ValueError(f"Issuing PLANNER_RESPONSE ended with status {status!r}")
    if status != "DONE":
        raise RuntimeInfoNotReady("Issuing PLANNER_RESPONSE is not finalized yet")

    model = record.get("model")
    if not isinstance(model, str) or not model.strip():
        raise ValueError("Issuing request does not record a model")

    effort = extract_reasoning_effort(model)

    if any(not _is_nonnegative_int(record.get(field)) for field in CONTEXT_USAGE_FIELDS):
        raise ValueError("Issuing request does not record its input token usage")

    identity = {
        "conversation_id": conversation_id,
        "step_index": tool_step_index,
        "tool_call_id": tool_meta["tool_call_id"],
    }
    if trajectory_id:
        identity["trajectory_id"] = trajectory_id

    return {
        "model": model,
        "reasoning_effort": effort,
        "context_tokens": sum(record[field] for field in CONTEXT_USAGE_FIELDS),
        "identity": identity,
        "source": {
            "path": str(path.resolve()),
            "line": line_number,
            "record_type": "PLANNER_RESPONSE",
            "step_index": planner_step_index,
            "timestamp": record.get("created_at"),
        },
    }


def read_current() -> dict:
    """Locate this agent's transcript and allow up to three seconds for log writes."""
    conversation_id = os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
    if not conversation_id:
        raise ValueError(
            "ANTIGRAVITY_CONVERSATION_ID is missing; run inside the agent's shell"
        )
    UUID(conversation_id)
    raw_metadata = os.environ.get("ANTIGRAVITY_SOURCE_METADATA")
    if not raw_metadata:
        raise ValueError(
            "ANTIGRAVITY_SOURCE_METADATA is missing; run inside the agent's shell"
        )
    tool_meta = parse_source_metadata(raw_metadata, conversation_id)
    trajectory_id = os.environ.get("ANTIGRAVITY_TRAJECTORY_ID") or ""

    app_data_dir = Path(
        os.environ.get("ANTIGRAVITY_APP_DATA_DIR")
        or Path.home() / ".gemini" / "antigravity-cli"
    ).expanduser()
    transcript_path = (
        app_data_dir
        / "brain"
        / conversation_id
        / ".system_generated"
        / "logs"
        / "transcript.jsonl"
    )
    for attempt in range(6):
        try:
            return read_transcript(
                transcript_path, conversation_id, tool_meta, trajectory_id
            )
        except RuntimeInfoNotReady:
            if attempt == 5:
                raise
            time.sleep(0.2 * (attempt + 1))
