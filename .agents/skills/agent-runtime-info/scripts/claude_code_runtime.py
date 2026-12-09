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

"""Read the settings of the Claude Code request that issued this tool call.

Subagent shells inherit the parent's CLAUDE_CODE_SESSION_ID and expose no agent
ID, so the environment cannot tell agents apart. Instead, the caller embeds a
fresh literal call ID in its command, and the transcript recording that pending
tool call identifies both the agent and the API response that issued it.
"""

import json
import os
from pathlib import Path
import re
import time
from uuid import UUID

CALL_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{8,64}")
# Input-side usage is final on every content-block record of a response, while
# `output_tokens` can still be partial on records written mid-stream.
CONTEXT_USAGE_FIELDS = (
    "input_tokens",
    "cache_creation_input_tokens",
    "cache_read_input_tokens",
)


class RuntimeInfoNotReady(ValueError):
    """The issuing tool call has not been persisted to a transcript yet."""


def find_calls(path: Path, call_id: str) -> tuple:
    """Return records issuing tool calls that mention `call_id`, and answered IDs."""
    call_id_token = re.compile(rf"(?<![A-Za-z0-9_-]){call_id}(?![A-Za-z0-9_-])")
    calls = []
    answered = set()
    with path.open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, 1):
            # A concurrent writer may not have finished the final record yet.
            if not line.endswith("\n"):
                break
            # Skip parsing records that can neither issue nor answer the call.
            if call_id not in line and '"tool_result"' not in line:
                continue
            record = json.loads(line)
            message = record.get("message") if isinstance(record, dict) else None
            content = message.get("content") if isinstance(message, dict) else None
            if not isinstance(content, list):
                continue
            for block in content:
                if not isinstance(block, dict):
                    continue
                if block.get("type") == "tool_result":
                    answered.add(block.get("tool_use_id"))
                elif (
                    block.get("type") == "tool_use"
                    and record.get("type") == "assistant"
                ):
                    command = (block.get("input") or {}).get("command")
                    if isinstance(command, str) and call_id_token.search(command):
                        calls.append((line_number, record, block["id"]))
    return calls, answered


def read_session(paths: list, call_id: str) -> dict:
    """Report the one pending call carrying `call_id` across a session's transcripts."""
    pending = []
    for path in paths:
        calls, answered = find_calls(path, call_id)
        pending.extend((path, *call) for call in calls if call[2] not in answered)
    if not pending:
        raise RuntimeInfoNotReady("No pending tool call carries this call ID")
    if len(pending) > 1:
        raise ValueError(
            f"Call ID is ambiguous; {len(pending)} pending tool calls carry it"
        )
    path, line_number, record, tool_use_id = pending[0]
    model = (record.get("message") or {}).get("model")
    effort = record.get("effort")
    if not isinstance(model, str) or not model:
        raise ValueError("Issuing request does not record a model")
    if not isinstance(effort, str) or not effort:
        raise ValueError("Issuing request does not record a reasoning effort")
    # The two fields have always matched; refuse to guess if they diverge.
    if record.get("perTurnEffort") != effort:
        raise ValueError("Issuing request records conflicting effort values")
    usage = (record.get("message") or {}).get("usage") or {}
    if any(
        not isinstance(usage.get(field), int) or isinstance(usage[field], bool)
        for field in CONTEXT_USAGE_FIELDS
    ):
        raise ValueError("Issuing request does not record its input token usage")

    identity = {"session_id": record.get("sessionId"), "tool_use_id": tool_use_id}
    if record.get("agentId"):
        identity["agent_id"] = record["agentId"]
    return {
        "model": model,
        "reasoning_effort": effort,
        "context_tokens": sum(usage[field] for field in CONTEXT_USAGE_FIELDS),
        "identity": identity,
        "source": {
            "path": str(path.resolve()),
            "line": line_number,
            "record_type": "assistant",
            "request_id": record.get("requestId"),
            "timestamp": record.get("timestamp"),
        },
    }


def read_current(call_id: str) -> dict:
    """Search this session's transcripts, allowing up to three seconds for writes."""
    if not CALL_ID_PATTERN.fullmatch(call_id):
        raise ValueError("Call ID must be 8-64 characters of [A-Za-z0-9_-]")
    session_id = os.environ.get("CLAUDE_CODE_SESSION_ID")
    if not session_id:
        raise ValueError(
            "CLAUDE_CODE_SESSION_ID is missing; run inside the agent's shell"
        )
    UUID(session_id)
    config_dir = Path(
        os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude"
    ).expanduser()
    main_paths = list((config_dir / "projects").glob(f"*/{session_id}.jsonl"))
    if len(main_paths) != 1:
        raise ValueError(
            f"Expected one transcript for this session; found {len(main_paths)}"
        )
    session_dir = main_paths[0].with_suffix("")
    for attempt in range(6):
        paths = main_paths + sorted(session_dir.glob("subagents/**/agent-*.jsonl"))
        try:
            return read_session(paths, call_id)
        except RuntimeInfoNotReady:
            if attempt == 5:
                raise
            time.sleep(0.2 * (attempt + 1))
