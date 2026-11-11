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

"""Read a Codex turn's settings without mistaking forked history for its own."""

import json
import os
from pathlib import Path
import time
from uuid import UUID


class RuntimeInfoNotReady(ValueError):
    """The latest turn does not yet have enough persisted identity evidence."""


def read_rollout(path: Path, thread_id: str) -> dict:
    """Validate thread and turn ownership before reporting the latest context."""
    metadata = None
    context = None
    latest_started_turn = None
    latest_tool_call_line = 0
    latest_usage = None
    own_turns = set()
    with path.open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, 1):
            # A concurrent writer may not have finished the final record yet.
            if not line.endswith("\n"):
                break
            record = json.loads(line)
            if not isinstance(record, dict):
                raise ValueError(f"Invalid rollout record at line {line_number}")
            payload = record.get("payload", {})
            if not isinstance(payload, dict):
                raise ValueError(f"Invalid rollout payload at line {line_number}")
            record_type = record.get("type")
            if record_type == "session_meta" and payload.get("id") == thread_id:
                metadata = payload
            elif record_type == "turn_context":
                context = (line_number, record)
            elif record_type == "response_item":
                if str(payload.get("type")).endswith("_call"):
                    latest_tool_call_line = line_number
            elif record_type in ("token_usage_record", "event_msg"):
                turn_id = payload.get("turn_id")
                if isinstance(turn_id, str):
                    if payload.get("thread_id") == thread_id:
                        own_turns.add(turn_id)
                        if record_type == "token_usage_record":
                            latest_usage = (line_number, payload)
                    if (
                        record_type == "event_msg"
                        and payload.get("type") == "task_started"
                    ):
                        latest_started_turn = turn_id

    if metadata is None or context is None:
        raise RuntimeInfoNotReady(
            "No matching session metadata or turn context recorded"
        )
    line_number, record = context
    payload = record.get("payload", {})
    turn_id = payload.get("turn_id")
    # Forks can rewrite timestamps. Only explicit identity evidence establishes
    # ownership, and a newer start must not expose a previous turn's settings.
    if (
        not isinstance(turn_id, str)
        or turn_id not in own_turns
        or (latest_started_turn is not None and latest_started_turn != turn_id)
    ):
        raise RuntimeInfoNotReady(
            "Latest turn is not yet verifiably owned by this thread"
        )
    if any(
        not isinstance(payload.get(key), str) or not payload[key]
        for key in ("model", "effort")
    ):
        raise ValueError("Latest turn does not record both model and effort")
    # Each response's usage record follows its tool calls. An older record means
    # the response that issued the running call has not been accounted yet.
    if (
        latest_usage is None
        or latest_usage[1].get("turn_id") != turn_id
        or latest_usage[0] < latest_tool_call_line
    ):
        raise RuntimeInfoNotReady("Latest response's token usage is not recorded yet")
    context_tokens = (latest_usage[1].get("usage") or {}).get("input_tokens")
    if not isinstance(context_tokens, int) or isinstance(context_tokens, bool):
        raise ValueError("Latest response does not record its input token usage")

    identity = {"thread_id": thread_id, "turn_id": turn_id}
    if metadata.get("agent_path"):
        identity["agent_path"] = metadata["agent_path"]
    return {
        "model": payload["model"],
        "reasoning_effort": payload["effort"],
        "context_tokens": context_tokens,
        "identity": identity,
        "source": {
            "path": str(path.resolve()),
            "line": line_number,
            "record_type": "turn_context",
            "timestamp": record.get("timestamp"),
        },
    }


def read_current() -> dict:
    """Locate this agent's rollout and allow up to three seconds for log writes."""
    thread_id = os.environ.get("CODEX_THREAD_ID")
    if not thread_id:
        raise ValueError("CODEX_THREAD_ID is missing; run inside the agent's shell")
    UUID(thread_id)
    codex_dir = Path(
        os.environ.get("CODEX_HOME") or Path.home() / ".codex"
    ).expanduser()
    paths = [
        path
        for directory in ("sessions", "archived_sessions")
        for path in (codex_dir / directory).rglob(f"rollout-*-{thread_id}.jsonl")
    ]
    if len(paths) != 1:
        raise ValueError(f"Expected one rollout for this thread; found {len(paths)}")
    for attempt in range(6):
        try:
            return read_rollout(paths[0], thread_id)
        except RuntimeInfoNotReady:
            if attempt == 5:
                raise
            time.sleep(0.2 * (attempt + 1))
