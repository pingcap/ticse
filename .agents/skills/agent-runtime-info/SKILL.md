---
name: agent-runtime-info
description: Read the current agent's model, reasoning effort, and context size from harness runtime records, with evidence identifying the agent and turn. Use when asked which model, effort, or context size a main agent or subagent is using. Currently supports local Codex and Claude Code; additional harnesses can be added through adapters.
---

# Agent Runtime Info

Report the current agent's recorded model, reasoning effort, and context size,
together with their source. This inspects runtime records; it does not change model settings.

## Usage

Resolve the script relative to this skill directory and run it in the shell of
the agent being inspected. For Codex:

```bash
python3 -B /absolute/path/to/agent-runtime-info/scripts/runtime_info.py --harness codex
```

For Claude Code, replace `<call-id>` with a fresh literal token of 8-64
characters from `[A-Za-z0-9_-]`, such as `probe-k3v9q7x2`. Invent a new token for
every run and write it literally; shell expansion such as `$(uuidgen)` is
rejected because the transcript records the unexpanded command.

```bash
python3 -B /absolute/path/to/agent-runtime-info/scripts/runtime_info.py --harness claude-code --call-id <call-id>
```

Use the actual installed skill path, not the example path. The scripts require
Python 3.9+ and its standard library only. If inspecting a subagent, have that
subagent run the command in its own tool environment. Running it in the parent
reports the parent's settings.

On success, report `model`, `reasoning_effort`, `context_tokens`, and the returned
identity and source. On failure, report the error and that the settings could not be verified.
Do not substitute configuration defaults, requested spawn parameters, inherited
parent values, or a model's self-description for runtime evidence. A harness
without an adapter is currently unsupported; do not use the Codex adapter for it.

## Codex evidence

- `CODEX_THREAD_ID` identifies the calling agent. `CODEX_SESSION_ID` can identify
  its parent, so it is not a fallback.
- The adapter searches that exact thread's rollout under `$CODEX_HOME/sessions`
  and `$CODEX_HOME/archived_sessions`, using `~/.codex` when `CODEX_HOME` is unset.
- Forked rollouts can contain parent metadata and contexts with rewritten
  timestamps. The adapter matches session metadata by thread ID and verifies the
  latest turn using an event or usage record containing both its thread and turn
  IDs. It never falls back to an older turn if the newest one is unverifiable.
- `context_tokens` is `input_tokens`, which includes cached tokens, from the
  latest `token_usage_record` of that thread and turn. Codex writes it after each
  response's tool calls, so a record older than the latest tool call is treated
  as not yet written.
- The adapter tolerates an incomplete final JSONL record and retries briefly for
  delayed identity records. If it still fails, a later independent tool call may
  succeed after logging catches up; do not retry indefinitely.

These are client-recorded turn settings, not independent proof of the backend
model serving a request. Local rollout fields are internal and may change with
Codex versions. Missing evidence is an error, not permission to infer a value.

## Claude Code evidence

- Subagent shells inherit the parent's `CLAUDE_CODE_SESSION_ID` and expose no
  agent ID, so the environment only locates the session. `CLAUDE_EFFORT` is a
  session setting absent from subagent shells; it is not evidence.
- The adapter searches `$CLAUDE_CONFIG_DIR/projects/*/<session>.jsonl` and its
  `subagents/agent-*.jsonl`, using `~/.claude` when `CLAUDE_CONFIG_DIR` is unset.
  It requires exactly one unanswered `tool_use` whose shell command contains the
  call ID as a whole token, so the transcript file identifies the calling agent.
- `model` comes from that assistant record's API response and
  `reasoning_effort` from its `effort` field. Models without effort support,
  such as Haiku, record `null`, which is reported as an error. The adapter also
  rejects records whose `perTurnEffort` disagrees with `effort`.
- `context_tokens` sums the record's `input_tokens`,
  `cache_creation_input_tokens`, and `cache_read_input_tokens`. Output tokens are
  excluded because records written mid-stream can carry partial counts.
- The adapter tolerates an incomplete final JSONL record and retries briefly
  while the issuing call is being persisted.
- Transcript fields are internal and may change with Claude Code versions.

## Adding a harness

Keep harness-specific discovery, identity validation, and parsing in a separate
`scripts/<harness>_runtime.py` module. Implement `read_current()` and register it in
`READERS` in [scripts/runtime_info.py](scripts/runtime_info.py). Require explicit
harness selection; installed files or inherited environment variables alone do
not prove which harness is executing the agent.

Each reader returns a JSON-serializable object with:

- `model` and `reasoning_effort`: nonempty strings recorded for the current turn;
  preserve the harness's values without inventing equivalent effort levels.
- `context_tokens`: a nonnegative integer counting the input tokens, cached ones
  included, of the model request that issued the running tool call.
- `identity`: the harness-specific identifiers proving which agent and turn the
  result belongs to.
- `source`: the location or runtime API evidence supporting the result.

The entry point adds `harness`. Raise `ValueError` for unavailable or unverifiable
settings, including when a harness does not expose reasoning effort, and
`OSError` for inaccessible evidence. The CLI writes adapter errors to stderr as
JSON and exits nonzero. Do not read credentials or unrelated conversation contents into
the output. Add behavioral tests for identity isolation, stale evidence, and
missing settings when implementing another adapter.

Validate the included adapters with:

```bash
python3 -B -m unittest discover -s /absolute/path/to/agent-runtime-info/scripts -p 'test_*.py'
```
