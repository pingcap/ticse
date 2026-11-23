---
name: agent-runtime-info
description: Read the current agent's model, reasoning effort, and context tokens from local runtime records (Codex, Claude Code, and agy). Use when asked which model, effort, or context size a main agent or subagent is using.
---

# Agent Runtime Info

Inspect local harness runtime records to report the current agent's `model`, `reasoning_effort`, `context_tokens`, `identity`, and `source`. This is read-only and does not change settings.

## Usage

Run the script from this skill directory in the shell of the agent being inspected (Python 3.9+ stdlib only; a subagent must run it in its own shell):

```bash
# Codex
python3 -B /absolute/path/to/agent-runtime-info/scripts/runtime_info.py --harness codex

# Claude Code (<call-id>: fresh literal 8-64 chars from [A-Za-z0-9_-], no shell expansion like $(uuidgen))
python3 -B /absolute/path/to/agent-runtime-info/scripts/runtime_info.py --harness claude-code --call-id <call-id>

# Antigravity CLI (agy)
python3 -B /absolute/path/to/agent-runtime-info/scripts/runtime_info.py --harness agy
```

Rules:
- Use the actual installed skill path, not the placeholder path.
- On success, report `model`, `reasoning_effort`, `context_tokens`, `identity`, and `source`.
- On failure, report the error and state that settings could not be verified. Never substitute defaults, spawn parameters, inherited parent values, or self-description, and never use another harness's adapter.

## Harness Notes

- **Codex (`codex`)**: Uses `CODEX_THREAD_ID` to locate the thread rollout, verifies turn ownership against forked history, and reads `input_tokens` (includes cached tokens).
- **Claude Code (`claude-code`)**: Locates the unique unanswered `tool_use` carrying the literal `--call-id` across session and subagent transcripts, validates `effort` == `perTurnEffort`, and sums `input_tokens` + `cache_creation_input_tokens` + `cache_read_input_tokens`.
- **Antigravity CLI (`agy`)**: Uses `ANTIGRAVITY_CONVERSATION_ID` and `ANTIGRAVITY_SOURCE_METADATA` to match the issuing `PLANNER_RESPONSE`, parses `reasoning_effort` from the model's effort tier (`-<effort>` or `(<Effort>)`), and sums `input_tokens` + `cache_read_tokens`.

## Adding a Harness

Add `scripts/<harness>_runtime.py` implementing `read_current()` and register it in `READERS` in [scripts/runtime_info.py](scripts/runtime_info.py) with explicit `--harness` selection. Return `model`, `reasoning_effort`, `context_tokens` (total input tokens including cache), `identity`, and `source`; raise `ValueError` for missing/unverifiable settings and `OSError` for inaccessible files without exposing credentials or unrelated conversation content.

Validate adapters with:

```bash
python3 -B -m unittest discover -s /absolute/path/to/agent-runtime-info/scripts -p 'test_*.py'
```
