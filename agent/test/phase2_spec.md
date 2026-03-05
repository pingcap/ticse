# Phase 2 Output Spec
## Goal
For each PR from Phase1, extract the bug pattern and search the codebase for similar unfixed bugs.
This merges the old Phase2 (verdict) + Phase3 (scan) into a single codex call.
## JSONL Schema
Each line is a JSON object with fields:
- pr_number: integer PR number (source of the known bug pattern)
- title: PR title string
- groups: list of group ids (e.g. ["R1", "K1"]) — all groups where diff files match
- evidence: bug description (1-4 sentences, what the bug is, root cause, failure mode)
- trigger_condition: concrete preconditions to trigger the bug
- repro_plan: minimal steps to reproduce
- expected_failure: expected failure signal
- practicality: exists | unlikely | unclear
- suspects: list of up to 3 items: {path (absolute), function, reason}
  - reason MUST be 2-3 sentences explaining WHY this location might have the same bug
  - suspects EXCLUDE files already fixed by the PR
- test_strategy: how to reproduce the most likely suspect
- confidence: float 0.0-1.0
Notes:
- Bug description is extracted from the PR context in one pass (not re-filtered).
- A PR can match multiple component groups based on which files the diff touches.
- Suspects are NEW locations, not the PR's own diff files.
- Each suspect must have a specific, detailed reason.
Example:
```json
{"pr_number": 3973, "title": "...", "groups": ["R1"], "evidence": "...", "trigger_condition": "...", "repro_plan": "...", "expected_failure": "...", "practicality": "exists", "suspects": [{"path": "/abs/path/file.rs", "function": "foo", "reason": "This function does X similar to the known bug. The Y field is not reset after Z, so stale values could cause W."}], "test_strategy": "...", "confidence": 0.72}
```
## Report Format (phase2_report.md)
Top-level stats:
- Total bugs analyzed
- Bugs with similar suspects found
- Bugs with no similar suspects
Summary list (one line per bug):
- "#<pr_number> [<groups>] N suspects confidence=X.XX"
Per-bug sections:
- Header: "Bug from PR #<pr_number>: <title>"
- Bug description: extracted evidence text
- Groups
- Suspects with numbered headers, each showing location and full reason
- Test strategy for most likely suspect
