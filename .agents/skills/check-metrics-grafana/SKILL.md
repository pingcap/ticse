---
name: check-metrics-grafana
description: Automate PR-driven TiKV Grafana verification for `metrics/grafana/tikv_details.json`: extract changed PromQL expressions from PR diff, parse metrics via PromQL AST, check changed `tikv_*` test coverage, boot local Docker Grafana+Prometheus, inject selector-aware synthetic metrics, and capture expanded-row layout screenshots under /tmp for review. Use when asked to validate monitoring/dashboard changes by PR.
---

# Check Metrics Grafana

Use this skill when a PR changes TiKV metrics code and/or `metrics/grafana/tikv_details.json`, and you want reproducible local screenshot-based review.

## Agent Execution Contract

- User interface is the skill itself, not a shell command.
- When the user invokes `[$check-metrics-grafana]` and provides a PR URL/number, the agent MUST run the workflow directly.
- The script under `scripts/` is implementation detail for the agent.

## Input

- Required: PR URL or PR number
- Optional: dashboard JSON path (default `metrics/grafana/tikv_details.json`)

## What It Automates

1. Extract changed metric tokens from PR diff (`gh pr diff`).
2. Check whether changed `tikv_*` metrics appear in test contexts (test files or `#[cfg(test)]`/`#[test]` blocks).
3. Start local Docker Prometheus + Grafana.
4. Match changed metrics/titles to dashboard panels and derive an effective metric set.
   - Matching is strict: exact title/row-title match or exact metric hit in panel expressions.
   - The workflow refuses to fall back to unrelated panels when PR-related panels cannot be matched.
5. Inject synthetic OpenMetrics data with selector-aware label/type coverage.
6. Validate synthetic series and panel queries.
7. Capture screenshots with Playwright:
   - full dashboard page
   - expanded changed rows (multiple panels per screenshot for layout review)
8. Write review artifacts to `/tmp/grafana-pr-<pr>-<timestamp>/`.
9. Automatically write back PR `### Check List` tests block by running:
   `python3 /Users/hwy/dev/cloud-storage-engine/scripts/update_pr_checklist_tests.py --mode manual --repo tidbcloud/cloud-storage-engine --pr <pr-number> --manual-skill-command '> /check-metrics-grafana <pr-number>' [--screenshot-url <uploaded-image-url>]`

## Trigger Examples

- `[$check-metrics-grafana] https://github.com/tidbcloud/cloud-storage-engine/pull/<pr-number>`
- `[$check-metrics-grafana] <pr-number>`

Agent internal entrypoint:
- `scripts/run-pr-check.sh <pr-url-or-number> [metrics/grafana/tikv_details.json]`

## Output Artifacts

- `summary.md`: final review index
- `preflight.md`: strict preflight checks and environment details (human-readable)
- `preflight.json`: strict preflight checks in machine-readable JSON
- `metrics-diff.txt`: metric tokens extracted from PR diff
- `metrics-diff.json`: PromQL AST extraction details (metric sources + parse errors)
- `metrics.txt`: effective metrics selected from matched panels
- `coverage.json`: metric-to-test coverage report
- `panels.json`: matched dashboard panels
- `validation.json`: synthetic series/query/panel validation result
- `screenshots/changed-layout-long.png`

## Reusable Generator

- `scripts/gen-prom-fixture.py` is a generic synthetic OpenMetrics generator.
- It is parameterized by metric list, time range, step, and label defaults.
- `run-pr-check.sh` calls this generator instead of embedding metric generation logic.

## Key Environment Knobs

- `STRICT_COVERAGE=1|0` (default `1`): fail if any changed metric has no test-context hit.
- `STRICT_PREFLIGHT=1|0` (default `1`): fail fast on any preflight check failure.
- `OUT_DIR=/tmp/...`: override artifact output directory.
- `GRAFANA_IMAGE` / `PROM_IMAGE`: override docker images.

## Exit Code Taxonomy

- `0`: success
- `20`: preflight failure
- `31`: coverage failure
- `32`: synthetic validation failure
- `33`: screenshot stage failure

## Prerequisites

- `gh` authenticated for `tidbcloud/cloud-storage-engine`
- Docker available
- Node.js with `playwright` available
- Python 3

## Notes

- This workflow is optimized for local manual panel review by screenshots.
- It does not require cluster login or real TiKV deployment.
- This skill intentionally does not run compile/build steps.
- This skill is independent and must update only `Manual test` subsection of checklist tests block.
- After execution, update PR body automatically (not only print artifacts) with `scripts/update_pr_checklist_tests.py --mode manual`.
