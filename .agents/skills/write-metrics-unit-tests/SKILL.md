---
name: write-metrics-unit-tests
description: Add real unit tests for metrics-related source code in a PR by executing actual source branches (no fake metric-only tests). Enforce source-path coverage and verify metrics are assigned via production code paths.
---

# Write Metrics Unit Tests

Use this skill when a PR changes metrics definitions, label dimensions, or metric update logic in source code.

## Hard Rules

- Never write fake tests that create metric variables and directly set/read values.
- Tests must execute real production code paths that assign/observe/inc metrics.
- For each target source path (function/branch that updates metrics), add tests that hit every branch in that path.
- Target source paths must reach 100% line coverage for metrics-related lines in scope.
- In this repository, run unit tests via `./scripts/test`; do not run `cargo test` directly.

## Scope Selection

1. Collect changed files from PR diff.
2. Identify metrics-related source paths, for example:
- `observe(...)`, `inc(...)`, `inc_by(...)`, `with_label_values(...)`
- branch-dependent metric updates (`if/else`, early return paths)
3. Define explicit target paths as `file + function + branch set`.

## Test Design Requirements

- Drive production entry points (public/internal functions used by request handling).
- Cover positive and negative branches for metric updates.
- Validate labels and counter/histogram effects by reading global metric collectors after execution.
- Use before/after delta assertions (`after == before + n`) for determinism.
- Keep tests deterministic; avoid sleeping for timing unless unavoidable.

## Forbidden Patterns

- Directly constructing a metric and mutating it in tests without executing source logic.
- Asserting only that metric registration exists.
- Mocking away the branch that performs metric assignment.

## Workflow

1. Read PR diff and mark metrics source paths.
2. Map each path to existing tests and find gaps.
3. Add/extend unit tests in nearest existing test module.
4. Run targeted tests and collect line coverage for target paths.
5. Report coverage and branch matrix.
6. Automatically write back the PR `### Check List` tests block by running:
   `python3 .agents/skills/write-metrics-unit-tests/scripts/update_pr_checklist_unit_tests.py --repo tidbcloud/cloud-storage-engine --pr <pr-number> --unit-skill-command '> /write-metrics-unit-tests <pr-number>' --unit-test '<fully-qualified-test-name>' [--unit-test ...]`

## Validation Checklist

- Every metrics-assignment branch in target paths is executed at least once.
- Assertions verify real metric deltas from source-path execution.
- Coverage report shows 100% line coverage for target metrics paths.
- No forbidden fake-test pattern exists in added tests.

## PR Checklist Output Contract

When this skill is used for a TiKV/CSE PR, the output must provide checklist-ready content for the PR template with nested details under both `Unit test` and `Manual test`.

Required format:

```md
- [x] Tests (At least one of them must be included.)
  - [x] Unit test
    - Unit test command (write-metrics-unit-tests skill):
      `> /write-metrics-unit-tests <pr-number>`
    - Unit test command:
      `./scripts/test -p tikv --lib coprocessor::remote_dispatcher::tests:: -- --nocapture`
    - Unit test checklist:
      - [x] `<fully-qualified-test-name-1>`
      - [x] `<fully-qualified-test-name-2>`
  - [x] Manual test (add detailed scripts or steps below)
    - Manual test command (check-metrics-grafana skill):
      `> /check-metrics-grafana <pr-number>`
    - Uploaded screenshots:
      - ![<screenshot-alt-1>](<uploaded-image-url-1>)
      - ![<screenshot-alt-2>](<uploaded-image-url-2>)
```

Rules:

- `Unit test` section must include the write-test workflow command in slash-command style (`> /write-metrics-unit-tests <pr-number>`), the real unit test command, and a checklist of tests.
- `Unit test command` must use `./scripts/test ...` in this repository.
- `Unit test checklist` must list each newly added or updated relevant test, one test per line, each line checked (`[x]`).
- `Manual test` section must include both the check-metrics-grafana slash command and embedded screenshots.
- Screenshots must be uploaded images (Markdown image syntax), not local file paths.
- In PR comments/checklist, use a concrete PR number directly in command lines (for example: `> /write-metrics-unit-tests <pr-number>`); do not use URL placeholders.
- Use real command values and real uploaded image URLs from the current run; do not use placeholders in final PR content.
- This skill is independent and must update only `Unit test` subsection. Use `.agents/skills/write-metrics-unit-tests/scripts/update_pr_checklist_unit_tests.py`.
