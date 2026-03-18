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

## Validation Checklist

- Every metrics-assignment branch in target paths is executed at least once.
- Assertions verify real metric deltas from source-path execution.
- Coverage report shows 100% line coverage for target metrics paths.
- No forbidden fake-test pattern exists in added tests.
