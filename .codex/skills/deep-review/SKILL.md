---
name: deep-review
description: High-risk, production-critical code review focused on deep understanding and negative-impact analysis. Use when asked to perform a deep review of a PR or diff and to produce a detailed markdown review file in a specified target folder.
---

# Deep Review

## Overview

Provide a thorough, production-critical review that explains the problem, the exact solution mechanics, and the full cost/risk profile. Always write the review to a markdown file under the target folder.

## Workflow

1. Confirm inputs
   - Identify the repository root and the target folder where the review file must be written.
   - If the target folder is not provided, default to `./target` (literal folder name).
   - If the filename is not provided, use `review-report.md`, avoid overwriting existing one.

2. Collect the change set
   - If diff is provided use it, otherwise default to run `git diff origin/HEAD...HEAD` from the repository root.
   - If the command fails or `origin/HEAD` is missing, ask for guidance before proceeding.

3. Understand the problem and intent
   - Read available PR description, commit messages, or surrounding context.
   - If intent is unclear, infer from code and state any assumptions explicitly.
   - State the user-visible or system-level problem the change is trying to solve.

4. Comprehensively explain how the change solves the problem
   - Walk through each non-obvious logic change in the diff.
   - Explain control flow, data flow, and state changes in plain language.
   - Do not skip any change with non-trivial behavior; reference file paths and relevant symbols.

5. Identify costs and negative impacts
   - Evaluate and document impacts for:
     - correctness
     - robustness and failure modes
     - compatibility breaking changes or behavioral shifts
     - non-trivial extra CPU usage
     - non-trivial extra memory usage
     - non-trivial log volume or logging costs
     - cognitive load or maintainability burdens
   - Call out regressions, risks, and edge cases explicitly.

6. Write the review output
   - Write a markdown file under the target folder.
   - Use the template below to ensure completeness.

## Review Output Template

```markdown
# Deep Review

## Problem Summary
- [Explain the concrete problem the change targets]

## Solution Walkthrough
- [Explain how the change solves the problem; cover all non-obvious logic]

## Findings (ordered by severity)
- [Issue or risk with file/line references]

## Costs and Negative Impacts
- Correctness:
- Compatibility:
- Robustness:
- Cognitive Load:
- CPU:
- Memory:
- Log Volume:

## Questions and Assumptions
- [List unknowns or assumptions made]

## Suggested Tests / Validation
- [Targeted tests or checks to validate behavior]
```
