---
name: deep-review
description: Review production-critical changes for correctness, regressions, and operational risks. Use when asked for a deep review of a PR or diff with a Markdown report.
---

# Deep Review

Review whether the change solves its intended problem without introducing unacceptable correctness, security, compatibility, reliability, performance, or maintainability risks. Follow the repository's engineering guidance and investigate surrounding code as needed to support the conclusions.

First assess the approach's benefits and costs, reading only enough code and context to evaluate the design. When the costs are substantial in their own right or the benefits do not significantly outweigh the costs, investigate alternatives that meet the same requirements.

Prefer simpler solutions and the smallest necessary production-code diff when evaluating the current approach, alternatives, and recommended fixes. Preserve correctness and requirements; avoid unnecessary abstractions, refactoring, or scope expansion.

If the evidence supports a clearly better alternative, stop before detailed implementation review. Report the comparison and recommendation as a finding, state that implementation details were not reviewed, and conclude `require change`. Otherwise, proceed with detailed review of the current approach; state when alternatives were investigated but no better option was found.

## Scope and Output

- Use the requested PR or diff. If none is specified, use `git diff origin/HEAD...HEAD`; clarify the scope if that baseline cannot be resolved.
- Write a Markdown report in the requested directory, defaulting to `./tmp` under the repository root. Create the directory if needed.
- Unless a filename is specified, use `review-report-YYYYMMDD-<short-description>.md` with the current date. Do not overwrite an existing report.
- Write the report and review response in English unless the user explicitly requests another language.

## Report Requirements

- Begin with `Model: <model>` and `Reasoning effort: <effort>`, using the actual values for the current review session. Read current session metadata when available; do not substitute global defaults or guess. Mark an unavailable value as `unknown`.
- Briefly identify the reviewed scope and the problem the change addresses.
- Present actionable findings in severity order, with file/line references, triggering conditions, and concrete consequences. Distinguish confirmed issues from assumptions or unresolved risks; state explicitly when there are no findings.
- Assign each finding a primary category by its main impact: `correctness` (wrong results or broken invariants), `reliability` (availability or failure recovery), `performance` (latency, throughput, or resource costs), `security` (access control or data exposure), `compatibility` (API, format, or upgrade compatibility), `maintainability` (complexity or ease of change), `observability` (detecting and diagnosing problems), or `testing` (test coverage or reliability). Add a secondary category only when useful; categories are independent of severity and confidence.
- For each finding, give a confidence level (`high`, `medium`, or `low`) with a brief evidence-based explanation, a recommended fix, and the fix's implementation cost and tradeoffs. Estimate the lines of code that would change as a rough range, separating production code from tests; state key assumptions and avoid false precision.
- Summarize the approach's benefits and costs, including any alternatives investigated and their tradeoffs.
- Include material costs, residual risks, and validation gaps where relevant. Distinguish checks actually performed from suggested tests. Avoid empty checklist sections and generic advice.
- End with exactly one verdict, `approved` or `require change`, and a concise rationale. Use `require change` for issues that must be fixed before approval; make any uncertainty that prevents approval explicit.

Choose a concise report structure appropriate to the change. Return a link to the report and its verdict.
