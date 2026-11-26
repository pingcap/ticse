---
name: deep-review
description: Review production-critical changes for correctness, regressions, and operational risks. Use when asked for a deep review of a PR or diff with a Markdown report.
---

# Deep Review

Review whether the change solves its intended problem without introducing unacceptable correctness, security, compatibility, reliability, performance, or maintainability risks. Follow the repository's engineering guidance and investigate surrounding code as needed to support the conclusions.

Default to static review. Routine tests can run in GitHub Actions. Run local test commands only when the user explicitly requests them or when a specific issue found during review needs test evidence. In the latter case, run the narrowest test that can resolve the issue.

First assess the approach's benefits and costs, reading only enough code and context to evaluate the design. When the costs are substantial in their own right or the benefits do not significantly outweigh the costs, investigate alternatives that meet the same requirements.

Prefer simpler solutions and the smallest necessary production-code diff when evaluating the current approach, alternatives, and recommended fixes. Preserve correctness and requirements; avoid unnecessary abstractions, refactoring, or scope expansion.

If the evidence supports a clearly better alternative, stop before detailed implementation review. Report the comparison and recommendation as a finding, state that implementation details were not reviewed, and conclude `require change`. Otherwise, proceed with detailed review of the current approach; state when alternatives were investigated but no better option was found.

## Subagent Context

- A review does not require a subagent or fresh context by default.
- When the user requests review by subagents or an independent review, start each reviewer as a subagent without inheriting the parent's conversation history. In Codex, set `fork_turns="none"`; use the equivalent non-inheriting mode in other harnesses.
- Give each reviewer a self-contained task with the review scope, user requirements, repository and skill locations, and output destination. Do not copy the parent's prior review analysis or conclusions into that task.

## Runtime Info

- Before reading any review material, read the reviewing agent's model, reasoning effort, and context size with the `agent-runtime-info` skill, run in that agent's own shell. The starting context size shows whether the review began from a fresh context.
- Do not substitute configuration defaults, spawn parameters, inherited parent values, or the model's self-description. If the run fails, mark its values as `unknown` and briefly state the error in the report.

## Scope and Output

- Use the requested PR or diff. If none is specified, use `git diff origin/HEAD...HEAD`; clarify the scope if that baseline cannot be resolved.
- Write a Markdown report in the requested directory, defaulting to `./tmp` under the repository root. Create the directory if needed.
- Unless a filename is specified, use `review-report-YYYYMMDD-<short-description>.md` with the current date. Do not overwrite an existing report.
- Write the report and review response in English unless the user explicitly requests another language.

## Report Requirements

- Begin with `Model: <model>`, `Reasoning effort: <effort>`, and `Starting context tokens: <tokens>`, using the runtime info run.
- Briefly identify the reviewed scope and the problem the change addresses.
- Present actionable findings in severity order, with file/line references, triggering conditions, and concrete consequences. Distinguish confirmed issues from assumptions or unresolved risks; state explicitly when there are no findings.
- Assign each finding a primary category by its main impact: `correctness` (wrong results or broken invariants), `reliability` (availability or failure recovery), `performance` (latency, throughput, or resource costs), `security` (access control or data exposure), `compatibility` (API, format, or upgrade compatibility), `maintainability` (complexity or ease of change), `observability` (detecting and diagnosing problems), or `testing` (test coverage or reliability). Add a secondary category only when useful; categories are independent of severity and confidence.
- For each finding, give a confidence level (`high`, `medium`, or `low`) with a brief evidence-based explanation, a recommended fix, and the fix's implementation cost and tradeoffs. Estimate the lines of code that would change as a rough range, separating production code from tests; state key assumptions and avoid false precision.
- Summarize the approach's benefits and costs, including any alternatives investigated and their tradeoffs.
- Include material costs, residual risks, and validation gaps where relevant. Distinguish checks actually performed from suggested tests. Avoid empty checklist sections and generic advice.
- Always include `### Tradeoffs requiring human judgment` immediately before the verdict. Use one short paragraph to state the decision and only the costs or consequences that could change it. If there are none, write only “No material tradeoffs or costs require human judgment.” in the report’s language.
- End with exactly one verdict, `approved` or `require change`, and a concise rationale. Use `require change` for issues that must be fixed before approval; make any uncertainty that prevents approval explicit.

Choose a concise report structure appropriate to the change. Return a link to the report and its verdict.
