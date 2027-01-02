---
name: deep-review
description: Review production-critical changes for correctness, regressions, and operational risks. Use when asked for a deep or independent review of a PR, branch, or diff, or before marking a PR ready for review.
---

# Deep Review

## Setup

### Subagent Context

- A review does not require a subagent or fresh context by default.
- When the user requests review by subagents or an independent review, start each reviewer as a subagent with shell and file-write access and without inheriting the parent's conversation history. In Codex, set `fork_turns="none"`. Use the equivalent non-inheriting mode in other harnesses.
- Give each reviewer a self-contained task with the review scope, objective issue or PR context, user requirements, repository and skill locations, and a distinct output path. Preserve relevant design constraints and verified facts from the author. Exclude the author's unverified assumptions and arguments for the chosen implementation, as well as the parent's prior review analysis or conclusions. When aggregating multiple independent reviews, keep each report intact and apply the criteria below to any combined conclusion.

### Runtime Info and Scope

- Before fetching or reading any diff, PR, or source files, each reviewer must run [agent-runtime-info](../agent-runtime-info/SKILL.md) in their own shell to record `model`, `reasoning_effort`, and `context_tokens`. The starting context size helps assess whether the review began from a fresh context.
- Do not substitute configuration defaults, spawn parameters, inherited parent values, or the model's self-description. If the run fails, mark its values as `unknown` and briefly state the error in the report.
- Resolve the exact reviewed range before starting. For a PR, diff against its target base branch. For a named branch, use `git diff <base>...<branch>` with the requested branch as the review head, defaulting the base to `origin/HEAD` if unspecified. Only when no PR, branch, or diff is specified, use `git diff origin/HEAD...HEAD`, checking `git status` first so uncommitted or untracked changes under review are not silently omitted. On follow-up reviews after fixes, evaluate the full cumulative diff from the merge base unless the user explicitly requests an incremental review. Clarify the scope if the baseline or working-tree intent is ambiguous.

## Review the Design First

Review whether the change solves its intended problem without introducing unacceptable correctness, security, compatibility, reliability, performance, or maintainability risks. Follow the repository's engineering guidance and investigate surrounding code as needed to support the conclusions.

First assess the approach's benefits and costs, reading only enough code and context to evaluate the design. When the costs are high in their own right or the benefits do not significantly outweigh the costs, investigate alternatives that meet the same requirements.

Prefer simpler solutions and the smallest necessary production-code diff when evaluating the current approach, alternatives, and recommended fixes. Preserve correctness and requirements. Avoid unnecessary abstractions, refactoring, or scope expansion.

Apply the reporting criteria below to the design. A **qualifying alternative** meets the current requirements at acceptable risk and has expected benefits that outweigh its total costs. Include both the cost and the risk of switching in this assessment.

Stop before detailed implementation review when either of the following holds.

- **Costs exceed benefits.** Accounting for the stated problem and any multi-PR staging, the evidence shows that the proposed change's total cost exceeds its expected benefit. This does not require a separate finding of unacceptable risk. High cost alone, or unquantified or uncertain benefits, is insufficient.
- **Unacceptable risk or maintenance burden.** Merging the proposed design as-is would pose an unacceptable risk or maintenance burden.

When stopping on either condition, investigate alternatives and report the design analysis as a blocking finding. Explain the tradeoffs of the alternatives considered and identify the qualifying alternative you recommend or state that the review found none. State that implementation details were not reviewed.

Otherwise, proceed with detailed review of the current approach. Consult relevant `MAINTAINER_GUIDE.md` sections for affected invariants and check whether lasting architectural changes leave existing guidance inaccurate. Trace changed contracts beyond the diff across callers and callees (including macro-generated sync and async paths). Where relevant to those contracts, check error, cancellation, and drop cleanup, concurrency and recovery ordering, replica determinism, and storage, wire, or rolling-upgrade compatibility.

## Selecting Findings

Evaluate risk relative to the baseline and the change's stated contract. Focus on new regressions, incomplete coverage of the claimed fix, and pre-existing behaviors that become newly hazardous under changed contracts (such as surviving a previously fail-stop path). Do not block approval or expand scope for unchanged pre-existing issues outside that contract. When a change defers or excludes a path, verify that feature gates, defaults, or explicit errors isolate supported workloads rather than relying on prose disclaimers alone.

For each candidate issue, compare leaving the code as proposed with the simplest effective fix that preserves the requirements.

- For behavioral risks, estimate how likely the trigger is in supported workloads and how often it leads to harm, grounded in actual caller behavior, configuration, or workload evidence. A reproducer alone cannot establish production frequency. Respect invariants already enforced by callers, types, or earlier stages—do not recommend redundant defensive checks, fallback branches, or extra tests for states unreachable in supported configurations. Assess severity after existing safeguards and recovery mechanisms take effect, including blast radius, duration, and reversibility. Even a rare reachable failure can be unacceptable if it breaks a required guarantee.
- For maintainability, observability, or testing issues, assess ongoing cognitive or change tax, diagnostic blindness during incidents, or the likelihood of masking regressions on critical invariants.
- Weigh the harm or tax the fix would prevent against implementation and testing effort, permanent build and CI runtime cost of added tests, diff churn, local codebase consistency, regression risk, ongoing maintenance burden, and runtime overhead. Account for how often added work runs. A check on every read may cost more than the occasional retry it prevents, and drive-by style tweaks, micro-refactors, or defensive tests for hypothetical future changes rarely justify their cost.

Rely primarily on static source inspection (including macro definitions and local dependency sources) and existing validation evidence. Consider unrequested checks only under the strict limits in [Running Tests](#running-tests), and reassess the evidence afterward.

Classify each candidate into exactly one outcome. A blocking design finding under [Review the Design First](#review-the-design-first) goes directly to outcome 2 (**Net-positive fix**) if the review identified a qualifying alternative, or outcome 3 (**Requirement reassessment**) otherwise. For other candidates, first decide whether the evidence establishes the risk. For an established risk, evaluate whether a fix is worth its cost, then decide whether merging with the issue unresolved is acceptable. Apply the following outcomes in order.

1. **Blocking uncertainty** — If the evidence cannot establish or rule out the suspected issue, report a blocking finding only when **all** of the following hold.
   - Code, configuration, or workload evidence supports a concrete path from the change to a possible violation of a critical guarantee or performance target.
   - The uncertainty cannot be resolved through static inspection or within the limits of [Running Tests](#running-tests). Explain why the likelihood and consequences of the suspected failure make merging without further evidence unacceptable, accounting for existing safeguards.
   - Specific additional evidence could change the approval decision. Identify the smallest verification needed, how its results would affect that decision, and why its expected benefit outweighs its cost.

   Missing tests, benchmarks, or proof alone do not justify blocking approval. Omit speculative production-code fixes and line estimates. If any condition fails and the evidence remains inconclusive, go directly to outcome 4.
2. **Net-positive fix** — When a blocking design finding has a qualifying alternative, or when the evidence establishes an issue and shows that a fix's expected benefit outweighs its total cost, report the finding with that recommended change. Block approval only when the design review stops on a blocking finding or merging with the issue unresolved is unacceptable. Otherwise, mark the finding non-blocking. Briefly explain why the benefit outweighs the cost, including runtime and maintainability tradeoffs, and estimate changed lines as rough ranges for production code and tests separately.
3. **Requirement reassessment** — Report a blocking finding for **human reassessment of the requirement** when the review identified no qualifying alternative for a blocking design finding or when the evidence establishes an unacceptable risk and the review identified no fix whose expected benefit outweighs its total cost under the current requirements. Explain why the costs outweigh the benefits or why the risk is unacceptable, why the options considered fall short, and what requirement or scope decision a human must make. Omit fix recommendations and line estimates.
4. **Omit the issue** — Omit the issue entirely from the report and the verdict if the risk is acceptable without a net-positive fix, the evidence rules out the issue, or the remaining uncertainty fails the blocking criteria. Do not reintroduce an omitted issue as a validation gap.

## Running Tests

Do not run routine tests, builds, or linters unless the user explicitly requests them, and reuse user-supplied validation evidence rather than rerunning passing checks. Never run a test merely to demonstrate or double-check behavior already determinable from source, and do not write standalone probe programs or new test harnesses. Without an explicit request, run only an existing, narrowly targeted confirmation test when **all** of the following hold.

- Static assessment shows that, if confirmed, the suspected issue would block approval and has a concrete fix whose expected benefit outweighs its total cost.
- Static source inspection (including callees and local dependency sources) cannot confirm or rule out the issue, and that specific existing test can resolve the uncertainty.
- The test has low build and execution cost (preferring unit tests or already-built binaries; do not trigger heavy workspace or integration builds, clusters, or benchmarks).

Neither blocking uncertainty nor a need to reassess requirements waives these conditions. Run only the smallest test filter needed, stop as soon as the evidence is sufficient, and do not run concurrent `cargo` commands. Preserve all pre-existing working-tree changes and remove only temporary artifacts created during this review.

## Report

- Write a Markdown report in the requested directory, defaulting to `./tmp` under the repository root. Create the directory if needed.
- Unless a filename is specified, use `review-report-YYYYMMDD-<short-description>.md` with the current date. Do not overwrite an existing report.
- Write the report and review response in English unless the user explicitly requests another language.
- Format the report so it can be pasted directly under `### Deep Review` in a public PR description: avoid top-level `#` headings, use repository-relative paths or commit links, and omit local host paths, usernames, and private session or thread identifiers.

### Contents

- Begin with `Model: <model>`, `Reasoning effort: <effort>`, and `Starting context tokens: <tokens>`, using only those recorded runtime values.
- Identify the reviewed scope—including exact base and head commit SHAs (plus working-tree state if uncommitted changes were included) and any explicit support boundaries—and the problem the change addresses.
- Summarize the approach's benefits and material costs. Explain the tradeoffs of any alternatives investigated and state explicitly when no better alternative was found.
- Present blocking findings before non-blocking findings, ordered within each group by overall risk. Include severity (`high`, `medium`, or `low`), file/line references, triggering conditions or affected workflows, estimated likelihood where applicable, and concrete consequences. Distinguish confirmed facts from assumptions or unresolved uncertainties. Use qualitative estimates when data is limited. State explicitly when there are no findings.
- Choose a primary category based on each finding's main impact. Use `correctness` (wrong results or broken invariants), `reliability` (availability or failure recovery), `performance` (latency, throughput, or resource costs), `security` (access control or data exposure), `compatibility` (API, format, or upgrade compatibility), `maintainability` (complexity or ease of change), `observability` (detecting and diagnosing problems), or `testing` (test coverage or reliability). Add a secondary category only when useful. Categories are independent of severity and confidence.
- For each finding, explain confidence in the evidence (`high`, `medium`, or `low`) separately from the likelihood of harm.
- State the review's actual validation boundary (such as static inspection only, user-supplied logs reviewed, or specific confirmation tests run). Skipping routine tests in accordance with this skill is not a finding or validation gap. Do not include separate validation-gap or suggested-test wishlists—any recommendation to add tests or run further verification must qualify as a finding under [Selecting Findings](#selecting-findings). Note external operational assumptions or deferred-scope limits only when needed to qualify what the verdict covers, without adding a residual-risks section, empty checklists, or generic advice.

### Verdict

For each finding, state its outcome under [Selecting Findings](#selecting-findings) and whether it blocks approval. Explain the basis for each blocking decision.

End the report with a concise rationale and exactly one verdict. Derive it from the classified findings using the first applicable rule below.

1. `reassess requirements` — At least one finding is classified as **Requirement reassessment**. Keep any independent required changes in the findings. Stop automated fix iterations and surface the requirement or scope decision to a human.
2. `require change` — At least one finding is classified as **Blocking uncertainty** or as a **Net-positive fix** that blocks approval. Make any uncertainty that prevents approval explicit and specify the targeted verification needed to resolve it.
3. `approved` — There are no findings or all findings are non-blocking. The proposed change is acceptable to merge within the stated scope.

Choose a concise report structure appropriate to the change. Return a link to the report and its verdict.
