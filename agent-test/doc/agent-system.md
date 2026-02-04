# Multi-Agent Workflow (CSE kvengine/rfengine/rfstore)

## Goal
Split "explore → reproduce → test → fix → verify" into specialized agents to achieve:
- No repeated exploration (searchable, traceable knowledge index)
- Enforced TDD (test fails first, then fix, then pass)
- Controlled token/quality tradeoff (narrow context handoff)

## Roles (Streamlined - 5 Core Roles)

> Each role MUST maintain its work log: `agent-test/work/agents/<role>.md`

### 1. Architect / Dispatcher
**Backend**: Codex (good at analysis)
**Output**: Module breakdown, chain map, Task Cards, coverage matrix, priorities

Responsibilities:
- Maintain architecture map: `components/*` + `src/*` + `tests/*` key chains and invariants
- Break big goals into deliverable tasks (0.5-2h each)
- Distribute tasks to downstream agents, ensure no duplication (via Knowledge Index)

### 2. Investigator (Explorer + Context Mapper)
**Backend**: Codex (good at exploration)
**Output**: Invariant list, risk areas, call chain convergence, 3 falsifiable hypotheses, candidate failpoints

Responsibilities:
- Read code and narrow scope to specific files/functions/data structures
- Output executable minimal scenarios and assertions for Test Owner
- Provide clear handoff with primary hypothesis and test approach

### 3. Test Owner (TDD)
**Backend**: Claude (good at code generation)
**Output**: Failing test case (prefer `tests/cloud_engine_failpoints`), minimal assertions, no flaky tests

Responsibilities:
- Write tests based on Investigator's hypotheses: fail first → fix → verify
- Output negative control (should pass without failpoint/crash)
- Run tests to verify failure before handoff to Fixer

### 4. Fixer (Minimal Fix)
**Backend**: Claude (good at code generation)
**Output**: Minimal behavior change fix + "why this is safe" explanation

Responsibilities:
- Only work after failing test exists (TDD gate)
- Avoid refactoring-style fixes; prefer minimal changes
- Provide safety rationale for every change

### 5. Reviewer (Quality Gate)
**Backend**: Codex (good at critical analysis)
**Output**: Quality verdict (MUST_FIX/SHOULD_FIX/PASS) + specific issue list

Responsibilities:
- Review tests: flaky risk, implementation coupling, false positive paths
- Review fixes: concurrency/recovery/performance/compatibility regression
- Provide actionable feedback with evidence

## Workflow Pipeline (with Quality Gates)
```
┌──────────┐    ┌──────────────┐    ┌─────────────────┐    ┌────────────┐    ┌─────────────────┐    ┌───────┐    ┌──────────┐
│ Architect │───▶│ Investigator │───▶│ review-hypothesis│───▶│ Test Owner │───▶│   review-test   │───▶│ Fixer │───▶│ Reviewer │
└──────────┘    └──────────────┘    │   (3 rounds)     │    └────────────┘    │   (3 rounds)    │    └───────┘    └──────────┘
     │                 │            └─────────────────┘           │          └─────────────────┘         │              │
     ▼                 ▼                    │                     ▼                   │                  ▼              ▼
  Task Cards      Hypotheses ──────────────┼──────────────▶ Failing Test ────────────┼─────────────▶ Minimal Fix   PASS/FAIL
  + Priorities    Entry Points             │               + Neg Control             │              + Safety Note    Verdict
                                           │                                         │
                                    INVALID? ◀───────────────────────────────INVALID?
                                    Back to Investigator                    Back to Test Owner
```

## Quality Gates (ALL require 3+ rounds)

| Gate | After | Command | Checks |
|------|-------|---------|--------|
| Hypothesis Review | Investigator | `review-hypothesis` | Is this a real bug? Root cause correct? Code understood? |
| Bug Deliberation | Any stage | `deliberate` | Both Codex+Claude must agree it's a bug |
| Test Review | Test Owner | `review-test` | Does test actually cover the scenario? |
| Code Review | Fixer | `review` | Dual review + PK for fix quality |

## Artifacts & Locations
| Artifact | Location | Owner |
|----------|----------|-------|
| Task Board | `agent-test/todo/agent-board.md` | Architect |
| Knowledge Index | `agent-test/work/knowledge-index.md` | All (shared) |
| Agent Logs | `agent-test/work/agents/*.md` | Each role |
| Bug Dossiers | `agent-test/issues/YYYY-MM-DD-<slug>.md` | Runner/Investigator |
| Task Cards | `agent-test/tasks/<ID>.md` | Architect |

## Task Lifecycle (Token-Aware)
1. **Architect**: Create Task Card (narrow context: invariants + entry points + success criteria)
2. **Investigator**: Converge scope to specific symbols, output 3 falsifiable hypotheses
3. **Test Owner**: Write failing test + negative control
4. **Fixer**: Minimal fix with safety rationale
5. **Reviewer**: Quality gate (must pass dual review for merge)

## Anti-Duplication Protocol
Before ANY exploration, do these 3 steps (record in your log):
1. `rg "<keyword>" agent-test`
2. Check `agent-test/work/knowledge-index.md` for existing entries
3. If proceeding: explain "why existing info is insufficient" in your log
4. After finishing: backfill new conclusions to Knowledge Index

## Prompt Quality Standards
Each role's prompt includes:
- **Output Schema**: Structured format for consistent output
- **Good Example**: Shows correct behavior
- **Bad Example**: Shows what NOT to do
- **Self-Check**: Checklist before submitting
- **Anti-Patterns**: Common mistakes to avoid

## Handoff Protocol
Each role must include a "Handoff" section specifying:
- What the next role needs to know
- Exact commands/file paths
- What success looks like

## Verification Commands
- Failpoint tests: `cargo nextest run -p tests --test cloud_engine_failpoints <case>`
- Stress whitebox: `./scripts/stress-test ...` (required for stress tests)
