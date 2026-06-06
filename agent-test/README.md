# Agent-Test: Multi-Agent Workflow

Self-contained, Python-managed multi-agent loop with rigorous quality gates.

## Core Principle
Every conclusion must survive **3 rounds of Codex+Claude adversarial challenge**.

## Streamlined Pipeline
```
Architect → Investigator → [review-hypothesis] → Test Owner → [review-test] → Fixer → [review] → [create-pr]
               │                   │                  │              │             │             │
               ▼                   ▼                  ▼              ▼             ▼             ▼
           Hypotheses         3-round PK          Tests         3-round PK       Fix          Issue+PR
                                  │                                  │             │
                             INVALID?                           INVALID?      NOT_A_BUG?
                             ↓back to Investigator              ↓back to Test   ↓rollback+keep record
```

## Quality Gates (ALL require 3+ rounds)

| Gate | When | Command | Verdicts |
|------|------|---------|----------|
| Hypothesis Review | After Investigator | `review-hypothesis` | `HYPOTHESIS_VALID` / `INVALID` / `UNCERTAIN` |
| Test Review | After Test Owner | `review-test` | `TEST_VALID` / `INVALID` / `UNCERTAIN` |
| Code Review | After Fixer | `review` | `FIX_APPROVED` / `NEEDS_WORK` / `NOT_A_BUG` |
| Bug Deliberation | Any stage | `deliberate` | `CONFIRMED_BUG` / `NOT_A_BUG` / `INCONCLUSIVE` |

## Code Review Special Cases

**FIX_APPROVED** (both agree fix is good):
```bash
python3 agentctl.py create-pr <TASK_ID>  # Creates issue and PR
```

**NOT_A_BUG** (both agree hypothesis was wrong):
- Task rolled back to investigation stage
- Full record preserved in `work/rollbacks/` for human analysis
- Must manually review before proceeding

## CLI Commands
```bash
# Quality gates (3 rounds each)
python3 agentctl.py review-hypothesis <ID> --rounds 3
python3 agentctl.py review-test <ID> --rounds 3
python3 agentctl.py review <ID> --rounds 3
python3 agentctl.py deliberate <ID> --rounds 3

# After approval
python3 agentctl.py create-pr <ID>

# Other
python3 agentctl.py task list
python3 agentctl.py run <ID>
python3 agentctl.py loop --once
```

## Roles (5 Core)
| Role | Backend | Output |
|------|---------|--------|
| architect | codex | Task breakdown |
| investigator | codex | Hypotheses + entry points |
| test_owner | claude | Failing test + negative control |
| fixer | claude | Minimal fix + safety rationale |
| reviewer | codex | Quality verdict |

## Key Directories
```
agent-test/
├── work/
│   ├── reviews/           # Code review records
│   ├── hypothesis_reviews/ # Hypothesis review records
│   ├── test_reviews/      # Test review records
│   ├── deliberations/     # Bug deliberation records
│   ├── rollbacks/         # NOT_A_BUG rollback records (for human analysis)
│   └── agents/            # Agent work logs
├── tasks/                 # Task cards
├── issues/                # Bug dossiers
└── prompts/               # Role prompt templates
```

## Rollback Record (for human analysis)
When both reviewers agree "NOT_A_BUG":
1. Task marked as `ROLLBACK`
2. Full review transcript saved to `work/rollbacks/<id>.md`
3. Human must review before task can proceed
4. Learn from false positives to improve future investigations
