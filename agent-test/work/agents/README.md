# Agent Logs

## Why
Each agent maintains its own "explored record" to avoid re-reading the same code or re-writing the same conclusions.

## Where
- Logs live in: `agent-test/work/agents/*.md`
- Shared anti-dup index: `agent-test/work/knowledge-index.md`

## Logging Rules (token-aware)
- Each entry must contain: date, Task ID, scope (file/function), new conclusions (<= 10 bullets), next steps
- Do NOT paste large code blocks or logs: only paste "key 10-15 lines", reference file paths for the rest
- Any "explored chains/invariants/gotchas" must be backfilled to Knowledge Index

## Start-of-task checklist
1. `rg "<keyword>" agent-test`
2. Read `agent-test/work/knowledge-index.md`
3. If still needed: explain in your log why existing info is insufficient
