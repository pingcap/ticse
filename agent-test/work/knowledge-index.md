# Knowledge Index (anti-duplication)

> Usage: Search here + `rg` before any exploration. Backfill new findings after work to avoid repetition.

## Workflow
- Orchestrator: `agent-test/agentctl.py`
- PRD: `agent-test/prd.json`
- Config: `agent-test/config.json`
- Prompts: `agent-test/prompts/`
- Workflow doc: `agent-test/doc/agent-system.md`
- Board: `agent-test/todo/agent-board.md`
- Templates: `agent-test/doc/templates/`

## Architecture Maps (existing)
- kvengine: `.ai/doc/architecture/kvengine_arch_map.md`
- cse engine chain map (kvengine/rfengine/rfstore): `.ai/doc/architecture/cse_engine_chain_map.md`
- async apply (rfstore): `.ai/doc/architecture/async-apply-architecture.md`
- async apply flow: `.ai/doc/architecture/async-apply-flow.md`
- rf WAL recovery: `.ai/doc/architecture/rf_wal_recovery_map.md`

## Fault Injection / Failpoints
- failpoint progress: `.ai/doc/fault-injection/failpoint-validation-progress.md`
- rocksdb reference: `.ai/doc/fault-injection/rocksdb_fault_injection.md`
- failpoint error-handling notes: `.ai/doc/fault-injection/failpoint-error-handling-analysis.md`

## Test Entry Points
- cloud engine failpoints tests: `tests/cloud_engine_failpoints/`
- cloud integrations tests: `tests/cloud_integrations/`
- stress framework docs: `.ai/doc/stress-test/`
- whitebox runner notes: `.ai/doc/stress-test/whitebox/whitebox_runner.py`

## Search Tips
- Find all agent-test notes: `rg "<keyword>" agent-test`
- Find all legacy notes (optional): `rg "<keyword>" .ai/doc .ai/work .ai/issues .ai/plans .ai/todo`
- Find symbols: `rg "EngineCore::apply_" -S src components`

## Diagrams
- Architecture: `agent-test/doc/architecture.md`
- Workflow: `agent-test/doc/workflow.md`
