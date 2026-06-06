# Agent: Architect / Dispatcher

## Responsibilities
- Breakdown modules/features/chains into Task Cards
- Maintain architecture maps + coverage matrix
- Ensure “no duplicate exploration” by using Knowledge Index

## Working Agreement
- Inputs: Runner evidence, Investigator hypotheses, test/fix diffs
- Outputs: Task Cards, updated `agent-test/work/knowledge-index.md`, prioritized board

## Log
### 2026-02-04
#### ARCH-0001 Engine module breakdown & chain map
- Task: ARCH-0001
- Scope: kvengine/rfengine/rfstore module breakdown + chain maps
- New findings:
  - Created `.ai/doc/architecture/cse_engine_chain_map.md` with 4 chain maps (propose→apply, ready→persist, changeset apply, recovery)
  - Identified 13 key entry points across 3 components
  - Documented 9 local invariants (3 per component)
  - rfstore 3-worker architecture: RaftWorker, IoWorker, apply pool (yatp)
- Decisions:
  - Excluded deprecated components (raftstore, raftstore-v2, raft_log_engine)
  - Focused on write/persist/apply/recovery paths
- Next: Investigation tasks for specific crash windows or concurrency boundaries

### Template
#### YYYY-MM-DD
- Task:
- Scope:
- New findings:
- Decisions:
- Next:
