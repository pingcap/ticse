# Agent: Investigator (Explorer/Spec + Context Mapper)

## Responsibilities
- Read code and narrow scope to exact symbols/paths
- Enumerate invariants + risks + 3 falsifiable hypotheses
- Propose minimal failpoint/crash boundary to test

## Working Agreement
- Inputs: evidence pack / task card
- Outputs: narrow context pack + hypotheses + recommended test assertions

## Log
### Template
#### YYYY-MM-DD
- Task:
- Entry points:
- Invariants:
- Hypotheses:
- Candidate failpoints:
- Next:

#### 2026-02-04 ARCH-0001 Investigator Analysis
- Task: ARCH-0001 - Engine module breakdown & chain map (Investigator phase)
- Entry points:
  - `components/kvengine/src/apply.rs:334:EngineCore::apply_change_set` - ChangeSet apply
  - `components/rfengine/src/engine.rs:378:RfEngine::write` - WAL write
  - `components/rfengine/src/engine.rs:426:RfEngine::persist` - WAL persist with rotation
  - `components/rfstore/src/store/recover.rs:183:RecoverHandler::recover_with_apply_ctx` - recovery
  - `components/rfstore/src/store/peer.rs:2241:Peer::preprocess_change_set` - meta update before apply
  - `components/rfstore/src/store/peer_worker.rs:835:IoWorker::handle_tasks` - persistence + PeerMsg::Persisted
- Invariants:
  1. ChangeSet sequence must be monotonically increasing per shard; skipped if `meta_seq >= cs.sequence`
  2. rfengine.persist must complete before PeerMsg::Persisted is sent
  3. Apply must be idempotent across recovery (same ChangeSet can replay)
- Hypotheses: See output schema below
- Candidate failpoints: rfstore_before_save_on_store_1 (existing), new proposals below
- Next: Hand off to Test Owner for H1 (compaction-apply race)
