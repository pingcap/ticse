## Task: Rewrite 2F1A Master Plan to v3

## Context
This is the master plan / project plan for implementing 2F1A (Extended Raft Witness) in Cloud Storage Engine. The current v2 needs updates to reflect corrected understanding and scope changes.

## What to Implement

Rewrite `/Users/genius/project/cloud-storage-engine/docs/design/2f1a-master-plan.md` from v2 to v3. Read the existing v2 first, then apply ALL of the following changes:

### Change 1: Remove 2F1A↔3F Switching from Scope

- Remove bidirectional switching (2F1A→3F and 3F→2F1A) from all phases
- In Phase 4, remove "2F1A ↔ 3F 在线切换" task and related deliverables
- Update acceptance criteria: Remove F8 (2F1A→3F switching) and F9 (3F→2F1A switching), or mark them as "Future / 后期规划"
- Add a note that switching compatibility has been analyzed and is feasible (Simple ConfChange two-step), but implementation is deferred
- Update timeline accordingly

### Change 2: Correct Witness Communication Model

The v2 plan references witness polling and etcd-based communication. Update to reflect:
- Witness communication uses gRPC (via extended RaftMessage proto), NOT etcd polling
- Witness is only contacted on subterm changes (fault events) or leader elections
- No "WitnessManager (轮询驱动)" — witness message processing happens inline in PeerFsm when WitnessMessage arrives via gRPC
- Update Phase 1 and Phase 2 task descriptions to reflect gRPC transport instead of etcd polling
- Remove references to "轮询间隔", "批量轮询" in task descriptions

### Change 3: De-emphasize Performance Baselines

The v2 plan has:
- Phase 0: "建立 3F 性能基线" task — remove or significantly de-emphasize
- Section 4.3: Performance acceptance table — remove or reduce
- This feature is about HA + strong consistency, NOT performance
- Keep cost savings mention (1/3 storage reduction)

### Change 4: Testing Emphasis (~40% of effort)

The v2 already has good testing emphasis. Ensure:
- Testing remains ~40% effort allocation
- Add note that test scenarios will be detailed when approaching testing phase
- Keep chaos/jepsen level testing requirement
- Add a recorded TODO for stress test scenario: "验证 witness access pattern — 降稳态下 shortcut replication 不联系 witness (witness 消息计数为 0)，降级瞬间 witness 被联系一次"
- Test scenarios from grill-me session should be listed as initial ideas, not detailed plans

### Change 5: Update Timeline

- Remove switching-related work from timeline
- Adjust Phase 4 scope (only degradation/recovery, no mode switching)
- Keep overall testing-heavy allocation

### Change 6: Document Deliverables

Ensure three types of documents are clearly listed:
1. Design document (technical) — `docs/design/2f1a-extended-raft-design.md`
2. User document (how to use, costs, trade-offs, FAQ) — `docs/user/`
3. Test report (what scenarios, what's automated in CI) — `docs/test/`

### What to Preserve from v2
- Section 1.1 (Component matrix) — correct
- Section 1.2 (Effort distribution 30/40/15/15) — correct
- Section 2 Phase structure — mostly correct, just update individual phases
- Section 3 (Timeline) — adjust per scope changes
- Section 5 (Milestones) — adjust per scope changes
- Section 6 (Risks) — update risk about "witness 投票延迟" since it's not polling-based anymore

## Files to Modify
- `/Users/genius/project/cloud-storage-engine/docs/design/2f1a-master-plan.md` — rewrite from v2 to v3

## Verification
1. Read the rewritten document and verify ALL changes above are applied
2. Ensure no references to bidirectional switching remain in active scope
3. Ensure performance baselines are de-emphasized
4. Ensure testing remains ~40% with stress test TODO recorded
5. Output `DONE: docs/design/2f1a-master-plan.md` when complete

## Rules
1. READ BEFORE WRITE — read the full v2 document first
2. Write in Chinese, matching existing document language
3. Preserve correct content, only fix what's wrong
4. Keep document structure and formatting conventions