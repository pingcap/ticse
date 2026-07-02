## Task: Review Phase 1 Code Changes

Review all code changes in Phase 1 (Witness gRPC 通信 + 基础集成).

There are changes in TWO repos:

### CSE repo
cd /Users/genius/project/cloud-storage-engine && git diff HEAD -- '*.rs' '*.toml'

### kvproto repo
cd /Users/genius/project/kvproto && git diff --cached

Look for:
1. Correctness — Is witness message extraction and wrapping correct? Does it handle all edge cases (missing peer, empty messages)?
2. Code quality — Does the code follow existing patterns (compare with build_raft_messages for consistency)?
3. Safety — Could the witness message routing in on_raft_message accidentally swallow important messages? Is the has_witness_msg() check placed correctly (before or after epoch checks)?
4. Proto design — Are the proto field numbers correct? Is the WitnessMessage definition consistent between raft-rs eraftpb.proto and kvproto eraftpb.proto?
5. Placement — Is `take_witness_messages()` called at the right place in handle_raft_ready? Could it interfere with persist_messages or send_messages?

Write findings to .pge/review-phase1.md with priority levels (P0-P3).