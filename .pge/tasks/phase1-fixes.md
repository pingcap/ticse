## Task: Fix Phase 1 Review Issues — P1-1, P1-2, P2-1, P2-3

## Context
Phase 1 code review found several issues. This task fixes the important ones.

## What to Fix

### Fix P1-2 (CRITICAL): Witness messages sent before persistence

**Problem**: `handle_raft_ready()` in `peer.rs` extracts witness messages and sends them immediately via `send_raft_messages()`, but raft-rs docs say witness messages should be sent after entries are persisted.

**Current code** (peer.rs ~line 2101):
```rust
// Extract and send witness messages (Extended Raft).
let witness_msgs = ready.take_witness_messages();
if !witness_msgs.is_empty() {
    let witness_raft_msgs = self.build_witness_raft_messages(ctx, witness_msgs);
    self.send_raft_messages(ctx, witness_raft_msgs);
}
```

**Fix**: Witness messages should be deferred through `PersistReady` alongside `persist_messages`.

Steps:
1. In `components/rfstore/src/store/msg.rs`, add a field to `PersistReady`:
   ```rust
   pub(crate) witness_raft_messages: Vec<RaftMessage>,
   ```

2. In `peer.rs` `handle_raft_ready()`:
   - Replace the immediate send with: build witness messages but DON'T send them yet
   - Store them in the `PersistReady` struct
   - For the idle worker path: send witness messages alongside persist_messages (both are sent immediately for idle workers)

3. In `peer_fsm.rs` `on_persisted()` (line ~2585), after calling `on_persist_ready()`, the `PersistReady` is consumed. The witness messages should be sent after `on_persist_ready` completes. Since `on_persisted` receives `ready: PersistReady` by value, add witness message sending there:
   ```rust
   fn on_persisted(&mut self, ready: PersistReady) {
       // ... existing validation ...
       self.fsm.peer.on_persist_ready(self.ctx, ready.ready_number);
       // Send witness messages after persistence is confirmed
       if !ready.witness_raft_messages.is_empty() {
           self.fsm.peer.send_raft_messages(self.ctx, ready.witness_raft_messages);
       }
   }
   ```
   Wait — `ready` is consumed by passing `ready_number` to `on_persist_ready`. Need to extract `witness_raft_messages` BEFORE calling `on_persist_ready`. Reorder:
   ```rust
   fn on_persisted(&mut self, ready: PersistReady) {
       if ready.peer_id != self.fsm.peer_id() { ... return; }
       let witness_msgs = ready.witness_raft_messages;  // take before consuming ready
       self.fsm.peer.on_persist_ready(self.ctx, ready.ready_number);
       if !witness_msgs.is_empty() {
           self.fsm.peer.send_raft_messages(self.ctx, witness_msgs);
       }
   }
   ```
   Actually `ready.ready_number` is Copy (u64), and `ready.witness_raft_messages` is Vec. Since PersistReady is not Copy, we need to move witness_raft_messages out before passing ready_number. This is fine because we only need ready_number (u64 Copy) for on_persist_ready.

4. Also handle the snapshot case: if `!ready.snapshot().is_empty()`, witness messages go into `on_apply_snapshot_msgs` alongside persist_messages. Follow the same pattern.

5. Also handle the idle worker path: witness messages sent immediately alongside persist_messages.

### Fix P1-1: send_raft_messages mishandles witness message metrics

**Problem**: `send_raft_messages()` reads `msg.get_message().get_msg_type()` which returns `MsgHup` (default) for witness messages because they don't set the `message` field.

**Fix**: In `send_raft_messages()` in `peer.rs` (~line 1051), add a witness-aware branch at the start of the loop:

```rust
for msg in msgs {
    if msg.has_witness_msg() {
        let msg_type = msg.get_witness_msg().get_msg_type();
        let to_peer_id = msg.get_to_peer().get_id();
        debug!(
            "send witness msg";
            "tag" => self.tag(),
            "peer_id" => self.peer.get_id(),
            "msg_type" => ?msg_type,
            "to" => to_peer_id,
        );
        ctx.raft_metrics.send_message.add(msg_type, true);
        let trans = self.ctx.transport();
        if let Err(e) = trans.send(msg) {
            debug!(
                "failed to send witness msg";
                "tag" => self.tag(),
                "peer_id" => self.peer.get_id(),
                "to" => to_peer_id,
                "err" => %e,
            );
            ctx.raft_metrics.send_message.add(msg_type, false);
        }
        continue;
    }
    // ... existing logic for normal messages
```

Read the existing `send_raft_messages` function carefully to match the exact transport send pattern.

### Fix P2-1: on_raft_message witness check should validate store_id first

**Problem**: The witness message check in `store_fsm.rs on_raft_message()` is placed BEFORE the store_id validation, meaning misrouted messages get silently swallowed.

**Fix**: Move the witness check AFTER the `check_msg()` call or at least after the store_id check. Read the function to find the right position — the witness check should be after we've confirmed the message is for this store but before epoch checks (since witness messages have their own epoch logic).

Alternatively, add a store_id check inside the witness branch:
```rust
if msg.has_witness_msg() {
    if msg.get_to_peer().get_store_id() != self.ctx.store_id() {
        return; // not for this store
    }
    // ... witness routing
    return;
}
```

### Fix P2-3: Remove unused ctx parameter

**Problem**: `build_witness_raft_message` takes `_ctx: &RaftContext` which is unused.

**Fix**: Remove `ctx` parameter from both `build_witness_raft_messages` and `build_witness_raft_message`. Update all callers.

### Fix P3-3: Add msg_type to witness debug log

In `store_fsm.rs` witness message reception log, add:
```rust
"msg_type" => ?msg.get_witness_msg().get_msg_type(),
```

### Fix P3-1: Revert time.rs whitespace change

Revert the drive-by whitespace fix in `components/tikv_util/src/time.rs`.

## Files to Modify
- `components/rfstore/src/store/msg.rs` — add witness_raft_messages to PersistReady
- `components/rfstore/src/store/peer.rs` — fix send_raft_messages witness branch, fix handle_raft_ready witness message timing, remove ctx param
- `components/rfstore/src/store/store_fsm.rs` — fix on_raft_message witness routing position, add msg_type log
- `components/rfstore/src/store/peer_fsm.rs` — send witness messages after on_persist_ready
- `components/tikv_util/src/time.rs` — revert whitespace change

## Verification
1. `cargo check -p rfstore` — must pass
2. `git diff --stat` — should only touch the files listed above
3. Verify no whitespace-only changes on unrelated lines

## Rules
1. READ BEFORE WRITE
2. Keep changes minimal and focused
3. Output DONE when complete