# Task T2: Add witness vote latency metric

## Context
Design doc §7 specifies `cse_witness_vote_latency` metric: "Witness 投票延迟分布（含 etcd 读写）". This measures the latency of witness vote processing (MsgRequestVote/MsgRequestPreVote), which includes etcd load + CAS save + Witness::process().

The existing `handle_witness_messages()` in `peer.rs` already has:
- `CSE_WITNESS_MESSAGE_COUNT` — total message counter
- `CSE_WITNESS_STORAGE_OP_LATENCY` — per-op latency (load/save/delete) with op label
- `CSE_WITNESS_STORAGE_OP_FAILED` — failure counter

But there's no dedicated metric for vote-specific latency, which is critical for monitoring 2F1A election health.

## What to Implement

### In `components/rfstore/src/store/metrics.rs`:

Add a new histogram metric:
```rust
pub static CSE_WITNESS_VOTE_LATENCY: Lazy<Histogram> = Lazy::new(|| {
    register_histogram!(
        "tikv_rfstore_witness_vote_latency_seconds",
        "Witness vote processing latency (includes etcd read/write)",
        exponential_buckets(0.001, 2.0, 14).unwrap() // 1ms to ~16s
    )
});
```

Use the same `tikv_rfstore_witness_` prefix as the existing witness metrics.

### In `components/rfstore/src/store/peer.rs`:

In `handle_witness_messages()`, wrap the vote processing path with timing:
- Start a timer when processing a `MsgRequestVote` or `MsgRequestPreVote` witness message
- Observe the timer after the vote response is produced (or discarded)
- The timer should cover: load → process → cas_save → response construction

Look at the existing code to find where vote messages are handled (the `WitnessResponse::VoteGrant` branch in `handle_witness_messages`).

Keep it simple: just time the entire per-message processing loop iteration when the message is a vote type. A `Instant::now()` + elapsed is fine.

## Files to Modify
- `components/rfstore/src/store/metrics.rs` (~320 lines)
- `components/rfstore/src/store/peer.rs` (~5700+ lines, but only modify the `handle_witness_messages` function around line 1933+)

## Key Code References

### Existing witness metrics pattern (metrics.rs):
```rust
pub static CSE_WITNESS_MESSAGE_COUNT: Lazy<IntCounter> = Lazy::new(|| {
    register_int_counter!(
        "tikv_rfstore_witness_message_total",
        "Total number of witness messages processed"
    )
});
```

### handle_witness_messages (peer.rs ~line 1933):
```rust
fn handle_witness_messages(&mut self, ctx: &mut RaftContext, ready: &mut Ready) {
    let witness_msgs = ready.take_witness_messages();
    if witness_msgs.is_empty() { return; }
    // ... processing loop ...
    for msg in witness_msgs {
        CSE_WITNESS_MESSAGE_COUNT.inc();
        // load → process → cas_save → step
    }
}
```

## Verification
```bash
cargo check --package rfstore
```

## Rules
1. READ BEFORE WRITE — read the existing metrics and handle_witness_messages first
2. BUILD MUST PASS — `cargo check --package rfstore` must succeed
3. Follow existing metric naming conventions (`tikv_rfstore_witness_*`)
4. Output DONE: <file list> when complete