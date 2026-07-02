# T2 Evaluation Report — Witness Vote Latency Metric

## Acceptance Criteria

### L1 — Structural

**1. New histogram metric `tikv_rfstore_witness_vote_latency_seconds` defined in `metrics.rs`**

✅ **PASS**

Verified at `components/rfstore/src/store/metrics.rs:327-333`:
```rust
pub static ref CSE_WITNESS_VOTE_LATENCY: Histogram = register_histogram!(
    "tikv_rfstore_witness_vote_latency_seconds",
    "Witness vote processing latency (includes etcd read/write)",
    exponential_buckets(0.001, 2.0, 14).unwrap()
)
.unwrap();
```

- Properly registered using `register_histogram!`.
- Static variable name `CSE_WITNESS_VOTE_LATENCY` follows the existing convention (e.g. `CSE_WITNESS_STORAGE_OP_FAILED`, `CSE_WITNESS_STORAGE_OP_LATENCY`).
- Metric name follows `tikv_rfstore_witness_*` naming convention.
- Buckets: `exponential_buckets(0.001, 2.0, 14)` → 1ms, 2ms, 4ms, … ~8.2s. Reasonable for vote latency (ms to seconds range).

**2. Vote operations in `handle_witness_messages()` timed with the new metric**

✅ **PASS**

Verified in `components/rfstore/src/store/peer.rs`:

- **Import** at line 87: `CSE_WITNESS_STORAGE_OP_LATENCY, CSE_WITNESS_VOTE_LATENCY, RAFT_ENTRY_CRYPT_DURATION,`
- **Timing start** (lines ~1948-1954): `vote_start` is captured as `Some(Instant::now())` **only** when the message is a vote message:
  ```rust
  let is_vote = matches!(
      msg.msg_type,
      MessageType::MsgRequestVote | MessageType::MsgRequestPreVote
  );
  let vote_start = if is_vote {
      Some(tikv_util::time::Instant::now_coarse())
  } else { None };
  ```
- **Observe** (line 2074): at the end of each loop iteration, only when `vote_start` is `Some`:
  ```rust
  if let Some(start) = vote_start {
      CSE_WITNESS_VOTE_LATENCY.observe(start.saturating_elapsed().as_secs_f64());
  }
  ```

The timing wraps the **entire** vote processing (load → process → persist → step), which matches the metric description "includes etcd read/write".

### L2 — Behavioral

**3. `cargo check --package rfstore` passes**

✅ **PASS**

```
Finished `dev` profile [unoptimized + debuginfo] target(s) in 0.36s
```

Only warnings present are pre-existing warnings from the `raft-proto` dependency (mutable references to mutable statics in generated protobuf code), unrelated to this change.

## Additional Quality Checks

| Check | Result |
|---|---|
| Uses `register_histogram!` | ✅ |
| Follows `tikv_rfstore_witness_*` naming | ✅ |
| Timing applied **only** to vote messages (MsgRequestVote/MsgRequestPreVote) | ✅ |
| Buckets reasonable for ms-to-seconds latency range | ✅ (1ms → ~8.2s) |
| Uses `saturating_elapsed()` (safe, consistent with other metrics in file) | ✅ |
| Uses `Instant::now_coarse()` (consistent with nearby storage-op timing) | ✅ |
| Imported in peer.rs and actually used | ✅ |

## Summary

**3/3 criteria fully passed.**

## Verdict: ✅ PASS