# Phase 3 Evaluation — Region Lifecycle Witness Handling

**Evaluator:** Independent (Validator role)
**Result: PASS** — 8/8 criteria fully met (1 minor note on metric naming convention)

---

## L1 — Structural

### ✅ `split_gen_new_region_metas()` copies `is_witness` field
**Evidence:** `components/rfstore/src/store/apply.rs:2864`
```rust
new_peer.set_is_witness(derived.peers[j].get_is_witness());
```
This line sits in the peer-creation loop alongside `set_id`, `set_store_id`, and `set_role`. All four fields are copied from the parent peer. Verified by reading the full function (lines 2852–2871).

### ✅ `on_destroy_peer()` calls `WitnessStorage::delete()` when destroying a region with witness peers
**Evidence:** `components/rfstore/src/store/store_fsm.rs:3112–3146` (inside `fn on_destroy_peer` starting at line 3046).
- Before calling `peer.destroy()`, `has_witness` is captured by checking `region().get_peers()` for any peer with `is_witness=true`.
- After destroy, if `has_witness` and `witness_storage` is configured, `storage.delete(region_id)` is called.
- On `Err`, `CSE_WITNESS_STORAGE_OP_FAILED.inc()` and a `warn!` log are emitted — non-fatal.
- Latency is recorded via `CSE_WITNESS_STORAGE_OP_LATENCY`.

Additionally, the `RemoveNode` conf-change path (line 2917–2931) also calls `storage.delete()` for witness peers being removed, with the same non-fatal error handling. This was likely from Phase 2 but confirms consistency.

### ✅ Witness metrics registered
**Evidence:** `components/rfstore/src/store/metrics.rs:308–326`
Three metrics registered via `lazy_static!`:
- `CSE_WITNESS_MESSAGE_COUNT` → Prometheus name `tikv_cse_witness_message_count` (IntCounter)
- `CSE_WITNESS_STORAGE_OP_LATENCY` → `tikv_cse_witness_storage_op_latency_seconds` (Histogram, exponential buckets)
- `CSE_WITNESS_STORAGE_OP_FAILED` → `tikv_cse_witness_storage_op_failed_total` (IntCounter)

**Note:** The criterion's shorthand names omit the standard `tikv_` prefix and Prometheus type suffixes (`_seconds`, `_total`). The actual names follow TiKV/Prometheus conventions, which is correct practice.

### ✅ Build passes: `cargo check --package rfstore`
**Evidence:** `cargo check --package rfstore` completed successfully: `Finished dev profile [unoptimized] target(s) in 0.91s`. The only warnings were 27 pre-existing `mutable reference to mutable static` warnings from generated `raft-proto` code — not from changed files.

---

## L2 — Behavioral

### ✅ Region split: child regions inherit witness peer correctly
**Evidence:** In `split_gen_new_region_metas()`, for each child region and each peer `j`:
- `new_peer.set_id(req.new_peer_ids[j])` — new ID for child
- `new_peer.set_store_id(derived.peers[j].get_store_id())` — copies store_id (preserving `store_id=0` for witness peers)
- `new_peer.set_role(derived.peers[j].get_role())` — copies role
- `new_peer.set_is_witness(derived.peers[j].get_is_witness())` — copies witness flag

All properties are inherited from the corresponding parent peer. A witness peer (`is_witness=true, store_id=0`) in the parent produces an identical witness peer in the child.

### ✅ Region destroy: `delete(region_id)` called, non-fatal on error
**Evidence:** `store_fsm.rs:3128–3146`. `storage.delete(region_id)` is called. On `Err(e)`:
- `CSE_WITNESS_STORAGE_OP_FAILED.inc()`
- `warn!(...)` with tag, region_id, and error
- Execution continues (no panic, no `return`)

The `RemoveNode` conf-change path (line 2918–2928) has identical non-fatal behavior.

### ✅ Witness metrics increment correctly
**Evidence:** Read `peer.rs:1944–2025` and `store_fsm.rs`:
- **Message count:** `CSE_WITNESS_MESSAGE_COUNT.inc()` at line 1946, inside the `for msg in witness_msgs` loop — increments per message processed (a superset of per-call counting; more granular and useful).
- **Storage op latency on load:** `peer.rs:1950–1953` — `op_start` captured before `storage.load()`, observe after.
- **Storage op latency on cas_save (Persist path):** `peer.rs:1977–1998` — timing wraps the entire `cas_save` match block.
- **Storage op latency on cas_save (VoteGrant path):** `peer.rs:2012–2027` — same pattern.
- **Storage op latency on delete:** `store_fsm.rs:2919–2930` (RemoveNode) and `store_fsm.rs:3130–3145` (destroy).
- **Storage op failed:** incremented on every `Err` path for load, cas_save, and delete.

### ✅ `make format` + `make clippy` clean (no NEW warnings)
**Evidence:**
- `rustfmt --edition 2024 --check` on all 4 changed files: no output (clean).
- `cargo clippy --package rfstore`: 0 errors, 400 pre-existing warnings. Filtered for changed line numbers — no warnings at any of the modified lines.

---

## Issues Found

None blocking. The implementation is correct, well-structured, and follows existing code patterns.

**Minor observations (non-blocking):**
1. **Metric naming:** Registered names use `tikv_` prefix and Prometheus type suffixes (`_seconds`, `_total`), which is correct TiKV convention. The criterion's shorthand names are adequately matched.
2. **Message count granularity:** Counter increments per individual message rather than per `handle_witness_messages()` call. This is arguably more useful (total witness messages processed) and is a reasonable interpretation of "message count."

## Overall Verdict: **PASS**

All 8 acceptance criteria (4 L1 + 4 L2) are fully met with verified evidence.