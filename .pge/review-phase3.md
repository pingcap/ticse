# Phase 3 Review: Region Lifecycle Witness Handling

**Reviewer:** PGE Evaluator
**Date:** 2025-01
**Files reviewed:**
- `components/rfstore/src/store/apply.rs`
- `components/rfstore/src/store/store_fsm.rs`
- `components/rfstore/src/store/peer.rs`
- `components/rfstore/src/store/metrics.rs`

**Build status:** `cargo check --package rfstore` passes.

---

## Summary

Phase 3 adds witness-awareness to region split, witness storage cleanup on region destroy / RemoveNode, and instrumentation (counters + latency histograms) around witness storage operations. The core logic is correct and the changes compile cleanly. The findings below are mostly metric design and robustness improvements.

---

## P0 — Blocking

None.

---

## P1 — Urgent

### P1-1: `has_witness` guard on region destroy can orphan witness state

**File:** `store_fsm.rs` ~line 3112

The destroy path only cleans up witness storage if the region *currently* has a witness peer:

```rust
let has_witness = peer_fsm
    .peer
    .region()
    .get_peers()
    .iter()
    .any(|p| p.get_is_witness());
```

If a witness peer was previously removed via RemoveNode but `storage.delete()` failed at that time (the error is only logged, not retried), the witness state in etcd becomes orphaned. When the region is later destroyed, `has_witness` will be `false` and the orphaned state is never cleaned up.

`WitnessStorage::delete()` is idempotent — both `InMemoryWitnessStorage` (HashMap::remove) and `EtcdWitnessStorage` (etcd delete) are safe no-ops on non-existent keys. Therefore the `has_witness` guard is an unnecessary optimization that risks leaking state.

**Recommendation:** Always call `storage.delete(region_id)` on destroy, unconditionally. Remove the `has_witness` check.

---

## P2 — Normal

### P2-1: Latency histogram conflates load, save, and delete operations

**File:** `peer.rs` lines 1951, 1977, 2007; `store_fsm.rs` lines 2919, 3135

`CSE_WITNESS_STORAGE_OP_LATENCY` is used for all three operation types (load, cas_save, delete) with no label to distinguish them. This makes the metric difficult to interpret — a p99 spike could be from saves (which involve CAS retries) or deletes, and operators can't tell which.

**Recommendation:** Either:
- Add a label (e.g., `&["op"]` with values `"load"`, `"save"`, `"delete"`), or
- Use separate histograms per operation type.

### P2-2: Latency observation includes error-logging time

**File:** `peer.rs` lines 1977–1996, 2007–2025

For `cas_save` operations, `op_start` is set before the call, but `CSE_WITNESS_STORAGE_OP_LATENCY.observe()` is called *after* the full `match` block, which includes `warn!()` logging on the error path. The latency observation thus includes the time spent formatting and emitting the log, which can be non-trivial under high log volume.

```rust
let op_start = tikv_util::time::Instant::now_coarse();
match storage.cas_save(...) {
    Ok(true) => {}
    Ok(false) => { /* warn! */ }
    Err(e) => {
        CSE_WITNESS_STORAGE_OP_FAILED.inc();
        warn!(...);  // <-- included in latency
    }
}
CSE_WITNESS_STORAGE_OP_LATENCY.observe(op_start.saturating_elapsed()...);  // includes warn! time
```

**Recommendation:** Observe latency immediately after `storage.cas_save()` returns, before the match arms execute their logging. Or accept the minor inaccuracy and document it.

---

## P3 — Suggestions

### P3-1: Metric prefix `tikv_cse_` is inconsistent with module convention

**File:** `metrics.rs` lines 308–325

All other metrics in `rfstore/src/store/metrics.rs` use the `rfstore_` or `tikv_rfstore_` prefix. The new witness metrics introduce `tikv_cse_`, which is a completely new prefix not used anywhere else in the codebase. This breaks metric discoverability — operators looking for rfstore metrics won't find these, and dashboards scoped to `tikv_rfstore_*` will miss them.

**Recommendation:** Use `tikv_rfstore_witness_*` to match the module convention.

### P3-2: Counter `tikv_cse_witness_message_count` lacks `_total` suffix

**File:** `metrics.rs` line 309

Prometheus convention for counters is to use the `_total` suffix. The sibling counter `tikv_cse_witness_storage_op_failed_total` correctly uses `_total`, making the inconsistency visible within the same metric group. The codebase is mixed on this, but new counters should follow the Prometheus standard.

**Recommendation:** Rename to `tikv_rfstore_witness_message_total` (or at minimum add `_total`).

### P3-3: `CSE_WITNESS_MESSAGE_COUNT` has no label for message type

**File:** `peer.rs` line 1947

The counter is incremented for every witness message but doesn't distinguish between message types (RequestVote, RequestPreVote, AppendEntries, etc.). This limits the diagnostic value of the metric — operators can see total volume but not what kind of messages are driving it.

**Recommendation:** Consider an `IntCounterVec` with a `"type"` label, or at minimum document that this is an aggregate counter.

### P3-4: Variable naming `op_start` shadows within the same loop body

**File:** `peer.rs` lines 1951, 1977, 2007

Three `let op_start` bindings exist in the same loop iteration scope. While Rust shadowing is well-defined and the code is correct, the repeated name can be mildly confusing to readers tracking which timer corresponds to which operation. Consider `load_start`, `save_start` for clarity.

### P3-5: `apply.rs` change is correct but lacks test coverage

**File:** `apply.rs` line 2863

The `set_is_witness` propagation in `split_gen_new_region_metas` is correct — it mirrors the existing `set_role` pattern. However, there's no test verifying that witness peers are properly carried into split regions. A unit test would protect against regressions.

---

## Correctness Verification

| Aspect | Status |
|--------|--------|
| Compiles (`cargo check -p rfstore`) | ✅ Pass |
| `set_is_witness` in split path mirrors `set_role` pattern | ✅ Correct |
| `tag` captured before `destroy()` (no use-after-destroy) | ✅ Correct |
| `region_id` is a `u64` copy (safe to use after destroy) | ✅ Correct |
| `delete()` idempotency confirmed for both storage impls | ✅ Correct |
| No new race conditions (all paths are single-threaded FSM handlers) | ✅ Correct |
| Metric imports available via `metrics::*` glob | ✅ Correct |

---

## Action Items

1. **P1-1:** Remove `has_witness` guard — always call `storage.delete()` on destroy.
2. **P2-1:** Add operation-type labels to the latency histogram (or split into separate histograms).
3. **P2-2:** Move latency observation before error-logging in `cas_save` match arms.
4. **P3-1:** Rename `tikv_cse_witness_*` → `tikv_rfstore_witness_*`.
5. **P3-2:** Add `_total` suffix to `CSE_WITNESS_MESSAGE_COUNT`.