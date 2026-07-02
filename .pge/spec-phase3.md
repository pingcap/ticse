# Spec: Phase 3 — Region Lifecycle Witness Handling

## Goal

Ensure witness peers are correctly handled during region split (inherit witness in child regions) and region destroy (clean up WitnessStorage state). Also add witness-related Prometheus metrics.

## Background

Phase 1 implemented `WitnessStorage` + local witness message processing.
Phase 2 implemented `ConfChange AddWitness` (metadata-only peer, no physical PeerFsm).
Phase 3 completes the lifecycle: region split inheritance + region destroy cleanup + monitoring.

Design reference: `docs/design/2f1a-extended-raft-design.md` §6.5.1 (Split), §6.5.2 (Merge), §6.5.4 (Lifecycle), §7 (Metrics).

## Acceptance Criteria

### L1 — Structural
- [ ] `split_gen_new_region_metas()` copies `is_witness` field when creating child region peers — Verify: `grep "is_witness" components/rfstore/src/store/apply.rs`
- [ ] `on_destroy_peer()` calls `WitnessStorage::delete()` when destroying a region that has witness peers — Verify: `grep "witness_storage" components/rfstore/src/store/store_fsm.rs`
- [ ] Witness metrics registered: `cse_witness_message_count`, `cse_witness_storage_op_latency`, `cse_witness_storage_op_failed` — Verify: `grep "cse_witness" components/rfstore/src/store/`
- [ ] Build passes: `cargo check --package rfstore`

### L2 — Behavioral
- [ ] Region split: child regions inherit witness peer with `is_witness=true`, `store_id=0`, and `role` matching parent
- [ ] Region destroy: WitnessStorage `delete(region_id)` is called (non-fatal on error — log warning)
- [ ] Witness metrics increment correctly: message count on each `handle_witness_messages()` call, storage op latency on each load/cas_save/delete
- [ ] Existing tests still pass: `cargo test --package rfstore --lib` (no regressions)
- [ ] `make format` + `make clippy` clean

## Constraints
- WitnessStorage cleanup in `on_destroy_peer` must be non-fatal (log on error, don't panic)
- Metrics must follow existing Prometheus patterns in rfstore
- Region split witness inheritance: copy ALL fields including `is_witness` (currently only copies `id`, `store_id`, `role`)
- Follow existing code patterns in rfstore

## Out of Scope
- Region merge witness handling (source region destroy cleanup covers this — `on_destroy_peer` is called for merged source regions)
- PD integration (placement rules, operator generation)
- 2F1A ↔ 3F online switching
- S3WitnessStorage backend

## Implementation Details

### 3.1 Region Split — `split_gen_new_region_metas()` in `apply.rs`

Currently at line ~2861:
```rust
new_peer.set_id(req.new_peer_ids[j]);
new_peer.set_store_id(derived.peers[j].get_store_id());
new_peer.set_role(derived.peers[j].get_role());
```
Missing: `new_peer.set_is_witness(derived.peers[j].get_is_witness());`

### 3.2 Region Destroy — `on_destroy_peer()` in `store_fsm.rs` (line ~3026)

After `peer_fsm.peer.destroy(...)` succeeds, check if the region had a witness peer. If so, call `WitnessStorage::delete(region_id)`. Non-fatal on error.

### 3.3 Metrics

Add to a new or existing metrics module:
- `cse_witness_message_count` (IntCounter): total witness messages processed
- `cse_witness_storage_op_latency` (Histogram): latency of WitnessStorage operations (load, cas_save, delete)
- `cse_witness_storage_op_failed` (IntCounter): failed WitnessStorage operations

Wire metrics into:
- `handle_witness_messages()` in `peer.rs` — increment message count
- `WitnessStorage` trait methods in `peer.rs` (where they're called) — record op latency + failures

## Files to Modify
- `components/rfstore/src/store/apply.rs` — split witness inheritance
- `components/rfstore/src/store/store_fsm.rs` — destroy cleanup
- `components/rfstore/src/store/peer.rs` — metrics wiring in handle_witness_messages
- `components/rfstore/src/store/metrics.rs` (or new witness_metrics.rs) — metric definitions