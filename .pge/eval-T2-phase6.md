# Eval Report: T2 — Region Split Witness Initialization

## Acceptance Criteria

### ✅ Criterion 1: Witness peer check after child PeerFsm creation
The code at `store_fsm.rs:2788` (in `on_split_region`) checks:
```rust
if new_region.get_peers().iter().any(|p| p.get_is_witness()) {
```
This is placed **after** the child `PeerFsm` is created (`let new_peer = ...`) and after the peer cache loop — verified at line 2774–2812. Correct.

### ✅ Criterion 2: Creates empty WitnessHardState via cas_save() when witness_storage is Some
```rust
if let Some(storage) = &self.ctx.global.witness_storage {
    let empty_state = raft_proto::eraftpb::WitnessHardState::new();
    ...
    storage.cas_save(new_region_id, &empty_state, &witness_storage::StorageVersion::initial())
```
Empty state created via `::new()`, passed to `cas_save`. Correct.

### ✅ Criterion 3: Error handling — increment CSE_WITNESS_STORAGE_OP_FAILED + warn log
```rust
if let Err(e) = storage.cas_save(...) {
    CSE_WITNESS_STORAGE_OP_FAILED.inc();
    warn!("failed to initialize witness state for child region"; ...);
}
```
Correct. Latency metric also observed after the match, consistent with the other two witness-storage call sites in the same file (lines ~2960 and ~3165).

### ✅ Criterion 4: cargo check --package rfstore passes
```
Finished `dev` profile [unoptimized + debuginfo] target(s) in 0.41s
```
Only warnings are from the `raft-proto` dependency crate (pre-existing, unrelated). No errors or warnings from `rfstore` itself.

### ✅ Criterion 5: No unrelated changes in the diff
`git diff HEAD --stat` for `store_fsm.rs`: 1 file, 27 insertions, 0 deletions. The single hunk is entirely the witness-init block in `on_split_region`. No drive-by edits.

## Additional Verifications

### ✅ cas_save signature correctness
Trait `WitnessStorage::cas_save` (`witness_storage.rs:42`):
```rust
fn cas_save(&self, region_id: u64, state: &WitnessHardState, expected: &StorageVersion) -> Result<bool>;
```
Call site:
```rust
storage.cas_save(new_region_id, &empty_state, &witness_storage::StorageVersion::initial())
```
Types match: `u64`, `&WitnessHardState`, `&StorageVersion`. Correct.

### ✅ StorageVersion::initial() used for first-time creation
```rust
&witness_storage::StorageVersion::initial()
```
Defined at `witness_storage.rs:25`. Used consistently with other first-time call sites in the codebase (e.g., lines 225, 247, 253, 265 in witness_storage.rs). Correct.

### ✅ Code placed AFTER PeerFsm creation
The witness-init block appears after:
1. `create_peer(...)` returns `new_peer` (line ~2772)
2. The peer-cache loop (lines ~2782–2785)

And before write-flow derivation (`new_peer.peer.peer_stat = ...`). Correct placement.

## Minor Observations (non-blocking)
- `new_peer` is moved into the witness block scope via the borrow of `new_region` (the region protobuf, not the fsm). This is fine — `new_region` is borrowed immutably, no conflict with later mutable uses of `new_peer`.
- The latency label `"save"` matches the label used at other save call sites.

## Summary: 5/5 criteria fully passed, 0 partial