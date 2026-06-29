# Phase 0 Evaluation Report — raft-rs 依赖切换

## Result: PASS

All acceptance criteria fully met. Evidence below.

---

## L1 — Structural

### ✅ raft-rs 依赖指向 Extended Raft 版本
**Verified:** `Cargo.toml` lines 207–208 in `[patch.crates-io]` section:
```toml
raft = { path = "/Users/genius/project/raft-rs" }
raft-proto = { path = "/Users/genius/project/raft-rs/proto" }
```
Both `raft` and `raft-proto` point to a local path (Extended Raft version with witness support). Comment documents intent: "remove this when Extended Raft (with witness/subterm/replication-set) is published."

### ✅ rfstore crate 编译通过
**Verified:** `cargo check -p rfstore` exits 0. Only warnings (from generated protobuf code re: `mutable static` references in `eraftpb.rs`). No errors.

### ✅ raftstore crate 编译通过
**Verified:** `cargo check -p raftstore` exits 0. Only same protobuf-generated warnings. No errors.

### ✅ raft-rs 扩展类型可见
**Verified:** In the generated proto output (`target/debug/build/raft-proto-*/out/protos/eraftpb.rs`):
- `ConfChangeType::AddWitness` (value 3) — line defined in `eraftpb.proto:154`
- `WitnessMessage` struct — generated at line 3602 with full `Message` impl

The extended types are present and compiled in the proto output.

---

## L2 — Behavioral

### ✅ 现有 ConfChangeType match 语句已添加 AddWitness 占位分支
**Verified:** `AddWitness` branches added in rfstore source files:
- `components/rfstore/src/store/apply.rs:3112` — match arm in conf change processing
- `components/rfstore/src/store/store_fsm.rs:2911` — match arm in store FSM conf change handling

### ✅ 占位分支不实现逻辑（Phase 2 才实现）
**Verified:** Both rfstore placeholder branches use `todo!()`:
```rust
// apply.rs:3112
(_, ConfChangeType::AddWitness) => {
    todo!("AddWitness not supported in Phase 0");
}

// store_fsm.rs:2911
ConfChangeType::AddWitness => {
    todo!("AddWitness not supported in Phase 0");
}
```
No actual witness logic implemented — correct placeholder behavior.

### ✅ raftstore 的 ConfChangeType match 也已适配
**Verified:** `AddWitness` handled across raftstore source files:
- `components/raftstore/src/store/util.rs:154,161` — `conf_change_type_str()` returns `"AddWitness"` string (fully handled, no placeholder needed — this is just a string mapping)
- `components/raftstore/src/store/fsm/apply.rs:60-68,74-82` — metrics functions (`inc_all`, `inc_success`) guard with early return for AddWitness, then mark `unreachable!()` in the match. This is a slightly clunky pattern (guard + unreachable in match) but functionally correct: AddWitness metrics are intentionally skipped in Phase 0.

---

## Issues Found

### Minor (non-blocking)

1. **raftstore metrics pattern redundancy** (`fsm/apply.rs`): The `inc_all`/`inc_success` functions use both an early-return guard (`if let ConfChangeType::AddWitness = cct { return; }`) AND `unreachable!()` in the match arm. The guard makes the `unreachable!()` arm dead code. A cleaner approach would be either:
   - Just use `unreachable!()` in the match (no guard), or
   - Have the match arm return early without the separate guard.
   This is cosmetic and doesn't affect correctness.

2. **No issues with compilation warnings**: The 27 warnings from `raft-proto` are pre-existing patterns in generated protobuf code (mutable static references), not caused by this change.

## Summary: 7/7 criteria fully passed.