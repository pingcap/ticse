## Task: 修复 rfstore 编译错误 — 添加 AddWitness 占位分支

## Context
CSE 已切换到 Extended Raft 版本的 raft-rs。raftstore 中的编译错误已修复，但 rfstore 自身还有两个编译错误需要修复。

## What to Fix

编译 `cargo build -p rfstore` 报两个错误：

### Error 1: `components/rfstore/src/store/apply.rs` ~line 3006
```
error[E0004]: non-exhaustive patterns: `(None, ConfChangeType::AddWitness)` and `(Some(_), ConfChangeType::AddWitness)` not covered
```

在 `match (find_peer_mut(&mut region, store_id), change_type)` 中添加 AddWitness 分支。
参考已有代码模式：AddNode 和 AddLearnerNode 的处理方式。
对于 AddWitness，添加占位处理：
```rust
(_, ConfChangeType::AddWitness) => {
    // Phase 2: implement witness peer creation
    return Err(...error indicating not implemented...);
}
```
或者用 `todo!("AddWitness not supported in Phase 0")` 作为占位。

### Error 2: `components/rfstore/src/store/store_fsm.rs` ~line 2879
```
error[E0004]: non-exhaustive patterns: `ConfChangeType::AddWitness` not covered
```

在 `match change_type` 中添加 AddWitness 分支。
同样添加占位处理。

## Instructions
1. Read each file at the error location to understand the match structure
2. Add the missing AddWitness arm following existing patterns
3. Run `cargo build -p rfstore` to verify compilation passes
4. Output DONE when complete

## Rules
- READ BEFORE WRITE — read the match block before editing
- AddWitness 只需要占位处理，不需要实现逻辑
- 保持现有代码风格