# Task: test_rfstore 接线 WitnessStorage

## Outcome
在 `test_rfstore` 的 `Cluster<T>` 中新增 `witness_storage` 字段和 `set_witness_storage()` 方法，使得 2F1A 集成测试可以通过 `cluster.set_witness_storage(Arc::new(InMemoryWitnessStorage::new()))` 来启用 witness 功能。

## Background
当前 `test_rfstore` 创建集群时完全没有调用 `set_witness_storage`，导致 `ctx.global.witness_storage = None`，`peer.rs::handle_witness_messages()` 遇到 `None` 时直接 drop 所有 witness 消息。所有 2F1A L2 集成测试都需要此前置改动。

## Files to Modify
- `components/test_rfstore/src/cluster.rs` — 主要改动

## Implementation Details

### 1. 在 `Cluster<T>` struct 中添加字段（`cluster.rs:150` 附近）
```rust
pub struct Cluster<T: Simulator> {
    // ... existing fields ...
    witness_storage: Option<Arc<dyn rfstore::store::witness_storage::WitnessStorage>>,
}
```

### 2. 在 `Cluster::new()` 中初始化（`cluster.rs:184` 附近的构造器）
```rust
witness_storage: None,
```

### 3. 添加 setter 方法（在 `impl<T: Simulator> Cluster<T>` 中，合适位置）
```rust
/// Sets the witness storage for 2F1A (Extended Raft) testing.
/// Must be called before `run_node()`.
pub fn set_witness_storage(&mut self, storage: Arc<dyn rfstore::store::witness_storage::WitnessStorage>) {
    self.witness_storage = Some(storage);
}
```

### 4. 在 `run_node()` 中注入（`cluster.rs:367` 附近）
当前代码：
```rust
let system = RaftBatchSystem::new(&engines, conf);
```
改为：
```rust
let mut system = RaftBatchSystem::new(&engines, conf);
if let Some(ws) = &self.witness_storage {
    system.set_witness_storage(ws.clone());
}
```

**注意**：
- `RaftBatchSystem::set_witness_storage()` 签名是 `&mut self`（`store_fsm.rs:143`），需要将 `let system` 改为 `let mut system`
- `set_witness_storage()` 必须在 `sim.run_node()` 之前调用（`spawn()` 在 `run_node()` 内部调用）
- `stop_node` + `run_node` 重启时也会自动注入（`run_node` 每次创建新的 `RaftBatchSystem`）
- 不需要改 `Simulator` trait 签名

## Acceptance Criteria
1. `cargo build --package test_rfstore` 编译通过
2. 现有测试不受影响（`witness_storage` 默认为 `None`，行为不变）
3. 新增的 `set_witness_storage` 方法可在测试代码中调用

## Verify Command
```bash
cargo build --package test_rfstore
cargo test --package tests --test cloud_engine --features testexport -- --test-threads=1 test_add_witness_peer 2>&1 | tail -20
```