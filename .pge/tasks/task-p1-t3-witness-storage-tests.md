# Task: L1-2 WitnessStorage trait 契约测试补充 (P1-T3)

## Outcome
在 `components/rfstore/src/store/witness_storage.rs` 的 `#[cfg(test)] mod tests` 中补充缺失的 trait 契约测试用例。

## Background
现有 9 个单测已覆盖大部分路径（CAS success/failure、load non-existent、delete、persist/prevote/vote-reject/CAS-mismatch）。但以下两个场景缺失：
1. **并发竞态**：两个并发 `cas_save(expected_rev=R)` 只有一个返回 `Ok(true)`
2. **Load 内容正确性**：load 返回的 `WitnessHardState` 内容与写入的完全匹配（现有测试只验证存在性，不验证内容）

## Files to Modify
- `components/rfstore/src/store/witness_storage.rs` — 在现有 `#[cfg(test)] mod tests` 末尾添加新测试

## Implementation Details

### 测试 1: `test_in_memory_cas_concurrent_race`
- 对同一个 region_id，两个线程同时用相同的 `expected` version 调用 `cas_save`
- 只有一个线程应该得到 `Ok(true)`，另一个得到 `Ok(false)`
- 使用 `std::thread` + barrier 或 channel 同步两个线程的启动时机
- 注意：`InMemoryWitnessStorage` 内部用 `Mutex` 保护，CAS 是原子的，所以不会出现两个都成功

```rust
#[test]
fn test_in_memory_cas_concurrent_race() {
    let storage = Arc::new(InMemoryWitnessStorage::new());
    let region_id = 1;
    let hs = WitnessHardState::default();
    let expected = StorageVersion::initial();

    // Clone Arcs for each thread.
    let storage1 = storage.clone();
    let storage2 = storage.clone();
    let hs1 = hs.clone();
    let hs2 = hs.clone();
    let expected1 = expected.clone();
    let expected2 = expected.clone();

    // Use a barrier to synchronize the start.
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let barrier1 = barrier.clone();
    let barrier2 = barrier.clone();

    let h1 = std::thread::spawn(move || {
        barrier1.wait();
        storage1.cas_save(region_id, &hs1, &expected1).unwrap()
    });
    let h2 = std::thread::spawn(move || {
        barrier2.wait();
        storage2.cas_save(region_id, &hs2, &expected2).unwrap()
    });

    let r1 = h1.join().unwrap();
    let r2 = h2.join().unwrap();
    assert!(r1 ^ r2, "exactly one CAS must succeed, got {} and {}", r1, r2);
}
```

### 测试 2: `test_in_memory_load_returns_correct_content`
- 写入一个有具体字段的 `WitnessHardState`（非 default），load 后验证内容匹配
- 设置 term、vote、subterm 等字段

```rust
#[test]
fn test_in_memory_load_returns_correct_content() {
    let storage = InMemoryWitnessStorage::new();
    let region_id = 1;

    let mut hs = WitnessHardState::default();
    hs.state.term = 5;
    hs.state.vote = 2;
    // ... set other meaningful fields ...

    storage.cas_save(region_id, &hs, &StorageVersion::initial()).unwrap();
    let (loaded, _) = storage.load(region_id).unwrap().unwrap();
    assert_eq!(loaded.state.term, 5);
    assert_eq!(loaded.state.vote, 2);
}
```

注意：需要检查 `WitnessHardState` 的实际字段结构来正确设置和验证。它是 protobuf 类型 `raft_proto::eraftpb::WitnessHardState`，参考现有测试中的用法。

### 测试 3（可选）: `test_in_memory_multiple_regions_isolated`
- 验证不同 region_id 的 witness 状态完全隔离
- region 1 的 CAS 不影响 region 2 的 version

## Acceptance Criteria
1. 新增 2-3 个测试，覆盖并发竞态、内容正确性、region 隔离
2. 不修改现有测试
3. `cargo check --package rfstore --tests` 编译通过
4. 代码格式化通过（`rustfmt --check`）

## Verify Command
```bash
cargo check --package rfstore --tests 2>&1 | tail -10
rustfmt --check --edition 2021 components/rfstore/src/store/witness_storage.rs 2>&1
```

Note: rfstore tests have a pre-existing linker error on macOS arm64, so use `cargo check` (compile only) for verification.