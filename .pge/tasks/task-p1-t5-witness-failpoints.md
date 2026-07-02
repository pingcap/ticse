# Task: 添加 witness 相关 failpoint (P1-T5)

## Outcome
在 `components/rfstore/src/store/peer.rs` 的 `handle_witness_messages()` 和 `components/rfstore/src/store/witness_storage.rs` 中添加 5 个 failpoint，为后续 F3/F3c/F6/D6 测试场景提供故障注入能力。

## Background
`handle_witness_messages` 位于 `peer.rs:1928`，已 import `use fail::fail_point;`（line 21），但 witness 路径中未使用任何 failpoint。failpoint 仅在 `--features failpoints` 时生效，不影响 production 行为。

## Files to Modify
- `components/rfstore/src/store/peer.rs` — 在 `handle_witness_messages` 中添加 4 个 failpoint
- `components/rfstore/src/store/witness_storage.rs` — 在 `EtcdWitnessStorage::delete` 或 `InMemoryWitnessStorage::delete` 中添加 1 个 failpoint

## Failpoint 列表

### 1. `witness_load_err` — 注入 load 返回 Err
**位置**: `peer.rs::handle_witness_messages`，`storage.load(self.region_id)` 调用前（约 line 1963）

```rust
fail_point!("witness_load_err", |_| {
    // Simulate witness storage load failure.
    // Falls through to the error handling path below.
});
```
实际上更好的方式是在 load_result 赋值后注入错误：
```rust
let mut load_result = storage.load(self.region_id);
fail_point!("witness_load_err", |_| {
    load_result = Err(crate::errors::Error::Other(Box::new(
        std::io::Error::new(std::io::ErrorKind::Other, "witness_load_err failpoint"),
    )));
});
```
但这引入了闭包返回值替换的模式。更简单的做法是用 `fail_point!` 的无返回值模式，在 load 前判断：
```rust
// 在 `let op_start = ...` 和 `let load_result = storage.load(...)` 之间
fail_point!("witness_load_err", if true {
    // skip actual load, simulate error
});
```

实际上最简单的做法是参考其他 failpoint 的用法模式。在 rfstore 中搜索 `fail_point!` 看现有模式。

**最简方案**：在 `load_result` 后面加一个条件替换：
```rust
let mut load_result = storage.load(self.region_id);
#[cfg(feature = "failpoints")]
if fail::eval("witness_load_err", |_| true).unwrap_or(false) {
    load_result = Err(box_err!("witness_load_err failpoint"));
}
```
但这不是标准模式。请参考 rfstore 中已有的 `fail_point!` 调用模式（搜索 `fail_point!` in peer.rs），使用同样的模式。

### 2. `witness_cas_save_err` — 注入 cas_save 返回 Err
**位置**: `peer.rs::handle_witness_messages`，在两处 `storage.cas_save()` 调用前（Persist 路径约 line 1995，VoteGrant 路径约 line 2030）

可以在进入 `handle_witness_messages` 函数开头添加一个统一的 failpoint 来包装 storage：

**推荐方案**：创建一个包装了 failpoint 的闭包或辅助函数。或者更简单 — 在函数开头包装 storage：
```rust
// 在 let storage = match ... 之后
fail_point!("witness_cas_save_err");
```
这个 failpoint 在被激活时会触发 panic（默认行为），不适合。需要用条件模式。

**最终推荐**：在 storage 取得后、for 循环前，添加：
```rust
let _cas_fail = fail_point!("witness_cas_save_err", |_| true);
```
不对。请直接搜索 peer.rs 中已有的 `fail_point!` 用法模式，照做。

### 3. `witness_cas_save_delay` — 注入延迟
**位置**: `peer.rs::handle_witness_messages`，在 `storage.cas_save()` 调用前
```rust
fail_point!("witness_cas_save_delay", |d: String| {
    let ms: u64 = d.parse().unwrap_or(100);
    std::thread::sleep(std::time::Duration::from_millis(ms));
});
```

### 4. `witness_after_cas_before_step` — CAS 成功后、step 前崩溃
**位置**: `peer.rs::handle_witness_messages`，在 `self.raft_group.step(resp)` 调用前（约 line 2065）
```rust
fail_point!("witness_after_cas_before_step", |_| {
    panic!("witness_after_cas_before_step failpoint: simulating crash after CAS but before step");
});
```

### 5. `witness_delete_err` — delete 注入错误
**位置**: `witness_storage.rs`，在 `EtcdWitnessStorage::delete` 方法中（约 line 226）
```rust
fail_point!("witness_delete_err", |_| {
    Err(crate::errors::Error::Other(Box::new(
        std::io::Error::new(std::io::ErrorKind::Other, "witness_delete_err failpoint"),
    )))
});
```

## 重要说明
- **先搜索 peer.rs 中已有的 `fail_point!` 用法模式**，理解项目惯用写法后再添加
- failpoint 名称必须与设计文档完全一致
- 每个注入点需要有注释说明用途
- 确保 `cargo build --package rfstore`（不带 failpoints feature）编译通过
- 确保 `cargo build --package rfstore --features failpoints` 编译通过（如果项目支持）

## Acceptance Criteria
1. 5 个 failpoint 添加到正确位置
2. failpoint 名称与设计文档一致
3. `cargo build --package rfstore` 编译通过
4. `cargo check --package rfstore --features failpoints --tests` 编译通过（如果该 feature 存在）
5. 代码格式化通过

## Verify Command
```bash
cargo build --package rfstore 2>&1 | tail -5
cargo check --package rfstore --features failpoints --tests 2>&1 | tail -10
rustfmt --check --edition 2021 components/rfstore/src/store/peer.rs 2>&1
rustfmt --check --edition 2021 components/rfstore/src/store/witness_storage.rs 2>&1
```