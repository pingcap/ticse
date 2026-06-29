# Spec: 2F1A Phase 0 — 设计与工程准备

## Goal
将 CSE 的 raft-rs 依赖切换到 Extended Raft 版本，确保编译通过且现有测试无回归。

## Acceptance Criteria

### L1 — Structural (must pass before L2)
- [ ] raft-rs 依赖指向 Extended Raft 版本（本地路径或 fork） — Verify: `grep -n "raft.*path\|raft.*git" Cargo.toml` 显示扩展版路径
- [ ] `make build` 编译通过 — Verify: `make build` 退出码 0
- [ ] rfstore crate 编译通过 — Verify: `cargo build -p rfstore` 退出码 0
- [ ] raft-rs 扩展类型可见 — Verify: `grep -rn "AddWitness\|WitnessMessage\|WitnessHardState" ~/.cargo/registry/src/*/raft-*/src/` 或编译产物中有对应类型

### L2 — Behavioral (validates correctness)
- [ ] rfstore 现有单元测试无回归 — Verify: `cargo test -p rfstore 2>&1 | tail -5` 显示全部通过
- [ ] raft-rs 自带的 witness 集成测试通过 — Verify: extended raft-rs `cargo test` 在依赖切换前已验证
- [ ] 现有 integration tests 不因 raft-rs 切换而 break — Verify: `cargo test -p rfstore --test '*' 2>&1` 无新失败

## Constraints
- 不修改 raft-rs 源码（它是外部依赖）
- 只修改 CSE 仓库中的文件
- 保持 `[patch.crates-io]` 模式，不改变 workspace 结构
- 如果扩展版 raft-rs 引入了 breaking change（如新的必填 trait method），需要在 rfstore 中适配
- 用户指南初稿是可选的，优先保证编译通过

## Out of Scope
- rfstore 中的 witness 功能实现（Phase 1）
- PD 改动（Phase 3）
- RaftMessage proto 扩展（Phase 1）
- 性能测试

## Implementation Notes

### 依赖切换方式
当前 Cargo.toml `[patch.crates-io]`:
```
raft = { git = "https://github.com/tikv/raft-rs", branch = "master" }
raft-proto = { git = "https://github.com/tikv/raft-rs", branch = "master" }
```
需要改为指向 `~/project/raft-rs` 的扩展版。由于 raft-rs 是 workspace（raft + proto），需要：
- `raft = { path = "/Users/genius/project/raft-rs" }`
- `raft-proto = { path = "/Users/genius/project/raft-rs/proto" }`

### 可能的编译问题
- 扩展版 eraftpb.proto 新增了 `ConfChangeType::AddWitness = 3`，可能导致 CSE 中的 match 语句缺少分支（`store_fsm.rs:2880`, `apply.rs:3007`）
- `Ready` 结构体可能有新字段（`witness_messages`）
- `raw_node.rs` 可能有新 API

### 文件影响范围
- `Cargo.toml` — 依赖切换
- 可能的编译修复文件（由 Generator 自行发现）：
  - `components/rfstore/src/store/store_fsm.rs` — ConfChangeType match
  - `components/rfstore/src/store/apply.rs` — ConfChangeType match
  - `components/rfstore/src/store/peer_fsm.rs` — Ready 处理
  - `components/rfstore/src/store/peer.rs` — raft API 使用