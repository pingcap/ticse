## Task: Phase 0 — 切换 raft-rs 到 Extended Raft 版本 + 编译通过

## Context
CSE (Cloud Storage Engine) 使用 raft-rs 作为 Raft 共识库。当前依赖指向上游 tikv/raft-rs master 分支。在 `~/project/raft-rs` 已有 Extended Raft 版本（新增 witness、subterm、replication set 支持），需要将 CSE 的依赖切换到这个扩展版本。

扩展版 raft-rs 的 proto 新增了 `ConfChangeType::AddWitness = 3`、`WitnessMessage`、`WitnessHardState` 等类型，以及 `Ready.witness_messages` 字段。这些可能导致 CSE 中的 match 语句缺少分支或 Ready 处理需要适配。

## What to Implement

### Step 1: 切换依赖
修改 CSE 根 `Cargo.toml` 的 `[patch.crates-io]` 部分：
- 将 `raft` 从 `{ git = "https://github.com/tikv/raft-rs", branch = "master" }` 改为 `{ path = "/Users/genius/project/raft-rs" }`
- 将 `raft-proto` 从 `{ git = "https://github.com/tikv/raft-rs", branch = "master" }` 改为 `{ path = "/Users/genius/project/raft-rs/proto" }`

保留 `# TODO: remove this when new raft-rs is published.` 注释（更新为说明这是 Extended Raft 版本）。

### Step 2: 编译修复
运行 `cargo build -p rfstore` 并修复所有编译错误。可能的修复点：

- `components/rfstore/src/store/store_fsm.rs` ~line 2880: `ConfChangeType` match 可能缺少 `AddWitness` 分支 — 暂时添加占位分支（返回 error 或忽略），Phase 2 再实现完整逻辑
- `components/rfstore/src/store/apply.rs` ~line 3007: 同上，`ConfChangeType` match 可能缺少 `AddWitness` 分支
- `components/rfstore/src/store/peer_fsm.rs` 或 `peer.rs`: 如果 `Ready` 结构体新增了 `witness_messages` 字段，可能需要在解构时处理
- 任何其他因 raft-rs API 变更导致的编译错误

**重要**：对于 `AddWitness` ConfChangeType 分支，Phase 0 只需要让它编译通过（返回 "not implemented" 错误或 panic with "unimplemented"），不需要实现实际逻辑。实际逻辑在 Phase 2 实现。

### Step 3: 验证编译
- `cargo build -p rfstore` 必须通过
- `make build` 必须通过（如果时间允许）

### Step 4: 运行 rfstore 测试
- `cargo test -p rfstore` 必须无回归

## Files to Modify
- `Cargo.toml` — 依赖切换（确定）
- 编译修复文件（由编译错误决定）— 可能包括：
  - `components/rfstore/src/store/store_fsm.rs`
  - `components/rfstore/src/store/apply.rs`
  - `components/rfstore/src/store/peer_fsm.rs`
  - `components/rfstore/src/store/peer.rs`

## Verification
1. `grep -n "raft.*path" Cargo.toml` — 确认依赖指向扩展版
2. `cargo build -p rfstore` — 编译通过
3. `cargo test -p rfstore` — 测试无回归

## Rules
1. READ BEFORE WRITE — 先 grep/read 确认实际编译错误再修复
2. BUILD MUST PASS — 编译必须通过
3. 不修改 raft-rs 源码
4. 对 AddWitness 只做占位处理，不实现逻辑
5. 保持现有代码风格和模式
6. Output `DONE: <file list>` when complete