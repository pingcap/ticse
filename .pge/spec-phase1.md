# Spec: 2F1A Phase 1 — Witness gRPC 通信 + 基础集成

## Goal
扩展 CSE 的 RaftMessage proto 支持 WitnessMessage，leader 能从 Ready 中提取 witness_messages 并通过 gRPC Transport 发送给 witness 节点，witness 侧 PeerFsm 能内联处理 WitnessMessage。可独立编译测试。

## Background — 代码路径

### 发送侧（Leader → Witness）
1. `peer.rs:handle_raft_ready()` — 从 `self.raft_group.ready()` 获取 Ready
2. `ready.take_messages()` → `build_raft_messages()` → `build_raft_message()` — 将 eraftpb::Message 包装成 RaftMessage，通过 Transport 发送
3. **新增**: `ready.take_witness_messages()` → 需要类似地包装成 RaftMessage 并发送

### 接收侧（Witness 节点）
1. `store_fsm.rs:on_raft_message()` — 收到 RaftMessage 后路由
2. 目前：检查 epoch、创建 peer（如需）、最终投递给 peer_fsm 的 step()
3. **新增**: 检查 RaftMessage 是否包含 witness_msg，如果是则路由到 witness 处理逻辑

### Proto 扩展
- kvproto `RaftMessage` 目前有 12 个字段（field 1-12）
- 需要：添加 `eraftpb.WitnessMessage witness_msg = 13;`
- raft-rs 的 `eraftpb.WitnessMessage` 已定义在 raft-rs proto 中

### Transport
- `transport.rs` 的 `Transport::send(RaftMessage)` 是已有接口
- Witness 消息复用同一 Transport 接口，不需要新通道

## Acceptance Criteria

### L1 — Structural
- [ ] kvproto RaftMessage 新增 `witness_msg` 字段 (field 13) — Verify: grep raft_serverpb.proto 或生成的 Rust 代码
- [ ] CSE Cargo.toml 指向支持 witness_msg 的 kvproto — Verify: grep Cargo.toml
- [ ] rfstore 编译通过 — Verify: `cargo check -p rfstore` exits 0
- [ ] `handle_raft_ready` 中提取 witness_messages — Verify: grep "witness_messages\|take_witness_messages" in peer.rs

### L2 — Behavioral
- [ ] Leader 能从 Ready 提取 witness_messages 并包装成 RaftMessage 发送 — Verify: read peer.rs, witness_messages 被 take 并通过 Transport send
- [ ] Witness 侧 on_raft_message 能检测并路由 WitnessMessage — Verify: read store_fsm.rs, has_witness_msg 检查存在
- [ ] 非 witness 的 RaftMessage 不受影响（现有路径无回归）— Verify: cargo check + 现有逻辑未被修改
- [ ] WitnessMessage 被正确地从 RaftMessage 中提取并传递给 raft-rs 的 step — Verify: read routing code

## Constraints
- kvproto 是 git 依赖（github.com/pingcap/kvproto），需要改为本地路径或 fork
- 如果无法修改 kvproto（因为是外部依赖），可以在 rfstore 内部用 RaftMessage.extra_ctx 字段序列化 WitnessMessage 作为替代方案
- 不实现 witness 逻辑本身（Witness::process 等），只做消息提取+传输+路由
- 不实现 WitnessStorage（Phase 2）
- 保持现有 Transport 接口不变

## Out of Scope
- Witness::process() 逻辑实现（Phase 2）
- WitnessStorage（Phase 2）
- ConfChange AddWitness 完整实现（Phase 2）
- PD 调度（Phase 3）

## Implementation Strategy

### 方案选择：kvproto 修改 vs rfstore 内部处理

**优先方案**：修改 kvproto 的 raft_serverpb.proto，添加 `eraftpb.WitnessMessage witness_msg = 13;`
- 需要将 kvproto 改为本地路径依赖（`~/project/kvproto`）
- kvproto 已经被 git checkout 到本地

**备选方案**（如果 proto 修改太复杂）：使用 RaftMessage 现有字段
- RaftMessage.message (eraftpb.Message) 可以承载 witness 相关信息
- 但 WitnessMessage 是独立类型，不能直接放进 eraftpb.Message
- 可以序列化到 extra_ctx bytes 字段
- 这种方案不够干净，但可以避免修改 kvproto

### 发送侧实现
在 `handle_raft_ready()` 中，在处理 `ready.take_messages()` 之后：
```rust
let witness_msgs = ready.take_witness_messages();
if !witness_msgs.is_empty() {
    let witness_raft_msgs = self.build_witness_raft_messages(ctx, witness_msgs);
    self.send_raft_messages(ctx, witness_raft_msgs);
}
```

新建 `build_witness_raft_message()` 方法，将 WitnessMessage 包装成 RaftMessage：
- 设置 from_peer、to_peer、region_id、region_epoch
- 将 WitnessMessage 放入新的 witness_msg 字段

### 接收侧实现
在 `on_raft_message()` 中，在现有的 check_msg 之前或之后：
```rust
if msg.has_witness_msg() {
    // Route to witness processing (Phase 2 will implement Witness::process)
    // For now, just log and return
    return;
}
```

## File Impact
- `kvproto/proto/raft_serverpb.proto` — 新增 witness_msg 字段（或 Cargo.toml 指向本地 kvproto）
- `Cargo.toml` — kvproto 依赖切换
- `components/rfstore/src/store/peer.rs` — handle_raft_ready 提取 witness_messages + build_witness_raft_message
- `components/rfstore/src/store/store_fsm.rs` — on_raft_message 路由 witness_msg
- 可能的编译修复