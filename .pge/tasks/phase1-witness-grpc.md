## Task: Phase 1 — Witness gRPC 通信基础集成

## Context
CSE 使用 raft-rs（Extended Raft 版本）和 kvproto 作为依赖。raft-rs 的 `Ready` 结构体新增了 `witness_messages: Vec<WitnessMessage>` 字段和 `take_witness_messages()` 方法。现在需要：

1. 扩展 kvproto 的 RaftMessage proto，添加 witness_msg 字段
2. 在发送侧（leader）从 Ready 提取 witness_messages，包装成 RaftMessage 通过 Transport 发送
3. 在接收侧（witness）的 on_raft_message 中检测并路由 WitnessMessage

### 关键代码路径

**发送侧** (`components/rfstore/src/store/peer.rs`):
- `handle_raft_ready()` ~line 1918: 获取 Ready，处理 messages/persisted_messages
- `build_raft_messages()` ~line 1192: 将 `Vec<eraftpb::Message>` 转为 `Vec<RaftMessage>`
- `build_raft_message()` ~line 1153: 将单个 `eraftpb::Message` 包装成 `RaftMessage`
- `send_raft_messages()` ~line 1051: 通过 Transport 发送
- `prepare_raft_message()` ~line 1882: 创建基础 RaftMessage（设置 region_id, epoch, from_peer）

**接收侧** (`components/rfstore/src/store/store_fsm.rs`):
- `on_raft_message()` ~line 2374: 收到 RaftMessage 后的处理入口

**Transport** (`components/rfstore/src/store/transport.rs`):
- `Transport::send(RaftMessage)` — 接口不变，witness 消息复用

## What to Implement

### Step 1: 修改 kvproto proto

修改 `/Users/genius/project/kvproto/proto/raft_serverpb.proto`，在 RaftMessage message 中添加：

```protobuf
message RaftMessage {
    // ... existing fields 1-12 ...
    disk_usage.DiskUsage disk_usage = 12;
    // Witness message for Extended Raft (leader/candidate ↔ witness).
    // Present only when this RaftMessage carries a witness-related message.
    eraftpb.WitnessMessage witness_msg = 13;
}
```

### Step 2: 切换 kvproto 依赖到本地路径

修改 CSE 根 `Cargo.toml`：
- 将 `kvproto = { git = "https://github.com/pingcap/kvproto.git" }` 改为 `kvproto = { path = "/Users/genius/project/kvproto" }`（在 `[patch.'https://github.com/pingcap/kvproto']` 或 `[patch.crates-io]` 中设置）
- 注意：kvproto 在 workspace dependencies 中定义为 `kvproto = { workspace = true }`，在 `[workspace.dependencies]` 中有 `kvproto = { git = "https://github.com/pingcap/kvproto.git" }`，需要修改 `[patch]` 部分

实际做法：取消注释 `[patch.'https://github.com/pingcap/kvproto']` 并设置为本地路径：
```toml
[patch.'https://github.com/pingcap/kvproto']
kvproto = { path = "/Users/genius/project/kvproto" }
```

### Step 3: 发送侧 — 提取 witness_messages

在 `peer.rs` 的 `handle_raft_ready()` 方法中，在 `ready.take_persisted_messages()` 之后、`ctx.persist_readies.push()` 之前，添加 witness_messages 处理：

```rust
// Extract and send witness messages (Extended Raft).
let witness_msgs = ready.take_witness_messages();
if !witness_msgs.is_empty() {
    let witness_raft_msgs = self.build_witness_raft_messages(ctx, witness_msgs);
    self.send_raft_messages(ctx, witness_raft_msgs);
}
```

添加新方法 `build_witness_raft_messages()` 和 `build_witness_raft_message()`：

```rust
pub fn build_witness_raft_messages(
    &mut self,
    ctx: &RaftContext,
    msgs: Vec<eraftpb::WitnessMessage>,
) -> Vec<RaftMessage> {
    let mut raft_msgs = Vec::with_capacity(msgs.len());
    for msg in msgs {
        if let Some(m) = self.build_witness_raft_message(msg) {
            raft_msgs.push(m);
        }
    }
    raft_msgs
}

fn build_witness_raft_message(&self, msg: eraftpb::WitnessMessage) -> Option<RaftMessage> {
    let mut send_msg = self.prepare_raft_message();

    let to_peer = match self.get_peer_from_cache(msg.get_to()) {
        Some(p) => p,
        None => {
            warn!(
                "failed to look up witness recipient peer";
                "tag" => self.tag(),
                "peer_id" => self.peer.get_id(),
                "to_peer" => msg.get_to(),
            );
            return None;
        }
    };

    send_msg.set_to_peer(to_peer);
    send_msg.set_witness_msg(msg);
    Some(send_msg)
}
```

### Step 4: 接收侧 — 路由 WitnessMessage

在 `store_fsm.rs` 的 `on_raft_message()` 方法开头（在 black_list 检查之后、check_msg 之前或之后），添加 WitnessMessage 检测：

```rust
// Witness messages are routed to witness processing (Phase 2).
// For now, just log and return.
if msg.has_witness_msg() {
    debug!(
        "received witness message";
        "region_id" => msg.get_region_id(),
        "from_peer" => msg.get_from_peer().get_id(),
        "to_peer" => msg.get_to_peer().get_id(),
    );
    // TODO(Phase 2): Route to Witness::process()
    return;
}
```

### Step 5: 验证编译

运行 `cargo check -p rfstore` 确保编译通过。

## Files to Modify
1. `/Users/genius/project/kvproto/proto/raft_serverpb.proto` — 新增 witness_msg = 13
2. `/Users/genius/project/cloud-storage-engine/Cargo.toml` — kvproto patch 到本地路径
3. `/Users/genius/project/cloud-storage-engine/components/rfstore/src/store/peer.rs` — witness_messages 提取+发送
4. `/Users/genius/project/cloud-storage-engine/components/rfstore/src/store/store_fsm.rs` — witness_msg 路由

## Verification
1. `cargo check -p rfstore` — 编译通过
2. `grep "witness_msg" kvproto/proto/raft_serverpb.proto` — 字段已添加
3. `grep "witness_messages\|take_witness_messages" components/rfstore/src/store/peer.rs` — 发送侧已实现
4. `grep "has_witness_msg" components/rfstore/src/store/store_fsm.rs` — 接收侧已实现

## Rules
1. READ BEFORE WRITE — 先 grep/read 确认 API 存在再使用
2. BUILD MUST PASS — cargo check -p rfstore 必须通过
3. 保持现有代码风格和模式（参考 build_raft_message 的实现风格）
4. WitnessMessage 路由到 on_raft_message 后只是 log + return，不实现实际处理逻辑（Phase 2）
5. 运行 `cargo hakari generate` 更新 workspace-hack
6. Output `DONE: <file list>` when complete