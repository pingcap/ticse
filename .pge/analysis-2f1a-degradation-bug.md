# 2F1A 降级机制失效根因分析

## 结论：单一根因导致两个问题

**两个现象（change_replication_set 未触发 + witness 消息路由到 store_id=0）有同一个根因：**

### 根因：`conf_state_from_region()` 未设置 `ConfState.witness` 字段

`conf_state_from_region()` (位于 `components/raftstore/src/store/util.rs:741`) 负责从 Region 的 peer 列表构建 raft-rs 的 `ConfState`。它正确处理了 voters、learners、joint config，但**完全没有设置 `witness` 和 `witness_outgoing` 字段**。

```rust
// util.rs:741 — 当前代码（有 BUG）
pub fn conf_state_from_region(region: &metapb::Region) -> ConfState {
    let mut conf_state = ConfState::default();
    for p in region.get_peers() {
        match p.get_role() {
            PeerRole::Voter => {
                conf_state.mut_voters().push(p.get_id());
                conf_state.mut_voters_outgoing().push(p.get_id());
            }
            // ... learners, IncomingVoter, DemotingVoter ...
        }
        // ❌ 完全没有检查 p.get_is_witness() 来设置 conf_state.witness
    }
    conf_state  // witness=0, witness_outgoing=0
}
```

raft-rs 的 `ConfState` 有 `witness: u64` 和 `witness_outgoing: u64` 字段（proto 定义在 `eraftpb.proto:142-147`）。当这两个字段为 0 时，raft-rs 认为没有 witness。

### 影响链路

这个函数在**两个关键路径**被调用：

#### 路径 1：Peer 初始化 / 恢复

```
PeerStorage::initial_state()
  → conf_state_from_region(region)     // witness=0!
  → RawNode::new() 用这个 ConfState 初始化
  → ProgressTracker.conf.witnesses = [0, 0]
```

当一个 region 通过 snapshot 恢复或首次创建时，raft-rs 的 `ProgressTracker` 永远不知道有 witness 存在。

#### 路径 2：Snapshot 的 ConfState

```
PeerStorage::snapshot()
  → conf_state_from_region(region)     // witness=0!
  → snapshot metadata 的 ConfState.witness = 0
```

Follower 通过 snapshot 恢复时也会丢失 witness 信息。

### 为什么 `change_replication_set` 从未被触发？

完整调用链：

```
tick() (每 election_timeout 一次)
  → MsgCheckQuorum
  → step_leader()
    → if self.has_witness() {           // ← 检查 witnesses[0]!=0 || witnesses[1]!=0
        maybe_start_new_subterm(false, false)
          → change_replication_set()    // ← 永远到达不了
      }
```

`has_witness()` (raft.rs:1099) 检查 `self.prs.conf().witnesses[0] != 0 || self.prs.conf().witnesses[1] != 0`。由于 `conf_state_from_region` 返回的 witness 字段始终为 0，raft-rs 在 `apply_conf()` 后的 `Configuration.witnesses` 数组也始终是 `[0, 0]`（除非通过 `apply_conf_change` 即时生效路径）。

**但是**，即使 `apply_conf_change(AddWitness)` 在运行时正确设置了 witnesses（通过 `Changer::make_witness`），下一次 snapshot 恢复或 peer 重启时，`initial_state()` 会调用 `conf_state_from_region()`，witnesses 又被清零。

而且，CSE 的 raft-rs 在 `apply_conf_change` 后调用 `post_conf_change()` → `to_conf_state()` 正确输出了 witness，但这个 ConfState **没有被持久化回 Region**。CSE 的 `on_change_peer` 在 `apply_conf_change` 之后调用 `update_region()`，但 `update_region` 用的是 `region_apply_conf_change` 生成的 region（它正确设置了 `is_witness=true`），不包含 raft-rs 的 ConfState。

### 为什么 witness 消息路由到 store_id=0？

当 raft-rs **不知道**某 peer 是 witness 时（`Progress.is_witness = false`）：

1. `maybe_send_append()` 不会跳过该 peer（正常代码 `if pr.is_witness { skip }` 不触发）
2. `bcast_heartbeat_with_ctx()` 走普通 gRPC 路径而非 witness_msgs
3. 消息进入 `ready.messages` 而非 `ready.witness_messages`
4. CSE 的 `build_raft_message()` 从 peer cache 找到 witness peer（store_id=0）
5. 消息通过 Transport 发送 → `get_store(0)` → PD 报错 "invalid store ID 0"

**日志中 `store_id=0 错误 = 991 次` 完美印证了这一点**：raft-rs 把 witness peer 当作普通 voter 处理，持续向它发送 append/heartbeat。

### 为什么 witness 投票能生效但 commit 失败？

日志显示 `approvals=2` 说明 witness 投票成功了。这是因为：
- `handle_witness_messages()` 在 CSE 侧正确处理了来自 `ready.witness_messages` 的 vote 请求
- 但这只发生在 **candidate 发起选举时** —— campaign 路径有独立的 witness vote 逻辑

然而，选举成功后 new leader 调用 `become_leader()` → `has_witness()` 返回 false → 不调用 `reset_replication_set()` → replication set 没有正确初始化 → `maybe_commit()` 中的 shortcut replication 逻辑不生效 → leader 无法通过 witness 达成 commit。

---

## 修复方案

### 修复 1：`conf_state_from_region()` 设置 witness 字段

**文件**：`components/raftstore/src/store/util.rs:741`

```rust
pub fn conf_state_from_region(region: &metapb::Region) -> ConfState {
    let mut conf_state = ConfState::default();
    let mut in_joint = false;
    for p in region.get_peers() {
        match p.get_role() {
            PeerRole::Voter => {
                conf_state.mut_voters().push(p.get_id());
                conf_state.mut_voters_outgoing().push(p.get_id());
                // Extended Raft: track witness voter.
                if p.get_is_witness() {
                    conf_state.witness = p.get_id();
                }
            }
            PeerRole::Learner => conf_state.mut_learners().push(p.get_id()),
            role => {
                in_joint = true;
                match role {
                    PeerRole::IncomingVoter => {
                        conf_state.mut_voters().push(p.get_id());
                        if p.get_is_witness() {
                            conf_state.witness = p.get_id();
                        }
                    }
                    PeerRole::DemotingVoter => {
                        conf_state.mut_voters_outgoing().push(p.get_id());
                        conf_state.mut_learners_next().push(p.get_id());
                        if p.get_is_witness() {
                            conf_state.witness_outgoing = p.get_id();
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }
    }
    if !in_joint {
        conf_state.mut_voters_outgoing().clear();
    }
    conf_state
}
```

这一个修复同时解决两个问题：
- ✅ `has_witness()` 将正确返回 true → `change_replication_set()` 会被触发
- ✅ raft-rs 正确设置 `Progress.is_witness = true` → `maybe_send_append()` 跳过 witness → 消息不再走 store_id=0 路径

### 修复 2（验证项）：`apply_conf_change` 路径在运行时已正确

当 CSE 调用 `raft_group.apply_conf_change(&cp.conf_change)` 时，如果 `cp.conf_change` 的 changes 包含 `ConfChangeType::AddWitness`，raft-rs 的 `Changer::make_witness` 会正确设置 `cfg.witnesses[0] = id`。

**但需要验证**：CSE 从 PD 收到的 ChangePeer 指令是否确实将 change_type 设置为 `AddWitness`（而非 `AddNode`）。如果 PD 发的是 `AddNode`（即使 peer 有 `is_witness=true`），`Changer` 走的是 `make_voter` 而非 `make_witness`，witnesses 数组不会被设置。

### 修复 3（持久化保障）：snapshot 恢复后 witness 状态正确

修复 1 已经覆盖了这个路径，因为 `PeerStorage::snapshot()` 和 `initial_state()` 都调用 `conf_state_from_region()`。

---

## 修复后的完整工作流

1. **PD 下发 AddWitness** → CSE 调用 `apply_conf_change` → raft-rs `make_witness()` 设置 `cfg.witnesses[0] = witness_peer_id`
2. **Peer 重启 / snapshot 恢复** → `initial_state()` → `conf_state_from_region()` → **现在正确设置** `conf_state.witness = witness_peer_id` → raft-rs 恢复后 `has_witness() = true`
3. **Leader tick** → `MsgCheckQuorum` → `has_witness() = true` → `maybe_start_new_subterm(false, false)` → `change_replication_set()` → 检测 inactive voter → 调整 replication set → subterm 递增
4. **消息路由** → `maybe_send_append()` 检测 `pr.is_witness = true` → 跳过 → 消息进入 `ready.witness_messages`（非 `ready.messages`）→ CSE 的 `handle_witness_messages()` 本地处理
5. **降级 commit** → `maybe_commit()` 检测 `one_less_than_quorum_in_replication_set()` → `send_append_to_witness()` → witness 本地处理 → shortcut replication → commit 成功