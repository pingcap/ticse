# CSE 2F1A 方案设计（外部仲裁模式）

## 目标

将 Raft 副本数从 3 降到 2，通过外部仲裁节点（Arbiter）保证故障时 RPO=0 并恢复服务。
**不改 raft-rs**，利用已有 unsafe recovery 机制。

## 架构

```
正常态: {F1(Leader), F2}  quorum=2，强同步
         Arbiter = PD 内部逻辑（不存 log，不存数据，不是 Raft 成员）

F1 故障:
  PD 检测 store down（心跳超时）
  → PD 触发 unsafe recovery（ForceLeader + DemoteFailedVoters）
  → F2 强制成为单节点 Leader，恢复写入
  → RPO = 0（因为 F1+F2 之前是强同步的）

F1 恢复:
  PD 调度补副本（add learner → promote → voter）
  {F2} → {F2, F1}，恢复 2 副本
```

## 防脑裂

PD 是唯一的仲裁源：
- ForceLeader 命令只发给存活的 store
- PD 通过自身 etcd raft 保证只有一个 leader
- F1 恢复后 PD 标记其为 Down，F1 无法获得 leader 授权

## Phase 1 — 离线仲裁（零代码改动）

用已有的 `cse-ctl unsafe-recover` + 外部脚本：

```
仲裁脚本（部署在 PD 所在机器）:
  1. 定期检测 store 心跳状态（通过 PD API）
  2. store down 超过阈值（如 30s）
  3. fencing：停掉故障节点进程
  4. 在存活节点执行: cse-ctl unsafe-recover --remove-stores <id> --commit
  5. 重启存活节点
  6. 清除故障节点数据，重新启动，PD 自动补副本
```

代码改动：零。全部用已有工具。
代价：需重启存活节点，中断约 10-30 秒。

## Phase 2 — 在线仲裁（移植 ForceLeader）

把 raftstore 中已有的 unsafe recovery 机制移植到 rfstore。
核心：**不改 raft-rs，只用它的公共 API**。

### 原理

ForceLeader 通过给死掉的节点**伪造选票**，注入 raft-rs 的 `step()` 函数，
让它"合法"地赢得选举。raft-rs 内部完全不知道这是伪造的。

```rust
// raftstore/src/store/fsm/peer.rs:on_enter_force_leader()
fn on_enter_force_leader(&mut self) {
    for peer_id in peer_ids {
        if failed_stores.contains(&store_id) {
            let mut msg = raft::eraftpb::Message::new();
            msg.msg_type = MessageType::MsgRequestVoteResponse;
            msg.reject = false;      // 假装投了我
            msg.term = self.fsm.peer.term();
            msg.from = peer_id;
            msg.to = self.fsm.peer.peer_id();
            self.fsm.peer.raft_group.step(msg).unwrap();  // 注入 raft-rs
        }
    }
    assert!(self.fsm.peer.is_leader());  // 收到所有投票，自然成为 leader
    self.fsm.peer.raft_group.raft.set_check_quorum(false);  // 关闭 quorum 检查
}
```

成为 ForceLeader 后，可以执行 DemoteFailedVoters（强制 conf change 移除死节点）。

### 需要移植的代码（全部从 raftstore 抄过来）

| 文件 | 改动 | 代码量 | 估计 |
|------|------|--------|------|
| `rfstore/peer.rs` | 加 `force_leader` 和 `unsafe_recovery_state` 字段 | ~100 行 | 1 天 |
| `rfstore/peer.rs` | `maybe_force_forward_commit_index()` | ~20 行 | 0.5 天 |
| `rfstore/fsm/peer.rs` 或 `peer_worker.rs` | 4 个消息处理 | ~300 行 | 2-3 天 |
| `rfstore/apply.rs` | DemoteFailedVoters 的 apply 逻辑 | ~50 行 | 1 天 |
| PD `cluster.go` | 自动检测 2 副本 quorum 丢失 + 触发 recovery | ~100 行 | 2 天 |
| PD `unsafe_recovery_controller.go` | 适配 2 副本场景的 plan 生成 | ~50 行 | 1 天 |
| 测试 | | | 3-5 天 |
| **总计** | | **~620 行** | **~2-3 周** |

### 消息清单

```
EnterForceLeaderState { syncer, failed_stores }
  → 伪造选票，绕过 quorum 成为 leader

UnsafeRecoveryDemoteFailedVoters { syncer, failed_voters }
  → 强制 conf change，移除失败 peer

ExitForceLeaderState
  → 恢复正常 Raft 状态（set_check_quorum(true), pre_vote=true）

UnsafeRecoveryWaitApply { syncer, target_index }
  → 等待已 log 的 entry 全部 apply
```

## 与业界方案对比

| 维度 | CSE 方案 (Phase 2) | OceanBase 2F1A | TDengine 2F1A | TDSQL 花瓶 |
|------|:---:|:---:|:---:|:---:|
| 共识协议 | Raft | Paxos 变体 | Raft + 外部 | 强同步 + 选举 |
| Arbiter 存 log | ❌ | ❌ | ❌ | ❌ |
| Arbiter 存数据 | ❌ | ❌ | ❌ | ❌ |
| Arbiter 是 Raft 成员 | ❌ 外部 | ✅ 特殊成员 | ❌ 外部 | ❌ 外部 |
| F1 故障自动恢复 | ✅ | ✅ (~5s) | 半自动 | ✅ |
| RPO | 0 | 0 | 0（已同步时） | 0 |
| 需改共识库 | ❌ | ✅ | ❌ | N/A |

## 风险

1. **恢复中断时间较长**（10-30s Phase 1，~5s Phase 2）vs 3 副本的 ~3-5s
2. **降级窗口期数据无冗余**：F2 单节点期间，如果 F2 也挂了，丢数据
3. **fencing 可靠性**：Phase 1 依赖正确停掉 F1，否则脑裂

## 参考代码位置

```
raftstore 中 ForceLeader 实现:
  components/raftstore/src/store/peer.rs:498         ForceLeaderState 枚举
  components/raftstore/src/store/peer.rs:905         force_leader 字段
  components/raftstore/src/store/fsm/peer.rs:1431    消息处理入口
  components/raftstore/src/store/fsm/peer.rs:1461    on_enter_pre_force_leader
  components/raftstore/src/store/fsm/peer.rs:1612    on_enter_force_leader（伪造选票）
  components/raftstore/src/store/peer.rs:3176        force_forward_commit_index

PD 中 unsafe recovery:
  pkg/unsaferecovery/unsafe_recovery_controller.go    完整的状态机
  server/cluster/cluster.go:1025                      HandleStoreHeartbeat 入口

CSE 已有离线工具:
  cmd/cse-ctl/src/unsafe_recover.rs                   离线 unsafe recover
```