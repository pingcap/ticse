# Raft 共识流程

> CSE 中 Raft 共识的完整流程：从 propose 到 commit 到 apply。
> 基于 RfStore + RfEngine 实现。

## 全局视图

```
┌─────────────────────────────────────────────────────────────┐
│                      Raft 共识流程                           │
│                                                             │
│  Client Write                                               │
│      │                                                      │
│      ▼                                                      │
│  ┌─────────┐    ┌──────────┐    ┌──────────┐              │
│  │ Propose  │───►│  Ready   │───►│ Persist  │              │
│  │ (Leader) │    │ (构建WB) │    │ (WAL)    │              │
│  └─────────┘    └──────────┘    └─────┬────┘              │
│                                       │                     │
│                         ┌─────────────┼────────────┐       │
│                         ▼             ▼            ▼       │
│                    ┌─────────┐  ┌─────────┐  ┌─────────┐  │
│                    │ Leader  │  │Follower1│  │Follower2│  │
│                    │persisted│  │persisted│  │persisted│  │
│                    └────┬────┘  └────┬────┘  └────┬────┘  │
│                         │            │             │        │
│                         ◄─── AppendResponse ──────┘        │
│                         │                                   │
│                         ▼ 多数持久化 = committed             │
│                    ┌──────────┐                             │
│                    │  Apply   │                             │
│                    │ (所有副本)│                             │
│                    └──────────┘                             │
└─────────────────────────────────────────────────────────────┘
```

## 核心角色

### RaftWorker（Raft 线程）

每个 Region 的 Peer 都在 RaftWorker 中运行。RaftWorker 驱动所有 Peer 的 tick 和消息处理。

```
RaftWorker 循环:
  while running {
    1. 接收 PeerMsg / StoreMsg
    2. 分发到对应 Peer 的 PeerFsm
    3. 处理 tick / message / persisted / apply_result
  }
```

### IoWorker（I/O 线程）

独立线程负责 WAL 持久化，避免阻塞 RaftWorker。

```
IoWorker 循环:
  while running {
    1. 从 channel 接收 IoTask
    2. 批量合并多个 Peer 的 WriteBatch
    3. RfEngine.write(wb) + fsync
    4. 发送 Persisted 消息回各 Peer
  }
```

### ApplyWorker（Apply 线程）

独立线程负责将已 committed 的日志应用到 KvEngine。

```
ApplyWorker 循环:
  while running {
    1. 接收 committed entries
    2. 遍历 entries，解码命令
    3. 应用到 KvEngine（写入/删除/ChangeSet）
    4. 发送 ApplyResult 回 RaftWorker
  }
```

## 详细流程

### Step 1: Propose

**路径**：`rfstore/store/peer_fsm.rs::on_raft_command()`

```
RaftCmdRequest 到达 RaftWorker
  │
  ▼
pre_propose(cmd)
  ├─► 检查 Region epoch（防止过期请求）
  ├─► 检查 Peer 是否是 Leader
  └─► 检查 Peer 是否 initialized
  │
  ▼
peer.propose(data)
  ├─► raft_group.propose(data)
  │     └─► entry 暂存到 raft-rs 的 pending 状态
  └─► 设置 proposed_cb → 通知 RaftKv "已 propose"
```

### Step 2: Ready 处理

**路径**：`rfstore/store/peer_fsm.rs::on_raft_ready()`

RaftWorker 在处理完所有消息后，调用 `on_raft_ready()`：

```
peer.raft_group.ready()
  │
  ▼ Ready { entries, snapshots, hard_state, messages, ... }
  │
  ├─► 处理 committed entries:
  │     └─► 发送到 ApplyWorker
  │
  ├─► 构建 IoTask:
  │     ├─► 收集所有未持久化的 entries
  │     ├─► 收集 hard_state 更新
  │     ├─► 收集 peer state 更新
  │     └─► 构建 WriteBatch
  │
  ├─► 发送 follower messages:
  │     └─► Transport → RaftClient → gRPC → 其他 Store
  │
  └─► 发送 IoTask 给 IoWorker
```

### Step 3: WAL 持久化

**路径**：`rfstore/store/peer_worker.rs::IoWorker`

```
IoWorker 收到 IoTask
  │
  ▼
RfEngine::write(wb)
  │
  ├─► 遍历 WriteBatch.peer_batches
  │     ├─► 每个 PeerBatch: entries + state + truncate
  │     └─► 追加到 WAL buffer
  │
  ├─► 如果 WAL buffer >= target_file_size → rotation
  │     ├─► 创建新 WAL 文件
  │     └─► 更新 Manifest (ChangeSet)
  │
  ├─► fsync (确保数据落盘)
  │
  └─► 发送 PeerMsg::Persisted { peer_id, ... }
        └─► 发送到 RaftWorker 的 channel
```

**WAL 双写**：
```
Sync WAL (主):       sync-wal/xxx.wal     ← fsync 等待
Secondary WAL:       wal-secondary/xxx.wal ← 异步写入
```

### Step 4: Persisted 处理

**路径**：`rfstore/store/peer_fsm.rs::on_persisted()`

```
PeerMsg::Persisted 到达 RaftWorker
  │
  ▼
PeerMsgHandler::on_persisted(persist_res)
  │
  ├─► 更新 last_persist_index
  ├─► 推进 raft 状态 (raft_group.advance())
  │
  ├─► 如果是 Leader:
  │     ├─► 检查是否有新的 committed entries
  │     └─► 如果有 → 发送给 ApplyWorker
  │
  └─► 如果是 Follower:
        └─► 发送 AppendResponse 给 Leader
              └─► Leader 收到多数 Response → commit
```

### Step 5: Commit 推进

```
Leader 收到多数 AppendResponse:
  │
  ▼
raft_group 内部推进 commit_index
  │
  ▼
下次 ready() 时:
  ├─► committed_entries 包含新 committed 的 entries
  └─► 发送给 ApplyWorker
```

### Step 6: Apply

**路径**：`rfstore/store/apply.rs`

```
ApplyWorker 收到 committed entries
  │
  ▼
Applier::handle_apply_msg()
  │
  ├─► 遍历 entries:
  │
  │   ├─► RaftCmdRequest (普通 KV 写入):
  │   │     ├─► 解码 Request { Put/Delete/... }
  │   │     ├─► 调用 KvEngine write
  │   │     └─► 更新 apply_state (apply_index)
  │
  │   ├─► CustomRequest (ChangeSet):
  │   │     ├─► KvEngine::prepare_change_set()
  │   │     ├─► Flush: 下载 SSTable → 注册到 shard
  │   │     ├─► Compaction: 替换 SSTable 集合
  │   │     └─► Ingest: 加载外部 SSTable
  │   │
  │   └─► Admin Request (ConfChange/Split/Merge):
  │         └─► Region 管理操作
  │
  └─► 发送 MsgApplyResult 回 RaftWorker
```

**Apply 完成后**：
```
PeerMsgHandler::on_apply_result(res)
  │
  ├─► 更新 apply_state
  ├─► 更新 truncated_state (GC 已 apply 的日志)
  ├─► 执行 on_applied callback → 通知客户端
  └─► retry_pending_reads (如果有等待的读请求)
```

## Leader 选举

```
Peer 启动 / 选举超时
  │
  ▼
peer.need_campaign = true
  │
  ▼ 下次 tick
peer.raft_group.campaign()
  │
  ▼
发送 MsgRequestVote 给所有 peers
  │
  ▼
收到多数 MsgRequestVoteResponse → 成为 Leader
  │
  ▼
on_role_change(RoleChange::Leader)
  ├─► 启动死锁检测（如果是 lock manager leader）
  ├─► 开始发送 heartbeats
  └─► 通知 PD（region heartbeat）
```

## 日志 GC

```
定时 tick (raft_log_gc_tick_interval)
  │
  ▼
检查 applied_index - truncated_index > threshold
  │
  ▼
如果需要 GC:
  ├─► 构建truncate请求
  ├─► 通过 Raft 提交
  └─► Apply 时更新 truncated_state
        └─► RfEngine 可 compaction 对应的 WAL 段
```

## 参考交叉

- [[rfstore]] — RfStore 完整子系统
- [[rfengine]] — RfEngine WAL 持久化
- [[kvengine]] — KvEngine Apply 目标
- [[write-request]] — 写请求中的 Raft 路径