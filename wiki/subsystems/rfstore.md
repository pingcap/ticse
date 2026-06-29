# RfStore — Raft 存储层

> RfStore 是 CSE 的自定义 Raft 存储层，替代标准 TiKV 的 raftstore 组件。
> 负责 Peer 生命周期管理、Raft 状态机驱动、日志 apply、快照等。

## 概述

RfStore 实现了一个基于 Multi-Raft 的状态机系统。每个 Region 对应一个 Peer，Peer 通过 FSM（有限状态机）驱动。核心设计是 **RaftWorker + IoWorker + ApplyWorker** 三线程模型：

- **RaftWorker**：驱动 Raft 状态机 tick、处理 propose、推进 committed index
- **IoWorker**：异步持久化 Raft 日志到 RfEngine
- **ApplyWorker**：将已提交的 Raft 日志应用到 KvEngine

## 核心数据结构

### Peer（`store/peer.rs`）

Peer 是 Region 在本地的代表，封装了 Raft 原始状态：

| 字段/方法 | 职责 |
|-----------|------|
| `raft_group` | raft-rs RawNode，驱动 Raft 协议 |
| `shard_meta` | KvEngine Shard 元数据（版本、序列号） |
| `raft_state` | Raft 状态（hard_state、last_preprocessed_index） |
| `propose()` | 提交 Raft propose |
| `update_meta_on_version_change()` | Region 版本变更时更新元数据 |

### PeerFsm（`store/peer_fsm.rs`）

Peer 的 FSM 包装，处理所有 Peer 消息：

| 消息类型 | 处理 |
|----------|------|
| `PeerMsg::RaftMessage` | 收到 Raft 消息（Append/Vote/Snapshot） |
| `PeerMsg::Persisted` | IoWorker 完成持久化回调 |
| `PeerMsg::ApplyResult` | ApplyWorker 完成 apply 回调 |
| `PeerMsg::Tick` | 定时 tick（选举、心跳） |

关键处理流程：
- `on_raft_ready()`: Raft Ready 处理 → 构建 IoTask 发送给 IoWorker
- `on_persisted()`: 持久化完成 → 推进 Raft 状态、发送 Append 消息给 follower
- `on_apply_result()`: Apply 完成 → 通知客户端、更新 apply index

### StoreFsm（`store/store_fsm.rs`）

Store 级别的 FSM，管理整个 Store：

| 职责 | 方法 |
|------|------|
| 加载所有 Peer | `load_peers()` |
| 注册 Peer | `register()` |
| 处理 Store 级消息 | `StoreMsg::GenerateEngineChangeSet` 等 |
| PD 交互 | 通过 PdRunner |

### Apply（`store/apply.rs`）

Apply 状态机，将 Raft 日志应用到 KvEngine：

| 核心流程 | 描述 |
|----------|------|
| `handle_apply_msg()` | 分发 ApplyMsg |
| `ApplyMsg::ChangeSet` | 应用 KvEngine ChangeSet（flush/compaction/ingest） |
| `ApplyMsg::Snapshot` | 应用快照 |
| `commit_raft_log()` | 确认 apply 完成，推进 truncated state |

### PeerStorage（`store/peer_storage.rs`）

Peer 的持久化存储抽象：

| 函数 | 职责 |
|------|------|
| `load_raft_truncated_state()` | 加载 truncated state |
| `load_raft_engine_meta()` | 加载 KvEngine 元数据 |
| `load_peer_raft_state()` | 加载 Raft 状态 |
| `write_peer_state()` | 写入 Peer 状态 |

### IoWorker（`store/peer_worker.rs`）

异步 I/O 线程，批量持久化 Raft 日志：

```
IoWorker 循环:
1. 从 channel 接收 IoTask
2. 批量合并 WriteBatch
3. 调用 RfEngine.persist(wb) 持久化
4. 发送 PeerMsg::Persisted 回 RaftWorker
```

## 关键流程

### 1. 启动初始化

```
TikvServer::setup()
  ├─► RaftBatchSystem::new()         # 创建 Store/Peer 消息 channel
  ├─► StoreFsm::load_peers()         # 从 RfEngine 加载所有 Peer
  │     ├─► 为每个 Region 创建 PeerFsm
  │     └─► 注册到 StoreFsm
  └─► 启动 RaftWorker / IoWorker / ApplyWorker 线程
```

### 2. Raft Ready 处理

```
RaftWorker tick
  │
  ▼
peer.tick() → raft_group.tick()
  │
  ▼ 检查 Ready
peer_fsm.on_raft_ready()
  ├─► 处理 committed entries → 发送给 ApplyWorker
  ├─► 构建 WriteBatch（entries + hard_state）
  ├─► 发送 IoTask 给 IoWorker
  └─► 发送 follower 消息（经 Transport）
```

### 3. Apply 流程

```
ApplyWorker 收到 committed entries
  │
  ▼
Applier.handle_apply_msg()
  ├─► 遍历 entries
  ├─► 如果是 ChangeSet → 调用 KvEngine.prepare_change_set()
  ├─► 如果是 Snapshot → 应用快照
  └─► 发送 MsgApplyResult 回 RaftWorker
```

## 配置

主要配置在 `store/config.rs`：
- `raft_election_timeout_ticks`: 选举超时 tick 数
- `raft_base_tick_interval`: tick 间隔
- `raft_log_gc_tick_interval`: GC tick 间隔
- `raft_entry_max_size`: 单条 entry 最大大小

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `store/peer.rs` | 4279 | Peer 核心（Raft 逻辑、propose、region 变更） |
| `store/peer_fsm.rs` | 3021 | Peer FSM（消息处理、Ready 处理） |
| `store/apply.rs` | 3326 | Apply 状态机 |
| `store/store_fsm.rs` | 2360 | Store FSM（启动、Store 级消息） |
| `store/peer_storage.rs` | 1178 | Peer 持久化存储 |
| `store/peer_worker.rs` | 808 | IoWorker（I/O 线程） |
| `store/preprocess.rs` | — | 预处理 |
| `store/read.rs` | — | 读请求处理 |
| `store/read_queue.rs` | — | 读队列 |
| `store/snapshot.rs` | — | 快照处理 |
| `store/config.rs` | — | 配置 |
| `store/msg.rs` | — | 消息定义 |
| `store/engine.rs` | — | Engine trait |
| `store/util.rs` | — | 工具函数 |
| `store/worker/` | — | 后台 worker（pd/gc/check_leader/read/schema） |

## 与标准 TiKV raftstore 的差异

1. **PeerStorage 抽象**：使用 RfEngine 而非 RocksDB 存储 Raft 日志
2. **ChangeSet 机制**：KvEngine 元数据变更通过 Raft 共识同步
3. **IoWorker 分离**：持久化 I/O 独立线程，减少对 RaftWorker 的阻塞
4. **ShardMeta**：KvEngine Shard 元数据与 Raft 状态紧密绑定
5. **Custom Request**：支持自定义 Raft 请求（ChangeSet）