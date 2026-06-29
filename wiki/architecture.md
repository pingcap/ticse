# Cloud Storage Engine 整体架构

> CSE（Cloud Storage Engine）是基于 TiKV v8.5.0 的云原生分布式 KV 存储引擎。
> 核心改动：用自研的 **RfEngine + KvEngine** 替换 RocksDB，实现存算分离架构。
> 源码路径：`~/project/cloud-storage-engine/`

## 1. 系统定位

CSE 在 TiDB Cloud 生态中的角色：

```
┌───────────────────────────────────────────────────────────────┐
│                    TiDB Server (SQL 层)                        │
└───────────────────────────┬───────────────────────────────────┘
                            │ MySQL Wire Protocol / gRPC
┌───────────────────────────▼───────────────────────────────────┐
│                    PD (Placement Driver)                       │
│              集群元数据 / 调度 / 时间戳                         │
└───────────────────────────┬───────────────────────────────────┘
                            │
┌───────────────────────────▼───────────────────────────────────┐
│              CSE (Cloud Storage Engine)                        │
│                                                               │
│  ┌─────────────┐  ┌──────────────┐  ┌──────────────────────┐ │
│  │ Cloud Server │  │  Coprocessor │  │   Cloud Worker       │ │
│  │ (gRPC/HTTP) │  │ (DAG/统计)   │  │ (BR/GC/Cop/Schema)   │ │
│  └──────┬──────┘  └──────┬───────┘  └──────────┬───────────┘ │
│         │                │                      │             │
│  ┌──────▼────────────────▼──────────────────────▼──────────┐ │
│  │              Storage Layer (MVCC / Txn)                  │ │
│  └──────────────────────────┬──────────────────────────────┘ │
│                             │                                │
│  ┌──────────────────────────▼──────────────────────────────┐ │
│  │              RaftKv (Raft KV 适配层)                     │ │
│  └─────────────┬───────────────────────────┬───────────────┘ │
│                │                           │                  │
│  ┌─────────────▼──────────┐  ┌─────────────▼───────────────┐ │
│  │      RfStore           │  │        RfEngine              │ │
│  │  (Raft 状态机)          │  │   (Raft 日志引擎)            │ │
│  │  peer/peer_fsm/apply   │  │   WAL/Manifest/Compaction    │ │
│  └─────────────┬──────────┘  └──────────────────────────────┘ │
│                │                                               │
│  ┌─────────────▼──────────────────────────────────────────┐  │
│  │              KvEngine (KV 存储引擎)                     │  │
│  │   MemTable / SSTable / BlobStore / DFS(S3)             │  │
│  │   Flush / Compaction / TxnFile / VectorIndex           │  │
│  └────────────────────────────────────────────────────────┘  │
└───────────────────────────────────────────────────────────────┘
                            │
                    ┌───────▼───────┐
                    │  S3 / DFS     │
                    │  (持久存储)    │
                    └───────────────┘
```

## 2. CSE vs 标准 TiKV：关键差异

| 维度 | 标准 TiKV | CSE |
|------|-----------|-----|
| KV 存储引擎 | RocksDB (Rust wrapper) | **KvEngine**（自研，memtable/sstable/blob/DFS） |
| Raft 日志引擎 | raft-engine (crate) | **RfEngine**（自研 WAL + manifest） |
| Raft 存储层 | raftstore / raftstore-v2 | **RfStore**（自研 peer FSM） |
| 持久化 | 本地磁盘 | **S3/DFS**（存算分离） |
| 大值存储 | RocksDB value | **Blob Store**（独立存储） |
| 事务优化 | 标准 prewrite/commit | **Txn File**（基于文件的事务） |
| Key 编码 | 标准 TiKV key | **Inner Key**（多租户共享编码） |
| 备份 | BR (Go 工具) | **Native BR**（Rust 内置） |
| 协处理器 | 本地执行 | **Remote Coprocessor**（可下推到独立 worker） |
| Schema 管理 | 通过 PD | **Schema Manager**（独立组件） |
| 过载保护 | 无 | **Overload Protector** |
| Worker 扩缩 | 固定 | **Worker Scaler**（自动扩缩） |
| 管理工具 | tikv-ctl | **cse-ctl**（增强版） |

## 3. 请求处理路径

### 3.1 写入路径

```
Client Request (KV gRPC)
    │
    ▼
[cloud_server/service/kv.rs]     # gRPC 请求解码
    │
    ▼
[storage/txn/scheduler.rs]       # 事务调度器
    │                               # Latch 分配 + 读写冲突检测
    ▼
[storage/txn/commands/prewrite.rs] # Prewrite 命令
    │                               # MVCC 写入
    ▼
[RaftKv (cloud_server/raftkv.rs)] # KV → Raft 适配
    │                               # 构建 RaftCmdRequest
    ▼
[RfStore peer_fsm.rs]            # Peer 状态机
    │                               # Raft propose
    ▼
[RfStore apply.rs]               # Apply 状态机
    │                               # 应用 ChangeSet 到 KvEngine
    ▼
[RfEngine]                       # 持久化 Raft 日志 (WAL)
    │
[KvEngine]                       # 写入 MemTable → Flush → S3
    │
    ▼
Client Response
```

### 3.2 读取路径

```
Client Request (KV gRPC / Coprocessor)
    │
    ▼
[cloud_server/service/kv.rs]     # gRPC 请求解码
    │
    ▼
[storage/ store.rs]              # 读操作分发
    │
    ├──► 本地读（Leader Read）
    │       [RaftKv] → [RfStore ReadIndex] → [KvEngine Snapshot]
    │
    └──► Remote Coprocessor
            [remote_dispatcher.rs] → [cloud_worker/remote_cop.rs] → 独立 Worker
```

### 3.3 Raft 日志写入路径

```
RfStore Peer (raftworker)
    │
    ▼  Ready (entries + hard_state)
[peer_fsm.rs] PeerMsgHandler::on_raft_ready
    │
    ├──► 构建 WriteBatch (raft entries + state)
    │
    ▼  send IoTask
[peer_worker.rs] IoWorker
    │
    ▼  persist WriteBatch
[RfEngine] WAL 持久化
    │
    ▼  send PeerMsg::Persisted
[peer_fsm.rs] PeerMsgHandler::on_persisted
    │
    ▼  推进 Raft 状态 + 发送消息
```

## 4. 子系统职责速查

| 子系统 | 核心路径 | 职责 |
|--------|----------|------|
| RfStore | `components/rfstore/` | Raft 状态机、Peer 生命周期、Apply、快照 |
| RfEngine | `components/rfengine/` | Raft 日志持久化、WAL、Compaction、Manifest |
| KvEngine | `components/kvengine/` | KV 存储、MemTable、SSTable、Flush、Compaction、Blob、DFS |
| Cloud Server | `components/cloud_server/` | 服务入口、gRPC、RaftKv 适配、Transport |
| Cloud Worker | `components/cloud_worker/` | 后台任务：Native BR、Load Data、Schema、GC、Cop、Worker Scaler |
| Storage | `src/storage/` | MVCC、事务命令、Scheduler、Flow Controller |
| Coprocessor | `src/coprocessor/` | DAG 请求处理、统计信息、远程下推 |
| Schema | `components/schema/` | 表 Schema 加载、同步 |
| GC Worker | `src/server/gc_worker/` | MVCC GC、Compaction Filter |
| Lock Manager | `src/server/lock_manager/` | 等锁管理、死锁检测 |

## 5. 核心数据流：ChangeSet

CSE 的核心数据流围绕 **ChangeSet**（`kvenginepb::ChangeSet`）展开：

```
KvEngine 修改 (flush/compaction/ingest)
    │
    ▼
ChangeSet (新增/删除 SSTable、BlobTable)
    │
    ▼
通过 Raft 提交 (作为 CustomRequest)
    │
    ▼
RfStore Apply
    │
    ▼
应用到各副本 KvEngine
```

这是 CSE 存算分离的关键设计：**KvEngine 的元数据变更通过 Raft 共识同步到所有副本**。

## 6. 编译与运行

```bash
# 编译
cargo build --release

# 运行 server
./tikv-server --pd-endpoints="..." --addr="..." --data-dir="..."

# 运行 worker（独立进程）
./tikv-worker --pd-endpoints="..."

# 管理工具
./cse-ctl --host <host>:<port> <command>
```

## 7. 代码规模统计

| 模块 | 文件数 | 大致 LOC |
|------|--------|----------|
| `components/rfstore/` | ~30 | ~15K |
| `components/rfengine/` | ~14 | ~8K |
| `components/kvengine/` | ~80+ | ~32K |
| `components/cloud_server/` | ~15 | ~9.6K |
| `components/cloud_worker/` | ~13 | ~3K |
| `src/storage/` | ~50+ | ~25K |
| `src/coprocessor/` | ~22 | ~5K |
| `src/server/` | ~40+ | ~10K |
| 其他 components/ | 继承 TiKV | 大量 |
| **总计** | **1579 文件** | — |