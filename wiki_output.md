# CSE Wiki — 聚合文件

> 自动生成，请勿手动编辑。源文件在 wiki/ 目录。

---PAGE: index---
# Cloud Storage Engine (CSE) Wiki — 索引

> 本 wiki 是 Cloud Storage Engine 源代码的结构化知识库。
> CSE 是基于 TiKV v8.5.0 的云原生分布式 KV 存储引擎，采用 Rust 实现。
> 源码路径：`~/project/cloud-storage-engine/`

---

## 架构概览

- [[architecture]] — CSE 整体架构：组件关系、与 TiKV 的差异、数据流路径

## 流程主线（按请求生命周期组织）

| 流程 | 页面 | 适合回答的问题 |
|------|------|----------------|
| 写请求 | [[write-request]] | "一个写请求从进来到返回的完整链路" |
| 读请求 | [[read-request]] | "数据是怎么读出来的" |
| Raft 共识 | [[raft-consensus]] | "Raft propose → commit → apply 的完整过程" |
| Flush & Compaction | [[flush-compaction]] | "数据从内存到 S3 的完整流转" |
| 备份与恢复 | [[backup-restore]] | "备份怎么做的？恢复怎么做？" |
| 故障恢复 | [[recovery]] | "挂了怎么恢复？SST 损坏怎么办？" |

## 子系统（按模块深度组织）

| 子系统 | 页面 | 核心路径 | 规模 |
|--------|------|----------|------|
| RfStore（Raft 存储） | [[rfstore]] | `components/rfstore/` | ~15K LOC |
| RfEngine（Raft 日志引擎） | [[rfengine]] | `components/rfengine/` | ~8K LOC |
| KvEngine（KV 存储引擎） | [[kvengine]] | `components/kvengine/` | ~32K LOC |
| Cloud Server（服务入口） | [[cloud-server]] | `components/cloud_server/` | ~9.6K LOC |
| Cloud Worker（后台任务） | [[cloud-worker]] | `components/cloud_worker/` | ~13 文件 |
| Storage（存储层） | [[storage]] | `src/storage/` | ~25K LOC |
| Coprocessor（协处理器） | [[coprocessor]] | `src/coprocessor/` | ~22 文件 |
| GC Worker（垃圾回收） | [[gc-worker]] | `src/server/gc_worker/` | ~5.6K LOC |
| Lock Manager（锁管理） | [[lock-manager]] | `src/server/lock_manager/` | ~3.6K LOC |
| Schema（Schema 管理） | [[schema]] | `components/schema/` | 4 文件 |
| Backup（备份流） | [[backup]] | `components/backup-stream/` | 继承 TiKV |

## 特性（按功能主题组织）

### 存储引擎特性

| 特性 | 页面 | 核心内容 |
|------|------|---------|
| Blob Store | [[blob-store]] | 大值分离存储、减少写放大 |
| Inner Key | [[inner-key]] | 多租户数据共享、Key 编码 |
| Txn File | [[txn-file]] | 基于文件的事务优化 |
| DFS（分布式文件系统） | [[dfs]] | S3 存储、远程缓存 |
| Columnar（列式存储） | [[columnar]] | 列式文件格式、Reader/Builder、过滤下推 |

### 备份与恢复

| 特性 | 页面 | 核心内容 |
|------|------|---------|
| Native BR | [[native-br]] | 原生备份恢复 |
| Lightweight BR | [[lightweight-br]] | 轻量级备份 |
| Archive | [[archive]] | 长期归档备份 |
| Recovery Mode | [[recovery-mode]] | 故障恢复模式 |

### 运维与调度

| 特性 | 页面 | 核心内容 |
|------|------|---------|
| Remote Coprocessor | [[remote-coprocessor]] | 远程协处理器下推 |
| Schema Manager | [[schema-manager]] | Schema 同步与管理 |
| Worker Scaler | [[worker-scaler]] | Worker 自动扩缩 |
| Overload Protector | [[overload-protector]] | 过载保护机制 |

## 工具

- `cse-ctl` — 命令行管理工具（`cmd/cse-ctl/`）
- `tikv-ctl` — TiKV 控制工具（`cmd/tikv-ctl/`）
- `tikv-server` — 服务入口（`cmd/tikv-server/`）
- `tikv-worker` — Worker 入口（`cmd/tikv-worker/`）

## 关键文档

- `doc/sop.md` — 故障排查与 SOP
- `doc/deploy.md` — 部署指南
- `doc/features/` — 13 个特性索引文档
- `graphify-out/` — 代码图谱（52351 节点、121395 边）

## 更新日志

见 [[log]]

---

*最后更新：2025-06 | 总页面：33（架构 1 + 流程 6 + 子系统 11 + 特性 13 + 索引 1 + 日志 1）*

---PAGE: architecture---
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

---PAGE: log---
# Wiki 更新日志

## [2025-06] v2 — 流程主线 + 短页面扩充

### 新增：流程主线 (`wiki/flows/`)
- `write-request.md` (13.5KB) — 写请求全生命周期（PessimisticLock → Prewrite → Commit 完整时序图 + 8 阶段详解）
- `read-request.md` (5.8KB) — 读请求全生命周期（KV Get + Coprocessor DAG Scan + 远程下推）
- `raft-consensus.md` (8.6KB) — Raft 共识完整流程（propose → WAL → broadcast → apply + 选举 + 日志GC）
- `flush-compaction.md` (8.9KB) — MemTable Flush → SSTable → Compaction → ChangeSet Raft 同步全流程
- `backup-restore.md` (7.5KB) — 备份恢复全流程（Native BR / Backup Stream / Archive / 恢复）
- `recovery.md` (4.7KB) — 故障恢复流程（6 种故障场景 + cse-ctl 速查）

### 扩充：短页面
- `gc-worker.md` (752B → 6.9KB) — GcWorker 5 个文件详解、GcTask 枚举、AutoGcManager 流程、WriteCompactionFilter 核心逻辑
- `lock-manager.md` (692B → 8.5KB) — WaiterManager + Deadlock Detector 架构、Waiter/Delay/Locks 数据结构、分布式死锁检测流程、Pipelined/In-memory 悲观锁
- `columnar.md` (471B → 9.7KB) — 文件格式（Pack/Block/Footer）、ColumnarFileBuilder 构建、ColumnarReader 全类型解码、FilterOperator 过滤下推、与 KvEngine 集成

### 更新
- `index.md` — 新增"流程主线"section（6 个流程页面），更新总页面数为 33
- `log.md` — 记录 v2 变更

### Wiki 总量
- 33 个文件 | 流程 6 × ~8KB + 子系统 11 × ~6KB + 特性 13 × ~1.5KB + 架构 10KB = **~175KB**

## [2025-06] v1 — 初始化

### 新增
- `wiki/index.md` — CSE Wiki 索引页
- `wiki/architecture.md` (10KB) — CSE 整体架构
- `wiki/log.md` — 更新日志
- `wiki/subsystems/` — 11 个子系统页面
- `wiki/features/` — 12 个特性页面

### 基础数据
- 源码分析：使用 semble 搜索 + 源码阅读
- 已有文档：`doc/features/`（13 个特性文档）、`doc/sop.md`、`doc/deploy.md`

---PAGE: flows/backup-restore---
# 备份与恢复全流程

> CSE 的备份恢复全流程：Native BR 全量/增量备份、Lightweight BR、Archive 归档、恢复。
> 与标准 TiKV 的 BR (Go) 不同，CSE 内置 Rust 实现。

## 全局视图

```
┌─────────────────────────────────────────────────────────────┐
│                     备份流程                                 │
│                                                             │
│  ┌─────────────┐    ┌──────────────┐    ┌───────────────┐ │
│  │ TiDB/TiKV   │    │ Cloud Worker │    │    S3/DFS     │ │
│  │ (数据源)    │    │ (Native BR)  │    │  (备份存储)   │ │
│  └──────┬──────┘    └──────┬───────┘    └───────┬───────┘ │
│         │                  │                    │          │
│         │ ◄──── scan ──────│                    │          │
│         │ ───── data ─────►│                    │          │
│         │                  │ ──── upload ──────►│          │
│         │                  │ ◄─── backup meta ──│          │
│         │                  │                    │          │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│                     恢复流程                                 │
│                                                             │
│  ┌─────────────┐    ┌──────────────┐    ┌───────────────┐ │
│  │  CSE 集群   │    │  cse-ctl /   │    │    S3/DFS     │ │
│  │ (目标)      │    │  Cloud Worker│    │  (备份源)     │ │
│  └──────┬──────┘    └──────┬───────┘    └───────┬───────┘ │
│         │                  │                    │          │
│         │                  │ ──── read meta ───►│          │
│         │                  │ ◄─── backup meta ──│          │
│         │                  │ ──── download ────►│          │
│         │                  │ ◄─── SST files ───│          │
│         │ ◄─── ingest ─────│                    │          │
│         │                  │                    │          │
└─────────────────────────────────────────────────────────────┘
```

## 备份类型

| 类型 | 实现 | 描述 |
|------|------|------|
| **全量备份** | Native BR | 扫描所有 SSTable，上传到 S3 |
| **增量备份** | Backup Stream (CDC) | 捕获变更，持续上传 |
| **轻量级备份** | Lightweight BR | 优化的快速备份 |
| **归档** | Archive | 每天第一个备份的长期归档 |

## 流程 A：全量备份 (Native BR)

**触发**：TiDB 调度 / 手动 (cse-ctl)

**路径**：`cloud_worker/native_br.rs` + `components/native_br/`

```
1. 初始化
   ├─► 连接 PD → 获取集群拓扑
   ├─► 获取当前 backup_ts (TSO)
   └─► 创建 BackupCluster

2. 扫描数据
   ├─► 遍历所有 Store
   │     └─► 每个 Store 扫描 KvEngine SSTable
   ├─► 按 keyspace/shard 组织
   └─► 范围: [start_key, end_key)

3. 上传数据
   ├─► SSTable 文件上传到 S3
   │     └─► DFS::put_file(backup_path/file_id, data)
   ├─► BlobTable 文件上传到 S3
   └─► 列式文件上传到 S3

4. 写入 Meta
   ├─► 构建 BackupMeta:
   │     ├─► cluster_id
   │     ├─► backup_ts
   │     ├─► file_list: [(file_id, size, checksum)]
   │     └─► range_list
   └─► 上传 meta 到 S3

5. 完成
   └─► 返回 BackupMeta 给 TiDB
```

## 流程 B：增量备份 (Backup Stream)

**路径**：`components/backup-stream/`

```
1. 注册 CDC 订阅
   └─► 监听所有 Region 的数据变更

2. 变更捕获
   ├─► CDC Event → 编码为 KV 变更
   └─► 按 table_id / keyspace 分组

3. 刷写到 S3
   ├─► 积累到一定大小或时间
   ├─► 编码为 SSTable 格式
   └─► 上传到 S3

4. 更新元数据
   └─► 记录 [flush_ts, global checkpoint]
```

## 流程 C：归档

**路径**：`cmd/cse-ctl/src/archive.rs`

```
1. 触发归档
   └─► 每天的第一个全量备份触发归档

2. 归档内容
   ├─► 快照元数据 (snapshot meta)
   ├─► RfEngine 日志 (rlog)
   ├─► WAL chunks
   └─► SST 文件地址聚合

3. 恢复路径
   ├─► 指定日期 → 获取 cluster backup meta
   ├─► 加载该日期之后的所有索引文件
   ├─► 恢复 RfEngine (snapshot + rlog + wal chunks)
   ├─► 检查 SST 文件存在性，缺失则从归档恢复
   └─► 重置 truncate_ts = backup_ts
```

## 流程 D：恢复

**工具**：`cse-ctl restore` / Cloud Worker

```
1. 读取 BackupMeta
   └─► 从 S3 下载 meta → 获取文件列表

2. 下载 SSTable
   ├─► 遍历 file_list
   └─► 从 S3 下载到本地缓存

3. 恢复到 KvEngine
   ├─► 方式 A: Ingest SSTable
   │     ├─► 上传 SSTable 到 DFS
   │     ├─► 构建变更集
   │     └─► 通过 Raft Apply 到所有副本
   │
   └─► 方式 B: 直接写入
         ├─► 逐 key 写入 (Elt-wise)
         └─► 触发 Flush + Compaction

4. 更新元数据
   ├─► 更新 Region 范围
   └─► 更新 PD 信息
```

## 故障恢复

### 场景 A：多数副本丢失 (Unsafe Recover)

**工具**：`cse-ctl unsafe-recover`

```
1. 查看损坏的 Region
   ./cse-ctl --host <host>:<port> unsafe-recover show-remove-list

2. 移除失败副本
   ./cse-ctl unsafe-recover remove-stores --stores <store_ids>

3. 创建空 Region (如果所有副本丢失)
   ./cse-ctl unsafe-recover create-empty-region <region_id>

4. 等待 PD 重新调度
```

### 场景 B：SST 文件损坏

```
1. 检测损坏
   ./cse-ctl show scan-bad-table-file

2. DFS 自动修复
   ├─► 检测到损坏 → 从 S3 重新下载
   └─► checksum 验证

3. 手动 Compaction
   POST /kvengine/compactor
```

### 场景 C：MVCC 不一致

```
1. 检查 MVCC
   ./cse-ctl mvcc <key>

2. 检查数据一致性
   ./cse-ctl check-table <table_id>

3. 清理残留锁
   ./cse-ctl resolve-lock --region <region_id>
```

## 参考交叉

- [[native-br]] — Native BR 特性
- [[archive]] — 归档机制
- [[recovery-mode]] — 恢复模式
- [[backup]] — Backup 子系统
- [[kvengine#DFS]] — DFS 文件存储
- [[raft-consensus]] — Raft Apply 流程

---PAGE: flows/flush-compaction---
# Flush & Compaction 流程

> KvEngine 的数据从内存到持久存储的完整流程：MemTable Flush → SSTable → Compaction → ChangeSet Raft 同步。
> 这是 CSE 存算分离架构的核心数据流。

## 全局视图

```
写入请求
  │
  ▼
KvEngine MemTable (内存)
  │
  │ MemTable 写满 (128MB)
  ▼
Flush Worker
  ├─► 构建 SSTable (Builder)
  ├─► 构建 BlobTable (大值)
  ├─► 上传到 DFS (S3)
  └─► 生成 ChangeSet { flush: L0Create }
  │
  │ 通过 meta_change_listener
  ▼
RfStore → Raft 提交 ChangeSet
  │
  ▼ 所有副本 Apply
各副本 KvEngine 加载 SSTable 元数据

  ┌─── 同时 ────────────────────────────┐
  │                                      │
  │  Compaction Worker                   │
  │  ├─► 选择输入 SSTable              │
  │  ├─► 合并 + 清理 tombstone         │
  │  ├─► 生成新 SSTable + BlobTable    │
  │  ├─► 上传到 DFS                    │
  │  └─► 生成 ChangeSet { compaction } │
  │       │                             │
  │       ▼ Raft 同步                   │
  │  所有副本 Apply                     │
  └──────────────────────────────────────┘
```

## Phase 1: MemTable 写入

**路径**：`kvengine/src/engine.rs`

```
写入请求 (Put/Delete)
  │
  ▼
KvEngine::write(key, value, shard_id)
  │
  ├─► 定位 shard (by shard_id)
  ├─► 获取 shard 的 MemTable
  ├─► 写入 MemTable (Arena 分配)
  │     ├─► CF_DEFAULT: key_startTS → value
  │     ├─► CF_LOCK: key → lock
  │     └─► CF_WRITE: key_commitTS → write
  │
  └─► 检查 MemTable 大小
        └─► 如果 > MEM_TABLE_MAX_SIZE (128MB) → 触发 Flush
```

## Phase 2: Flush

**路径**：`kvengine/src/flush.rs`

```
Flush 触发 (MemTable 写满 或 定时)
  │
  ▼
构建 FlushTask:
  FlushTask {
    shard_id, shard_ver,
    normal: CfTable,           // MemTable 数据
    encryption_key,
  }
  │
  ▼ SSTable 构建
SSTable::Builder
  ├─► 遍历 MemTable entries (有序)
  ├─► 按 block (4KB) 组织
  ├─► 构建 index block
  ├─► 计算属性 (smallest, biggest, mvcc_properties)
  │
  ├─► 大值分离 (如果启用 Blob Store):
  │     ├─► value.size > threshold → 写入 BlobTable::Builder
  │     └─► SSTable 中只存 key + blob_ref
  │
  ▼ DFS 上传
DFS::put_file(sst_file_id, sst_data)
  └─► 写入 S3
  │
  ▼ 元数据生成
L0Create {
  file_id, shard_id, shard_ver,
  smallest, biggest,
  level: 0,
  sst_offsets,
  blob_tables: [...],
  columnar_tables: [...],
}
  │
  ▼ ChangeSet 构建
ChangeSet::Flush {
  l0_create,
  blob_creates,
  columnar_creates,
}
  │
  ▼ 通过 meta_change_listener
meta_change_listener.on_change_set(change_set)
  │
  ▼ 发送到 RfStore
StoreMsg::GenerateEngineChangeSet(change_set)
  │
  ▼ Raft 提交 → 所有副本 Apply
```

### Flush 时序

```
FlushWorker                DFS(S3)          RfStore           Remote Stores
    │                        │                │                   │
    ├─build SSTable─────────►│                │                   │
    │                        │                │                   │
    ├─build BlobTable───────►│                │                   │
    │                        │                │                   │
    ├─upload SST────────────►│                │                   │
    ├─upload Blob───────────►│                │                   │
    │                        │                │                   │
    ├─ChangeSet─────────────────────────────►│                   │
    │                        │                │                   │
    │                        │                │──Raft propose────►│
    │                        │                │                   │
    │                        │                │◄─AppendResp──────│
    │                        │                │                   │
    │                        │                │──commit + apply──►│
    │                        │                │                   │
    │                        │                │                  下载SST
    │                        │                │                  注册到shard
```

## Phase 3: Compaction

**路径**：`kvengine/src/compaction.rs`

### 触发条件

| 条件 | 描述 |
|------|------|
| Size ratio | level n 的 SSTable 总大小超过阈值 |
| Tombstone ratio | `tombstone_ratio > 0.3` 或 `tombstone_count > 10000` |
| 手动触发 | `POST /kvengine/compactor` (cse-ctl) |
| Major compaction | 定期全量压缩 |

### Minor Compaction 流程

```
CompactionWorker 选择待压缩文件
  │
  ▼
构建 CompactionRequest:
  input_files: Vec<FileId>,   // 输入 SSTable
  target_level: usize,         // 目标层级
  shard_id, shard_ver,
  │
  ▼ 执行 compaction
CompactionRunner
  │
  ├─► 从 DFS 读取输入 SSTable
  │     └─► S3 → 本地缓存 (RemoteCached)
  │
  ├─► 合并迭代:
  │     ├─► 多路归并排序
  │     ├─► 清理 tombstone (WriteType::Delete + 已过期)
  │     ├─► 清理重复 key (保留最新版本)
  │     ├─► 清理过期 Blob 引用
  │     └─► 合并 BloomFilter / Index
  │
  ├─► 构建输出 SSTable (Builder)
  │     └─► 可能生成新的 BlobTable
  │
  ├─► 上传到 DFS (S3)
  │
  └─► 生成 ChangeSet::Compaction:
        table_creates: Vec<new SSTable metadata>,
        table_deletes: Vec<old SSTable file_id>,
  │
  ▼ 通过 meta_change_listener → RfStore → Raft 同步
```

### Major Compaction

全量压缩，清理所有 tombstone 和过期数据：

```
触发 Major Compaction
  │
  ▼
选择 shard 的所有 SSTable
  │
  ▼
全量重新写入（类似 minor 但范围更大）
  │
  ├─► 清理所有 tombstone
  ├─► 合并所有小文件
  ├─► 重建 BlobTable 引用
  │
  └─► 生成 ChangeSet::MajorCompaction
```

## Phase 4: ChangeSet 应用

### 本地应用（发起方）

**路径**：`kvengine/src/prepare.rs`

```
KvEngine::prepare_change_set(change_set)
  │
  ├─► Flush ChangeSet:
  │     ├─► 下载 SSTable 到本地缓存（如果不在缓存中）
  │     ├─► 注册到 shard 的 SSTable 列表
  │     └─► 更新 shard 元数据
  │
  ├─► Compaction ChangeSet:
  │     ├─► 注册新 SSTable
  │     ├─► 删除旧 SSTable 引用
  │     └─► 标记旧文件待 GC
  │
  ├─► Ingest ChangeSet:
  │     └─► 加载外部 SSTable
  │
  └─► 验证 ChangeSet 合法性（无 overlap 等）
```

### 远程副本应用

```
远程副本收到 ChangeSet (通过 Raft Apply)
  │
  ▼
ApplyWorker::handle_apply(ApplyMsg::ChangeSet)
  │
  ├─► KvEngine::prepare_change_set(change_set)
  │     ├─► 从 DFS 下载 SSTable (S3)
  │     └─► 注册到本地 KvEngine
  │
  └─► 更新 shard 元数据
```

**关键点**：SSTable 数据文件已存在于 DFS (S3)，远程副本只需下载索引/元数据部分，数据部分可按需从 S3 读取。

## Phase 5: 文件 GC

```
ChangeSet Apply 完成后:
  │
  ▼
标记旧文件为待删除
  │
  ▼
GC Worker / Local GC:
  ├─► 检查文件引用计数
  ├─► 引用为 0 → 从 DFS (S3) 删除
  └─► 更新 IA (增量归档) 状态
```

## 与标准 TiKV (RocksDB) 的关键差异

| 维度 | RocksDB (TiKV) | KvEngine (CSE) |
|------|----------------|-----------------|
| Flush 目标 | 本地磁盘文件 | S3/DFS |
| Compaction 触发 | RocksDB 内部 | KvEngine 自管理 |
| 元数据同步 | 无需（单副本） | **ChangeSet 通过 Raft 同步** |
| Apply | RocksDB 内部 | RfStore ApplyWorker |
| 文件共享 | 本地独占 | S3 共享（所有副本读同一文件） |
| Blob Store | 无 | 内置大值分离 |
| 列式存储 | 无 | 内置 Columnar |

## 参考交叉

- [[kvengine#Flush]] — Flush 详细实现
- [[kvengine#Compaction]] — Compaction 详细实现
- [[kvengine#BlobTable]] — Blob Store
- [[kvengine#Columnar]] — 列式存储
- [[kvengine#DFS]] — DFS/S3 层
- [[rfstore#Apply]] — Apply 状态机
- [[raft-consensus]] — Raft 共识流程

---PAGE: flows/raft-consensus---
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

---PAGE: flows/read-request---
# 读请求全生命周期

> 一个读请求从客户端发送到 CSE，到返回结果，经过的完整链路。
> 以 KvGet 和 Coprocessor DAG Scan 为例。

## 全局视图

```
Client (TiDB)
  │
  │ ① gRPC: KvGet / Coprocessor Request
  ▼
Cloud Server (service/kv.rs)
  │
  │ ② Storage::get() / copr.handle_request()
  ▼
  ├──► 本地读取路径
  │      SnapContext → RaftKv.snapshot() → KvEngine Snap
  │      │
  │      ├─► KV 读: MVCCReader → KvEngine scan
  │      └─► Coprocessor: DAG Handler → ColumnarReader / SSTableReader
  │
  └──► Remote Coprocessor 路径
         RemoteDagDispatcher → Cloud Worker → 远程执行
```

---

## 路径 A：KvGet 本地读取

### 阶段 ①②：gRPC → Storage

**入口**：`components/cloud_server/src/service/kv.rs`

```
KVService::future_get()
  │
  ▼
解析 KvGetRequest { key, version }
  │
  ▼
Storage::get(ctx, key, start_ts)
  │
  ▼
构建 SnapContext → 获取 snapshot
```

### 阶段 ③：获取 Snapshot

**路径**：`cloud_server/src/raftkv.rs`

```
RaftKv::snapshot(ctx)
  │
  ├─► 构建 RaftCmdRequest (ReadIndex)
  │     └─► 发送到 RfStore → 等待 Leader 确认
  │
  └─► 返回 KvEngine Snapshot
        ├─► 包含当前可见的所有 SSTable / MemTable
        └─► Snapshot 是一致性的（基于 start_ts）
```

**ReadIndex 流程**（Leader Read）：
```
客户端请求 Leader 读取:
  │
  ▼
RfStore::read_index()
  ├─► 确认自己是 Leader
  ├─► 检查 lease 是否有效
  ├─► 等待当前 term 的 entry 被 apply
  │     └─► 保证读到最新 committed 数据
  └─► 返回 snapshot
```

### 阶段 ④：MVCC 读取

**路径**：`src/storage/ → store.rs → mvcc/reader.rs`

```
PointGetter::get(key, start_ts)
  │
  ├─► 读取 CF_LOCK:
  │     ├─► 有锁 + lock.ts < start_ts → 返回 LockConflict
  │     └─► 有锁 + lock.ts >= start_ts 或无锁 → 继续
  │
  ├─► 读取 CF_WRITE:
  │     └─► 查找 key 中 commit_ts <= start_ts 的最新 Write
  │           ├─► WriteType::Put → 读取 CF_DEFAULT 的值
  │           ├─► WriteType::Delete → 返回 NotFound
  │           └─► WriteType::Rollback → 继续找更早版本
  │
  └─► 读取 CF_DEFAULT (如果需要):
        └─► key_start_ts → 返回 value
```

**KvEngine 层面的读取**：

```
KvEngine Snapshot 读取 key:
  │
  ▼ 从新到旧搜索
  ├─► MemTable (内存) → 如果命中，直接返回
  │
  ├─► L0 SSTable (可能多个) → 按时间倒序搜索
  │     ├─► BlockCache 命中 → 直接读
  │     └─► BlockCache 未命中 → 从 DFS 读取
  │
  ├─► Ln SSTable (按层级搜索)
  │     └─► 同上
  │
  └─► BlobTable (如果启用了 blob store)
        ├─► SSTable 中有 blob_ref → 从 BlobTable 读大值
        └─► BlobCache 命中 → 直接读 / 否则从 DFS 读取
```

---

## 路径 B：Coprocessor DAG Scan

### 阶段 ①②：gRPC → Coprocessor

```
KVService::future_coprocessor()
  │
  ▼
Coprocessor::Endpoint::handle_request(req)
  │
  ├─► 解析请求类型:
  │     ├─► REQ_TYPE_DAG (103) → DAG 处理
  │     ├─► REQ_TYPE_ANALYZE (104) → 统计分析
  │     └─► REQ_TYPE_CHECKSUM (105) → 校验和
  │
  ├─► 检查缓存 (CachedRequestHandler)
  │
  └─► 获取 semaphore permit (并发控制)
```

### 阶段 ③：远程下推判断

**路径**：`src/coprocessor/remote_dispatcher.rs`

```
try_remote_dag_handler(req, snap, ranges)
  │
  ├─► 检查是否启用 Remote Coprocessor
  │     ├─► 未启用 → 本地执行
  │     └─► 启用 → 构建远程请求
  │
  └─► 如果远程:
        RemoteDagDispatcher::new()
        ├─► 发送到 Cloud Worker
        └─► 在 Worker 进程执行 DAG
```

### 阶段 ④：本地 DAG 执行

```
DagHandlerBuilder::build()
  │
  ▼
RequestHandler chain:
  │
  ├─► 扫描 ranges:
  │     └─► KvEngine Scan (key range → 数据流)
  │
  ├─► 可能使用列式存储:
  │     ├─► SstColumnarReader::seek(start)
  │     ├─► SstColumnarReader::read(block, limit)
  │     ├─► FilterOperator::apply(block) → 过滤
  │     └─► 只读取需要的列
  │
  ├─► 聚合操作 (SUM/COUNT/AVG...)
  │
  └─► 编码 SelectResponse → 返回
```

---

## 读取性能关键路径

```
                        本地缓存命中        DFS (S3) 回源
MemTable 读取:          ~100ns              —
BlockCache 命中:        ~1μs                —
BlobCache 命中:         ~1μs                —
L0 SST (缓存):         ~5μs                —
Ln SST (缓存):         ~10μs               —
S3 回源:               —                   ~10-100ms
Remote Coprocessor:    —                   ~5-50ms (额外网络)
```

**读取优化手段**：

| 优化 | 描述 |
|------|------|
| MemTable | 热数据直接内存读取 |
| BlockCache | SSTable block 缓存 |
| BlobCache | Blob 数据缓存 |
| RemoteCached | 本地磁盘缓存 S3 数据 |
| Columnar | 列式读取减少 I/O |
| Filter Pushdown | 过滤条件下推减少数据传输 |
| Follower Read | 读请求可分担到 follower |

## 参考交叉

- [[kvengine#MemTable]] — MemTable 读取
- [[kvengine#SSTable]] — SSTable 读取
- [[kvengine#BlobTable]] — Blob Store 读取
- [[kvengine#ColumnarReader]] — 列式读取
- [[kvengine#DFS]] — DFS/S3 回源
- [[coprocessor#RemoteDispatcher]] — 远程下推
- [[storage#MVCC]] — MVCC 读取

---PAGE: flows/recovery---
# 故障恢复流程

> CSE 的故障场景和恢复流程：从 Raft 副本恢复到 S3 文件损坏处理。

## 故障场景总览

| 场景 | 严重程度 | 恢复方式 |
|------|----------|----------|
| 单副本宕机 | 低 | Raft 自动恢复（重新选举 + 日志追赶） |
| 多数副本丢失 | 高 | cse-ctl unsafe recover |
| SST 文件损坏 | 中 | DFS 自动重新下载 / 手动 compaction |
| RfEngine 损坏 | 中 | Manifest 恢复 + WAL 回放 |
| MVCC 不一致 | 中 | cse-ctl 检查和修复 |
| 磁盘满 | 中 | 手动 compaction + 清理 |
| GC 不及时 | 低 | 调整 GC 策略 |

## 场景 1：单副本宕机（Raft 自动恢复）

```
副本 A (Leader) 正常
副本 B 宕机
副本 C 正常
  │
  ▼ Raft 检测到 B 无响应
选举超时 → B 不参与投票
  │
  ▼ A+C 组成多数派，继续服务
B 恢复后:
  │
  ▼
Leader 发送 MsgAppend (缺失的 entries)
  │
  ▼
B 追赶日志 → 追上后恢复为 Follower
```

## 场景 2：多数副本丢失（Unsafe Recover）

**工具**：`cse-ctl unsafe-recover`

**场景**：Region 的 3 个副本中 2 个丢失，无法达成共识。

```
1. 诊断
   ./cse-ctl --host <alive_host>:<port> unsafe-recover show-remove-list
   └─► 查看需要移除的副本

2. 移除失败副本
   ./cse-ctl unsafe-recover remove-stores --stores <failed_store_ids>
   └─► 直接修改 RfEngine 数据，移除失败 peer

3. 如果所有副本丢失（极端情况）:
   ./cse-ctl unsafe-recover create-empty-region <region_id> \
     --start-key <start> --end-key <end>
   └─► 创建空 Region（数据丢失）

4. 验证恢复
   └─► PD 重新调度副本到健康节点

⚠️ 警告: unsafe-recover 直接修改 Raft Engine 数据，操作前务必备份
```

## 场景 3：SST 文件损坏

### 自动修复

```
KvEngine 读取 SSTable
  │
  ▼ checksum 验证失败
  │
  ▼
从 DFS (S3) 重新下载文件
  ├─► 验证 S3 上的文件 checksum
  └─► 替换本地缓存
```

### 手动修复

```bash
# 1. 检测损坏文件
./cse-ctl --host <host>:<port> show scan-bad-table-file

# 2. 触发 compaction（重建 SSTable）
curl -X POST http://<host>:<status_port>/kvengine/compactor

# 3. 如果 S3 文件也损坏 → 从备份恢复
./cse-ctl restore --backup-ts <ts>
```

## 场景 4：RfEngine 损坏

```
RfEngine 文件损坏
  │
  ▼
RfEngine::open() 恢复:
  ├─► 读取 MANIFEST
  │     ├─► 恢复内存状态
  │     └─► 如果 MANIFEST 损坏 → 尝试回退到上一个 MANIFEST
  │
  ├─► 回放未压缩的 WAL 文件
  │     └─► 重建缺失的日志条目
  │
  ├─► 恢复 CompactWorker 状态
  │     └─► 继续未完成的 WAL compaction
  │
  └─► 如果 WAL 文件损坏:
        ├─► 尝试部分回放
        └─► 丢失的 entries 通过 Raft 追赶恢复
              └─► Leader 发送缺失的 entries
```

## 场景 5：磁盘满恢复

```
1. 诊断
   ├─► 检查磁盘使用率
   └─► 确认是 SSTable/日志/还是其他文件占用

2. 清理策略
   ├─► 手动触发 compaction（减少 SSTable 数量）
   │     curl -X POST http://<host>:<status_port>/kvengine/compactor
   │
   ├─► 清理本地缓存（RemoteCached）
   │     └─► 本地缓存可安全删除（从 S3 重新下载）
   │
   └─► 加速 GC
         └─► 调整 safe_point 推进速度
```

## 场景 6：GC 不及时

```
现象：存储使用量持续增长
  │
  ▼ 排查
1. 检查 safe_point 推进:
   └─► PD → 查看当前 safe_point

2. 检查 GC Worker 状态:
   └─► metrics → tikv_gcworker_gc_tasks

3. 检查 Compaction Filter:
   └─► metrics → tikv_gc_compaction_filtered

4. 解决:
   ├─► 如果 safe_point 不推进 → 检查是否有长事务阻塞
   ├─► 如果 GC Worker 慢 → 增加 gc_worker_count
   └─► 如果 compaction filter 未生效 → 检查 enable_compaction_filter 配置
```

## cse-ctl 工具速查

| 命令 | 场景 |
|------|------|
| `unsafe-recover` | 多数副本丢失 |
| `show sst` | SST 文件信息 |
| `show scan-bad-table-file` | 检测损坏文件 |
| `mvcc <key>` | MVCC 版本检查 |
| `check-table <id>` | 数据一致性检查 |
| `resolve-lock` | 清理残留锁 |
| `backup` | 创建备份 |
| `restore` | 从备份恢复 |
| `archive` | 管理归档 |
| `dfsgc` | DFS 文件 GC |

## 参考交叉

- [[recovery-mode]] — 恢复模式特性
- [[backup-restore]] — 备份恢复全流程
- [[rfengine#故障恢复]] — RfEngine 恢复
- [[gc-worker]] — GC Worker
- [[kvengine#DFS]] — DFS 文件管理

---PAGE: flows/write-request---
# 写请求全生命周期

> 一个写请求从客户端发送到 CSE，到最终返回结果，经过的完整链路。
> 以 Pessimistic Prewrite → Commit 为例（最常见的写入路径）。

## 全局视图

```
Client (TiDB)
  │
  │ ① gRPC: PessimisticLock
  ▼
Cloud Server (service/kv.rs)
  │
  │ ② Storage::sched_command()
  ▼
Scheduler (txn/scheduler.rs)
  │
  │ ③ process_write(): MVCC 冲突检测 + 写入
  ▼
RaftKv (cloud_server/raftkv.rs)
  │
  │ ④ async_write(): 构建 RaftCmdRequest
  ▼
RfStore PeerFSM (rfstore/peer_fsm.rs)
  │
  │ ⑤ on_raft_ready(): propose → Ready
  ▼
IoWorker (rfstore/peer_worker.rs)
  │
  │ ⑥ persist(): RfEngine WAL 持久化
  ▼
RfStore PeerFSM (peer_fsm.rs)
  │
  │ ⑦ on_persisted(): 推进 Raft 状态
  ▼
RfStore Apply (rfstore/apply.rs)
  │
  │ ⑧ apply: 应用到 KvEngine
  ▼
Client 收到响应
```

---

## 阶段 ①：gRPC 接收

**入口**：`components/cloud_server/src/service/kv.rs`

```
KVService::future_pessimistic_lock()
  │
  ▼
解析 gRPC 请求 → PessimisticLockRequest
  │
  ▼
构建 Storage::acquire_pessimistic_lock() 调用
  │
  ▼
future::pair() → 发送到 Storage 层，返回 future 给 gRPC
```

**关键上下文**：
- `Context`：region_id、peer_id、 isolation_level 等
- `ConcurrencyManager`：确保 max_ts 一致性
- 请求会检查 deadline 是否过期

---

## 阶段 ②：Storage 调度

**路径**：`src/storage/ → scheduler.rs`

```
Storage::sched_command(cmd, callback)
  │
  ▼
Scheduler::run(cmd)
  │
  ├─► 计算 latch keys（cmd.gen_lock()）
  ├─► 尝试获取 latch
  │     ├─ 成功 → 继续
  │     └─ 冲突 → 排队等待（latch release 后唤醒）
  │
  ├─► 获取 Region Snapshot
  │     └─► RaftKv.snapshot() → KvEngine Snap
  │
  └─► 提交到 SchedPool 线程池执行
        └─► scheduler.process(snap, task)
```

**Latch 机制**：
- 按 key hash 分配 slot（避免全局锁）
- 同一 key 的写操作串行化
- 保证同一 key 不会被并发修改

---

## 阶段 ③：MVCC 写入处理

**路径**：`src/storage/txn/scheduler.rs::process_write()`

```
process_write(snapshot, task)
  │
  ▼ 构建 WriteContext
WriteContext { lock_mgr, concurrency_manager, statistics, ... }
  │
  ▼
command_process_write!(cmd, snapshot, context)
  │
  ▼ 调用具体命令的 process_write()
AcquirePessimisticLock::process_write(snap, context)
  │
  ├─► 创建 SnapshotReader（读取 CF_LOCK, CF_WRITE, CF_DEFAULT）
  ├─► 检查锁冲突:
  │     ├─► 有锁 + 非自己 → 返回 LockInfo（进入 LockManager 等待）
  │     ├─► 有锁 + 是自己 → 更新 TTL
  │     └─► 无锁 → 继续
  ├─► 检查写冲突:
  │     └─► commit_ts > start_ts 的已提交写入 → WriteConflict
  ├─► 创建 MvccTxn，构建 modifies:
  │     └─► txn.put_lock(key, Lock { ts, primary, ... })
  └─► 返回 WriteResult { to_be_write, pr, lock_info, ... }
```

**如果是 Prewrite**：
```
Prewrite::process_write(snap, context)
  ├─► 逐 key 检查
  │     ├─► SnapshotReader.load_lock() → 锁冲突检查
  │     ├─► SnapshotReader.get_write() → 写冲突检查
  │     └─► 1PC/2PC 分支
  ├─► MvccTxn.put_lock(key, Lock)
  │     └─► 生成 Modify::Put(CF_LOCK, encoded_key, lock_bytes)
  └─► 返回 WriteResult
```

**WriteResult 结构**：
```rust
WriteResult {
    ctx: Context,
    to_be_write: WriteData,     // 待写入的 modifies
    pr: ProcessResult,          // 处理结果
    lock_info: Option<LockInfo>,// 锁冲突信息
    released_locks: ReleasedLocks,
    lock_guards: Vec<LockGuard>,
    response_policy: ResponsePolicy,
}
```

**后续处理**：
```
如果有 lock_info:
  └─► LockManager::wait_for() → 注册等待 → 等锁释放/超时/死锁
      └─► 锁释放后 → 重新执行 acquire_lock

如果无冲突:
  └─► engine.async_write(to_be_write)  → 阶段 ④
```

---

## 阶段 ④：RaftKv 适配

**路径**：`components/cloud_server/src/raftkv.rs::async_write()`

```
RaftKv::async_write(ctx, batch, subscribed, on_applied)
  │
  ├─► modifies_to_requests(ctx, &mut batch)
  │     └─► 将 Modify 列表编码为 RaftCmdRequest
  │           每个 Modify::Put/Delete → Request { CmdType, key, value }
  │
  ├─► 构建 RaftCmdRequest:
  │     ├─► header: region_id, peer_id, term, epoch
  │     └─► custom_request: 编码后的修改
  │
  ├─► 创建回调 channel (WriteResFeed):
  │     ├─► proposed_cb: Raft propose 成功后通知
  │     └─► committed_cb: Raft commit 后通知
  │
  └─► router.send(cmd)
        └─► 发送到 RfStore RaftWorker
```

**Modify → Request 映射**：

| Modify | RaftCmdRequest |
|--------|----------------|
| `Put(CF_DEFAULT, key, value)` | `Request { Put, cf: "default", key, value }` |
| `Put(CF_LOCK, key, value)` | `Request { Put, cf: "lock", key, value }` |
| `Put(CF_WRITE, key, value)` | `Request { Put, cf: "write", key, value }` |
| `Delete(CF, key)` | `Request { Delete, cf, key }` |

**Txn File 特殊处理**：
- 如果 `batch.txn_file.is_some()` → 作为 CustomRequest 携带 TxnFile 元数据
- Txn File 数据已提前写入 DFS，Raft 只同步元数据

---

## 阶段 ⑤：Raft Propose + Ready

**路径**：`components/rfstore/src/store/peer_fsm.rs`

```
RaftWorker 循环:
  │
  ▼ 收到 RaftCmdRequest
PeerMsgHandler::on_raft_command(cmd)
  │
  ├─► pre_propose(cmd)
  │     └─► 检查 region epoch、peer 状态
  │
  ├─► peer.propose(cmd)
  │     └─► raft_group.propose(data) → entry 暂存到 pending
  │
  ▼ 下一个 tick
PeerFsm::on_raft_ready()
  │
  ├─► peer.raft_group.ready()
  │     └─► 返回 Ready { entries, hard_state, messages, ... }
  │
  ├─► 处理 committed entries:
  │     └─► 发送到 ApplyWorker
  │
  ├─► 构建 IoTask:
  │     ├─► WriteBatch { peer_batches: entries + state }
  │     └─► follower messages
  │
  ├─► IoTask 发送到 IoWorker channel
  │
  └─► 发送 follower messages (经 Transport → RaftClient)
```

---

## 阶段 ⑥：WAL 持久化

**路径**：`components/rfstore/src/store/peer_worker.rs::IoWorker`

```
IoWorker::run()
  │
  ▼ 从 channel 接收 IoTask
  │
  ├─► 合并多个 IoTask 的 WriteBatch
  │
  ▼
RfEngine::write(wb) / persist(wb)
  │
  ├─► Writer::append(entries)
  │     ├─► 序列化到 WAL buffer
  │     └─► 写入 sync WAL 文件
  │
  ├─► WAL fsync (确保持久化)
  │
  └─► 发送 PeerMsg::Persisted 回 RaftWorker
```

**持久化确认后**：
```
peer_fsm::on_persisted(persist_res)
  │
  ├─► 更新 raft 状态 (last_persist_index)
  ├─► 发送 AppendResponse 给 leader（如果自己是 follower）
  └─► 如果是 leader → 更新 follower 的 match_index → 可能推进 commit
```

---

## 阶段 ⑦：广播 + Commit

```
Leader 持久化后:
  │
  ├─► 发送 MsgAppend 给 followers（包含 entries）
  │
  ▼ Followers 持久化
Followers 回复 MsgAppendResponse
  │
  ▼ Leader 收到多数确认
raft_group.advance() → commit_index 推进
  │
  ▼ committed entries 可被 apply
发送 committed entries 给 ApplyWorker
```

---

## 阶段 ⑧：Apply 到 KvEngine

**路径**：`components/rfstore/src/store/apply.rs`

```
ApplyWorker 收到 committed entries
  │
  ▼
Applier::handle_apply_msg(entries)
  │
  ├─► 遍历 entries
  │
  ├─► 普通 KV 写入 (Put/Delete):
  │     ├─► 解码 RaftCmdRequest
  │     ├─► 写入 KvEngine
  │     └─► 更新 apply_state
  │
  ├─► ChangeSet 写入:
  │     ├─► KvEngine::prepare_change_set()
  │     │     ├─► Flush: 加载 L0Create → 注册 SSTable
  │     │     ├─► Compaction: 替换 SSTable 集合
  │     │     └─► Ingest: 加载外部 SSTable
  │     └─► 更新 shard 元数据
  │
  └─► 发送 MsgApplyResult 回 RaftWorker
        └─► 通知 callback → 回调到 gRPC 层
```

**Callback 链路**：

```
ApplyWorker → RaftWorker
  │
  ▼
PeerMsgHandler::on_apply_result(res)
  │
  ▼
执行 on_applied callback
  │
  ▼
WriteResFeed::notify_committed()
  │
  ▼
RaftKv::async_write 的返回 stream 产出 WriteEvent::Committed
  │
  ▼
Scheduler::finish_write()
  │
  ▼
callback(pr) → KVService 的 gRPC callback
  │
  ▼
gRPC response 序列化 → 发送给 Client
```

---

## Pessimistic Lock → Prewrite → Commit 完整时序

```
Client          KVService       Scheduler      RaftKv        RfStore        RfEngine      KvEngine
  │                │               │              │              │              │             │
  │─Lock(key)────►│               │              │              │              │             │
  │                │─sched_cmd───►│              │              │              │             │
  │                │               │─get_latch──►│              │              │             │
  │                │               │─process_wr──►│              │              │             │
  │                │               │              │─async_write─►│              │             │
  │                │               │              │              │─propose────►│             │
  │                │               │              │              │              │─WAL persist│
  │                │               │              │              │◄─persisted──│             │
  │                │               │              │              │─broadcast───│             │
  │                │               │              │              │─apply───────│────────────►│
  │                │               │◄─callback────│◄─applied────│              │             │
  │◄─Lock OK──────│               │              │              │              │             │
  │                │               │              │              │              │             │
  │─Prewrite─────►│─sched_cmd───►│              │              │              │             │
  │                │               │─process_wr──►│              │              │             │
  │                │               │              │─async_write─►│              │             │
  │                │               │              │              │─WAL─────────►│             │
  │                │               │              │              │─apply───────│────────────►│
  │◄─Prewrite OK─│◄─callback────│◄─applied────│              │              │             │
  │                │               │              │              │              │             │
  │─Commit───────►│─sched_cmd───►│              │              │              │             │
  │                │               │─MVCC commit─►│              │              │             │
  │                │               │              │─async_write─►│              │             │
  │                │               │              │              │─WAL─────────►│             │
  │                │               │              │              │─apply───────│────────────►│
  │◄─Commit OK───│◄─callback────│◄─applied────│              │              │             │
  │                │               │              │              │              │             │
```

## 性能关键路径

| 阶段 | 耗时因素 | 优化 |
|------|----------|------|
| gRPC | 网络延迟 | — |
| Latch | 同 key 并发 | 分 slot 减少冲突 |
| MVCC process_write | 磁盘读（snapshot read） | BlockCache 缓存 |
| Raft propose | 内存操作 | — |
| WAL persist | **fsync 延迟（最关键）** | 批量合并、双写异步 |
| Network broadcast | 跨节点网络 | gRPC 批量发送 |
| Apply | KvEngine 写入 | MemTable 内存写入 |

**WAL persist 是写延迟的主要决定因素**：一次写入需要等待 fsync 完成才能返回（多数节点持久化）。IoWorker 的批量合并是关键优化——多个 propose 合并到一次 fsync。

## 参考交叉

- [[rfstore#IoWorker]] — I/O 持久化详细实现
- [[rfstore#Apply]] — Apply 状态机详细实现
- [[rfengine#Writer]] — WAL 写入器详细实现
- [[storage#Scheduler]] — Scheduler 调度详细实现
- [[storage#MVCC]] — MVCC 读写详细实现
- [[cloud-server#RaftKv]] — RaftKv 适配层详细实现
- [[lock-manager]] — 锁等待和死锁检测

---PAGE: subsystems/backup---
# Backup — 备份流

> Backup Stream 组件负责变更数据捕获（CDC）和日志备份。
> 继承自 TiKV，配合 CSE 的 Native BR 使用。

## 概述

Backup Stream 基于 TiKV 的 CDC 组件，持续捕获数据变更并上传到 S3。配合 Native BR 实现增量备份。

## 核心路径

- `components/backup-stream/` — Backup Stream 实现
- `components/backup/` — Backup 通用库
- `components/cloud_worker/native_br.rs` — Native BR Worker

## 备份类型

| 类型 | 组件 | 描述 |
|------|------|------|
| 全量备份 | Native BR | 扫描所有数据，上传 SSTable |
| 增量备份 | Backup Stream | CDC 捕获变更，上传到 S3 |
| 归档 | Archive | 长期备份归档 |

## 与标准 TiKV 的差异

- Native BR 是 CSE 内置的 Rust 实现（替代 Go 版 BR）
- 备份数据直接写入 S3/DFS
- 支持轻量级备份（Lightweight BR）

---PAGE: subsystems/cloud-server---
# Cloud Server — 服务入口与 gRPC

> Cloud Server 是 CSE 的服务入口组件，负责启动所有子系统、gRPC 服务、HTTP status server、
> RaftKv 适配层等。是 CSE 对外的统一接口。

## 概述

Cloud Server 替代标准 TiKV 的 server 组件，在 TiKV server 基础上增加了 CSE 特定的初始化逻辑（KvEngine/RfEngine/RfStore 初始化）和定制的 gRPC 服务。

## 核心组件

### TikvServer（`tikv_server.rs`，1786 行）

CSE 的主入口，负责启动所有组件：

```
TikvServer::run_tikv()
  ├─► 解析配置
  ├─► 初始化 PD client
  ├─► init_kv_engine()          # 初始化 KvEngine（DFS/S3/BlockCache）
  ├─► init_rf_engine()          # 初始化 RfEngine
  ├─► setup rfstore             # 创建 RaftBatchSystem
  ├─► init storage layer        # 初始化 Storage (MVCC/Txn)
  ├─► init coprocessor          # 初始化 Coprocessor
  ├─► init cloud_worker         # 初始化 Cloud Worker
  ├─► start_server()            # 启动 gRPC 服务
  └─► start_status_server()     # 启动 HTTP status server
```

### RaftKv（`raftkv.rs`，1719 行）

Storage 层与 Raft 层的适配器，将 KV 操作转换为 Raft 命令：

| 核心方法 | 职责 |
|----------|------|
| `write()` | 将 WriteData 转换为 RaftCmdRequest 并 propose |
| `snapshot()` | 获取 Region 快照 |
| `async_write()` | 异步写入 |
| `pre_write()` | Prewrite 优化（Txn File 支持） |

关键实现：
- 将 `Modify` 列表编码为 `RaftCmdRequest`
- 支持 `CustomRequest`（ChangeSet 等 CSE 特有请求）
- `ReadIndex` 读取保证线性一致性

### Service/KV（`service/kv.rs`，2055 行）

gRPC KV 服务实现，处理所有 KV RPC：

| 服务 | 描述 |
|------|------|
| `kv_get` | 读取 |
| `kv_scan` | 范围扫描 |
| `kv_prewrite` | Prewrite |
| `kv_commit` | Commit |
| `kv_pessimistic_lock` | 悲观锁 |
| `kv_batch_get` | 批量读取 |
| `kv_pessimistic_rollback` | 悲观回滚 |
| `kv_cleanup` | 清理锁 |
| `kv_batch_rollback` | 批量回滚 |
| `kv_txn_heart_beat` | 事务心跳 |
| `kv_check_txn_status` | 事务状态检查 |
| `kv_scan_lock` | 扫描锁 |

Service 结构体持有：
- `storage: Storage<RaftKv, L, F>` — Storage 层
- `copr: Endpoint<RaftKv>` — Coprocessor
- `ch: T` — Raft 路由器

### RaftClient（`raft_client.rs`，1049 行）

Raft 消息的客户端，负责与其他 CSE 节点通信：

| 功能 | 描述 |
|------|------|
| `send_raft_msg()` | 发送 Raft 消息 |
| 连接管理 | 管理 gRPC 连接池 |
| 批量发送 | 批量聚合 Raft 消息 |
| 背压 | 流控机制 |

### Node（`node.rs`，416 行）

节点管理，与 PD 交互：

| 功能 | 描述 |
|------|------|
| `start()` | 启动节点，注册到 PD |
| region heartbeat | 定期向 PD 报告 region 状态 |
| store heartbeat | 定期向 PD 报告 store 状态 |

### Setup（`setup.rs`，350 行）

初始化辅助，包含：
- 配置加载
- 日志初始化
- 安全初始化

### Server（`server.rs`，435 行）

HTTP/HTTPS 服务器封装（Cloud Worker 的 HTTP 接口）。

### StatusServer（`status_server/`）

HTTP 状态服务器，提供调试/管理接口：

| 接口 | 描述 |
|------|------|
| `/metrics` | Prometheus 指标 |
| `/status` | 服务状态 |
| `POST /kvengine/compactor` | 触发 compaction |
| `cse-ctl` 相关接口 | 管理操作 |

### Transport（`transport.rs`，58 行）

Raft 消息的传输层抽象。

## 关键流程

### 启动流程

```
main() → run_tikv(config)
  │
  ▼
TikvServer::new()
  ├─► 配置校验
  ├─► PD client 初始化
  └─► Security manager 初始化
  │
  ▼
TikvServer::setup()
  ├─► init_kv_engine()
  │     ├─► 创建 DFS (S3Fs/CacheFs)
  │     ├─► 创建 BlockCache
  │     └─► 创建 KvEngine
  ├─► init_rf_engine()
  │     └─► RfEngine::open()
  ├─► 创建 RaftBatchSystem
  │     ├─► Store/Peer channel
  │     └─► 注册 meta_change_listener
  ├─► init rfstore (load_peers)
  ├─► init Storage (MVCC/Txn/Scheduler)
  ├─► init Coprocessor Endpoint
  ├─► init Cloud Worker
  ├─► start_server() (gRPC)
  └─► start_status_server() (HTTP)
```

### 写请求处理

```
gRPC Request
  │
  ▼
service/kv.rs::kv_prewrite()
  │
  ▼
storage.async_prewrite(prewrite)
  │
  ▼
scheduler.run(cmd)
  │
  ▼
cmd.process_write()  # MVCC 写入
  │
  ▼
engine.async_write(writes)  # RaftKv
  │
  ▼
raftkv.write() → 构建 RaftCmdRequest
  │
  ▼
rfstore_router.send(cmd)  # 发送到 RfStore
  │
  ▼
peer.propose()  # Raft propose
```

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `tikv_server.rs` | 1786 | 主入口、组件初始化 |
| `raftkv.rs` | 1719 | RaftKv 适配层 |
| `service/kv.rs` | 2055 | gRPC KV 服务 |
| `raft_client.rs` | 1049 | Raft 消息客户端 |
| `node.rs` | 416 | 节点管理（PD 交互） |
| `setup.rs` | 350 | 初始化辅助 |
| `server.rs` | 435 | HTTP 服务器 |
| `status_server/` | — | HTTP 状态服务 |
| `service/batch.rs` | 320 | 批量请求处理 |
| `service/sst_service.rs` | 722 | SST 导入服务 |
| `transport.rs` | 58 | Transport 抽象 |
| `resolve.rs` | 300 | PD 地址解析 |
| `memory.rs` | 37 | 内存工具 |
| `mock_kv_engine.rs` | 238 | Mock KvEngine（测试） |

---PAGE: subsystems/cloud-worker---
# Cloud Worker — 后台任务

> Cloud Worker 是 CSE 新增的后台工作进程，独立于主 Server 进程运行。
> 负责备份恢复、数据加载、Schema 管理、GC、远程协处理器、Worker 扩缩等后台任务。

## 概述

Cloud Worker 以独立二进制（`tikv-worker`）运行，通过 gRPC 与主 Server 通信。这种设计实现了存算分离架构下的资源隔离——计算密集型后台任务不影响主服务延迟。

## 核心组件

### Server（`server.rs`）

Worker 服务入口：

```
tikv-worker main()
  ├─► 解析配置
  ├─► 连接 PD
  ├─► 启动 gRPC 服务
  └─► 注册各 worker 模块
```

### Native BR（`native_br.rs`）

原生备份恢复，CSE 特有功能：

| 操作 | 描述 |
|------|------|
| 全量备份 | 扫描所有 SSTable，上传到 S3 |
| 增量备份 | 基于时间戳范围扫描 |
| 恢复 | 从 S3 下载 SSTable，ingest 到 KvEngine |

备份流程：
```
1. 获取集群 backup meta
2. 扫描 KvEngine SSTable
3. 上传到 S3（DFS）
4. 写入 backup meta
```

### Load Data（`load_data.rs`）

数据加载 worker，处理批量数据导入：

| 功能 | 描述 |
|------|------|
| 接收导入请求 | 从 gRPC 接收 SSTable |
| 写入 KvEngine | 通过 WriteSst 接口 |
| 进度追踪 | 跟踪导入进度 |

### Remote Coprocessor（`remote_cop.rs`）

远程协处理器执行器：

| 功能 | 描述 |
|------|------|
| 接收 DAG 请求 | 从主 Server 接收 |
| 执行计算 | 在 Worker 进程执行 |
| 返回结果 | 返回 SelectResponse |

优势：
- 隔离计算资源，不影响主 Server 延迟
- 可独立扩缩 Worker 数量

### Schema Manager（`schema_manager.rs`）

Schema 管理器：

| 功能 | 描述 |
|------|------|
| Schema 同步 | 从 TiDB/PD 同步表 Schema |
| Schema 构建 | 构建新 Schema 文件并上传 S3 |
| 版本管理 | 跟踪 schema_version 变更 |
| Keyspace 级管理 | 按 keyspace 管理 Schema |

Schema 同步流程：
```
1. 检查当前 schema_version
2. 如果落后 → 从 PD 获取最新 table_infos
3. 构建 schema 文件 → 上传 S3
4. 更新 meta_file 中的 version
```

### Local GC（`local_gc.rs`）

本地垃圾回收：

| 功能 | 描述 |
|------|------|
| SSTable GC | 清理无用 SSTable 文件 |
| Blob GC | 清理无用 Blob 文件 |
| IA GC | 清理无用增量归档 |
| DFS GC | 清理 S3 上的过期文件 |

### Write SST（`write_sst.rs`）

SSTable 写入服务：

| 功能 | 描述 |
|------|------|
| 构建 SSTable | 将 KV 数据构建为 SSTable |
| 上传到 DFS | 将 SSTable 上传到 S3 |
| Ingest | 通知主 Server ingest SSTable |

### Worker Scaler（`worker_scaler.rs`）

Worker 自动扩缩：

| 策略 | 描述 |
|------|------|
| 基于 QPS | 根据请求 QPS 调整 Worker 数量 |
| 基于队列深度 | 根据请求队列长度扩缩 |
| 最小/最大限制 | 限制 Worker 数量范围 |

### Txn Chunk（`txn_chunk.rs`）

事务数据块管理。

### Worker Limiter（`worker_limiter.rs`）

Worker 级别限流器，防止单个 Worker 占用过多资源。

### Common（`common.rs`）

公共工具函数。

### Error（`error.rs`）

错误类型定义。

### Metrics（`metrics.rs`）

Prometheus 指标定义。

## 配置

Cloud Worker 相关配置：

| 配置 | 描述 |
|------|------|
| `backup_config` | 备份配置（S3 路径、并发等） |
| `schema_manager` | Schema 管理配置 |
| `txn_chunk_manager` | Txn Chunk 配置 |
| `local_gc` | 本地 GC 配置 |
| `replication_worker` | 复制 Worker 配置 |

## 源码索引

| 文件 | 职责 |
|------|------|
| `lib.rs` | 模块定义 |
| `server.rs` | Worker 服务入口 |
| `native_br.rs` | 原生备份恢复 |
| `load_data.rs` | 数据加载 |
| `remote_cop.rs` | 远程协处理器 |
| `schema_manager.rs` | Schema 管理 |
| `local_gc.rs` | 本地 GC |
| `write_sst.rs` | SSTable 写入 |
| `worker_scaler.rs` | Worker 扩缩 |
| `txn_chunk.rs` | 事务数据块 |
| `worker_limiter.rs` | Worker 限流 |
| `common.rs` | 公共工具 |
| `error.rs` | 错误定义 |
| `metrics.rs` | 指标 |

## 运行

```bash
# 启动 Worker
./tikv-worker --pd-endpoints="..." --addr="..."

# WorkerScaler 会根据负载自动调整 Worker 数量
```

---PAGE: subsystems/coprocessor---
# Coprocessor — 协处理器

> CSE 的协处理器继承自 TiKV，负责在存储节点执行计算下推（DAG 请求、统计信息收集、校验和）。
> 新增了 Remote Coprocessor 支持。

## 概述

Coprocessor 接收来自 TiDB 的下推计算请求，在存储节点本地执行过滤、聚合等操作，减少网络传输。CSE 新增了将 coprocessor 请求下推到独立 Worker 进程的能力。

## 核心组件

### Endpoint（`endpoint.rs`）

Coprocessor 入口，管理请求处理：

| 字段 | 职责 |
|------|------|
| `read_pool` | 读线程池 |
| `semaphore` | 并发限制 |
| `concurrency_manager` | 并发管理 |

请求类型常量：
- `REQ_TYPE_DAG = 103` — DAG 查询
- `REQ_TYPE_ANALYZE = 104` — 统计分析
- `REQ_TYPE_CHECKSUM = 105` — 校验和

### DAG Handler（`dag/mod.rs`）

DAG 请求处理器构建器：

```rust
DagHandlerBuilder {
    req: DagRequest,
    ranges: Vec<KeyRange>,
    store: S,
    deadline: Deadline,
    // ...
}
```

构建 `RequestHandler`，执行 DAG 计算图。

### DAG Storage（`dag/storage_impl.rs`）

`TikvStorage` 适配器，将 KV 存储操作适配为 DAG 执行所需的接口。

### Remote Dispatcher（`remote_dispatcher.rs`）

CSE 新增组件，支持将 coprocessor 请求远程下推：

```
本地 Coprocessor 请求
  │
  ├──► 本地执行（默认）
  │
  └──► Remote DAG Dispatcher（如果启用）
         ├─► 构建远程 coprocessor 请求
         ├─► 发送到 cloud_worker/remote_cop.rs
         └─► 在独立 Worker 进程执行
```

| 类型 | 描述 |
|------|------|
| `RemoteRequest` | 远程请求封装 |
| `RemoteContext` | 远程上下文 |
| `RemoteDagDispatcher` | 远程 DAG 分发器 |

### Statistics（`statistics/`）

统计信息收集组件：

| 文件 | 职责 |
|------|------|
| `histogram.rs` | 直方图统计 |
| `cmsketch.rs` | Count-Min Sketch |
| `fmsketch.rs` | FM Sketch（基数估计） |
| `analyze.rs` | ANALYZE 命令执行 |

### Interceptors（`interceptors/`）

请求拦截器：

| 拦截器 | 职责 |
|--------|------|
| `deadline.rs` | 超时检查 |
| `tracker.rs` | 请求追踪 |
| `concurrency_limiter.rs` | 并发限制 |

### Cache（`cache.rs`）

Coprocessor 请求缓存，避免重复计算。

### Tracker（`tracker.rs`）

请求追踪，记录执行详情。

### Coprocessor V2（`src/coprocessor_v2/`）

插件式协处理器：

| 文件 | 职责 |
|------|------|
| `endpoint.rs` | V2 入口 |
| `plugin_registry.rs` | 插件注册 |
| `config.rs` | 配置 |
| `raw_storage_impl.rs` | 原始存储实现 |

## 请求处理流程

```
TiDB 发送 Coprocessor Request
  │
  ▼
service/kv.rs → copr.handle_request()
  │
  ▼
Endpoint::handle_request()
  ├─► 解析请求（DAG/Analyze/Checksum）
  ├─► 检查缓存
  ├─► 获取 semaphore permit
  │
  ├─► 本地执行路径:
  │     ├─► DagHandlerBuilder::build()
  │     ├─► 执行 DAG → 返回 SelectResponse
  │     └─► 或执行 Analyze/Checksum
  │
  └─► 远程执行路径 (CSE):
        ├─► try_remote_dag_handler()
        ├─► RemoteDagDispatcher
        └─► 发送到 cloud_worker
```

## 源码索引

| 文件 | 职责 |
|------|------|
| `endpoint.rs` | 入口 |
| `dag/mod.rs` | DAG 处理器 |
| `dag/storage_impl.rs` | 存储适配 |
| `remote_dispatcher.rs` | 远程下推（CSE 新增） |
| `statistics/` | 统计信息 |
| `interceptors/` | 拦截器 |
| `cache.rs` | 请求缓存 |
| `tracker.rs` | 追踪器 |
| `readpool_impl.rs` | 读线程池 |
| `config_manager.rs` | 配置管理 |
| `error.rs` | 错误处理 |
| `metrics.rs` | 指标 |
| `checksum.rs` | 校验和 |

## CSE 新增功能

1. **Remote Coprocessor**：将 DAG 请求下推到独立 Worker 进程
2. **SIZE_DISCOUNT_PERCENT**：cop-worker 上的请求 RU 折扣
3. **prefetch_ia_remote_segments**：IA 段预取优化

---PAGE: subsystems/gc-worker---
# GC Worker — 垃圾回收

> GC Worker 负责 MVCC 数据的垃圾回收，清理 safe point 之前的过期版本、残留锁和删除范围。
> 位于 `src/server/gc_worker/`，共 5635 行。

## 概述

MVCC 每次写入产生新版本，旧版本在 GC safe point 之后可清理。CSE 的 GC 通过两个互补机制完成：

1. **主动 GC**：GC Worker 定期扫描，按 key 清理过期版本
2. **被动 GC**：Compaction Filter 在 RocksDB compaction 时就地清理 MVCC 旧版本

两种机制协同工作：Compaction Filter 覆盖大部分常规清理，GC Worker 处理残留锁和大范围删除。

## 核心组件

### GcWorker（`gc_worker.rs`，2712 行）

GC 任务执行器，运行在独立线程中。

**GcTask 枚举**：

| 变体 | 描述 |
|------|------|
| `Gc { region, safe_point }` | 对整个 Region 执行 GC |
| `GcKeys { keys, safe_point }` | 对指定 key 列表执行 GC |
| `RawGcKeys { keys, safe_point }` | Raw KV 模式的 GC |
| `UnsafeDestroyRange` | 危险：直接删除 key 范围 |
| `PhysicalScanLock { ... }` | 物理扫描残留锁 |
| `OrphanVersions { ... }` | 处理 Compaction Filter 产生的孤儿版本 |
| `Validate |` | 验证 GC 状态 |

**GcWorker 结构体**：

```rust
pub struct GcWorker<E: KvEngine> {
    db: E,
    scheduler: Scheduler<GcTask<E>>,
    gc_manager_handle: Option<GcManagerHandle>,
    safe_point: Arc<AtomicU64>,      // 当前 safe point（与 compaction filter 共享）
    concurrency_manager: ConcurrencyManager,
    // ...
}
```

关键方法：
| 方法 | 描述 |
|------|------|
| `start()` | 启动 GC Worker 线程 |
| `stop()` | 停止 |
| `gc(&self, region, safe_point)` | 同步 GC 一个 Region |
| `async_gc()` | 异步 GC |

**GC 执行流程**（`sync_gc()`）：

```
sync_gc(region, safe_point)
  │
  ▼
MvccReader::new(snap)            # 创建 MVCC 读取器
  │
  ▼ 遍历 Region 中的 key
for each key:
  │
  ├─► scan_locks()               # 扫描该 key 的所有锁
  │     ├─ 如果有锁且 lock.ts < safe_point → ResolveLock（删除过期锁）
  │     └─ 如果有锁且 lock.ts >= safe_point → 跳过（锁还在使用）
  │
  ├─► scan_writes()              # 扫描该 key 的所有 Write 记录
  │     ├─ 保留最新版本（最新的 Put/Delete）
  │     └─ 删除 safe_point 之前的旧版本
  │
  └─► batch_delete()             # 批量删除过期版本
```

### GcManager / AutoGcManager（`gc_manager.rs`，964 行）

自动 GC 管理器，定期轮询 PD 获取 safe point 并触发逐 Region GC。

**AutoGcConfig**：

| 字段 | 描述 |
|------|------|
| `safe_point_provider` | Safe point 提供者（PD） |
| `region_info_provider` | Region 信息提供者 |
| `self_store_id` | 本 Store ID |
| `poll_safe_point_interval` | 轮询间隔（默认 10s） |
| `always_check_safe_point` | 是否每次 GC 前检查 safe point |

**自动 GC 流程**：

```
AutoGcManager::new() → 启动后台线程
  │
  ▼ 循环
loop {
  1. poll PD → 获取当前 safe_point
  2. 如果 safe_point 未变化 → sleep → 继续
  3. 如果 safe_point 更新:
     a. 获取本 Store 所有 Region
     b. 逐 Region 提交 GcTask::Gc
     c. 等待所有 Region GC 完成
  4. sleep(poll_interval) → 继续
}
```

关键实现细节：
- **Region 顺序**：按 Region ID 顺序执行，避免热点
- **Safe point 检查**：GC 过程中 safe point 可能被更新，`always_check_safe_point` 控制是否中途检查
- **错误处理**：单个 Region GC 失败不影响其他 Region

### WriteCompactionFilter（`compaction_filter.rs`，1156 行）

RocksDB compaction 时的 MVCC 清理过滤器，**这是 GC 的主要路径**。

**原理**：RocksDB compaction 时遍历所有 key-value，Compaction Filter 可决定丢弃（过滤）某些 key-value，实现就地清理。

**GcContext**（全局上下文）：

```rust
pub struct GcContext {
    db: RocksEngine,
    safe_point: Arc<AtomicU64>,       // GC safe point（与 GcWorker 共享）
    gc_scheduler: Scheduler<GcTask>,  // 用于派发孤儿版本
    region_info_provider: Arc<dyn RegionInfoProvider>,
}
```

**WriteCompactionFilter::filter_v2() 核心逻辑**：

```
compaction 遍历每个 key:
  │
  ▼
解析 MVCC Write 记录
  │
  ├─► 如果 key.commit_ts > safe_point → 保留（还在使用）
  │
  ├─► 如果是最新版本（最新的 Put） → 保留
  │
  ├─► 如果是 Delete + 足够旧 → 可删除
  │     └─► 如果是删除且其 default CF 对应值已无引用 → 删除 default CF 值
  │
  ├─► 如果是 Rollback → 可删除
  │
  ├─► 如果是旧版本 Put → 删除（MVCC 过期版本）
  │     └─► 同时删除 default CF 中对应的数据
  │
  └─► 孤儿版本处理:
        ├─► Compaction 中无法完整清理的版本
        └─► 发送到 GcWorker 作为 OrphanVersions 任务异步清理
```

**关键指标**：
- `GC_COMPACTION_FILTER_MVCC_DELETION_HANDLED` — Compaction 过滤成功清理的版本数
- `GC_COMPACTION_FILTER_MVCC_DELETION_WASTED` — 未能清理的版本数
- `GC_COMPACTION_FILTER_ORPHAN_VERSIONS` — 孤儿版本数

### RawKvCompactionFilter（`rawkv_compaction_filter.rs`，561 行）

Raw KV 模式的 compaction filter，处理 TTL 过期和版本清理。

### Config（`config.rs`，82 行）

| 配置 | 默认值 | 描述 |
|------|--------|------|
| `gc_worker_count` | 1 | GC Worker 线程数 |
| `enable_compaction_filter` | true | 是否启用 compaction filter GC |
| `compaction_filter_period` | — | compaction filter 检查周期 |

## 两种 GC 机制对比

| 维度 | GC Worker（主动） | Compaction Filter（被动） |
|------|-------------------|--------------------------|
| 触发 | 定时轮询 PD | 每次 RocksDB compaction |
| 清理范围 | 按 Region 扫描 | 按 SSTable compaction 范围 |
| 优点 | 精确、可处理锁 | 零额外 I/O、实时 |
| 缺点 | 额外扫描开销 | 无法处理残留锁 |
| 覆盖 | 所有 GC 场景 | 常规版本清理 |

## 与 CSE 的交互

1. **KvEngine 层面**：GC Worker 通过 RaftKv 执行 GC 写入，与标准 TiKV 相同
2. **Local GC**：`cloud_worker/local_gc.rs` 负责 S3/DFS 上无用文件的清理（SSTable、BlobTable、IA）
3. **Compaction Filter**：在 KvEngine compaction 过程中触发（CSE 使用自研 KvEngine，compaction 逻辑在 `kvengine/compaction.rs` 中）

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `gc_worker.rs` | 2712 | GcWorker 主逻辑、GcTask 定义、sync_gc 执行 |
| `gc_manager.rs` | 964 | AutoGcManager、自动 GC 轮询和触发 |
| `compaction_filter.rs` | 1156 | WriteCompactionFilter、MVCC compaction GC |
| `rawkv_compaction_filter.rs` | 561 | Raw KV compaction filter |
| `config.rs` | 82 | GcConfig |
| `mod.rs` | 160 | 模块导出 |

---PAGE: subsystems/kvengine---
# KvEngine — KV 存储引擎

> KvEngine 是 CSE 的自定义 KV 存储引擎，替代标准 TiKV 的 RocksDB。
> 基于 MemTable + SSTable 架构，内置 Blob Store、Txn File、DFS(S3) 支持。
> 约 32K LOC，是 CSE 最大的定制组件。

## 概述

KvEngine 实现了一个面向存算分离架构的 LSM-Tree 存储引擎。核心设计特点：
- **MemTable → SSTable → S3** 的数据流
- **ChangeSet** 机制：元数据变更通过 Raft 共识同步
- **Blob Store**：大值分离存储，减少写放大
- **DFS 抽象**：统一 S3/本地文件系统访问
- **Columnar/Table/Blob 三种表格式**

## 核心架构

```
┌────────────────────────────────────────────────────────┐
│                    KvEngine                             │
│                                                        │
│  ┌─────────────┐    ┌──────────────┐  ┌────────────┐ │
│  │  MemTable    │───►│  Flush Worker│  │ Compaction │ │
│  │  (内存写入)  │    │  (刷盘)      │  │  Worker    │ │
│  └─────────────┘    └──────┬───────┘  └─────┬──────┘ │
│                            │                 │         │
│  ┌─────────────────────────▼─────────────────▼──────┐ │
│  │                Table Layer                       │ │
│  │  SSTable │ BlobTable │ ColumnarTable │ TxnFile  │ │
│  └─────────────────────────┬───────────────────────┘ │
│                            │                          │
│  ┌─────────────────────────▼───────────────────────┐ │
│  │                    DFS Layer                     │ │
│  │      S3Fs │ CacheFs │ RemoteCached              │ │
│  └─────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────┘
```

## 核心组件

### MemTable（`table/memtable/`）

内存写入缓冲，支持并发写入：

| 组件 | 职责 |
|------|------|
| `Arena` | 内存分配器（block-based） |
| `CfTable` | Column Family Table（默认/锁/写） |
| `MemTable` | 单个 shard 的内存表 |

关键参数：
- `MEM_TABLE_MAX_SIZE = 128MB`：单个 memtable 最大大小
- `DEFAULT_SOFT_REGION_MEM_USAGE_LIMIT_MB = 256`：软内存限制
- `DEFAULT_HARD_REGION_MEM_USAGE_LIMIT_MB = 512`：硬内存限制

### SSTable（`table/sstable/`）

排序字符串表，持久化存储格式：

| 组件 | 职责 |
|------|------|
| `Builder` | SSTable 构建器（写入） |
| `Reader` | SSTable 读取器 |
| `BlockCache` | 块缓存 |
| `SSTable` | 表接口抽象 |

### BlobTable（`table/blobtable/`）

大值存储，减少 compaction 写放大：

| 特点 | 描述 |
|------|------|
| 独立存储 | 大值存储在 BlobTable，SSTable 只保留 key + 引用 |
| 级别 | L0-Ln 都可有 BlobTable |
| GC | Blob GC 独立于 SSTable compaction |
| 压缩 | 支持 ZSTD 压缩 |

### TxnFile（`table/txn_file.rs`）

基于文件的事务优化：

| 特点 | 描述 |
|------|------|
| 批量写入 | 事务数据以文件形式批量写入 |
| 引用计数 | SSTable 引用 TxnFile，避免重复写入 |
| GC | 事务完成后清理 TxnFile |

### Columnar（`table/columnar/`）

列式存储格式，用于分析查询。

### VectorIndex（`table/vector_index.rs`）

向量索引，支持向量搜索。

### IA（Incremental Archive）（`ia/`）

增量归档管理：

| 组件 | 职责 |
|------|------|
| `ia_file.rs` | IA 文件管理 |
| `manager.rs` | IA 管理器 |
| `queue.rs` | IA 队列 |
| `gc.rs` | IA GC |
| `types.rs` | 类型定义 |

## Flush 流程（`flush.rs`）

```
MemTable 写满
    │
    ▼ 触发 Flush
FlushTask {
    shard_id, shard_ver,
    normal: CfTable,      # 内存表数据
    encryption_key,
}
    │
    ▼
构建 SSTable (Builder)
    ├─► L0Create (SSTable 元数据)
    ├─► BlobCreate (BlobTable 元数据，如果启用)
    └─► 写入 DFS (S3)
    │
    ▼
构建 ChangeSet { flush: { l0_create, blob_tables } }
    │
    ▼ 通过 Raft 提交
RfStore Apply → 应用到所有副本
```

## Compaction 流程（`compaction.rs`）

KvEngine 支持两种 compaction：

| 类型 | 描述 |
|------|------|
| **Minor Compaction** | L0 → Ln，常规 LSM 压缩 |
| **Major Compaction** | 全量压缩，清理 tombstone 和过期数据 |

```
触发 Compaction
    │
    ▼
选择输入文件（基于 size ratio / tombstone ratio）
    │
    ▼
构建 CompactionRequest
    ├─► input file IDs
    ├─► target level
    └─► compaction config
    │
    ▼
执行 compaction（读取 → 合并 → 写入新 SSTable）
    │
    ▼
构建 ChangeSet { compaction: { table_creates, table_deletes } }
    │
    ▼ 通过 Raft 提交
RfStore Apply → 应用到所有副本
```

### Compaction 关键参数

| 参数 | 默认值 | 描述 |
|------|--------|------|
| `COMPACTION_TOMBS_RATIO` | 0.3 | 触发 compaction 的 tombstone 比例 |
| `COMPACTION_TOMBS_COUNT` | 10000 | 触发 compaction 的 tombstone 数量 |

## DFS 层（`dfs/`）

分布式文件系统抽象层，支持 S3 存储：

| 组件 | 职责 |
|------|------|
| `s3.rs` | S3 文件系统实现 |
| `s3_overlay.rs` | S3 覆盖层 |
| `remote_cached.rs` | 远程缓存（本地缓存 S3 数据） |
| `config.rs` | DFS 配置 |
| `Dfs` trait | DFS 抽象接口 |

## Meta 管理（`meta.rs`）

KvEngine 的元数据管理，包括：

| 功能 | 描述 |
|------|------|
| Shard 管理 | 按 shard_id 维护元数据 |
| 文件索引 | SSTable/BlobTable 文件索引 |
| ChangeSet 验证 | 检查文件 overlap 等合法性 |
| Major Compaction | 全量压缩的元数据更新 |

## Engine Trait（`engine_trait.rs`）

实现 `engine_traits::KvEngine` trait，与 TiKV Storage 层对接：

| 方法 | 职责 |
|------|------|
| `get_value()` | 读取 key |
| `get()` | 范围扫描 |
| `write()` | 写入 |

## 配置（`config.rs`）

| 配置 | 描述 |
|------|------|
| `PerKeyspaceConfig` | 每个 keyspace 的配置（split_size_factor、enable_blob） |
| `MEM_TABLE_MAX_SIZE` | MemTable 最大 128MB |
| `BlockCacheType` | 块缓存类型 |
| `ChecksumType` | 校验类型 |

## Prepare 流程（`prepare.rs`）

`prepare_change_set()` 是 KvEngine 应用 ChangeSet 的核心函数：

```
接收到 ChangeSet
    ├─► Flush: 加载 L0Create → 下载 SSTable → 注册到 shard
    ├─► Compaction: 加载新 SSTable → 下载 → 注册 → 删除旧文件
    ├─► Snapshot: 恢复快照
    └─► Ingest: 加载外部 SSTable
```

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `table/table.rs` | 1518 | 表核心逻辑 |
| `table/txn_file.rs` | 2754 | Txn File 实现 |
| `table/vector_index.rs` | 1247 | 向量索引 |
| `table/memtable/` | — | MemTable 实现 |
| `table/sstable/` | — | SSTable 实现 |
| `table/blobtable/` | — | Blob Store 实现 |
| `table/columnar/` | — | 列式存储 |
| `flush.rs` | — | Flush 流程 |
| `compaction.rs` | — | Compaction 流程 |
| `meta.rs` | — | 元数据管理 |
| `engine.rs` | — | Engine 主入口 |
| `engine_trait.rs` | — | Engine trait 实现 |
| `prepare.rs` | — | ChangeSet 准备/应用 |
| `config.rs` | — | 配置 |
| `dfs/` | — | DFS 层（S3/缓存） |
| `ia/` | — | 增量归档 |

## 与 RocksDB 的关键差异

1. **无本地持久化**：所有数据最终存储在 S3/DFS
2. **ChangeSet 共识**：元数据变更通过 Raft 同步（非本地 WAL）
3. **Blob Store**：内置大值分离存储
4. **存算分离**：计算节点无状态，可任意扩缩
5. **Txn File**：基于文件的事务优化（非 RocksDB WriteBatch）
6. **Columnar**：内置列式存储支持

---PAGE: subsystems/lock-manager---
# Lock Manager — 锁管理器

> Lock Manager 负责悲观事务的锁等待管理和死锁检测。
> 位于 `src/server/lock_manager/`，共 3620 行。

## 概述

在悲观事务模式下，多个事务可能争用同一行的锁。Lock Manager 负责：
1. **等待管理**：事务遇到锁时进入等待队列
2. **死锁检测**：检测循环等待并回滚其中一个事务
3. **锁唤醒**：锁释放时唤醒等待者
4. **Pipeline 优化**：支持悲观锁的 pipelined 写入

## 架构

```
┌────────────────────────────────────────────────────────┐
│                    LockManager                          │
│                                                        │
│  ┌──────────────────────┐  ┌─────────────────────────┐│
│  │   WaiterManager      │  │   Deadlock Detector     ││
│  │   (等待管理线程)      │  │   (死锁检测线程)         ││
│  │                      │  │                         ││
│  │  key → [Waiter...]   │  │  detect_table:          ││
│  │  Delay (超时定时器)   │  │    ts → Locks           ││
│  │  wake_up / cancel    │  │  role-based 激活        ││
│  └──────────┬───────────┘  └───────────┬─────────────┘│
│             │                           │              │
│             └──────── gRPC ─────────────┘              │
│                    WaitForEntry 交换                    │
└────────────────────────────────────────────────────────┘
```

LockManager 运行两个独立线程：
- **WaiterManager 线程**：管理等待队列、超时、唤醒
- **Detector 线程**：死锁检测（仅 Leader 节点活跃检测）

## 核心组件

### LockManager（`mod.rs`，576 行）

顶层结构体，持有两个 Worker 的句柄：

```rust
pub struct LockManager {
    waiter_mgr_worker: Option<FutureWorker<waiter_manager::Task>>,
    detector_worker: Option<FutureWorker<deadlock::Task>>,
    waiter_mgr_scheduler: WaiterMgrScheduler,
    detector_scheduler: DetectorScheduler,
    waiter_count: Arc<AtomicUsize>,
    token_allocator: Arc<AtomicU64>,
    pipelined: Arc<AtomicBool>,              // pipelined 悲观锁
    in_memory: Arc<AtomicBool>,              // 内存锁
    wake_up_delay_duration_ms: Arc<AtomicU64>,
}
```

关键方法（实现 `LockManagerTrait`）：

| 方法 | 描述 |
|------|------|
| `acquire_locks()` | 悲观锁获取（可能等待） |
| `wait_for()` | 注册锁等待 |
| `update_wait_for()` | 更新等待信息 |
| `wake_up()` | 锁释放时唤醒等待者 |
| `has_waiter()` | 是否有等待中的事务 |
| `cycle_waiter()` | 死锁回滚时清理 |

**Pipelined 悲观锁**：
- `pipelined = true` 时，悲观锁写入不等待 Raft apply 完成就返回
- 减少悲观锁延迟，但可能在节点故障时丢失锁

**内存锁（In-memory pessimistic lock）**：
- `in_memory = true` 时，悲观锁仅存在内存中
- 不经过 Raft，延迟最低
- 节点重启后锁丢失

### WaiterManager（`waiter_manager.rs`，1141 行）

管理等待锁的事务队列。

**Waiter 结构体**：

```rust
struct Waiter {
    start_ts: TimeStamp,          // 等待事务的 start_ts
    wait_for_ts: TimeStamp,       // 等待的锁持有者 ts
    key: Vec<u8>,                 // 等待的 key
    hash: u64,                    // key hash（用于死锁检测）
    lock_digest: LockDigest,      // 锁摘要
    delay: Delay,                 // 超时定时器
    diagnostic_ctx: DiagnosticContext,
    cancel_cb: CancellationCallback,  // 被取消时的回调
}
```

**Task 枚举**：

| 变体 | 描述 |
|------|------|
| `WaitFor { waiter, ... }` | 注册等待 |
| `WakeUp { lock_ts, key_hashes, ... }` | 锁释放，唤醒等待者 |
| `RemoveWaiter { start_ts, hash }` | 移除特定等待者 |
| `UpdateWaitFor { token, ... }` | 更新等待目标 |
| `Dump { ... }` | 诊断 dump |

**等待管理逻辑**：

```
事务 A 遇到事务 B 的锁:
  │
  ▼
WaiterManager::handle_wait_for()
  ├─► 创建 Waiter { start_ts=A, wait_for_ts=B }
  ├─► 启动 Delay 定时器 (WaitTimeout)
  ├─► 插入 key → waiter 队列
  │
  ▼ 发送 WaitForEntry 到 Detector
Detector::detect_deadlock()
  │
  ├─► 无死锁 → 等待
  │     ├─► B 释放锁 → WakeUp → 唤醒 A
  │     └─► 超时 → Delay 触发 → 取消等待 → 返回超时错误
  │
  └─► 检测到死锁 → 回滚其中一个事务
        └─► 取消 Waiter → 执行 cancel_cb
```

### Deadlock Detector（`deadlock.rs`，1585 行）

分布式死锁检测器，基于 Leader 检测模式。

**Locks 结构体**：

```rust
struct Locks {
    ts: TimeStamp,                         // 锁持有者 ts
    keys: Vec<(u64, Vec<u8>)>,             // 持有的锁 (hash, key)
    resource_group_tag: Vec<u8>,
    last_detect_time: Instant,
}
```

**detect_table**：

```
detect_table: HashMap<TimeStamp, Locks>

含义：ts → 该事务持有的所有锁
用于构建 wait-for graph

例如：
  ts=10 的锁 → keys=[k1, k2]
  ts=20 等待 k1（被 ts=10 持有）
  ts=10 等待 k3（被 ts=20 持有）
  → 检测到环: 10 → 20 → 10（死锁）
```

**Role-based 激活**：

| 角色 | 行为 |
|------|------|
| Leader | 活跃检测：接收所有 Store 的 WaitForEntry，构建全局 wait-for graph |
| Follower | 转发 WaitForEntry 给 Leader |
| Candidate | 暂停检测 |

**死锁检测流程**：

```
Store 1 (Leader):
  │
  ▼ 定期触发
Detector::detect()
  │
  ├─► 遍历 detect_table，构建 wait-for graph
  │
  ├─► 检测环（DFS/BFS）
  │     └─► 如果找到环 → 选择牺牲者（通常 ts 最小的）
  │
  └─► 通知牺牲者所在 Store
        └─► WaitForEntry { deadlock_key_hash, ... }
              └─► WaiterManager 取消对应 Waiter
                    └─► 执行 cancel_cb → 返回 Deadlock 错误给客户端

Store 2+ (Follower):
  │
  ▼
收到锁冲突 → 构建 WaitForEntry → gRPC 发送给 Leader
```

**WaitForEntry protobuf**：

| 字段 | 描述 |
|------|------|
| `txn` | 等待者 ts |
| `wait_for_txn` | 被等待者 ts |
| `key_hash` | 冲突 key hash |
| `key` | 冲突 key（诊断用） |
| `resource_group_tag` | 资源组标签 |
| `deadlock_key_hash` | 死锁时的 key hash |

### DeadlockService（`deadlock.rs`）

gRPC 服务，处理跨 Store 的 WaitForEntry 交换：

| 方法 | 描述 |
|------|------|
| `wait_for()` | Follower → Leader 发送等待信息（双向流） |
| `detect()` | 内部检测触发 |

### Client（`client.rs`，87 行）

死锁检测的 gRPC 客户端，向其他 Store 发送 WaitForEntry。

### Config（`config.rs`，158 行）

| 配置 | 默认值 | 描述 |
|------|--------|------|
| `wait_for_lock_timeout` | 1s | 等锁超时 |
| `wake_up_delay_duration` | 20ms | 锁释放后唤醒延迟 |
| `pipelined` | true | Pipelined 悲观锁 |
| `in_memory` | false | 内存悲观锁 |

## 与 Storage 层的交互

```
Storage::sched_command(AcquirePessimisticLock)
  │
  ▼
Scheduler::process_write()
  ├─► command.process_write()
  │     ├─► 检查 key 是否有锁冲突
  │     └─► 如果有冲突 → 返回 LockInfo
  │
  ├─► 如果有 LockInfo → LockManager::wait_for()
  │     ├─► 注册 Waiter
  │     └─► 发起死锁检测
  │
  ├─► 如果无冲突 → 直接写入悲观锁
  │
  └─► 锁释放时 → LockManager::wake_up()
        └─► 唤醒等待的 Waiter
```

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `deadlock.rs` | 1585 | 死锁检测器、DetectTable、DeadlockService |
| `waiter_manager.rs` | 1141 | 等待管理器、Waiter/Delay |
| `mod.rs` | 576 | LockManager 顶层、LockManagerTrait 实现 |
| `config.rs` | 158 | Config 配置 |
| `client.rs` | 87 | gRPC 客户端 |
| `metrics.rs` | 73 | Prometheus 指标 |

---PAGE: subsystems/rfengine---
# RfEngine — Raft 日志引擎

> RfEngine 是 CSE 的自定义 Raft 日志持久化引擎，替代标准 TiKV 的 raft-engine crate。
> 负责 WAL 持久化、日志 compaction、Manifest 管理、故障恢复。

## 概述

在 Multi-Raft 系统中，Raft 日志的持久化是关键操作：写入只有在多数节点持久化日志后才算 committed。RfEngine 提供了日志追加、范围读取、截断等操作，专为 S3/DFS 存算分离架构设计。

## 核心架构

```
┌──────────────────────────────────────────────────┐
│                   RfEngine                        │
│                                                   │
│  ┌──────────┐  ┌──────────┐  ┌────────────────┐ │
│  │  Writer   │  │ Manifest │  │ CompactWorker  │ │
│  │ (sync/   │  │ (元数据) │  │ (日志压缩)     │ │
│  │  async)  │  │          │  │                │ │
│  └────┬─────┘  └──────────┘  └────────────────┘ │
│       │                                           │
│  ┌────▼─────────────────────────────────────────┐ │
│  │              WAL 文件                         │ │
│  │  sync-wal/  (主 WAL)                         │ │
│  │  wal-secondary/ (次级 WAL，异步同步)          │ │
│  └──────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────┘
```

## 核心组件

### WriteBatch（`write_batch.rs`）

RfEngine 通过 `WriteBatch` 接口接收写入。一个 WriteBatch 包含多个 `PeerBatch`：

```rust
WriteBatch {
    peer_batches: Vec<PeerBatch>  // 每个 peer 的更新
}

PeerBatch {
    peer_id: u64,
    region_id: u64,
    entries: Vec<Entry>,        // 新日志条目
    state: Vec<(Key, Value)>,   // 状态更新
    truncate_log: Option<u64>,  // 截断位置
}
```

### Writer（`writer.rs`）

WAL 写入器，支持双写（sync + async）：

| 组件 | 职责 |
|------|------|
| `WalWriter` (Sync) | 同步写入主 WAL |
| `WalWriter` (Async) | 异步写入次级 WAL |
| `WalHeader` | WAL 文件头（epoch_id、checksum） |

关键机制：
- **WAL Rotation**：当日志文件达到 `target_file_size` 时，创建新文件
- **Double Write**：sync + secondary 双写保证可靠性
- **Write Throttle**：compaction 落后时降低写入速率

### Manifest（`manifest.rs`）

Manifest 文件记录 RfEngine 的元数据快照：

| 内容 | 描述 |
|------|------|
| `ChangeSet` 列表 | 每次 WAL rotation 产生一个 ChangeSet |
| Per-Region 元数据 | rlog 文件名、peer 元数据、epoch_id |
| 压缩策略 | 最多 10 个 ChangeSet，超出则 rewrite |

```
MANIFEST 格式:
┌──────────────┐
│ ChangeSet 1  │ ← epoch_id=1, peer metadata, rlog filenames
│ ChangeSet 2  │ ← epoch_id=2, ...
│ ...          │
│ ChangeSet N  │ (N ≤ 10)
└──────────────┘

Rewrite: snapshot 当前内存状态 → 单个新 ChangeSet → 新 MANIFEST 文件
```

### CompactWorker（`compact_worker.rs`）

日志压缩后台 worker：

| 操作 | 描述 |
|------|------|
| WAL Compaction | 压缩已 apply 的日志，生成 rlog 文件 |
| Peer GC | 清理已删除 peer 的数据 |
| 日志截断 | 根据 `truncated_index` 截断旧日志 |

### Engine（`engine.rs`）

RfEngine 主入口：

| 方法 | 职责 |
|------|------|
| `open()` | 打开/恢复引擎（读取 Manifest + 回放 WAL） |
| `write()` | 写入 WriteBatch |
| `persist()` | 持久化（被 IoWorker 调用） |
| `get_raft_entry()` | 读取指定 peer 的日志条目 |
| `get_state()` | 读取 peer 状态 |

## 关键流程

### 1. 写入流程

```
RfStore IoWorker
  │
  ▼ 构建 WriteBatch
RfEngine.write(wb)
  │
  ▼ 分发到各 PeerBatch
Writer.append()
  ├─► Sync Writer: 写入 sync-wal/
  └─► Async Writer: 写入 wal-secondary/
  │
  ▼
WalWriter.sync_all()  # fsync
```

### 2. 故障恢复

```
RfEngine.open()
  ├─► 读取 MANIFEST → 恢复内存状态
  ├─► 识别已压缩的 WAL 文件
  ├─► 回放未压缩的 WAL 文件
  ├─► 恢复 CompactWorker 状态
  └─► 继续 WAL compaction
```

### 3. WAL Compaction

```
CompactWorker
  ├─► 选择可压缩的 WAL 文件
  ├─► 生成 rlog 文件（压缩后的日志）
  ├─► 更新 Manifest (ChangeSet)
  └─► 删除旧 WAL 文件
```

## 配置

关键配置（`config.rs`）：

| 配置 | 默认值 | 描述 |
|------|--------|------|
| `target_file_size` | — | WAL 文件大小阈值 |
| `rlog_cache_capacity` | 128MB | rlog 缓存容量 |
| `rlog_cache_size_threshold` | 4KB | 缓存的 rlog 大小阈值 |
| `dfs_worker_memory_limit` | 10% | DFS worker 内存限制 |
| `write_throttle_duration` | — | compaction 落后时的写入节流 |
| `compact_wal_sync_concurrency` | — | WAL compaction 同步并发数 |
| `raft_entry_memory_limit` | — | Raft 条目内存软限制 |

## 源码索引

| 文件 | 职责 |
|------|------|
| `engine.rs` | 主入口（open/write/persist/read） |
| `writer.rs` | WAL 写入器（sync/async 双写） |
| `write_batch.rs` | WriteBatch 定义 |
| `log_batch.rs` | 日志批处理 |
| `manifest.rs` | Manifest 管理 |
| `compact_worker.rs` | 日志压缩 worker |
| `load.rs` | 加载/恢复逻辑 |
| `iterator.rs` | 日志迭代器 |
| `service_worker.rs` | 服务 worker |
| `dfs_worker.rs` | DFS 交互 worker |
| `config.rs` | 配置 |
| `traits.rs` | Engine trait 定义 |
| `utils.rs` | 工具函数 |
| `metrics.rs` | 指标 |

## Protobuf 定义

- `components/rfenginepb/` — RfEngine 协议定义
  - `changeset.rs` — ChangeSet 辅助
  - `lib.rs` — protobuf 生成的类型

## 与标准 raft-engine 的差异

1. **WAL 双写**：sync + secondary 双写机制
2. **Manifest 系统**：独立的元数据管理（非 RocksDB MANIFEST）
3. **DFS 集成**：日志文件可存储到 S3/DFS
4. **Compaction 独立化**：CompactWorker 独立后台进程
5. **Peer 级别管理**：以 peer_id 为维度组织日志数据

---PAGE: subsystems/rfstore---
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

---PAGE: subsystems/schema---
# Schema — Schema 管理

> Schema 组件负责表 Schema 的加载和同步。
> CSE 新增组件，在标准 TiKV 中不存在。

## 概述

CSE 需要在存储层感知表 Schema，用于：
- 表结构感知的 compaction
- Inner Key 编码/解码
- Schema 版本管理

## 核心组件（`components/schema/`）

| 文件 | 职责 |
|------|------|
| `lib.rs` | 模块导出 |
| `schema.rs` | Schema 定义和缓存 |
| `load.rs` | Schema 加载（从 PD/TiDB） |
| `sync.rs` | Schema 同步机制 |

## 与 Schema Manager 的关系

- `components/schema/`：Schema 数据结构和加载接口
- `cloud_worker/schema_manager.rs`：后台 Schema 同步 worker

## 交互

```
PD/TiDB (表 Schema)
  │
  ▼ 同步
schema/sync.rs
  │
  ▼ 加载
schema/load.rs → schema.rs (内存缓存)
  │
  ▼ 供其他组件使用
KvEngine (Inner Key 编码)
Coprocessor (表结构感知)
```

---PAGE: subsystems/storage---
# Storage — 存储层（MVCC/事务/调度器）

> Storage 层是 CSE 的核心业务逻辑层，负责 MVCC 读写、事务管理、命令调度。
> 继承自 TiKV，但增加了 `CloudStore` trait 实现和 Txn File 支持。

## 概述

Storage 层位于 gRPC 服务和 Raft 层之间，实现 TiKV 的事务模型：
- **MVCC**：多版本并发控制
- **乐观事务**：Prewrite → Commit 两阶段
- **悲观事务**：Pessimistic Lock → Prewrite → Commit
- **事务调度器**：Latch 分配 + 读写冲突检测 + 并发控制

## 核心架构

```
┌──────────────────────────────────────────────────────┐
│                    Storage                            │
│                                                      │
│  ┌─────────────┐  ┌──────────────────┐  ┌────────┐ │
│  │  Scheduler   │  │   MVCC Engine    │  │  Flow  │ │
│  │  (事务调度)  │  │  (多版本控制)    │  │ Control│ │
│  └──────┬──────┘  └────────┬─────────┘  └────────┘ │
│         │                  │                         │
│  ┌──────▼──────────────────▼──────────────────────┐ │
│  │              Engine (RaftKv)                    │ │
│  └─────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────┘
```

## 核心组件

### Scheduler（`txn/scheduler.rs`，2816 行）

事务命令调度器，核心并发控制组件：

| 功能 | 描述 |
|------|------|
| Latch 分配 | 防止同一 key 的并发写冲突 |
| 命令调度 | 按优先级和 latch 可用性调度命令 |
| SchedPool | 线程池执行命令 |
| Flow Controller | 限流控制 |

```
命令执行流程:
scheduler.run(cmd)
  ├─► 获取 latch (key 级锁)
  ├─► 检查读写冲突
  ├─► process_write() (MVCC 操作)
  │     ├─► SnapshotReader: 读取 MVCC 数据
  │     └─► MvccTxn: 构建 writes
  ├─► 释放 latch
  └─► engine.async_write(writes) → RaftKv
```

### MVCC（`mvcc/`）

多版本并发控制引擎：

| 组件 | 文件 | 职责 |
|------|------|------|
| `MvccTxn` | `mvcc/txn.rs` | 事务写入缓冲 |
| `SnapshotReader` | `mvcc/reader.rs` | MVCC 快照读取 |
| `Lock` | — | 锁结构（ pessimistic / optimistic） |
| `Write` | — | Write 记录（Put/Delete/Rollback） |

MVCC Key 编码：
- **User Key** → `Key`（编码后的 key）
- **Lock CF**: `Key` → `Lock`
- **Write CF**: `Key_commitTS` → `Write`
- **Default CF**: `Key_startTS` → `Value`

### 事务命令（`txn/commands/`）

所有事务命令的统一抽象：

| 命令 | 文件 | 描述 |
|------|------|------|
| `Prewrite` | `prewrite.rs` | Prewrite（乐观/悲观） |
| `PessimisticRollback` | `pessimistic_rollback.rs` | 悲观锁回滚 |
| `Commit` | `commit.rs` | Commit |
| `Rollback` | `rollback.rs` | Rollback |
| `Cleanup` | `cleanup.rs` | 清理锁 |
| `ResolveLock` | `resolve_lock.rs` | 批量解析锁 |
| `TxnHeartBeat` | `txn_heart_beat.rs` | 事务心跳 |
| `CheckTxnStatus` | `check_txn_status.rs` | 检查事务状态 |
| `AcquirePessimisticLock` | `acquire_pessimistic_lock.rs` | 获取悲观锁 |
| `TxnFile` | `txn_file.rs` | Txn File 操作（CSE 新增） |

命令 trait：
```rust
trait Command {
    fn process_write(&self, txn: &mut MvccTxn, reader: &mut SnapshotReader) -> Result<...>;
    fn gen_lock(&self) -> Vec<Key>;  // 需要的 latch keys
}
```

### Store（`txn/store.rs`，1602 行）

`Store` trait 定义 MVCC 存储操作接口：

| 方法 | 描述 |
|------|------|
| `get()` | 读取 key |
| `scan()` | 范围扫描 |
| `prewrite()` | Prewrite |
| `commit()` | Commit |
| `cleanup()` | 清理 |
| `acquire_pessimistic_lock()` | 悲观锁 |

### Flow Controller（`txn/flow_controller/`）

写流量控制：

| 类型 | 描述 |
|------|------|
| `SingletonFlowController` | 单控制器 |
| `TabletFlowController` | Tablet 级别控制 |

### Latch（`txn/latch.rs`）

Key 级别锁，防止同一 key 并发写冲突：

```rust
struct Latch {
    slots: Vec<Mutex<HashSet<Key>>>
}
```

### Region Latch（`txn/region_latch.rs`）

Region 级别锁（CSE 可能新增）。

### TxnStatusCache（`txn/txn_status_cache.rs`）

事务状态缓存，加速事务状态查询。

## CSE 特有改动

1. **CloudStore trait**：`storage.CloudStore` 扩展 Store trait
2. **Txn File 命令**：`commands/txn_file.rs` 支持基于文件的事务
3. **is_txn_file 标记**：Commit 命令支持 `is_txn_file` 字段

## 关键流程

### Prewrite 流程

```
scheduler.run(Prewrite{keys, ...})
  │
  ▼ 获取 latch
process_write()
  ├─► SnapshotReader 读取每个 key 的锁和最新写入
  ├─► 冲突检测
  │     ├─► 写冲突（commit_ts > start_ts）
  │     └─► 锁冲突（存在未提交的锁）
  ├─► MvccTxn.put_lock() — 写入锁
  └─► 返回 modifies
  │
  ▼ 释放 latch
engine.async_write(modifies) → RaftKv → RfStore
```

### Commit 流程

```
scheduler.run(Commit{keys, lock_ts, commit_ts})
  │
  ▼ 获取 latch
process_write()
  ├─► SnapshotReader 读取每个 key 的锁
  ├─► 验证锁（lock_ts 匹配）
  ├─► MvccTxn.put_write() — 写入 Write 记录
  ├─► MvccTxn.unlock_key() — 删除锁
  └─► 返回 modifies
  │
  ▼
engine.async_write(modifies)
```

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `txn/scheduler.rs` | 2816 | 事务调度器 |
| `txn/store.rs` | 1602 | Store trait 实现 |
| `txn/txn_status_cache.rs` | 978 | 事务状态缓存 |
| `txn/latch.rs` | — | Key latch |
| `txn/region_latch.rs` | — | Region latch |
| `txn/sched_pool.rs` | 242 | 调度线程池 |
| `txn/flow_controller/` | — | 流量控制 |
| `txn/commands/` | — | 所有事务命令 |
| `mvcc/` | — | MVCC 引擎 |
| `kv/` | — | KV 引擎抽象 |
| `types.rs` | — | 类型定义 |

## 总规模

`src/storage/` 下约 149 个 `.rs` 文件，总计约 **25K LOC**。

---PAGE: features/archive---
# Archive — 长期归档备份

> Archive 是 CSE 的长期备份归档机制，支持按天归档和恢复。

## 核心路径

- `components/native_br/` — Native BR 中的归档实现
- `doc/features/archive.md`（347 行）— 详细设计文档

## 关键特性

| 特性 | 描述 |
|------|------|
| 按天归档 | 每天的第一个备份归档 |
| 增量索引 | 加载指定日期之后的所有索引文件 |
| Store 级恢复 | 按 store_id 恢复快照/rlog/wal chunks |
| SST 恢复 | 检查并恢复缺失的 SST 文件 |

## 恢复流程

```
1. 指定日期 → 从 archive reader 获取 cluster backup meta
2. 加载该日期之后的所有索引文件
3. 恢复 snapshot meta、rlog、wal chunks
4. 解码归档的 SST 对象地址
5. 恢复 RfEngine（使用 snapshot meta + rlog + wal）
6. 检查 SST 文件存在性，缺失则从 archive 恢复
7. 重置 truncate_ts = backup_ts（因为只有第一个备份）
```

## 工具支持

- `cmd/cse-ctl/src/archive.rs` — cse-ctl 归档操作
- `cmd/cse-ctl/src/pack_backup.rs` — 打包备份
- `cmd/cse-ctl/src/unpack_backup.rs` — 解包备份

参考文档：`doc/features/archive.md`

---PAGE: features/blob-store---
# Blob Store — 大值分离存储

> Blob Store 将大值从 SSTable 分离到独立的 BlobTable 存储，减少 compaction 写放大。

## 背景

LSM-Tree compaction 时，数据条目需要从持久化存储读取、重组、再写回。同一数据可能被写入多次（写放大）。将大值分离到独立的 Blob Store，compaction 时只重组 key + 引用，显著减少写放大。同时，key-only 读取（如 compaction 的数据加载阶段）无需读取完整值。

## 实现

- 核心路径：`components/kvengine/src/table/blobtable/`
- 数据格式：见 `blobtable.rs` 序列化详情

## 关键特性

| 特性 | 描述 |
|------|------|
| 独立存储 | BlobTable 与 SSTable 独立存储在 DFS |
| L0-Ln 支持 | 所有层级都可有 BlobTable |
| 引用机制 | SSTable 存储 key + blob 引用（文件 ID + offset） |
| GC | Blob GC 独立于 SSTable compaction |
| 压缩 | 支持 ZSTD 压缩 |
| 按 keyspace 启用 | `PerKeyspaceConfig.enable_blob` 控制 |

## Flush 时的 Blob 处理

```
MemTable Flush
  │
  ├─► 普通条目 → SSTable
  └─► 大值条目（size > threshold） → BlobTable
       ├─► SSTable 只存储 key + blob_ref
       └─► BlobCreate 元数据写入 ChangeSet
```

## Compaction 时的 Blob 处理

```
SSTable Compaction
  │
  ├─► Key + blob_ref 正常合并
  ├─► 被删除的 blob → 标记待 GC
  └─► Blob GC 异步清理无用 BlobTable 文件
```

## 源码索引

- `components/kvengine/src/table/blobtable/blobtable.rs` — 序列化和数据结构
- `components/kvengine/src/flush.rs` — Flush 时 Blob 处理
- `components/kvengine/src/compaction.rs` — Compaction 时 Blob 处理

参考文档：`doc/features/blob_store.md`

---PAGE: features/columnar---
# Columnar — 列式存储

> Columnar 是 KvEngine 内置的列式存储格式，将同一列的数据连续存储，优化分析型查询性能。
> 位于 `components/kvengine/src/table/columnar/`，共 7049 行。

## 概述

标准 TiKV 只支持行式存储（SSTable）。CSE 的 KvEngine 内置列式存储格式，将数据按列组织，适合：
- 大范围扫描 + 聚合（分析型查询）
- 统计信息收集（ANALYZE）
- 过滤条件下推（减少 I/O）
- 向量索引支持

列式存储与行式 SSTable 共存于同一 KvEngine，通过 `ColumnarCreate` ChangeSet 管理。

## 核心数据结构

### Schema / SchemaBuf（`columnar.rs`）

列式表的 Schema 定义：

```rust
pub struct SchemaBuf {
    pub inner: Arc<SchemaBufInner>,
    pub table_id: i64,
    pub property_sc: StorageClass,
    pub partitions: Option<Vec<(i64, StorageClass)>>,
}

pub struct SchemaBufInner {
    pub handle_column: ColumnInfo,      // 主键列（int_handle 或 common_handle）
    pub version_column: ColumnInfo,     // 版本列（MVCC commit_ts）
    pub columns: Vec<ColumnInfo>,       // 所有列定义
    pub pk_col_ids: Vec<i64>,           // 主键列 ID 列表
    pub vector_indexes: Vec<VectorIndexDef>,  // 向量索引定义
}
```

特殊列 ID：
- `HANDLE_COL_ID = -1`：主键列
- `VERSION_COL_ID = -1024`：MVCC 版本列

### ColumnarFile（`columnar.rs`，1747 行）

列式文件格式定义。

**文件格式**：

```
┌─────────────────────────────────────────┐
│              Pack 0                      │
│  ┌──────────┬──────────┬──────────────┐ │
│  │ Column 0 │ Column 1 │ ... Column N │ │
│  │ (values) │ (values) │   (values)   │ │
│  └──────────┴──────────┴──────────────┘ │
├─────────────────────────────────────────┤
│              Pack 1                      │
│  ┌──────────┬──────────┬──────────────┐ │
│  │ Column 0 │ Column 1 │ ... Column N │ │
│  └──────────┴──────────┴──────────────┘ │
├─────────────────────────────────────────┤
│              ...                         │
├─────────────────────────────────────────┤
│           Footer                         │
│  ┌───────────────────────────────────┐  │
│  │ MAGIC (0xc01e32ae)                │  │
│  │ Schema (列定义)                    │  │
│  │ Pack offsets                      │  │
│  │ Index offsets                     │  │
│  │ Table IDs                        │  │
│  │ Properties (smallest/biggest/ver) │  │
│  └───────────────────────────────────┘  │
└─────────────────────────────────────────┘
```

**Block / Pack**：

| 类型 | 描述 |
|------|------|
| `Block` | 读取结果：按列组织的一组行数据 |
| `Pack` | 存储单元：最多 `PACK_MAX_ROW_COUNT = 8192` 行 |
| `ColumnBuffer` | 列缓冲：可变长/定长值 + null bitmap |
| `ColumnMeta` | 列元数据：类型、offset、size |

**压缩**：

| 操作 | 函数 | 描述 |
|------|------|------|
| 压缩 | `compress_pack()` | 使用 LZ4 压缩 pack |
| 解压 | `decompress_pack()` | 解压缩 pack |
| 编码类型 | `ENCODING_TYPE_NONE = 0` | 当前无特殊编码 |

### ColumnarFileBuilder（`builder.rs`，1232 行）

列式文件构建器。

**构建流程**：

```
ColumnarFileBuilder::new(file_id)
  │
  ▼
add_table_builder(table_id, schema)
  │
  ▼
ColumnarTableBuilder::add_row(key, value)
  │
  ├─► 解码行数据（TiDB 行格式）
  ├─► 按 pack 组织（PACK_MAX_ROW_COUNT 行一个 pack）
  ├─► 每列独立编码 → ColumnBuffer
  │
  ▼ 写满 pack 时
flush_pack()
  ├─► compress_pack() → LZ4 压缩
  └─► 写入缓冲区
  │
  ▼ 完成
finish()
  ├─► 写入 Footer（Schema + offsets + properties）
  ├─► 计算 smallest/biggest key
  └─► 返回 ColumnarCreate 元数据
```

**Per-table 构建**：一个 ColumnarFile 可包含多个表的数据，通过 `TableOffsets` 索引：

```rust
struct TableOffsets {
    table_ids: Vec<i64>,      // 表 ID 列表
    packs_offsets: Vec<u32>,  // 每个 pack 的文件偏移
    index_offsets: Vec<u32>,  // 索引偏移
}
```

**Properties**：

| 属性 | Key | 描述 |
|------|-----|------|
| smallest | `PROP_KEY_SMALLEST` | 最小 key |
| biggest | `PROP_KEY_BIGGEST` | 最大 key |
| max_ver | `PROP_KEY_MAX_VERSION` | 最大版本 |
| snap_ver | `PROP_KEY_SNAP_VERSION` | 快照版本 |

### ColumnarReader（`reader.rs`，2490 行）

列式文件读取器。

**trait 定义**：

```rust
#[async_trait]
pub trait ColumnarReader: Send {
    fn schema(&self) -> &Schema;
    async fn seek(&mut self, handle: &[u8]) -> Result<()>;
    async fn read(&mut self, block: &mut Block, limit: usize) -> Result<usize>;
    fn reset(&mut self) -> Result<()>;
    fn get_remote_segments(&self) -> Result<(Vec<FileSegmentIdent>, usize)>;
}
```

**SstColumnarReader**：主要实现，结合 SSTable 索引和列式文件数据。

**读取流程**：

```
SstColumnarReader::seek(handle)
  │
  ├─► 在 SSTable 索引中定位 handle 对应的位置
  ├─► 获取 columnar file ID + offset
  │
  ▼
SstColumnarReader::read(block, limit)
  │
  ├─► 从 DFS 读取列式文件段（可能是远程 IA 段）
  ├─► decompress_pack() → 解压缩
  ├─► 解码各列数据到 Block
  │     ├─► 整型列: decode_v2_i64 / decode_var_i64
  │     ├─► 浮点列: decode_f64
  │     ├─► 字符串列: decode_bytes / decode_compact_bytes
  │     ├─► Decimal 列: DecimalDecoder
  │     ├─► JSON 列: JsonEncoder
  │     ├─► Duration 列: mysql duration
  │     └─► Vector 列: VectorFloat32Encoder
  │
  └─► 如果有 filter → 应用过滤
```

**支持的所有 TiDB 数据类型解码**：

| 类型 | FieldTypeTp | 解码方式 |
|------|------------|----------|
| Int | LongLong | decode_v2_i64 |
| UInt | LongLong(unsigned) | decode_v2_u64 |
| Float | Float | decode_f64 |
| Decimal | NewDecimal | DecimalDecoder |
| String | VarChar | decode_bytes |
| Bytes | Blob | decode_compact_bytes |
| JSON | JSON | JsonEncoder |
| Duration | Duration | mysql duration codec |
| Vector | VectorFloat32 | VectorFloat32Encoder |

### Filter（`filter.rs`，769 行）

列式存储的过滤条件下推。

```rust
pub enum FilterOperator {
    And(Vec<FilterOperator>),
    Or(Vec<FilterOperator>),
    Column { col_id: i64, op: FilterOp, value: Datum },
    // ...
}

pub enum FilterOpResult {
    Matched,
    NotMatched,
    Unknown,
}
```

**过滤流程**：

```
读取 Block 后:
  │
  ▼
FilterOperator::apply(block)
  │
  ├─► And: 所有子过滤器都 Matched → Matched
  ├─► Or: 任一子过滤器 Matched → Matched
  └─► Column: 比较 block 中对应列值与过滤值
        ├─► 确定匹配 → Matched
        ├─► 确定不匹配 → NotMatched（跳过该行）
        └─► 不确定 → Unknown（保留，上层再判断）
```

### Schema File（`schema_file.rs`，799 行）

Schema 文件的序列化和反序列化，用于持久化表结构到 DFS。

## 与 KvEngine 的集成

### 存储流程

```
KvEngine Flush / Compaction
  │
  ├─► 检查 schema 中是否有 columnar 列
  │
  ├─► 如果有 → 生成 ColumnarTableBuilder
  │     ├─► 行数据 → 列式编码
  │     └─► 构建 ColumnarFile → 上传 DFS
  │
  └─► ColumnarCreate 元数据写入 ChangeSet
        └─► 通过 Raft 同步到所有副本
```

### 读取路径

```
Coprocessor DAG / ANALYZE
  │
  ▼
KvEngine Snapshot
  │
  ├─► 检查是否有列式数据
  ├─► 创建 SstColumnarReader
  ├─► seek + read (Block)
  ├─► 应用 filter pushdown
  └─► 返回列式结果
```

### 与 SSTable 的关系

- Columnar 文件与 SSTable 一一对应（通过 SSTable 的 properties 关联）
- 一个 SSTable 可同时有行式数据和列式数据
- 列式文件存储在 DFS (S3)，通过 `ColumnarCreate` 引用
- Compaction 时列式文件同样需要重建

### Level 限制

- `MAX_COLUMNAR_LEVEL = 2`：列式存储只在 L0-L2 级别生成
- 更深层级不生成列式数据（因为数据已经很紧凑，列式收益降低）

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `columnar.rs` | 1747 | 核心数据结构（Schema、Block、Pack、ColumnBuffer）+ 文件格式 |
| `reader.rs` | 2490 | ColumnarReader trait、SstColumnarReader、全类型解码 |
| `builder.rs` | 1232 | ColumnarFileBuilder、列式文件构建、pack 压缩 |
| `filter.rs` | 769 | FilterOperator 过滤条件下推 |
| `schema_file.rs` | 799 | Schema 文件序列化 |
| `mod.rs` | 12 | 模块导出 |

---PAGE: features/dfs---
# DFS — 分布式文件系统

> DFS 是 KvEngine 的存储抽象层，提供 S3、本地缓存等文件系统操作。

## 核心路径

- `components/kvengine/src/dfs/` — DFS 实现
- `components/builtin_dfs/` — 内置 DFS

## 组件

| 组件 | 职责 |
|------|------|
| `s3.rs` | S3 文件系统实现 |
| `s3_overlay.rs` | S3 覆盖层 |
| `remote_cached.rs` | 远程缓存（本地缓存 S3 数据） |
| `Dfs` trait | 统一文件系统接口 |

## 架构

```
KvEngine
  │
  ▼ DFS trait
┌──────────────────┐
│  RemoteCached    │ ← 本地缓存 + S3 回源
│  ├─ Local Cache  │
│  └─ S3Fs         │ ← 直接 S3 访问
└──────────────────┘
  │
  ▼
S3 / Object Storage
```

## 关键特性

- **本地缓存**：热点数据缓存在本地磁盘
- **S3 直接访问**：冷数据直接从 S3 读取
- **BlockCache**：内存级别的块缓存
- **加密支持**：支持 cloud_encryption

---PAGE: features/inner-key---
# Inner Key — 多租户数据共享 Key 编码

> Inner Key 是 CSE 的多租户数据共享编码方案。
> 允许不同 keyspace 的数据共享同一物理存储，通过编码前缀区分。

## 背景

标准 TiKV 每个 keyspace 对应独立的 RocksDB 实例。CSE 的 KvEngine 使用共享存储（S3），需要一种高效的 Key 编码方案，使不同 keyspace 的数据可以在同一 SSTable 中共存。

## 核心路径

- `components/kvengine/src/` — Inner Key 编码
- `doc/features/inner_key.md` — 设计文档

## 关键特性

| 特性 | 描述 |
|------|------|
| 共享存储 | 多 keyspace 共享物理 SSTable |
| 编码前缀 | keyspace ID 作为 key 前缀 |
| 透明访问 | 上层无需感知编码细节 |
| 分裂感知 | split 时考虑 keyspace 边界 |

## 源码索引

- `components/kvengine/src/table/` — Inner Key 编码实现
- `doc/features/inner_key.md` — 102 行设计文档

参考文档：`doc/features/inner_key.md`

---PAGE: features/lightweight-br---
# Lightweight BR — 轻量级备份

> Lightweight BR 是 Native BR 的轻量级变体，优化备份速度和资源使用。

## 核心路径

- `components/cloud_worker/` — Worker 中的实现
- `doc/features/lightweight_native_br.md` — 设计文档

## 关键特性

| 特性 | 描述 |
|------|------|
| 快速备份 | 减少备份过程中的计算和 I/O |
| 低资源消耗 | 最小化对在线服务的影响 |
| 增量支持 | 基于之前的备份做增量 |

参考文档：`doc/features/lightweight_native_br.md`（92 行）

---PAGE: features/native-br---
# Native BR — 原生备份恢复

> Native BR 是 CSE 内置的 Rust 备份恢复实现，替代 TiDB 的 Go 版 BR 工具。

## 背景

标准 TiDB 的 BR 是独立的 Go 程序，需要单独部署。CSE 将备份恢复功能内置到 Worker 进程中，直接操作 KvEngine 和 S3/DFS。

## 核心路径

- `components/cloud_worker/src/native_br.rs` — Native BR 实现
- `components/native_br/` — Native BR 库
- `components/load_data/` — 数据加载

## 关键特性

| 特性 | 描述 |
|------|------|
| 内置运行 | 无需独立 BR 进程，Worker 内执行 |
| S3 直接访问 | 直接读写 S3 |
| 全量/增量 | 支持全量和增量备份 |
| 原子性 | 备份元数据保证一致性 |

## 备份流程

```
1. 获取集群 backup meta（从 PD）
2. 扫描 KvEngine SSTable
3. 上传到 S3
4. 写入 backup meta
```

## 恢复流程

```
1. 读取 backup meta
2. 从 S3 下载 SSTable
3. Ingest 到 KvEngine
4. 更新 Region 元数据
```

## 相关工具

- `cmd/cse-ctl/src/backup.rs` — cse-ctl 备份管理
- `cmd/cse-ctl/src/restore.rs` — cse-ctl 恢复管理
- `cmd/cse-ctl/src/pack_backup.rs` — 打包备份
- `cmd/cse-ctl/src/unpack_backup.rs` — 解包备份

参考文档：`doc/features/native_br.md`

---PAGE: features/overload-protector---
# Overload Protector — 过载保护

> Overload Protector 防止 CSE 在高负载下崩溃，通过自适应限流保护系统。

## 核心路径

- `components/overload_protector/` — 过载保护实现
- `components/cloud_server/src/tikv_server.rs` — 初始化

## 关键特性

| 特性 | 描述 |
|------|------|
| 自适应限流 | 根据系统负载动态调整 |
| 内存保护 | 内存超限时拒绝请求 |
| OverloadProtectorWorker | 后台监控 worker |

参考文档：`doc/features/overload_protector.md`

---PAGE: features/recovery-mode---
# Recovery Mode — 故障恢复模式

> Recovery Mode 是 CSE 在严重故障时的降级恢复机制。

## 核心路径

- `cmd/cse-ctl/src/recovery.rs` — cse-ctl 恢复操作
- `doc/features/recovery_mode.md` — 设计文档

## 关键操作

| 操作 | 描述 |
|------|------|
| Unsafe Recover | Region 多数副本丢失时的紧急恢复 |
| SST 文件修复 | 检测并修复损坏的 SST 文件 |
| MVCC 修复 | 修复 MVCC 不一致 |
| 锁清理 | 清理残留锁 |

## cse-ctl 工具

```bash
# Unsafe recover
./cse-ctl unsafe-recover --host <host>:<port>

# 检查 SST 文件
./cse-ctl show sst

# 扫描损坏文件
./cse-ctl show scan-bad-table-file

# MVCC 检查
./cse-ctl mvcc <key>

# 数据一致性检查
./cse-ctl check-table
./cse-ctl resolve-lock
```

参考文档：`doc/features/recovery_mode.md`、`doc/sop.md`

---PAGE: features/remote-coprocessor---
# Remote Coprocessor — 远程协处理器下推

> Remote Coprocessor 将 coprocessor DAG 请求下推到独立 Worker 进程执行。

## 背景

标准 TiKV 的 coprocessor 在主 Server 进程内执行。CSE 支持将计算密集型的 DAG 请求下推到独立的 Worker 进程，实现计算与存储的资源隔离。

## 核心路径

- `src/coprocessor/remote_dispatcher.rs` — 远程请求分发
- `components/cloud_worker/src/remote_cop.rs` — 远程执行器

## 架构

```
主 Server
  │
  ▼ coprocessor 请求
Endpoint::handle_request()
  │
  ├─► 本地执行（默认）
  │
  └─► try_remote_dag_handler()
        │
        ▼ 构建 RemoteRequest
      RemoteDagDispatcher
        │
        ▼ gRPC
      Cloud Worker (remote_cop.rs)
        │
        ▼ 执行 DAG → 返回结果
```

## 关键组件

| 组件 | 职责 |
|------|------|
| `RemoteContext` | 远程上下文（worker 地址等） |
| `RemoteRequest` | 远程请求封装 |
| `RemoteDagDispatcher` | 远程 DAG 分发器 |
| `remote_cop.rs` | Worker 端远程执行 |

## 优势

1. **资源隔离**：计算不影响主 Server 延迟
2. **弹性扩缩**：Worker 数量可独立扩展
3. **RU 折扣**：Worker 上的请求 RU 成本更低

参考文档：`doc/features/remote_coprocessor.md`

---PAGE: features/schema-manager---
# Schema Manager — Schema 管理

> Schema Manager 负责在存储层同步和管理表 Schema。

## 背景

CSE 的 KvEngine 需要感知表 Schema，用于 Inner Key 编码、表结构感知的 compaction 等。Schema Manager 作为 Cloud Worker 的一部分，定期从 PD/TiDB 同步 Schema。

## 核心路径

- `components/cloud_worker/src/schema_manager.rs` — Schema Manager 实现
- `components/schema/` — Schema 数据结构

## 工作流程

```
1. 定期检查 schema_version（从 PD）
2. 如果落后 → 获取最新 table_infos
3. 按 keyspace 重建 schema
4. 构建 schema 文件 → 上传 S3
5. 更新 meta_file version
```

## 关键逻辑

- 每个 keyspace 独立管理 schema 版本
- `schema_restore_version` 用于恢复场景
- Schema 文件上传到 S3 供其他节点使用

参考文档：`doc/features/schema_manager.md`

---PAGE: features/txn-file---
# Txn File — 基于文件的事务优化

> Txn File 将事务数据以文件形式批量写入，减少小 I/O 操作。

## 背景

标准 TiKV 的事务写入经过 Raft 逐条提交。对于大批量事务（如 IMPORT），这产生大量小 I/O。CSE 通过 Txn File 将事务数据先写入文件，然后通过 SSTable ingest 方式批量提交。

## 核心路径

- `components/kvengine/src/table/txn_file.rs`（2754 行）— Txn File 核心实现
- `src/storage/txn/commands/txn_file.rs` — Txn File 事务命令

## 关键特性

| 特性 | 描述 |
|------|------|
| 批量写入 | 事务数据以文件形式组织 |
| 引用计数 | SSTable 引用 TxnFile |
| GC | 事务完成后清理 TxnFile |
| Raft 提交 | TxnFile 元数据通过 Raft 同步 |

## 工作流程

```
1. 写入数据到 TxnFile（本地文件）
2. TxnFile 上传到 DFS (S3)
3. 通过 Raft 提交 TxnFile 元数据
4. Apply 时：SSTable 引用 TxnFile
5. 事务完成后：TxnFile GC
```

## 源码索引

- `components/kvengine/src/table/txn_file.rs` — TxnFile 核心实现
- `src/storage/txn/commands/txn_file.rs` — 事务命令
- `cmd/cse-ctl/src/txn_file.rs` — cse-ctl 工具
- `cmd/cse-ctl/src/txn_log.rs` — txn log 管理

参考文档：`doc/features/txn_file.md`

---PAGE: features/worker-scaler---
# Worker Scaler — Worker 自动扩缩

> Worker Scaler 根据 workload 自动调整 Cloud Worker 数量。

## 核心路径

- `components/cloud_worker/src/worker_scaler.rs`

## 扩缩策略

| 策略 | 描述 |
|------|------|
| QPS 基础 | 根据请求 QPS 调整 Worker 数量 |
| 队列深度 | 根据请求队列长度扩缩 |
| 限制 | 最小/最大 Worker 数量限制 |

参考文档：`doc/features/worker-scaler.md`

