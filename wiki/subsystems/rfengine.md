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