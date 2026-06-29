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