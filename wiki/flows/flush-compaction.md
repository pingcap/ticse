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