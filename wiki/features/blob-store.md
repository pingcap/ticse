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