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