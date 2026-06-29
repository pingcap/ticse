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