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