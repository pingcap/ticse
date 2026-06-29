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