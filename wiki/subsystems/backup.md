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