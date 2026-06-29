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