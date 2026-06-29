# Cloud Storage Engine (CSE) Wiki — 索引

> 本 wiki 是 Cloud Storage Engine 源代码的结构化知识库。
> CSE 是基于 TiKV v8.5.0 的云原生分布式 KV 存储引擎，采用 Rust 实现。
> 源码路径：`~/project/cloud-storage-engine/`

---

## 架构概览

- [[architecture]] — CSE 整体架构：组件关系、与 TiKV 的差异、数据流路径

## 流程主线（按请求生命周期组织）

| 流程 | 页面 | 适合回答的问题 |
|------|------|----------------|
| 写请求 | [[write-request]] | "一个写请求从进来到返回的完整链路" |
| 读请求 | [[read-request]] | "数据是怎么读出来的" |
| Raft 共识 | [[raft-consensus]] | "Raft propose → commit → apply 的完整过程" |
| Flush & Compaction | [[flush-compaction]] | "数据从内存到 S3 的完整流转" |
| 备份与恢复 | [[backup-restore]] | "备份怎么做的？恢复怎么做？" |
| 故障恢复 | [[recovery]] | "挂了怎么恢复？SST 损坏怎么办？" |

## 子系统（按模块深度组织）

| 子系统 | 页面 | 核心路径 | 规模 |
|--------|------|----------|------|
| RfStore（Raft 存储） | [[rfstore]] | `components/rfstore/` | ~15K LOC |
| RfEngine（Raft 日志引擎） | [[rfengine]] | `components/rfengine/` | ~8K LOC |
| KvEngine（KV 存储引擎） | [[kvengine]] | `components/kvengine/` | ~32K LOC |
| Cloud Server（服务入口） | [[cloud-server]] | `components/cloud_server/` | ~9.6K LOC |
| Cloud Worker（后台任务） | [[cloud-worker]] | `components/cloud_worker/` | ~13 文件 |
| Storage（存储层） | [[storage]] | `src/storage/` | ~25K LOC |
| Coprocessor（协处理器） | [[coprocessor]] | `src/coprocessor/` | ~22 文件 |
| GC Worker（垃圾回收） | [[gc-worker]] | `src/server/gc_worker/` | ~5.6K LOC |
| Lock Manager（锁管理） | [[lock-manager]] | `src/server/lock_manager/` | ~3.6K LOC |
| Schema（Schema 管理） | [[schema]] | `components/schema/` | 4 文件 |
| Backup（备份流） | [[backup]] | `components/backup-stream/` | 继承 TiKV |

## 特性（按功能主题组织）

### 存储引擎特性

| 特性 | 页面 | 核心内容 |
|------|------|---------|
| Blob Store | [[blob-store]] | 大值分离存储、减少写放大 |
| Inner Key | [[inner-key]] | 多租户数据共享、Key 编码 |
| Txn File | [[txn-file]] | 基于文件的事务优化 |
| DFS（分布式文件系统） | [[dfs]] | S3 存储、远程缓存 |
| Columnar（列式存储） | [[columnar]] | 列式文件格式、Reader/Builder、过滤下推 |

### 备份与恢复

| 特性 | 页面 | 核心内容 |
|------|------|---------|
| Native BR | [[native-br]] | 原生备份恢复 |
| Lightweight BR | [[lightweight-br]] | 轻量级备份 |
| Archive | [[archive]] | 长期归档备份 |
| Recovery Mode | [[recovery-mode]] | 故障恢复模式 |

### 运维与调度

| 特性 | 页面 | 核心内容 |
|------|------|---------|
| Remote Coprocessor | [[remote-coprocessor]] | 远程协处理器下推 |
| Schema Manager | [[schema-manager]] | Schema 同步与管理 |
| Worker Scaler | [[worker-scaler]] | Worker 自动扩缩 |
| Overload Protector | [[overload-protector]] | 过载保护机制 |

## 工具

- `cse-ctl` — 命令行管理工具（`cmd/cse-ctl/`）
- `tikv-ctl` — TiKV 控制工具（`cmd/tikv-ctl/`）
- `tikv-server` — 服务入口（`cmd/tikv-server/`）
- `tikv-worker` — Worker 入口（`cmd/tikv-worker/`）

## 关键文档

- `doc/sop.md` — 故障排查与 SOP
- `doc/deploy.md` — 部署指南
- `doc/features/` — 13 个特性索引文档
- `graphify-out/` — 代码图谱（52351 节点、121395 边）

## 更新日志

见 [[log]]

---

*最后更新：2025-06 | 总页面：33（架构 1 + 流程 6 + 子系统 11 + 特性 13 + 索引 1 + 日志 1）*