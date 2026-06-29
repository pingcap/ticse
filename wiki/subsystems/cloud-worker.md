# Cloud Worker — 后台任务

> Cloud Worker 是 CSE 新增的后台工作进程，独立于主 Server 进程运行。
> 负责备份恢复、数据加载、Schema 管理、GC、远程协处理器、Worker 扩缩等后台任务。

## 概述

Cloud Worker 以独立二进制（`tikv-worker`）运行，通过 gRPC 与主 Server 通信。这种设计实现了存算分离架构下的资源隔离——计算密集型后台任务不影响主服务延迟。

## 核心组件

### Server（`server.rs`）

Worker 服务入口：

```
tikv-worker main()
  ├─► 解析配置
  ├─► 连接 PD
  ├─► 启动 gRPC 服务
  └─► 注册各 worker 模块
```

### Native BR（`native_br.rs`）

原生备份恢复，CSE 特有功能：

| 操作 | 描述 |
|------|------|
| 全量备份 | 扫描所有 SSTable，上传到 S3 |
| 增量备份 | 基于时间戳范围扫描 |
| 恢复 | 从 S3 下载 SSTable，ingest 到 KvEngine |

备份流程：
```
1. 获取集群 backup meta
2. 扫描 KvEngine SSTable
3. 上传到 S3（DFS）
4. 写入 backup meta
```

### Load Data（`load_data.rs`）

数据加载 worker，处理批量数据导入：

| 功能 | 描述 |
|------|------|
| 接收导入请求 | 从 gRPC 接收 SSTable |
| 写入 KvEngine | 通过 WriteSst 接口 |
| 进度追踪 | 跟踪导入进度 |

### Remote Coprocessor（`remote_cop.rs`）

远程协处理器执行器：

| 功能 | 描述 |
|------|------|
| 接收 DAG 请求 | 从主 Server 接收 |
| 执行计算 | 在 Worker 进程执行 |
| 返回结果 | 返回 SelectResponse |

优势：
- 隔离计算资源，不影响主 Server 延迟
- 可独立扩缩 Worker 数量

### Schema Manager（`schema_manager.rs`）

Schema 管理器：

| 功能 | 描述 |
|------|------|
| Schema 同步 | 从 TiDB/PD 同步表 Schema |
| Schema 构建 | 构建新 Schema 文件并上传 S3 |
| 版本管理 | 跟踪 schema_version 变更 |
| Keyspace 级管理 | 按 keyspace 管理 Schema |

Schema 同步流程：
```
1. 检查当前 schema_version
2. 如果落后 → 从 PD 获取最新 table_infos
3. 构建 schema 文件 → 上传 S3
4. 更新 meta_file 中的 version
```

### Local GC（`local_gc.rs`）

本地垃圾回收：

| 功能 | 描述 |
|------|------|
| SSTable GC | 清理无用 SSTable 文件 |
| Blob GC | 清理无用 Blob 文件 |
| IA GC | 清理无用增量归档 |
| DFS GC | 清理 S3 上的过期文件 |

### Write SST（`write_sst.rs`）

SSTable 写入服务：

| 功能 | 描述 |
|------|------|
| 构建 SSTable | 将 KV 数据构建为 SSTable |
| 上传到 DFS | 将 SSTable 上传到 S3 |
| Ingest | 通知主 Server ingest SSTable |

### Worker Scaler（`worker_scaler.rs`）

Worker 自动扩缩：

| 策略 | 描述 |
|------|------|
| 基于 QPS | 根据请求 QPS 调整 Worker 数量 |
| 基于队列深度 | 根据请求队列长度扩缩 |
| 最小/最大限制 | 限制 Worker 数量范围 |

### Txn Chunk（`txn_chunk.rs`）

事务数据块管理。

### Worker Limiter（`worker_limiter.rs`）

Worker 级别限流器，防止单个 Worker 占用过多资源。

### Common（`common.rs`）

公共工具函数。

### Error（`error.rs`）

错误类型定义。

### Metrics（`metrics.rs`）

Prometheus 指标定义。

## 配置

Cloud Worker 相关配置：

| 配置 | 描述 |
|------|------|
| `backup_config` | 备份配置（S3 路径、并发等） |
| `schema_manager` | Schema 管理配置 |
| `txn_chunk_manager` | Txn Chunk 配置 |
| `local_gc` | 本地 GC 配置 |
| `replication_worker` | 复制 Worker 配置 |

## 源码索引

| 文件 | 职责 |
|------|------|
| `lib.rs` | 模块定义 |
| `server.rs` | Worker 服务入口 |
| `native_br.rs` | 原生备份恢复 |
| `load_data.rs` | 数据加载 |
| `remote_cop.rs` | 远程协处理器 |
| `schema_manager.rs` | Schema 管理 |
| `local_gc.rs` | 本地 GC |
| `write_sst.rs` | SSTable 写入 |
| `worker_scaler.rs` | Worker 扩缩 |
| `txn_chunk.rs` | 事务数据块 |
| `worker_limiter.rs` | Worker 限流 |
| `common.rs` | 公共工具 |
| `error.rs` | 错误定义 |
| `metrics.rs` | 指标 |

## 运行

```bash
# 启动 Worker
./tikv-worker --pd-endpoints="..." --addr="..."

# WorkerScaler 会根据负载自动调整 Worker 数量
```