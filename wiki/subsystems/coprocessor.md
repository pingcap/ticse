# Coprocessor — 协处理器

> CSE 的协处理器继承自 TiKV，负责在存储节点执行计算下推（DAG 请求、统计信息收集、校验和）。
> 新增了 Remote Coprocessor 支持。

## 概述

Coprocessor 接收来自 TiDB 的下推计算请求，在存储节点本地执行过滤、聚合等操作，减少网络传输。CSE 新增了将 coprocessor 请求下推到独立 Worker 进程的能力。

## 核心组件

### Endpoint（`endpoint.rs`）

Coprocessor 入口，管理请求处理：

| 字段 | 职责 |
|------|------|
| `read_pool` | 读线程池 |
| `semaphore` | 并发限制 |
| `concurrency_manager` | 并发管理 |

请求类型常量：
- `REQ_TYPE_DAG = 103` — DAG 查询
- `REQ_TYPE_ANALYZE = 104` — 统计分析
- `REQ_TYPE_CHECKSUM = 105` — 校验和

### DAG Handler（`dag/mod.rs`）

DAG 请求处理器构建器：

```rust
DagHandlerBuilder {
    req: DagRequest,
    ranges: Vec<KeyRange>,
    store: S,
    deadline: Deadline,
    // ...
}
```

构建 `RequestHandler`，执行 DAG 计算图。

### DAG Storage（`dag/storage_impl.rs`）

`TikvStorage` 适配器，将 KV 存储操作适配为 DAG 执行所需的接口。

### Remote Dispatcher（`remote_dispatcher.rs`）

CSE 新增组件，支持将 coprocessor 请求远程下推：

```
本地 Coprocessor 请求
  │
  ├──► 本地执行（默认）
  │
  └──► Remote DAG Dispatcher（如果启用）
         ├─► 构建远程 coprocessor 请求
         ├─► 发送到 cloud_worker/remote_cop.rs
         └─► 在独立 Worker 进程执行
```

| 类型 | 描述 |
|------|------|
| `RemoteRequest` | 远程请求封装 |
| `RemoteContext` | 远程上下文 |
| `RemoteDagDispatcher` | 远程 DAG 分发器 |

### Statistics（`statistics/`）

统计信息收集组件：

| 文件 | 职责 |
|------|------|
| `histogram.rs` | 直方图统计 |
| `cmsketch.rs` | Count-Min Sketch |
| `fmsketch.rs` | FM Sketch（基数估计） |
| `analyze.rs` | ANALYZE 命令执行 |

### Interceptors（`interceptors/`）

请求拦截器：

| 拦截器 | 职责 |
|--------|------|
| `deadline.rs` | 超时检查 |
| `tracker.rs` | 请求追踪 |
| `concurrency_limiter.rs` | 并发限制 |

### Cache（`cache.rs`）

Coprocessor 请求缓存，避免重复计算。

### Tracker（`tracker.rs`）

请求追踪，记录执行详情。

### Coprocessor V2（`src/coprocessor_v2/`）

插件式协处理器：

| 文件 | 职责 |
|------|------|
| `endpoint.rs` | V2 入口 |
| `plugin_registry.rs` | 插件注册 |
| `config.rs` | 配置 |
| `raw_storage_impl.rs` | 原始存储实现 |

## 请求处理流程

```
TiDB 发送 Coprocessor Request
  │
  ▼
service/kv.rs → copr.handle_request()
  │
  ▼
Endpoint::handle_request()
  ├─► 解析请求（DAG/Analyze/Checksum）
  ├─► 检查缓存
  ├─► 获取 semaphore permit
  │
  ├─► 本地执行路径:
  │     ├─► DagHandlerBuilder::build()
  │     ├─► 执行 DAG → 返回 SelectResponse
  │     └─► 或执行 Analyze/Checksum
  │
  └─► 远程执行路径 (CSE):
        ├─► try_remote_dag_handler()
        ├─► RemoteDagDispatcher
        └─► 发送到 cloud_worker
```

## 源码索引

| 文件 | 职责 |
|------|------|
| `endpoint.rs` | 入口 |
| `dag/mod.rs` | DAG 处理器 |
| `dag/storage_impl.rs` | 存储适配 |
| `remote_dispatcher.rs` | 远程下推（CSE 新增） |
| `statistics/` | 统计信息 |
| `interceptors/` | 拦截器 |
| `cache.rs` | 请求缓存 |
| `tracker.rs` | 追踪器 |
| `readpool_impl.rs` | 读线程池 |
| `config_manager.rs` | 配置管理 |
| `error.rs` | 错误处理 |
| `metrics.rs` | 指标 |
| `checksum.rs` | 校验和 |

## CSE 新增功能

1. **Remote Coprocessor**：将 DAG 请求下推到独立 Worker 进程
2. **SIZE_DISCOUNT_PERCENT**：cop-worker 上的请求 RU 折扣
3. **prefetch_ia_remote_segments**：IA 段预取优化