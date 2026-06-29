# Remote Coprocessor — 远程协处理器下推

> Remote Coprocessor 将 coprocessor DAG 请求下推到独立 Worker 进程执行。

## 背景

标准 TiKV 的 coprocessor 在主 Server 进程内执行。CSE 支持将计算密集型的 DAG 请求下推到独立的 Worker 进程，实现计算与存储的资源隔离。

## 核心路径

- `src/coprocessor/remote_dispatcher.rs` — 远程请求分发
- `components/cloud_worker/src/remote_cop.rs` — 远程执行器

## 架构

```
主 Server
  │
  ▼ coprocessor 请求
Endpoint::handle_request()
  │
  ├─► 本地执行（默认）
  │
  └─► try_remote_dag_handler()
        │
        ▼ 构建 RemoteRequest
      RemoteDagDispatcher
        │
        ▼ gRPC
      Cloud Worker (remote_cop.rs)
        │
        ▼ 执行 DAG → 返回结果
```

## 关键组件

| 组件 | 职责 |
|------|------|
| `RemoteContext` | 远程上下文（worker 地址等） |
| `RemoteRequest` | 远程请求封装 |
| `RemoteDagDispatcher` | 远程 DAG 分发器 |
| `remote_cop.rs` | Worker 端远程执行 |

## 优势

1. **资源隔离**：计算不影响主 Server 延迟
2. **弹性扩缩**：Worker 数量可独立扩展
3. **RU 折扣**：Worker 上的请求 RU 成本更低

参考文档：`doc/features/remote_coprocessor.md`