# Worker Scaler — Worker 自动扩缩

> Worker Scaler 根据 workload 自动调整 Cloud Worker 数量。

## 核心路径

- `components/cloud_worker/src/worker_scaler.rs`

## 扩缩策略

| 策略 | 描述 |
|------|------|
| QPS 基础 | 根据请求 QPS 调整 Worker 数量 |
| 队列深度 | 根据请求队列长度扩缩 |
| 限制 | 最小/最大 Worker 数量限制 |

参考文档：`doc/features/worker-scaler.md`