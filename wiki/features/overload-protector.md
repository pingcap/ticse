# Overload Protector — 过载保护

> Overload Protector 防止 CSE 在高负载下崩溃，通过自适应限流保护系统。

## 核心路径

- `components/overload_protector/` — 过载保护实现
- `components/cloud_server/src/tikv_server.rs` — 初始化

## 关键特性

| 特性 | 描述 |
|------|------|
| 自适应限流 | 根据系统负载动态调整 |
| 内存保护 | 内存超限时拒绝请求 |
| OverloadProtectorWorker | 后台监控 worker |

参考文档：`doc/features/overload_protector.md`