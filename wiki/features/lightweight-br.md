# Lightweight BR — 轻量级备份

> Lightweight BR 是 Native BR 的轻量级变体，优化备份速度和资源使用。

## 核心路径

- `components/cloud_worker/` — Worker 中的实现
- `doc/features/lightweight_native_br.md` — 设计文档

## 关键特性

| 特性 | 描述 |
|------|------|
| 快速备份 | 减少备份过程中的计算和 I/O |
| 低资源消耗 | 最小化对在线服务的影响 |
| 增量支持 | 基于之前的备份做增量 |

参考文档：`doc/features/lightweight_native_br.md`（92 行）