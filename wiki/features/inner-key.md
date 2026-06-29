# Inner Key — 多租户数据共享 Key 编码

> Inner Key 是 CSE 的多租户数据共享编码方案。
> 允许不同 keyspace 的数据共享同一物理存储，通过编码前缀区分。

## 背景

标准 TiKV 每个 keyspace 对应独立的 RocksDB 实例。CSE 的 KvEngine 使用共享存储（S3），需要一种高效的 Key 编码方案，使不同 keyspace 的数据可以在同一 SSTable 中共存。

## 核心路径

- `components/kvengine/src/` — Inner Key 编码
- `doc/features/inner_key.md` — 设计文档

## 关键特性

| 特性 | 描述 |
|------|------|
| 共享存储 | 多 keyspace 共享物理 SSTable |
| 编码前缀 | keyspace ID 作为 key 前缀 |
| 透明访问 | 上层无需感知编码细节 |
| 分裂感知 | split 时考虑 keyspace 边界 |

## 源码索引

- `components/kvengine/src/table/` — Inner Key 编码实现
- `doc/features/inner_key.md` — 102 行设计文档

参考文档：`doc/features/inner_key.md`