# DFS — 分布式文件系统

> DFS 是 KvEngine 的存储抽象层，提供 S3、本地缓存等文件系统操作。

## 核心路径

- `components/kvengine/src/dfs/` — DFS 实现
- `components/builtin_dfs/` — 内置 DFS

## 组件

| 组件 | 职责 |
|------|------|
| `s3.rs` | S3 文件系统实现 |
| `s3_overlay.rs` | S3 覆盖层 |
| `remote_cached.rs` | 远程缓存（本地缓存 S3 数据） |
| `Dfs` trait | 统一文件系统接口 |

## 架构

```
KvEngine
  │
  ▼ DFS trait
┌──────────────────┐
│  RemoteCached    │ ← 本地缓存 + S3 回源
│  ├─ Local Cache  │
│  └─ S3Fs         │ ← 直接 S3 访问
└──────────────────┘
  │
  ▼
S3 / Object Storage
```

## 关键特性

- **本地缓存**：热点数据缓存在本地磁盘
- **S3 直接访问**：冷数据直接从 S3 读取
- **BlockCache**：内存级别的块缓存
- **加密支持**：支持 cloud_encryption