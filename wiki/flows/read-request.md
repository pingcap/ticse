# 读请求全生命周期

> 一个读请求从客户端发送到 CSE，到返回结果，经过的完整链路。
> 以 KvGet 和 Coprocessor DAG Scan 为例。

## 全局视图

```
Client (TiDB)
  │
  │ ① gRPC: KvGet / Coprocessor Request
  ▼
Cloud Server (service/kv.rs)
  │
  │ ② Storage::get() / copr.handle_request()
  ▼
  ├──► 本地读取路径
  │      SnapContext → RaftKv.snapshot() → KvEngine Snap
  │      │
  │      ├─► KV 读: MVCCReader → KvEngine scan
  │      └─► Coprocessor: DAG Handler → ColumnarReader / SSTableReader
  │
  └──► Remote Coprocessor 路径
         RemoteDagDispatcher → Cloud Worker → 远程执行
```

---

## 路径 A：KvGet 本地读取

### 阶段 ①②：gRPC → Storage

**入口**：`components/cloud_server/src/service/kv.rs`

```
KVService::future_get()
  │
  ▼
解析 KvGetRequest { key, version }
  │
  ▼
Storage::get(ctx, key, start_ts)
  │
  ▼
构建 SnapContext → 获取 snapshot
```

### 阶段 ③：获取 Snapshot

**路径**：`cloud_server/src/raftkv.rs`

```
RaftKv::snapshot(ctx)
  │
  ├─► 构建 RaftCmdRequest (ReadIndex)
  │     └─► 发送到 RfStore → 等待 Leader 确认
  │
  └─► 返回 KvEngine Snapshot
        ├─► 包含当前可见的所有 SSTable / MemTable
        └─► Snapshot 是一致性的（基于 start_ts）
```

**ReadIndex 流程**（Leader Read）：
```
客户端请求 Leader 读取:
  │
  ▼
RfStore::read_index()
  ├─► 确认自己是 Leader
  ├─► 检查 lease 是否有效
  ├─► 等待当前 term 的 entry 被 apply
  │     └─► 保证读到最新 committed 数据
  └─► 返回 snapshot
```

### 阶段 ④：MVCC 读取

**路径**：`src/storage/ → store.rs → mvcc/reader.rs`

```
PointGetter::get(key, start_ts)
  │
  ├─► 读取 CF_LOCK:
  │     ├─► 有锁 + lock.ts < start_ts → 返回 LockConflict
  │     └─► 有锁 + lock.ts >= start_ts 或无锁 → 继续
  │
  ├─► 读取 CF_WRITE:
  │     └─► 查找 key 中 commit_ts <= start_ts 的最新 Write
  │           ├─► WriteType::Put → 读取 CF_DEFAULT 的值
  │           ├─► WriteType::Delete → 返回 NotFound
  │           └─► WriteType::Rollback → 继续找更早版本
  │
  └─► 读取 CF_DEFAULT (如果需要):
        └─► key_start_ts → 返回 value
```

**KvEngine 层面的读取**：

```
KvEngine Snapshot 读取 key:
  │
  ▼ 从新到旧搜索
  ├─► MemTable (内存) → 如果命中，直接返回
  │
  ├─► L0 SSTable (可能多个) → 按时间倒序搜索
  │     ├─► BlockCache 命中 → 直接读
  │     └─► BlockCache 未命中 → 从 DFS 读取
  │
  ├─► Ln SSTable (按层级搜索)
  │     └─► 同上
  │
  └─► BlobTable (如果启用了 blob store)
        ├─► SSTable 中有 blob_ref → 从 BlobTable 读大值
        └─► BlobCache 命中 → 直接读 / 否则从 DFS 读取
```

---

## 路径 B：Coprocessor DAG Scan

### 阶段 ①②：gRPC → Coprocessor

```
KVService::future_coprocessor()
  │
  ▼
Coprocessor::Endpoint::handle_request(req)
  │
  ├─► 解析请求类型:
  │     ├─► REQ_TYPE_DAG (103) → DAG 处理
  │     ├─► REQ_TYPE_ANALYZE (104) → 统计分析
  │     └─► REQ_TYPE_CHECKSUM (105) → 校验和
  │
  ├─► 检查缓存 (CachedRequestHandler)
  │
  └─► 获取 semaphore permit (并发控制)
```

### 阶段 ③：远程下推判断

**路径**：`src/coprocessor/remote_dispatcher.rs`

```
try_remote_dag_handler(req, snap, ranges)
  │
  ├─► 检查是否启用 Remote Coprocessor
  │     ├─► 未启用 → 本地执行
  │     └─► 启用 → 构建远程请求
  │
  └─► 如果远程:
        RemoteDagDispatcher::new()
        ├─► 发送到 Cloud Worker
        └─► 在 Worker 进程执行 DAG
```

### 阶段 ④：本地 DAG 执行

```
DagHandlerBuilder::build()
  │
  ▼
RequestHandler chain:
  │
  ├─► 扫描 ranges:
  │     └─► KvEngine Scan (key range → 数据流)
  │
  ├─► 可能使用列式存储:
  │     ├─► SstColumnarReader::seek(start)
  │     ├─► SstColumnarReader::read(block, limit)
  │     ├─► FilterOperator::apply(block) → 过滤
  │     └─► 只读取需要的列
  │
  ├─► 聚合操作 (SUM/COUNT/AVG...)
  │
  └─► 编码 SelectResponse → 返回
```

---

## 读取性能关键路径

```
                        本地缓存命中        DFS (S3) 回源
MemTable 读取:          ~100ns              —
BlockCache 命中:        ~1μs                —
BlobCache 命中:         ~1μs                —
L0 SST (缓存):         ~5μs                —
Ln SST (缓存):         ~10μs               —
S3 回源:               —                   ~10-100ms
Remote Coprocessor:    —                   ~5-50ms (额外网络)
```

**读取优化手段**：

| 优化 | 描述 |
|------|------|
| MemTable | 热数据直接内存读取 |
| BlockCache | SSTable block 缓存 |
| BlobCache | Blob 数据缓存 |
| RemoteCached | 本地磁盘缓存 S3 数据 |
| Columnar | 列式读取减少 I/O |
| Filter Pushdown | 过滤条件下推减少数据传输 |
| Follower Read | 读请求可分担到 follower |

## 参考交叉

- [[kvengine#MemTable]] — MemTable 读取
- [[kvengine#SSTable]] — SSTable 读取
- [[kvengine#BlobTable]] — Blob Store 读取
- [[kvengine#ColumnarReader]] — 列式读取
- [[kvengine#DFS]] — DFS/S3 回源
- [[coprocessor#RemoteDispatcher]] — 远程下推
- [[storage#MVCC]] — MVCC 读取