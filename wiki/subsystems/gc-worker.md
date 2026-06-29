# GC Worker — 垃圾回收

> GC Worker 负责 MVCC 数据的垃圾回收，清理 safe point 之前的过期版本、残留锁和删除范围。
> 位于 `src/server/gc_worker/`，共 5635 行。

## 概述

MVCC 每次写入产生新版本，旧版本在 GC safe point 之后可清理。CSE 的 GC 通过两个互补机制完成：

1. **主动 GC**：GC Worker 定期扫描，按 key 清理过期版本
2. **被动 GC**：Compaction Filter 在 RocksDB compaction 时就地清理 MVCC 旧版本

两种机制协同工作：Compaction Filter 覆盖大部分常规清理，GC Worker 处理残留锁和大范围删除。

## 核心组件

### GcWorker（`gc_worker.rs`，2712 行）

GC 任务执行器，运行在独立线程中。

**GcTask 枚举**：

| 变体 | 描述 |
|------|------|
| `Gc { region, safe_point }` | 对整个 Region 执行 GC |
| `GcKeys { keys, safe_point }` | 对指定 key 列表执行 GC |
| `RawGcKeys { keys, safe_point }` | Raw KV 模式的 GC |
| `UnsafeDestroyRange` | 危险：直接删除 key 范围 |
| `PhysicalScanLock { ... }` | 物理扫描残留锁 |
| `OrphanVersions { ... }` | 处理 Compaction Filter 产生的孤儿版本 |
| `Validate |` | 验证 GC 状态 |

**GcWorker 结构体**：

```rust
pub struct GcWorker<E: KvEngine> {
    db: E,
    scheduler: Scheduler<GcTask<E>>,
    gc_manager_handle: Option<GcManagerHandle>,
    safe_point: Arc<AtomicU64>,      // 当前 safe point（与 compaction filter 共享）
    concurrency_manager: ConcurrencyManager,
    // ...
}
```

关键方法：
| 方法 | 描述 |
|------|------|
| `start()` | 启动 GC Worker 线程 |
| `stop()` | 停止 |
| `gc(&self, region, safe_point)` | 同步 GC 一个 Region |
| `async_gc()` | 异步 GC |

**GC 执行流程**（`sync_gc()`）：

```
sync_gc(region, safe_point)
  │
  ▼
MvccReader::new(snap)            # 创建 MVCC 读取器
  │
  ▼ 遍历 Region 中的 key
for each key:
  │
  ├─► scan_locks()               # 扫描该 key 的所有锁
  │     ├─ 如果有锁且 lock.ts < safe_point → ResolveLock（删除过期锁）
  │     └─ 如果有锁且 lock.ts >= safe_point → 跳过（锁还在使用）
  │
  ├─► scan_writes()              # 扫描该 key 的所有 Write 记录
  │     ├─ 保留最新版本（最新的 Put/Delete）
  │     └─ 删除 safe_point 之前的旧版本
  │
  └─► batch_delete()             # 批量删除过期版本
```

### GcManager / AutoGcManager（`gc_manager.rs`，964 行）

自动 GC 管理器，定期轮询 PD 获取 safe point 并触发逐 Region GC。

**AutoGcConfig**：

| 字段 | 描述 |
|------|------|
| `safe_point_provider` | Safe point 提供者（PD） |
| `region_info_provider` | Region 信息提供者 |
| `self_store_id` | 本 Store ID |
| `poll_safe_point_interval` | 轮询间隔（默认 10s） |
| `always_check_safe_point` | 是否每次 GC 前检查 safe point |

**自动 GC 流程**：

```
AutoGcManager::new() → 启动后台线程
  │
  ▼ 循环
loop {
  1. poll PD → 获取当前 safe_point
  2. 如果 safe_point 未变化 → sleep → 继续
  3. 如果 safe_point 更新:
     a. 获取本 Store 所有 Region
     b. 逐 Region 提交 GcTask::Gc
     c. 等待所有 Region GC 完成
  4. sleep(poll_interval) → 继续
}
```

关键实现细节：
- **Region 顺序**：按 Region ID 顺序执行，避免热点
- **Safe point 检查**：GC 过程中 safe point 可能被更新，`always_check_safe_point` 控制是否中途检查
- **错误处理**：单个 Region GC 失败不影响其他 Region

### WriteCompactionFilter（`compaction_filter.rs`，1156 行）

RocksDB compaction 时的 MVCC 清理过滤器，**这是 GC 的主要路径**。

**原理**：RocksDB compaction 时遍历所有 key-value，Compaction Filter 可决定丢弃（过滤）某些 key-value，实现就地清理。

**GcContext**（全局上下文）：

```rust
pub struct GcContext {
    db: RocksEngine,
    safe_point: Arc<AtomicU64>,       // GC safe point（与 GcWorker 共享）
    gc_scheduler: Scheduler<GcTask>,  // 用于派发孤儿版本
    region_info_provider: Arc<dyn RegionInfoProvider>,
}
```

**WriteCompactionFilter::filter_v2() 核心逻辑**：

```
compaction 遍历每个 key:
  │
  ▼
解析 MVCC Write 记录
  │
  ├─► 如果 key.commit_ts > safe_point → 保留（还在使用）
  │
  ├─► 如果是最新版本（最新的 Put） → 保留
  │
  ├─► 如果是 Delete + 足够旧 → 可删除
  │     └─► 如果是删除且其 default CF 对应值已无引用 → 删除 default CF 值
  │
  ├─► 如果是 Rollback → 可删除
  │
  ├─► 如果是旧版本 Put → 删除（MVCC 过期版本）
  │     └─► 同时删除 default CF 中对应的数据
  │
  └─► 孤儿版本处理:
        ├─► Compaction 中无法完整清理的版本
        └─► 发送到 GcWorker 作为 OrphanVersions 任务异步清理
```

**关键指标**：
- `GC_COMPACTION_FILTER_MVCC_DELETION_HANDLED` — Compaction 过滤成功清理的版本数
- `GC_COMPACTION_FILTER_MVCC_DELETION_WASTED` — 未能清理的版本数
- `GC_COMPACTION_FILTER_ORPHAN_VERSIONS` — 孤儿版本数

### RawKvCompactionFilter（`rawkv_compaction_filter.rs`，561 行）

Raw KV 模式的 compaction filter，处理 TTL 过期和版本清理。

### Config（`config.rs`，82 行）

| 配置 | 默认值 | 描述 |
|------|--------|------|
| `gc_worker_count` | 1 | GC Worker 线程数 |
| `enable_compaction_filter` | true | 是否启用 compaction filter GC |
| `compaction_filter_period` | — | compaction filter 检查周期 |

## 两种 GC 机制对比

| 维度 | GC Worker（主动） | Compaction Filter（被动） |
|------|-------------------|--------------------------|
| 触发 | 定时轮询 PD | 每次 RocksDB compaction |
| 清理范围 | 按 Region 扫描 | 按 SSTable compaction 范围 |
| 优点 | 精确、可处理锁 | 零额外 I/O、实时 |
| 缺点 | 额外扫描开销 | 无法处理残留锁 |
| 覆盖 | 所有 GC 场景 | 常规版本清理 |

## 与 CSE 的交互

1. **KvEngine 层面**：GC Worker 通过 RaftKv 执行 GC 写入，与标准 TiKV 相同
2. **Local GC**：`cloud_worker/local_gc.rs` 负责 S3/DFS 上无用文件的清理（SSTable、BlobTable、IA）
3. **Compaction Filter**：在 KvEngine compaction 过程中触发（CSE 使用自研 KvEngine，compaction 逻辑在 `kvengine/compaction.rs` 中）

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `gc_worker.rs` | 2712 | GcWorker 主逻辑、GcTask 定义、sync_gc 执行 |
| `gc_manager.rs` | 964 | AutoGcManager、自动 GC 轮询和触发 |
| `compaction_filter.rs` | 1156 | WriteCompactionFilter、MVCC compaction GC |
| `rawkv_compaction_filter.rs` | 561 | Raw KV compaction filter |
| `config.rs` | 82 | GcConfig |
| `mod.rs` | 160 | 模块导出 |