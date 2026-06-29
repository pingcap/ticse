# Storage — 存储层（MVCC/事务/调度器）

> Storage 层是 CSE 的核心业务逻辑层，负责 MVCC 读写、事务管理、命令调度。
> 继承自 TiKV，但增加了 `CloudStore` trait 实现和 Txn File 支持。

## 概述

Storage 层位于 gRPC 服务和 Raft 层之间，实现 TiKV 的事务模型：
- **MVCC**：多版本并发控制
- **乐观事务**：Prewrite → Commit 两阶段
- **悲观事务**：Pessimistic Lock → Prewrite → Commit
- **事务调度器**：Latch 分配 + 读写冲突检测 + 并发控制

## 核心架构

```
┌──────────────────────────────────────────────────────┐
│                    Storage                            │
│                                                      │
│  ┌─────────────┐  ┌──────────────────┐  ┌────────┐ │
│  │  Scheduler   │  │   MVCC Engine    │  │  Flow  │ │
│  │  (事务调度)  │  │  (多版本控制)    │  │ Control│ │
│  └──────┬──────┘  └────────┬─────────┘  └────────┘ │
│         │                  │                         │
│  ┌──────▼──────────────────▼──────────────────────┐ │
│  │              Engine (RaftKv)                    │ │
│  └─────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────┘
```

## 核心组件

### Scheduler（`txn/scheduler.rs`，2816 行）

事务命令调度器，核心并发控制组件：

| 功能 | 描述 |
|------|------|
| Latch 分配 | 防止同一 key 的并发写冲突 |
| 命令调度 | 按优先级和 latch 可用性调度命令 |
| SchedPool | 线程池执行命令 |
| Flow Controller | 限流控制 |

```
命令执行流程:
scheduler.run(cmd)
  ├─► 获取 latch (key 级锁)
  ├─► 检查读写冲突
  ├─► process_write() (MVCC 操作)
  │     ├─► SnapshotReader: 读取 MVCC 数据
  │     └─► MvccTxn: 构建 writes
  ├─► 释放 latch
  └─► engine.async_write(writes) → RaftKv
```

### MVCC（`mvcc/`）

多版本并发控制引擎：

| 组件 | 文件 | 职责 |
|------|------|------|
| `MvccTxn` | `mvcc/txn.rs` | 事务写入缓冲 |
| `SnapshotReader` | `mvcc/reader.rs` | MVCC 快照读取 |
| `Lock` | — | 锁结构（ pessimistic / optimistic） |
| `Write` | — | Write 记录（Put/Delete/Rollback） |

MVCC Key 编码：
- **User Key** → `Key`（编码后的 key）
- **Lock CF**: `Key` → `Lock`
- **Write CF**: `Key_commitTS` → `Write`
- **Default CF**: `Key_startTS` → `Value`

### 事务命令（`txn/commands/`）

所有事务命令的统一抽象：

| 命令 | 文件 | 描述 |
|------|------|------|
| `Prewrite` | `prewrite.rs` | Prewrite（乐观/悲观） |
| `PessimisticRollback` | `pessimistic_rollback.rs` | 悲观锁回滚 |
| `Commit` | `commit.rs` | Commit |
| `Rollback` | `rollback.rs` | Rollback |
| `Cleanup` | `cleanup.rs` | 清理锁 |
| `ResolveLock` | `resolve_lock.rs` | 批量解析锁 |
| `TxnHeartBeat` | `txn_heart_beat.rs` | 事务心跳 |
| `CheckTxnStatus` | `check_txn_status.rs` | 检查事务状态 |
| `AcquirePessimisticLock` | `acquire_pessimistic_lock.rs` | 获取悲观锁 |
| `TxnFile` | `txn_file.rs` | Txn File 操作（CSE 新增） |

命令 trait：
```rust
trait Command {
    fn process_write(&self, txn: &mut MvccTxn, reader: &mut SnapshotReader) -> Result<...>;
    fn gen_lock(&self) -> Vec<Key>;  // 需要的 latch keys
}
```

### Store（`txn/store.rs`，1602 行）

`Store` trait 定义 MVCC 存储操作接口：

| 方法 | 描述 |
|------|------|
| `get()` | 读取 key |
| `scan()` | 范围扫描 |
| `prewrite()` | Prewrite |
| `commit()` | Commit |
| `cleanup()` | 清理 |
| `acquire_pessimistic_lock()` | 悲观锁 |

### Flow Controller（`txn/flow_controller/`）

写流量控制：

| 类型 | 描述 |
|------|------|
| `SingletonFlowController` | 单控制器 |
| `TabletFlowController` | Tablet 级别控制 |

### Latch（`txn/latch.rs`）

Key 级别锁，防止同一 key 并发写冲突：

```rust
struct Latch {
    slots: Vec<Mutex<HashSet<Key>>>
}
```

### Region Latch（`txn/region_latch.rs`）

Region 级别锁（CSE 可能新增）。

### TxnStatusCache（`txn/txn_status_cache.rs`）

事务状态缓存，加速事务状态查询。

## CSE 特有改动

1. **CloudStore trait**：`storage.CloudStore` 扩展 Store trait
2. **Txn File 命令**：`commands/txn_file.rs` 支持基于文件的事务
3. **is_txn_file 标记**：Commit 命令支持 `is_txn_file` 字段

## 关键流程

### Prewrite 流程

```
scheduler.run(Prewrite{keys, ...})
  │
  ▼ 获取 latch
process_write()
  ├─► SnapshotReader 读取每个 key 的锁和最新写入
  ├─► 冲突检测
  │     ├─► 写冲突（commit_ts > start_ts）
  │     └─► 锁冲突（存在未提交的锁）
  ├─► MvccTxn.put_lock() — 写入锁
  └─► 返回 modifies
  │
  ▼ 释放 latch
engine.async_write(modifies) → RaftKv → RfStore
```

### Commit 流程

```
scheduler.run(Commit{keys, lock_ts, commit_ts})
  │
  ▼ 获取 latch
process_write()
  ├─► SnapshotReader 读取每个 key 的锁
  ├─► 验证锁（lock_ts 匹配）
  ├─► MvccTxn.put_write() — 写入 Write 记录
  ├─► MvccTxn.unlock_key() — 删除锁
  └─► 返回 modifies
  │
  ▼
engine.async_write(modifies)
```

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `txn/scheduler.rs` | 2816 | 事务调度器 |
| `txn/store.rs` | 1602 | Store trait 实现 |
| `txn/txn_status_cache.rs` | 978 | 事务状态缓存 |
| `txn/latch.rs` | — | Key latch |
| `txn/region_latch.rs` | — | Region latch |
| `txn/sched_pool.rs` | 242 | 调度线程池 |
| `txn/flow_controller/` | — | 流量控制 |
| `txn/commands/` | — | 所有事务命令 |
| `mvcc/` | — | MVCC 引擎 |
| `kv/` | — | KV 引擎抽象 |
| `types.rs` | — | 类型定义 |

## 总规模

`src/storage/` 下约 149 个 `.rs` 文件，总计约 **25K LOC**。