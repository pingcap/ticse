# Lock Manager — 锁管理器

> Lock Manager 负责悲观事务的锁等待管理和死锁检测。
> 位于 `src/server/lock_manager/`，共 3620 行。

## 概述

在悲观事务模式下，多个事务可能争用同一行的锁。Lock Manager 负责：
1. **等待管理**：事务遇到锁时进入等待队列
2. **死锁检测**：检测循环等待并回滚其中一个事务
3. **锁唤醒**：锁释放时唤醒等待者
4. **Pipeline 优化**：支持悲观锁的 pipelined 写入

## 架构

```
┌────────────────────────────────────────────────────────┐
│                    LockManager                          │
│                                                        │
│  ┌──────────────────────┐  ┌─────────────────────────┐│
│  │   WaiterManager      │  │   Deadlock Detector     ││
│  │   (等待管理线程)      │  │   (死锁检测线程)         ││
│  │                      │  │                         ││
│  │  key → [Waiter...]   │  │  detect_table:          ││
│  │  Delay (超时定时器)   │  │    ts → Locks           ││
│  │  wake_up / cancel    │  │  role-based 激活        ││
│  └──────────┬───────────┘  └───────────┬─────────────┘│
│             │                           │              │
│             └──────── gRPC ─────────────┘              │
│                    WaitForEntry 交换                    │
└────────────────────────────────────────────────────────┘
```

LockManager 运行两个独立线程：
- **WaiterManager 线程**：管理等待队列、超时、唤醒
- **Detector 线程**：死锁检测（仅 Leader 节点活跃检测）

## 核心组件

### LockManager（`mod.rs`，576 行）

顶层结构体，持有两个 Worker 的句柄：

```rust
pub struct LockManager {
    waiter_mgr_worker: Option<FutureWorker<waiter_manager::Task>>,
    detector_worker: Option<FutureWorker<deadlock::Task>>,
    waiter_mgr_scheduler: WaiterMgrScheduler,
    detector_scheduler: DetectorScheduler,
    waiter_count: Arc<AtomicUsize>,
    token_allocator: Arc<AtomicU64>,
    pipelined: Arc<AtomicBool>,              // pipelined 悲观锁
    in_memory: Arc<AtomicBool>,              // 内存锁
    wake_up_delay_duration_ms: Arc<AtomicU64>,
}
```

关键方法（实现 `LockManagerTrait`）：

| 方法 | 描述 |
|------|------|
| `acquire_locks()` | 悲观锁获取（可能等待） |
| `wait_for()` | 注册锁等待 |
| `update_wait_for()` | 更新等待信息 |
| `wake_up()` | 锁释放时唤醒等待者 |
| `has_waiter()` | 是否有等待中的事务 |
| `cycle_waiter()` | 死锁回滚时清理 |

**Pipelined 悲观锁**：
- `pipelined = true` 时，悲观锁写入不等待 Raft apply 完成就返回
- 减少悲观锁延迟，但可能在节点故障时丢失锁

**内存锁（In-memory pessimistic lock）**：
- `in_memory = true` 时，悲观锁仅存在内存中
- 不经过 Raft，延迟最低
- 节点重启后锁丢失

### WaiterManager（`waiter_manager.rs`，1141 行）

管理等待锁的事务队列。

**Waiter 结构体**：

```rust
struct Waiter {
    start_ts: TimeStamp,          // 等待事务的 start_ts
    wait_for_ts: TimeStamp,       // 等待的锁持有者 ts
    key: Vec<u8>,                 // 等待的 key
    hash: u64,                    // key hash（用于死锁检测）
    lock_digest: LockDigest,      // 锁摘要
    delay: Delay,                 // 超时定时器
    diagnostic_ctx: DiagnosticContext,
    cancel_cb: CancellationCallback,  // 被取消时的回调
}
```

**Task 枚举**：

| 变体 | 描述 |
|------|------|
| `WaitFor { waiter, ... }` | 注册等待 |
| `WakeUp { lock_ts, key_hashes, ... }` | 锁释放，唤醒等待者 |
| `RemoveWaiter { start_ts, hash }` | 移除特定等待者 |
| `UpdateWaitFor { token, ... }` | 更新等待目标 |
| `Dump { ... }` | 诊断 dump |

**等待管理逻辑**：

```
事务 A 遇到事务 B 的锁:
  │
  ▼
WaiterManager::handle_wait_for()
  ├─► 创建 Waiter { start_ts=A, wait_for_ts=B }
  ├─► 启动 Delay 定时器 (WaitTimeout)
  ├─► 插入 key → waiter 队列
  │
  ▼ 发送 WaitForEntry 到 Detector
Detector::detect_deadlock()
  │
  ├─► 无死锁 → 等待
  │     ├─► B 释放锁 → WakeUp → 唤醒 A
  │     └─► 超时 → Delay 触发 → 取消等待 → 返回超时错误
  │
  └─► 检测到死锁 → 回滚其中一个事务
        └─► 取消 Waiter → 执行 cancel_cb
```

### Deadlock Detector（`deadlock.rs`，1585 行）

分布式死锁检测器，基于 Leader 检测模式。

**Locks 结构体**：

```rust
struct Locks {
    ts: TimeStamp,                         // 锁持有者 ts
    keys: Vec<(u64, Vec<u8>)>,             // 持有的锁 (hash, key)
    resource_group_tag: Vec<u8>,
    last_detect_time: Instant,
}
```

**detect_table**：

```
detect_table: HashMap<TimeStamp, Locks>

含义：ts → 该事务持有的所有锁
用于构建 wait-for graph

例如：
  ts=10 的锁 → keys=[k1, k2]
  ts=20 等待 k1（被 ts=10 持有）
  ts=10 等待 k3（被 ts=20 持有）
  → 检测到环: 10 → 20 → 10（死锁）
```

**Role-based 激活**：

| 角色 | 行为 |
|------|------|
| Leader | 活跃检测：接收所有 Store 的 WaitForEntry，构建全局 wait-for graph |
| Follower | 转发 WaitForEntry 给 Leader |
| Candidate | 暂停检测 |

**死锁检测流程**：

```
Store 1 (Leader):
  │
  ▼ 定期触发
Detector::detect()
  │
  ├─► 遍历 detect_table，构建 wait-for graph
  │
  ├─► 检测环（DFS/BFS）
  │     └─► 如果找到环 → 选择牺牲者（通常 ts 最小的）
  │
  └─► 通知牺牲者所在 Store
        └─► WaitForEntry { deadlock_key_hash, ... }
              └─► WaiterManager 取消对应 Waiter
                    └─► 执行 cancel_cb → 返回 Deadlock 错误给客户端

Store 2+ (Follower):
  │
  ▼
收到锁冲突 → 构建 WaitForEntry → gRPC 发送给 Leader
```

**WaitForEntry protobuf**：

| 字段 | 描述 |
|------|------|
| `txn` | 等待者 ts |
| `wait_for_txn` | 被等待者 ts |
| `key_hash` | 冲突 key hash |
| `key` | 冲突 key（诊断用） |
| `resource_group_tag` | 资源组标签 |
| `deadlock_key_hash` | 死锁时的 key hash |

### DeadlockService（`deadlock.rs`）

gRPC 服务，处理跨 Store 的 WaitForEntry 交换：

| 方法 | 描述 |
|------|------|
| `wait_for()` | Follower → Leader 发送等待信息（双向流） |
| `detect()` | 内部检测触发 |

### Client（`client.rs`，87 行）

死锁检测的 gRPC 客户端，向其他 Store 发送 WaitForEntry。

### Config（`config.rs`，158 行）

| 配置 | 默认值 | 描述 |
|------|--------|------|
| `wait_for_lock_timeout` | 1s | 等锁超时 |
| `wake_up_delay_duration` | 20ms | 锁释放后唤醒延迟 |
| `pipelined` | true | Pipelined 悲观锁 |
| `in_memory` | false | 内存悲观锁 |

## 与 Storage 层的交互

```
Storage::sched_command(AcquirePessimisticLock)
  │
  ▼
Scheduler::process_write()
  ├─► command.process_write()
  │     ├─► 检查 key 是否有锁冲突
  │     └─► 如果有冲突 → 返回 LockInfo
  │
  ├─► 如果有 LockInfo → LockManager::wait_for()
  │     ├─► 注册 Waiter
  │     └─► 发起死锁检测
  │
  ├─► 如果无冲突 → 直接写入悲观锁
  │
  └─► 锁释放时 → LockManager::wake_up()
        └─► 唤醒等待的 Waiter
```

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `deadlock.rs` | 1585 | 死锁检测器、DetectTable、DeadlockService |
| `waiter_manager.rs` | 1141 | 等待管理器、Waiter/Delay |
| `mod.rs` | 576 | LockManager 顶层、LockManagerTrait 实现 |
| `config.rs` | 158 | Config 配置 |
| `client.rs` | 87 | gRPC 客户端 |
| `metrics.rs` | 73 | Prometheus 指标 |