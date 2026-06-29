# 写请求全生命周期

> 一个写请求从客户端发送到 CSE，到最终返回结果，经过的完整链路。
> 以 Pessimistic Prewrite → Commit 为例（最常见的写入路径）。

## 全局视图

```
Client (TiDB)
  │
  │ ① gRPC: PessimisticLock
  ▼
Cloud Server (service/kv.rs)
  │
  │ ② Storage::sched_command()
  ▼
Scheduler (txn/scheduler.rs)
  │
  │ ③ process_write(): MVCC 冲突检测 + 写入
  ▼
RaftKv (cloud_server/raftkv.rs)
  │
  │ ④ async_write(): 构建 RaftCmdRequest
  ▼
RfStore PeerFSM (rfstore/peer_fsm.rs)
  │
  │ ⑤ on_raft_ready(): propose → Ready
  ▼
IoWorker (rfstore/peer_worker.rs)
  │
  │ ⑥ persist(): RfEngine WAL 持久化
  ▼
RfStore PeerFSM (peer_fsm.rs)
  │
  │ ⑦ on_persisted(): 推进 Raft 状态
  ▼
RfStore Apply (rfstore/apply.rs)
  │
  │ ⑧ apply: 应用到 KvEngine
  ▼
Client 收到响应
```

---

## 阶段 ①：gRPC 接收

**入口**：`components/cloud_server/src/service/kv.rs`

```
KVService::future_pessimistic_lock()
  │
  ▼
解析 gRPC 请求 → PessimisticLockRequest
  │
  ▼
构建 Storage::acquire_pessimistic_lock() 调用
  │
  ▼
future::pair() → 发送到 Storage 层，返回 future 给 gRPC
```

**关键上下文**：
- `Context`：region_id、peer_id、 isolation_level 等
- `ConcurrencyManager`：确保 max_ts 一致性
- 请求会检查 deadline 是否过期

---

## 阶段 ②：Storage 调度

**路径**：`src/storage/ → scheduler.rs`

```
Storage::sched_command(cmd, callback)
  │
  ▼
Scheduler::run(cmd)
  │
  ├─► 计算 latch keys（cmd.gen_lock()）
  ├─► 尝试获取 latch
  │     ├─ 成功 → 继续
  │     └─ 冲突 → 排队等待（latch release 后唤醒）
  │
  ├─► 获取 Region Snapshot
  │     └─► RaftKv.snapshot() → KvEngine Snap
  │
  └─► 提交到 SchedPool 线程池执行
        └─► scheduler.process(snap, task)
```

**Latch 机制**：
- 按 key hash 分配 slot（避免全局锁）
- 同一 key 的写操作串行化
- 保证同一 key 不会被并发修改

---

## 阶段 ③：MVCC 写入处理

**路径**：`src/storage/txn/scheduler.rs::process_write()`

```
process_write(snapshot, task)
  │
  ▼ 构建 WriteContext
WriteContext { lock_mgr, concurrency_manager, statistics, ... }
  │
  ▼
command_process_write!(cmd, snapshot, context)
  │
  ▼ 调用具体命令的 process_write()
AcquirePessimisticLock::process_write(snap, context)
  │
  ├─► 创建 SnapshotReader（读取 CF_LOCK, CF_WRITE, CF_DEFAULT）
  ├─► 检查锁冲突:
  │     ├─► 有锁 + 非自己 → 返回 LockInfo（进入 LockManager 等待）
  │     ├─► 有锁 + 是自己 → 更新 TTL
  │     └─► 无锁 → 继续
  ├─► 检查写冲突:
  │     └─► commit_ts > start_ts 的已提交写入 → WriteConflict
  ├─► 创建 MvccTxn，构建 modifies:
  │     └─► txn.put_lock(key, Lock { ts, primary, ... })
  └─► 返回 WriteResult { to_be_write, pr, lock_info, ... }
```

**如果是 Prewrite**：
```
Prewrite::process_write(snap, context)
  ├─► 逐 key 检查
  │     ├─► SnapshotReader.load_lock() → 锁冲突检查
  │     ├─► SnapshotReader.get_write() → 写冲突检查
  │     └─► 1PC/2PC 分支
  ├─► MvccTxn.put_lock(key, Lock)
  │     └─► 生成 Modify::Put(CF_LOCK, encoded_key, lock_bytes)
  └─► 返回 WriteResult
```

**WriteResult 结构**：
```rust
WriteResult {
    ctx: Context,
    to_be_write: WriteData,     // 待写入的 modifies
    pr: ProcessResult,          // 处理结果
    lock_info: Option<LockInfo>,// 锁冲突信息
    released_locks: ReleasedLocks,
    lock_guards: Vec<LockGuard>,
    response_policy: ResponsePolicy,
}
```

**后续处理**：
```
如果有 lock_info:
  └─► LockManager::wait_for() → 注册等待 → 等锁释放/超时/死锁
      └─► 锁释放后 → 重新执行 acquire_lock

如果无冲突:
  └─► engine.async_write(to_be_write)  → 阶段 ④
```

---

## 阶段 ④：RaftKv 适配

**路径**：`components/cloud_server/src/raftkv.rs::async_write()`

```
RaftKv::async_write(ctx, batch, subscribed, on_applied)
  │
  ├─► modifies_to_requests(ctx, &mut batch)
  │     └─► 将 Modify 列表编码为 RaftCmdRequest
  │           每个 Modify::Put/Delete → Request { CmdType, key, value }
  │
  ├─► 构建 RaftCmdRequest:
  │     ├─► header: region_id, peer_id, term, epoch
  │     └─► custom_request: 编码后的修改
  │
  ├─► 创建回调 channel (WriteResFeed):
  │     ├─► proposed_cb: Raft propose 成功后通知
  │     └─► committed_cb: Raft commit 后通知
  │
  └─► router.send(cmd)
        └─► 发送到 RfStore RaftWorker
```

**Modify → Request 映射**：

| Modify | RaftCmdRequest |
|--------|----------------|
| `Put(CF_DEFAULT, key, value)` | `Request { Put, cf: "default", key, value }` |
| `Put(CF_LOCK, key, value)` | `Request { Put, cf: "lock", key, value }` |
| `Put(CF_WRITE, key, value)` | `Request { Put, cf: "write", key, value }` |
| `Delete(CF, key)` | `Request { Delete, cf, key }` |

**Txn File 特殊处理**：
- 如果 `batch.txn_file.is_some()` → 作为 CustomRequest 携带 TxnFile 元数据
- Txn File 数据已提前写入 DFS，Raft 只同步元数据

---

## 阶段 ⑤：Raft Propose + Ready

**路径**：`components/rfstore/src/store/peer_fsm.rs`

```
RaftWorker 循环:
  │
  ▼ 收到 RaftCmdRequest
PeerMsgHandler::on_raft_command(cmd)
  │
  ├─► pre_propose(cmd)
  │     └─► 检查 region epoch、peer 状态
  │
  ├─► peer.propose(cmd)
  │     └─► raft_group.propose(data) → entry 暂存到 pending
  │
  ▼ 下一个 tick
PeerFsm::on_raft_ready()
  │
  ├─► peer.raft_group.ready()
  │     └─► 返回 Ready { entries, hard_state, messages, ... }
  │
  ├─► 处理 committed entries:
  │     └─► 发送到 ApplyWorker
  │
  ├─► 构建 IoTask:
  │     ├─► WriteBatch { peer_batches: entries + state }
  │     └─► follower messages
  │
  ├─► IoTask 发送到 IoWorker channel
  │
  └─► 发送 follower messages (经 Transport → RaftClient)
```

---

## 阶段 ⑥：WAL 持久化

**路径**：`components/rfstore/src/store/peer_worker.rs::IoWorker`

```
IoWorker::run()
  │
  ▼ 从 channel 接收 IoTask
  │
  ├─► 合并多个 IoTask 的 WriteBatch
  │
  ▼
RfEngine::write(wb) / persist(wb)
  │
  ├─► Writer::append(entries)
  │     ├─► 序列化到 WAL buffer
  │     └─► 写入 sync WAL 文件
  │
  ├─► WAL fsync (确保持久化)
  │
  └─► 发送 PeerMsg::Persisted 回 RaftWorker
```

**持久化确认后**：
```
peer_fsm::on_persisted(persist_res)
  │
  ├─► 更新 raft 状态 (last_persist_index)
  ├─► 发送 AppendResponse 给 leader（如果自己是 follower）
  └─► 如果是 leader → 更新 follower 的 match_index → 可能推进 commit
```

---

## 阶段 ⑦：广播 + Commit

```
Leader 持久化后:
  │
  ├─► 发送 MsgAppend 给 followers（包含 entries）
  │
  ▼ Followers 持久化
Followers 回复 MsgAppendResponse
  │
  ▼ Leader 收到多数确认
raft_group.advance() → commit_index 推进
  │
  ▼ committed entries 可被 apply
发送 committed entries 给 ApplyWorker
```

---

## 阶段 ⑧：Apply 到 KvEngine

**路径**：`components/rfstore/src/store/apply.rs`

```
ApplyWorker 收到 committed entries
  │
  ▼
Applier::handle_apply_msg(entries)
  │
  ├─► 遍历 entries
  │
  ├─► 普通 KV 写入 (Put/Delete):
  │     ├─► 解码 RaftCmdRequest
  │     ├─► 写入 KvEngine
  │     └─► 更新 apply_state
  │
  ├─► ChangeSet 写入:
  │     ├─► KvEngine::prepare_change_set()
  │     │     ├─► Flush: 加载 L0Create → 注册 SSTable
  │     │     ├─► Compaction: 替换 SSTable 集合
  │     │     └─► Ingest: 加载外部 SSTable
  │     └─► 更新 shard 元数据
  │
  └─► 发送 MsgApplyResult 回 RaftWorker
        └─► 通知 callback → 回调到 gRPC 层
```

**Callback 链路**：

```
ApplyWorker → RaftWorker
  │
  ▼
PeerMsgHandler::on_apply_result(res)
  │
  ▼
执行 on_applied callback
  │
  ▼
WriteResFeed::notify_committed()
  │
  ▼
RaftKv::async_write 的返回 stream 产出 WriteEvent::Committed
  │
  ▼
Scheduler::finish_write()
  │
  ▼
callback(pr) → KVService 的 gRPC callback
  │
  ▼
gRPC response 序列化 → 发送给 Client
```

---

## Pessimistic Lock → Prewrite → Commit 完整时序

```
Client          KVService       Scheduler      RaftKv        RfStore        RfEngine      KvEngine
  │                │               │              │              │              │             │
  │─Lock(key)────►│               │              │              │              │             │
  │                │─sched_cmd───►│              │              │              │             │
  │                │               │─get_latch──►│              │              │             │
  │                │               │─process_wr──►│              │              │             │
  │                │               │              │─async_write─►│              │             │
  │                │               │              │              │─propose────►│             │
  │                │               │              │              │              │─WAL persist│
  │                │               │              │              │◄─persisted──│             │
  │                │               │              │              │─broadcast───│             │
  │                │               │              │              │─apply───────│────────────►│
  │                │               │◄─callback────│◄─applied────│              │             │
  │◄─Lock OK──────│               │              │              │              │             │
  │                │               │              │              │              │             │
  │─Prewrite─────►│─sched_cmd───►│              │              │              │             │
  │                │               │─process_wr──►│              │              │             │
  │                │               │              │─async_write─►│              │             │
  │                │               │              │              │─WAL─────────►│             │
  │                │               │              │              │─apply───────│────────────►│
  │◄─Prewrite OK─│◄─callback────│◄─applied────│              │              │             │
  │                │               │              │              │              │             │
  │─Commit───────►│─sched_cmd───►│              │              │              │             │
  │                │               │─MVCC commit─►│              │              │             │
  │                │               │              │─async_write─►│              │             │
  │                │               │              │              │─WAL─────────►│             │
  │                │               │              │              │─apply───────│────────────►│
  │◄─Commit OK───│◄─callback────│◄─applied────│              │              │             │
  │                │               │              │              │              │             │
```

## 性能关键路径

| 阶段 | 耗时因素 | 优化 |
|------|----------|------|
| gRPC | 网络延迟 | — |
| Latch | 同 key 并发 | 分 slot 减少冲突 |
| MVCC process_write | 磁盘读（snapshot read） | BlockCache 缓存 |
| Raft propose | 内存操作 | — |
| WAL persist | **fsync 延迟（最关键）** | 批量合并、双写异步 |
| Network broadcast | 跨节点网络 | gRPC 批量发送 |
| Apply | KvEngine 写入 | MemTable 内存写入 |

**WAL persist 是写延迟的主要决定因素**：一次写入需要等待 fsync 完成才能返回（多数节点持久化）。IoWorker 的批量合并是关键优化——多个 propose 合并到一次 fsync。

## 参考交叉

- [[rfstore#IoWorker]] — I/O 持久化详细实现
- [[rfstore#Apply]] — Apply 状态机详细实现
- [[rfengine#Writer]] — WAL 写入器详细实现
- [[storage#Scheduler]] — Scheduler 调度详细实现
- [[storage#MVCC]] — MVCC 读写详细实现
- [[cloud-server#RaftKv]] — RaftKv 适配层详细实现
- [[lock-manager]] — 锁等待和死锁检测