# Stress Test Framework 代码结构分析

## 一、模块总览

```
tests/stress/
├── mod.rs              (503L)  入口 + 双进程架构
├── config.rs          (1167L)  配置解析
├── cluster.rs          (554L)  TiKV 集群封装
├── worker/
│   ├── mod.rs         (1547L)  Worker 主循环 + 操作执行
│   └── keylock.rs      (133L)  分片键锁
├── workload.rs         (498L)  随机操作生成器
├── refstore.rs         (186L)  Test Oracle (RocksDB)
├── pending.rs          (128L)  Pending 追踪器
├── validator.rs        (284L)  Test Oracle 验证
├── state_validator.rs  (236L)  LSM 结构验证
├── log_validator.rs    (298L)  日志验证
├── ingest_helper.rs    (212L)  SST Ingest 辅助
├── error_injection.rs   (42L)  Failpoint 配置
└── report.rs           (366L)  测试报告
```

---

## 二、模块职责

| 模块 | 职责 | 核心结构 |
|------|------|----------|
| **mod.rs** | 双进程架构入口，Control/Worker 分发 | `run_stress_test()`, `spawn_worker()` |
| **worker/** | Worker 子进程主循环，操作执行 | `Checkpoint`, `OpExecutor`, `ThreadContext` |
| **workload.rs** | 随机操作生成（种子确定性） | `WorkloadGenerator`, `Operation` enum |
| **refstore.rs** | Test Oracle 持久存储 | `RefStore` (RocksDB 封装) |
| **pending.rs** | In-flight 操作追踪 | `PendingTracker` (文件 append) |
| **keylock.rs** | 共享键空间锁 | `KeyLock` (1024 分片 RwLock) |
| **cluster.rs** | TiKV 集群生命周期 | `StressCluster` |
| **validator.rs** | 崩溃恢复后数据验证 | `verify_data()`, `LockAwareReader` |
| **config.rs** | STRESS_ARGS 参数解析 | `StressConfig` |

---

## 三、主要流程

### Flow 1: 双进程架构

```
┌─────────────────────────────────────────────────────────┐
│ Control Process (test_stress entry)                     │
│                                                         │
│  1. stress_test_main()                                  │
│     ├─ Clean up previous data                           │
│     └─ run_stress_test()                                │
│        │                                                │
│        ▼ (loop until duration)                          │
│  2. spawn_worker()  ────────────────┐                   │
│     └─ Command::new(STRESS_WORKER=1) │                  │
│                                      │                  │
│  3. sleep(random interval)           │                  │
│                                      │                  │
│  4. SIGKILL worker ◄─────────────────┘                  │
│                                                         │
│  5. Restart cluster for verification                    │
│     └─ cluster.start_for_restart()                      │
│                                                         │
│  6. validate_all()                                      │
│     ├─ verify_data() - Test Oracle                      │
│     ├─ validate_lsm_structure() - LSM                   │
│     └─ validate_logs() - Log scan                       │
└─────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────┐
│ Worker Subprocess (STRESS_WORKER=1)                     │
│                                                         │
│  worker_main()                                          │
│  ├─ Start embedded TiKV cluster                         │
│  ├─ Initialize RefStore + Checkpoint                    │
│  ├─ spawn_workload_threads() (N threads)                │
│  │   └─ Each thread: run_workload_thread()              │
│  ├─ spawn_gc_background() (optional)                    │
│  └─ Wait for threads or SIGKILL                         │
└─────────────────────────────────────────────────────────┘
```

### Flow 2: 单次写操作 (Pending Protocol)

```
┌─ Thread N ────────────────────────────────────────────┐
│                                                        │
│  1. generator.next_op() → Operation::Put              │
│                                                        │
│  2. KeyLock.write_keys() → 获取独占锁                  │
│                                                        │
│  3. pending.set(keys) + pending.flush()               │
│     └─ 写入 pending 文件 + fdatasync                   │
│                                                        │
│  4. client.kv_mutate() → TiKV 写入                    │
│     └─ 2PC: Prewrite → Commit                          │
│                                                        │
│  5. refstore.put_batch() → 更新 Test Oracle            │
│                                                        │
│  6. if should_sync() → Checkpoint.do_checkpoint()      │
│     ├─ refstore.sync() → RocksDB WAL sync             │
│     └─ pending.clear() → 清除本线程 pending            │
│                                                        │
│  ─────────────── SIGKILL 可能发生点 ──────────────────  │
│  ① 3 之前: 无影响                                      │
│  ② 3-4 之间: pending 有 key，TiKV 无 → 验证跳过       │
│  ③ 4-5 之间: TiKV 有，RefStore 无，pending 有 → 跳过  │
│  ④ 5-6 之间: 状态一致，pending 下次清除               │
└────────────────────────────────────────────────────────┘
```

### Flow 3: 崩溃恢复验证

```
┌─ validate_all() ──────────────────────────────────────┐
│                                                        │
│  1. Test Oracle Verification (verify_data)            │
│     ├─ load_pending_keys() → 加载所有 pending 文件    │
│     ├─ for (key, value) in refstore.iter():           │
│     │   ├─ if key in pending → skip                   │
│     │   ├─ cluster.kv_get(key) → 读 TiKV              │
│     │   └─ compare value → mismatch = BUG!            │
│     └─ Lock resolution if needed                       │
│                                                        │
│  2. State Validation (LSM structure)                  │
│     └─ Check LSM tree invariants                       │
│                                                        │
│  3. Log Validation                                     │
│     ├─ Scan tikv.log for ERROR/WARN                   │
│     └─ Filter by allowlist                            │
└────────────────────────────────────────────────────────┘
```

### Flow 4: 多线程并发模型

```
┌─────────────────────────────────────────────────────────┐
│                    Shared Resources                     │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐     │
│  │ StressCluster│  │  RefStore   │  │ Checkpoint  │     │
│  │ (Arc<Mutex>) │  │(Arc<RocksDB>)│  │ (Mutex gate)│     │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘     │
│         │                │                │             │
│  ┌──────┴────────────────┴────────────────┴──────┐     │
│  │              KeyLock (if shared keyspace)      │     │
│  │              1024 RwLock shards                │     │
│  └────────────────────────────────────────────────┘     │
│                                                         │
├─────────────────────────────────────────────────────────┤
│                   Per-Thread Resources                  │
│                                                         │
│  Thread 0           Thread 1           Thread N         │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐   │
│  │ThreadContext│   │ThreadContext│   │ThreadContext│   │
│  │ ├─Generator │   │ ├─Generator │   │ ├─Generator │   │
│  │ │  (seed+0) │   │ │  (seed+1) │   │ │  (seed+N) │   │
│  │ └─Pending   │   │ └─Pending   │   │ └─Pending   │   │
│  │   (file_0)  │   │   (file_1)  │   │   (file_N)  │   │
│  └─────────────┘   └─────────────┘   └─────────────┘   │
└─────────────────────────────────────────────────────────┘
```

---

## 四、关键设计决策

| 设计点 | 决策 | 原因 |
|--------|------|------|
| **Pending 协议** | Mark → Flush → TiKV → RefStore → Checkpoint | 避免 false positive |
| **Per-thread Pending** | 每线程独立文件 | 避免 Delete-tombstone 场景的 false positive |
| **KeyLock 分片** | 1024 个 RwLock | 减少锁竞争 + 防死锁（排序获取） |
| **Checkpoint 串行** | Mutex gate | 避免多线程同时 sync 导致竞态 |
| **单向验证** | RefStore → TiKV | 避免 TiKV 多余 key 的 false positive |
| **Grace Period** | Failpoint 延迟启用 | 确保有数据后再注入故障 |

---

## 五、Seed 机制（确定性故障注入）

### 5.1 Seed 分配

```
config.seed = 12345
      │
      ├──► Workload Threads (显式初始化)
      │      Thread 0: seed + 1000 + 0 = 13345
      │      Thread 1: seed + 1000 + 1 = 13346
      │      Thread N: seed + 1000 + N = 13345+N
      │
      └──► Background Threads (Thread Hook 自动初始化)
             compaction: hash(12345, "compaction")
             flush:      hash(12345, "flush")
             free-mem:   hash(12345, "free-mem")
             ...
```

### 5.2 初始化机制

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    Thread 初始化流程                                         │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Worker 启动                                                                 │
│       │                                                                     │
│       ▼                                                                     │
│  enable_deterministic_with_seed(seed, rate)                                 │
│       │                                                                     │
│       ├──► 注册 Thread Hook (THREAD_START_HOOKS)                            │
│       │         hook: |thread_name| {                                       │
│       │             if !thread_name.starts_with("workload-") {              │
│       │                 let seed = hash(base_seed, thread_name);            │
│       │                 init_thread(seed, rate);                            │
│       │             }                                                       │
│       │         }                                                           │
│       │                                                                     │
│       └──► 存储 Fallback 配置                                                │
│             BACKGROUND_THREAD_FALLBACK_SEED = seed                          │
│             BACKGROUND_THREAD_ERROR_RATE_BITS = rate                        │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  【路径 A: Workload Thread】                                                 │
│                                                                             │
│  spawn_workload_threads()                                                   │
│       │                                                                     │
│       ▼                                                                     │
│  thread::Builder::new()                                                     │
│      .name("workload-0")                                                    │
│      .spawn_wrapper(|| {                                                    │
│          // Hook 跳过 workload-* 线程                                        │
│          init_thread(seed + 1000 + 0, rate);  // 显式初始化                  │
│          run_workload_loop();                                               │
│      })                                                                     │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  【路径 B: Background Thread (kvengine)】                                    │
│                                                                             │
│  Engine::open()                                                             │
│       │                                                                     │
│       ▼                                                                     │
│  thread::Builder::new()                                                     │
│      .name("compaction")                                                    │
│      .spawn_wrapper(|| {                                                    │
│          call_thread_start_hooks();  // ← Hook 触发！                        │
│          // hook 检测到 "compaction" != "workload-*"                         │
│          // 调用 init_thread(hash(seed, "compaction"), rate)                │
│          run_compaction();                                                  │
│      })                                                                     │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  【路径 C: Fallback (第三方库线程)】                                          │
│                                                                             │
│  某些不使用 spawn_wrapper() 的线程                                           │
│       │                                                                     │
│       ▼                                                                     │
│  首次调用 fail_point!("xxx")                                                 │
│       │                                                                     │
│       ▼                                                                     │
│  should_inject() 检测到 THREAD_STATE == None                                │
│       │                                                                     │
│       ▼                                                                     │
│  使用 BACKGROUND_THREAD_FALLBACK_SEED 懒初始化                               │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 5.3 确定性保证

| 线程类型 | Seed 来源 | 确定性 |
|----------|-----------|--------|
| Workload | `seed + 1000 + thread_id` | ✅ 每线程独立 |
| Background (Hook) | `hash(seed, thread_name)` | ✅ 每线程独立 |
| Fallback | `FALLBACK_SEED` 直接使用 | ⚠️ 共享（罕见） |

**复现 Bug**：只需提供 `seed` 值，所有线程（包括后台线程）的故障注入序列都能复现。

---

## 六、操作类型

| 类型 | 操作 | 更新 RefStore | 需要 Pending |
|------|------|---------------|--------------|
| **Write** | Put, Delete, Ingest | ✅ | ✅ |
| **Read** | Get, BatchGet, Scan | ❌ (仅验证) | ❌ |
| **Admin** | Flush, Compaction, Split, Merge | ❌ | ❌ |

---

## 七、运行测试

```bash
# 基本运行
STRESS_ARGS="duration=60 threads=4" \
  cargo nextest run -p tests test_stress

# Whitebox 模式 (failpoint 注入)
STRESS_ARGS="duration=120 threads=4 fault_mode=whitebox failpoint_rate=0.01" \
  FAIL_POINT=1 cargo nextest run -p tests test_stress --features failpoints

# Blackbox 模式 (SIGKILL 注入)
STRESS_ARGS="duration=300 threads=8 fault_mode=blackbox min_blackbox_interval=5000 max_blackbox_interval=30000" \
  cargo nextest run -p tests test_stress
```
