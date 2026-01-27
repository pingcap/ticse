# Stress Test Framework

## 1. Module Overview

```
tests/stress/
├── mod.rs              (760L)  Entry + dual-process architecture
├── config.rs          (1263L)  Configuration parsing
├── cluster.rs          (588L)  TiKV cluster wrapper
├── worker.rs          (1778L)  Worker main loop + operation execution
├── workload.rs         (519L)  Random operation generator
├── refstore.rs         (178L)  Test Oracle (RocksDB)
├── pending.rs          (146L)  Pending operation tracker
├── validator.rs        (395L)  Test Oracle verification
├── state_validator.rs  (236L)  LSM structure validation
├── log_validator.rs    (352L)  Log validation
├── ingest_helper.rs    (206L)  SST Ingest helper
├── error_injection.rs  (255L)  Failpoint configuration
├── report.rs           (579L)  Test report + failpoint stats
├── value.rs            (261L)  Value encoding
└── tests/                      Coverage tests
    ├── mod.rs            (7L)  Module declaration
    ├── blackbox_test.rs (143L) Blackbox (SIGKILL) coverage test
    ├── whitebox_test.rs (293L) Whitebox (failpoint) coverage test
    └── unit_tests.rs    (24L)  Unit tests
```

---

## 2. Module Responsibilities

| Module | Responsibility | Core Structures |
|--------|----------------|-----------------|
| **mod.rs** | Dual-process architecture entry, Control/Worker dispatch | `run_stress_test()`, `spawn_worker()` |
| **worker.rs** | Worker subprocess main loop, operation execution | `Checkpoint`, `OpExecutor`, `ThreadContext` |
| **workload.rs** | Random operation generation (seed determinism) | `WorkloadGenerator`, `Operation` enum |
| **refstore.rs** | Test Oracle persistent storage | `RefStore` (RocksDB wrapper) |
| **pending.rs** | In-flight operation tracking | `PendingTracker` (file append) |
| **cluster.rs** | TiKV cluster lifecycle | `StressCluster` |
| **validator.rs** | Post-crash data verification | `verify_data()`, `LockAwareReader` |
| **config.rs** | STRESS_ARGS parameter parsing | `StressConfig` |
| **report.rs** | Test report + failpoint stats | `write_test_report()`, `FailpointHitStats` |
| **error_injection.rs** | Failpoint injection config | `FailpointGroupRates`, `should_inject()` |
| **tests/** | Coverage tests | `blackbox_test`, `whitebox_test` |

---

## 3. Main Flows

### Flow 1: Dual-Process Architecture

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

### Flow 2: Single Write Operation (Pending Protocol)

```
┌─ Thread N ────────────────────────────────────────────┐
│                                                        │
│  1. generator.next_op() → Operation::Put              │
│                                                        │
│  2. KeyLock.write_keys() → acquire exclusive lock     │
│                                                        │
│  3. pending.set(keys) + pending.flush()               │
│     └─ write to pending file + fdatasync              │
│                                                        │
│  4. client.kv_mutate() → TiKV write                   │
│     └─ 2PC: Prewrite → Commit                          │
│                                                        │
│  5. refstore.put_batch() → update Test Oracle         │
│                                                        │
│  6. if should_sync() → Checkpoint.do_checkpoint()      │
│     ├─ refstore.sync() → RocksDB WAL sync             │
│     └─ pending.clear() → clear thread's pending       │
│                                                        │
│  ─────────────── SIGKILL may occur here ─────────────  │
│  ① Before 3: no impact                                │
│  ② Between 3-4: pending has key, TiKV doesn't → skip  │
│  ③ Between 4-5: TiKV has, RefStore doesn't → skip     │
│  ④ Between 5-6: state consistent, pending clears next │
└────────────────────────────────────────────────────────┘
```

### Flow 3: Crash Recovery Verification

```
┌─ validate_all() ──────────────────────────────────────┐
│                                                        │
│  1. Test Oracle Verification (verify_data)            │
│     ├─ load_pending_keys() → load all pending files   │
│     ├─ for (key, value) in refstore.iter():           │
│     │   ├─ if key in pending → skip                   │
│     │   ├─ cluster.kv_get(key) → read TiKV            │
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

### Flow 4: Multi-threaded Concurrency Model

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

## 4. Key Design Decisions

| Design Point | Decision | Rationale |
|--------------|----------|-----------|
| **Pending Protocol** | Mark → Flush → TiKV → RefStore → Checkpoint | Avoid false positives |
| **Per-thread Pending** | Separate file per thread | Avoid false positives in Delete-tombstone scenarios |
| **KeyLock Sharding** | 1024 RwLocks | Reduce lock contention + prevent deadlock (sorted acquisition) |
| **Checkpoint Serialization** | Mutex gate | Avoid race conditions from concurrent sync |
| **One-way Verification** | RefStore → TiKV | Avoid false positives from extra keys in TiKV |
| **Grace Period** | Delayed failpoint activation | Ensure data exists before injecting faults |

---

## 5. Seed Mechanism (Deterministic Fault Injection)

### 5.1 Seed Allocation

```
config.seed = 12345
      │
      ├──► Workload Threads (explicit init)
      │      Thread 0: seed + 1000 + 0 = 13345
      │      Thread 1: seed + 1000 + 1 = 13346
      │      Thread N: seed + 1000 + N = 13345+N
      │
      └──► Background Threads (Thread Hook auto-init)
             compaction: hash(12345, "compaction")
             flush:      hash(12345, "flush")
             free-mem:   hash(12345, "free-mem")
             ...
```

### 5.2 Initialization Mechanism

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    Thread Initialization Flow                                │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Worker startup                                                             │
│       │                                                                     │
│       ▼                                                                     │
│  enable_deterministic_with_seed(seed, rate)                                 │
│       │                                                                     │
│       ├──► Register Thread Hook (THREAD_START_HOOKS)                        │
│       │         hook: |thread_name| {                                       │
│       │             if !thread_name.starts_with("workload-") {              │
│       │                 let seed = hash(base_seed, thread_name);            │
│       │                 init_thread(seed, rate);                            │
│       │             }                                                       │
│       │         }                                                           │
│       │                                                                     │
│       └──► Store Fallback config                                            │
│             BACKGROUND_THREAD_FALLBACK_SEED = seed                          │
│             BACKGROUND_THREAD_ERROR_RATE_BITS = rate                        │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  [Path A: Workload Thread]                                                  │
│                                                                             │
│  spawn_workload_threads()                                                   │
│       │                                                                     │
│       ▼                                                                     │
│  thread::Builder::new()                                                     │
│      .name("workload-0")                                                    │
│      .spawn_wrapper(|| {                                                    │
│          // Hook skips workload-* threads                                   │
│          init_thread(seed + 1000 + 0, rate);  // explicit init              │
│          run_workload_loop();                                               │
│      })                                                                     │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  [Path B: Background Thread (kvengine)]                                     │
│                                                                             │
│  Engine::open()                                                             │
│       │                                                                     │
│       ▼                                                                     │
│  thread::Builder::new()                                                     │
│      .name("compaction")                                                    │
│      .spawn_wrapper(|| {                                                    │
│          call_thread_start_hooks();  // ← Hook triggers!                    │
│          // hook detects "compaction" != "workload-*"                       │
│          // calls init_thread(hash(seed, "compaction"), rate)               │
│          run_compaction();                                                  │
│      })                                                                     │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  [Path C: Fallback (third-party library threads)]                           │
│                                                                             │
│  Some threads not using spawn_wrapper()                                     │
│       │                                                                     │
│       ▼                                                                     │
│  First call to fail_point!("xxx")                                           │
│       │                                                                     │
│       ▼                                                                     │
│  should_inject() detects THREAD_STATE == None                               │
│       │                                                                     │
│       ▼                                                                     │
│  Lazy init using BACKGROUND_THREAD_FALLBACK_SEED                            │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 5.3 Determinism Guarantees

| Thread Type | Seed Source | Determinism |
|-------------|-------------|-------------|
| Workload | `seed + 1000 + thread_id` | ✅ Per-thread independent |
| Background (Hook) | `hash(seed, thread_name)` | ✅ Per-thread independent |
| Fallback | `FALLBACK_SEED` directly | ⚠️ Shared (rare) |

**Reproducing Bugs**: Provide the `seed` value to reproduce fault injection sequences across all threads (including background threads).

---

## 6. Operation Types

| Type | Operations | Updates RefStore | Requires Pending |
|------|------------|------------------|------------------|
| **Write** | Put, Delete, Ingest | ✅ | ✅ |
| **Read** | Get, BatchGet, Scan | ❌ (verify only) | ❌ |
| **Admin** | Flush, Compaction, Split, Merge | ❌ | ❌ |

---

## 7. Running Tests

### 7.1 Stress Test Entry Point

```bash
# Basic run
STRESS_ARGS="duration=60 threads=4" \
  cargo nextest run -p tests test_stress

# Whitebox mode (failpoint injection)
STRESS_ARGS="duration=120 threads=4 fault_mode=whitebox failpoint_rate=0.01" \
  FAIL_POINT=1 cargo nextest run -p tests test_stress --features failpoints

# Blackbox mode (SIGKILL injection)
STRESS_ARGS="duration=300 threads=8 fault_mode=blackbox min_blackbox_interval=5000 max_blackbox_interval=30000" \
  cargo nextest run -p tests test_stress
```

### 7.2 Coverage Tests

Coverage tests verify that fault injection mechanisms trigger correctly:

```bash
# Blackbox coverage test: verify SIGKILL triggers
# Checks crash_count >= 1 in test_report.txt
cargo nextest run -p tests test_blackbox_sigkill_triggers --run-ignored only

# Whitebox coverage tests: verify specific failpoints trigger
# Each test checks hit_count >= 1 for corresponding failpoint
cargo nextest run -p tests 'whitebox_test::test_fp_' --run-ignored only --features failpoints

# Single failpoint coverage test
FAIL_POINT=1 cargo nextest run -p tests test_fp_kvengine_sst_write_io_error \
  --run-ignored only --features failpoints
```

### 7.3 Test Report

After test completion, `test_report.txt` is generated:

```yaml
stress_test_report
summary:
  - duration_s: 60
  - threads: 4
  - fault_mode: blackbox
  - crash_count: 3          # SIGKILL count in blackbox mode
regions:
  - final: 5
  - max: 5
failpoint_hits: (total=42)  # Failpoint trigger stats in whitebox mode
  - kvengine_sst_write_io_error: 15
  - kvengine_sst_sync_io_error: 27
```
