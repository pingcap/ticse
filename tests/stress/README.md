# Stress Test Framework

## 1. Modules
| Module | Lines | Responsibility |
|--------|-------|----------------|
| mod.rs | 982 | Subprocess isolation, control loop, validation orchestration |
| config.rs | 1356 | Command line parsing, TOML load/save, per-iteration param randomization |
| cluster.rs | 599 | TiKV cluster lifecycle (start/stop/restart), DFS, SST ingest |
| worker.rs | 1844 | Worker main loop, operation execution, stats, SyncGate, KeyLock |
| workload.rs | 1052 | Operation generation, SST ingest helpers, value encoding |
| oracle.rs | 431 | RefStore (Test Oracle) + PendingTracker |
| validator.rs | 942 | Data/LSM/log validation, lock resolution |
| error_injection.rs | 256 | Failpoint group config, per-group rates |
| report.rs | 579 | Test report, failpoint stats, disk usage |
| tests/ | 1389 | Coverage tests (blackbox, whitebox, seed, validation, workload_trigger, unit) |

## 2. Main Flows

### 2.1 Process Architecture
```
┌─────────────────────────────────────────────────────────┐
│ test_stress (harness)                                   │
│  └─ run_stress_test_subprocess() ── spawns subprocess   │
│     for isolation (failpoint state, crash simulation)   │
└─────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────┐
│ test_stress_runner (STRESS_RUNNER=1) = Control Process  │
│                                                         │
│  stress_test_main()                                     │
│    ├─ Clean refstore_path, pending_dir, cluster data    │
│    └─ run_stress_test()                                 │
│       │                                                 │
│       ▼ (loop until duration)                           │
│  1. spawn_worker()  ────────────────┐                   │
│     └─ STRESS_WORKER=1 subprocess   │                   │
│                                     │                   │
│  2. sleep(random interval)          │ blackbox only     │
│                                     │                   │
│  3. SIGKILL worker ◄────────────────┘                   │
│                                                         │
│  4. cluster.start_for_restart()                         │
│  5. validate_all() (oracle + LSM + logs)                │
└─────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────┐
│ Worker Subprocess (STRESS_WORKER=1)                     │
│                                                         │
│  worker_main()                                          │
│  ├─ Start embedded TiKV cluster (or start_for_restart)  │
│  ├─ RefStore + PendingTracker                           │
│  ├─ spawn_workload_threads() (stress-worker-N)          │
│  ├─ spawn_gc_background() (optional)                    │
│  ├─ min_whitebox_interval → enable failpoints           │
│  └─ Wait for threads or SIGKILL                         │
└─────────────────────────────────────────────────────────┘
```

### 2.2 Single Write Operation (Pending Protocol)
```
┌─ Thread N ────────────────────────────────────────────┐
│                                                        │
│  1. generator.next_op() → Operation::Put              │
│                                                        │
│  2. KeyLock.write_keys() (if shared_key_range)        │
│                                                        │
│  3. pending.set(keys) + pending.flush()               │
│     └─ write to pending file + fdatasync              │
│                                                        │
│  4. client.kv_mutate() → TiKV write                   │
│     └─ 2PC: Prewrite → Commit                          │
│                                                        │
│  5. refstore.put_batch() → update Test Oracle         │
│                                                        │
│  6. if ops_since_sync >= ops_per_refstore_sync:       │
│     ├─ sync_gate.lock() → refstore.sync()             │
│     └─ pending.clear() (calling thread only)          │
│                                                        │
│  ─────────────── SIGKILL may occur here ─────────────  │
│  ① Before 3: no impact                                │
│  ② Between 3-4: pending has key, TiKV doesn't → skip  │
│  ③ Between 4-5: TiKV has, RefStore doesn't → skip     │
│  ④ Between 5-6: state consistent, pending clears next │
└────────────────────────────────────────────────────────┘
```

### 2.3 Crash Recovery Verification
```
┌─ validate_all() ──────────────────────────────────────┐
│                                                        │
│  1. Test Oracle Verification (verify_data)            │
│     ├─ load_pending_keys() → load all pending files   │
│     ├─ for (key, value) in refstore.iter():           │
│     │   ├─ if key in pending → skip                   │
│     │   ├─ cluster.kv_get(key) → read TiKV            │
│     │   └─ compare value → mismatch = BUG!            │
│     └─ Lock resolution (allow_locked_skips in whitebox)│
│                                                        │
│  2. State Validation (LSM structure)                  │
│     └─ Check LSM tree invariants                       │
│                                                        │
│  3. Log Validation                                     │
│     ├─ Scan tikv.log for ERROR/WARN                   │
│     └─ Filter by allowlist                            │
└────────────────────────────────────────────────────────┘
```

### 2.4 Multi-threaded Concurrency Model
```
┌─────────────────────────────────────────────────────────┐
│                    Shared Resources                     │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐     │
│  │ StressCluster│  │  RefStore   │  │  SyncGate   │     │
│  │ (Arc<Mutex>) │  │(Arc<RocksDB>)│  │ (Mutex)    │     │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘     │
│         │                │                │             │
│  ┌──────┴────────────────┴────────────────┴──────┐     │
│  │              KeyLock (if shared_key_range)     │     │
│  │              1024 RwLock shards                │     │
│  └────────────────────────────────────────────────┘     │
│                                                         │
├─────────────────────────────────────────────────────────┤
│                   Per-Thread Resources                  │
│                                                         │
│  stress-worker-0    stress-worker-1    stress-worker-N  │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐   │
│  │ThreadContext│   │ThreadContext│   │ThreadContext│   │
│  │ ├─Generator │   │ ├─Generator │   │ ├─Generator │   │
│  │ │(seed+1000 │   │ │(seed+1001 │   │ │(seed+1000 │   │
│  │ │ +id)      │   │ │ +id)      │   │ │ +N)       │   │
│  │ └─Pending   │   │ └─Pending   │   │ └─Pending   │   │
│  │   (file_N)  │   │   (file_N)  │   │   (file_N)  │   │
│  └─────────────┘   └─────────────┘   └─────────────┘   │
└─────────────────────────────────────────────────────────┘
```

## 3. Key Design Decisions
| Design Point | Decision | Rationale |
|--------------|----------|-----------|
| Pending Protocol | Mark → Flush → TiKV → RefStore → Sync | Avoid false positives |
| Per-thread Pending | Separate file per thread | Avoid false positives in Delete-tombstone scenarios |
| KeyLock Sharding | 1024 RwLocks | Reduce lock contention + prevent deadlock |
| Sync Serialization | Mutex gate (SyncGate) | Avoid race conditions from concurrent refstore.sync |
| One-way Verification | RefStore → TiKV | Avoid false positives from extra keys in TiKV |
| Grace Period | min_whitebox_interval before failpoints | Ensure data exists before injecting faults |
| Subprocess Isolation | test_stress → test_stress_runner | Isolate failpoint state, allow crash simulation |

## 4. Seed Mechanism

### 4.1 Seed Allocation
```
config.init_seed = 12345 (or timestamp)
      │
      ├──► workload_seed = init_seed (constant across iterations)
      │
      ├──► iter_param_seed = RNG(init_seed) per iteration
      │         └─ randomize_params(enable_blob, value_size, write_batch, key_distribution)
      │
      └──► Workload Threads (explicit init)
             stress-worker-0: workload_seed + 1000 + 0
             stress-worker-1: workload_seed + 1000 + 1
             stress-worker-N: workload_seed + 1000 + N
```

### 4.2 Failpoint Thread Init (Whitebox)
Workload threads call `engine_error_injection::init_thread(thread_seed, rate)` with
`thread_seed = workload_seed + 1000 + thread_id`. Background engine threads use
their own RNG (engine_traits::error_injection); workload threads get explicit seeds.

### 4.3 Determinism
| Component | Seed Source | Determinism |
|-----------|-------------|-------------|
| Workload ops | workload_seed + 1000 + thread_id | Per-thread reproducible |
| Iter params | iter_param_seed (from init_seed RNG) | Per-iteration diversity |
| Failpoint (workload) | Same as workload | Per-thread reproducible |

Provide `init_seed` to reproduce: `cargo test ... -- --init_seed=12345`

## 5. Operation Types
| Type | Operations | Updates RefStore | Requires Pending |
|------|------------|------------------|------------------|
| Write | Put, Delete, Ingest | Yes | Yes |
| Read | Get, BatchGet, Scan | No (verify only) | No |
| Admin | Flush, Compaction, Split, Merge, BatchSplit | No | No |

## 6. Running Tests

**IMPORTANT**: Stress test only supports `cargo test`, NOT `cargo nextest`.

### 6.1 Stress Test Entry Point
```bash
# Basic run (all parameters after --)
cargo test -p tests test_stress -- --nocapture --duration=60 --threads=4

# Whitebox mode (failpoint injection)
FAIL_POINT=1 cargo test -p tests test_stress --features failpoints -- \
  --nocapture --duration=120 --threads=4 --fault_mode=whitebox --failpoint_rate=0.01

# Blackbox mode (SIGKILL injection)
cargo test -p tests test_stress -- --nocapture \
  --duration=300 --threads=8 --fault_mode=blackbox \
  --min_blackbox_interval=5 --max_blackbox_interval=30

# No-fault mode (no crash, no failpoint)
cargo test -p tests test_stress -- --nocapture --duration=30 --threads=4 --fault_mode=none

# Reproduce with seed
cargo test -p tests test_stress -- --nocapture --init_seed=12345
```

### 6.2 Coverage Tests
```bash
# Blackbox: verify SIGKILL triggers
cargo test -p tests test_blackbox_sigkill_triggers -- --ignored --nocapture

# Whitebox: verify specific failpoints trigger
FAIL_POINT=1 cargo test -p tests --features failpoints 'whitebox_test::test_fp_' \
  -- --ignored --nocapture

# Single failpoint
FAIL_POINT=1 cargo test -p tests test_fp_kvengine_sst_write_io_error --features failpoints \
  -- --ignored --nocapture

# Seed reproducibility, validation, workload triggers, unit tests
cargo test -p tests 'stress::tests::' -- --nocapture
```

### 6.3 Test Report
After completion, `test_report.txt` is written to data_dir:
```yaml
stress_test_report
summary:
  - duration_s: 60
  - threads: 4
  - fault_mode: blackbox
  - crash_count: 3
regions:
  - final: 5
  - max: 5
  - multi_region_covered: true
disk_usage_bytes:
  - final: 12345678
  - max: 12345678
gc_metrics: ...
worker_report: (embedded from worker_report.txt)
  failpoint_hits: (total=42)
    - kvengine_sst_write_io_error: 15
    - kvengine_sst_sync_io_error: 27
```

Worker report (worker_report.txt) includes ops_breakdown, throughput, latency, write_path_ms, and failpoint_hits.
