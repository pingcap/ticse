## 1. TL;DR

> **What**: **Engine-level** stress test framework for **kvengine and rfengine** (together as a persistent single-node storage engine) with richer workload, long-running mode, fault injection and validation.
>
> **Why**: Catch engine-level correctness bugs before production.
>
> **How**: Long-running workload + white-box failpoints (IO errors) + black-box crashes + 3-kind validation (Test Oracle/state/logs).
>
> **MVP (Minimum Viable Product)** version: Two pipelines (white-box faults + black-box crashes), detect 8+ historical critical bug classes.

## 2. Background

### 2.1 Current State

[`test_random_all`](https://github.com/tidbcloud/cloud-storage-engine/blob/dedicated/tests/random/test_all.rs) is the service-level(cluster-level) stress test for cloud-storage-engine:

**What it does**:

* Multi-node test cluster

* Mixed operations from many threads: read, write, load data, backup/restore, keyspace/table creation

* Background tasks: GC, compaction, region schedule tasks (merge, leaer transfer)

* Random node restart (only stop node, not kill process)

* Validation: Test oracle verification (compare DB with in-memory expected state) and basic region statistics checks (region stats consistency, bucket size correctness)

**What it lacks**:

* **Workload coverage**: Missing critical engine-level operations (ingest) triggers bugs ([#3222](https://github.com/tidbcloud/cloud-storage-engine/issues/3222)). Missing configuration randomization (blob\_table on/off) triggers bugs ([#2413](https://github.com/tidbcloud/cloud-storage-engine/issues/2413), [#2446](https://github.com/tidbcloud/cloud-storage-engine/issues/2446)). Missing configurable operation ratios limits test coverage to common scenarios only. These gaps allow bugs in edge-case workloads to escape to production, causing data inconsistency and service disruption.

* **Long-running mode**: Does not support long-running tests because test data grows unbounded and fills up disk. Fails to test bugs that only occur during long-running execution ([#3401](https://github.com/tidbcloud/cloud-storage-engine/issues/3401), [#3441](https://github.com/tidbcloud/cloud-storage-engine/issues/3441)), leading to system crashes.

* **Fault coverage**: Missing systematic IO error injection, random hard kill (SIGKILL), and probabilistic fault injection. Current tests only use graceful node restart, which cannot reproduce real-world failures (power loss, OOM kill, disk failures.

* **Validation**: Only Test Oracle verification and basic region statistics. Missing state consistency checking (LSM-tree file overlap, sequence consistency, metadata consistency) and log validation (ERROR/WARN scanning). Without comprehensive validation, subtle bugs like ingest-compaction race ([#3222](https://github.com/tidbcloud/cloud-storage-engine/issues/3222)) goes undetected, leading to silent data corruption, and ingest-GC race ([#3281](https://github.com/tidbcloud/cloud-storage-engine/issues/3281)) goes undetected, causing disk to be exausted.

### 2.2 Engine-Level vs Service-Level Testing

Service-level **test\_random\_all** targets service-level (multi-node cluster, transaction layer, Raft coordination, storage engine), while **this framework** targets engine-level (single-node storage engine (rfengine + kvengine), persistence, data correctness).

## 3. Design Goals

1. **Richer Workload**: Cover all operations in historical bugs. Support configuration randomization and configuable operation ratio.

2. **Stronger Fault Type**: White-box IO errors via failpoints and black-box process kill/crash.

3) **Long-running Mode**: Support short-running and long-running modes.

4) **Good Validation**: 3-kind validation after each crash: Test Oracle verification, state consistency checking, and log validation.

## 4. Non-Design Goals

1. Runtime validation during test execution (MVP only uses post-recovery validation)

2. Multi-node distributed fault scenarios

3. Performance benchmarking or latency metrics

4. CI/CD integration in MVP (will describe in another doc)

5. Vector index and columnar table (column table) features are not supported in this stress test
   for now; keep them disabled.

## 5. Design Overview

**Architecture**:

```plain&#x20;text
┌─────────────────────────────────────────────────────────────────┐
│                    Control Process (test runner)                 │
│                                                                  │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐       │
│  │ Main Loop    │    │ CrashScheduler│   │ Validator    │       │
│  │              │    │              │    │              │       │
│  │ - fork worker│    │ - random     │    │ - reopen data│       │
│  │ - SIGKILL    │    │   interval   │    │ - verify     │       │
│  │ - restart    │    │              │    │   consistency│       │
│  └──────────────┘    └──────────────┘    └──────────────┘       │
│                              │                                   │
│                              │ kill(pid, SIGKILL)                │
│                              ▼                                   │
└─────────────────────────────────────────────────────────────────┘
                               │
                               │ fork/exec
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Worker Process (subprocess)                   │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │                    WorkloadRunner                         │   │
│  │                                                           │   │
│  │   for each operation:                                     │   │
│  │     1. pending_file.set(key) + fsync                      │   │
│  │     2. cluster.put(key, value) ← TiKV sync (prewrite+commit)│
│  │     3. test_oracle.put(key, value) ← RocksDB no sync     │   │
│  │   Every 100 ops: sync test_oracle + clear pending files  │   │
│  │                                                           │   │
│  └──────────────────────────────────────────────────────────┘   │
│                    │                   │                  │        │
│                    ▼                   ▼                  ▼        │
│  ┌──────────────────────┐  ┌──────────────────────┐  ┌──────────────┐
│  │   StressCluster      │  │    Test Oracle       │  │  Pending     │
│  │   (TiKV + mock PD)   │  │  (RocksDB, periodic  │  │  Files       │
│  │                      │  │   sync)              │  │  (per-thread)│
│  └──────────────────────┘  └──────────────────────┘  └──────────────┘
│           │                          │                      │
│           ▼                          ▼                      ▼
│    [Disk: TiKV data]          [Disk: Test Oracle]    [Disk: pending/]
└─────────────────────────────────────────────────────────────────┘
```

The stress test uses a **dual-process architecture**: the control process manages the test lifecycle (spawning worker, injecting crashes, running validation), while the worker subprocess runs the actual TiKV cluster and executes workload operations. The worker process contains three key components: StressCluster (TiKV + mock PD), Test Oracle (RocksDB for validation), and Pending Files (per-thread markers for crash timing). The WorkloadRunner executes writes to both StressCluster and Test Oracle with a specific synchronization protocol (described in detail below). After the control process sends SIGKILL to the worker, it restarts the cluster in recovery mode where mock PD reconstructs metadata from TiKV's local storage via heartbeat, then runs validation by comparing Test Oracle against the recovered cluster state.

**Implementation Overview:**

1. **Test Initialization**: Parse command-line arguments (duration, fault mode, workload config, etc.) and initialize test environment. Create `StressCluster` instance (single-node TiKV cluster) and Test Oracle (RocksDB instance).

2. **Workload Execution**: Worker threads continuously execute operations:

   * Call transaction APIs via `ClusterClient` (kv\_mutate\` for writes which internally does \`kv\_prewrite\` + \`kv\_commit\`, \`kv\_get\` for reads, \`kv\_scan\` for range scan, \`destroy\_range\`) to access TiKV cluster (goes through transaction layer → rfstore → rfengine/kvengine)

   * For each write operation: (1) mark pending + sync, (2) write to TiKV + sync, (3) write to Test Oracle without sync, (4) periodic (every 100 ops) + sync rocksdb + clear pending files. (See section 6.4 for more details.)

   * Background threads trigger storage operations (flush/compaction) and metadata operations (split/merge) at intervals

3) **Fault Injection**:

   * **White-box**: Configure failpoints via `fail::cfg()` before test start. Failpoints inject IOError probabilistically during I/O operations (SST write, WAL sync, file delete, etc.). Engine may handle error gracefully or crash.

   * **Black-box**: Background thread sends SIGKILL to TiKV process at random intervals (3-17s). Process terminates immediately without graceful shutdown.

4) **Crash Recovery & Validation**: After crash (failpoint-triggered panic or SIGKILL):

   * Reopen `StressCluster`&#x20;

   * Reopen Test Oracle (RocksDB)

   * Run 3-phase validation: Test Oracle verification (compare keys), state consistency checks (LSM structure, metadata), log validation (ERROR/WARN scanning)

   * If validation passes: continue running. If fails: terminate and report error.

5. **Long-running Execution**: Test runs continuously (may also clear and rebuild cluster every few hours). Allocate a dedicated machine to run tests continuously, or start a machine daily to run tests for 24 hours.

## 6. Design Detail

### 6.1 Workload Model

**Operations**

Cover all operations from historical bugs:

* Basic: put (support both insert and update), delete, get, batch-get, scan

* Storage: flush, compaction, ingest

* Metadata: split, batch-split, merge

**Operation ratios**

Configurable ratios for basic operations (sum to 100%). Default is put-dominant.

**Concurrency**

Configurable worker threads (default: 4).

**Key/Value characteristics**

* Key Distribution: uniform (for MVP)

* Key length: fixed (for MVP)

* Value size: configurable (default 1KB, supports 4KB-16KB)

**Storage/metadata triggers**

Storage and metadata operations are triggered probabilistically using **`one_in` parameters** (RocksDB db_stress style). For example, `flush_one_in=1000` means approximately 1 in every 1000 operations triggers a manual flush.

Before executing each normal operation (Put/Get/Delete), the workload generator checks each `one_in` parameter to decide whether to trigger a storage/metadata operation. Each operation randomly selects target shard/region.

Operations: manual flush, manual compaction, ingest, split, merge. Auto flush/compaction remain engine-driven.
File GC is triggered by a background thread that advances safepoints and periodically runs dfs-gc.

**Configuration randomization**

Random selection at cluster start (MVP):

* blob\_table on/off

### 6.2 Running Mode

**Short-running mode** (CI-friendly):

* Duration: 90s per iteration

* Fresh temp dir per iteration, data cleared between runs

* Key range size: 100K keys per shard

**Long-running mode** (7x24h continuous):

* Duration: runs continuously, may clean data after 1 hour in early stage, exits after 24 hours

* Single data directory, accumulates data across crashes (NOT cleared between crashes)

* Key range size: 100M keys per shard. Calculation: 100M keys × 1KB value × 5x write amplification ≈ 500GB disk limit

* Key range reuse: After restart, keys are reused within the same range to prevent disk exhaustion while maintaining data accumulation

* **GC requirements**: Long-running mode requires GC (safepoint update) and DFS GC to prevent disk storage from filling up. The test framework must:

  * Periodically update safepoint to allow MVCC GC to reclaim old versions

  * Ensure DFS GC runs to clean up obsolete SST files on remote storage

  * Without proper GC, disk will eventually fill up even with key range reuse

* Stops when: 24-hour duration reached or validation fails

### 6.3 Fault Model

#### 6.3.1 White-box: Failpoint-based IO Errors

**Constraint**: Currently only support IOError.

**Mechanism**

Failpoints are injected before IO operations in code (e.g., before SST write, WAL write, file delete). The test framework uses a seeded RNG to probabilistically enable failpoints before each operation executes. Default: global error rate 0.1% (1 in 1000 ops).

**Failpoint locations**

Currently implemented: 20 failpoints (all return IOError), categorized by component:

* kvengine local IO: 7 failpoints (SST write/sync/read/rename/delete, local read, sync dir)

* kvengine S3 IO: 7 failpoints (list/get/get_tagging/copy/size/list_folders, plus existing WAL chunks)

* rfengine: 6 failpoints (WAL write/sync, state files, manifest, recovery read)

See Appendix B for naming convention and complete list.

**Probabilistic injection**

Probability control is implemented at **engine layer** using **per-thread seeded RNG** for reproducibility. Each thread maintains its own `ErrorContext` with independent random state. At each `fail_point!` call site, the thread checks its local context to decide whether to inject:

```rust
// Engine layer: per-thread probabilistic injection (similar to RocksDB)

// Thread-local error context (initialized once per thread)
thread_local! {
    static ERROR_CONTEXT: RefCell<ErrorContext> = RefCell::new(
        ErrorContext::new(seed, error_rate)
    );
}

// At each fail_point! call site in kvengine/rfengine
fail_point!("kvengine_sst_write_io_error", |_| {
    ERROR_CONTEXT.with(|ctx| {
        let mut ctx = ctx.borrow_mut();
        // Check probability using thread-local RNG
        if ctx.should_inject() {  // Uses ctx.rng.gen::<f64>() < error_rate
            Err(IOError::new("injected error"))
        } else {
            Ok(())  // Continue normally
        }
    })
});

// ErrorContext per thread
struct ErrorContext {
    rng: StdRng,           // Seeded RNG (deterministic)
    error_rate: f64,       // Injection probability (e.g., 0.001)
    count: u64,            // Number of times injected (for debugging)
}

impl ErrorContext {
    fn new(seed: u64, error_rate: f64) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            error_rate,
            count: 0,
        }
    }

    fn should_inject(&mut self) -> bool {
        if self.rng.gen::<f64>() < self.error_rate {
            self.count += 1;
            true
        } else {
            false
        }
    }
}
```

**Key characteristics**:

* **Per-thread reproducibility**: Each thread uses same seed → same RNG sequence → deterministic within thread
* **Covers all threads**: Test threads, gRPC threads, Flush/Compaction/IoWorker threads all have own context
* **No global state**: No `fail::cfg()` / `fail::remove()` race conditions
* **Configurable**: `error_rate` parameter controls injection frequency (default: 0.001)

**Coverage scope**:

* ✅ **Covers all operations**: Test workload (Put/Delete/Get) AND background operations (auto-flush, auto-compaction, GC)
* ✅ **Thread-independent**: Each thread's injection decisions are deterministic given same seed
* ⚠️ **Cross-thread non-deterministic**: Thread scheduling by OS still affects which thread hits failpoint first

**Comparison with old approach**:

| Aspect | Old (test-layer control) | New (per-thread RNG) |
|--------|-------------------------|---------------------|
| Coverage | Only test-triggered operations | All operations including background |
| Mechanism | `fail::cfg()` before operation | `fail_point!` checks thread-local RNG |
| Reproducibility | Single-thread workload only | Per-thread deterministic |
| Race conditions | Test thread enable/disable races with server threads | No races (thread-local) |

**Inspired by**: RocksDB's `FaultInjectionTestFS` with thread-local `ErrorContext` (see `utilities/fault_injection_fs.h:642-666`)

**Error handling expectation**

* Failpoint returns IOError to kvengine/rfengine

* Engine decides behavior: may handle gracefully, may crash (e.g., WAL write failure often causes panic)

* If engine returns error to test code: log error, continue other operations

* If engine crashes: proceed to crash handler (restart and validate)

#### 6.3.2 Black-box: Process Kill/Crash

**Mechanism**: Process termination via SIGKILL (force stop, not graceful shutdown).

**Trigger timing**: Random interval (3-17 seconds).

**Difference from white-box**:

* No control over crash point (random timing)

* Tests full recovery path (reopen kvengine, replay WAL)

* Simulates real power loss / OOM kill

### 6.4 Validation Model

#### Kind 1: Test Oracle Verification

> **TL;DR**:
>
> * Use RocksDB as Test Oracle to verify kvengine correctness
>
> * Write protocol: (1) mark key as pending into pending file + fsync, (2) write to kvengine + sync, (3) write to Test Oracle (RocksDB) without sync, (4) periodic (every N ops): sync Test Oracle + clear pending files
>
> * Pending files (one per thread) track in-flight operations to avoid false positives when crash occurs between kvengine and Test Oracle writes.
>
> * After crash recovery, verify that every key in RocksDB also exists in kvengine with the same value, except keys marked as pending
>
>

**Purpose**: Verify data correctness by comparing kvengine state against Test Oracle. This detects data loss, corruption, or incorrect recovery behavior in kvengine.

**Validation Scope**: Unidirectional validation - `test oracle ⊆ kvengine`. For every key that exists in Test Oracle (RocksDB) after recovery, kvengine must have the same key with identical value. This scope does NOT check for extra keys in kvengine that are missing in test oracle(e.g., half writes that were written to kvengine but not yet written to Test Oracle before crash).

> **Why only check latest version**: kvengine is a key-value store where each key has a single latest value (overwrites replace previous values). We only need to verify that both systems have the same latest value for each key, not the full write history. This simplifies validation and matches the expected behavior of a key-value store.
>
> **Why RocksDB as Test Oracle**: RocksDB provides crash-safe persistence via WAL, enabling Test Oracle (RocksDB) data to survive crashes and support long-running mode (24+ hours). Reuses existing rust-rocksdb dependency with minimal implementation cost. Alternatives (in-memory HashMap or custom WAL) either lose data on crash or require many development works.

**Write Protocol**

Pending files solve the crash timing problem: if a crash occurs after kvengine write but before Test Oracle write (e.g., delete removes key from kvengine, but Test Oracle still has the old value), validation would incorrectly report a bug. By marking keys as pending before writing to kvengine, validation can skip these in-flight operations and avoid false positives. Each thread has a dedicated pending file (`pending/thread_0`, `pending/thread_1`, ...) storing keys currently being processed.

**Pending file implementation**: Each thread maintains a file descriptor opened with `O_APPEND` mode. File format is plain text with one key per line. SET operation appends the key followed by newline and calls fsync. CLEAR operation is batched - every 100 operations, truncate the file to 0 bytes and fsync.

**Write steps**:

1. Mark key as pending: write key to thread's pending file + fsync

2. Write key-value to kvengine + sync (two raft log syncs: prewrite + commit)

3) Write key-value to Test Oracle (RocksDB) without sync (buffered write to WAL)

4) Periodic sync (every N operations, default N=100):

   * Sync RocksDB WAL (fsync)

   * Clear the calling thread's pending file (not all threads' pending files - see "Multi-threaded pending file clearing" below)

**Why this design**: Step 3 writes to RocksDB without sync, which doesn't block the critical path. RocksDB internally buffers writes in its WAL. Every N operations (e.g., 100), we sync the WAL and clear pending files. The pending file acts as a marker for operations that may be incomplete:

* Before step 2: Neither kvengine nor Test Oracle has the write → no inconsistency

* Between steps 2-3: kvengine has the write, Test Oracle WAL has it (not synced), pending file exists → validation skips this key

* After periodic sync: Both systems have synced data, pending files cleared → validation checks these keys

**Crash Recovery**:

1. Reopen both Test Oracle (RocksDB) and kvengine - both systems use their WALs to recover automatically

2. Load pending keys: scan `pending/` directory, read all non-empty pending files to collect keys that were in-flight during crash

3) Validation: For each key in Test Oracle (RocksDB):

   * If key is in pending set: skip validation (crash may have occurred mid-write, inconsistency is expected)

   * Otherwise: verify kvengine has the same key-value pair

4) On failure: Terminate test with detailed mismatch log

**Concurrency control**:

Key-sharded locks (`key >> log2_keys_per_lock`) serialize operations on same key to prevent interleaved writes causing false validation errors. Without locking, concurrent writes may interleave: Thread A writes kvengine (K=value1) + sync, Thread B writes kvengine (K=value2) + sync (overwrites), Thread A writes Test Oracle (RocksDB) (K=value1) + sync, crash before Thread B writes Test Oracle (RocksDB). After recovery: kvengine has value2, Test Oracle (RocksDB) has value1, causing false validation error.

**Multi-threaded pending file clearing**:

When a thread calls `sync_refstore()`, it synchronizes the entire RefStore (all threads' writes), but only clears its own pending file, not other threads' pending files. This design avoids false positives in Delete/tombstone scenarios:

* **Problem with clearing all pending files**: If Thread 0 clears Thread 1's pending file, and Thread 1's delete operation creates a tombstone in kvengine but hasn't deleted from RefStore yet, validation would see RefStore has the key but kvengine returns None (tombstone) → false positive.

* **Current design (per-thread clearing)**: Each thread only clears its own pending file after completing its RefStore sync. This preserves pending file semantics (indicating in-flight operations that may be in inconsistent state) and ensures that threads with in-flight operations are properly skipped during validation.

* **Trade-off**: Slightly larger blind spot for keys that were synced by one thread's sync but belong to other threads. This is acceptable because we prioritize avoiding false positives over minimizing blind spot.

**Drawbacks:**

* Only checks for missing keys and can't catch extra keys in kvengine. This includes limited ability to verify delete operation correctness - if RocksDB compacts away a tombstone, that key is removed from the validation set and we can no longer detect if kvengine incorrectly retained it.

* It only looks at the latest value of a key, so bugs in old versions may not be seen.

* Sync overhead: The implementation requires fsync for both pending file and kvengine on every write (2 fsync), plus periodic RocksDB sync every N operations. Total I/O complexity is O(3N + N/B) where B is batch size (default 100).

* Keys marked as pending are skipped during validation, creating a blind spot. However, this is necessary to avoid false positives from legitimate crash timing, and the blind spot is typically small (only operations in-flight during crash, or recently completed operations if using async optimization).

**Alternatives Considered**:

Only validate data that both systems have flushed to disk. This avoids per-write sync overhead. Only validate data that both systems have persisted to disk (not every write). However, we cannot simply use sequence numbers to align the two sides because kvengine uses its per-shard sequence numbers (raft log index) while Test Oracle uses its internal global sequence numbers. Would require designing a dedicated coordination mechanism. Or maybe we can use a 2PC protocol?

#### Kind 2: State Consistency Checking

**Purpose**: Verify internal invariants of kvengine/rfengine are maintained (LSM structure, metadata consistency, WAL integrity).

**Checks**:

**LSM structure** (MVP version):

* Sample check: no overlapping SSTs in non-L0 level.

**Metadata consistency**:

* All SSTs referenced in ShardData exist in storage

* rfengine and kvengine metadata consistency: Check that rfengine::PeerData states match kvengine::Shard metadata (sequence, ID, version, range, file lists)

**On failure**: Terminate test with state dump

#### Kind 3: Log Validation

**Purpose**: Detect unexpected errors and warnings in logs that indicate system issues.

**Method**: Parse logs for ERROR/WARN, filter with allowlist loaded from an external TOML file (substring match) to avoid false negative. See Appendix C for format example.

**Validation flow**:

1. Collect all ERROR/WARN lines from logs

2. Filter out allowlisted patterns (exact substring match)

3) If remaining errors exist: dump errors + terminate

4) If all errors allowlisted: pass

**On failure**: Terminate test; full log file preserved

## 7. Future Enhancements

**Workload enhancements**

* Configurable operations QPS per thread

* Key distribution: Zipf distribution (beyond uniform random)

**Configuration randomization enhancements**

* Keyspace on/off randomization

* Compression on/off randomization

* Region size randomization (1x/2x/4x)

* ...

**Runtime state consistency checking**

* Periodic validation during test run (not just post-recovery)

**Scene-based simulation**

* Config-driven scenarios (concurrency/data/sequence/timing/chaos) for rapid customer scenario reproduction

**Performance metrics**

* Collect and track performance metrics (throughput, latency, resource usage)

* Resource trend monitoring: Track disk usage, memory, file counts over time

## 8. Seed-Based Reproducibility (MVP Implementation)

### 8.1 Motivation

**Problem**: When a stress test discovers a bug after running for hours, we need a way to reproduce it reliably.

The test involves many "random" decisions: which key to write, what value to use, when to trigger compaction, when to inject faults. Without control, each run produces different behavior, making debugging extremely difficult.

**Solution**: Use a single **seed** (uint64) to control all randomness in the test framework. Same seed → same operation sequence → same bug reproduction (best-effort, see limitations in 8.5).

This is implemented in the **first version (MVP)** of the stress test framework.

### 8.2 Implementation

**Configuration file management**:

The test framework saves **complete configuration** (seed + all parameters + log allowlist path) to a unified TOML file for reproducibility.

**File structure**:
```
{data_dir}/
├── stress-test.toml                    # Current run config (auto-generated)
├── stress-test-<timestamp>.toml        # Archived config per run (optional)
└── db/                                 # TiKV data directory
```

**Auto-generation on test start**:

1. If user does not specify `config=` parameter, system uses default config

2. If user does not specify `seed=`, system generates one from current timestamp (microseconds)

3. Complete configuration is saved to `{data_dir}/stress-test.toml`:

   ```toml
   # Stress Test Configuration
   # Auto-generated: 2026-01-17 12:34:56

   [test]
   seed = 1704067200123456  # Generated from timestamp
   duration = 90
  gc_interval_secs = 600
  dfs_gc_interval_secs = 300
   threads = 4
   key_range = 100000
   value_size = 1024
  enable_blob = false

   [fault]
   mode = "combined"
   min_crash_interval = 5
   max_crash_interval = 15
   failpoint_rate = 0.001

   [operations]
   batch_size = 50
   ingest_one_in = 1000
   flush_one_in = 1000
   compaction_one_in = 1000
   split_one_in = 500
   merge_one_in = 1000
   scan_one_in = 500

   [paths]
   data_dir = "/tmp/stress_test_data"
   refstore_path = "/tmp/stress_test_refstore"
   pending_dir = "/tmp/stress_test_pending"

  # Log validation allowlist file (substring match)
  log_allowlist = "/path/to/log_allowlist.toml"
   ```

4. Seed is also printed at test start for quick reference

5. All random decisions use seeded RNG (`StdRng::seed_from_u64(seed)`)

6. Config file is preserved across crashes for replay

**Replay workflow**:

1. When bug is discovered, locate saved config: `{data_dir}/stress-test.toml`

2. Run test with saved config:
   ```bash
   # Option 1: Load full config (recommended)
   cargo nextest run test_stress -- config=/tmp/stress_test_data/stress-test.toml

   # Option 2: Override specific parameters
   cargo nextest run test_stress -- config=/path/to/config.toml duration=180

   # Option 3: Just specify seed (use default config otherwise)
   cargo nextest run test_stress -- seed=1704067200123456
   ```

3. Same seed + same config produces same operation sequence, increasing bug reproduction probability

**Config loading priority**:

1. Start with default values
2. If `config=<path>` specified, load from TOML file
3. Apply command-line parameter overrides
4. If seed still unset, generate from timestamp
5. Save final config to `{data_dir}/stress-test.toml`

### 8.3 What Seed Controls

The test framework uses a seeded random number generator (`StdRng` from `rand` crate). The seed determines the RNG's output sequence, controlling all test-layer random decisions.

**Controlled by seed (deterministic within test framework)**:

| Decision                         | How It's Made                                                                                                                                                            | Example                                                                                                   |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------- |
| Which key to read/write          | Key range is `[0, max_key)`. Use `random % max_key` to pick one.                                                                                                         | max\_key=1000000 means keys are 0\~999999. random=4825371 → key=4825371%1000000=825371                    |
| What value to write              | Use 1 random number to decide both length and content. Length = `(rand%3+1) * base_size`. Content: first 4 bytes store rand, remaining bytes = `rand XOR byte_position`. | base\_size=100, rand=0x12345678 → rand%3=0 → length=100. byte\[0-3]=0x12345678, byte\[4]=0x78^4=0x7C, ... |
| Which operation (put/get/delete) | Compare random with configured ratios.                                                                                                                                   | read=35%, write=50%, delete=15%. random%100=73 falls in \[35,85) → Put. If 20 → Get. If 90 → Delete.      |
| When to trigger flush/compaction | Each iteration: `if random % N == 0 then trigger`.                                                                                                                       | flush\_one\_in=1000 means \~1 in 1000 iterations trigger flush. random%1000=0 → flush!                    |
| When to inject I/O error         | Each thread has thread-local RNG. At each `fail_point!` call site, check `rng.gen::<f64>() < error_rate`.                                                                 | error\_rate=0.001 means \~0.1% of I/Os fail. Each thread's RNG produces deterministic sequence.           |

**Partially controlled by seed**:
- ✅ Each thread's failpoint injection sequence is deterministic (controlled by seed)
- ⚠️ Thread interleaving is non-deterministic (OS scheduling)
- ⚠️ Auto-operations timing varies (flush/compaction triggered by engine state)

### 8.4 Multi-Thread Behavior

**Per-thread seed initialization**:

All threads (test threads + engine background threads) initialize their own `ErrorContext` with the same seed:

```rust
// All threads use the same seed
thread_local! {
    static ERROR_CONTEXT: RefCell<ErrorContext> = RefCell::new(
        ErrorContext::new(GLOBAL_SEED, error_rate)
    );
}

// Workload generator threads use seed + thread_id offset
// Thread 0: StdRng::seed_from_u64(seed)
// Thread 1: StdRng::seed_from_u64(seed.wrapping_add(1))
// Thread 2: StdRng::seed_from_u64(seed.wrapping_add(2))
```

**Deterministic within each thread** (same seed → same RNG sequence):
- Test threads: Operation sequence (keys, operations), manual flush/compaction triggers
- Flush thread: Failpoint injection at SST write/sync call sites
- Compaction thread: Failpoint injection at file rename/merge call sites
- IoWorker thread: Failpoint injection at WAL write/sync call sites
- gRPC threads: Failpoint injection at data read/write call sites

**Non-deterministic across threads**:
- **Thread scheduling**: OS controls when each thread runs (affects interleaving)
- **Auto-trigger timing**: Flush triggered by memtable size, compaction by LSM structure (engine-controlled)
- **Shared resource contention**: Multiple threads accessing same files/locks

**Key improvement over test-layer approach**:
- ✅ **Now covers background operations**: Flush/Compaction threads can hit failpoints deterministically
- ✅ **No race conditions**: Each thread checks its own thread-local context (no global enable/disable)
- ⚠️ **Still best-effort**: Thread interleaving remains non-deterministic

### 8.5 Limitations (Best-Effort Reproducibility)

Full determinism is **not achievable** due to:

1. **Thread scheduling** (fundamental OS limitation):
   - Same seed → each thread's RNG sequence is identical across runs
   - But OS decides execution order → different threads hit failpoints in different order
   - Example:
     ```
     Run 1: [Test thread] enable flush → [Flush thread] hit failpoint @ SST write
     Run 2: [Flush thread] already running, hit failpoint @ SST write → [Test thread] enable flush
     ```

2. **Background operation triggers** (engine-controlled, partially deterministic):
   - Flush: Triggered by memtable size (deterministic given same write sequence)
   - Compaction: Triggered by L0 file count, size ratios (mostly deterministic)
   - GC: Triggered by time threshold (non-deterministic)
   - **Implication**: Auto-flush/auto-compaction timing varies slightly even with same workload

3. **I/O timing** (hardware-dependent):
   - Disk I/O duration varies (SSD wear, cache hits/misses)
   - Network latency varies (if using remote DFS)
   - **Implication**: Time-based triggers (e.g., GC intervals) may fire at different points

4. **Clock-based events**:
   - Crash intervals use real time (not deterministic)
   - Timeout-based operations (e.g., region heartbeat)

**Goal**: Seed-based control provides **best-effort reproducibility**. Same seed produces:
- ✅ Same RNG sequence within each thread (deterministic)
- ✅ Same operation sequence per test thread (deterministic)
- ✅ Same failpoint injection probability per thread (deterministic)
- ⚠️ Different thread interleaving patterns (non-deterministic)
- ⚠️ Different auto-trigger timing (mostly deterministic, but affected by timing)

**Reproducibility assessment**:
- **High probability** for bugs caused by specific operation sequences (key patterns, value patterns)
- **High probability** for bugs caused by specific failpoint locations (IO error at SST write)
- **Medium probability** for bugs caused by specific thread interleaving (race conditions)
- **Low probability** for bugs caused by precise timing (timeout-related issues)

This significantly increases bug reproduction probability (estimated 70-90%), though not guaranteed 100%.

## 9. Alternatives: proptest ([proptest-rs](https://github.com/proptest-rs/proptest), [paper](https://assets.amazon.science/77/5e/4a7c238f4ce890efdc325df83263/using-lightweight-formal-methods-to-validate-a-key-value-storage-node-in-amazon-s3-2.pdf), [doc](https://proptest-rs.github.io/proptest/proptest-derive/index.html))

### 9.1 Introduction to Proptest

[Proptest](https://github.com/proptest-rs/proptest) is a property-based testing framework for Rust, inspired by Python's Hypothesis. It provides two core features:

1. **Seed-based deterministic input generation**: Proptest uses strategies to generate random test inputs. All randomness is controlled by a seed, so tests are reproducible.

2. **Shrinking (test case minimization)**: When a test fails, proptest automatically simplifies the failing input to find the minimal case that still triggers the bug. This works by replaying the test with progressively simpler inputs (removing elements, reducing values) using binary search.

Amazon S3's ShardStore (SOSP 2021) demonstrated that proptest can be used for **system-level crash testing** by combining it with an InMemoryDisk abstraction. The InMemoryDisk works as follows: (1) all writes go to a "pending" buffer, (2) `sync()` moves data from pending to "committed" storage and marks the corresponding `Dependency` as persistent, (3) `simulate_crash()` discards all pending data while keeping committed data, (4) after recovery, the test oracle only verifies keys whose `Dependency.is_persistent() == true`. ShardStore's architecture enables this because all I/O goes through a single `append()` API that returns a `Dependency` object, making it easy to intercept and track persistence state.

### 9.2 Evaluation for kvengine Stress Testing

We evaluated proptest as an alternative implementation approach for this stress test framework. The conclusion is that **proptest is not suitable** for the following reasons:

1. **Multi-threaded testing breaks shrinking**: kvengine stress testing requires multi-threaded workloads to catch race condition bugs. However, proptest's shrinking relies on deterministic replay - the same input must produce the same result. With multi-threading, OS thread scheduling is non-deterministic, so the same input may pass or fail depending on thread interleaving. This breaks proptest's shrinking capability, which is its core differentiating feature.

2. **InMemoryDisk implementation is complex**: To use proptest for crash testing, we would need to implement an InMemoryDisk layer that intercepts all file system operations (create, write, sync, rename, delete) and simulates crash semantics. ShardStore could do this easily because it has a unified I/O abstraction layer with a single `append()` API. CSE/kvengine uses direct `std::fs` calls scattered across 18+ files in kvengine and rfengine. In contrast, the SIGKILL + RocksDB approach in this design requires no such refactoring.

3) **Remaining proptest value is minimal**: If we accept that shrinking is broken (due to multi-threading) and adopt the disk-based approach (RocksDB as test oracle + failpoint IO errors + SIGKILL crashes), proptest only provides seed-based input generation. This can be easily implemented using the `rand` crate, which is already part of this design (Section 8). The disk-based approach is simpler to implement and supports diverse fault injection (IO errors, crashes, etc.), while proptest's added complexity is not justified for the minimal remaining value.

**Recommendation**: Use the current design described in this document. It natively supports multi-threaded workloads, SIGKILL-based crash testing, and requires no I/O abstraction layer refactoring.

## 10. Appendix

### A. Historical Bug Coverage Matrix

| Bug                                                                                                                                                                | Operations Needed                                       | Failpoints Needed                                                                 | Validation Layer                                          |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------- | --------------------------------------------------------------------------------- | --------------------------------------------------------- |
| [#3401](https://github.com/tidbcloud/cloud-storage-engine/issues/3401) WAL overflow                                                                                | Large writes (4GB+ WAL)                                 | `rfengine_wal_write_io_error` + kill                                              | Test Oracle + crash log                                   |
| [#3441](https://github.com/tidbcloud/cloud-storage-engine/issues/3441) Tombstone L0                                                                                | Delete-heavy + flush                                    | (no failpoint, workload triggers)                                                 | Test Oracle + LSM check                                   |
| [#3222](https://github.com/tidbcloud/cloud-storage-engine/issues/3222) ingest-compaction race                                                                      | Ingest + compaction (same level, overlapping key range) | `kvengine_compaction_input_select` delay (allows ingest during paused compaction) | Test Oracle mismatch + LSM check (overlapping SST ranges) |
| [#3281](https://github.com/tidbcloud/cloud-storage-engine/issues/3281) ingest-GC race                                                                              | Ingest + GC (concurrent)                                | (no failpoint required, concurrent ops trigger race)                              | ERROR log (file not found)                                |
| [#3731](https://github.com/tidbcloud/cloud-storage-engine/issues/3731) GC abort                                                                                    | Compaction + GC                                         | `kvengine_file_delete_error`                                                      | ERROR log (GC abort)                                      |
| [#3549](https://github.com/tidbcloud/cloud-storage-engine/pull/3549) Split overflow                                                                                | Large region (many keys/large values) + split           | kill during split apply (optional)                                                | Test Oracle + crash log (batch exceeds 256MB)             |
| [#3432](https://github.com/tidbcloud/cloud-storage-engine/issues/3432)/[#3465](https://github.com/tidbcloud/cloud-storage-engine/issues/3465) EXTRA CF split crash | Split with EXTRA CF writes                              | (no failpoint, split triggers)                                                    | crash log (assertion in reader)                           |
| [#3597](https://github.com/tidbcloud/cloud-storage-engine/issues/3597) batch\_get coprocessor mismatch                                                             | Split + batch\_get + coprocessor scan                   | (no failpoint, split triggers)                                                    | Test Oracle mismatch (batch\_get vs coprocessor)          |

### B. Failpoint Naming Convention

**Pattern**: `<component>_<operation>_<error_type>`

**Components**: kvengine, rfengine

**Operations**: sst\\\_write, sst\\\_read, wal\\\_write, wal\\\_sync, changeset\\\_persist, file\\\_rename, file\\\_delete

**Error types**: io\\\_error (MVP only)

**Complete failpoint list** (20 total, all return IOError):

**kvengine local IO - 7 failpoints**:

1. `kvengine_sst_write_io_error` - SST file write during flush/compaction

2. `kvengine_sst_sync_io_error` - SST fsync failure

3. `kvengine_file_rename_error` - File rename failure (atomic commit)

4. `kvengine_file_delete_error` - SST deletion during GC

5. `kvengine_sst_read_io_error` - SST file read during get/scan

6. `kvengine_local_read_error` - Local file read_exact_at failure

7. `kvengine_sync_dir_error` - Directory fsync failure

**kvengine S3 IO - 7 failpoints**:

8. `s3fs_put_wal_chunks_error` - S3 PUT for WAL chunks

9. `s3fs_list_objects_error` - S3 LIST operations (catalog discovery)

10. `s3fs_get_object_error` - S3 GET operations (data read)

11. `s3fs_get_tagging_error` - S3 GET_TAGGING (is_removed check)

12. `s3fs_copy_object_error` - S3 COPY operations (retagging/backup)

13. `s3fs_size_error` - S3 HEAD for content-length (size detection)

14. `s3fs_list_folders_error` - S3 LIST with delimiter (directory listing)

**rfengine (WAL layer) - 6 failpoints**:

15. `rfengine_wal_write_io_error` - WAL batch write

16. `rfengine_wal_sync_io_error` - WAL fsync

17. `rfengine_states_write_error` - .states file write

18. `rfengine_rlog_write_error` - .rlog file write

19. `rfengine_manifest_update_error` - Manifest update

20. `rfengine_wal_read_io_error` - WAL replay read during recovery (only triggers during restart, not during normal workloads; excluded from stress test failpoint groups)

**Test execution** (passed after `--` in cargo nextest):

Example:
```bash
# Run with default config
cargo nextest run -p tests test_stress -- duration=90 threads=4 fault_mode=combined

# Load from saved config
cargo nextest run -p tests test_stress -- config=/path/to/stress-test.toml

# Load config and override parameters
cargo nextest run -p tests test_stress -- config=/path/to/config.toml duration=180
```

Parameters:

* `config=<path>` - Load configuration from TOML file (optional)
  - If specified, loads all parameters from TOML
  - Command-line parameters override TOML values
  - Example: `config=/tmp/stress_test_data/stress-test.toml`

* `duration=90` - Test duration in seconds (default: 90 for short-running mode)

* `threads=4` - Number of worker threads (default: 4)

* `fault_mode=whitebox|blackbox|combined` - Fault injection mode (default: blackbox)
  - `whitebox`: Failpoint-based IO errors only
  - `blackbox`: SIGKILL crashes only
  - `combined`: Both whitebox and blackbox

* `key_range=100000` - Logical key range size per thread (default: 100K keys for short-running mode)

* `seed=<uint64>` - Seed for reproducible replay (default: auto-generate from timestamp)

**Fault injection**:

* `failpoint_rate=0.001` - Global failpoint error rate (default: 0.001, i.e., 1 in 1000 ops)

* `min_crash_interval=3` - Minimum seconds between SIGKILL crashes (default: 5s)

* `max_crash_interval=17` - Maximum seconds between SIGKILL crashes (default: 15s)

**Validation**:

* Log validation allowlist is loaded from an external TOML file (substring match)

**Storage/metadata operation triggers** (RocksDB db_stress style):

* `flush_one_in=1000` - Trigger manual flush approximately once every N operations (0 = disabled, default: 1000)

* `compaction_one_in=1000` - Trigger manual compaction approximately once every N operations (0 = disabled, default: 1000)

* `ingest_one_in=1000` - Trigger ingest operation approximately once every N operations (0 = disabled, default: 1000)

* `split_one_in=500` - Trigger split operation approximately once every N operations (0 = disabled, default: 500)

* `merge_one_in=1000` - Trigger merge operation approximately once every N operations (0 = disabled, default: 1000)

* `scan_one_in=500` - Trigger scan operation approximately once every N operations (0 = disabled, default: 500)

**Workload configuration**:

* `value_size=1024` - Value size in bytes (default: 1KB)

* `batch_size=50` - Number of KV pairs per batch write (default: 50)

* `scan_max_limit=100` - Maximum number of keys to scan in each scan operation (default: 100)

### C. Complete Configuration File Format (stress-test.toml)

This file is auto-generated on test start and saved to `{data_dir}/stress-test.toml`. It contains all test parameters including seed, operation frequencies, fault injection settings, and log validation allowlist.

```toml
# Stress Test Configuration
# Auto-generated: 2026-01-17 12:34:56
# Command: cargo nextest run test_stress -- duration=90 threads=4 fault_mode=combined
#
# Usage:
#   Replay: cargo nextest run test_stress -- config=/path/to/this/file
#   Override: cargo nextest run test_stress -- config=/path/to/this/file duration=180

[test]
seed = 1704067200123456  # Generated from timestamp: 2026-01-17T12:34:56.123456Z
duration = 90            # Test duration in seconds
gc_interval_secs = 600   # Safepoint GC interval (0 = disabled)
dfs_gc_interval_secs = 300 # DFS GC interval via cse-ctl (0 = disabled)
threads = 4              # Number of worker threads
key_range = 100000       # Key range per thread
value_size = 1024        # Value size in bytes
enable_blob = false      # Enable blob table for default keyspace

[fault]
mode = "combined"        # whitebox | blackbox | combined
min_crash_interval = 5   # Minimum seconds between SIGKILL crashes
max_crash_interval = 15  # Maximum seconds between SIGKILL crashes
failpoint_rate = 0.001   # Failpoint injection rate (0.1%)

[operations]
batch_size = 50                # KV pairs per batch transaction
ops_per_refstore_sync = 1000   # Operations between RefStore syncs

# Background operation frequencies (0 = disabled)
ingest_one_in = 1000           # ~1 ingest per 1000 ops
flush_one_in = 1000            # ~1 flush per 1000 ops
compaction_one_in = 1000       # ~1 compaction per 1000 ops
split_one_in = 500             # ~1 split per 500 ops
merge_one_in = 1000            # ~1 merge per 1000 ops
scan_one_in = 500              # ~1 scan per 500 ops
scan_max_limit = 100           # Max keys per scan

[paths]
data_dir = "/tmp/stress_test_data"
refstore_path = "/tmp/stress_test_refstore"
pending_dir = "/tmp/stress_test_pending"

# Log validation allowlist file (substring match)
log_allowlist = "/path/to/log_allowlist.toml"
```

**File locations**:
- Current run: `{data_dir}/stress-test.toml`
- Archived: `{data_dir}/stress-test-<timestamp>.toml` (optional, for history)

**Predefined configs** (recommended for common scenarios):
```
tests/stress/configs/
├── baseline.toml          # Basic verification (90s, low frequency)
├── aggressive.toml        # High frequency operations (split=100, merge=200)
├── long-running.toml      # 24h continuous (large key_range)
└── reproduce-bug-3222.toml # Specific bug reproduction config
```

### D. References

* Existing test\_random\_all: `cloud-storage-engine-3/tests/random/test_all.rs`

* RocksDB db\_stress: \<https://github.com/facebook/rocksdb/wiki/Stress-Test>
