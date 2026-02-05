# Stress Test Framework (Blackbox Crash Recovery)

This is a minimal blackbox stress test for `kvengine` crash recovery.
It repeatedly SIGKILLs a running TiKV worker process, restarts the cluster, and
verifies data consistency using a persistent oracle (RefStore).

Not supported yet:
- Whitebox failpoint injection.
- Ingest / flush / compaction / split / merge triggers.

## Motivation
We want a crash-recovery test that can:
- SIGKILL TiKV at arbitrary points in time (not only at transaction boundaries).
- Run for a long time (minutes to hours) with many crash/restart iterations.
- Fail fast and provide a deterministic reproduction command.

Existing random tests (for example `test-random-all`) are not a good fit here:
- They simulate crashes with controlled stop/restart (via `force_stop_node`,
  which clears in-memory state), but the "restart" still happens at fixed
  boundaries (for example between transactions / operations).
- They do not model random SIGKILL during the write path.
- They are not designed as a long-running crash loop.

## Quick Start
Build once with failpoints and the required features:
```bash
make stress-test
```

Run with defaults:
```bash
./scripts/stress-test
```

Run with custom parameters:
```bash
./scripts/stress-test -- --nocapture -- --duration_secs=60 --threads=4
```

No-fault mode (perf benchmark, no crashes):
```bash
./scripts/stress-test -- --nocapture -- \
  --min_blackbox_interval_secs=0 --max_blackbox_interval_secs=0
```

Important:
- Always use `./scripts/stress-test` (do not run `cargo test` directly).
  The script sets `FAIL_POINT=1` and `--features failpoints,testexport` so it
  matches the `make stress-test` build cache. Running `cargo test` without these
  settings usually triggers a full rebuild.

## How It Works

### Process Architecture
The test uses two processes from a single binary. The diagram below shows the
control process (top) and the worker process (bottom).
```
┌─────────────────────────────────────────────────────────────┐
│  Control Process  (default mode, no STRESS_WORKER env)      │
│                                                             │
│  main()                                                     │
│    ├── parse config, generate seed                          │
│    ├── clean state (fresh run) or keep state (seed replay)  │
│    └── blackbox_enabled?                                    │
│         ├── yes → run_blackbox()                            │
│         └── no  → run_no_fault()                            │
│                                                             │
│  ┌─ run_blackbox() ──────────────────────────────────────┐  │
│  │  loop until duration expires:                         │  │
│  │    1. spawn_worker()  ──────────────────────┐         │  │
│  │    2. sleep(random [min, max] interval)     │         │  │
│  │    3. SIGKILL worker  ◄─────────────────────┘         │  │
│  │    4. validate_once()                                 │  │
│  │       ├── start cluster (recovery mode)               │  │
│  │       │     ├── create fresh PD Mock (bootstrap=true) │  │
│  │       │     └── TiKV re-registers regions via heartbeat│  │
│  │       ├── validate_all() (RefStore ↔ TiKV)            │  │
│  │       ├── stop cluster                                │  │
│  │       └── clear pending                               │  │
│  └───────────────────────────────────────────────────────┘  │
│                                                             │
│  ┌─ run_no_fault() ─────────────────────────────────────┐   │
│  │  spawn_worker(), wait for completion, validate_once() │   │
│  └───────────────────────────────────────────────────────┘   │
│                                                             │
│  write_report() → base_dir/test_report.txt                  │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  Worker Process  (STRESS_WORKER=1)                          │
│                                                             │
│  worker_main()                                              │
│    ├── start TiKV cluster (embedded PD Mock + TiKV + OSS)   │
│    │     └── PD Mock: in-memory, no persistent state        │
│    ├── open RefStore (RocksDB)                              │
│    ├── spawn GC background thread (optional)                │
│    ├── spawn N workload threads                             │
│    ├── wait for threads (or get SIGKILLed)                  │
│    └── write worker_report.txt (if completed normally)      │
└─────────────────────────────────────────────────────────────┘
```
The control process must survive while the worker dies, so they cannot share a
process. A single binary keeps build and deployment simple: the control re-execs
itself with `STRESS_WORKER=1` to spawn the worker subprocess. The kill signal is
SIGKILL (not a graceful shutdown) because this is a crash-recovery test — no
shutdown hooks fire, no clean flush happens, and the recovery path must handle
partial progress.

The control process parses config, generates a seed, and dispatches to one of two
modes. In blackbox mode (`run_blackbox`), it loops until the duration expires:
spawn a worker, sleep a random interval, SIGKILL the worker, then validate by
restarting the cluster and comparing RefStore against TiKV. In no-fault mode
(`run_no_fault`), it spawns the worker, waits for it to finish, and validates once.
Both paths end with `write_report()`.

The worker process starts the TiKV cluster, opens the RefStore, optionally spawns
a GC background thread, then spawns N workload threads. It either runs to
completion (no-fault mode) or gets SIGKILLed mid-flight (blackbox mode).

PD is an in-memory mock (`PdWrapper`) with no persistent state. The worker and
control processes each create their own PD mock instance — they never run at the
same time. When the worker is SIGKILLed, its PD mock dies with it. Later, the
control process creates a fresh PD mock with the same `cluster_id` and marks it as
already bootstrapped (`set_bootstrap(true)`). TiKV recovers region metadata from
its persistent raft engine and re-registers regions with the new PD via heartbeats.
This is why the restart path waits for at least one region to appear before
proceeding with validation.

On a fresh run (no `init_seed` provided), the control process cleans `base_dir`
before starting. On a replay (`--init_seed=<seed>`), it keeps existing data so
the run reproduces on the same on-disk state.

### Single Write Operation (Pending Protocol)
The diagram below shows the six steps each worker thread runs per write batch.
```
┌─ Worker Thread ───────────────────────────────────────────────┐
│                                                               │
│  1. generator.next_op() → Put or Delete                        │
│  2. pending.set(keys) + pending.flush()   (fdatasync)          │
│  3. client.kv_mutate()                    (write TiKV)         │
│  4. refstore.put_batch()                  (buffered write)     │
│  5. every N ops: refstore.sync()          (sync RocksDB WAL)   │
│  6. every N ops: pending.clear()          (truncate + fdatasync)│
│                                                               │
│  SIGKILL can happen at any point                               │
└───────────────────────────────────────────────────────────────┘
```
SIGKILL can land between step 3 (write TiKV) and step 4 (update RefStore). At
that moment the two sides disagree on in-flight keys. Delete is a common tricky
case: TiKV may have applied the delete while RefStore still holds the old value,
or vice versa. Without special handling, validation would flag these as failures.

The pending protocol solves this. In step 2, before each write batch, the worker
marks the affected keys in a pending file and calls `fdatasync`. This happens
before the TiKV write (step 3), so the pending mark is always durable when SIGKILL
arrives. After the batch completes and RefStore catches up (steps 4-5), the pending
mark is eventually cleared in step 6. If SIGKILL hits mid-operation, the pending
file tells validation which keys were in-flight, so it skips them.

Pending files are per-thread to avoid cross-thread false positives. Records use
binary length-prefixed encoding with CRC. On load, a partial tail record is
truncated to the last valid boundary.

### Crash Recovery Validation (Merge-Join)
The diagram below shows how `validate_all()` checks TiKV state against RefStore.
```
┌─ validate_all() ──────────────────────────────────────────────┐
│                                                               │
│  Step 0: load pending_keys                                     │
│                                                               │
│  Step 1: merge-join ordered iterators (single pass)            │
│                                                               │
│    it_r = refstore.iter()   (sorted RocksDB iterator)          │
│    it_t = tikv_scan(range)  (sorted TiKV scan, paged)          │
│                                                               │
│    loop:                                                       │
│      - skip keys in pending_keys on either side                │
│      - compare current keys:                                   │
│          rk == tk  → compare value                              │
│          rk <  tk  → missing in TiKV      → fail                │
│          tk <  rk  → extra in TiKV        → fail                │
└───────────────────────────────────────────────────────────────┘
```
After each crash, the control process restarts TiKV and runs a single-pass
merge-join over two sorted iterators: the RefStore (RocksDB) and a paged TiKV
scan. First it loads all pending keys from disk (step 0) — these are the keys
that were in-flight at crash time and should be skipped. Then it advances both
iterators together (step 1): when keys match, it compares values; when the
RefStore key is smaller, that key is missing in TiKV (a failure); when the TiKV
key is smaller, it is an extra key not in RefStore (also a failure). Any key found
in the pending set is skipped on either side.

## Concurrency Model
The diagram below shows how resources are split between shared and per-thread.
```
┌─────────────────────────────────────────────────────────────┐
│                   Shared Resources                          │
│                                                             │
│  ┌──────────────┐  ┌──────────────┐                        │
│  │StressCluster │  │   RefStore   │                        │
│  │(Arc<Mutex>)  │  │(Arc<RocksDB>)│                        │
│  └──────┬───────┘  └──────┬───────┘                        │
│         │                 │                                 │
├─────────┴─────────────────┴─────────────────────────────────┤
│                Per-Thread Resources                         │
│                                                             │
│  stress-worker-0       stress-worker-1       stress-worker-N│
│  ┌──────────────┐     ┌──────────────┐     ┌──────────────┐│
│  │ Generator    │     │ Generator    │     │ Generator    ││
│  ├──────────────┤     ├──────────────┤     ├──────────────┤│
│  │ Pending file │     │ Pending file │     │ Pending file ││
│  │ thread_0     │     │ thread_1     │     │ thread_N     ││
│  ├──────────────┤     ├──────────────┤     ├──────────────┤│
│  │ KV Client    │     │ KV Client    │     │ KV Client    ││
│  └──────────────┘     └──────────────┘     └──────────────┘│
│                                                             │
│  ┌──────────────────────────────────────────────────┐      │
│  │  GC Background Thread (optional)                 │      │
│  │  runs DFS GC at configurable interval            │      │
│  └──────────────────────────────────────────────────┘      │
└─────────────────────────────────────────────────────────────┘
```
The worker process runs N workload threads in parallel. All threads share the
same embedded TiKV cluster (`Arc<Mutex>`) and the same RefStore (`Arc<RocksDB>`).
Each thread owns its own Generator (seeded RNG for deterministic operation
sequences), Pending file (per-thread to avoid cross-thread false positives), and
KV Client (separate TiKV connection). An optional GC background thread runs DFS
garbage collection at a configurable interval.

## Seed & Reproducibility
The diagram below shows how `init_seed` derives all randomness in the framework.
```
config.init_seed = 12345 (user-provided or timestamp)
  │
  ├──► workload_seed = init_seed (constant across iterations)
  │      │
  │      └──► Per-thread: seed + 1000 + thread_id
  │             stress-worker-0: 12345 + 1000 + 0 = 13345
  │             stress-worker-1: 12345 + 1000 + 1 = 13346
  │
  └──► crash_interval_rng = StdRng(init_seed)
         └──► random sleep between [min, max] per iteration
```
| Component | Seed Source | Deterministic? |
|-----------|-------------|----------------|
| Workload ops | workload_seed + 1000 + thread_id | Yes (per thread) |
| Crash timing | init_seed via StdRng | Yes (same sequence) |
| Value content | workload_seed + thread_id | Yes (per thread) |

A single `init_seed` drives all randomness. If no seed is provided, the test
generates one from the current timestamp. The seed splits into two branches:
`workload_seed` (which equals `init_seed`) stays constant across crash iterations
so the operation sequence is reproducible, and each thread gets a unique seed
derived from `workload_seed + 1000 + thread_id`. The other branch seeds
`crash_interval_rng`, so the same seed produces the same SIGKILL schedule. To
reproduce a run, pass `--init_seed=<seed>` from the report.

Reproducibility is best-effort: thread scheduling and interleavings are not
deterministic, and background tasks (GC, compaction, etc.) can affect timing.
The control process logs a `reproducing command` at startup for convenience.

## Code Map
| Module | Responsibility |
|--------|----------------|
| mod.rs | Control loop, subprocess spawn/kill, validation, report |
| config.rs | Command-line parsing, defaults, validation |
| cluster.rs | TiKV cluster lifecycle (start / restart / stop) |
| worker.rs | Worker entry, thread spawn, GC background, perf report |
| workload.rs | Operation generation (Put / Delete), key encoding |
| oracle.rs | RefStore (test oracle, RocksDB) + PendingTracker (file) |
| validator.rs | Post-crash verification (RefStore ↔ TiKV) |

## Directory Layout
All artifacts live under `base_dir` (default: `/tmp/stress_test`):
```
base_dir/
├── cluster/                 TiKV node data (persists across crashes)
├── refstore/                Test oracle (RocksDB)
├── pending/                 In-flight key markers
│   ├── thread_0
│   ├── thread_1
│   └── ...
├── tikv.log                 Combined logs (control + worker + TiKV)
├── test_report.txt          Final report written by control process
├── worker_report.txt        Worker perf stats (temporary, read+deleted by control)
└── dfsgc.toml               DFS GC config (if enabled)
```

## Config Parameters
| Parameter | Default | Description |
|-----------|---------|-------------|
| `duration_secs` | 300 | Total test time in seconds (control process) |
| `threads` | 4 | Number of worker threads |
| `key_range` | 1,000,000 | Keys per thread |
| `value_size_bytes` | 1024 | Fixed value size in bytes |
| `ops_per_refstore_sync` | 1000 | Ops per RefStore WAL sync (per thread) |
| `write_batch_min` | 50 | Min keys per write batch |
| `write_batch_max` | 100 | Max keys per write batch |
| `min_blackbox_interval_secs` | 5 | Min sleep seconds before SIGKILL |
| `max_blackbox_interval_secs` | 15 | Max sleep seconds before SIGKILL |
| `base_dir` | /tmp/stress_test | Root data directory |
| `init_seed` | (timestamp) | Seed for reproducibility |
| `dfs_gc_interval_secs` | 60 | DFS GC interval (0 = off) |
| `local_file_gc_interval_secs` | 60 | Local file GC interval |
| `local_file_gc_timeout_secs` | 300 | Local file GC age threshold |

Backward compatibility:
- Old parameter names without `_secs` / `_bytes` are still accepted.

## Report
After completion, `base_dir/test_report.txt` includes:
- `stress_test_report`
- `init_seed`, `duration_secs`, `threads`, `key_range`, `value_size_bytes`
- `iterations` and crash count
- `total_run_time_secs`
- Validation summary: `keys_checked`, `extra_keys_checked`, `pending_keys_skipped`, `mismatches`
- `worker_report`:
- Embedded in no-fault mode (worker exits normally and writes it).
- Usually unavailable in fault mode (worker is SIGKILLed).

## Debugging And Reproducing
When validation fails:
- Check `base_dir/tikv.log`.
- Find the `reproducing command` line from the control process startup.
- Run that command to reproduce locally.
