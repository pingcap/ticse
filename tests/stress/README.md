# Stress Test Framework (tests/stress)

Engine-level crash recovery stress testing for kvengine + rfengine. This
framework runs a long-lived workload, injects faults (SIGKILL and failpoint IO
errors), and validates recovery using three independent checks: test oracle, LSM
invariants, and log scanning.

## Architecture

### Dual-process model
- Control process (test harness):
  - Spawns worker subprocess.
  - Optionally sends SIGKILL at random intervals (blackbox).
  - Restarts the cluster and validates after each crash.
  - Writes test_report.txt to summarize the run.
- Worker subprocess (STRESS_WORKER=1):
  - Runs the embedded TiKV server in-process.
  - Runs workload threads and background GC.
  - Maintains RefStore (RocksDB) and per-thread pending files.

### Key modules
- tests/stress/mod.rs: control process main loop, worker spawn, crash/validate,
  report writing.
- tests/stress/worker.rs: worker entry point, workload loop, refstore sync
  cadence, warmup.
- tests/stress/cluster.rs: StressCluster start/stop/restart and ops
  (flush/compact/split/merge).
- tests/stress/refstore.rs: RocksDB-based test oracle.
- tests/stress/pending.rs: pending file protocol.
- tests/stress/validator.rs: oracle + state + log validation flow.

## Control/Worker Flow

1. Control process spawns worker subprocess with passthrough args.
2. Worker starts the cluster and runs workload threads.
3. Blackbox mode: control sleeps a random interval, then SIGKILLs worker.
4. Control restarts the cluster (PD bootstrapped) and runs validations.
5. Loop until duration expires.

## Workload Model

### Operations
- Basic: Put, Get, Delete, BatchGet, Scan.
- Storage: Ingest, Flush, Compaction.
- Region: Split, BatchSplit, Merge.

### Operation triggers
- *_one_in parameters (RocksDB db_stress style) decide when to trigger
  background ops.

### Keyspace and prefixes
- Keys include the ApiV2 keyspace prefix.
- User keys: stress_{:016}.
- Ingest keys: stress_ingest_{thread:04}_{:016}.
- Optional shared_keyspace uses per-key locks to avoid interleaving races.

## Pending + RefStore Protocol

Purpose: avoid false mismatches when a crash happens between kvengine and
RefStore writes.

### Write protocol (per write op)
1. Append key to pending file and fsync.
2. Write to kvengine (kv_mutate).
3. Write to RefStore (RocksDB) without sync.
4. Every ops_per_refstore_sync writes, sync RefStore WAL and clear the calling
   thread's pending file.

### Crash recovery
- Load all pending keys from pending_dir.
- Verify: for each key in RefStore, skip if pending, otherwise require kvengine
  value match.
- This is a one-way check (RefStore subset of kvengine).

## Fault Modes

- blackbox: control process sends SIGKILL at random interval.
- whitebox: failpoint IO errors with deterministic per-thread gating.
- combined: both blackbox and whitebox.
- none: run without fault injection.

### Whitebox gating
- Warmup runs before enabling failpoints.
- Failpoints are globally enabled (fail::cfg), but actual hits are gated per
  thread by deterministic RNG.

## Validation Pipeline

1. Test Oracle (validator.rs):
   - Compare RefStore vs kvengine, skip pending keys.
   - In whitebox/combined, lock resolution may skip locked keys after retries.
2. State Validation (state_validator.rs):
   - Check LSM invariants (no overlap in L1+).
   - Validate SST existence and rfengine/kvengine shard metadata alignment.
3. Log Validation (log_validator.rs):
   - Scan tikv.log for ERROR/WARN.
   - Filter by allowlist from log_allowlist_path plus built-in defaults.
   - Any unexpected entries fail the run.

## Background GC

Worker can periodically:
- Advance MVCC safe points.
- Run dfs-gc via cse-ctl using a generated dfsgc config.

## Artifacts

- data_dir/db/: TiKV data.
- refstore_path/: RocksDB test oracle.
- pending_dir/: per-thread pending files.
- data_dir/stress-test.toml: saved config for replay (first run only).
- data_dir/tikv.log: worker runtime log.
- data_dir/test_report.txt: control summary (region stats, disk usage, log
  stats, perf report).
- data_dir/perf_report.txt: worker performance report (only when the worker
  runs to completion).

## Running

Examples (pass args after --):

```bash
# Default run
cargo nextest run -p tests test_stress -- duration=90 threads=4 fault_mode=combined

# Load saved config
cargo nextest run -p tests test_stress -- config=/tmp/stress-test.toml

# Replay with a seed
cargo nextest run -p tests test_stress -- seed=1704067200123456

# Whitebox mode requires failpoints
cargo nextest run -p tests test_stress --features failpoints -- fault_mode=whitebox failpoint_rate=0.05
```

Key parameters (non-exhaustive):
- fault_mode=blackbox|whitebox|combined|none
- duration, threads, seed
- ingest_one_in, flush_one_in, compaction_one_in, split_one_in, merge_one_in
- ops_per_refstore_sync, write_batch_min, write_batch_max
- key_distribution=uniform|hot|zipf
- log_allowlist=/path/to/log_allowlist.toml

## Interpreting Results

- A run is successful only if all three validators pass after each crash.
- test_report.txt summarizes:
  - run config, region counts, disk usage, log validation stats
  - attached perf_report.txt if present
- Any unexpected log entry (ERROR/WARN not allowlisted) fails the run.
