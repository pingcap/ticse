# Keyspace fairness in the write scheduler

The separated YATP scheduler can select runnable work by keyspace virtual time.
This protects a small tenant's first poll and wake-to-poll latency when another
tenant submits large write batches. It is independent of read-pool fairness
and CPU throttling.

## Configuration

All settings below require restart. Fairness is disabled by default.

```toml
[storage]
use-separated-scheduler-pool = true
scheduler-use-tokio = false

[storage.scheduler-keyspace-fairness]
enabled = true
use-wall-time = true
slice-precharge-us = 100
max-time-slice-us = 1000
```

Enabling fairness with a Tokio or merged scheduler is rejected at validation.
The read pool keeps its own configuration, workers and virtual-time ledger.

- `use-wall-time` charges synchronous poll wall time, matching the read pool's
  default. Set it to `false` to charge actual thread CPU time instead.
- `slice-precharge-us` reserves virtual time before each poll so concurrent
  workers see in-progress tenant work. The measured poll reconciles this
  reservation afterward. The allowed range is 0 through 10000 microseconds;
  large reservations can advance the queue's global watermark even after
  correction, so keep this small relative to its one-second lag window.
- `max-time-slice-us` controls cooperative wall-time rescheduling independently
  of the accounting clock. The allowed range is 100 through 100000 microseconds.
  Zero disables installation of the cooperative context for queue-only tests.
- `max-active-keyspaces` bounds the fair queue's groups for nodes with many
  keyspaces: 0 (the default) gives every keyspace its own group, and a value K
  from 2 through 32 keeps at most K heavy keyspaces in their own groups and
  hashes all others into K / 2 shared lanes. See
  [the design](large-scale-keyspace-fairness.md).

## Execution contract

`SchedulerPool::spawn` carries the keyspace and command ID into the
YATP task metadata. Normal request execution uses the keyspace corrected by
the scheduler's latch construction from API V2 keys. Internal callbacks without
a tenant context retain the default keyspace; tenant continuations retain their
command context. The metadata survives async waits and wakeups.

The pool reuses `YatpKeyspaceFairQueue`, with a FIFO queue inside each keyspace,
and `KeyspaceFairnessRecorder`, shared with the read pool. Yielded or woken task
slices join the tail of their keyspace's queue. With `max-active-keyspaces`, the
FIFO is per group: keyspaces in one shared lane share its FIFO, and when a
keyspace is promoted out of a lane, its slices queued before the promotion move
to its new group and may interleave with slices queued after it. Correctness
still relies on scheduler latches, not on this order. Commands are not demoted by
accumulated execution time, since they retain scheduler latches across yields.
Every poll is charged, including internal work and work after a pipelined RPC
response. Async snapshot, flow-control and raft waits between polls are excluded.
No read CPU controller or per-keyspace task cap is installed. Existing scheduler
write-byte backpressure and flow control continue to bound write resources.

Command priority does not reorder ready task slices. Its existing flow-control
exemptions remain in effect, and internal `force_spawn` work remains accepted.
Pool TLS engine initialization, IO tagging, task tracking, statistics flushing
and scaling use the existing scheduler/FuturePool lifecycle. Submissions
periodically maintain the queue to remove inactive keyspace groups.

Both read and write commands select asynchronous execution for local snapshots
when cooperative safe points are active. Otherwise the synchronous fast path
would bypass the checkpoints. The synchronous generated checkpoint is a no-op;
async execution without a cooperative context also does not yield at these
checkpoints. A zero scheduler slice retains queue fairness without installing
that context.

### Checkpoint coverage

| Foreground work | Safe points |
| --- | --- |
| Pessimistic lock, resumed lock batches, prewrite, commit | Every 32 completed keys/mutations |
| Batch rollback, pessimistic rollback, resolve lock/lite, check secondary locks | Every 32 completed keys |
| Resolve-lock read phase | Lock scan checkpoints and every 32 flattened locks |
| Pessimistic-rollback read phase | Lock scan checkpoints |
| MVCC by start timestamp or key | WRITE_CF timestamp search and WRITE_CF/EXTRA_CF history scans |
| Transaction commit-record lookup | WRITE_CF history scan, including lookups inside single-key commands |
| Foreground txn-file command loops | Every 32 rollback/status keys, linear-match steps, or skipped versions |
| Txn-file prewrite | Every 32 candidates in persisted lock, write, EXTRA_CF and constraint scans, including misses |

Storage scans use the existing CloudReader physical-entry cadence (512 by
default). They check after seeking/advancing, including when no result matches
or the iterator becomes invalid. The scheduler uses the default cadence; this
PR adds no scheduler scan-interval setting. A lock-scan result limit bounds
returned locks, not entries examined before filtering.

Checkpoints occur between completed mutations or iterator operations, outside
engine TLS borrows and short-lived lock guards. Scheduler latches and owned
MVCC guards remain held as they already do across asynchronous storage waits.
The write batch is still submitted once; checkpoints do not release latches or
split the write. The critical section that updates in-memory locks and sends
the raft write is unchanged.

The slice is a soft budget, not a hard preemption bound. One engine operation
(including entries skipped internally by an iterator), EXTRA_CF conflict
checking, shared-lock decoding, and synchronous request preparation/encoding
can exceed it. In-memory pessimistic-lock scans remain synchronous under the
lock-table read guard to preserve their existing view; they check the budget
after releasing that guard, including when all locks were filtered out.
Txn-file construction and individual constraint lookups can also exceed the
slice. Cleanup, transaction heartbeat and transaction
status checks have no command-level key batch; their MVCC history lookups use
the scan checkpoints above. The test-only Pause command retains its explicit
blocking behavior.

ResolveLockAsync hands work to the background resolver. The fair scheduler
does not govern that pool, txn-file blocking workers, raftstore, WAL or apply,
and YATP immediate repolls can also extend a dispatch. It does not reserve
physical CPU against read workers or OS throttling.

## Validation and rollout

Compare these configurations with `scheduler-use-tokio=false`, identical
worker counts, batch size/concurrency and pinned leaders:

1. Fairness disabled: regular single-level YATP baseline.
2. Fairness enabled, `max-time-slice-us=0`: keyspace selection and poll accounting.
3. Fairness enabled with a nonzero slice: selection plus cooperative rescheduling.

Check both tenants' throughput, retries and transaction timeouts, together
with client
send-to-return latency. Planned latency also includes client queueing, and
stage P99s are not additive. Test at the expected active-keyspace count:
selection scans registered groups and group creation/cleanup takes a shared
registry's write lock. No production throughput or P99 improvement is assumed
from functional tests alone.

## Per-keyspace scheduler metrics

Set `storage.scheduler-enable-yatp-keyspace-metrics=true` at startup to observe
both ordinary and fair separated YATP schedulers. It defaults to false and
requires `use-separated-scheduler-pool=true` and `scheduler-use-tokio=false`.
Enabling metrics does not enable fairness or cooperative checkpoints.

Read and write pools share `tikv_yatp_pool_keyspace_*` metric registration and
inactive-handle cleanup. Select `name="sched-yatp-pool"`, `keyspace_id`, and a
specific TiKV instance in the **Scheduler Keyspace Metrics** dashboard row.
The read pool retains its own metrics switch and `unified-read-pool` name.

- `task_dispatch_wait_duration_seconds` measures enqueue to worker dispatch,
  including first dispatch, wakeups and cooperative rescheduling. It has no
  phase label. Immediate repolls within a dispatch do not add wait samples;
  suspended I/O time is excluded.
- `task_slice_cpu_duration_seconds` describes each synchronous poll, and
  `rate(task_slice_cpu_duration_seconds_sum)` gives measured CPU cores.
  `task_wall_seconds_total` accumulates wall time on every poll, including polls
  after an early RPC response. `task_active_wall_duration_seconds` records the
  sum of all poll wall intervals once the task completes, excluding queued and
  suspended time. Its count is completed tasks, not polls or RPCs.
- With fairness enabled, `fair_queue_length` samples queue length before each
  push; `fair_queue_task_slice_waits` counts successful pool-wide pops while
  waiting. `fair_queue_task_slice_schedule_interval_seconds` measures from the
  later of this slice's enqueue and the tenant's previous pop, excluding idle
  gaps. Dispatch wait uses the same histogram with fairness enabled or disabled.
- `fair_queue_group_count` counts registered groups, including idle groups not
  yet removed, rather than currently runnable tenants. Fair-queue observations
  have no samples with fairness off; poll and dispatch metrics remain available.

Keep metrics enabled in both sides of an off/on comparison. For slice=0 versus
nonzero slices, inspect active task wall distributions and wall-time rates as
well as queue waits; the slice is a soft budget. Compare tenant/client latency
separately, without adding stage P99s. These metrics do not attribute latch, Raft persistence, apply, or disk time.

Metric handles are cached for each task and group. Submission-driven maintenance
checks inactive handles at most once per minute and unregisters handles idle for
more than ten minutes once no task or queue retains them. Continued suspended
work keeps its handles alive. Cleanup does not cap simultaneously active tenant
cardinality; scope dashboard queries to selected tenants and instances, and
account for histogram series overhead before enabling on large shared pools.
