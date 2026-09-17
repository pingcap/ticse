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

## Execution contract

`SchedulerPool::spawn` carries the keyspace, priority and command ID into the
YATP task metadata. Normal request execution uses the keyspace corrected by
the scheduler's latch construction from API V2 keys. Internal callbacks without
a tenant context retain the default keyspace; tenant continuations retain their
command context. The metadata survives async waits and wakeups.

The pool reuses `YatpKeyspaceFairQueue`, with a multilevel queue inside each
keyspace, and `KeyspaceFairnessRecorder`, shared with the read pool. Every poll
is charged, including internal work and work after a pipelined RPC response.
Async snapshot, flow-control and raft waits between polls are excluded. No read
CPU controller or per-keyspace task cap is installed. Existing scheduler
write-byte backpressure and flow control continue to bound write resources.

High priority affects ordering within the selected keyspace, not ordering
between keyspaces. Internal `force_spawn` work remains accepted. Pool TLS engine
initialization, IO tagging, task tracking, statistics flushing and scaling use
the existing scheduler/FuturePool lifecycle. Submissions periodically maintain
the queue to remove inactive keyspace groups.

Pessimistic lock, prewrite and commit loops check the cooperative budget after
each 32 completed keys/mutations. Local snapshots select asynchronous command
execution when cooperative safe points are active; otherwise the synchronous
fast path would bypass these checkpoints. The synchronous generated checkpoint
is a no-op. Checkpoints occur between completed mutations, outside engine TLS
borrows and short-lived lock guards; scheduler latches and owned MVCC guards
remain held as they already do across asynchronous storage waits. The critical
section that updates in-memory locks and sends the raft write is unchanged.

The slice is not a hard preemption bound: one expensive mutation, other loops,
synchronous encoding and YATP immediate repolls can run longer. The queue does
not govern background or txn-file blocking workers, raftstore, WAL or apply.
It also does not reserve physical CPU against read workers or OS throttling.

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

- `task_schedule_wait_duration_seconds{phase="first_poll"}` measures submission
  to first poll. `phase="resume"` measures subsequent enqueue to dispatch,
  including wakeups and cooperative rescheduling. Immediate repolls within a
  dispatch do not add wait samples; suspended I/O time is excluded.
- `task_slice_cpu_duration_seconds` and `task_slice_wall_duration_seconds`
  describe each synchronous poll. Their counts are polls, not RPCs or queue
  dispatches. `rate(task_slice_cpu_duration_seconds_sum)` gives measured CPU
  cores; `task_wall_seconds_total` accumulates the same wall intervals as the
  wall histogram. All continue after an early RPC response until the task ends.
- With fairness enabled, `fair_queue_task_slice_wait_duration_seconds` measures
  enqueue to pop; `fair_queue_length` samples queue length before each push;
  `fair_queue_task_slice_waits` counts successful pool-wide pops while waiting.
  `fair_queue_task_slice_schedule_interval_seconds` measures from the later of
  this slice's enqueue and the tenant's previous pop, excluding idle gaps.
- `fair_queue_group_count` counts registered groups, including idle groups not
  yet removed, rather than currently runnable tenants. Fair-queue observations
  have no samples with fairness off; poll and dispatch metrics remain available.

Keep metrics enabled in both sides of an off/on comparison. For slice=0 versus
nonzero slices, inspect poll wall distributions as well as queue waits; the slice
is a soft budget. Compare tenant/client latency separately, without adding stage
P99s. These metrics do not attribute latch, Raft persistence, apply, or disk time.

Metric handles are cached for each task and group. Submission-driven maintenance
checks inactive handles at most once per minute and unregisters handles idle for
more than ten minutes once no task or queue retains them. Continued suspended
work keeps its handles alive. Cleanup does not cap simultaneously active tenant
cardinality; scope dashboard queries to selected tenants and instances, and
account for histogram series overhead before enabling on large shared pools.
