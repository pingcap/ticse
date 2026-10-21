# Keyspace fairness in the write scheduler

The separated YATP scheduler can select runnable work by keyspace virtual time.
This protects a small tenant's first poll and wake-to-poll latency when another
tenant submits large write batches. It is independent of adaptive write
admission, read-pool CPU throttling and the write-path diagnostic allowlist.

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
CPU controller or per-keyspace task cap is installed. Existing write admission
and flow control remain responsible for bounding write resources.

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

Compare these configurations with `scheduler-use-tokio=false`, admission off,
identical worker counts, batch size/concurrency and pinned leaders:

1. Fairness disabled: regular single-level YATP baseline.
2. Fairness enabled, `max-time-slice-us=0`: keyspace selection and poll accounting.
3. Fairness enabled with a nonzero slice: selection plus cooperative rescheduling.

Enable `storage.write-path-metrics-keyspaces=[1,2]` independently to compare
first-poll/wake latency and poll CPU/wall distributions. Check both tenants'
throughput, retries and transaction timeouts, together with client
send-to-return latency. Planned latency also includes client queueing, and
stage P99s are not additive. Test at the expected active-keyspace count:
selection scans registered groups and group creation/cleanup takes a shared
registry's write lock. No production throughput or P99 improvement is assumed
from functional tests alone.
