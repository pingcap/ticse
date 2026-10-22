# Per-keyspace write-path diagnostics

Use this observer to locate small-tenant lock/prewrite latency during another
tenant's batch writes on the same store. It measures the foreground write path
without changing admission, scheduling, or replication policy.

## Enable

Set the same allowlist on the stores involved and restart them:

```toml
[storage]
write-path-metrics-keyspaces = [1, 2]
```

The default is empty. At most 16 entries are accepted; duplicate entries are
collapsed. The allowlist is startup-only, so tenant churn cannot create unbounded
series. Diagnostics work with write admission off and with
`raftstore.waterfall-metrics = false`. Admission's detailed-diagnostics switch is
independent. Only pessimistic lock, prewrite (including pessimistic prewrite),
and commit commands are observed. API V2 keys select the keyspace; commands with
no inline keys fall back to Context.keyspace_id. Unlisted tenants do not create
labels. No region ID, transaction ID, or trace ID is added to Prometheus labels.

In TiKV Details, select the relevant stores and keyspaces and expand **Write Path
by Keyspace (opt-in)**. Keep ks1's offered workload, admission mode and store
placement fixed when comparing ks2's baseline and interference windows. Existing
limiter and physical WAL metrics remain useful independent evidence.

## Metric contract

`tikv_write_path_duration_seconds{keyspace_id,type,stage}` has histogram buckets
at 4, 6, 8, 10, 15 and 20 ms, among others. Types are `pessimistic_lock`, `prewrite`
and `commit`. Durations use monotonic wall clocks; CPU spans use thread CPU clocks.
Each sample is one stage visit, write attempt or future poll, **not a complete
request decomposition**. Read the following boundaries before comparing stages.

| Stage | Start → end | Interpretation |
| --- | --- | --- |
| `rpc` | server unary/individual batch handler entry → response ready | Includes application-error responses. Excludes network transport; an early response can precede persistence/apply. |
| `response_queue` | individual BatchCommands response ready/enqueued → batch consumption before transport send | Batch responses only; excludes actual send completion. |
| `latch` | existing scheduler latch timer → task scheduled after latch acquisition | Separate from the worker's runnable queue. |
| `scheduler_first_poll` | scheduler task submission → first poll | Queue/dispatch wall time, on either scheduler runtime or a shared read pool. |
| `scheduler_wake` | first pending wake notification → next poll | Excludes time pending before a wake. Repeated wakes retain the first timestamp. A self-wake starts waiting after the current poll ends. |
| `scheduler_poll_wall`, `scheduler_poll_cpu` | entry → exit of each scheduler future poll | Per-poll measurements; no CPU clock crosses an await. Includes snapshot/prepare/encode work performed within that poll. |
| `snapshot` | snapshot request → snapshot future completion | Includes asynchronous snapshot waits, including error completion. |
| `prepare` | command write processing → processing result | Includes MVCC/lock preparation and asynchronous work inside the command. Not pure CPU. |
| `encode_wall`, `encode_cpu` | `modifies_to_requests` entry → return | Converts modifications to raft requests; excludes subsequent raft command protobuf serialization. |
| `raft_channel` | raft command constructed → main RaftWorker receives it | Includes router/channel handoff. Idle-peer forwarding cannot reset this boundary. |
| `raft_dispatch` | main RaftWorker receives command → peer handler begins handling it | Includes inbox, idle-peer wake and peer dispatch delays. |
| `raft_queue` | raft command constructed → peer handler begins handling it | Contains `raft_channel` and `raft_dispatch`; not an additional disjoint stage. |
| `propose_wall`, `propose_cpu` | synchronous peer command handling → return | Includes validation/serialization/proposal work; excludes later shared Ready processing. |
| `raft_to_io` | peer command handling begins → IO task prepared for send | Includes proposal/Ready processing, batching and dispatch. It overlaps propose spans and can include replication waits. |
| `io_queue` | IO task prepared for send → IO worker selects its persistence unit | Includes the shared channel and, when enabled, the keyspace-fair pending queue. Recorded per write even when tenants share one IO task or persist batch. |
| `io_batch` | IO worker selects the persistence unit → persist call starts | Batch formation/preparation after selection. |
| `persist` | existing IO persist timer → persist call returns | Shared batch latency experienced by each write; not per-tenant physical IO usage. |
| `apply_queue` | first scheduling of the write's apply task → first apply handling | Deduplicated across split batches and rescheduling. |
| `apply_finish` | first apply handling → the write's apply callback | Includes time behind other entries and paused/resumed apply. Not pure apply CPU. |

Duration handles are cached and created lazily on observation. Missing endpoints
produce **no observation**, not a zero-duration sample. Requests that fail or are
canceled before a stage do not contribute to that stage. CPU and wall spans,
parent and child stages, RPCs and physical writes have different populations and
overlap. Do not add stage P99s, subtract P99s to estimate an unmeasured stage, or
sum nested CPU counters. Wall minus CPU includes OS descheduling and synchronous
blocking; it alone does not distinguish the two.

The common scheduler and callback carry an `Arc` to diagnostic state independently
of the RPC tracker. Pipelined writes continue recording IO/apply after the RPC
tracker is removed. Each physical write has its own event timestamps; cloned IO
trackers share them, so repeated notifications cannot duplicate samples. IO
observers are retained before committed entries move callbacks out of the
proposal queue, including a single-node Ready containing both new and committed
entries. Multi-tenant batches retain each originating keyspace.

`tikv_write_path_size{keyspace_id,type,unit}` observes `rpc_bytes` at server ingress,
`keys` for inline key/mutation operations, and `raft_bytes` for the encoded raft
command. TxnFile-only requests have no inline-key observation: this metric does
not guess the referenced file's key count. These boundaries differ from admission
cost accounting and must not replace its B/K/N metrics.

`tikv_write_path_events_total{keyspace_id,type,event}` records `rpc_started`,
`rpc_response`, `write_started`, and `write_applied`. An RPC response is not
necessarily successful. Start/applied gaps include in-flight work, errors,
cancellation and retries; they are coverage signals, not error counters. A
snapshot of these counters cannot establish that all requests have completed.
Also inspect each histogram's `_count`/sample rate before interpreting latency.

## Store-wide Raft IO feedback for write admission

`tikv_storage_write_admission_raft_io_feedback{kind}` is the internal physical
IO source used by Auto admission. It is independent of the diagnostic keyspace
allowlists. Its completed `persist`, `channel`, and `pending` histograms cover
the trailing second; `persist_samples` counts physical persist calls, not
requests. A missing P99 is `NaN`, not zero. The live `queued_units`,
`queued_bytes`, `oldest_age_seconds`, and `active_persist_age_seconds` are
snapshots at the control tick. The oldest age starts when a Raft batch is
registered before the IO channel send and ends when its last persistence unit
finishes, discounting overlap with at most the most recent intentional IO
batching pause. The active persist age covers the current rfengine persist
call. `submitted_through` is the latest registered batch envelope sequence;
`completed_through` is the contiguous completion watermark. Later envelopes
can finish without moving that watermark while an earlier one remains open.

The controller samples this source at 100 ms intervals. A normal 1 s scrape of
the live gauges can miss a shorter stall or queue excursion. Use the control
window maxima and recovery diagnostics in
`tikv_storage_write_admission_io_budget{kind}` when explaining a stall gate.
The Store rate and token gauges can remain positive while a live stall closes
the elastic lane; `effective_elastic_rate` reports the usable elastic rate.
The guarantee pool can still serve commands no larger than the configured
guarantee-eligible command cost threshold when private and Store tokens are
available. After the initial stall clears, elastic grants remain closed while a
metered restart probe checks whether new work can complete safely. The probe
uses the existing
single-flight probe debt and maximum command cost; it does not spend private
guarantee credit. Ordinary large-command probes remain blocked during stall.

The following `io_budget` kinds explain the live-stall decision without a
keyspace or Region label:

| Kind | Meaning |
| --- | --- |
| `control_window_oldest_age_max_seconds`, `control_window_active_persist_age_max_seconds`, `control_window_queued_bytes_max` | Maximum of the 100 ms control samples in the latest complete 1 s decision window. They retain sub-scrape excursions but are not physical IO histograms. |
| `stall_entries`, `stall_exits` | Cumulative transitions into and out of the live-stall elastic gate in the current budget lifetime. |
| `stall_closed_seconds` | Cumulative time while the elastic gate is closed, including both `stalled` and `stall_reopening`. The clock pauses in Off and DryRun. |
| `stall_io_watermark`, `stall_grants_drained` | Physical IO envelope sequence captured at stall entry (refreshed on an Auto resume) and whether the Auto admission grants outstanding at stall entry have completed. The physical `completed_through` must also pass the watermark before a restart probe. |
| `stall_recovery_healthy_seconds` | Continuous safe confirmation time before admitting a restart probe. This is independent of the longer evidence required to increase `R`; zero means confirmation has not started, was interrupted, or has finished. |
| `stall_reopening`, `stall_restart_probe_ready`, `stall_restart_probe_outstanding`, `stall_restart_probe_completed` | `stall_reopening=1` means the restart phase is active and ordinary elastic grants remain closed. It may be reconfirming safety after a mode switch or unsafe sample, waiting for the probe, or checking physical IO after the probe. The ready flag requires confirmation, fresh live feedback, no outstanding probe and no probe debt; request size, pending private work and other admission checks still apply. An outstanding probe retains the single-flight charge until its permit completes. The completed flag means that permit finished but post-probe physical feedback has not yet allowed reopening. |
| `stall_restart_probe_submitted_before`, `stall_restart_probe_completion_generation`, `stall_restart_probe_watermark` | Store-wide physical submission sequence last sampled before the probe grant, sample generation known when its permit completed, and the submission watermark captured on the first later sample that shows new IO. The completion watermark must pass the captured sequence before elastic grants resume. These Store sequences do not identify one request's IO. A zero watermark means none has been captured. |
| `stall_recovery_resets`, `stall_recovery_reset_{stale,old_work,live_age,queue,latency,no_progress}` | Cumulative interruptions after safe confirmation had started, with a fixed reason breakdown. Repeated blocked ticks before confirmation starts do not increment these values. |

`stall_recovery_blocked_{stale,old_work,live_age,queue,latency,no_progress,confirming}`
are fixed one-hot diagnostics while `stalled=1` or `stall_reopening=1`.
`old_work` means the stall-entry admission grants or a required physical IO
watermark are still open.
`stale` means consecutive control ticks or fresh source evidence are missing,
except when the physical queue has fully drained.
`live_age` means the oldest outstanding envelope or active persist is above
its recovery threshold. `queue` means more than 256 KiB live queued bytes or
more than 64 KiB mean queued bytes during confirmation. `latency` means the
trailing physical persist or queue wait P99 has not fallen below its recovery
threshold, or there are no usable completions while IO remains active.
`no_progress` means the contiguous completion watermark failed to advance
during a full safe confirmation window while work remained outstanding.
`confirming` means the safe window is still accumulating. These are control
states, not another source of IO latency; a normal small physical batch can
cause a brief queue rise without sustained pressure. The restart probe does
not raise `R`: after it completes, a fresh physical sample must satisfy the
recovery bounds, and the usual upward-rate health window starts anew.

`tikv_storage_write_admission_io_budget` is a bounded, Store-wide `GaugeVec`
with fixed `kind` values. Its lifecycle counts and elapsed seconds are
snapshots, not Prometheus counters with `_total` suffixes. Compare cumulative
values only within one budget lifetime; configuration replacement or process
restart can reset them. `tikv_storage_write_admission_io_reason`
is a fixed one-hot last-event indicator, not an event count; `decision_health`
reports the current completed-window classification independently of that
last-event reason. A low completed-window P99 does not by itself prove that
the elastic lane has reopened: inspect the live maxima, old-work/grant
watermarks, recovery confirmation, `stalled` and `stall_reopening` together.

## Diagnosis and limits

- Higher ks2 `scheduler_first_poll` or `scheduler_wake`, with stable ks2 poll CPU,
  locates contention after submission/wake and before execution. Compare ks1's
  poll CPU and request sizes on the same store.
- Higher ks2 `raft_queue`, stable ks2 propose CPU and higher ks1 propose CPU,
  locates delay before peer handling. Channel versus dispatch observations narrow
  which handoff is involved.
- Higher `io_queue` with stable `persist` separates IO-worker waiting from the
  storage persist call. Shared persist samples must not be summed to estimate
  store IO time or assigned as physical bytes written by a tenant.
- With `raftstore.io-worker-metrics-keyspaces` set, `rfstore_io_unit_stage_duration_seconds`
  splits each selected local persistence unit into `prepare` (before unit
  construction to channel send, including per-keyspace splitting), `channel`
  (channel send to IO worker receive, including blocked send), `pending`
  (receive to selection, including earlier physical batches occupying the IO
  worker), `batch` (selection to physical persist call) and `persist` (the shared
  physical call). Units from one channel envelope share `prepare` and `channel`
  timestamps. These observations include leader and follower work; one physical
  batch can produce multiple tenant `persist` samples.
  `rfstore_io_unit_estimated_bytes` reports the unit's estimated cost, while
  `rfstore_io_batch_{unit,keyspace}_count` describe the
  physical batch composition. A keyspace-free ordering barrier has no tenant
  sample, so these histograms do not account for every physical WAL byte.
- If `raft_to_io` dominates while proposal CPU is stable, inspect the existing
  Ready/store-wide signals and use profiling or request traces. This observer
  does not apportion shared Ready/apply CPU or prove which exact ks1 request was
  ahead of ks2. It also does not measure gRPC core queueing before handler entry,
  TiDB/client queueing, network transit, admission waits as separate stages, or
  every response delivery failure.

Default-off skips registry lookups, per-request observer allocation and CPU clock
reads; existing structs gain optional handles. Enabled requests allocate a wake
observer and physical-write state and read clocks per poll. Use a small allowlist
for reproduction and measure overhead before enabling broadly. Warm up selected
request types before comparing windows so first-use metric registration does not
dominate the comparison. With 16 tenants,
three types and all 22 duration stages observed, duration histograms alone can
produce 26,400 series (22 finite buckets, +Inf, sum, count), plus size and event
series. Series remain for the process lifetime. This change includes correctness
checks, not production overhead or noisy-neighbor benchmark results.

## Shared Peer Worker diagnostics

A nonempty `raftstore.io-worker-metrics-keyspaces` also enables
`rfstore_peer_worker_work_duration_seconds{worker,stage,kind,clock}`. This is a
Store-wide observer of **all** work on the shared main/aux workers, not an
attribution of CPU to the allowlisted tenants. Labels are bounded; no Region,
file or tenant identifier is exported. Empty configuration skips clocks and
metric-handle creation. Observations do not affect admission or scheduling.

`clock` is `wall`, `cpu` (current OS thread CPU), or `gap` (the nonnegative
wall-minus-CPU duration for the same visit). Loop scopes distinguish store
messages, auxiliary synchronization, idle receive, batch reception/ticks,
dispatch, peer inbox processing, transport flush, persistence preparation and
batch cleanup. `receive_idle` includes the intentional 10 ms receive timeout;
it is not evidence of a busy worker. Inner scopes distinguish inbox locking,
individual peer/store message kinds, shared Ready work, apply enqueue and
flush/compaction change-set preprocessing. Preprocessing starts after the
existing change-set decode; Ready includes that decode. Change-set generation
and preparation-result delivery are separately classified from ordinary client
commands, replication, persisted notifications and apply results.

Scopes are nested: do not sum parent and child CPU/wall totals or add/subtract
stage quantiles. A gap can include locks, blocking channels and OS descheduling.
Use matching Linux thread `schedstat` runnable wait and cgroup `cpu.stat`
throttling evidence to distinguish those causes. A high message count alone
does not establish expensive flush/compaction completion processing. Compare
visit counts, CPU/wall tails and sums in the same short window, with shared
Ready and loop tails, before attributing foreground channel delay.

Apply handoff additionally separates `stage="apply_submit"` into `prepare`
(message size/tracker preparation), `queue_lock` (pending-queue mutex acquisition
and enqueue, including unlock) and `spawn` (only visits that start a new apply
future). On Linux only, `rfstore_peer_worker_apply_submit_duration_seconds`
classifies the same visits by `switch_class`: `none`, `voluntary`, `involuntary`
or `mixed`. It samples calling-thread `getrusage(RUSAGE_THREAD)` at the synchronous
scope boundaries, never procfs on a request. These are Linux accounting classes,
not a complete classification of why a thread left the CPU. A runnable thread's
explicit `sched_yield` can increment the involuntary counter; that counter alone
does not establish automatic preemption. Use `sched_switch`, `sched_wakeup` and
syscall boundaries to distinguish explicit yield, blocking and a wakeup followed
by preemption. Mixed visits cannot be apportioned between their counters. These
flags are diagnostic evidence, not per-lock traces or a breakdown of wait time.
Unsupported/failed counter reads emit no classified observation, while wall/CPU
observations remain available. Clock and
counter boundary reads add small observer overhead; correlate matching visit
counts and short-window distributions, not individual sample quantiles.
