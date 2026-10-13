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
