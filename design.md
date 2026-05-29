# Memory-bounded RaftRouter raft-message queue

## Problem

`rfstore` routes peer messages through an internal MPSC queue from `RaftRouter` to the raft worker.
Today that queue is created as **unbounded** (`tikv_util::mpsc::unbounded`) in
`components/rfstore/src/store/store_fsm.rs` (`RaftBatchSystem::new`).
The router then enqueues every peer message with `peer_sender.send(...)` in
`components/rfstore/src/router.rs` (`RaftRouter::send`).

`PeerMsg::RaftMessage` carries `kvproto::raft_serverpb::RaftMessage`, which may contain many raft
entries with large `data` and `context` buffers. If the raft worker temporarily falls behind
(CPU pressure, IO stalls, lock contention, bursty network traffic), this unbounded queue can
accumulate an arbitrarily large amount of heap memory and can cause memory spikes and OOM.

This design bounds **only** the memory contributed by queued raft messages, while leaving other
peer/store messages unaffected.

## Goals / non-goals

Goals:

* Bound heap growth caused by queued raft messages in the RaftRouter -> raft worker queue.
* Keep the design simple and low-overhead; prefer a *loose* bound with a `check_interval` similar
  to `tikv_util::mpsc::loose_bounded`.
* Only account/bound `PeerMsg::RaftMessage` memory. All other message kinds are treated as
  unaccounted (0 bytes) and are never rejected by this limiter.

Non-goals:

* Strict/precise global memory bounding for *all* message types.
* Per-region fairness or prioritization.
* Backpressure to remote stores at the transport layer.
* Bounding memory held outside this queue (e.g. per-peer state, entry cache, apply queues).

## Background: current message flow

The relevant path in rfstore is:

```ascii
Incoming RaftMessage (network / internal)
        |
        v
components/rfstore/src/router.rs
  RaftStoreRouter::send_raft_msg
        |
        v
  RaftRouter::send -> peer_sender.send((region_id, Box<PeerMsg>))
        |
        v
components/rfstore/src/store/store_fsm.rs
  RaftBatchSystem::new creates peer_sender/peer_receiver via tikv_util::mpsc::unbounded
        |
        v
components/rfstore/src/store/peer_worker.rs
  RaftWorker::receive_msgs drains peer_receiver and batches messages
        |
        v
components/rfstore/src/store/peer_fsm.rs
  PeerMsgHandler::handle_msgs dispatches PeerMsg::RaftMessage -> on_raft_message
```

Notes:

* `PeerMsg::size()` in `components/rfstore/src/store/msg.rs` is used to bound *per-batch* work
  (`RaftWorker::receive_msgs` limits `batch_size` by `cfg.raft_worker_max_batch_size`). It does
  **not** bound the queue itself, and it uses `len()` (not capacity) and ignores entry context.
* When a peer is missing, `RaftWorker::append_msg` forwards `PeerMsg::RaftMessage` to the store FSM
  via `StoreMsg::RaftMessage`, and `StoreMsgHandler::on_raft_message` may keep a small
  `StoreMeta.pending_msgs` ring buffer (bounded by `PENDING_MSG_CAP`). The unbounded growth problem
  addressed here is the main router queue.

## Proposed solution

Introduce a new *loose memory bounded* channel in `tikv_util::mpsc` and use it for rfstore's
`peer_sender` queue. The channel supports two send modes:

* **Unaccounted send**: for all non-raft messages (bytes = 0). Always accepted (unless disconnected).
* **Accounted try-send**: for raft messages, with a caller-provided byte estimate. May return
  `TrySendError::Full` when the in-flight accounted bytes exceed a configured limit.

This keeps the memory limiter narrowly scoped to raft messages, while preserving existing
non-blocking behavior and avoiding surprises for other message kinds.

### 1) New channel: `loose_memory_bounded`

Location: `components/tikv_util/src/mpsc/mod.rs`.

API sketch:

```rust
pub fn loose_memory_bounded<T>(cap_bytes: usize)
  -> (LooseMemoryBoundedSender<T>, LooseMemoryBoundedReceiver<T>);

pub struct LooseMemoryBoundedSender<T> {
  // wraps the existing mpsc::Sender<Tracked<T>> implementation
}

impl<T> LooseMemoryBoundedSender<T> {
  pub fn send(&self, t: T) -> Result<(), SendError<T>>; // unaccounted

  pub fn force_send(&self, t: T) -> Result<(), SendError<T>>; // alias of send (unaccounted)

  pub fn try_send_accounted(&self, t: T, bytes: usize)
    -> Result<(), TrySendError<T>>;

  pub fn len(&self) -> usize;
  pub fn is_empty(&self) -> bool;

  /// Current total accounted bytes in the channel (approximate; relaxed atomics).
  pub fn inflight_bytes(&self) -> usize;

  /// The configured cap for accounted bytes.
  pub fn cap_bytes(&self) -> usize;

  pub fn close_sender(&self);
  pub fn is_sender_connected(&self) -> bool;
}

pub struct LooseMemoryBoundedReceiver<T> {
  // wraps the existing mpsc::Receiver<Tracked<T>> implementation
}

impl<T> LooseMemoryBoundedReceiver<T> {
  pub fn len(&self) -> usize;
  pub fn is_empty(&self) -> bool;

  pub fn recv(&self) -> Result<T, RecvError>;
  pub fn try_recv(&self) -> Result<T, TryRecvError>;
  pub fn recv_timeout(&self, timeout: Duration) -> Result<T, RecvTimeoutError>;

  pub fn inflight_bytes(&self) -> usize;
  pub fn cap_bytes(&self) -> usize;
}
```

Internal representation:

```rust
struct Tracked<T> {
  bytes: usize, // accounted bytes for this item, 0 means unaccounted
  msg: T,
}
```

The channel uses an underlying `mpsc::unbounded::<Tracked<T>>()` plus a shared
`Arc<AtomicUsize>` counter `inflight_bytes`.

* Sender path (accounted): increments `inflight_bytes` for `bytes > 0` and conditionally rejects
  the message when the counter is at/over `cap_bytes`.
* Receiver path: when a `Tracked<T>` is received, it decrements `inflight_bytes` by `bytes` and
  returns `msg`.

Notes:

* The counter tracks only bytes explicitly provided by callers via `try_send_accounted`.
  Unaccounted `send/force_send` always uses `bytes = 0`.
* `inflight_bytes` is decremented when the item is dequeued from the channel (i.e. on `recv`), not
  when the message is fully processed. This matches the goal of bounding queue backlog memory.
* `Relaxed` memory ordering is sufficient: the counter is used only for best-effort admission and
  observability, not for synchronization.
* `inflight_bytes` must never underflow. Sender-side rollback and receiver-side decrement should
  debug-assert that the previous value is >= `bytes` (and can defensively clamp to 0 if violated).

#### Admission algorithm and `check_interval`

The goal is to avoid an atomic load/compare on every send (similar spirit to the count-based
`LooseBoundedSender` which calls `len()` only once per interval).

* Each sender clone keeps a per-sender `tried_cnt: Cell<usize>`.
* A constant `CHECK_INTERVAL` (default 8), with a failpoint override
  `loose_memory_bounded_sender_check_interval` for tests.

For each `try_send_accounted(t, bytes)`:

1. If `cap_bytes == 0` or `bytes == 0`, bypass accounting and just `send` unaccounted.
2. Otherwise:
   * Increment `tried_cnt`.
   * Only when `tried_cnt >= CHECK_INTERVAL`, read `inflight_bytes` (Relaxed) and compare with
     `cap_bytes`.
     * If `inflight_bytes >= cap_bytes`, reject with `TrySendError::Full(t)` **unless** the channel
       is already disconnected, in which case return `TrySendError::Disconnected(t)`.
     * If accepted, reset `tried_cnt` to 1.
3. If accepted, increment `inflight_bytes += bytes` (fetch_add, Relaxed), then send `Tracked { msg:
   t, bytes }` via the underlying unbounded channel.
   * If the send fails due to disconnect, roll back the counter (fetch_sub, Relaxed) and return
     `TrySendError::Disconnected(t)`.

This is a *loose* bound:

* Between checks, additional raft messages can be admitted even if the counter has passed the cap.
* Overshoot is bounded by the same factors as count-based `loose_bounded`: each sender clone can
  admit up to `(CHECK_INTERVAL - 1)` additional accounted messages between checks. In rfstore, the
  per-message accounted bytes are typically bounded by `raft_max_size_per_msg` (default 1 MiB in
  `components/rfstore/src/store/config.rs`).

  Because `RaftRouter` is cloned widely across rfstore, the number of sender clones can be larger
  than the number of threads actively sending raft messages. The cap should be sized with this
  looseness in mind; the goal is to prevent unbounded growth and OOM, not to provide a tight cap.

### 2) Raft message byte estimation

Compute the byte estimate using the same algorithm as `PeerMsg::size()` in
`components/rfstore/src/store/msg.rs`: sum `entry.data.len()` over all entries in
`msg.get_message().get_entries()`.

To avoid duplicating this logic in multiple places, add a small helper in
`components/rfstore/src/store/msg.rs` (next to `PeerMsg::size()`), for example:

```rust
fn raft_entry_data_size(entries: &[eraftpb::Entry]) -> usize {
  let mut bytes = 0;
  for entry in entries {
    bytes += entry.data.len();
  }
  bytes
}
```

Use this helper from:

* `PeerMsg::size()` for the existing per-batch size accounting.
* `RaftRouter::send` for the queue memory limiter accounting.

Notes:

* This counts entry payload bytes only (matching the existing rfstore accounting). Snapshot-related
  bytes are intentionally ignored.
* For message types with no entries (heartbeats, votes, etc.), `bytes == 0`, so the enqueue path
  uses the unaccounted fast path and is never rejected by the limiter.

### 3) rfstore integration

The limiter is applied only to `PeerMsg::RaftMessage` enqueues into the raft worker queue.

#### Construction

Change `RaftBatchSystem::new` in `components/rfstore/src/store/store_fsm.rs`:

* Replace:
  * `let (peer_sender, peer_receiver) = tikv_util::mpsc::unbounded();`
* With:
  * `let (peer_sender, peer_receiver) = tikv_util::mpsc::loose_memory_bounded(cap_bytes);`

`cap_bytes` is derived from `cfg.notify_memory_limit.as_memory_size()` (see Configuration) and
converted to `usize`.

This updates the types carried through:

* `RaftRouter.peer_sender`
* `RaftBatchSystem.peer_receiver`
* `RaftWorker.receiver`
* `#[cfg(feature = "testexport")] RaftBatchSystem::replace_peer_receiver` signature

#### Sending behavior

Update `RaftRouter::send` in `components/rfstore/src/router.rs` to differentiate raft messages:

* For non-raft messages: keep using unaccounted `send` (never rejected by the limiter).
* For `PeerMsg::RaftMessage(msg)`:
  * Compute `bytes` using the algorithm above.
  * Call `peer_sender.try_send_accounted((region_id, Box::new(PeerMsg::RaftMessage(msg))), bytes)`.
  * On `Full`: drop the raft message and increment a drop counter (see Metrics).
  * On `Disconnected`: keep the current behavior (warn / ignore).

Implementation notes:

* Do **not** log per-message drops on the hot path. Use the counter for steady-state visibility.
  If a log is needed for rollout, it should be rate-limited (e.g. once per second) and include the
  cap and current inflight bytes.

This ensures:

* Only raft messages are backpressured/dropped.
* No blocking is introduced (important for paths that hold locks).

### 4) Configuration

Add a new rfstore config field in `components/rfstore/src/store/config.rs`:

* `notify_memory_limit: AbsoluteOrPercentSize` (default `10%`)

Semantics:

* `0` means disabled (equivalent to current behavior).
* When set to an absolute size (e.g. `512MB`), it bounds the total accounted bytes of queued raft
  messages in the router->worker queue to that many bytes.
* When set to a percent (e.g. `10%`), it is interpreted as a percent of the process memory limit
  (`SysQuota::memory_limit_in_bytes()`), using `AbsoluteOrPercentSize::as_memory_size()`.

This field should be `#[online_config(skip)]` initially (startup-only) to avoid introducing dynamic
reconfiguration complexity.

Validation (in `Config::validate`):

* Reject negative or non-finite percent values.
* Reject percent values greater than 100.

### 5) Metrics and observability

Add minimal observability in `components/rfstore/src/store/metrics.rs`:

* `rfstore_raft_router_raft_message_inflight_bytes` (gauge)
  * Mirrors the channel's `inflight_bytes` counter (accounted bytes only).
  * Updated by sampling `peer_receiver.inflight_bytes()` once per raft worker loop (or another
    low-frequency point), to avoid adding prometheus writes to the enqueue hot path.
  * When `notify_memory_limit` disables accounting (`cap_bytes == 0`), this stays at 0 by design.
* `rfstore_raft_router_raft_message_dropped_total` (counter)
  * Incremented when an accounted raft message is rejected due to `Full`.

Rationale: production rollouts need a way to validate (a) the limiter is active, (b) it is
effective at capping memory, and (c) whether drops are frequent.

### 6) Failure modes / behavior under pressure

* When the raft worker is slow and the inflight bytes exceed the cap, additional raft messages are
  dropped at enqueue time.
* Raft correctness is preserved because dropped raft messages (Append/Heartbeat/etc) are
  retransmitted by raft peers; throughput may temporarily degrade under sustained overload.
* Non-raft messages (ticks, apply results, significant messages, internal maintenance) are never
  rejected by this limiter, preventing deadlocks and preserving internal progress.

Additional notes:

* Heartbeats/votes typically carry no entries and therefore use the unaccounted path (`bytes == 0`),
  so they are not dropped by this limiter.
* The limiter bounds only queued message payload bytes. It does not prevent memory spikes from other
  sources (apply queues, entry cache, snapshots, etc.), consistent with the non-goals.

## Testing plan

Unit tests (tikv_util):

* Add tests next to `test_loose` in `components/tikv_util/src/mpsc/mod.rs`:
  * `try_send_accounted` rejects when cap is exceeded.
  * Receiver decrements inflight bytes on `recv`, `try_recv`, and `recv_timeout` when a message is
    actually received.
  * `bytes == 0` bypasses accounting and never rejects.
  * Disconnect path rolls back inflight bytes.
  * Failpoint override for `check_interval` works.
  * When disconnected, `try_send_accounted` returns `Disconnected` (never `Full`).

Integration tests (rfstore):

* Construct a `RaftBatchSystem` with a very small `notify_memory_limit` (and enable the
  `loose_memory_bounded_sender_check_interval` failpoint to force checking every send). Inject a
  burst of `PeerMsg::RaftMessage` with non-empty entries and assert:
  * `rfstore_raft_router_raft_message_dropped_total` increases.
  * `rfstore_raft_router_raft_message_inflight_bytes` stays within a small multiple of the cap.
  * Non-raft messages are still accepted and delivered.

Micro benchmark (tikv_util):

* Extend `components/tikv_util/benches/channel/bench_channel.rs` to compare:
  * baseline: `mpsc::unbounded()` + `Sender::send`.
  * new: `mpsc::loose_memory_bounded(large_cap_bytes)` + `LooseMemoryBoundedSender::try_send_accounted`.
* Use a single consumer thread and one producer thread (same as the existing benches), and keep
  the cap large enough that `Full` is never returned. Use a fixed non-zero `bytes` argument (e.g.
  64) to exercise the accounting fast path.
* Add an additional variant where `bytes == 0` to measure the wrapper overhead when accounting is
  bypassed.

## Rollout plan

1. Land the channel + wiring with `notify_memory_limit` defaulting to `10%` and with metrics present.
2. Validate in controlled environments and tune the cap based on observed `*_dropped_total` and
   latency/replication metrics. If drops are frequent, increase the cap or set it to `0` to
   disable.
3. After validation, adjust the default (percent or absolute) if necessary.
