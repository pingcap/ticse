# Improve performance of `loose_memory_bounded` channel

## Context

The microbench in `components/tikv_util/benches/channel/bench_channel.rs` shows the accounted
variant is noticeably slower than the plain unbounded channel in a multi-producer scenario.

Current implementation (see `components/tikv_util/src/mpsc/mod.rs`):

- `LooseMemoryBoundedSender::try_send_accounted` charges bytes via sharded `sent_bytes[32]`.
- `LooseMemoryBoundedReceiver` refunds bytes via a single `released_bytes` counter.
- Every `CHECK_INTERVAL` (= 8) sends *per sender handle*, the sender recomputes inflight bytes by
   scanning all 32 shards (`inflight_bytes_u64`).
- When `inflight >= cap_bytes`, `try_send_accounted` returns `TrySendError::Full` (or
  `Disconnected`).

### Production semantics that matter

The primary production admission point is the raftstore peer message queue:

- Creation: `components/rfstore/src/store/store_fsm.rs` uses
  `tikv_util::mpsc::loose_memory_bounded(cap_bytes)` where `cap_bytes` comes from
  `notify_memory_limit`.
- Accounted send: `components/rfstore/src/router.rs` accounts *only*
  `PeerMsg::RaftMessage` via `try_send_accounted((region_id, PeerMsg::RaftMessage), bytes)`.
  `bytes` is `raft_entry_data_size(entries)` (payload-only; see
  `components/rfstore/src/store/msg.rs`).
- On `Full`, raft messages are **dropped** and a metric is incremented.

So the accounting path must keep steady-state overhead low, and must not become overly
conservative (premature `Full`) due to stranded credits, otherwise it would increase raft message
drops under load.

### Clone pattern in hot paths

On the gRPC inbound raft message path, the router handle is cloned **per RPC stream**, not per
message:

- `components/cloud_server/src/service/kv.rs`: both `raft` and `batch_raft` do
  `let ch = self.ch.clone();` once and reuse it to call `ch.send_raft_msg(msg)` for messages in the
  stream.

This is important for designs that rely on handle-local state: handle-local caches can still
amortize well within a stream.

## Problem statement

The current design pays steady-state accounting cost even when the channel is never full:

- Per message: extra atomic RMWs (`tried_cnt.fetch_add`, `record_sent.fetch_add`,
  `released_bytes.fetch_add` on recv).
- Periodically: a 32-shard scan on the send fast path.

In multi-producer scenarios, this overhead is large enough to show up as a noticeable slowdown vs
the unbounded channel benchmark even when `cap_bytes` is set high enough that `Full` never triggers.

## Goals and non-goals

### Goals

- Reduce steady-state overhead of accounted send/recv when far from capacity.
- Preserve the user-visible behavior of `try_send_accounted`:
  - returns `Full` only when near/over the cap,
  - returns `Disconnected` on disconnect,
  - preserves `bytes==0 || cap==0` bypass behavior.
- Avoid introducing a new global hot cacheline updated on every message (or at least make it
  batched).
- Be robust to cloning and dropping sender handles.

### Non-goals

- Changing raftstore semantics (dropping behavior, message types accounted).
- Making `inflight_bytes()` exact at all times (it is already documented and used as approximate).

## Proposed design (recommended): global byte budget + local caches

Replace “sharded sent counters + released counter + periodic scan” with an explicit
*byte budget* model:

### High-level idea

- Maintain a **single global budget** representing the remaining available bytes under `cap_bytes`.
- Each sender handle maintains **handle-local credits** (a small byte allowance acquired from the
  global budget).
- The receiver maintains a **local refund accumulator**, flushing refunds back to the global
  budget in chunks.

This makes the common path O(1) without scans, and reduces global atomic operations from “per
message” to “per chunk”.

The design is intentionally conservative about complexity: it reuses the existing
`LooseMemoryBoundedSender` / `LooseMemoryBoundedReceiver` API surface and keeps the accounting
approximate (as today), while moving almost all contention and cacheline traffic off the steady
state hot path.

### Data model sketch

Shared state (`Arc`):

- `cap_bytes: u64`.
- `remaining_bytes: AtomicU64` (use `CachePadded`).
  - Initialized to `cap_bytes`.
  - Never allowed to underflow. Admission is based on a CAS loop that subtracts only when there is
    sufficient remaining budget.
- Refund paths must never let it exceed `cap_bytes` (debug-assert in dev; saturate to
  `cap_bytes` defensively in release).

Channel construction parameter:

- `preferred_chunk_size: u64`.
  - Controls the target batch size for sender credit refills and receiver refund flushes.
  - Semantics: treat it as a preferred/maximum batch size (a target), not a strict quantum.
    - Large messages should still reserve/refund `bytes` when `bytes > preferred_chunk_size`.
    - Near the cap, the implementation may reserve/refund less than `preferred_chunk_size` to
      preserve near-cap behavior.

Default `preferred_chunk_size`:

- Keep the production default conservative to avoid stranded credits dominating the cap under many
  concurrent sender clones.
- A safe starting point is to bound the total "worst-case stranded" budget:

  - If the system expects up to `N` concurrent long-lived sender handles, then keeping
    `preferred_chunk_size <= cap_bytes / (4 * N)` ensures even worst-case stranded credits consume
    at most ~25% of the cap.
  - In the absence of a reliable `N`, use a small fixed value (e.g. 4KiB or 16KiB) and rely on the
    near-cap reservation rule (`chunk = bytes`) plus `Drop` refunds to keep the system stable.

This document intentionally leaves the exact default as a tuning knob to validate with production
workloads, but the implementation should start with a small fixed default and only increase it
after demonstrating that sender clone counts are bounded in practice.

Handle-local sender state (per `LooseMemoryBoundedSender` clone):

- `local_credit: AtomicU64` (use `CachePadded`).
  - The sender API takes `&self` and `LooseMemoryBoundedSender` is used in contexts that clone a
    `RaftRouter` from a `Sync` closure during apply-pool initialization
    (`components/rfstore/src/store/store_fsm.rs`). Therefore, sender-local state must remain
    thread-safe even if the common usage is “clone per stream/task”.
  - This is still much cheaper than today because the atomic is per-sender-handle and is not a
    contended shared cacheline across producers.

Receiver state (single owner):

- `local_refund: u64` (plain integer) accumulated on the receiver thread.
  - Implementation detail: store it in a `Cell<u64>` (or switch receiver methods to `&mut self`) so
    refund accumulation stays non-atomic on the hot receive path.

### Send fast path

For `try_send_accounted(t, bytes)`:

 1. Preserve bypass: if `cap_bytes == 0 || bytes == 0`, do an unaccounted send.

 2. Fast path: try to consume `bytes` from `local_credit`.
    - This is an atomic on a per-handle cacheline (not globally contended).
    - Use a CAS loop so concurrent sends through the same sender handle cannot underflow.

 3. Slow path (refill): reserve more credit from the global `remaining_bytes` into this sender's
    `local_credit`.
    - Reservation uses a CAS loop: subtract `chunk` from `remaining_bytes` only when the current
      snapshot `remaining >= chunk`.
    - Choosing `chunk`:
      - Preferred case: if `remaining >= preferred_chunk_size` and `bytes <= preferred_chunk_size`,
        reserve `preferred_chunk_size`.
      - Near cap: if `remaining < preferred_chunk_size` but `remaining >= bytes`, reserve `bytes`.
      - Large message: if `bytes > preferred_chunk_size`, reserve `bytes`.
      - Otherwise: insufficient budget for `bytes`.
    - Error priority when insufficient budget:
      - If the underlying channel is disconnected, return `TrySendError::Disconnected(t)`.
      - Otherwise return `TrySendError::Full(t)`.

 4. Enqueue after credits are consumed.
    - If enqueue fails due to disconnect, undo **only the local consumption**:
      `local_credit += bytes`.
      - Do not modify `remaining_bytes` here, because the credit was already reserved from the
        global budget. Returning unused reserved credit to the global budget is handled by sender
        `Drop`.

### Receive fast path

For each dequeued message with `bytes`:

 1. Add `bytes` to `local_refund`.

 2. If `local_refund >= flush_threshold`, flush it:
    - Add `local_refund` back to `remaining_bytes`, then reset `local_refund = 0`.

Where `flush_threshold` is normally `preferred_chunk_size`, with a more aggressive threshold
when near the cap (see guard band below).

Additional flush rule (avoids conservative `Full` under pressure):

- If `remaining_bytes` is below a guard band (see below), flush more aggressively (e.g. flush on
  every receive, or use a much smaller effective flush threshold).

Guard band rationale:

- In this budget model, `remaining_bytes` measures *unreserved* budget. It can be temporarily low
  even when the receiver is actively draining, because sender-local credits and receiver-local
  refunds are not immediately returned to the global atomic.
- When `remaining_bytes` is low, a sender that needs to reserve `bytes` is more likely to hit the
  slow path and return `Full`.
- Aggressively flushing receiver refunds when `remaining_bytes` is low improves convergence and
  reduces the chance of premature `Full` at high load.

Guard band definition (concrete):

- Define `low_watermark = min(cap_bytes / 16, preferred_chunk_size * 2)`.
- If `remaining_bytes <= low_watermark`, set `flush_threshold = 1` (flush on every accounted
  receive). Otherwise `flush_threshold = preferred_chunk_size`.

This keeps the receiver hot path non-atomic in the common case, but provides a deterministic,
simple mechanism to converge the global budget quickly when it is most needed.

### Chunk sizing policy (simplified)

Chunk sizes are a tradeoff:

- Too small: revert to “atomic per message”.
- Too large: credits can be stranded in short-lived sender handles, causing premature `Full` and
  higher raft message drop rates.

This design makes the primary tuning parameter explicit: `preferred_chunk_size` is supplied at
channel construction time.

API/migration note:

- Change the existing API `loose_memory_bounded(cap_bytes)` to `loose_memory_bounded(cap_bytes, preferred_chunk_size)`, and update all call sites.

Implementation rules:

- Let `headroom = remaining_bytes.load(Relaxed)` on the slow path only.
- Choose `chunk` to reserve:
  - If `headroom >= preferred_chunk_size` and `bytes <= preferred_chunk_size`: reserve `preferred_chunk_size`.
  - Else if `headroom >= bytes`: reserve `bytes`.
  - Else: return `Full` (or `Disconnected` if not connected).

Error priority:

- When failing admission due to insufficient budget, prefer reporting `Disconnected` if the
  underlying channel is already disconnected (matches existing tests and behavior).

Review note:

- `preferred_chunk_size` should be treated as a preferred/maximum batch size (a target), not a
  strict quantum. This keeps near-cap behavior correct and avoids pathological stalls with mixed
  message sizes.

### Clone / drop semantics

Credits are *reserved capacity*, so they must not be duplicated.

- On `Clone`: new sender handle starts with **zero** `local_credit` (heuristic fields may be copied
  if still needed, but not reserved credit).
- On `Drop`: any remaining `local_credit` must be **returned** to `remaining_bytes`.

Drop details:

- Return credits with `remaining_bytes.fetch_add(credit)` (or CAS + saturating clamp to
  `cap_bytes`).

Correctness note (overflow handling):

- Even with perfect logic, `remaining_bytes` can temporarily exceed `cap_bytes` due to concurrent
  `Drop` and receiver flushes racing (or due to multiple senders returning credit while the
  receiver concurrently flushes already-refunded bytes).
- To keep the shared state robust, every path that adds back to `remaining_bytes` must clamp to
  `cap_bytes` (debug-assert in debug builds; saturate in release).

Receiver drop details:

- If `local_refund != 0`, flush it back to `remaining_bytes` before dropping the receiver to avoid
  permanently withholding budget.

This is required for robustness if the router is cloned per stream/task.

### Observability (`inflight_bytes`)

With a budget model, `inflight` can be derived approximately as:

`inflight_bytes ~= cap_bytes - remaining_bytes`.

Note this measures **reserved bytes**, which includes:

- queued accounted messages,
- sender-local remaining credits,
- receiver-local unflushed refunds.

If accurate metrics are needed, flush receiver refunds before reading.

Compatibility note:

- The existing `inflight_bytes()` is already approximate and is used for observability/metrics
  (e.g. `components/rfstore/src/store/peer_worker.rs` exports
  `RAFT_ROUTER_RAFT_MESSAGE_INFLIGHT_BYTES`). Under the budget model it remains approximate, but
  its meaning shifts from "sent - released" to "reserved".
- The user-visible behavior of `try_send_accounted` (bypass, Full vs Disconnected priority) is
  preserved.

## Alternative / phased options

### Option A (smaller step): remove the 32-shard scan first

Replace the scan-based inflight recomputation with a single global `inflight_bytes` counter:

- `send`: `fetch_add(bytes)`
- `recv`: `fetch_sub(bytes)`
- admission check reads `inflight_bytes` (O(1))

This eliminates O(32) scans, but still pays per-message atomic RMWs and introduces a potentially
hot cacheline.

### Option B: keep sharded sent accounting but reduce scan frequency by bytes

Instead of “check every N messages”, check only after “N bytes of unvalidated sends” per sender.
This reduces scan rate when messages are small and keeps behavior similar when messages are big.

This is incremental, but does not address per-message `record_sent`/`record_released` overhead.

## Correctness considerations

- Admission must not allow unbounded oversubscription.
  - The budget model enforces this if `remaining_bytes` never underflows (CAS discipline).
- Handle disconnect rollback correctly.
  - If enqueue fails after consuming credits, restore local credit (`local_credit += bytes`).
  - Returning **unused** reserved credits to the global budget is done on sender `Drop` only.
- Keep bypass behavior identical (`cap==0 || bytes==0`).
- Avoid “stranded credits” in dropped/cloned handles.
  - Mandatory refund on `Drop`.

Additional edge conditions to handle explicitly:

- `bytes > cap_bytes`:
  - Current implementation can admit some oversize sends due to the loose check interval.
  - With the budget model, if `bytes > cap_bytes`, the sender cannot ever reserve enough budget.
    In this case, return `Full` (or `Disconnected`) deterministically.
  - This matches the documented "returns Full only when near/over the cap" behavior, and avoids
    surprising large-message bypass.

- Sender handle shared across threads:
  - `try_send_accounted` takes `&self` and is used in `Send + Sync` contexts.
  - The `local_credit` accounting must be thread-safe and must not allow underflow when multiple
    threads call `try_send_accounted` concurrently on the same handle.

- Receiver flush and shutdown:
  - Ensure receiver flushes any pending `local_refund` on drop, so budget is not permanently held
    if the receiver is dropped while messages remain queued/unprocessed.

## Validation plan

1. Microbench:
   - `bench_util_channel_multi_producer`
   - `bench_util_loose_memory_accounted_multi_producer`
   - Add a new near-cap benchmark variant (cap just above steady inflight) to validate `Full`
     behavior and measure overhead when frequently grazing cap.
   - Add a slow-path-focused benchmark variant by passing a small `preferred_chunk_size` (e.g.
     `preferred_chunk_size = BYTES_PER_MSG * 32`) to force the refill path regularly.
2. Unit tests:
    - Keep existing tests in `components/tikv_util/src/mpsc/mod.rs` and extend them to cover the
      new failure modes:
      - disconnect rollback still returns inflight to 0.
      - inflight converges to 0 after draining and dropping all senders.
      - `Disconnected` priority over `Full` remains (see `test_loose_memory_bounded_disconnected_beats_full`).
      - oversize message (`bytes > cap_bytes`) returns `Full`/`Disconnected` deterministically.
    - The existing failpoint `loose_memory_bounded_sender_check_interval` is currently tied to the
      shard-scan admission check. Under the budget model, either:
      - repurpose it to force `preferred_chunk_size = 1` and `flush_threshold = 1` (maximizing slow
        paths for testing), or
      - delete the failpoint and adjust tests to use deterministic budget behavior.
      The preference is to repurpose it to avoid breaking downstream failpoint-based tests.
3. Production sanity:
    - Confirm `PeerMsg::RaftMessage` drop metric does not increase at low load.
    - Confirm `notify_memory_limit` default (`AbsoluteOrPercentSize::Percent(10.0)` in
      `components/rfstore/src/store/config.rs`) behaves sensibly with the chosen default
      `preferred_chunk_size`.
    - Validate that the default `preferred_chunk_size` is conservative under many sender clones
      (e.g. many concurrent gRPC streams) so stranded credits do not materially increase premature
      `Full`.

## Risks / tradeoffs

- **Premature `Full` due to stranded credits**: mitigated by small chunks near cap and refund on
  `Drop`.
- **Large-message fairness**: ensure `bytes > chunk` is handled directly.
- **Thread-safety vs speed**: sender-local credit must remain thread-safe because sender handles
  can be cloned from `Sync` contexts (see `components/rfstore/src/store/store_fsm.rs`). Using a
  per-handle `AtomicU64` keeps this safe while avoiding shared-cacheline contention.
- **Complexity**: budget model is more involved than “two counters”, but avoids both scans and
  per-message shared-state RMWs.

Additional tradeoff to call out explicitly:

- Compared to the current loose scan-based approach, the budget model bounds global oversubscription
  (reserved bytes never exceed `cap_bytes`) but can be *more conservative* when credits/refunds are
  temporarily stranded. This is an acceptable tradeoff as long as:
  - receiver flush guard band avoids prolonged low `remaining_bytes` while draining, and
  - `preferred_chunk_size` is chosen conservatively for expected sender clone counts.

## Summary

The dominant steady-state overhead today is (a) per-message shared-cacheline atomic accounting and
(b) periodic 32-shard scans. The recommended design replaces scan-based accounting with an explicit
global byte budget and handle-local credit/refund caches. This removes shard scans entirely and
makes the **global** atomic budget updates amortized per chunk (while keeping sender-local credit
updates thread-safe). The design must be clone- and drop-safe (refund unused credits), because
router handles are cloned per stream/task in the networking stack.
