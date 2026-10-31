# Tenant-aware StoreLimiter

This prototype changes who waits for the Store memory limiter. Under selective
pressure it throttles high-load keyspaces first, leaving lower-load keyspaces
outside that byte bucket. It combines the existing Store memory pressure curve
with feedback from sustained memtable growth; it does not implement the separate
admission-control cost model.
The [Chinese design](https://pingcap.feishu.cn/wiki/UYgowKQwGiQ87Ok7Q63cWeE8nOe)
describes the motivation and acceptance criteria. Performance claims require a
same-version workload comparison, with scheduler and Raft IO fairness enabled.

## Configuration

```toml
[storage.flow-control]
tenant-aware-mode = "legacy"
tenant-aware-burst-window = "20ms"
tenant-aware-metrics-keyspaces = []
```

`legacy` remains the default. `observe` computes classifications but still uses
the legacy bucket. `enforce` uses tenant selection and the managed byte bucket.
Only the mode is online configurable. Observe and enforce require enabled flow
control and a positive Store soft memory limit. The burst window accepts 1 ms
through 1 s; it bounds accumulated positive credit, not legal command size.
The metrics allowlist accepts at most 128 distinct keyspaces. Classification
includes all tracked keyspaces, regardless of that allowlist.

## Request and accounting contract

Requests still wait after latch acquisition, snapshot and MVCC preparation, and
before `async_write`. Waiting suspends the future, but retains its latch and
prepared write data. The prepared write size is the existing byte charge.
The snapshot supplies the keyspace when available.

RegionLimiter keeps its existing pressure curve and charges. Legacy Store and
Region delays overlap. In enforce mode, the Region delay must finish before
enqueueing for a managed Store grant: a blocked Region cannot reserve the
managed Store bucket. There are no additional per-Region request queues.

Every Store grant has one request-owned receipt. Cancellation before submission
refunds that receipt once, including cancellation after selection but before the
request receives its receipt. A known final result retires its outstanding count.
Managed bytes stay charged after submission, even for a final failed result;
legacy Store and Region charges retain their existing failed-result refunds.
An unknown result after submission neither refunds nor retires the Store receipt.
Like the scheduler's retained latch for an unknown write, it blocks ledger
handoff until process restart; a client cancellation cannot prove non-execution.

Two bucket implementations exist for compatibility, but never serve new requests
concurrently. Switching between legacy/observe and enforce first stops new grants
on the target ledger and drains the old one. Outstanding legacy receipts and any
remaining legacy debt must retire, including debt extended by a rate decrease.
Managed queues, receipts and large-request debt must also drain before returning
to legacy. Repeated mode changes retain the original accounting owner and cannot
erase debt or copy a charge into both ledgers. Waiting handoffs honor deadlines
and bounded pending bytes.

## Pressure source and tenant selection

The engine publishes live Store memtable bytes, soft/hard limits, the resulting
legacy rate, process-memory pressure and the observation timestamp together.
A dedicated live-memtable scan refreshes this source every second while needed;
the controller evaluates classification every 100 ms. Token service wakes sooner
when queued work can run, independently of the classification interval.
Both sampling paths retain the scan's start time. Older samples cannot overwrite
newer ones, and the pressure snapshot and legacy bucket rate publish together.
The policy preserves each source timestamp exactly across clock domains; repeated
polls of one observation cannot repeat a growth adjustment. Signal age remains a
separate freshness check. Legacy mode stops the additional scan and classification.

Tenant load uses **`write_bytes_proxy`**: recent prepared bytes offered/granted,
plus queued demand. It is not actual per-keyspace memtable allocation/reclamation,
compressed L0 growth, Raft bytes or disk bandwidth. There is no calibrated
conversion coefficient. Store usage is a real memory observation, while tenant
attribution is explicitly a proxy; those two measurements must not be confused.

With fresh observations, the managed rate `B` is the lower of the legacy curve
and an internal growth cap.
Sustained growth above the soft memory limit, with shrinking headroom, lowers this
cap using recent local grants as its starting point. Each sufficiently spaced new
sample can lower it once, with the existing minimum rate as a floor. This can
reduce actual grants while the legacy curve still exceeds offered demand. A
single allocation jump or repeated reads of one sample do not cause repeated
cuts. The cap is a feedback target, not an estimate of memtable bytes per grant.

After a fresh, healthy window below the soft limit, the learned cap rises gradually.
Ongoing demand near the cap keeps recovery bounded; clearing it requires sustained
low demand without queued work or debt. A flush does not immediately erase the
learned cap. Hard-limit, process-memory and freshness protection remain independent
of this recovery and can override selective tenant limiting.

With finite `B`, the controller adds the largest contributors to the limited set,
treating similarly loaded tenants together. It estimates bypass traffic `U` as
the larger of the current bypass set's aggregate 1 s and 5 s grant rates.
The limited set shares `L = max(0, B - U)`. Membership and this calculation change
together. Limited requests retain FIFO within each keyspace; byte virtual time
selects between eligible keyspaces. Unrestricted grants are still accounted.

Positive bucket credit is capped at `L × burst-window`. A legal request larger
than this capacity can proceed only with nonnegative balance and positive `L`;
its full size becomes debt. No second large request borrows before debt is repaid.
Rate reductions and membership changes do not clear debt.

Limited tenants remain for at least 10 s. With no global fallback or growing
memory pressure, low-demand tenants may start concurrent exit trials if their
combined reserved demand fits within `0.9 × B`. Demand includes recent offered
and granted bytes, pending bytes and outstanding bytes. Shared debt, a previous
short wait and an unfinished old receipt do not themselves prevent an exit trial.

A trial first reserves its demand floor in `U`. Previously queued requests still
receive limited grants in FIFO order; after that queue drains, new requests may
bypass and a 5 s observation period begins. Old receipts retain their charges and
shared debt is unchanged. Parallel trials reserve their aggregate demand before
opening bypass, preventing each trial from spending the same spare capacity.
Rising tenant demand or unsafe total bypass load can cancel a trial; renewed
global pressure cancels all trials. A failed trial rejoins with a retry cooldown.
Unrelated Store memory growth alone is not proof that one trial tenant caused it.

Hard-limit pressure, process-memory pressure, a source older than 3 s, insufficient
projected memory headroom or metadata exhaustion trigger all-tenant limiting.
Stale observations use a conservative finite rate. Recovery requires a healthy
memory window; the finite rate then grows gradually, and unlimited operation is
restored only after pending work and debt drain. This is feedback protection,
not a hard memory reservation or an OOM guarantee.

## Bounds, observability and limitations

Policy metadata is capped at 4096 keyspaces. Pending request counts and bytes are
bounded globally and per tenant; excess requests receive scheduler-busy errors.
Idle entries are reclaimed only when they have no outstanding work or debt.
Store metrics expose pressure age, memory limits, source rate, learned growth cap,
observed memory growth, `B/U/L`, balance, pending and inflight work, membership and
handoff state. `global_fallback` includes the protection hold; `emergency_active`
separately reports a currently unsafe observation, and `fallback_hold_seconds`
shows remaining hold time. These fields distinguish persistent pressure from
conservative recovery. `growth_cuts` counts reductions of the learned cap.

Allowlisted tenant metrics include pending and inflight bytes/requests, demand,
membership, residency and time since the last wait. The bounded
`tikv_tenant_store_limiter_exit_state{keyspace,state}` series identifies bypass,
fallback, residency/cooldown, memory growth, load, budget, eligibility, old-queue
draining or observation. Each tracked tenant has one active state; an untracked
allowlisted tenant has all states zero. These gauges refresh every 100 ms while
managed or observing. The last-wait age is diagnostic, not an exit prerequisite.

Byte counters distinguish offered,
granted, completed, refunded, retained and unknown work. Managed grants are
counted when selected, before the future resumes. Legacy bucket reservations
and their refunds use separate `legacy_reserved` / `legacy_refunded` events;
`granted` is counted after the legacy delay finishes. Grant rates are not
completion throughput, and metric allowlists do not narrow enforcement. Policy
gauges are meaningful while managed or observing; legacy mode stops shadow
classification and may retain the last policy values.
The existing `tikv_scheduler_write_flow` gauge measures legacy bucket traffic;
use the new `granted` byte counter for enforce-mode grant rates.

The controller only covers local foreground writes through this control point.
It cannot directly throttle replicated follower traffic, background work or writes
already admitted downstream. RegionLimiter may still delay victims independently.
When memory is healthy, IO-only congestion does not activate a new IO feedback
loop. Backend fairness cannot preempt an already formed persist batch, and this
limiter cannot guarantee victim bandwidth or latency when all tenants must limit.
