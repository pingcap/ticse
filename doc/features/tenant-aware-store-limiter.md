# Tenant-aware StoreLimiter

This prototype changes who waits for the Store memory limiter. Under selective
pressure it throttles high-load keyspaces first, leaving lower-load keyspaces
outside that byte bucket. It combines the existing Store memory pressure curve
with sustained memtable-growth feedback and a separate WAL-compaction byte cap;
it does not implement the separate admission-control cost model.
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
The mode and burst window are online configurable. Observe and enforce require enabled flow
control and a positive Store soft memory limit. The burst window accepts 1 ms
through 1 s; it bounds accumulated positive credit, not legal command size.
The metrics allowlist accepts at most 128 distinct keyspaces. Classification
includes all tracked keyspaces, regardless of that allowlist.

An online burst change settles elapsed credit using the old window and current
accounting owner, then caps positive credit at the new capacity. Increasing the
window does not fill the bucket immediately; decreasing it never erases debt.
Mode and burst in one update are applied under one controller lock. Pending FIFO,
issued receipts, refunds, feedback clocks and the ledger handoff remain intact.
The background worker recomputes its token deadline; the setter itself grants no
requests and runs no pressure feedback. Unmanaged Legacy/observe retain no
positive credit; a mode handoff still uses its existing accounting owner.
With no enabled StoreLimiter, the window may be configured without creating a
controller; non-legacy mode still requires an enabled StoreLimiter.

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

With fresh observations, the memory-derived budget is the lower of the legacy
curve and an internal growth cap. The managed rate `B` is the lower of that
memory budget and the independent WAL cap described below. Memory recovery
cannot erase a finite WAL cap, and WAL recovery cannot override memory safety.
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

## WAL-compaction feedback

The rfengine observer supplies published current epoch `E`, compacted epoch `C`
and the opened engine's effective ring length `N`. The controller uses reuse
headroom `H = max(0, C + N - E)`, without converting compressed WAL bytes into
prepared write bytes. The observer retains two atomic counters, rather than the
engine or its file lock. Its samples are not atomic pairs; current progress can
lag an in-progress rotating write. They describe pressure, not overwrite safety
or engine liveness. The WAL writer's existing safety checks remain authoritative.

At `H <= 2`, the controller can start limiting high-load tenants one epoch before
the usual `H = 1` write-throttle boundary. The first cap is 95% of actual local
grants averaged over the last five seconds, but only when that observed grant
rate exceeds the existing Store minimum rate. Lower demand is not evidence of
capacity: learning waits instead of creating a floor-sized cap that would later
constrain a larger workload. Startup uses the available history, with a minimum
one-second denominator. Offered work or SQL completion throughput cannot seed
this cap. Once a valid cap exists, the Store minimum remains its lower bound.

Each changed epoch pair can lower an existing cap by 5%, starting from that cap.
Recent grants may already be restricted by the cap, so they do not become a new
capacity seed. Repeated reads of the same pair do not multiply the cap every
100 ms. At `H = 2`, compare compaction progress with epoch progress since the
previous observation of an epoch advance. Keep that pair on every epoch advance,
including at healthy headroom; C-only observations must not replace it. If C
covered the observed E advance, the rotation is steady and retains the cap.
Otherwise it can tighten by 5%. Comparing only to the previous poll would
repeatedly cut a healthy sequence where C advances first and E follows. At
`H <= 1`, each new pair may tighten again even when both advance: compaction has
not yet restored safe margin. Cuts retain the configured minimum rate.

Unchanged epochs can also remain near the writer guard for seconds. With a
finite WAL cap that is the smallest Store budget, limited requests observed
queued, and fresh Store pressure without an emergency or global fallback, two
seconds of successive eligible observations permit another 5% cut. This does
not prove uninterrupted token waiting between control visits. Actual cuts remain at least two
seconds apart on this path. Losing any condition resets the eligibility window;
idle demand, a tighter memory budget, and headroom two do not drive it. New epoch
pairs retain their immediate feedback and cannot cause two cuts in one control
visit. The interval bounds feedback frequency, not total reduction: sustained
pressure may continue lowering the cap to the existing Store minimum. Each cut
retains pending requests, receipts and debt, and restarts the recovery cooldown.

Recovery uses the control clock, independently of memory observation timestamps.
It requires `H >= 3` continuously for five seconds and real compaction progress
since the last cut. A new compacted epoch can undo one 5% cut, at most once per
second. A second recovery path avoids tying recovery to a future WAL rotation
when `max(0, E - C - 1) = 0`: all closed WALs have already been compacted. If a
limited tenant has queued requests, the controller may take the same bounded
recovery step on the clock without requiring another compacted epoch. This probe
is allowed only when the WAL cap is the binding budget, with no global fallback,
stale source or
current memory emergency. A tighter memory budget must not drive WAL probes.

New compaction credit permits at most one step per second. Without new compaction
progress, a clock probe waits five seconds after the last recovery of either
kind. A short caught-up interval must not reverse several earlier cuts before
the next rotation exposes pressure again. The cap remains finite, and pending
requests, receipts and debt retain
their original accounting. Reaching `H <= 2` stops probes immediately and resets
the five-second healthy window. If closed WALs remain pending, recovery still
requires new compaction progress. Removing the cap requires an additional
sustained low-demand condition: five seconds below half the cap, no pending or
inflight requests, and no debt or recent limited wait. A memory flush alone cannot
remove it.

The resulting `B` uses the existing contributor selection, `U/L` partition, FIFO,
byte virtual time, burst window and large-request debt. WAL pressure does not
force all tenants into the limited set or reserve a second bucket. Without an
rfengine source, the memory-only behavior remains unchanged. Observe mode only
computes this feedback; it does not change the legacy StoreLimiter's real rate.
No WAL guard, RegionLimiter, persistent format or admission cost model changes.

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
`burst_window_seconds` reports the effective Policy window and
`bucket_capacity_bytes` is the current limited rate times that window. Both are
published at initialization and when the window changes, even in idle Legacy;
capacity otherwise follows policy rate updates. `burst_window_updated` counts
only actual online window changes, not initialization or same-value updates.
Other Legacy policy gauges may still retain their last observed values.
WAL fields expose source availability, current/compacted epochs, effective ring
length, reuse headroom, the byte cap and its cut/recovery counts.
`wal_probe_recoveries` counts steps without new compaction progress, excluding
compaction-credit steps and idle cap removal. `wal_steady_rotations` counts
headroom-two epoch-advance observations retaining a finite cap because compaction
kept pace. Each observation counts once, including jumps over several epochs.
`wal_headroom_two_cuts` and `wal_low_headroom_cuts` split actual cap reductions by
their published headroom at the decision, not by measured writer sleeps.
`wal_low_headroom_time_cuts` is the subset of low-headroom reductions triggered
by sustained queued demand with unchanged epochs. These
remain pressure heuristics; rotation samples are not phase-independent capacity
or safety proofs. An unavailable
source is distinct from zero headroom. `wal_compaction` identifies a WAL cap that
currently limits `B`; a memory emergency retains its own reason. These epochs and
caps are local feedback observations, not per-tenant or physical-batch IO timings.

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
The new feedback covers local WAL reuse/compaction pressure; general disk or
follower congestion without that signal remains outside its scope. Backend
fairness cannot preempt an already formed persist batch, and this limiter cannot
guarantee victim bandwidth or latency when all tenants must limit.
