# Tenant-aware StoreLimiter

This prototype changes who waits for the Store memory limiter. Under selective
pressure it throttles high-load keyspaces first, leaving lower-load keyspaces
outside that byte bucket. It combines the existing Store memory pressure curve
with sustained memtable-growth feedback, WAL-compaction feedback and either
small-write backend-ready latency or local Raft IO batch feedback. It uses
prepared write bytes for charging.
The [Chinese design](https://pingcap.feishu.cn/wiki/UYgowKQwGiQ87Ok7Q63cWeE8nOe)
describes the motivation and acceptance criteria. Performance claims require a
same-version workload comparison, with scheduler and Raft IO fairness enabled.

## Configuration

```toml
[storage.flow-control]
tenant-aware-mode = "legacy"
tenant-aware-burst-window = "20ms"
tenant-aware-backend-ready-latency-target = "5ms"
tenant-aware-backend-ready-rate-control-enabled = true
tenant-aware-raft-io-rate-control-enabled = false
tenant-aware-raft-io-high-jitter-multiplier = 3.0
tenant-aware-raft-io-min-anchor-rate-ratio = 0.70
tenant-aware-wal-rate-control-enabled = true
tenant-aware-metrics-keyspaces = []
```

`legacy` remains the default. `observe` computes classifications but still uses
the legacy bucket. `enforce` uses tenant selection and the managed byte bucket.
The mode, burst window, backend-ready latency target, Raft IO feedback parameters
and all three rate feedback switches are online configurable. Observe, enforce
and Raft IO rate feedback require enabled flow control and a positive Store soft
memory limit. Raft IO rate feedback also requires the startup settings
`raftstore.io-worker-batch-shadow = true` and
`raftstore.io-worker-keyspace-fairness = true`. The burst window accepts 1 ms
through 1 s and bounds accumulated positive credit. Legal command sizes stay
subject to the normal request limits.
The metrics allowlist accepts at most 128 distinct keyspaces. Classification
includes all tracked keyspaces, regardless of that allowlist.

An online burst change settles elapsed credit using the old window and current
accounting owner, then caps positive credit at the new capacity. Increasing the
window does not fill the bucket immediately; decreasing it never erases debt.
Mode, burst, latency target, Raft IO feedback parameters and feedback switches
in one update are validated before any mutation and applied under one controller
lock. The target accepts 1 ms through 1 s. Pending FIFO, issued receipts,
refunds and the ledger handoff remain intact.
The background worker recomputes its token deadline; the setter itself grants no
requests and runs no pressure feedback. Unmanaged Legacy/observe retain no
positive credit; a mode handoff still uses its existing accounting owner.
With no enabled StoreLimiter, the window may be configured without creating a
controller; non-legacy mode still requires an enabled StoreLimiter.

`tenant-aware-wal-rate-control-enabled = false` makes WAL pressure observation
only: epoch/ring observations continue, but WAL cuts and recovery actions stop,
its effective byte cap is infinite, and WAL headroom no longer blocks backend
recovery. Backend latency, memory and emergency conditions still apply. The
engine writer guard is unchanged. Toggling the switch invalidates old WAL
learning and backend healthy/bad windows; re-enabling learns from new pressure
and actual grants rather than restoring a stale cap. Cumulative counters,
pending requests and receipt ownership remain intact. If this removes the last
finite budget, old limited debt continues repayment at its previous limited
rate, capped at zero credit; unrestricted requests do not spend this debt-only
repayment balance.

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
memory budget, the independent WAL cap, and the selected latency cap described
below. Recovery in one domain cannot erase the other domains' finite caps.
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
the usual `H = 1` write-throttle boundary. The first cap is 95% of the larger
of the aggregate actual local grant rates over one second and five seconds.
The startup-normalized five-second rate must still exceed the existing Store
minimum before this first cap can be created; a thin burst cannot trigger it
earlier merely because its one-second rate exceeds the minimum.
The shorter window prevents idle history from diluting a newly arriving write
ramp into an artificially low initial cap. Lower demand is not evidence of
capacity: learning waits instead of creating a floor-sized cap that would later
constrain a larger workload. Startup uses the available history, with a minimum
one-second denominator for the five-second window. Offered work or SQL
completion throughput cannot seed this cap. Once a valid cap exists, the Store
minimum remains its lower bound.
The `wal_seed_short_rate_bytes`, `wal_seed_long_rate_bytes` and
`wal_seed_rate_bytes` controller-state gauges retain these two rates and the
selected seed before the 95% factor. They reset when WAL feedback is toggled or
its pressure source disappears; finite cuts and recovery do not reseed them.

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

## Backend-ready latency feedback

`tenant-aware-backend-ready-rate-control-enabled = false` leaves this feedback
in observation only. Enabling Raft IO rate feedback also makes backend-ready
feedback observation only, regardless of the backend switch. When effective
backend-ready control changes, its learned cap and recovery evidence are cleared.
The latency observations remain available with either control switch setting.

The scheduler starts a probe after flow-control permission immediately before
`async_write`. It finishes at the existing final `on_applied` callback entrance,
before lock cleanup and the future's notify/wake. The elapsed time includes
Raft queues, required-quorum progress, apply and possible CDC barriers; it is
neither pure local persist time nor the RPC time of an early response. A slow
noncritical follower is not necessarily visible through this signal.

Only foreground pessimistic lock, prewrite and commit writes with nonzero
prepared size at most 4 KiB train the controller. Larger foreground writes have
a separate diagnostic histogram and cannot bias the small-write threshold.
An independent fixed 64-slot ring of 100 ms buckets and at most 4096 live timed small
probes bounds storage. The callback takes only this publisher's short mutex; it
cannot acquire the policy lock, drive grants, settle bytes or retain an engine.
There is no request/Region map. Errors, callback drops, capacity overflow and
callbacks from an invalidated observation generation are unknown evidence,
separate from the existing unknown-byte-owner ledger. They never count as fast
successes. Pending probes remain visible until real completion/drop, including
after their start bucket is reused.

The feedback evaluates two seconds of closed completion buckets every two
seconds. A bad window needs at least 20 successes spread over ten 100 ms buckets,
at least ten slow buckets constituting half the occupied buckets, and at least
1% of successes above the target. Two consecutive bad windows permit a 20% cut.
A single 100 ms peak straddling two windows cannot meet that time coverage.
A probe still unfinished after at least two seconds is right-censored slow
evidence even without successful completions; the same two-observation rule
allows sustained stalled work to cut after roughly four to six seconds, subject
to available grant evidence and control scheduling. Missing completions alone
never establish health.

The first cap starts at 80% of recent **actual grants**, only above the existing
Store minimum and with fresh write demand. It does not require a previously
limited tenant: pure IO overload must be able to create a finite budget and let
the existing selection policy identify the largest contributor. Further cuts
start from the lower of this cap and the other domains' current budget, rather
than learning already throttled throughput as capacity. The positive Store
minimum remains a floor. Legacy does not run this feedback or change its rate;
Observe computes shadow feedback using actual legacy grants.

Recovery requires fresh, sufficient small-write samples: none above target and
at least 99% below 70% of target, no unknown observations and no overdue live
probe. Ten seconds of these healthy observations permit a 5% increase only while
this cap binds, limited demand is queued, memory is healthy and WAL reuse
headroom is at least three when WAL rate feedback is enabled and a source exists. Recovery does not require
a new compacted epoch. A new explicit slow sample or target-overdue probe during
this tentative increase withdraws only that increase at the normal 100 ms
control cadence; it need not wait for the stronger sustained-cut condition.
Consecutive failed probes back off by 20, 40, 80 and at most 160 seconds. Unknown
or idle observations hold the finite cap and prohibit further recovery; they
never stop token refill or clear the cap to infinity. A mode/target update
invalidates good/bad observation windows while retaining the cap, receipts,
pending work, virtual positions and debt.

`tikv_tenant_store_limiter_backend_ready_seconds{size="small"|"other"}` records
successful callback latency in every mode, including Legacy. The separate
`backend_observations_total` counter identifies eligible starts, excluded large
writes, ready callbacks and unknown outcomes. Store state exposes the target,
closed-window samples/slow buckets/unknown count, last-success age, pending
probe count/a lower bound on oldest age, byte cap/binding status, cuts, probes, rollbacks and
recovery-probe age/cooldown. Observation gauges remain live in Legacy; control
cap/action gauges still retain the last policy state while Legacy is inactive.
All are bounded Store-level fields without new tenant/Region cardinality.
Capacity-overflow probes retain a scalar live-unknown count until completion or
drop; the unknown gauge includes this count even after the start event's window
expires. It is then replaced by a windowed unknown outcome. Retired start buckets
publish only the fixed ring-span-minus-one-bucket age lower bound; finishing an
older retired probe cannot overstate the remaining probes' ages.

## Raft IO batch feedback

The batch observer times a physical Raft write batch from first task selection
to successful local persistence. It also measures the age of an unfinished batch
so that sustained stalls can be detected while completion samples are missing.
The Store learns a latency baseline from valid quiet windows and holds that
baseline during pressure. Cold, idle or invalid observations cannot establish
recovery. The batch observer collects measurements in every mode. In enforce
mode the controller also evaluates the candidate cap, which affects the managed
byte bucket only when the Raft IO rate switch is enabled. Global memory fallback
takes precedence.

The Store derives the high threshold from its healthy batch baseline `H` and
jitter `J`, which is the gap between a high healthy window and `H`.
The threshold is `max(2 × H, H + multiplier × J)`.
`tenant-aware-raft-io-high-jitter-multiplier` ranges from 1.25 to 4.0 inclusive.
Lowering it can detect sustained pressure earlier when jitter sets the threshold.

Three bad windows provide pressure evidence. The first rate cut also requires
five seconds of recent grants from the same dominant local tenant or the same
group of heavy writers. A Store can attribute pressure to two or three heavy
writers when they account for at least 80% of recent demand and grants, and
the largest remaining writer has less than half the demand of the smallest
heavy writer. The group must meet the Store minimum grant rate and a lighter
writer must remain active. This ties the cap to traffic the Store can control.
Once a group is throttled, continued demand from that group can support later
cuts even if its grant share falls. Changing the attributed group clears the
streaks and requires fresh grant history before another cut. The shared bucket
still uses the existing tenant selection policy. A cut reduces the current
grant or lower budget by 10%.
If the qualifying window's completed-batch P95 is at least twice the high
threshold, the cut is 20%. Both cuts need the same sustained evidence.
An earlier, still-finite WAL cap can leave an existing Raft IO cap inactive.
After active WAL protection clears, new sustained physical overload can cut
below that WAL cap. Active memory protection and fresh WAL cuts still veto
Raft IO decisions.

After the Raft IO cap binds, the controller can continue reducing the cap
while local writes still queue. It requires at least four of five consecutive
valid one-second windows, including the current one, with the batch worker at
least 95% busy and physical batch P95 above the recovery threshold. This
uses the same physical observations and gives a 10% cut. In-progress high
pressure takes precedence. This continuation cannot establish the first cap.

`tenant-aware-raft-io-min-anchor-rate-ratio` ranges from 0.10 to
1.0 inclusive. Each cut stops at the largest of the Store minimum, the actual
grant rate at the first cut times this ratio, and estimated bypass demand
divided by 0.9. A lower ratio allows deeper cuts while these other floors hold.
Changing the Raft IO rate switch resets its control history,
while the learned baseline and request accounting remain intact.

After ten healthy seconds, the controller can remove the cap if the queue is
empty and either the memory/WAL budget is already as low or offered demand is
below 90% of the Raft IO cap. Otherwise it probes a 5% increase when the Raft IO
cap is binding. Three new bad windows roll back the probe, with cuts spaced by
at least five seconds and another probe held back for 20 seconds.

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
`wal_rate_control_enabled` reports online intent; `wal_rate_limit_bytes` is
infinite while disabled. `backend_recovery_wal_gate_blocked` reports only the
WAL headroom recovery condition, not whether every other recovery condition is
healthy. `wal_rate_control_updated` counts actual switch changes.
`raft_io_rate_control_enabled` and `backend_ready_rate_control_enabled` report
the configured switches. `raft_io_rate_limit_bytes` and `raft_io_rate_binding`
show the applied Raft IO cap and whether it limits `B`. `backend_control_active`
shows whether backend-ready control is effective.
The Raft IO shadow gauges `moderate_qualified_windows` and `last_cut_moderate`
show recent qualifying windows and whether the last cut used them.
`local_cohort_size` reports the selected group size, with zero when the
controller is using single-tenant evidence or has no attribution.
`local_cohort_grant_share` and `local_cohort_grants_qualified` describe the
current candidate group's grant evidence.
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
membership, residency and time since the last wait. The
`oldest_pending_age_seconds` field measures the age of the current FIFO head;
it is zero for an empty queue and does not include admitted inflight writes.
The bounded
`tikv_tenant_store_limiter_exit_state{keyspace,state}` series identifies bypass,
fallback, residency/cooldown, memory growth, load, budget, eligibility, old-queue
draining or observation. Each tracked tenant has one active state; an untracked
allowlisted tenant has all states zero. These gauges refresh every 100 ms while
managed or observing. The last-wait age is diagnostic, not an exit prerequisite.

`tikv_tenant_store_limiter_wait_seconds` retains successful Store-only waits.
It excludes requests that expire or are cancelled before acquiring permission.
`tikv_tenant_store_limiter_acquire_seconds{outcome,keyspace}` additionally
records every completed acquisition or dropped acquisition future, with bounded
outcomes `granted`, `deadline`, `full` and `cancelled`. This measurement includes
Region eligibility and mode handoff, so it is not interchangeable with the
Store-only histogram. Its buckets cover the common 30-second request deadline.
Keyspace labels use the existing allowlist; other keyspaces share `other`.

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
WAL feedback covers local reuse/compaction pressure, Raft IO feedback covers
local physical writes, and callback-ready feedback indirectly observes the
required quorum. Each Store can use its local Raft IO signal to limit its own
foreground writers. Backend fairness cannot preempt an already formed persist
batch, and this limiter cannot guarantee victim bandwidth or latency when all
tenants must limit.
