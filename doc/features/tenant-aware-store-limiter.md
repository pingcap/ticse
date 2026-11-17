# Tenant-aware StoreLimiter

This prototype changes who waits for the Store memory limiter. Under selective
pressure it throttles high-load keyspaces first, leaving lower-load keyspaces
outside that byte bucket. It combines the existing Store memory pressure curve
with sustained memtable-growth feedback and local physical Raft IO batch
feedback. It uses
prepared write bytes for charging.
The [Chinese design](https://pingcap.feishu.cn/wiki/UYgowKQwGiQ87Ok7Q63cWeE8nOe)
describes the motivation and acceptance criteria. Performance claims require a
same-version workload comparison, with scheduler and Raft IO fairness enabled.

## Configuration

```toml
[storage.flow-control]
tenant-aware-mode = "legacy"
tenant-aware-burst-window = "10ms"
tenant-aware-raft-io-rate-control-enabled = false
tenant-aware-raft-io-min-anchor-rate-ratio = 0.70
```

`legacy` remains the default. `observe` computes classifications but still uses
the legacy bucket. `enforce` uses tenant selection and the managed byte bucket.
The mode, burst window and Raft IO feedback parameters are online configurable. Observe, enforce
and Raft IO rate feedback require enabled flow control and a positive Store soft
memory limit. Raft IO rate feedback also requires the startup settings
`raftstore.io-worker-batch-shadow = true` and
`raftstore.io-worker-keyspace-fairness = true`. The burst window accepts 1 ms
through 1 s and bounds accumulated positive credit. Legal command sizes stay
subject to the normal request limits.
Metrics automatically retain detail for up to 128 active keyspaces per Store.
After five minutes without request activity, pending acquisitions or in-flight
receipts, a tenant's metric series are removed and its slot becomes reusable.
Cleanup runs at most once per 30 seconds, including when traffic is idle.
Active tenants are never evicted to admit another label. When all slots are
occupied, other tenants share the `other` byte counters and wait histograms;
per-tenant policy gauges are only exported for registered tenants.
This bounds live exported series, not the historical keyspace count retained by
Prometheus. A returning tenant starts new counters after its series were removed.
Classification and enforcement still include every tenant. Remove the retired
`tenant-aware-metrics-keyspaces` key from deployment configurations.

An online burst change settles elapsed credit using the old window and current
accounting owner, then caps positive credit at the new capacity. Increasing the
window does not fill the bucket immediately; decreasing it never erases debt.
Mode, burst and Raft IO feedback parameters in one update are validated before
any mutation and applied under one controller lock. Pending FIFO, issued receipts,
refunds and the ledger handoff remain intact.
The background worker recomputes its token deadline; the setter itself grants no
requests and runs no pressure feedback. Unmanaged Legacy/observe retain no
positive credit; a mode handoff still uses its existing accounting owner.
With no enabled StoreLimiter, the window may be configured without creating a
controller; non-legacy mode still requires an enabled StoreLimiter.

The former `tenant-aware-wal-rate-control-enabled` setting is a deprecated
no-op retained for reading older configuration files. A true value emits a
one-time warning; it cannot install a WAL rate. Online updates of this retired
setting are rejected. It is no longer included in the configuration template.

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
request receives its receipt. A terminal `WriteEvent::Finished` retires the
receipt. A terminal `Undetermined` keeps both Store and Region charges because
the write may have taken effect. A known failure after submission refunds legacy
Store and Region charges and keeps managed Store bytes charged. When a submitted
stream closes without a terminal event, the outstanding receipt and scheduler
latch stay in place and ledger handoff remains blocked until process restart.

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
memory budget and the physical Raft IO cap described below. Recovery in one domain cannot erase the other domains' finite caps.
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

## WAL observations and probe eligibility

WAL pressure is an observation, not a byte-capacity estimate. The engine
publishes the current epoch E, reclaimed epoch C and effective ring length.
Reuse headroom counts reusable slots; it is not writable bytes or a throughput
measurement. The writer's overwrite-safety checks and sleep guard remain
unchanged.

The independent WAL seed, byte cap, cut/probe/recovery state machine and
pressure-deferral path have been removed. Historical tests did not establish
repeatable incremental protection: the warm slow-reclamation run measured
206.42ms victim P99 with joint feedback versus 49.68/54.03ms in the two IO-only
arms. Those IO-only arms never installed an IO cap because the old WAL veto
skipped physical pressure evaluation. These results justify retiring that
actuator, not claiming the IO replacement has already passed validation.

Normal probe eligibility requires headroom at least three continuously for
five seconds. Lower headroom resets that qualification. Raft IO recovery also
has the bounded, single-use headroom-two exception described below. Neither
path calculates a rate from epochs, seeds a cap, or lowers an unlimited budget.
These eligibility checks do not block the first IO cut, idle IO-cap release,
or recovery from a memory emergency.

Unhealthy WAL and rotation windows remain ineligible for healthy-baseline
learning. A ready IO baseline can evaluate their physical batch latency;
there is no WAL pressure owner to defer to. Actual slow-reclamation relief
must come from an IO cut that changes the effective budget and actual grants.

Cold-start victim latency protection is a non-goal of this version: before a
qualified IO baseline and tenant attribution exist, memory protection and the
engine writer guard remain, but there is no new admission latency fallback.
A guard-stopped-time controller would require separate design and validation.

The former callback-ready feedback, its latency target and rate-control switch,
callback probes and related metrics have been removed. Disabling Raft IO rate
feedback therefore leaves only the memory-derived budget; it cannot activate a
different latency controller. Remove the two retired `tenant-aware-backend-ready-*`
settings from deployment configuration. Online updates using those keys are
rejected atomically, including batches that also change supported settings.

## Raft IO batch feedback

The batch observer times a physical Raft write batch from first task selection
to successful local persistence. It also measures the age of an unfinished batch
so that sustained stalls can be detected while completion samples are missing.
The Store learns a latency baseline from healthy windows using the P95 of all
ordinary batches and holds that baseline during pressure. Physical batch size is
not a health signal: a healthy second with fewer than 64 completed ordinary
batches is merged with adjacent healthy seconds (at most five) and sampled once.
Selection backlog, busy fraction, memory, WAL and clock conditions still gate
learning, and a bad or missing second breaks the merge. Multiple active tenants
or a barrier batch no longer disqualify a window by themselves. Cold, idle or
invalid observations cannot establish recovery. The batch observer collects measurements in every mode. In enforce
mode the controller also evaluates the candidate cap, which affects the managed
byte bucket only when the Raft IO rate switch is enabled. Global memory fallback
takes precedence.

The Store derives the high threshold from its healthy batch baseline `H` and
jitter `J`, which is the gap between a high healthy window and `H`.
The threshold is `max(2 × H, H + 1.5 × J)`. The coefficient is fixed in code.
Remove the retired `tenant-aware-raft-io-high-jitter-multiplier` key from
deployment configurations.

Three consecutive bad windows provide pressure evidence. A busy IO worker can
also qualify when an ordinary persisted unit spent more than four times the
high threshold waiting in the selection queue. This wait begins at enqueue and
ends at selection. The maximum is taken over newly completed ordinary batches
in the window and is exported as `window_selected_queue_age_seconds`.
This evidence uses the same competition check and the ordinary 10% cut
when physical batch P95 remains below the severe threshold.
`tikv_tenant_store_limiter_raft_io_shadow_pressure_decisions_total{source,decision}`
counts each overloaded evaluation window once, including merged windows.
The sources are `queue_age_only`, `persist_only` (physical batch P95 or
in-flight stall), and `both`. The decision label includes gates such as
`no_competition` and `awaiting_grant_history` as well as actions such as
`would_cut`. No tenant ID is used as a label.

The first rate cut also requires
five seconds of recent grants from the same dominant local tenant or the same
group of heavy writers. A Store can attribute pressure to two or three heavy
writers when they account for at least 80% of recent demand and grants, and
the largest remaining writer has less than half the demand of the smallest
heavy writer. The group must meet the Store minimum grant rate and a lighter
writer must remain active. Attribution and bad-window evidence accumulate concurrently.
This ties the cap to traffic the Store can control.
Once a group is throttled, continued demand from that group can support later
cuts even if its grant share falls. Changing the attributed group clears the
streaks and requires fresh grant history before another cut. The shared bucket
still uses the existing tenant selection policy. A cut reduces the current
grant or lower budget by 10%.
If the qualifying window's completed-batch P95 is at least twice the high
threshold, the cut is 20%. Both cuts need the same sustained evidence.
The independent safety rate contains only memory protection. WAL reuse
pressure cannot veto pressure evaluation or the first IO cut once a baseline
exists. Memory protection retains its first-cut veto.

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

The controller releases a finite cap after ten consecutive observed seconds
with no queued admission work, offered demand below half the last stable IO
cap, a quiet Raft IO queue, and no stalled ordinary batch. A quiet window has
less than 90% busy time and at most 10% of ordinary selections leaving work
queued. These windows qualify even with too few batches to estimate a P95.
Missing observations or memory pressure break the idle streak. If a probe
was active, release remembers the pre-probe cap.

While released, the controller allows prepared offers within a byte budget
refilled at 90% of the remembered cap with at most one configured burst
window of allowance. The offer that exceeds this allowance reinstalls the
remembered cap before grant and immediately triggers tenant classification.
This check grants no admission credit. Any existing admission debt is kept,
and memory protection continues to set its own ceiling.

With returning demand, recovery uses one unverified probe at a time. The
contraction anchor/floor, default unlimited cap, burst accounting contract, ten-source-second observation
period and memory budget are unchanged. The configured burst window remains
**5 ms**.

A separate `healthy_rate` is the high-water mark of non-overlapping ten-second
healthy grant medians observed in the last five minutes. Collection requires
normal WAL margin, no memory/Region wait evidence and no Store admission queue.
The IO cap must be disabled/unlimited, or both offered and granted rates must
stay below 90% of it. Bound grants never replace this reference. Low-demand
blocks cannot refresh an older high value's timestamp. This is a previously
served workload, not a capacity estimate; it never changes the contraction
floor. A fingerprint of the active tenant roster and heavy offered-demand roles
invalidates the reference when the workload changes. Active means recent local
traffic or queued work, using the same traffic window as pressure attribution;
it does not require external tenant metadata. Demand magnitudes alone are not
hashed. Generation and mode/feedback resets discard recovery history.

When the finite IO cap is actually enabled, demand/queued work persists, and
grant reaches at least 90% of that cap in every source second of the validation
window, recovery may probe upward. Below 80% of a valid reference, ten strictly
healthy seconds permit 15%; otherwise the step is 5%. The larger step never
uses relaxed high-busy or low-WAL-margin eligibility. It cannot cross the
reference in one step, and no step bypasses memory protection. Missing or
expired references explicitly select 5%, without a default numeric capacity.

The small step accepts eight healthy seconds out of ten, including the last
two; the other seconds may be neutral, never explicit pressure or missing
observations. Busy alone need not veto this step if persist latency and queues
remain healthy. Recovery uses a rolling ordinary histogram with at least 64
batches in at most five source seconds. Insufficient samples do not prove
health. Queue ages between two and four high thresholds are neutral; the
measurement remains a per-second maximum, not a unit percentile.

Normal WAL eligibility still requires headroom >=3 for five seconds. Headroom
>=2 for ten seconds can instead permit one small probe when a real compacted
epoch advance was observed within ten seconds. Each epoch advance can be used
only once. High margin permits normal probes but never resurrects a consumed
event. Static epochs neither prove stalled reclamation nor grant another ticket.
The engine publishes sleep-start events from all its WAL writers. A new guard/
unsafe-rotation wait, headroom <=1, a drop in headroom during the probe, or an
aged in-flight ordinary batch revokes an unverified probe at the observation
cadence, without waiting for cooldown.
Confirmed IO pressure also rolls back the unverified step. Writer safety is
unchanged; the event observer is not an engine-liveness guarantee.

A probe retains its original rollback point until a fresh full window verifies
both health and exercised grants. Lower demand, a binding memory budget or
observed Region waits suspend validation rather than count as failure. A finite
memory budget above the IO cap can validate a probe if actual grant follows;
it still bounds the next step and cannot teach the healthy-rate reference. Upstream
quota controls outside this Store are not individually observable; the local
proof is demand plus actual grant, and no claim is made about detecting every
external limiter. Region delay and ten seconds after its ready time cannot
qualify recovery. Unverified probes expose their age and cannot be stacked.
Demand exit can still release the cap using the existing idle path, remembering
the pre-probe rate. Rollback holds subsequent probes for 20 seconds and permits
only a small step until one small probe succeeds (or a fresh independent
nonbinding reference is established); another fast probe still needs strict
health and a valid reference. Health observation overlaps the five-second
change cooldown; it is not an additional fifteen-second period.

`tikv_tenant_store_limiter_raft_io_recovery_decisions_total{reason}` reports
qualification/action reasons with no keyspace labels. Shadow-state fields
include `healthy_rate_bytes_per_sec`, `healthy_rate_age_seconds`,
`reference_supports_fast_probe`, `probe_unverified`, `probe_age_seconds`,
`probe_from_bytes_per_sec`, `probe_step_ratio`, `recovery_small_after_rollback`
and recovery success/rollback counts. Queue-age run starts/continuations denote
source windows, never a claim that an individual unit was an outlier.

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
WAL fields expose source availability, current/compacted epochs, effective
ring length and reuse headroom. The policy field `wal_recovery_blocked` reports
normal headroom-three eligibility, before the IO controller's single-use ticket
exception. It does not mean grants or idle release are blocked. WAL action/rate gauges and `wal_protection` decisions are removed.
`wal_learning_blocked` identifies an excluded cold-baseline window;
`wal_recovery_blocked` in IO decisions identifies a denied upward probe.
Raw engine diagnostics distinguish `raft_engine_wal_write_bytes_total` stages
(`uncompressed`, `aligned`, and `file_write`) by writer (`sync`, `async`, `cli`).
The latter two differ because each write includes a reusable EOF page. These
counters aggregate copies within a writer kind and are not device bandwidth.
`raft_engine_rlog_write_bytes_total` and `raft_engine_rlog_write_files_total`
measure completed durable rlog-file work, including successful files from a
retried epoch.
`window_compaction_overlap_seconds` records how much of the closed observation
window overlapped background WAL compaction, including its read, encode, write
and sync work. It is observation only: it does not gate baseline learning or
pressure decisions, and it must be read together with the learning counters
when judging whether compaction polluted a sample. Observation starts when the
Store enables batch observation, so a compaction that finishes before binding
is not covered; overlap zero is not proof that no compaction ran. This is a
per-window overlap, not a per-unit join: a long batch that completes after
compaction ended can still have been delayed by it. None of these counters estimates or installs a WAL rate; use them
with compaction duration to explain why epoch progress changes.
`raft_io_rate_control_enabled` reports the configured Raft IO switch.
`raft_io_rate_limit_bytes` and `raft_io_rate_binding` show the applied physical
Raft IO cap and whether it limits `B`. No callback-latency cap or action metrics
remain.
The Raft IO shadow gauges `moderate_qualified_windows` and `last_cut_moderate`
show recent qualifying windows and whether the last cut used them.
`idle_seconds` reports the low-demand release streak and
`released_cap_bytes_per_sec` reports the remembered cap while it is released.
`tikv_tenant_store_limiter_events_total{event="raft_io_rearmed"}` counts
demand-triggered reinstalls in enforce mode.
`tikv_tenant_store_limiter_raft_io_shadow_baseline_windows_total{rule}` counts
closed source windows evaluated while the Store baseline is not ready, and
`tikv_tenant_store_limiter_raft_io_shadow_baseline_reject_total{rule,reason}`
counts which health gates rejected them. The same window is counted for both
rule sets: `rule="new"` is effective and no longer rejects a window only because
more than one tenant is active, a barrier batch appeared, or the physical
batches were not small; `rule="old"` keeps those counterfactual gates. A window
can hit several gates, so reasons are not additive; summing old and new
counters double-counts one window. The reasons are `warmup`, `memory`,
`wal_or_epoch`, `learning_blocked`, `active`, `small_count`, `small_ratio`,
`special`, `backlog` and `busy`.

`tikv_tenant_store_limiter_raft_io_shadow_baseline_qualified_windows_total{rule}`
counts source windows that passed the health gates, one per window and rule
set, so `qualified / windows` is a source-window health rate; it is **not**
the number of accepted learning samples. The effective rule learns from
ordinary batches of healthy windows and uses their P95. If a healthy second
has fewer than 64 completed ordinary batches, up to five consecutive healthy
seconds are merged and the merged histogram is sampled once; an unhealthy or
missing window breaks the block. This removes physical batch size from the
learning gate without averaging away a bad second.

`tikv_tenant_store_limiter_raft_io_shadow_baseline_samples_total` counts
accepted learning samples (a merged block counts once), and
`baseline_windows` on the state gauge is the number of accepted samples, not
source seconds. A block that still has fewer than 64 batches after five healthy
seconds is discarded and counted by
`tikv_tenant_store_limiter_raft_io_shadow_baseline_block_discard_total{reason="insufficient_batches"}`;
it is not a source-window gate rejection, and the decision is
`baseline_block_discarded`. While a block is being collected, the decision is
`baseline_collecting_samples`; `baseline_learning` means a sample was accepted.
Other health-gate rejections remain `baseline_unqualified`; memory and WAL
boundaries keep their own `memory_protection` and `wal_learning_blocked`
decisions. `baseline_samples_total` is process-cumulative and is not cleared by
an observer generation change, while the `baseline_windows` gauge is cleared
when a generation restarts. The block-discard counter covers only the
five-second insufficient-batch case; bad/missing seconds and resets are not
added to it. These counters explain why a baseline is not ready; they do not
change pressure decisions or sampling. A long in-flight batch is not a
baseline gate: it is visible only through `inflight_age_seconds` and the
ready-state stall check.
`local_cohort_size` reports the selected group size, with zero when the
controller is using single-tenant evidence or has no attribution.
`local_cohort_grant_share` and `local_cohort_grants_qualified` describe the
current candidate group's grant evidence.
Automatically tracked tenant metrics include pending and inflight bytes/requests, demand,
membership, residency and time since the last wait. The
`oldest_pending_age_seconds` field measures the age of the current FIFO head;
it is zero for an empty queue and does not include admitted inflight writes.
The bounded
`tikv_tenant_store_limiter_exit_state{keyspace,state}` series identifies bypass,
fallback, residency/cooldown, memory growth, load, budget, eligibility, old-queue
draining or observation. Each tracked tenant has one active state; an untracked
metric tenant has all states zero. These gauges refresh every 100 ms while
managed or observing. The last-wait age is diagnostic, not an exit prerequisite.

`tikv_tenant_store_limiter_wait_seconds` retains successful Store-only waits.
It excludes requests that expire or are cancelled before acquiring permission.
`tikv_tenant_store_limiter_acquire_seconds{outcome,keyspace}` additionally
records every completed acquisition or dropped acquisition future, with bounded
outcomes `granted`, `deadline`, `full` and `cancelled`. This measurement includes
Region eligibility and mode handoff, so it is not interchangeable with the
Store-only histogram. Its buckets cover the common 30-second request deadline.
Keyspace labels use the bounded automatic registry; excess keyspaces share `other`.

Byte counters distinguish offered, granted, completed, refunded and retained
work. Terminal `Undetermined` uses the `undetermined` byte label and
`undetermined_completion` event. A stream closed without a terminal event uses
`unknown` and `unknown_completion`. Managed grants are
counted when selected, before the future resumes. Legacy bucket reservations
and their refunds use separate `legacy_reserved` / `legacy_refunded` events;
`granted` is counted after the legacy delay finishes. Grant rates are not
completion throughput, and the metric registry does not narrow enforcement. Policy
gauges are meaningful while managed or observing; legacy mode stops shadow
classification and may retain the last policy values.
The existing `tikv_scheduler_write_flow` gauge measures legacy bucket traffic;
use the new `granted` byte counter for enforce-mode grant rates.

The controller only covers local foreground writes through this control point.
It cannot directly throttle replicated follower traffic, background work or writes
already admitted downstream. RegionLimiter may still delay victims independently.
WAL observations constrain performance-probe eligibility; Raft IO feedback covers
local physical writes, and callback-ready feedback indirectly observes the
required quorum. Each Store can use its local Raft IO signal to limit its own
foreground writers. Backend fairness cannot preempt an already formed persist
batch, and this limiter cannot guarantee victim bandwidth or latency when all
tenants must limit.
