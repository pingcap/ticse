# Tenant-Aware StoreLimiter: Prioritize Throttling Writes from High-Load Tenants

The tenant-aware StoreLimiter controls the rate of new writes entering the backend on each Store. Under pressure, it prioritizes throttling tenants with sustained high write loads so low-load tenants can pass through where possible. It charges prepared write bytes (prepared bytes) and applies memory protection and local Raft IO feedback through one bucket shared by limited tenants. This document explains how the controller detects pressure, chooses tenants to throttle, and recovers.

## 1. Problem and Scope

The original StoreLimiter uses Store memtable and process memory pressure to set a rate shared by all tenants. When a high-write tenant uses the shared quota, low-load tenants also wait. Selective throttling reduces this interference by targeting high-load tenants.

Scheduler fairness governs when runnable tasks get to execute. Raft IO fairness governs which persistence units are selected. The tenant-aware StoreLimiter controls how much new write traffic enters the backend. Together, these mechanisms reduce prolonged queue occupancy by one tenant and sustained backlog when the backend cannot keep up.

The design retains memory protection, RegionLimiter, and writer guard. It charges write bytes directly, without a cost model for CPU, disk, or command types, and assigns no fixed shares. It improves the latency and throughput trade-off on shared resources. Victim P99 and minimum bandwidth depend on the workload. Cold-start latency protection requires a ready Raft IO baseline and tenant attribution.

## 2. Overall Architecture and Write Control

### 2.1 Architecture Overview

![Enforce write path and Store-local memory and Raft IO feedback](images/tenant-aware-store-limiter/architecture.jpg)

The diagram shows the Enforce write path on one Store. Scheduler fairness covers the first poll and scheduling after each await wake. StoreLimiter controls admission after MVCC prepare. Raft IO fairness selects write units from the pending queue after the shared IO channel. Batches already selected complete persistence in the existing order.

### 2.2 Where Requests Wait and What Is Charged

Local foreground write path: acquire latch → snapshot / MVCC prepare → RegionLimiter → tenant-aware StoreLimiter → Raft write and persistence. Waiting suspends the future asynchronously while it retains the latch and prepared write data.

Each request is charged by the size of its prepared write data and attributed to its keyspace when identifiable. In Enforce mode, RegionLimiter finishes waiting before the request enters the Store queue, so Region-limited requests do not take Store credit early. RegionLimiter retains its own pressure curve and accounting, without per-Region request queues.

Prepared bytes, actual bytes admitted (grant), SQL completion throughput, and physical disk writes are measured separately. Follower replication, background tasks, and already-admitted writes bypass this local foreground control point.

### 2.3 One Total Budget and One Bucket Shared by Limited Tenants

**B = min(R_mem, R_io).** R_mem is the rate allowed by memory protection. R_io is the local Raft IO feedback cap. Treat R_io as unlimited while Raft IO rate control is disabled or has yet to establish a cap. In either case, B = R_mem. **With tenant-aware-mode=enforce, a finite budget from Store memtable pressure activates selective tenant throttling, including when Raft IO rate control is off.** This path operates independently of Raft IO baseline learning and pressure evaluation. See Chapter 3.

| Source | Role |
|-|-|
| Memory budget R_mem | Keep the original StoreLimiter memory pressure curve and add protection against sustained memtable growth. Reduce the budget as usage approaches the limit and keeps rising. Restore it gradually as safety headroom returns, so a single flush cannot lift all protection. |
| Raft IO cap R_io | Use the healthy baseline to detect sustained local queueing or persistence pressure and set a recoverable foreground write cap. This is the only new performance rate-control source. |

Low-load tenants take the bypass path and their grants are still accounted for. The controller estimates bypass demand U, including reservations for tenants in an exit trial. Limited keyspaces share the remaining rate **L = max(0, B − U)**. This leaves room for estimated bypass demand. U comes from recent observations, so selective throttling can lag a short burst. It is an estimate rather than a guaranteed bandwidth reservation.

Recovery of either budget remains subject to the other active protection. All-tenant protection takes priority during a memory emergency. See Chapter 3.

## 3. Selective Memtable Throttling and All-Tenant Fallback

### 3.1 Select High-Load Tenants When the Memory Budget Is Finite

**Normal path:** Store memtable usage reaches the soft limit → the original StoreLimiter curve produces a finite rate, which sustained growth protection can tighten → the controller sets the memory budget R_mem → Enforce selects limited keyspaces by load → bypass demand receives U and limited tenants share the remaining bucket rate L.

The original memory pressure curve stays in use. The change is how the budget is allocated and which requests wait. Legacy and Observe continue to use the original Store bucket. Enforce applies the memory budget through the tenant-aware shared bucket, making high-load tenants wait first and allowing low-load tenants to bypass where possible. Actual throttling depends on demand and available credit.

### 3.2 Switch to All-Tenant Protection When Safety Conditions Trigger

Reaching the hard limit, process memory pressure, imminent exhaustion of memory headroom, or loss of valid memory observations beyond the six-second grace boundary triggers all-tenant throttling (global fallback). A full tenant tracking table rejects new entries while existing tenants continue under the current memory and Raft IO budgets. During fallback, the controller suspends selective bypass and the Raft IO cap. An ordinary finite memory budget alone does not trigger fallback.

Once the risk clears, the controller requires fresh healthy observations and a protection hold period. It restores the budget gradually, drains in-flight work and debt, then resumes selective throttling. The same process applies after a flush, faster IO, or disabling Raft IO feedback. During a memory emergency, the victim may also wait, and RegionLimiter can affect it independently. This feedback acts on future admissions. Hard memory reservations, bandwidth guarantees, and fixed P99 targets are outside its scope.

## 4. Raft IO Pressure Feedback and Write-Path Optimization

### 4.1 Detect Pressure Using Three Local Signals

| Signal | What it measures |
|-|-|
| Ordinary physical batch latency | From the first selection in a batch through successful local persist. It covers batch merging, writer waits, and writes. Pre-selection pending waits, networking, quorum acknowledgments, and apply are outside this measurement. |
| Ordinary in-flight batch age | How long an unfinished ordinary batch has been in flight. This captures stalls even when persist produces no new completed samples. |
| Pre-selection queue age (selected_queue_age) | From enqueue in the IO worker pending queue to selection. The pressure decision uses the maximum wait carried by completed ordinary batches in the window. Victim P99 measures a separate population of SQL requests. |

Ordinary batch samples exclude special batches with barriers. Unit metrics broken down by keyspace and leader/follower role support diagnosis. Queue age catches a busy worker serving a backlog even when each persist call is fast. Compaction overlap is recorded for diagnosis. Rate calculation and pressure evaluation use the same rules during overlap.

### 4.2 Learn a Healthy Baseline Before Detecting Slowdowns

Each Store learns its local latency baseline and normal jitter from the P95 of all ordinary batches in healthy windows, regardless of batch size. Large healthy batches are eligible. Multiple active tenants or special batches in the same window do not independently disqualify it. Special batches themselves stay out of the ordinary samples.

When samples are sparse, merge histograms of adjacent windows that each pass the health checks, then take one P95. An unhealthy or missing window breaks the merge. The current learning threshold is 64 ordinary batches within at most 5 seconds. The experimental 8-batch/30-second rule was retired. Qualified source windows and accepted learning samples are counted separately.

Learning requires fresh observations, no memory throttling, eligible WAL conditions, and a worker without sustained saturation or significant backlog. After enough samples, the controller sets the high pressure threshold (high) and recovery threshold (low) and uses them immediately. It keeps waiting for healthy evidence when samples remain insufficient. A restart or observation generation change triggers relearning.

Once ready, the Store replaces both thresholds after 30 consecutive healthy one-second windows with at least 64 ordinary completions each. Each window must have no active IO cap or probe, no Store or recent Region admission wait, healthy memory and WAL, a quiet queue, and worker utilization below 90%. A missing, sparse, throttled, or pressured window discards the partial run. Until a complete run qualifies, the existing thresholds remain in effect. The new median and jitter can move in either direction as healthy batch sizes or storage speeds change.

The high threshold is the larger of twice the healthy baseline and the healthy baseline plus 1.5 times the learned jitter. The coefficient is fixed in code.

### 4.3 Set a Rate Cap Under Sustained Pressure

The first IO cap requires sustained pressure, local tenant competition, and actual grant history attributable to high-write tenants on this Store. One high-write tenant or a small group (cohort) can dominate traffic. Lighter write tenants must also be active outside that group. A change in attribution requires fresh confirmation.

Slow batches or excessive in-flight age need corroborating busy time or backlog. High pre-selection queue age requires sustained worker activity. Reductions require consecutive bad windows and tenant competition. With an existing cap, sustained moderate pressure together with admission queueing can also trigger a further reduction.

Each reduction (cut) starts from the smallest of recent actual grant rate, memory budget, and existing IO cap. The reduction size depends on pressure severity and changes are separated by a cooldown. A binding memory budget can veto the first IO cut (safety_binding). Each stalled batch can trigger a cut at most once.

The first successful cut records the grant rate as the anchor. The anchor constrains subsequent reductions. The Store minimum rate and bypass demand also contribute to the effective floor. The anchor is fixed during the control episode, while the bypass component of the floor can follow demand. Raising the anchor ratio can retain more offender throughput at the cost of more queueing.

### 4.4 Probe for Recovery While Demand Persists

The recovery reference (healthy_rate) is separate from the anchor. It reflects the recent high-water mark of actual throughput served while IO was healthy and admission was unconstrained. Capped grants cannot replace it and low-load periods cannot extend the life of an older high value. It expires and is cleared on changes in tenant membership, high-write roles, or a control reset. The floor remains independent of this reference.

A cap well below a valid healthy reference can use a fast probe when stronger health evidence is available. Near the reference, without a valid reference, or with weaker eligibility, use a conservative step. High utilization alone need not veto a small step when queueing, batch latency, and in-flight progress meet the health checks. Fast probes require strict health and WAL eligibility.

| Probe result | Action |
|-|-|
| Verified | Require demand, grants that follow the new cap, healthy IO, and no tighter limiter throughout the observation window. Then permit another probe. |
| Insufficient evidence | Low demand, grants below the new cap, or a binding memory or Region limit keep the probe unverified. Keep the original rollback point (probe_from) and continue observing one probe at a time. When demand subsides, idle release remains available. |
| Pressure returns | Roll back the unverified increment if IO pressure returns, an in-flight batch stalls, writer guard or rotation waits occur, or WAL headroom deteriorates. After cooldown, resume with a conservative step. A verified small probe or a new independent healthy reference can restore fast-probe eligibility. |

Normal WAL reuse headroom permits regular probing. Lower but stable headroom, with fresh reclamation progress, permits one conservative probe per observed advance. A single unchanged epoch sample has no bearing on reclaim progress. The memory budget still bounds every probe. WAL determines eligibility and rollback conditions.

### 4.5 Release the Cap at Low Demand and Rearm When Demand Returns

If demand is well below the last stable cap, the admission queue has drained, and local IO stays quiet without stalled ordinary batches, the controller can temporarily lift the IO cap (idle release). It checks a full observation window and can release even when there are too few small writes to calculate P95. Missing windows or memory protection interrupt confirmation. This path has its own eligibility, independent of the WAL checks for upward probes.

Release remembers the last stable cap, using the pre-probe cap if a probe was underway. New prepared bytes use a bounded demand check. When an offer exceeds that allowance, the controller rearms the old cap (rearm) and reclassifies tenants before admitting the triggering request.

The demand check issues no write credit. Release, rearm, and feedback toggle preserve existing debt and remain subject to any active memory budget. Validate automatic idle release separately from manually disabling feedback.

### 4.6 Background Compaction Rate Limiting and Persistence Optimization

Background compaction requests tokens by output bytes. Chunked writes pace output, and one final sync makes the completed rlog file durable. This avoids syncing each small chunk. File, directory, and MANIFEST publication keep their normal order.

The change reduces fixed overhead for background writes so reclamation can keep up. Raft ordering, log format, safe_to_rotate, and writer guard retain their existing semantics. The background configuration controls output rate independently of the foreground StoreLimiter budget and floor.

The 202603 prototype covers the shared rate-limited write helper and buffered kvengine file path. The separate cloud-engine change optimizes only the rfengine rlog path. It landed on the target baseline in [PR6945](https://github.com/tidbcloud/cloud-storage-engine/pull/6945) and is outside the PR6924 synchronization commits. Crash and error paths require dedicated verification.

## 5. How Limited Tenants Are Selected and Removed

### 5.1 Select Tenants by Local Write Load

Enforce uses the same tenant selection logic when a finite budget comes from memtable or Raft IO feedback. The controller estimates per-tenant load from recent offered bytes, granted bytes, and queued work. As total demand approaches the budget, it first limits the highest-load tenants together with peers of similar load. If the remaining bypass demand is still too high, the controller adds the next group.

Tenant ranking uses write bytes as a proxy, not a measurement of each tenant's actual memtable or disk usage. The Store measures its memory watermarks directly. Per-tenant metrics are registered automatically based on activity; the metric limit controls labels, not which tenants participate in classification or throttling.

Store pressure includes live memtables on every local peer, including follower
applies. Tenant selection ranks only local foreground prepared writes by offered
and granted bytes over one and five seconds and by queued bytes. For example,
if tenant A writes through a leader on S1 and a follower on S2, A can push S2
above its soft limit. S2 can then queue tenant B, whose leader runs on S2.
That wait does not identify B as the source of the memory, and S2's admission
budget cannot directly throttle A's leader on S1. When both leaders run on S2,
A's foreground grants participate in S2's ranking as well. Compare Store
Memtable Pressure on S2 with Keyspace Store Wait P99 on B's leader and
Keyspace Write Byte Rates (granted) on A's leader.

### 5.2 Reserve Bypass Budget Before an Exit Trial

A limited tenant with sustained lower demand can enter an exit trial. The controller reserves its expected demand in the bypass budget first, drains the old queue in order, then lets new requests bypass and observes the result. Concurrent trials reserve their combined demand to avoid allocating the same capacity twice.

The demand estimate uses arrivals, grants, pending bytes, and in-flight bytes so throttled throughput does not look like a natural drop in demand. A rebound, inadequate bypass budget, or global fallback can put a tenant back in the limited set. Minimum residency, an observation period, and failure cooldown reduce churn. Old receipts and debt continue to settle.

A full tenant metadata table rejects writes that require a new entry. Existing
tenants continue under the current Store memory curve and learned growth cap.
After 60 seconds of inactivity, a keyspace with no queue, receipt or exit trial
can release its slot. While Store tokens are owed, a keyspace ahead of the
Store admission queue's virtual floor keeps its slot to preserve grant ordering.

## 6. How Limited Requests Wait, Pass, and Settle

Each keyspace keeps FIFO order. Limited tenants are selected fairly using their cumulative granted-byte progress (virtual_bytes). Only the selected request consumes shared-bucket credit. Tenant metadata, waiting request counts, and pending bytes are bounded. Requests that cannot fit the current queue return scheduler busy, except for the immediate oversized-grant path below.

The burst-window bounds positive credit and limits bursts after idle periods. A valid large request can exceed the positive credit capacity. When selected, it can borrow its full size as debt if the bucket has no old debt and a positive refill rate. The next large request must wait until the debt is repaid. Rate, burst, and membership changes preserve debt.

A request whose full prepared charge exceeds its empty-queue byte budget can be granted directly in stable Enforce mode. It never enters pending accounting. This requires no managed requests waiting, no handoff waiters, no other outstanding oversized direct-grant receipt, and eligibility under the same pressure, tenant classification, and token rules as queued work. Offered demand and any demand-triggered IO rearm are processed before the grant. A direct grant records its full granted/in-flight bytes and, when limited, its full bucket and fairness charge. It does not consume the cleanup reservation or change either queue's byte/count bounds.

If immediate grant is unavailable, return retryable scheduler busy without retaining the oversized payload as a Store waiter. Mode handoff does not route it through the other ledger; retry after the old queue, receipts, and debt drain. At most one oversized direct-grant receipt can remain outstanding. Its slot is released on cancellation before submission or a terminal result; an unknown stream closure keeps it occupied with the unresolved receipt. Large requests may repeatedly receive Busy under sustained contention: this path guarantees neither queued fairness nor eventual admission for those retries. The pending bound is not a hard bound on all prepared or in-flight memory. Transaction-file requests use their full prepared charge, including the existing file-byte discount, rather than encoded Raft entry size.

Admission issues one request-owned receipt. Cancellation before submission refunds the charge at most once. Submitted Enforce writes retain their charge. A terminal Undetermined result retains the charge and retires the in-flight receipt. A stream that closes without a terminal result leaves an unresolved receipt. A client timeout alone cannot establish whether the write happened.

Switching between Legacy or Observe and Enforce uses a bounded transition queue during ledger handover. Existing queues, receipts, and debt settle with their original owner to avoid duplicate or missing charges. Toggling only Raft IO feedback resets its control state and retains the baseline and request ledger.

The cloud-engine version reserves a small amount of queue space for transaction cleanup, so normal writes cannot fill all slots needed for lock release or transaction-file completion. Cleanup requests still follow the same ordering and token accounting.

## 7. Configuration and Observability

### 7.1 Configuration and Tuning

| Configuration | Default | Effect |
|-|-|-|
| tenant-aware-mode | legacy | Legacy uses the original behavior and remains the default. Observe computes shadow classification with the original bucket. Enforce applies tenant selection and the shared bucket whenever memory or Raft IO feedback produces a finite budget. |
| tenant-aware-raft-io-rate-control-enabled | false | Controls whether the candidate Raft IO cap constrains writes. Defaults to off. Enforce continues selective memtable throttling when this switch is off. For valid IO baseline learning and candidate decisions, Enforce must have taken ownership. With only the IO switch disabled, candidate decisions remain available in shadow. |
| tenant-aware-burst-window | 10ms | Bounds positive credit in the shared bucket. Changes burst admission while retaining the existing request-size limit and negative balance. |
| tenant-aware-raft-io-min-anchor-rate-ratio | 0.70 | Limits how far the rate can fall relative to the first-cut anchor. Tunes the trade-off between victim latency and offender throughput. |

Mode, burst window, and Raft IO feedback settings can be updated online. Enforce requires flow control. Raft IO feedback also requires IO fairness and batch observation to be enabled at startup. See the implementation notes and configuration template for parameter ranges, exact defaults, and deployment examples.

Independent WAL rate control was removed. Its old key is retained as a compatibility no-op for reading older configurations. The backend-ready completion-latency controller and configuration were also removed. Raft IO is the sole performance rate-control source.

### 7.2 Inspect Budgets Before Comparing Actual Grants

Observe and Enforce automatically record detailed metrics for up to 128 active tenants per Store, without a configured tenant list. After five minutes without request activity, queued requests, or in-flight requests, background cleanup removes the tenant's series and reclaims its slot. Requests waiting for Region eligibility, mode handover, or engine completion retain their slots. Submitted requests without a terminal outcome remain in flight.

When all slots are occupied, active tenants are not evicted. Other tenants share the other byte counters and acquisition histograms; per-tenant state is exported only for registered tenants. Reclamation does not change throttling or accounting, and counters restart when a tenant registers again. The limit bounds concurrently exported tenant labels, not historical labels retained by Prometheus. Remove the retired tenant-aware-metrics-keyspaces setting from deployment configurations. Raft IO unit metrics use a separate registry with the same 128-tenant bound and idle reclamation policy; its labels are pinned from IO enqueue through persistence completion.

| Question | What to inspect |
|-|-|
| What is constraining the total budget? | Compare source_rate_bytes (original memory curve), growth_rate_limit_bytes (memory growth cap), raft_io_rate_limit_bytes (applied IO cap), and total_rate_bytes (B). Then check bypass U (bypass_rate_bytes), limited bucket L (limited_rate_bytes), and actual grant. |
| Why is the baseline still learning? | Check qualified source windows, accepted learning samples, merge progress, and discard reasons separately. Old-rule diagnostics provide a comparison only. |
| Why did pressure fail to cause a cut? | Compare the pressure source (queue age, persist or in-flight age, or both) and decision (no competition, insufficient attribution, memory safety veto, cooldown, at floor, or cut). |
| Why has the cap not recovered? | Check healthy throughput reference and age, insufficient demand or grants, other limits, WAL eligibility, probe age, verification and rollback, idle release, and rearm. |
| Where is the victim waiting? | For the same keyspace and role, compare throttling wait, handoff, pending wait, and selection-to-persist completion. Then inspect barriers, writer waits, and compaction. |

Grafana displays the original memory curve, memory growth cap, Raft IO cap, effective budget, and actual traffic separately. Verify actual binding, then check grant changes, client P99, and completed offender throughput to assess protection. Interpret an unlimited cap alongside the switch and binding state.

Physical batches, units, and SQL requests describe different sample populations. selected_queue_age is a window maximum and per-keyspace pending is a unit histogram. Interpret each stage P99 independently. Independent histograms cannot tell how much a stage contributes to the SQL tail. Compaction overlap shows timing at the window level.

## 8. Validation and Scope of Results

### 8.1 Validate Performance and Compatibility with Existing Protection Separately

To isolate Raft IO feedback, fix the image, topology, Regions, leader placement, and real write workload. Keep both fairness mechanisms on and the mode in Enforce. Toggle only Raft IO rate control through Off → On → Off′. **Off disables Raft IO rate control. Selective memtable throttling stays active.** Require actual binding in On and confirm no memory or Region limiter interference in any phase. Treat a phase with other protection active as diagnostic evidence.

For memory and RegionLimiter compatibility, trigger each protection in dedicated scenarios and compare budget, waits, fallback, and recovery. An enabled IO controller whose cap never binds can confirm compatibility with the switch on. Jointly finite and binding budgets require separate evidence.

### 8.2 Evaluate Protection, Throughput Cost, and Recovery Separately

For each run, report victim service and planned P99, completed rate, errors, and drops, plus offender grants and acknowledged completion throughput. Include both Off values and their drift. Calculate relative improvement against the better Off phase and also report absolute latency and throughput cost. Compare improvement percentages within the same cloud, workload, and version.

Recovery under sustained demand requires grants to follow the higher cap, probe verification, and stable victim latency. Verify idle release, rearm, mode handover, and debt settlement separately. Fast-step recovery, concurrent memory and IO constraints, and untested tenant combinations remain to be validated.

## 9. Current Limitations and Future Work

- **Cold start and sustained load.** Any batch size can contribute to learning. Persistent congestion, missing observations, or too few samples can still delay readiness. Learning waits for healthy samples and there is no additional cold-start latency fallback.
- **Follower feedback.** Each Store can reduce only its own foreground traffic. Follower replication bypasses the local tenant bucket. The current design has no feedback from followers to the source leader. A locally healthy leader can stay uncapped when remote quorum progress slows.
- **Backend isolation and attribution.** Fair scheduling cannot preempt an already formed physical batch. Barriers, background work, and infrastructure contention can still affect latency tails. A new IO cap requires pressure attributable to high-write tenants the local Store can throttle.
- **Recovery and workload changes.** A missing or expired healthy reference selects conservative probes. Low demand, other rate limits, or too few qualifying windows can extend recovery. The benefit of fast probes still needs workload validation.
- **Persistence correctness.** Same-name rlog rewrites, retries after uncertain MANIFEST persistence, and file publication error paths in versions that modify kvengine still need independent fault tests.

Design checked on 2026-11-13 against [PR6719](https://github.com/tidbcloud/cloud-storage-engine/pull/6719) at 1b8a09a44d and the synchronized [PR6924](https://github.com/tidbcloud/cloud-storage-engine/pull/6924) at 0001d28fe4. Core throttling and recovery behavior is shared. The cloud-engine version also includes cleanup queue capacity and corrected handling of terminal accounting. See the [implementation notes](https://github.com/tidbcloud/cloud-storage-engine/blob/0001d28fe480e475cc4e3877109e15f8cf2c5308/doc/features/tenant-aware-store-limiter.md) for details, configuration, and metrics, and [PR6945](https://github.com/tidbcloud/cloud-storage-engine/pull/6945) for the rlog sync change.

## Implementation notes for cloud-engine

The following notes retain the branch-specific configuration, accounting,
control thresholds, and metric contracts.

### Configuration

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
memory limit. Raft IO rate feedback also requires the startup setting
`raftstore.io-worker-keyspace-fairness = true`, which automatically enables
physical batch observation even while feedback enforcement is disabled. The burst window accepts 1 ms
through 1 s and bounds accumulated positive credit. Legal command sizes stay
subject to the normal request limits.
The stable Legacy fast path skips per-keyspace metrics and prepared-key attribution. Observe and Enforce retain detail for up to 128 active keyspaces per Store.
After five minutes without request activity, pending acquisitions or in-flight
receipts, a tenant's metric series are removed and its slot becomes reusable.
Cleanup runs at most once per 30 seconds, including when traffic is idle.
Active tenants are never evicted to admit another label. When all slots are
occupied, other tenants share the `other` byte counters and acquisition histograms;
per-tenant policy gauges are only exported for registered tenants.
This bounds live exported series, not the historical keyspace count retained by
Prometheus. A returning tenant starts new counters after its series were removed.
Classification and enforcement still include every tenant. Remove the retired
`tenant-aware-metrics-keyspaces` key from deployment configurations.

Raft IO unit metrics separately track at most 128 active tenants, shared by
leader and follower roles. Eligible fair-queue units pin their enqueue-time
metric identity until persistence completes; overflow remains under `other`
even if a named slot becomes available meanwhile. After five idle minutes,
unpinned tenants and their Prometheus series are reclaimed on a 30-second
sweep, including when the IO worker is idle. This registry never changes
scheduling ownership, ordering barriers, or feedback attribution. Neither batch
observation nor these metrics require a separate configuration switch or allowlist.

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

### Request and accounting contract

Requests still wait after latch acquisition, snapshot and MVCC preparation, and
before `async_write`. Waiting suspends the future, but retains its latch and
prepared write data. The prepared write size is the existing byte charge.
A snapshot contained within one API V2 keyspace supplies the keyspace.
In a spanning Region, ordinary API V2 point
writes such as Prewrite and Commit use the request context's keyspace. For
Region-level lock resolution, pessimistic rollbacks, and resumed lock batches,
the common prepared-key prefix determines attribution. These commands fall back
to the Region keyspace if the prefix is mixed or unrecognized. File-backed
writes also use the Region keyspace.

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

An online activation with a stale memtable sample continues serving through
legacy until the sampler publishes a fresh observation. Once handoff starts,
new writes wait in the bounded transition queue under their original deadlines.
Legacy-to-enforce handoff waits for outstanding legacy receipts and remaining
legacy debt, including debt extended by a rate decrease. Enforce-to-legacy
handoff continues serving the existing managed queue and waits for its receipts
and debt to drain before granting new writes in legacy. Repeated mode changes
preserve each receipt's original owner and outstanding debt.

### Pressure source and tenant selection

The engine publishes live Store memtable bytes, soft/hard limits, the resulting
legacy rate, process-memory pressure and the observation timestamp together.
A bounded live-memtable scan refreshes this source on a blocking worker every
second while needed. If shard membership changes or a shard's data is being
replaced, the previous sample retains its timestamp. The controller evaluates
classification every 100 ms and services token deadlines independently of the scan.
Both sampling paths retain the scan's start time. Older samples cannot overwrite
newer ones, and the pressure snapshot and legacy bucket rate publish together.
The policy preserves each source timestamp exactly across clock domains; repeated
polls of one observation cannot repeat a growth adjustment. Signal age remains a
separate freshness check. Legacy mode stops the additional scan and classification. Fast Legacy registration and gate closure share one atomic word. Observe can record new writes immediately. Enforce waits for outstanding Legacy receipts and Store debt. A real Region wait still records its end for IO recovery.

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

A memory observation stays fresh for 3 s. During a sampling gap the controller
holds the last effective memory budget until 6 s after the last valid observation.
Beyond that age, or without valid history, it applies the conservative minimum
and enters all-tenant fallback. Hard-limit pressure, process-memory pressure
and insufficient projected memory headroom also trigger fallback. A full tracking
table keeps the 4096-keyspace bound while existing keyspaces continue under
the fresh memory curve, growth protection and applicable IO cap. After a stale cut to the minimum,
five seconds of fresh, non-increasing usage above 95% and below 100% of the soft
limit allow the memory budget to grow toward demand by at most 10% per second
after the protection hold. Growth restarts the sample window. The Raft IO cap
still applies independently. Full release of the memory budget still requires
the healthy window at or below 95% and drained pending work and debt. This is feedback protection,
not a hard memory reservation or an OOM guarantee.

### WAL observations and probe eligibility

WAL pressure is an observation, not a byte-capacity estimate. The engine
publishes the current epoch E, reclaimed epoch C and effective ring length.
Reuse headroom counts reusable slots; it is not writable bytes or a throughput
measurement. The writer's overwrite-safety checks and sleep guard remain
unchanged.

The independent WAL seed, byte cap, cut/probe/recovery state machine and
pressure-deferral path have been removed. WAL observations still gate probe
eligibility; they do not set a separate write rate or defer the first IO cut.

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

### Raft IO batch feedback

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
invalid observations cannot establish recovery. The batch observer collects
measurements in every mode. In enforce mode the controller also evaluates the candidate cap, which affects the managed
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
Once a writer or group is throttled, continued demand from it can support later
cuts even if its grant share falls. Changing the attributed writer or group clears
the streaks and requires fresh grant history before another cut. The shared bucket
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

With returning demand, recovery uses one unverified probe at a time and observes
it for ten source seconds. The configured burst window still governs admission
credit. The contraction anchor and floor, default unlimited cap and memory
budget continue to apply.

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
external limiter. Recovery evidence is suspended while any request is waiting
for Region eligibility and for ten seconds after the last actual wait ends.
A deadline or cancellation ends that request's wait immediately. A longer
Store or handoff delay does not extend the Region wait. Unverified probes
expose their age and cannot be stacked.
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

### Bounds, observability and limitations

Policy metadata is capped at 4096 keyspaces. Pending request counts and bytes are
bounded globally and per tenant. When a tenant has no pending bytes, one request
can exceed its share within the remaining Store byte budget. The same rule applies
while waiting for a ledger handoff. Requests above their empty-queue byte budget
use the immediate-grant rules in Section 6 or receive scheduler-busy errors.
Ordinary writes leave 32 Store request slots and 1% of pending bytes (up to
1 MiB) for explicit transaction cleanup in both queues. A managed tenant queue
also leaves one request slot. Cleanup can use the Store's remaining bytes
when its tenant's ordinary share is exhausted. Eligibility requires a
cleanup command that prepares a lock removal or a txn-file finalization.
The scheduler lets eligible command types reach preparation when the tenant's
early byte guard is full, subject to the Store-wide early guard. Cleanup
uses the same grant order and token accounting as other writes.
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
`evaluation_inactive` counts windows while the controller is outside stable
enforce mode. `missing_window` identifies invalid or missed evaluation windows.
Raw engine diagnostics distinguish `raft_engine_wal_write_bytes_total` stages
(`uncompressed`, `aligned`, and `file_write`) by writer (`sync`, `async`, `cli`).
The latter two differ because each write includes a reusable EOF page. These
counters aggregate copies within a writer kind and are not device bandwidth.
`window_compaction_overlap_seconds` records how much of the closed observation
window overlapped background WAL compaction, including its read, encode, write
and sync work. It is observation only: it does not gate baseline learning or
pressure decisions, and it must be read together with the learning counters
when judging whether compaction polluted a sample. Observation starts when the
Store enables batch observation, so a compaction that finishes before binding
is not covered; overlap zero is not proof that no compaction ran. This is a
per-window overlap, not a per-unit join: a long batch that completes after
compaction ended can still have been delayed by it. Use these counters with
compaction duration to explain changes in epoch progress.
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

The dashboard shows two P99 panels side by side for the selected Store and keyspace.
`tikv_tenant_store_limiter_wait_seconds{path,keyspace}` measures only the Store
wait for granted writes. In Observe, `legacy` is the original StoreLimiter
delay. In Enforce, `limited` and `bypass` identify the managed admission path.
Stable Legacy emits no samples.
`tikv_tenant_store_limiter_acquire_seconds{outcome,keyspace}` additionally
records each observed completed acquisition or dropped acquisition future, with bounded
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
completion throughput, and the metric registry does not narrow enforcement.
In enforce mode, `offered` includes queue rejections after Region eligibility
and any ledger handoff. Policy
gauges are meaningful while managed or observing; legacy mode stops shadow
classification and may retain the last policy values.
The existing `tikv_scheduler_write_flow` gauge measures legacy bucket traffic;
use the new `granted` byte counter for enforce-mode grant rates.

The controller only covers local foreground writes through this control point.
It cannot directly throttle replicated follower traffic, background work or writes
already admitted downstream. RegionLimiter may still delay victims independently.
WAL observations constrain performance-probe eligibility. Raft IO feedback observes
local physical writes; the removed callback-ready feedback no longer supplies
quorum-latency evidence. Each Store uses its local Raft IO signal to limit its own
foreground writers, so remote quorum delays alone do not trigger this feedback.
Backend fairness cannot preempt an already formed persist batch, and this limiter
cannot guarantee victim bandwidth or latency when all tenants must limit.
