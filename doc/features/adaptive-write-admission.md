# Adaptive foreground write admission (experimental)

CSE can bound foreground writes before scheduler latches, using one adaptive
Store budget and equal-cost service across active keyspaces. Optional static
keyspace ceilings pace foreground grants; they do not provide a minimum service
guarantee or physical disk IO isolation. The default is **off**. An opt-in local dynamic IO ceiling additionally partitions
private tenant guarantees from elastic credit; it does not coordinate remote
voting followers.

```toml
[storage.write-admission]
mode = "off" # off | dryrun | auto; online configurable
max-wait = "3s" # startup only; must be in (0s, 60s]
enable-detailed-diagnostics = false # online; only for calibration tests
key-cost = 588 # online calibration override; requires Off/DryRun and drained accounting
request-cost = 26773 # same restriction; change mode and drain before changing costs

[[storage.write-admission.tenant-ceilings]] # startup-only experimental policy
keyspace-id = 3
cost-per-sec = 41943040 # relative admission cost/s, not physical disk bytes/s
burst = "20ms" # maximum idle credit; oversized commands can borrow <= 250ms
```

The configuration lives beside the scheduler's existing storage controls.
`dryrun` observes actual commands and pressure without allocating a shadow queue,
waiting, or rejecting requests. It is useful for checking estimates and signals,
but cannot validate the closed-loop behavior of `auto`.

## Cost and placement

Admission runs after TxnFile conversion and before latch acquisition/task-slot
insertion. It follows `need_flow_control()`: reads and the existing high-priority
recovery/cleanup paths bypass it. Resumed pessimistic locks that may already own
latches also bypass; a newly materialized write phase goes through admission.
There is no new client-controlled bypass setting.

Cost is `C = B + 588 * K + 26773`, where B uses the transformed command's existing
`write_bytes()` semantics and K counts explicit mutation/key operations. **588 (α)
and 26773 (β) are measured candidates, not accepted calibration defaults**. They
are relative weights, not physical IO bytes, calibrated
CPU time, or a SKU-to-bandwidth conversion. File-only prewrites have no explicit
mutations (K = 0); B includes the TxnFile size estimate. Files are not scanned to
infer row counts. Estimates outside the representable cost range are rejected in
Auto; DryRun only records the invalid-estimate outcome.

Queue accounting separately includes command/key/value capacities, secondary keys,
context, latch-hash storage, and retained TxnFile metadata. It does not use C or
on-disk file size as memory. Shared chunk indexes are conservatively counted in
full; independently bounded engine/block caches keep their existing controls.

## Budget and fairness

| State | Behavior |
| --- | --- |
| Bootstrap | One outstanding probe, at least 250 ms apart; memory/count limits still apply. Used after cold start, 30 s idle, mode changes, and unknown/stale pressure. |
| Open | No token-rate limit; keyspace fairness and memory/count caps remain active. Entered after 2 s of healthy evidence and completed bootstrap work, or healthy demand-free regulated operation. |
| Regulated | A shared cost bucket with 100 ms burst capacity. Initial R comes from actually admitted cost in the recent observation window. Pressure reduces R by 20%; healthy token-bound demand increases R by 5%, at most once per 500 ms. |

No positive rate floor and no zero-rate Critical state are used. A large request
is charged its full cost. It can overdraw a full bucket only with no prior debt
and at most 250 ms of repayment at the current rate. An ineligible large tenant
head does not stop other tenants; a selected token-blocked head reserves its turn
so small arrivals cannot continually bypass it. Requests that cannot fit the
current budget may time out, rather than accumulate unlimited debt.

Each tenant has FIFO order and a virtual-service counter. The eligible tenant
with least service wins; successful admission adds full C. A monotonic virtual
floor prevents idle/new tenants from accumulating credit. Active metadata includes
outstanding permits and disappears when the tenant has neither pending nor
in-flight work. Without a `tenant-ceilings` entry, there is no per-tenant rate
bucket. An optional entry limits only that keyspace's foreground Auto grants,
including while the Store budget is Open. Its token bucket refills at the
configured cost rate and stores at most `rate * burst` credit. Commands larger
than that may borrow up to 250 ms of debt, one at a time. Another tenant remains
eligible while a ceiling-blocked head waits. Off/DryRun do not enforce the
ceiling; mode changes preserve debt and discard positive credit. The setting is
for controlled experiments, not an estimate of physical IO capacity. It does
not provide a victim guarantee or limit follower/background work. There are no
top-K penalties or weights in this version.

The existing scheduler pending-write threshold is divided equally between pending
and admitted command memory. A tenant may use 30% of the pending half. In-flight
count is bounded by 64 times the configured scheduler worker count; at most 8192
tenant records exist. These are resource bounds, not throughput settings. Existing
global process-memory pressure blocks new grants while deadlines still expire.
Waiting callbacks are dispatched outside the controller lock, at most 64 per
worker turn. The effective admission deadline is the earlier of the command
deadline and `max-wait`.

A permit stays with TaskContext until execution actually ends, including after
pipelined/async-apply early responses. Completion releases resource reservations;
cost is refunded only if write processing never started. Mode changes preserve
old permits and debt, discard positive credit, and reject the pending backlog in
bounded batches. Shutdown/drop completes still-owned queued callbacks. The
scheduler callback API has no client-disconnect signal; abandoned queued RPCs are
reclaimed by their admission deadline or shutdown.

## Pressure feedback

| Domain | Source and initial guardrail |
| --- | --- |
| WAL | Batch lifetime from IO-worker enqueue through persistence, less overlap with the most recent intentional batching pause. This pressure peak >= 20 ms AND outstanding work during >= 80% of the sampling window means pressure; see below. |
| Apply | Committed batch lifetime through apply completion, including queued/paused/split work; age or completed interval peak >= 100 ms. |
| LSM | Existing 10 s usage collection: maximum of Store memtable usage, per-region memtable usage and L0 bytes relative to their configured soft limits. Ratio >= 1 is pressure. |

Fast observations run every 100 ms and need 300 ms of persistent evidence to
reduce the budget. Each LSM generation may cause at most one reduction; its age
and generation are preserved when read. Fast samples expire after 500 ms, LSM
after 30 s. Missing observers/thresholds are Unknown, never Healthy. Recovery
requires all domains healthy; CPU utilization alone is not a pressure signal.
These initial latency/feedback constants also need workload validation.

WAL busy time is the **union** of intervals with at least one unfinished batch,
not the sum of batch ages, EBS utilization, or CPU utilization. A sampler does
not infer it from the instantaneous pending count: completed bursts still count
toward the interval and retain their raw latency peak. Busy time alone cannot
distinguish intentional batching from a service bottleneck: queued batches can
keep it at 100% even when the disk is mostly idle.

Immediately before an actual IO-worker batching sleep, the worker records its
planned start and deadline. For each live/completed batch, pressure age subtracts
only the overlap with the **most recent one** of these intervals. It does not
subtract the configured minimum unconditionally or accumulate all historical
sleeps. Thus a batch waiting through one 50 ms batching pause and 1 ms of actual
service has raw age 51 ms but pressure age 1 ms. A batch spanning two such pauses
still has at least 50 ms of pressure age. Oversleep past the announced deadline
and persistence/queueing outside that interval continue to count, even without
completions. A new pause cannot erase a previously completed pressure peak.
Online configuration changes affect the next actual sleep, not previous samples.
Raw lifetime and busy time remain unchanged, and Apply receives no pause credit.
This is bounded batching-delay compensation, not physical IO utilization or a
promise that every remaining latency source is controllable by admission.

With WAL pressure peak >= 20 ms, busy time <= 50% allows recovery; (50%, 80%) is
`Hold`, which permits neither further WAL reductions nor healthy recovery. A
pressure peak below 20 ms is Healthy regardless of activity. All domains must still allow recovery
for two seconds; token-bound recovery remains gradual and grants no token credit.
LSM and Apply can independently cut the budget while WAL is in Hold. Zero-length
or over-500-ms WAL sampling windows are Unknown, not fabricated healthy samples.
The 80%/50% thresholds are experimental time-occupancy hysteresis, **not calibrated
device capacity or an instance-specific throughput floor**. Continuous stalls
remain busy without any completions and can still reduce the rate without a
positive floor. Resource/deadline caps remain responsible for short bursts.

WAL/apply observers are Store-wide and see followers and background work, although
admission controls only this scheduler's foreground commands. Heavy restore,
replication, ingest or compaction traffic can therefore keep foreground admission
restricted without being directly limited by it. L0/memtable occupancy is the
initial LSM proxy, not a calibrated compaction-debt model. Existing region/Store
flow control remains in place as downstream protection.

Metrics use the `tikv_storage_write_admission_` prefix: mode/state/reason, effective
pressure per domain, R/tokens, pending/in-flight usage, active keyspaces, admitted
and DryRun-observed cost, decisions, and pre-latch wait latency. Pressure gauges
encode Unknown=-1, Healthy=0, Hold=0.5, Pressured=1. Optional detailed diagnostics
(default off) expose raw peaks, WAL busy ratio and `pressure_peak_seconds`, source
epochs, budget transitions, and independent B/K/N with bounded keyspace labels for
calibration only.

For keyspaces selected by `storage.write-path-metrics-keyspaces`, the write-path
histogram separately records `admission_wait` for granted Auto commands and
`admission_reject_wait` for rejected commands, with matching lifecycle events.
The Store-wide `resources` gauge also exposes a token-blocked reserved head's
presence, keyspace ID, cost and age. These observations do not change admission
policy. The proposed tenant ceiling, guarantee and burst policy is described in
[`tenant-write-admission-proposal.md`](tenant-write-admission-proposal.md).
The dynamic IO-feedback algorithm and independent guarantee accounting are
specified in the [Lark design document](https://pingcap.feishu.cn/wiki/OWsZwPj0TiuNTekxHTfcHwgdnLb);
the implementation now supports the local Store phase described below.
Remote follower coordination remains a proposed extension.
Configured ceiling rate, burst capacity and current tokens are exported as
`tikv_storage_write_admission_tenant_ceiling{keyspace_id,kind}`. Grant timing
comes from `tikv_storage_write_admission_work_total{stage="admitted"}` when
detailed diagnostics are enabled.

## Validation and evolution

Deterministic controller tests cover cost fairness, idle rejoin, queue/in-flight
bounds, deadlines, large-request debt and head reservation, stale/independent
pressure epochs, reduction without a rate floor, recovery, and mode/refund
accounting. Scheduler tests check pre-latch waiting and DryRun behavior; producer
tests check split-batch lifetime, bounded batching-pause overlap, changing sleep
durations, retained completed peaks and stalls without completions. Sampler and
controller regressions distinguish 100%-busy batching from genuine stalls.
These tests do not establish production latency or the accuracy of α/β.

Before enabling Auto broadly, compare Off/DryRun/Auto with small KV, large values,
TxnFile and mixed batches, several backlogged tenants, idle/rejoining tenants,
slow WAL, paused apply, and slowed/recovered compaction. Check P99, total throughput,
cost shares, memory peaks, debt convergence and compounded downstream throttling.
Use these results to calibrate α/β and feedback guardrails. Cost-unit changes must
not mix old/new live accounting.

For multi-tenant resource control, extend this admission/permit boundary with
resource attribution and policy (weights, guarantees, ceilings). Physical IO
isolation additionally needs attribution and arbitration in WAL, flush,
compaction, ingest/restore and read paths. The foreground admission budget is one
layer in that direction; it cannot substitute for those physical IO controls.

## Experimental local dynamic ceiling

Enable this startup-only policy instead of `tenant-ceilings`:

```toml
[storage.write-admission.dynamic-ceiling]
enabled = true
bootstrap-cost-per-sec = 209715200
maximum-cost-per-sec = 419430400
burst = "20ms"
large-command-debt = "20ms"
max-command-cost = 8388608
persist-high = "1ms"
persist-low = "500us"
queue-high = "1ms"
queue-low = "500us"
live-stall = "10ms"

[[storage.write-admission.dynamic-ceiling.tenants]]
keyspace-id = 1
guarantee-cost-per-sec = 20971520
maximum-cost-per-sec = 20971520
weight = 1
protected-command-cost = 65536
reserved-pending-bytes = "128KiB"
reserved-inflight-bytes = "128KiB"
reserved-slots = 1

[[storage.write-admission.dynamic-ceiling.tenants]]
keyspace-id = 3
guarantee-cost-per-sec = 0
maximum-cost-per-sec = 419430400
weight = 1
protected-command-cost = 0
reserved-pending-bytes = "0B"
reserved-inflight-bytes = "0B"
reserved-slots = 0
```

These are IDC experiment parameters, not production defaults for every device.
The IO ceiling remains finite in Open. Regulated safety rate partitions into
private guarantee refill and remaining elastic refill exactly once. Below the
sum of nominal guarantees, guarantees scale proportionally and elastic stops.
Region-only LSM pressure stays with the existing Region limiter; dynamic mode
uses Store memtable pressure for the Store safety budget.

Each poll checks private-credit heads before an elastic-only reservation.
Guarantee guards and pending/inflight memory and slots are never lent. Private
credit is not charged against the shared elastic bucket or a mixed ceiling.
Commands beyond a finite cost/burst/debt envelope return an explicit size-policy
error, requiring upstream splitting or a policy adjustment. Rate/mode changes
settle old-rate credit, preserve debt and grant no positive token windfall.
Bootstrap still permits one bounded probe and does not promise a guarantee.

Internal feedback counts physical persist once per call, deduplicates channel
samples per envelope, and records unit pending samples. It retains ten completed
100ms slices, physical size-class latency, outstanding sequence watermarks and
live ages. Queue samples exclude only actual announced batching-pause overlap.
Two disjoint pressured seconds cut elastic by 20%; at least two seconds and
retirement of pre-action work separate cuts. Three live-stall ticks stop elastic.
Fresh low latency for five seconds plus three seconds of >=95% elastic grant
utilization and >=80% eligible backlog permit a 5% probe. Both completed latency
and current oldest/active-persist age must be below the low thresholds; bounded
byte-occupancy variation alone does not interrupt recovery. Utilization excludes
unstarted refunds, while grant/refund counters retain their separate coverage.
Regulated Store recovery uses the combined guarantee/elastic allocation and
actual utilization rather than the legacy shared-token marker. A fully used
elastic partition also establishes demand when private guarantee is unused.
Healthy recovery can grow through a guarantee shortfall or a Store partition
too small for an otherwise policy-sized head; such heads wait instead of
receiving a permanent size-policy error. `safety_command_blocked` records this
last condition. Credit and debt remain bounded while waiting. It consumes a
healthy, demand-bound IO window at most once, including when a guarantee
shortfall leaves no elastic lane. A tenant cap or a smaller IO ceiling does not
establish that the Store rate is binding. Idle, insufficient
samples, stale feedback and ineffective relief cannot cause unbounded recovery.
No P99 is used below 200 physical samples; low-volume pressure uses the completed
maximum and live age, and cannot establish healthy recovery.

Metrics with `raft_io_feedback`, `raft_io_size_class`, `io_budget`, `io_reason`,
`tenant_budget`, `tenant_block` and `lane_cost_total` suffixes under the existing
admission prefix expose the control source, independent ledgers, actual grants
and unstarted refunds without detailed diagnostics. Keyspace labels are bounded;
physical IO samples do not attribute replicated work to an admission tenant.
This local guarantee is an eligible admission share, not an end-to-end latency
SLO or a guarantee on other voting-follower Stores.
