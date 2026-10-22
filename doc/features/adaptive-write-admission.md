# Adaptive foreground write admission (experimental)

CSE can bound foreground writes before scheduler latches. With the experimental
dynamic ceiling enabled, one finite Store admission rate is divided into equal
nominal guarantees for active keyspaces and a fair elastic remainder. The rate
responds to Raft IO, Store LSM, and apply pressure. The default is **off**.
Admission does not coordinate remote voting followers or isolate physical disk IO.

```toml
[storage.write-admission]
mode = "off" # off | dryrun | auto; online configurable
max-wait = "3s" # startup only; must be in (0s, 60s]
enable-detailed-diagnostics = false # online; only for calibration tests
max-inflight-commands-per-worker = 4096 # startup only; multiplied by scheduler-worker-pool-size
key-cost = 588 # online calibration override; requires Off/DryRun and drained accounting
request-cost = 26773 # same restriction; change mode and drain before changing costs

[[storage.write-admission.tenant-ceilings]] # legacy experimental policy; mutually exclusive with dynamic-ceiling
keyspace-id = 3
cost-per-sec = 41943040 # relative admission cost/s, not physical disk bytes/s
burst = "20ms" # maximum idle credit; oversized commands can borrow <= 250ms
```

The configuration lives beside the scheduler's existing storage controls.
`dryrun` observes actual commands and pressure without allocating a shadow queue,
waiting, or rejecting requests. It is useful for checking estimates and signals,
but cannot validate the closed-loop behavior of `auto`.

## Store flow-control enforcement

The CSE Store memtable limiter can be disabled independently at startup:

```toml
[storage.flow-control]
enable = true
store-limiter-enabled = false # default true; startup only
```

Store enforcement requires both flags. Region memtable/L0 limiters still follow
`enable`. Disabling only `store-limiter-enabled` preserves the configured Store
soft/hard limits, their validation, and periodic Store LSM pressure observations
used by admission. Leave those limits unchanged when comparing admission with
Store enforcement: zeroing or raising them changes the feedback reference too.
AC mode is independent; in Off/DryRun this switch does not provide AC protection.
The existing memtable quota gauge remains zero when Store enforcement is off;
that does not mean the memtable usage or LSM pressure source is unavailable.
This switch supports controlled validation and does not establish that the
current AC policy safely replaces StoreLimiter.

Dynamic Auto retains fast memory feedback even when Store enforcement is disabled.
With Store enforcement enabled, it additionally combines
early memory regulation with the independent Store emergency guard. One-second
O(1) observations count Arena allocation capacity and Crossbeam retained-object
estimates, including reader-held retired generations, independently of the
legacy heartbeat/submitted-size gauges. Positive growth projected across
observation/response latency continuously reduces the single R; predicted
exhaustion closes elastic before private service. Full pauses are reserved for
extreme process-memory risk or stale observations, not memtable hard occupancy
alone. Private service reopens before elastic. Apply/flush never wait on the
guard, and old writes cannot be retracted. This is not an absolute memory bound
or follower fan-in coordination.

`storage.write-admission.dynamic-ceiling.process-memory-emergency-usage-ratio`
is startup-only, defaults to 0.95, and must be finite and in (0, 1). It uses the
TiKV cgroup/system memory quota, independently of memtable soft/hard. Its pause
requires stalled allocation reclamation; a final boundary halfway to 100%
protects against real exhaustion even if tiny releases still occur. Detailed
trigger, staged recovery and rate validation rules are below.

The smooth rate curve uses one anchor per pressure episode; unchanged occupancy
cannot repeatedly spend another multiplicative cut. Unused private guarantees
are not a lower capacity estimate. Equal guarantees shrink proportionally only
when sustained growth threatens headroom after old elastic grants retire, with
renewed confirmation after each cut. A nearly flat plateau above soft must not
keep shrinking the partition.

A permit records Store ownership at grant. Owned requests skip only the later
Store byte consume/refund, preserving RegionLimiter. Off/DryRun and unowned
requests keep the legacy path; handoff refreshes its curve before publishing
the new mode. The current startup flag does not enable protection when false.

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

The Store command-count cap scales with the startup scheduler worker count.
It includes granted work waiting for latches or asynchronous completion, not
just currently executing polls. The existing estimated in-flight byte cap
remains half of `scheduler-pending-write-threshold`; increasing the count cap
does not increase this byte cap, R, burst credit, or private guarantees. A permit
stays owned through pipelined early responses until true command completion.

## Budget and fairness

| State | Behavior |
| --- | --- |
| Bootstrap | A history-free cold start uses a finite initial rate. Later idle periods, mode changes, and unknown samples retain the current rate and debt. A bounded Store-wide probe can gather evidence when its safety checks pass. |
| Open | No unresolved pressure restriction, but the finite Store rate and tenant partition still apply. Idle time does not increase the rate. |
| Regulated | One or more confirmed pressure causes have reduced the Store rate. Recovery depends on which causes remain and on fresh, executable demand. |

The controller maintains one finite Store rate `R`. IO/WAL, Store LSM, and apply
keep their own samples and pressure states, then submit candidates to one action
arbiter. One decision changes `R` at most once, even when several domains report
pressure together. Normal IO pressure first reduces elastic capacity. It can
reduce the equal guarantees only after old elastic work has retired and new
guarantee-only traffic still creates backlog. Confirmed LSM or apply safety
pressure can reduce the guarantees sooner. An IO stall pauses elastic grants and
large-command probes; explicit global safety pressure can stop all new grants.

Reopening a stalled elastic lane does not increase `R`. The lane separately
retires the admission grants and physical IO envelopes present when it closed,
then confirms one second of fresh, low live/completed latency and bounded
queueing (mean at most 64 KiB, live at most 256 KiB). Completed IO must keep
making progress; a genuinely idle source can instead confirm no new submissions.
Small batch oscillations within these bounds do not restart confirmation.
Private grants continue while the lane admits one single-flight, metered
restart probe through the existing probe-debt ledger. Ordinary elastic refill
resumes only after that grant completes and fresh physical IO confirms its
post-completion watermark has retired. Restarting preserves existing debt and
does not seed credit. Closed-lane observations and the reopening tick cannot
earn an upward rate probe; its longer healthy-demand window starts after
service resumes.

Every active keyspace has the same nominal guarantee `G`. With `N` active
keyspaces, effective private rate is `g = min(G, R/N)`, aggregate private rate
is `N*g`, and elastic rate is `E = R - N*g`. A keyspace remains active while it
has pending or in-flight work and for a short idle grace period. Token-waiting
keyspaces remain in `N`. Private token and elastic token/debt are separate;
ordinary elastic work cannot spend another tenant's unused private credit. A
private-eligible head can bypass an elastic reserved head. Each tenant keeps FIFO
order and elastic virtual service increases by `cost/weight` after a grant.

Normal private credit is bounded by its effective guarantee rate times
`tenant-guarantee-burst-window`. Shared and per-tenant elastic credit use the
shorter `elastic-burst-window`, so a wider private burst does not let an
offender borrow a larger shared batch. The Store total bucket is bounded by
`aggregate guarantee rate * tenant guarantee window + elastic rate * elastic
window + one protected-command guard`. An eligible large command may borrow at
most its corresponding elastic rate times
`large-command-debt-limit-window`. The latter defines a debt limit, not a
repayment deadline. A command above
`guarantee-eligible-command-cost-threshold` uses elastic or a bounded probe.
Only a cost above `admission-command-cost-limit` is a permanent admission size
error. A legal command too large for the current ordinary envelope waits until
credit/rate changes, qualifies for a Store-wide single probe, or reaches its
deadline. Probe cost is charged once to a separate debt source, never to private
tokens. The next probe requires actual completion, repayment, a 250 ms gap,
fresh safety evidence, and no pending private-eligible demand.
Before the first probe, the physical Raft IO queue must remain drained across
fresh sampler ticks for 250 ms. After observed Raft IO pressure or a live stall,
an idle-only probe waits for five quiet seconds; a fresh healthy completed
window may permit it sooner. Low-sample or idle evidence can reopen a bounded
probe or a stalled elastic lane, but never by itself increases `R`.

The older `tenant-ceilings` config remains as experimental compatibility for
tests without `dynamic-ceiling`; it is mutually exclusive with the new dynamic
mode. It does not participate in the common guarantee design.

The existing scheduler pending-write threshold is divided equally between pending
and admitted command memory. A tenant may use 30% of the pending half. In-flight
count is bounded by `max-inflight-commands-per-worker` (default 4096) multiplied
by `storage.scheduler-worker-pool-size`: four workers allow 16384 commands across
all keyspaces. This is one Store-wide limit, not an individual worker queue cap
or a per-tenant allowance. Zero and overflowing limits are rejected at startup.
At most 8192 tenant records exist. These are resource bounds, not throughput
settings. With Store protection enabled, dynamic admission uses the memory
emergency policy below. Legacy admission and disabled Store protection retain
the existing process-pressure gate. Deadlines expire in every protection state.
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
| Raft IO/WAL | The recent one-second physical persist, channel/pending wait, batch size, and live queue age are the preferred feedback. The coarse WAL batch lifetime/busy signal is a fallback in the same IO domain, not another independent cut vote. |
| Apply | Committed batch lifetime through apply completion, including queued/paused/split work; age or completed interval peak >= 100 ms. |
| LSM | Combined Auto uses one-second allocation observations and continuous soft→hard rate contraction: elastic shrinks first, sustained overload may shrink equal guarantees, and only extreme/stalled recovery or stale observations pauses every grant. Without dynamic admission, compatibility feedback retains the roughly 10 s Store usage source. Region pressure stays with RegionLimiter. |

Fast observations run every 100 ms. Ordinary Raft IO cuts require three consecutive
disjoint pressured one-second windows; missing or unpressured windows reset the
confirmation. Apply needs about 300 ms of sustained evidence,
and each fresh LSM generation can trigger at most one safety cut. Fast samples
expire after about 500 ms, LSM after 30 s. Unknown evidence cannot establish
healthy recovery. A cut waits for its required cooldown and retirement of the
pre-action grant and Raft work before using new feedback, except when an explicit
safety action must run immediately. CPU utilization alone is not a pressure
signal. The initial feedback thresholds still need workload validation.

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

The coarse WAL fallback treats a pressure age of at least 20 ms with at least
80% busy time as pressure; below 50% busy permits recovery, and the middle band
holds. Zero-length or stale WAL windows are Unknown. Detailed Raft IO feedback
uses the configured persist and queue pressure/recovery thresholds, live ages,
sample count, and queue growth. Histogram P99s are bucket upper bounds for
diagnostics and recovery; pressure uses the bucket lower bound so rounding
cannot confirm a threshold crossing. A quantile whose bucket spans the threshold
is Hold. Sparse persist windows keep their observed-max pressure guard. The
consecutive confirmation and its pressure signals are exposed alongside the
upper-bound metrics. Live stalls retain the fast elastic/probe gate, without
waiting for three complete windows. Low sample counts can establish pressure or
Hold, but cannot prove healthy capacity. Completed latency above a service
floor without a growing queue must not trigger repeated blind cuts.

IO-origin recovery requires old work retired, fresh low persist/queue/live
latency for about five seconds, and at least three windows of genuinely
rate-constrained demand. Apply-only recovery retains the stricter IO health
checks; its historical work point is a recovery hint, not another budget.

For the uncombined policy, after Store LSM has reduced R, bounded upward probes use the periodic-demand
and small-queue checks below, independently of request-level tenant activation
or a missing historical work point. Each increase still requires fresh healthy
Apply and detailed IO observations and retirement of pre-action grants and Raft
work. It waits at least 20 seconds and two new LSM epochs after the previous
rate action's older grants and Raft work retire. The latest three Store usage/soft-limit ratios, plus positive
endpoint growth projected over the next 20 seconds, must stay at or below 0.8.
This conservative headroom allows for collector lag and already-admitted writes;
it does not convert admission cost into memtable bytes or establish a hard
memory bound. This slow-source gate remains armed after the cut cause clears.
Each accepted probe raises R by 5%, then validates the slow source again before
another increase. A cut or mode switch interrupts outstanding probe validation;
Off/DryRun time cannot validate a probe. These uncombined compatibility rules do not add a second cut to combined memory
regulation. The combined path anchors a smooth occupancy curve to R once per
pressure episode, instead of repeatedly multiplying the same memory evidence.
Projected occupancy between soft and hard exponentially reduces the elastic
remainder towards the equal-guarantee partition. Each new source epoch can cut
R once, by at most 20%; ordinary soft pressure requires three seconds of
confirmation, while predicted exhaustion can act sooner. Earned private credit
and actual debt survive these cuts. Continued growth may proportionally reduce
private shares only after older elastic grants retire and five seconds confirm
private-partition overload. A stable plateau cannot repeatedly shrink them.
IO/apply and memory candidates still change only one R per decision.

The Store source separately records flush installation and actual allocation
releases, including retired generations. A flush does not prove reclamation
while readers still pin its memtables. Predicted exhaustion closes elastic and
large-command probes, preserving earned private service within R. Full pauses
require no allocation reclamation for five seconds together with process RSS at
`process-memory-emergency-usage-ratio` (default 0.95 of the TiKV cgroup/system
memory quota). Memtable hard pressure continues reducing private shares rather
than imposing an unconditional all-tenant stop. A final process-exhaustion boundary halfway from that ratio to
1.0 (97.5% by default) pauses independently of small reclaim events. Stale
producer observations also fail closed. Apply, flush and reclamation never wait
on this foreground guard. None of these boundaries is an in-flight reservation
or a strict allocation cap.

Fresh safe projections below soft and process usage below 98% of the emergency
ratio reopen private service after three seconds; positive growth is allowed
while the projection is safe. Elastic waits ten safe seconds and must also clear
ordinary process pressure. Reduced private shares may recover towards N*G before
elastic exploration, with fresh healthy IO/apply, retired old work and bounded
five-second steps. Memory capacity probes retain 20–80 second validation and
rollback/backoff. A completed flush plus actual reclamation back to the prior
probe's occupancy can validate the next step after five seconds, without
bypassing a failed probe's longer backoff. A brief soft excursion alone does not
roll back a probe. Health and physical retirement still gate every R increase.

A bounded upward probe, including recovery from an IO-only cut, recognizes
periodic batches whose elastic grants use at least 95% of their available rate
while a budget-blocked head exists for at least 25% of each of three windows.
Fresh physical feedback must have at least 200 persists, persist and queue P99
and live ages below their 500 us recovery thresholds, retired pre-action work,
and five seconds without pressure or stall. Queue growth is treated as a small
oscillation only while its one-second mean stays within 64 KiB and its live
size within 256 KiB.
Every rate change resets the evidence clocks. Raw queue growth still votes for
pressure cuts, while Apply-origin recovery keeps the stricter
queue-growth and demand checks.

WAL/apply observers are Store-wide and see followers and background work, although
admission controls only this scheduler's foreground commands. Heavy restore,
replication, ingest or compaction traffic can therefore keep foreground admission
restricted without being directly limited by it. L0/memtable occupancy is the
initial LSM proxy, not a calibrated compaction-debt model. Existing region/Store
Region flow control remains downstream. Store behavior follows request-lifetime
ownership in combined Auto, with the legacy path retained for other requests;
enforcement can be disabled separately for controlled experiments as above.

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
presence, keyspace ID, cost and age. The dynamic controller exposes the sole
finite `R`, its private/elastic partition, active tenant count and capacity
shortfall, per-domain decisions and action reasons, and separate ordinary/probe
debt. Actual grant/refund counters by lane must reconcile to total admitted cost;
completion throughput is an outcome, not a grant substitute. Keyspace metric
labels remain bounded. The full design is in the [Lark design document](https://pingcap.feishu.cn/wiki/F0eqwF13MiGiL6kl5yNc8fdKnCd).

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

Physical IO isolation additionally needs attribution and arbitration in WAL,
flush, compaction, ingest/restore and read paths. Foreground admission cannot
substitute for those physical controls.

## Experimental local dynamic ceiling

The startup-only target configuration has one Store rate and one common nominal
keyspace guarantee. The values below are experiment starting points, not
production defaults or physical disk bandwidth limits.

```toml
[storage.write-admission.dynamic-ceiling]
enabled = true
initial-store-admission-cost-per-sec = 209715200
tenant-guarantee-cost-per-sec = 20971520
guarantee-eligible-command-cost-threshold = 65536
tenant-guarantee-burst-window = "50ms"
elastic-burst-window = "20ms"
large-command-debt-limit-window = "20ms"
admission-command-cost-limit = 8388608
raft-io-persist-latency-pressure-threshold = "1ms"
raft-io-persist-latency-recovery-threshold = "500us"
raft-io-queue-wait-pressure-threshold = "1ms"
raft-io-queue-wait-recovery-threshold = "500us"
raft-io-stall-age-threshold = "10ms"
```

`initial-store-admission-cost-per-sec` sets finite `R` only when there is no
control history. It is not a manual maximum; idle, mode changes and stale
feedback preserve an existing lower rate and debt. Each active tenant receives
the same nominal `tenant-guarantee-cost-per-sec`, scaled equally when `R` is too
small for all active tenants. The command threshold only determines private
eligibility; it does not reject larger requests. The command limit is the
permanent Auto cost limit for one post-TxnFile TiKV command, not a SQL statement
or a physical Raft batch.

`tenant-guarantee-burst-window` allows each tenant to absorb a bounded short
request burst from its own guarantee. `elastic-burst-window` separately keeps
shared borrowing smooth. The Store aggregate bucket combines those two rate
partitions, so private capacity cannot be spent as elastic credit. An elastic
lane may overdraw by at most its own effective refill rate times
`large-command-debt-limit-window`; both the tenant and Store elastic ledgers
must admit the full charge. The window is a debt-size limit, not a time-based
forgiveness or repayment guarantee. When a legal command does not fit the
current ordinary envelope, it may wait for credit, use the single bounded Store
probe under fresh safe conditions, or hit its admission deadline. The probe is
never charged to private guarantee. Completed work remains charged, and only a
confirmed cancellation before execution refunds its original source.

The Raft IO fields are the pressure and recovery thresholds for completed
physical persist, channel/pending queue wait, and outstanding work age. The
controller requires a fresh complete feedback window and the action-specific
persistence, backlog, watermarks, and cooldown checks; crossing one threshold
alone does not change `R`. Local feedback does not attribute follower writes to
a leader's tenant and cannot coordinate voting-follower Stores.

Protected pending/in-flight bytes and slots come from the existing Store
resource limits, rather than per-keyspace configuration. The sum of private
burst, elastic burst/debt, outstanding grants and at most one probe must remain
bounded. RegionLimiter retains its downstream protection. Combined Auto uses
Store memory feedback and the emergency guard through admission, while retaining
the legacy Store curve for unowned requests. Validate steady overload, flush
degradation, restoration, accounting and both mode handoffs with fixed topology.
The `store_memory` gauges distinguish allocation bytes, projection, real grants,
rate cuts/probes and guard state; `store_flow_total` separately counts admitted
Store skips and legacy byte consume/refund visits. A skip is not a byte charge.

## Admission timing diagnostics

With detailed diagnostics and a write-path keyspace allowlist, request stages
separate `admission_prepare`, `admission_enqueue_to_grant`,
`admission_grant_to_dispatch`, and `admission_dispatch`. Preparation starts at
the existing admission timer before latch hashing. Enqueue timing starts inside
submit after acquiring the controller mutex; grant is observed immediately after
its decision returns. Dispatch measures the synchronous scheduler handoff after
the admission wait has been recorded. These boundaries overlap existing stages;
none is a pure token wait, and their percentile values must not be added.

`tikv_storage_write_admission_controller_lock_seconds{operation,phase}` records
mutex wait/hold with fixed call-site labels, publishing only after unlock.
`tikv_storage_write_admission_loop_duration_seconds{phase}` separates producer
sampling, feedback, metrics publication, dispatch, and queue draining. Its
`notify_to_resume` phase measures the earliest coalesced notification until the
notify branch resumes, including work before the loop awaits; it is not a
per-request runnable delay. The existing timer lateness remains a different
boundary. Detailed tenant block gauges distinguish memory and in-flight resource
gates, but periodic gauges cannot establish historical blocking durations.

Detailed producer windows retain in-flight/pending command and estimated-byte
peaks at every enqueue/grant. The `resource_window_max_commands` and
`resource_window_max_bytes` histograms preserve every completed window, normally
about 100 ms, even with slower scrapes; `resource_window_duration_seconds`
records actual window length. The ordinary resource gauges also expose limits.
The last-window and process-lifetime peak gauges retain exact maxima;
`resource_saturated_windows_total` counts windows that reached a hard resource
limit. It does not count blocked requests or imply a full window of saturation.

Requests in the startup write-path allowlist retain enqueue balances and
eligibility checkpoints for their tenant's FIFO head. Collection is bounded by
that allowlist (at most 16), not the entire pending queue. Diagnostic heap bytes
are included in request memory accounting. `request_queue_seconds` records one
whole queue duration grouped by its first observed constraint;
`request_observed_states_total` counts each state at most once per terminal
request. These states may overlap and do not partition time. Credit reasons
separate the Store total ledger, protected private reserve, tenant elastic
ledger, Store elastic ledger and closed/reopening IO lanes. Enqueue raw balances
precede the next policy refill; only head checks after refill identify credit
constraints. The observations never refill or charge ledgers themselves.

`request_max_credit_wait_seconds` is the largest existing timer estimate checked
for that request, not actual blocked time. Slow requests (queue >= 1 ms) log
their numeric checkpoints at most once per keyspace/command/second, with logged
and limited counters. IDs appear only in logs, never metric labels; no SQL or
key/value payload is logged. `permit_hold_seconds` measures grant through true
completion, including latch/async waits after an early response, and is published
after resource release. Requests keep their submission diagnostic cohort across
online diagnostic or admission mode changes; disabling does not erase live
ownership. All request-state and permit diagnostics require both detailed mode
and the existing write-path allowlist; the default-off path allocates no trace.

Fast exploration requires fresh projected allocation below
`soft - (hard - soft)/4`, healthy apply/LSM,
retired old work, and `R >= N*G`. Five disjoint IO windows must contain four
healthy windows, including the last two, and at least three with executable
credit-bound demand. One isolated Hold does not erase all evidence. Such a probe
raises R by 10%, at least five seconds after the previous action. Every action,
mode reset, unknown source, or safety-domain interruption discards this history;
old evidence cannot fund consecutive increases. It seeds no tokens and changes
only elastic allocation. After memory regulation, the first recovery still uses
5%; later low-water probes may use 10% without discarding regulation or rollback
history. Partition demand may replace utilization-based demand only when that
memory-regulated Store actually has waiting private or elastic work. Both demand
forms use the same bounded low-water IO history; evidence collected near soft
cannot fund a fast probe after a single low-water sample. Every increase retains
memory validation; an observed flush/reclaim response may shorten a successful
probe's confirmation as described above. Near soft, ordinary 5% recovery applies.
The existing shallow-queue guarantee-debt policy remains bounded and does not
bypass memory protection; memory-protected or IO-reopening service cannot create
new private debt. `store_memory{kind="recovery_ready"}` and recovery reason
`confirming_memory` distinguish memory confirmation from IO confirmation;
`regulated_history` remains set across successful recovery. `recovery_ready`
reports only the memory gate (and is true when that gate is inactive), not the
arbiter's final permission to raise R. IO feedback gauges
`exploration_partition_demand_windows` and `exploration_partition_ready` expose
partition demand in the same five-window history; their readiness does not
bypass current pending demand, memory validation, or old-work retirement.
After a confirmed rate cut, fast exploration additionally waits at least 20
seconds before collecting a new five-window history. Ordinary recovery keeps
its 5% step and memory validation/backoff; a short spike alone does not trigger
this backoff or a rollback.
