# Tenant-aware StoreLimiter with memory feedback

This stage implements tenant-aware foreground admission using Store memory
feedback. Physical Raft IO feedback is a separate dependent change. The complete
proposal and experimental results remain available in the
[design](https://pingcap.feishu.cn/wiki/RZgHw7TbbiiQPrkDSOPcYl16nte) and
[test report](https://pingcap.feishu.cn/wiki/WIRCwjtfkiCVpDk6flOcxU51nUc).
The report's IO results require that later stage and do not describe this stage.

## Request path and ownership

The path is latch acquisition → snapshot/MVCC preparation → Region eligibility
→ tenant Store admission → Raft submission. Waits suspend the future and retain
its latch and prepared data. The byte charge is the existing prepared-write size,
including the existing transaction-file charge. A snapshot contained within one
API V2 keyspace supplies its keyspace. In a spanning Region, ordinary API V2 point
writes such as Prewrite and Commit use the request context's keyspace. For
Region-level lock resolution, pessimistic rollbacks, and resumed lock batches,
the common prepared-key prefix determines attribution. These commands fall back
to the Region keyspace if the prefix is mixed or unrecognized. File-backed
writes also use the Region keyspace.

Legacy Store and Region delays overlap. In Enforce, the Region wait finishes
before requesting Store credit. Region-blocked requests cannot reserve the
managed bucket. Follower replication, background work and already admitted
writes do not pass through this local foreground admission point.

Each grant has one request-owned receipt. Cancellation before submission refunds
once, including cancellation after selection but before receipt delivery. A
terminal success retires the receipt. A known failure after submission refunds
legacy Store and Region charges but retains the managed Store charge. Terminal
`Undetermined` retires the receipt and retains both Store and Region charges,
because the write may have taken effect. A submitted stream that closes without
a terminal event retains its outstanding receipt and scheduler latch until
restart; it continues to block ledger handoff.

Mode changes drain old requests, receipts and debt before changing the accounting
owner. Stable Legacy registers each request and closes registration on mode
changes using the same atomic word. Its receipts include writes waiting on a
Region and submitted writes awaiting a terminal result. It skips tenant
attribution, metric registration and the controller mutexes. Observe admits
new writes on the legacy ledger while collecting measurements. Enforce waits
for all existing Legacy receipts and Store debt before taking ownership.
New writes wait in the bounded transition queue under their original
deadlines. A Legacy-to-Enforce transition with a stale memory sample continues
using Legacy until the asynchronous sampler publishes a fresh observation.
Neither a mode change nor a rate/membership change forgives debt.

## Memory budget and tenant selection

The original StoreLimiter remains the authority for the memory feedback curve.
The foreground sampler reads live memtable accounting independently of slower
storage statistics. Both paths preserve the scan's original timestamp; a delayed
older scan cannot replace or refresh a newer observation. Busy or changing shards
cause the sampler to retain the previous observation and its timestamp.

The effective budget `B` combines the original memory rate with a learned
memtable-growth cap. Growth feedback uses actual memory observations rather than
prepared-write byte estimates. Sustained growth lowers the cap; clearing it
requires sustained low demand without queued work or debt. A flush does not
immediately erase the learned cap.

With finite `B`, the policy limits the largest local contributors first, grouping
similarly loaded tenants. Estimated bypass demand `U` is the larger of the bypass
set's aggregate one-second and five-second grant rates. Limited tenants share
`L = max(0, B - U)`. Each keyspace preserves FIFO; virtual granted bytes choose
between eligible keyspaces. All grants remain accounted, including bypass.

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

Positive credit is bounded by `L × burst-window`. A legal write larger than token
capacity can consume its full charge as debt when the normal eligibility rules
allow it. No second limited write borrows before debt is repaid. Token service
runs independently of the slower classification interval.

Limited tenants remain for at least ten seconds. Exit trials reserve aggregate
bypass demand before opening bypass; old queued work receives its original
limited grants first. Trials observe new traffic for five seconds. Renewed demand
or unsafe bypass load can abort a trial; global pressure cancels all trials.
Outstanding receipts and debt preserve their original accounting.

Hard memory pressure, process-memory pressure and insufficient projected memory
headroom trigger all-tenant fallback. A memory sample stays fresh for three
seconds. During a sampling gap the controller holds the last effective memory
budget until six seconds after the last valid observation. Beyond that age, or
without a valid observation, it uses the Store minimum and enters all-tenant
fallback. Recovery from emergency fallback requires fresh healthy observations,
a protection hold and gradual budget recovery while work or debt remains. If stale
sampling cut the budget to the minimum, five seconds of fresh, non-increasing
usage above 95% and below 100% of the soft limit permit a demand-driven increase
of at most 10% per second after the hold. Increased usage restarts the sample
window. Full release still requires the existing healthy window at or below 95%.

A full tenant metadata table rejects writes that require a new entry. Existing
tenants continue under the current Store memory curve and learned growth cap.
After 60 seconds of inactivity, a keyspace with no queue, receipt or exit trial
can release its slot. While Store tokens are owed, a keyspace ahead of the
Store admission queue's virtual floor keeps its slot to preserve grant ordering.

## Queue bounds, cleanup and large writes

Policy metadata is capped at 4096 keyspaces. Pending bytes and request counts are
bounded at Store and tenant level, including mode-handoff waits. When a tenant
has no pending bytes, one request may exceed its share within the Store budget.
Ordinary writes leave 32 Store request slots and 1% of Store pending bytes, up to
1 MiB, for trusted transaction cleanup. The managed tenant queue also leaves one
request slot. Cleanup can use remaining Store bytes when its ordinary tenant
share is exhausted. Eligibility requires an explicit cleanup command preparing a
lock removal or transaction-file finalization. Cleanup still uses normal grant
ordering and token accounting; the Store-wide pending bound never increases.

A legal prepared request above its empty ordinary queue budget can receive an
immediate grant only when no managed/handoff work is waiting, no previous
oversized direct receipt is outstanding, and ordinary grant rules allow it.
Record its full offered demand before deciding; preserve its full in-flight and
limited-byte charge without adding pending bytes. Otherwise return retryable
Busy without retaining another payload queue. Completion/refund retires the
exclusive oversized slot; nonterminal stream closure retains it.

The original scheduler already allowed repeated Busy under sustained overload:
it checked existing Store/keyspace running bytes, without adding the incoming
request size or preserving priority across retries. The new oversized path is
stricter when the ordinary queue budget is smaller than one prepared write,
because pending managed/handoff work must be absent. Keeping the ordinary budget
large enough for the largest prepared write avoids that additional restriction,
but does not guarantee admission to a full queue. There is no reservation or
starvation-prevention mechanism. Pending limits are not total in-flight memory
limits.

## Configuration

```toml
[storage.flow-control]
tenant-aware-mode = "legacy"
tenant-aware-burst-window = "10ms"
```

`legacy` is the default. `observe` computes tenant classifications while using the
legacy ledger. `enforce` applies tenant admission. Observe and Enforce require
enabled flow control and a positive Store soft memory limit. Both settings
support online updates; the burst range is 1ms through 1s. An update validates
all supplied values before mutation. Burst changes settle elapsed refill using
the old window, then clamp positive credit; increasing the window does not fill
the bucket, and shrinking it does not erase debt. Setters do not grant requests.

This stage has no Raft IO feedback setting, batch observer or WAL pressure
binding. Existing Raft IO fairness and writer safety retain their original
behavior. No independent WAL-rate controller is introduced.

## Observability

Standard and Serverless TiKV Details include a Tenant-aware Store Limiter row.
Store Admission Budget shows the original memory-feedback rate, growth cap and
effective `B/U/L` budgets. Other panels cover grants, waits, outcomes, memory
pressure/fallback, membership, queues and mode transitions. Scheduler WriteDetail
separates latch, MVCC preparation and throttling time.

The StoreLimiter metric registry retains at most 128 named tenants plus `other`.
An acquisition fixes its metric identity; later registration of the same tenant
cannot move an older overflow request's bytes or waits into the named cohort.
Requests pin entries across Region waits, handoffs and engine IO. Unpinned labels
idle for five minutes are reclaimed, including their Prometheus children, on a
30-second sweep cadence. This bounds live labels, not historical Prometheus
series. Re-registration starts fresh counters. Metric reclamation never changes
policy attribution or admission.

Byte events distinguish offered, granted, completed, refunded, retained,
legacy-reserved, legacy-refunded, undetermined and unknown outcomes. Grants are
recorded at selection, before the future resumes; they are not completion
throughput. The Store wait histogram groups granted writes by keyspace and admission
path on each Store. Observe reports the original StoreLimiter delay under
`legacy`; Enforce reports `limited` or `bypass`. This measurement excludes
Region eligibility and ledger handoff. The adjacent granted acquisition P99
panel includes both. Acquisition
histograms include Region eligibility and handoff, with granted/deadline/full/
cancelled outcomes. Stable Legacy emits no per-keyspace series; existing series age out normally. Legacy may retain stale policy gauges; budget and membership
gauges are meaningful while observing or managed.

## Validation boundaries

Regression coverage includes memory growth/fallback and exit trials, freshness,
mode/burst updates, cancellation and receipt settlement, cleanup unlock after the
ordinary queue fills, oversized immediate grants, and fixed metric identity.
An IO-saturated device can still delay all tenants: this stage does not impose an
IO-derived rate cap or preempt an already running persist batch. Separate
base-versus-head measurements are required to quantify default-path overhead.
