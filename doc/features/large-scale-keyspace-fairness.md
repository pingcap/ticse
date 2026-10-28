# Bounded keyspace fairness

The unified read pool, write scheduler, and HTTP coprocessor worker share
`YatpKeyspaceFairQueue`. Its active-set mode isolates heavy keyspaces without
allocating a fair-queue group for every tenant that recently sent a request.

## Configuration and scope

Set `max-active-keyspaces = K` in the relevant pool's fairness configuration:

| Pool | Configuration |
| --- | --- |
| Unified read pool | `readpool.unified.keyspace-fairness.max-active-keyspaces` |
| Write scheduler | `storage.scheduler-keyspace-fairness.max-active-keyspaces` |
| HTTP coprocessor worker | `coprocessor-fairness.max-active-keyspaces` |

The default, `0`, preserves one group per keyspace. Values from 2 through 32
select at most K active members and `S = floor(K / 2)` shared lanes; 16 is a
starting point for workloads with one or two heavy keyspaces. These settings
require restart because changing S changes lane assignment.

This mode changes group selection and metrics aggregation. It preserves each
pool's execution and admission policies, including the read pool's global CPU
gate. It provides work-conserving scheduling, rather than a per-tenant CPU cap
or end-to-end accounting for Raft and apply work. All groups have equal weight.

## Groups and resource shares

Active keyspaces have dedicated virtual-time (VT) ledgers. Other keyspaces hash
into stable shared lanes. Tail keyspaces keep no dedicated scheduling group or
persistent classifier entry; existing admission state still tracks in-flight
tasks. Routing reads an `ArcSwap` snapshot sorted by keyspace ID.

Each lane is an ordinary fair-queue group. Its inner queue uses the pool's
existing policy: multilevel ordering for reads, FIFO for writes and HTTP cop
work. Keyspaces sharing a lane have no individual fairness guarantee.

With S backlogged lanes and b backlogged dedicated groups, the lanes receive
`S / (S + b)` of steady service. For K = 16 and S = 8, one or two dedicated
competitors leave the lanes about 89% or 80%. Idle capacity remains available
to any runnable group.

S must remain below K: a tenant inside a lane cannot consume more than that
lane's share, so too many lanes can prevent it from reaching the `1/K`
promotion threshold. Choosing K/2 lanes gives detection headroom for the
intended workload while spreading queue contention and pre-promotion backlog.
Many simultaneously busy dedicated groups can still prevent further promotion.

## Usage and classification

Measured poll usage is separate from VT adjustments such as precharge and lag
clamping. The existing `use-wall-time` setting chooses wall or thread CPU time.
Active members are counted exactly; tail usage increments exact lane counters
and generates weighted sample records.

A push can run classification at most once per second, using a CAS gate and a
single tick-state owner. Classification uses the latest observed window:

1. Sum active usage and lane-counter deltas. Use
   `total_eff = max(total_used_us, elapsed_window_us)` so an almost idle pool
   does not promote tiny workloads solely because the denominator is small.
2. Estimate tail usage from the reservoir below. Consider candidates with
   `estimated_used_us >= ceil(total_eff / K)`, heaviest first.
3. Admit candidates into free slots. When full, replace the lowest-usage member
   only if its usage is below half the promotion threshold.
4. Prepare promoted groups, then publish a new routing snapshot if membership
   changed. Reuse counters for retained active members.

There is no other demotion: an active member that becomes light keeps its slot
until replacement is needed. The half-threshold replacement rule limits
flapping. Detection usually needs one or two ticks with continuing submissions
and representative samples; it is not a latency guarantee.

### Bounded tail sampling

Each lane attributes crossed 1ms usage boundaries to the poll crossing them:

```text
prev = lane.used_us.fetch_add(used_us)
quanta = (prev + used_us) / 1000 - prev / 1000
if quanta > 0: reservoir.record(keyspace_id, quanta)
```

A reservoir retains at most 1,024 weighted records. It keeps the first 1,024;
for input record n thereafter, draw j uniformly from `[0, n)` and replace slot
j only if j < 1,024. Sequentially, each record has retention probability
`min(1, 1024/n)`. Records can represent different usage amounts, so estimate
per-keyspace usage as `sum(retained_quanta) * 1000 * n / min(n, 1024)`.
The exact active/lane denominator is not scaled. This avoids capping candidate
usage when a busy window produces more records than the reservoir can retain.

Each fixed `AtomicU64` slot packs a 32-bit keyspace ID and a nonzero 32-bit
quantum weight, saturating the weight at `u32::MAX`. Selected records overwrite
their slots directly. Concurrent writes may finish out of order, so an older
record can replace a newer one; this approximation avoids per-slot locks and
sequence tracking and does not promise strict concurrent uniform sampling.

Producers hold an `ArcSwap` guard while recording. A tick switches between two
reused buffers, then waits for old guards before aggregating and clearing the
retired buffer. New-window producers continue meanwhile. The arrays occupy
16 KiB total, excluding counters and containers. A paused old-window producer
can delay classification. Each generated record adds a shared count update;
after capacity is reached, it also requires random selection.

Sampling variance matters near the threshold, especially with unequal weights.
Fixed quantum attribution can also correlate with periodic poll ordering;
reservoir replacement cannot recover records that attribution never generated.

## Membership changes and queued work

Before publishing a promotion, initialize its dedicated group at least at the
current maximum VT and reduce its former lane to the lag floor. Otherwise a
new group's catch-up credit would favor the heavy tenant, while its old lane
would retain the heavy tenant's historical charge and delay light neighbors.

Tasks remember the group selected at enqueue. When a pop finds a lane task
whose keyspace is now active, it moves that task to the dedicated group and
continues selecting. This keeps a pre-promotion burst from holding the lane's
turns while the lane's other keyspaces wait behind it. Each pop moves at most
32 slices; beyond that budget it dispatches the selected slice from the lane to
bound migration work.

Transfers preserve the original enqueue timestamp and dispatch-counter
snapshot. Only slices returned to workers update dispatch counts, waited-slice
counts, and scheduling-interval observations. Migration pushes occur after the
registry read lock is released, avoiding reentry or group creation under it.
The moving worker remains responsible for progress if it temporarily removes
the last queued slice; task conservation is unchanged.

Each poll is charged to the group its dispatch popped the task from, which the
queue records in the dispatch context; a poll outside a keyspace fair-queue
dispatch falls back to the keyspace's current group. A poll's precharge and
completion both use that group, so a membership change cannot split one poll's
charge. An evicted member's queued tasks therefore finish in their old
dedicated group while advancing its VT, instead of running ahead of other groups
and charging their new lane. A push using an old snapshot may still reach or
recreate that group. Idle groups use
normal inactive cleanup, including groups belonging to idle active members.
Retired groups and metric handles can outlive membership changes: K+S groups
and K+1 metric targets describe current membership, not strict instantaneous
bounds during churn. The group-count gauge includes these retained groups.
Capping K at 32 keeps the promotion threshold at no less than about 3% of pool
usage, so replacement, and therefore the number of retained groups, stays rare
in practice; retained groups are removed by inactive cleanup within about three
minutes after they drain.

Old and new slices may interleave across promotion. Scheduler correctness
continues to rely on latches; FIFO is per group, not across a lane-to-keyspace
move. See the [write-scheduler contract](scheduler-keyspace-fairness.md).

## Metrics and validation

`KeyspaceMetricsKey` labels dedicated work by keyspace ID and merges all lanes
under `keyspace_id="tail"`. Active-set read-pool rejection counters instead use
`keyspace="-"`: these counters are never unregistered, so labeling changing
members individually would accumulate series. Traditional fairness retains
its numeric rejection labels.

Pool metrics expose active membership, promotions, replacements, migrations,
and registered group count. Membership is not the count of currently heavy
keyspaces because light members remain until replaced. There is no discarded
sample metric. See [metric definitions](../../components/tikv_util/src/yatp_pool/metrics.rs).

Classifier and queue tests cover reservoir scaling and window isolation,
promotion/replacement, initial VT, backlog migration, dispatch accounting,
concurrent task conservation, and the legacy mode. Configuration tests cover
0 and the supported nonzero range. See the
[classifier](../../components/tikv_util/src/yatp_pool/active_keyspace.rs) and
[queue implementation](../../components/tikv_util/src/yatp_pool/mod.rs).

The read-pool CPU load test compares legacy and active-set fairness with a
heavy tenant and many light tenants. It is ignored by default; run explicitly:

```bash
cargo test -p tikv --lib read_pool::keyspace_fairness_load_tests -- --ignored --nocapture
```

Debug load results are not a release-throughput guarantee. Before production
enablement, benchmark release builds at representative worker counts and QPS,
including promotion bursts and latency of light tenants sharing a hot lane.
