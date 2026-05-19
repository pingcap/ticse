# Keyspace Foreground Write Path Rate Limiting Plan (Unified Version)

## background

This article combines the following two front-end write path designs:

- `doc/design/keyspace_foreground_write_throttle.md`
- `doc/design/keyspace_foreground_write_throttle_multi_mode.md`

At the same time, it inherits the skeleton of Zhou's multi-resource writing control scheme:

- Expose stress signals at various bottleneck points on the write link;
- Try to achieve `keyspace_id` level attribution for all types of resources;
- Unify access control at the scheduler write entry.

refer to:

- `doc/design/keyspace_write_path_rate_limit_plan_zhou.md`

The goals of this unified version are:

1. Retain the general direction of "multi-resource attribution + unified access to scheduler entrance";
2. Use unified `cost = bytes + α * keys + β` as the unit of measurement for front-end write access, replacing the `ops` / `bytes` two-dimensional token model;
3. Keep the penalty function based on `hotness` and use the smallest available decision in Phase 1;
4. Absorb hierarchical token bucket, Top-K rotation and token migration logic in `essential` mode;
5. Clearly provide more practical default values ​​and pressure measurement calibration methods.

## Target

1. Unify front-end write access at the scheduler entrance to avoid limiting current at each bottleneck point.
2. Dynamically adjust the refill rate of the token bucket according to the front-end bottleneck resource pressure. The greater the pressure, the slower the refill.
3. Allow the system to be oversold to a certain extent when pressure is low, and fall back quickly through AIMD when pressure is high.
4. Limiting a single keyspace should not exceed the dominant threshold of the system's load capacity for a long time.
5. When the consumption of multiple keyspaces is similar and the total amount exceeds the system capacity, we mainly rely on scheduling fairness and capacity expansion, rather than forcibly suppressing a certain keyspace.
6. Also supports:
- `premium`: There are few active keyspaces in a single store, usually no more than 10;
- `essential`: A single store needs to support up to about 2000 active keyspaces.

## non-target

1. Do not use the `RU_PER_SEC` observed on a single store as the direct quota of a single keyspace.
2. Phase 1 does not cover background debts such as flush, compaction, DFS, and object storage.
3. Instead of individually rejecting synchronization at each bottleneck point, wait or reject at the scheduler entrance.
4. The first version is not required to solve global fairness across stores; this article only discusses single-store front-end write access control.

## Core Principles

### 1. Pressure-driven refill, rather than directly rejected by pressure points

The main function of resource pressure is to affect the refill rate of the token bucket, rather than directly rejecting requests at the source of the pressure.

Advantages of doing this:

- Control plane unification;
- Behavior is more explainable;
- Can be compatible with fast path, queue waiting and early rejection at the same time.

### 2. Oversold is allowed, but must be reversed quickly

If token refill is always conservative, resource utilization will not increase.

therefore:

- A certain degree of oversold is allowed by default;
- Once the bottleneck resource pressure exceeds the high water level, it enters the multiplicative decrease stage of AIMD;
- The rollback speed must be faster than the recovery speed.

### 3. Limit dominant keyspace instead of statically cutting off all keyspaces

The goal of this article is not to statically cut each keyspace into fixed shares, but to:

- Allow keyspace to fully utilize idle capacity when the system is idle;
- When the system is over-pressured, additional compression will only be applied to keyspaces with an abnormally high proportion of current bottleneck resources;
- If the consumption of multiple keyspaces is close, the global refill rate is mainly reduced and relies on scheduling fairness and capacity expansion.

### 4. Model governance instead of two completely independent systems

`premium` and `essential` share the same access framework:

- Hard protective layer
- Global `cost` bucket
- Resource pressure monitoring
- active-keyspace queue
- Scheduling and writeback paths

What really differentiates by mode is:

- Implementation of keyspace governor;
- Status scale and indicator granularity;
- The definition of `dominant_threshold` and the application scope of penalty.

## Product model

Premium and Essential use the same write-admission flow. The differences below
describe deployment scale and observability expectations, not separate runtime
configuration branches.

| Projects | Premium | Essential |
|---|---|---|
| active keyspace / store | `<= 10` | `<= 2000` |
| Main demands | Fine per-keyspace isolation | Scalability under high-density tenants |
| keyspace governance | Unify Top-K + others (K defaults to 10) | Unify Top-K + others (K defaults to 10) |
| quantum allocation | equal quantum (all keyspaces are equal) | equal quantum (all keyspaces are equal) |
| others reserved | No reservation required when `active_count <= K` | Derived from `1.5 / K`; `0` when `active_count <= K` |
| `dominant_threshold` definition | The default is the same priority, use `default-dominant-threshold` | The default is the same priority, use `default-dominant-threshold` |
| penalty range | dominant keyspace in Top-K | dominant keyspace in Top-K |
| Indicators | Accepts finer-grained debug | Default Top-N + others |

### Premium

Suitable for scenarios where the number of active keyspaces is very small (usually ≤ 10).

Design goals:

- Shares the same set of Top-K + others governor with essential, K defaults to 10;
- When `active_keyspace_count <= K`, all keyspaces are in Top-K and do not need to be reserved by others;
- Currently, keyspace priorities are not distinguished, and all keyspaces use the same `dominant_threshold` / local refill rules;
- Queuing scheduling uniformly uses equal-quantum round-robin;
- Can accept higher per-keyspace status and debugging granularity.

### Essential

Suitable for scenarios with a large number of active keyspaces (up to ≤ 2000).

Design goals:

- Shares the same set of Top-K + others governor with premium, K defaults to 10;
- All keyspaces are equal, without priority, use equal quantum;
- State size and CPU overhead must grow by active keyspace;
- Only do additional compression for truly dominant keyspaces.

## Overall architecture

```text
write request
  -> hard protection (too_busy, global pending bytes)
  -> write admission controller (latch 之前)
       - pressure monitor
       - global cost bucket
       - unified Top-K + others keyspace governor
       - active-keyspace queue + round-robin dispatch
  -> latch acquire
  -> execute / try_spawn → shared scheduler worker pool
  -> process_write
  -> resource observation / reconcile (permit 对账)
```

Front desk access control consists of four layers:

1. **Hard protective layer**
- Global pending write bytes
   - per-keyspace pending bytes
- Extreme protection of existing flow control
2. **Global Total Level**
   - `global_cost_bucket`
- refill is controlled by global AIMD
3. **keyspace governance layer**
- Limit single keyspace to exceed `dominant_threshold` for a long time
- Apply penalty to dominant keyspace
4. **Scheduling layer**
   - active-keyspace queue
- Premium and Essential use equal-quantum round-robin uniformly
   - inflight / pending cap

## Front-end resources, attribution and unified cost measurement

Follow the front-end resources of Zhou's plan:

| Resources | Stress Signals | Keyspace Attribution |
|---|---|---|
| scheduler CPU | scheduler worker CPU usage | accurate CPU statistics within scheduler |
| raft worker | raft worker CPU usage | number of raft msg corresponding to keyspace |
| WAL | WAL throughput / latency | keyspace WAL bytes |
| apply worker | apply worker CPU usage | keyspace memtable bytes |
| memtable | memtable memory ratio | keyspace memtable size |

Note: `pending_write_bytes` (scheduler's `writing_bytes` / `running_write_bytes`) does not participate in AIMD pressure calculations.It is a downstream symptom of other resource bottlenecks (high scheduler CPU → high request pile → high pending bytes), not an independent resource dimension.Taking max together with the real resource pressure signal will lead to double counting and false positives.`pending_write_bytes` is still used for:
- Hard protective layer (`too_busy` judgment)
- Observability indicator
- Pending cap check

### Cost model

Front-end admission no longer uses the two token dimensions of `ops_cost` and `bytes_cost`, but is unified into a single cost of bytes-equivalent:

```text
cost = bytes + α * keys + β
```

in:

- `bytes`: Request estimated or actual written bytes, the coefficient is fixed to `1`, ensuring that large value writes are still measured according to real byte consumption;
- `keys`: The number of write keys involved in the request, covering the fixed overhead of a large number of small-key/batch writes to scheduler, raft and apply;
- `α`: The minimum fixed cost of each key, in bytes-equivalent;
- `β`: The minimum fixed overhead of each request, in bytes-equivalent, used to cover the fixed scheduling cost of high QPS, small payload requests.

This model retains bytes as the only external unit, and uses `α * keys` and `β` to convert the per-key / per-request cost originally expressed in the `ops` dimension into the same bucket.

benefit:

- Large value writing is naturally dominated by `bytes`;
- Batch writing with many keys but small values ​​will be overwritten by `α * keys`;
- Small packet traffic with many requests but very light requests will be covered by `β`;
- Admission, configuration, indicators and stress testing will eventually converge to the same unit, avoiding coupling of interpretation and parameter adjustment between the two buckets.

### Cost estimate

Use the request's own information to estimate before admission:

```text
estimated_cost =
  estimated_write_bytes
  + cost_alpha_per_key * estimated_key_count
  + cost_beta_per_request
```

suggestion:

- `estimated_write_bytes` uses existing `Command::write_bytes()` or equivalent lightweight interface first;
- `estimated_key_count` uses mutation/key numbers for prewrite/commit/batch put and other commands;
- For commands that cannot accurately obtain the key number, at least handle it as `1` to avoid free requests;
- Special batch commands can be estimated using the number of key/range visible in the command and calibrated during the dry-run stage.

Reconciliation after completion:

```text
actual_cost =
  actual_write_bytes
  + cost_alpha_per_key * actual_key_count
  + cost_beta_per_request
```

`permit.reconcile()` Use `actual_cost` to correct inflight, update recent usage, and use EWMA to record the estimated deviation of different command types.

### hottest resource

Select the currently hottest resources in each control cycle:

```text
hottest_resource = argmax(pressure_r)
hottest_pressure = max(pressure_r)
```

The judgment of single keyspace penalty is based on `hottest_resource`.

Note: `hottest_resource` still comes from real resource pressure and attribution, and does not require all resources to be converted into cost first.Cost is only used as a unified consumption unit of admission token; resource attribution continues to be used to determine "who is the dominant offender" and the penalty intensity.

## Token Bucket Model

### Global bucket

definition:

```text
global_cost_bucket
```

The global bucket contains:

- `base_refill_rate`
- `current_refill_rate`
- `capacity`
- `available_tokens`

in:

- `base_refill_rate` represents the baseline safety throughput of a single store;
- `current_refill_rate` represents the currently effective cost refill rate;
- `capacity` is used to provide burst space.

### Two-level bucket architecture

admission is a two-level bucket structure:

```text
write request
  -> estimate_cost
  -> Level 1: global_cost_bucket           # 控 store 总量
  -> Level 2: keyspace local governor      # 控单 keyspace 速率 / burst
        ├─ if keyspace in Top-K:
        │    topk_cost_bucket[keyspace_id]
        └─ else:
              others_cost_bucket
  -> if both levels have enough tokens:
       deduct global + local tokens
       create permit
  -> else:
       fast path fail / enter pending queue
```

Semantics:

- **Level 1 / global bucket**: Limit the overall rate and overall burst of front-end writes in a single store;
- **Level 2/local bucket**: Limit the local rate and local burst of a single keyspace (or long-tail aggregate);
- The request can pass admission only if both levels **global** and **local** are satisfied;
- The difference between fast path and queue path is only in "whether to dispatch immediately", not whether to check these two levels of buckets;
- Once the permit is created successfully, both buckets must withhold tokens according to `estimated_cost`.

### Burst mechanism

`capacity` determines the maximum number of tokens that the bucket can save:

```text
capacity = current_cost_refill_rate * bucket-burst-seconds
```

`bucket-burst-seconds` (default `1.0`) indicates the maximum number of seconds the bucket can save tokens.

Running process:

- Each refill tick (100ms), the bucket is supplemented with `current_cost_refill_rate / (1s / refill_interval)` tokens;
- If the token has reached `capacity`, excess refill will overflow and be discarded;
- When requesting consumption token, if `available_tokens >= estimated_cost`, the release will be directly deducted;
- If not enough, enter the queue and wait.

This means:

- When idle, the token will gradually accumulate to `capacity`, allowing to absorb burst writes (such as the client saving a batch of keys to send together, and the write spike after region split);
- But no matter how long it is idle, it will only save a maximum of `bucket-burst-seconds` seconds of burst. It will not accumulate an excessively large burst due to long-term idleness, causing the system to be filled up instantly;
- At high pressure, `cost_multiplier` decreases, `capacity` also shrinks (because of `capacity = current_cost_refill_rate * burst_seconds`), and burst space and refill double shrink.

### Oversized requests and bounded overdraft

If `estimated_cost > capacity`, the request cannot pass according to ordinary token bucket rules even if the bucket is full.In order to prevent legal but large batches from being permanently stuck, and to prevent a single very large request from penetrating the bucket, **bounded overdraft** is used:

```text
max_overdraft_cost = capacity * max-overdraft-ratio
```

Admission rules:

```text
if estimated_cost <= available_tokens:
    available_tokens -= estimated_cost
    allow
elif estimated_cost <= max_overdraft_cost
     && available_tokens == capacity
     && debt == 0
     && request_is_queue_head:
    shortfall = estimated_cost - available_tokens
    available_tokens = 0
    debt += shortfall
    allow
else:
    queue_or_reject
```

Semantics:

- An oversized overdraft is only allowed when the bucket is full and there is no historical debt;
- Overdraft is only allowed to occur on the queue head / dispatch path, not the fast path;
- Both global bucket and local bucket must meet the overdraft conditions respectively; you cannot overdraft only global or only local;
- If `estimated_cost > capacity * max-overdraft-ratio`, the request should be considered oversized, return `SchedTooBusy` or the future more precise `RequestTooBig`, and mark `reason="oversized"` in the metric/log;
- `max-overdraft-ratio = 1.5` means that the maximum allowed request cost is 1.5 times the bucket capacity; the upper limit of additional debt is `(max-overdraft-ratio - 1) * capacity`, not `max-overdraft-ratio * capacity`.

Recommended default value:

```text
max-overdraft-ratio = 1.5
```

If it is necessary to distinguish global and local risks later, it can be divided into:

```text
global-max-overdraft-ratio = 1.25 ~ 1.5
local-max-overdraft-ratio = 1.5 ~ 2.0
```

In Phase 1, it is recommended to retain a single parameter first to reduce configuration complexity.

### active-keyspace status

In all modes, the active keyspace remains lightweight:

```text
keyspace_id
pending_queue
pending_cost
inflight_cost
pending_bytes
inflight_bytes
pending_keys
inflight_keys
recent_usage[resource]
last_active_at
```

Only the active keyspace retains state; it is recycled via TTL after long periods of idle time.

in:

- `pending_cost` / `inflight_cost` is the core state of the admission hot path, used for fast path, queuing and inflight/cap judgment;
- `pending_bytes` / `inflight_bytes` / `pending_keys` / `inflight_keys` are mainly used for observability, debug, dry-run calibration, and `reconcile()` post-disassembly cost composition;
- The admission decision of Phase 1 does not require direct reading of these subdivided fields; if subsequent implementation requires further compression of the hot path status of `essential` mode, these items can be regarded as **debug/accounting auxiliary fields**, which can be downgraded or delayed maintenance as needed.

### Pending / Inflight Cap (hard protection)

Token bucket controls the long-term average rate, but it cannot prevent infinite expansion of the queue or concurrency of a single keyspace exclusive scheduler.So it needs to be supplemented by hard caps on pending and inflight:

```text
三层控制互补：
  token bucket (refill rate + penalty)  → 控制速率（每秒能通过多少 cost）
  pending_cost cap                      → 控制队列深度（能排多少）
  inflight_cost cap                     → 控制并发度（能同时跑多少）
```

#### Pending Cap

Checked when a request enters the admission queue.If the limit is exceeded, it will be rejected immediately and will not be entered into the queue:

```text
if keyspace.pending_cost + estimated_cost > max-keyspace-pending-cost:
    reject SchedTooBusy{reason="keyspace_pending_limit"}

if global_pending_cost + estimated_cost > max-global-pending-cost:
    reject SchedTooBusy{reason="global_pending_limit"}
```

Function: Prevent a certain keyspace or global admission queue from infinite expansion causing memory explosion.Even if the token bucket has limited the dispatch rate, without the pending cap, the keyspace with crazy requests can still fill the queue.

#### Inflight Cap

Checked when the request is ready to be dispatched (fast path or queue path).If it exceeds the limit, it will not be released:

```text
// fast path 检查
if keyspace.inflight_cost + estimated_cost > max-keyspace-inflight-cost:
    fast path fail → enter queue

// queue path dispatch 检查
if keyspace.inflight_cost + estimated_cost > max-keyspace-inflight-cost:
    skip this keyspace this round, try next
```

Effect: Because admission precedes latch, a keyspace may have many requests that pass admission but are stuck in the latch wait, execute or process_write stages.The inflight cap limits the total amount of "admitted but not completed" to prevent a single keyspace from monopolizing the scheduler worker pool.

#### Recommended default value

```text
max-keyspace-pending-cost  = "256MiB"    # 单 keyspace 队列深度上限
max-keyspace-inflight-cost = "128MiB"    # 单 keyspace 并发上限
max-global-pending-cost    = "1GiB"      # 全局队列深度上限
# Phase 1 不设 max-global-inflight-cost；如果后续发现全局已准入总量偏大，
# 可以补一个全局 inflight cap 作为第四道硬保护。
```

## Global AIMD control: single cost refill

Since admission measurement is unified as cost, the execution layer only maintains one global multiplier.Multi-resource pressure no longer drives the two buckets `ops` / `bytes` separately, but converges into a unified adjustment of `cost_refill_rate`.

### Control object

```text
cost_multiplier
```

then:

```text
current_cost_refill_rate = base_cost_refill_rate * cost_multiplier
```

### Control Law

Execute once for each `refill_interval`:

```text
global_pressure = max(
  scheduler_cpu,
  raft_worker_cpu,
  wal_pressure,
  apply_worker_cpu,
  memtable_pressure,
)

if global_pressure > high_watermark:
    cost_multiplier = max(min_multiplier, cost_multiplier * md_factor)
elif global_pressure < low_watermark:
    cost_multiplier = min(max_multiplier, cost_multiplier + ai_step)
```

Recommended default value:

```text
refill_interval = 100ms
low_watermark = 0.70
high_watermark = 0.85
ai_step = 0.02
md_factor = 0.85
min_multiplier = 0.30
max_multiplier = 1.50
```

### Oversold

Oversold comes from two parts:

1. **refill rate oversold**: `max_multiplier > 1.0` means that the token replenishment rate is higher than `base_refill_rate` when the pressure is low.For example, when `max_multiplier = 1.5`, the refill rate is 150% of base, the system can reach a throughput that exceeds the conservative safe value.
2. **burst oversold**: `capacity = current_refill_rate * bucket-burst-seconds`, when `bucket-burst-seconds = 1.0`, the bucket can save tokens for up to 1 second (10 times the replenishment amount of a single 100ms tick).When idle, the tokens are gradually accumulated. When sudden traffic arrives, these saved tokens can be consumed at once without waiting for refill.

So at low pressure:

- The refill rate is higher than the conservative safety value, allowing the system to run to the edge of capability;
- The tokens saved during idle periods can absorb instantaneous bursts (such as the client saving a batch of keys and sending them together), and will not be queued because the refill of a single tick is not enough;
- The system operating point will actively approach the service capability boundary.

When sustained high pressure occurs, AIMD will quickly recover oversold space: the decrease in `cost_multiplier` causes the refill rate and capacity to shrink at the same time, and the burst capacity and replenishment rate double shrink.

## Single keyspace threshold: `dominant_threshold` and `max-keyspace-share`

### Semantics

`dominant_threshold` means:

- keyspace `i` The maximum load proportion that is allowed to be occupied for a long time when the system is overvolted.

It is not a "rigid quota statically assigned to keyspace in advance", but a "dominant threshold when the system is over-pressured".

`max-keyspace-share` means:

- **Hard upper limit share** for local bucket;
- Used to prevent unlimited bursts of a single keyspace at the local governor level;
- It is not the same concept as `dominant_threshold`.

The division of labor between the two in the unified version is as follows:

- `dominant_threshold`: Control when penalty starts to trigger;
- `max-keyspace-share`: Control the maximum refill/capacity limit of local bucket.


```text
dominant_threshold_i = default-dominant-threshold
```

By default, equal priority is used in the same product model, and fine-grained shares for ordinary tenants are not divided according to store-local RU.

suggestion:

```text
default-dominant-threshold = 0.10 ~ 0.15
max-keyspace-share = 0.40
```

Here we separate the two values:

- `default-dominant-threshold` is soft dominant threshold;
- `max-keyspace-share` is the hard local bucket cap.

The reasons for this are:

- For high-density scenes of `essential`, `default-dominant-threshold=0.4` is indeed too loose and will hardly trigger the dominant penalty;
- But `max-keyspace-share=0.4` is still reasonable as the hard upper limit of local bucket, because it expresses "the absolute burst ceiling of a single keyspace", not "when to enter the penalty interval";
- When the consumption of multiple keyspaces is close, the smaller `default-dominant-threshold` can identify the real dominant keyspace earlier; whether it is really suppressed is determined by `penalty-k` and `hotness`.

If it is later found that the number of active keyspaces in different stores under `essential` is very different, you can further make `default-dominant-threshold` into:

```text
default-dominant-threshold = clamp(
  essential_min_dominant_share,
  essential_headroom_factor / active_keyspace_count,
  essential_max_dominant_share,
)
```

However, in Phase 1, it is recommended to start with the fixed `0.10 ~ 0.15` to avoid introducing too many dynamic parameters prematurely.

The dominant judgment of Phase 1 maintains the minimum rule: as long as `share_i > dominant_threshold_i`, it will enter the penalty calculation, and no additional anti-shake parameters will be introduced.

## penalty function: introduce `hotness`

This is the fourth key design point retained in the unified version.

For the hottest resource `r*`, define:

```text
share_i = usage_i(r*) / total_usage(r*)
excess_i = max(0, share_i / dominant_threshold_i - 1.0)
hotness = clamp((hottest_pressure - high_watermark) / (1 - high_watermark), 0, 1)
penalty_i = 1 / (1 + penalty_k * excess_i * hotness)
```

in:

- `penalty_i ∈ (0, 1]`
- The greater the excess, the smaller `penalty_i`;
- The hotter the system, the smaller `penalty_i` will be;
- Penalty is milder when the system is only slightly over-pressured;
- Faster compression of dominant keyspace when the system is very hot.

### How penalty works

The penalty only acts on the local cost refill of this keyspace:

```text
effective_local_refill_i = local_base_refill_i * penalty_i
```

In other words, even if the hottest resource is scheduler CPU, raft worker, WAL or apply worker, the final execution action is to reduce the cost token refill of the keyspace at the admission layer.The resource type only affects the calculation of `share_i` and `hotness` and no longer determines which token dimension is compressed.

## local bucket basic refill formula

In order to avoid the unclear relationship between Top-K bucket and penalty, the unified version is clarified as follows.

### Local refill for Top-K keyspace

For keyspace `i` entering Top-K (Premium and Essential share the same formula):

```text
local_base_refill_i =
  current_cost_refill_rate * max-keyspace-share

effective_local_refill_i =
  local_base_refill_i * penalty_i
```

in:

- `max-keyspace-share` means hard local cap (default 0.40);
- Whether `penalty_i` is less than `1.0` is determined jointly by `dominant_threshold` and `hotness`;
- `penalty_i = 1.0` if the keyspace does not exceed its own `dominant_threshold`.
- Using equal quantum, the local governor rules of all Top-K keyspaces are the same;
- Phase 1 does not introduce anti-shake parameters for the time being, and first maintains the semantics of "equal weight of all keyspaces + minimum available penalty".

#### Top-K total limit and others reserved

In order to prevent the local bucket of the Top-K keyspace from occupying the space of others at the aggregation level, and to ensure that the suddenly hot keyspace in `others` has a chance to be observed and promoted, the reserved share of `others` no longer uses the fixed `0.10`, but is derived from `K`:

```text
theoretical_last_topk_share = 1.0 / K
effective_others_reserved_share =
  min(1.0, theoretical_last_topk_share * others-reserve-factor)

// default K = 10, others-reserve-factor = 1.5:
// effective_others_reserved_share = 1.5 / 10 = 0.15
// effective_topk_total_share = 0.85
```

Special case: When `active_keyspace_count <= K`, all keyspaces are in Top-K, and there are no other keyspaces.at this time:

```text
effective_topk_total_share = 1.0   // 无需为 others 预留
effective_others_reserved_share = 0.0
```

This is the norm in premium mode (K defaults to 10, usually ≤ 10 keyspaces).

General situation (`active_keyspace_count > K`):

- The sum of local bucket refills of all Top-K keyspaces does not exceed `current_cost_refill_rate * effective_topk_total_share`;
- `effective_others_reserved_share = 1.5 / K` (default) is reserved for other buckets to ensure that the long-tail keyspace will not be completely starved;
- When K=10, the others aggregation bucket has at least 15% refill, which is higher than the theoretical share (10%) of the last place in Top-K, thus giving the suddenly hot keyspace in others a chance to generate enough admitted usage and enter the next round of Top-K.

Specific constraints:

```text
sum(effective_local_refill_i for i in Top-K)
  <= current_cost_refill_rate * effective_topk_total_share
```

When Top-K is nearly full (for example, all 10 keyspaces enter Top-K), the total limit will take effect, and the actual refill of each Top-K keyspace is scaled proportionally:

```text
if sum(local_base_refill_i) > current_cost_refill_rate * effective_topk_total_share:
  scale = (current_cost_refill_rate * effective_topk_total_share) / sum(local_base_refill_i)
  for each i in Top-K:
    local_base_refill_i *= scale
```

### Others bucket

For `others` shared bucket:

```text
others_base_refill = current_cost_refill_rate * effective_others_reserved_share
```

illustrate:

- `effective_others_reserved_share` is derived from `1.5 / K` by default; 15% when K=10, ensuring that the long-tail keyspace has at least a section higher than the admitted traffic window of a single Top-K theoretical share;
- This reservation is a soft guarantee: if the actual consumption of keyspace in others is lower than the reservation, the excess tokens will not be wasted - the global bucket is still a total constraint, and the Top-K keyspace can consume more through the global bucket;
- On the other hand, if the keyspace in others requires more, they are still subject to the total amount of the global bucket and will not be consumed infinitely just because the refill of the others bucket is high;
- The main semantics of `others` bucket in Phase 1 is still a **shared local governor / burst accounting container**;
- Its function is to provide long-tail keyspace with unified bucket ownership, burst absorption and token placement during Top-K promotion/demotion.

In other words, Phase 1's `others` bucket is closer to:

- a shared local governor;
- A token pool during Top-K rotation;
- A mount point for future penalty aggregate.

If subsequent verification finds that the aggregate traffic of the long-tail keyspace itself will overwhelm the system for a long time, then add `others` in Phase 2/3:

```text
effective_others_refill = others_base_refill * others_penalty
```

and introduces a separate `others_penalty`.

## Unified Keyspace Governor: Top-K + others

Premium and Essential share the same set of Top-K + others governor implementation.The two Phase 1 modes are consistent in keyspace governance semantics and do not differentiate between keyspace weights or priorities.

| Parameters | Premium | Essential |
|---|---|---|
| `dominant-top-k` | 10 | 10 |
| quantum allocation | equal quantum | equal quantum |
| others reserved | 0 when `active_count <= K` | `effective_others_reserved_share = min(1.0, 1.5 / K)` |

Behavior:

1. All active keyspaces maintain lightweight status (pending/inflight/usage).
2. Top-K keyspace has a dedicated local cost bucket, and the rest uses other shared buckets.
3. Calculate penalty for keyspaces exceeding `dominant_threshold` in Top-K.
4. When `active_keyspace_count <= K`, all keyspaces are in Top-K, the others bucket is empty, and no others reservation is required.

## Data structure and rotation mechanism of Top-K + Others

Premium and Essential share the same set of Top-K + others data structure (K defaults to 10). The current difference is mainly reflected in the deployment assumptions and operation and maintenance observations, not in the keyspace governance weight:

- Premium single store active keyspace is usually less, making it easier to accept more fine-grained debug/observability;
- Essential puts more emphasis on state scale and CPU overhead control in high-density tenant scenarios;
- Both modes currently use unified `default-dominant-threshold`, `max-keyspace-share`, equal quantum and Top-K + others.

### Design goals

Under the unified governor, complete independent buckets are not maintained for all active keyspaces, but instead:

- Top-K heavy hitters: independent bucket
- Rest of keyspace: shared `others` bucket

This can reduce the resident number of token buckets from "up to 2000" to "Top-K + 1".

### Status structure

#### Lightweight state retained by all active keyspaces

```text
pending_queue
pending_cost
inflight_cost
pending_bytes
inflight_bytes
pending_keys
inflight_keys
recent_usage[resource]
```

#### Bucket status reserved only for Top-K and others

```text
topk_cost_bucket[keyspace_id]
others_cost_bucket
```

### Top-K selection

For each `rotation_interval`, recalculate Top-K based on `recent_usage` on the hottest resource:

```text
topk = top_k_by_usage(hottest_resource, K)
```

suggestion:

```text
dominant_top_k = K    # 默认 10
topk_rotation_interval = 1s
```

illustrate:

- `rotation_interval` does not have to be done every tick;
- Excessive frequency will cause bucket jitter and token migration overhead to increase;
- Around 1s is usually enough to identify stable heavy traffic keyspace.
- In order to avoid that the `others` bucket is too small and new hotspots have no chance to generate admitted usage, the refill reservation of `others` is derived as `1.5 / K` instead of being fixed at 10%.

### Top-K bucket semantics

For Top-K keyspace:

- There is dedicated `cost` local bucket;
- The base refill of the dedicated bucket is given by `current_cost_refill_rate * max-keyspace-share`;
- Penalty acts directly on local refill of dedicated bucket;
- Admission judgment checks simultaneously:
  - global bucket
  - dedicated local bucket
  - inflight / pending cap

For keyspaces not in Top-K:

- Uniformly go `others_cost_bucket`;
- By default, penalty is not calculated separately for a single non-Top-K keyspace;
- Its throttling is mainly caused by:
  - global AIMD
  - others shared bucket
Decide together.

### Bucket life cycle during Top-K rotation

#### Scenario 1: keyspace downgraded from Top-K to others (Demotion)

When keyspace `i` falls out of Top-K, retired bucket semantics are used:

1. Mark the dedicated bucket of `i` as **retired** (`bucket.retire()`);
2. The retired bucket stops receiving refill, but retains debt;
3. **Do not migrate available_tokens to others** - because the existing permit still holds the Arc reference of the bucket, migrating tokens will cause the permit to fall back to the wrong bucket during reconciliation/drop;
4. `pending_queue` / `inflight_cost` of keyspace are retained in the per-keyspace lightweight state and are not lost;
5. Subsequent new requests for this keyspace will be redirected to the `others` bucket;
6. When the last permit holding the retired bucket drops/reconcile, the bucket is naturally recycled through Arc reference counting.

#### Scenario 2: Keyspace upgrade from others to Top-K

When keyspace `j` newly enters Top-K:

1. Create dedicated `cost` bucket for `j`;
2. Migrate part of the token from the `others` bucket as the initial value;
3. The initial migration amount is not filled directly according to the full capacity, but is the minimum of the following three:

```text
seed_tokens_j =
  min(
    recent_share_j * others_bucket.capacity,
    dedicated_bucket.capacity,
    others_bucket.available_tokens
  )
```

4. `others` bucket deducts the same number of tokens;
5. `pending_queue` / `inflight_cost` / `recent_usage` of `j` directly reuses the original lightweight state;
6. Afterwards, penalty and local refill will only act on the dedicated bucket of `j`.

#### Migration Principles

- **Do not issue additional tokens out of thin air**
- **Do not lose ongoing inflight semantics due to rotation** (retired bucket is kept alive through Arc reference)
- **Do not reset queue/inflight history for keyspace**
- **Bucket ownership changes are decoupled from queue status**
- **demotion does not migrate token** (retired bucket is naturally recycled to avoid permit being returned to the wrong bucket)
- **promotion migrates seed tokens from others** (to ensure that the new dedicated bucket has initial margin)

In other words, the main change in rotation is "which local bucket should be used for subsequent admission", rather than rebuilding the entire keyspace state machine.

### Behavior of others bucket

The main goals of the `others` bucket are:

- Control the aggregation burst of long tail keyspace;
- Avoid maintaining separate buckets for all keyspaces;
- When there is no obvious dominant offender, use global AIMD to cover the total amount.

In Phase 1:

- `others` bucket does not introduce additional aggregate penalty by default;
- If future data shows that the aggregate share of others will also overwhelm the system in the long term, consider adding a separate aggregate penalty for others.

This ensures that `essential` mode still maintains the main idea of ​​"dominant-only governor".

## The relationship between scheduling and penalty

This part is used to clarify the division of labor between scheduling algorithm and penalty.

### Scheduling is responsible for "who goes first"

- Premium and Essential use equal-quantum round-robin uniformly, and all keyspaces are equal;
- Keyspaces are currently not differentiated by external weights or priorities; fairness is entirely guaranteed by equal-quantum scheduling and unified local governor.

### Penalty is responsible for "how fast this keyspace can run at most"

- penalty limits dominant keyspace by reducing local bucket refill rate;
- It does not determine the scheduling order, but only determines whether there are local tokens available for consumption in the current round.

### Actual dispatch constraints

For any request, whether it can actually be dispatched depends on the three-layer minimum:

```text
dispatchable =
  min(
    global_cost_bucket_allowance,
    local_cost_bucket_allowance,
    scheduler_quantum_allowance,
  )
```

That is to say:

- global cost bucket controls the total amount;
- local cost bucket + penalty controls order keyspace rate;
- round-robin controls dispatch order and queue fairness.

So in `essential` mode:

- round-robin is responsible for preventing head-of-line blocking;
- Dominant penalty is responsible for suppressing overheated keyspace;
- The two are not duplicate mechanisms, but solve two different problems of "queuing fairness" and "rate upper limit" respectively.

## Admission process

Admission occurs **before** latch acquisition.This is a key design decision: latches are not held during admission waits, so wait times can be longer (not subject to latch hold times), behavior under overload is smoother (queuing instead of outright rejection), and only one admission checkpoint is required (no repeated checks on the `acquire_lock_on_wakeup` path).

```text
1. 请求进入 scheduler
2. 执行硬保护检查（too_busy、全局 pending bytes）
3. 估算 `estimated_cost = bytes + α * keys + β`
4. 更新 active keyspace 轻量状态
5. 尝试 fast path：
   - global cost bucket token 足够
   - local governor cost token 足够
   - keyspace 无 pending backlog
   - inflight 未超限
   - `estimated_cost <= current_cost_refill_rate * fast-path-max-request-share`
6. 若 fast path 失败，则进入 per-keyspace pending queue
7. 调度器按 DRR / round-robin 从 active keyspace 中选择可 dispatch 请求
8. dispatch 前再次检查：
   - request deadline 是否仍有效（排队期间可能已过期）
   - global cost bucket
   - dedicated bucket / others bucket
   - pending / inflight cap
9. 准入通过 → 返回 WriteAdmissionPermit
10. latch acquire（permit 已持有，不影响 admission 等待）
11. execute / try_spawn
12. process_write
13. 请求完成后：permit.reconcile(actual_cost) 回写资源归因，更新 recent_usage
14. 下一轮 refill tick 根据压力更新 AIMD 和 penalty
15. 若到达 Top-K 轮换点，则执行 Top-K 重排和 token 迁移
```

### Permit life cycle

```text
admission check → permit 创建
  → latch acquire
      ├─ latches.acquire() == true  → 立即获得 latch，继续
      └─ latches.acquire() == false → 进入 latch wait queue（正常路径，permit 保留）
          → acquire_lock_on_wakeup → 获得 latch，继续
  → execute
  → process_write
  → permit.reconcile(actual_cost)  // 正常路径：对账 + 释放 inflight

终止路径（permit.drop()，释放 inflight 并返还预扣 token，不做 EWMA 对账）：
  - request deadline 过期
  - deadlock 检测触发
  - precheck 失败（如 key 不在 region 范围内）
  - task 被其他机制取消（callback 被拿走）
```

Pay attention to the distinction:

- `latches.acquire() == false` is a normal latch wait, not a failure.permit should be retained and execution will continue after `acquire_lock_on_wakeup` gets the latch.
- Only the above termination path triggers `permit.drop()`.
- A one-time guard similar to `reconciled: AtomicBool` should be used inside permit to ensure that `reconcile()` and `drop()` are only executed once for inflight release and token return/amendment; therefore, even if an abnormal calling sequence occurs in future implementations, they will not be released repeatedly.

Because admission precedes latch, the `acquire_lock_on_wakeup` path does not need to go through admission again—the request has already passed admission and holds a permit when entering for the first time.

### Token / inflight state transition

The difference between `fast path` and `queue path` is only whether it enters the pending queue; as long as `WriteAdmissionPermit` is successfully created, the global / local token must be withheld according to `estimated_cost` and the request is counted into `inflight_cost`.Otherwise, the fast path will degenerate into a bypass path, destroying total control and fairness.

Core state semantics:

- `pending_cost`: Estimated cost that has not yet been admitted and is still waiting in the admission queue;
- `inflight_cost`: Already admitted, holding permit, estimated cost yet to be completed;
- global / local token: withheld according to `estimated_cost` when the permit is created;
- `debt`: When `actual_cost > estimated_cost`, the underestimation difference is recorded, and subsequent refill will give priority to debt repayment.

State transition table:

| scene | `pending_cost` | `inflight_cost` | token change | description |
|---|---:|---:|---|---|
| fast path successful | unchanged | `+ estimated_cost` | global / local both `- estimated_cost` | immediate access, immediate withholding |
| fast path failed, entered the queue | `+ estimated_cost` | unchanged | none | only queued, no token deduction |
| Waiting in queue | Keep | Unchanged | None | Waiting for refill/scheduling |
| The queue request is dispatched and a permit is created | `- estimated_cost` | `+ estimated_cost` | global / local are `- estimated_cost` | the official deduction point of the queue path |
| The queue head's oversized request for bounded overdraft was successful | `- estimated_cost` | `+ estimated_cost` | global / local is deducted to `0`, and the difference is credited to `debt` | Only queue head is allowed, and both buckets are full and there is no debt |
| oversized exceeds the overdraft limit | `- estimated_cost` | unchanged | none | reject and record `reason="oversized"` |
| `latches.acquire() == false`, enter latch wait | unchanged | unchanged | none | permit reserved, token will not be deducted repeatedly |
| `reconcile(actual_cost == estimated_cost)` | Unchanged | `- estimated_cost` | None | Accurate estimate, settled directly |
| `reconcile(actual_cost < estimated_cost)` | Unchanged | `- estimated_cost` | global / local both `+ (estimated_cost - actual_cost)` | Return extra deduction token |
| `reconcile(actual_cost > estimated_cost)` | Unchanged | `- estimated_cost` | No further deductions immediately; `debt += actual_cost - estimated_cost` | Avoid completion path obstruction and refill debt in the future |
| `permit.drop()` terminated | unchanged | `- estimated_cost` | global / local both `+ estimated_cost` | The request is not completed normally, the reservation is released, and EWMA reconciliation is not performed |
| Queuing timeout / cancel, permit has not been created yet | `- estimated_cost` | Unchanged | None | The token has not been deducted yet, only pending |

Use debt when underestimating, instead of deducting tokens synchronously when completing the path:

```text
if actual_cost > estimated_cost:
    debt += actual_cost - estimated_cost
```

Subsequent refill will first repay the debt, and then replenish the available tokens:

```text
refill = current_refill_rate * refill_interval
pay_debt = min(refill, debt)
debt -= pay_debt
available_tokens = min(capacity, available_tokens + (refill - pay_debt))
```

This ensures that the current request will not be "post-blocked" on the completion path, but the cost of underestimation will be borne by subsequent requests.In dry-run mode, the changes of token, pending, inflight and debt can be simulated according to the same state machine, but the request will not be actually rejected due to insufficient token.

### Admission insertion point

Pre-latch admission should try to occur **before** `get_task_slot` / `new_task_context`.

Reason: `new_task_context()` in the existing code will increase `running_write_bytes` and occupy `task_slots`.If admission is placed after `new_task_context` but before `latches.acquire()`, the task slot and running write bytes count will still be occupied during the admission waiting period, resulting in:

- task_slots are occupied by queued requests and new requests cannot enter;
- `running_write_bytes` is falsely high and may accidentally trigger the `too_busy` hard protection.

Therefore the implementation-level spec should specify:

```text
schedule_command:
  1. admission check → permit（不占 task_slot、不增 running_write_bytes）
  2. get_task_slot / new_task_context（占 task_slot、增 running_write_bytes）
  3. latches.acquire()
  4. execute / try_spawn
```

If it cannot be completely moved forward to `get_task_slot` due to implementation constraints (for example, admission needs the information of `Command` to estimate the cost, and `Command` is in `TaskContext`), then at least it should be ensured that the admission waiting period does not occupy the complete `TaskContext` - it can be extracted firstCalculate `estimated_cost` with lightweight information such as `keyspace_id`, `cmd_kind`, `write_bytes()`, `key_count()`, and then create `TaskContext` after passing it.

## Admission waiting limit

Because admission occurs **before** latch acquisition, the admission wait does not hold the latch, and the wait time is no longer bound by the latch holding time.This allows for a more relaxed waiting limit, which can be queued instead of rejected when overloaded, which is more client-friendly.

suggestion:

```text
max-admission-wait = 10ms
```

The actual waiting limit is subject to the request deadline:

```text
effective_wait = min(max-admission-wait, remaining_request_deadline)
```

Semantics:

- In enforcing mode, if admission is not obtained within `effective_wait`, return `SchedTooBusy`;
- In dry-run mode, if admission is not obtained within `effective_wait`, then:
- Record admission timeout indicators and structured logs;
- Allow the request without actually rejecting it;
- If the request deadline is already less than `max-admission-wait`, the deadline shall prevail to avoid exhausting the remaining time of the request in the admission phase;
- Because it does not hold a latch, the waiting for `10ms` will not affect the writing of other keys;
- If a more aggressive rejection strategy is required, adjust down to `1ms ~ 5ms`.

### Differentiation of timeout reasons

The reasons for admission timeout should be distinguished in indicators to facilitate subsequent parameter adjustment:

```text
tikv_write_admission_timeout_total{reason="config"}    // 超过 max-admission-wait
tikv_write_admission_timeout_total{reason="deadline"}   // 超过 request deadline
```

Attribution rules: When `remaining_request_deadline < max-admission-wait` and finally wait until the deadline expires, the attribution is `deadline`, not `config`.That is, `reason="deadline"` has a higher priority than `reason="config"`.The corresponding structured log field in the implementation-level spec should be aligned with the metric label: `timeout_reason=config|deadline`.

## active-only state management

All modes must satisfy:

- The state size grows by active keyspace, not by total keyspace;
- Use shard map to save active state;
- Recycle when `pending_queue = 0` and `inflight = 0` and idle exceeds `active_keyspace_ttl`;
- `recent_usage` Use sliding window or epoch counter instead of permanent accumulation;
- Observability only exports Top-N by default and does not export the full amount of per-keyspace resident indicators.

## Configuration suggestions

```toml
[resource-control.write-admission]
enabled = false

# bootstrap 示例值；正式上线前应替换为 knee calibration 的实测结果
base-cost-refill-rate = "100MiB"      # bytes-equivalent cost / sec per store
cost-alpha-per-key = "1KiB"           # α: per-key fixed cost; 实测常见范围约 1KiB ~ 8KiB
cost-beta-per-request = "256B"        # β: per-request fixed cost
bucket-burst-seconds = 1.0
max-overdraft-ratio = 1.5

max-keyspace-pending-cost = "256MiB"
max-keyspace-inflight-cost = "128MiB"
max-global-pending-cost = "1GiB"

refill-interval = "100ms"
low-watermark = 0.70
high-watermark = 0.85
ai-step = 0.02
md-factor = 0.85
min-multiplier = 0.30
max-multiplier = 1.50

max-keyspace-share = 0.40
default-dominant-threshold = 0.10 ~ 0.15
penalty-k = 2.0

dominant-top-k = 10                    # premium / essential 统一默认 10
others-reserve-factor = 1.5            # effective_others_reserved_share = 1.5 / K
topk-rotation-interval = "1s"
fast-path-max-request-share = 0.02
max-admission-wait = "10ms"
active-keyspace-ttl = "60s"
```

If capacity calibration has not yet been completed, it is recommended to use the above value as a conservative bootstrap starting point for a single store:

- `base-cost-refill-rate = 100MiB/s`
- `cost-alpha-per-key = 1KiB`
- `cost-beta-per-request = 256B`

These values ​​are only suitable as the starting configuration for the first dry-run: if the workload mainly writes single key and small value, it is approximately equivalent to the upper limit of single store cost of `~80k requests/s`; if the workload mainly writes large value, it is mainly limited by the real bytes.It should be noted that `α = 1KiB` is a conservative low starting point. The common measured range is often `1KiB ~ 8KiB`, and will be affected by hardware, WAL/raft log configuration, write amplification and batch form; if the small-key high QPS scenario is obviously "unlimited" in dry-run, priority should be given to increasing `α` and then recalibrating.Before the official launch, the actual measured values ​​should still be backfilled according to the cost knee calibration process described below.

### Mode default value

```text
premium:
  dominant-top-k = 10
  max-keyspace-share = 0.40
  default-dominant-threshold = 0.10 ~ 0.15
  quantum 分配 = equal quantum
  others 预留 = 当 active_count <= K 时为 0
  max-multiplier = 1.20 ~ 1.40

essential:
  dominant-top-k = 10
  max-keyspace-share = 0.40
  default-dominant-threshold = 0.10 ~ 0.15
  quantum 分配 = equal quantum
  others-reserve-factor = 1.5
  max-multiplier = 1.50 ~ 2.00
```

## Observability

### Resident low base indicator

- Current `cost_multiplier`
- Current `current_cost_refill_rate`
- Current `global_cost_bucket` token usage
- hottest resource
- hottest pressure
- active keyspace count
- admission reject / wait reason

### Top-N Indicators

Export each front-end resource:

- top-N keyspace usage
- top-N keyspace ratio
- total resource usage
- others usage

### debug indicator

Only enabled in debug or dry-run:

- per-keyspace pending / inflight cost / bytes / keys
- per-keyspace estimated / actual cost
- per-keyspace `share_i`
- per-keyspace `penalty_i`
- `dominant_threshold` of the current keyspace
- Whether the current keyspace belongs to Top-K
- Top-K rotation times and token migration amount

in:

- `premium` can allow more fine-grained per-keyspace debugging;
- `essential` is only enabled for Top-K dominant keyspace by default.

## Calibration process and pressure measurement methodology

This is another key part of the new retention in this merger.

### General principles

First do the **capacity calibration** of a single store, then do the **multi-keyspace fairness verification**, and finally do the **Top-K rotation verification**.

It is recommended to use the following templates:

- `doc/design/keyspace_write_path_knee_calibration_template_zh.md`
- `doc/design/keyspace_write_path_fairness_validation_template_zh.md`
- `doc/design/keyspace_write_path_rate_limit_experiment_template_zh.md`

### Stage 1: Initial calibration of Cost parameters

Target:

- Find initial values ​​for `α` / `β` that can cover small-key, high QPS and batch writing at the same time;
- Make the `cost_knee` calculated by different workloads at the inflection point as close as possible;
- Provide an initial value for `base-cost-refill-rate`.

Recommended workload:

- **High QPS small write**: single key, small value, low batch size, used to observe `α + β`'s ability to cover scheduler/raft fixed costs;
- **Multi-key batch write**: fixed request QPS, gradually increasing keys/request, used for calibration `α`;
- **Empty or minimal payload request**: If supported by the test framework, used to calibrate `β`; otherwise, indirect fitting through small write with different batch sizes;
- `txn update` as a mixed transaction reference as it often mixes in read and transaction metadata overhead.

Key observations:

- throughput
- p99 latency
- `tikv_scheduler_writing_bytes`
- `tikv_scheduler_latch_wait_duration_seconds`
- `tikv_raftstore_request_wait_time_duration_secs`
- `tikv_raftstore_apply_wait_time_duration_secs`

Judgment principles:

- When the target continues to rise but the actual throughput no longer increases linearly;
- or p99, latch wait, raft wait significantly worsened;
- That is, the workload is considered to have reached knee point.

suggestion:

```text
cost_rate =
  write_bytes_per_sec
  + α * keys_per_sec
  + β * requests_per_sec

base-cost-refill-rate = 0.7 ~ 0.85 * min(cost_rate_at_knee across workloads)
```

Parameter adjustment method:

- If the small-key workload is restricted prematurely but the large-value workload is normal, reduce `α` or `β`;
- If the small-key workload has overheated the scheduler/raft but the cost is still low, increase `α` or `β`;
- If the pressure becomes significantly worse after adding keys/request but the cost increase is insufficient, priority should be given to increasing `α`;
- If the request QPS increases but the keys/bytes is not high and the pressure becomes significantly worse, priority is given to increasing `β`.

### Rough estimation and splitting method of `α / β`

If there are already experience values ​​​​of `ops_knee` / `bytes_knee` in history, or the knee data of a single key small write can be run first, you can use the following method to give `α` / `β` a bootstrap that is closer to actual measurement.

#### First estimate the total fixed overhead of `α + β`

For workloads with "single request ≈ single key and small payload":

```text
cost_per_request_at_knee
  ≈ bytes_knee / ops_knee

α + β
  ≈ cost_per_request_at_knee - avg_small_write_bytes
```

Intuitively, this means:

- `bytes_knee / ops_knee` gives "the bytes-equivalent cost that each request can bear at the knee point";
- After deducting the real payload bytes, what remains is the per-key/per-request fixed overhead.

For example:

```text
bytes_knee ≈ 800 MB/s
ops_knee   ≈ 120k req/s

cost_per_request_at_knee ≈ 6.7 KB
```

If the real payload of a typical small write is only `100B ~ 300B`, and take it first:

```text
β = 256B
```

Then a reasonable bootstrap would be:

```text
α ≈ 6KiB
```

This is why this article explicitly writes `α = 1KiB` as a "conservative low starting point" rather than a recommended production value.

#### Then use batch sweep to split `α` and `β`

Only relying on `ops_knee` / `bytes_knee` can usually only get the total amount of `α + β`, which cannot be disassembled directly.It is recommended to use two sets of workloads for splitting:

1. **Fix request rate and gradually increase keys/request**
- If the system pressure increases significantly with the increase of `keys/request`, it means that the per-key fixed cost is more significant and priority should be given to increasing `α`.
2. **Fix `keys/request = 1` or a smaller value, and gradually increase the request rate**
- If the system pressure mainly worsens as the request rate increases, it means that the per-request fixed cost is more significant and priority should be given to increasing `β`.

Experience can be initialized like this:

Premise: The following formula assumes that the workload used for calibration satisfies `keys/request ≈ 1`, that is, "single request ≈ single key".

```text
β = 128B ~ 512B
α = max(0, (bytes_knee / ops_knee) - avg_small_write_bytes - β)
```

If the workload used to calibrate `ops_knee` / `bytes_knee` is written in batches, and `keys/request > 1`, then `bytes_knee / ops_knee` first gives the **per-request** cost, not the **per-key** cost.In this case you should use:

```text
cost_per_request_at_knee
  ≈ bytes_knee / ops_knee

α ≈ max(
      0,
      (cost_per_request_at_knee - avg_payload_bytes_per_request - β)
      / keys_per_request
    )
```

Then fine-tune according to the phenomenon in dry-run:

- **small-key high QPS cannot be limited**: give priority to increasing `β` or `α`;
- **The batch key is obviously overheated as soon as the number is increased, but the cost increase is not enough**: Prioritize the increase in `α`;
- **Single key small package QPS is hot as soon as it comes up, but the batch effect is not obvious**: Prioritize up-regulation `β`;
- **Large value workload is prematurely limited**: Do not lower the bytes coefficient, first check whether `base-cost-refill-rate` is too low.

### Stage 2: Large bytes workload verification

Target:

- When the check bytes coefficient is fixed to `1`, the cost model will not excessively allow large value writes;
- If the true bytes knee is much higher or lower than the bootstrap's `base-cost-refill-rate`, use the measured results to correct `base-cost-refill-rate` instead of changing the bytes coefficient.

Recommended workload:

- large value insert-only
- batch update / batch put

Key observations:

- write throughput
- p99 latency
- `tikv_scheduler_pending_compaction_bytes`
- `tikv_scheduler_memtable`
- `write_thread_wait`
- WAL throughput / persist latency

Judgment principles:

- When bytes throughput no longer continues to improve;
- or L0 / memtable / compaction / write_thread_wait significantly deteriorated;
- That is, it is considered to have reached the bytes-heavy knee point.

suggestion:

```text
bytes_heavy_cost_knee =
  write_bytes_per_sec
  + α * keys_per_sec
  + β * requests_per_sec

base-cost-refill-rate =
  min(
    existing_base_cost_refill_rate,
    0.7 ~ 0.85 * bytes_heavy_cost_knee
  )
```

If the `bytes_heavy_cost_knee` of the bytes-heavy workload is significantly higher than the cost knee of the small-key workload, usually you should not adjust `base-cost-refill-rate` too high, otherwise the small-key high QPS risk will be amplified; the lower set of multiple workload knees should be conservatively selected first.

### Stage 3: AIMD parameters and oversold coefficient calibration

Target:

- Allow the system to run to the edge of its capabilities under low pressure;
- Can quickly retreat under high pressure;
- Avoid oscillations.

method:

1. Admission is opened first `dry-run`
2. Continuous climbing with a single keyspace workload
3. Observe:
   - `cost_multiplier`
   - `current_cost_refill_rate`
   - hottest resource
   - hottest pressure
4. Adjustment:
   - `max_multiplier`
   - `md_factor`
   - `ai_step`
   - `low/high_watermark`

Judgment criteria:

- At low pressure the multiplier can climb close to `max_multiplier`
- The pressure will retreat significantly within 2~5 ticks after it crosses the high water level.
- No long-term oscillations

### Stage 3.5: bootstrap recommendations before calibration

If knee calibration has not been completed during first deployment, it is recommended to:

1. By default, go online first with `dry-run`;
2. Before formal enforcing, priority will be given to backfilling with existing capacity calibration results;
3. If a conservative bootstrap value must be given, refer to the empirical intervals in existing documents:

```text
base-cost-refill-rate ≈ 100 MB/s per store
cost-alpha-per-key ≈ 1 KiB
cost-beta-per-request ≈ 256 B
```

These values ​​are just bootstrap examples of a unified cost model and should not be considered universal defaults; production environments should still be based on the measured calibration results of Stage 1 / 2.

## Parameter tuning quick check

This section provides a cheat sheet from a partial operation and maintenance/experimental perspective to facilitate quick judgment of "which parameter should be adjusted" during the dry-run or low-flow enforcing stage.

### Core parameters and phenomenon mapping

| Phenomenon | Prioritize adjustment | Adjust direction | Cause |
|---|---|---|---|
| Small-key high QPS scenarios cannot be limited, scheduler/raft is very hot | `cost-alpha-per-key`, `cost-beta-per-request` | Increase | Current cost measurement of fixed overhead is too low |
| The batch key is hot as soon as the number rises, but the token consumption does not increase fast enough | `cost-alpha-per-key` | Increase | Per-key fixed costs are underestimated |
| Single key packet QPS is hot as soon as it comes up, but the batch effect is not obvious | `cost-beta-per-request` | Increase | per-request fixed cost underestimation |
| Large value workload is throttled prematurely, but system pressure is not high | `base-cost-refill-rate` | Increased | Overall security throughput is underestimated |
| Large value workload causes compaction / WAL to deteriorate quickly | `base-cost-refill-rate` | Down adjustment | Overall cost refill is high |
| Throughput never increases under low pressure | `max-multiplier` | Upgrade | Insufficient oversold space |
| Recovery is slow once overvoltage occurs | `ai-step` | Increase | additive increase is too conservative |
| Huge jitter upon overvoltage | `md-factor`, `ai-step` | Reduce `ai-step` or more aggressively `md-factor` | Fallback/restore rhythm imbalance |
| Dominant keyspace is obviously oversubscribed but not suppressed enough | `penalty-k` | Increase | Penalty Insufficient strength |
| A single large batch often blocks the fast path, there are too many queues, but the system is not hot | `fast-path-max-request-share` | Increase | Fast path guard is too tight |
| fast path releases too much, the pressure comes too quickly | `fast-path-max-request-share` | downward adjustment | big request guard is too loose |

### Recommended parameter adjustment sequence

It is recommended to adjust in the following order to avoid moving too many knobs at the same time:

1. **Calibrate cost measurement first**
- Adjust `cost-alpha-per-key` / `cost-beta-per-request` first
- Ensure that the cost of writing three types of workloads: small-key, high QPS, and batch writing is basically reasonable.
2. **Recalibrate overall throughput**
- Adjust `base-cost-refill-rate`
- Let the system run to the edge of its capabilities without significantly deteriorating
3. **Adjust AIMD dynamics again**
- Adjust `max-multiplier`, `md-factor`, `ai-step`
- The goal is "low pressure can go up, high pressure can quickly fall back, but not oscillate"
4. **Finally adjust dominant penalty**
- Adjust `penalty-k`
- The goal is "the dominant keyspace will fall back faster when the system is overstressed"

### A set of practical experiences

- `α` Typical symptoms of small-key/multi-key batches include scheduler, raft, and apply, but admission still shows that the cost consumption is not high.
- `β` Typical manifestations of being too small: When the QPS of a single key packet is very high, the system is obviously overheated, but as long as multiple writes are combined into a batch, the problem is immediately significantly alleviated.
- `base-cost-refill-rate` Typical manifestations of high values: Throughput is very good during the low-pressure stage, but once the inflection point is approached, WAL, pending bytes, apply or compaction quickly deteriorate together.
- `max-multiplier` Typical manifestations of high performance: The throughput can be very high at low voltage, but the system often overshoots significantly after hotspot switching or instantaneous burst.

### Recommended observation order

It is recommended to fix the following observation sequence for each parameter adjustment to avoid being misled by a single indicator:

1. hottest resource / hottest pressure
2. throughput and p99 latency
3. pending write bytes / WAL / apply wait
4. `cost_multiplier` and `current_cost_refill_rate`
5. Top-N keyspace share / penalty / reject / wait reason

### Stage 4: Equal-Priority Fairness Verification

Target:

- Verify the fairness of all current keyspace priorities;
- Verify that dominant penalty is only triggered by true share/hotness, not external weights.

Suggested scenario:

1. 2~3 keyspaces, the load is close to
2. A continuous heavy hitter + a short-term burst tenant
3. The two keyspace shares are close, but neither significantly exceeds `dominant_threshold`

expect:

- Keyspaces that do not exceed `dominant_threshold` should not be penalized just because of a slightly higher request volume
- Only enter the penalty interval when it is truly dominant and the system is over-pressured

### Stage 5: Essential mode verification

Target:

- Verify that "when there are multiple similar tenants, the overall situation will be reduced and no one will be attacked individually";
- Verify that "when a single dominant keyspace is too high, it will be additionally compressed".

It is recommended to cover at least three sets of scenarios:

1. **Single dominant**
- 1 keyspace provides 50%~70% load
- A large number of remaining small keyspaces provide background traffic
- Expectation: dominant keyspace is penalized
2. **Multiple proximity hotspots**
- 3~5 keyspaces provide similar traffic
-Total pressure to overload the system
- Expectation: Mainly trigger global AIMD instead of punishing a certain keyspace individually
3. **heavy hitter drift**
- Hotspot keyspace switching on the fly
- Expectation: Top-K rotation can catch up with hot spots moves
4. **K=10 coverage verification** (focus on Essential scenario)
- K=10 compared to the previous K=64, the coverage of individually identified heavy hitters is significantly narrower.
- Need to verify: after the 11th to 20th heavy hitter is classified as others, whether the dominant recognition becomes blunt
- Need to verify: when hot spots drift rapidly outside the Top-10, whether the Top-K rotation can still keep up in time
- If verification finds that K=10 is not enough, you can increase it as needed (configuration item `dominant-top-k` supports runtime adjustment)

### Stage 6: Top-K rotation and token migration verification

Target:

- When verifying promotion/demotion, the token will not be added or lost out of thin air;
- Verify rotation does not break queue / inflight semantics;
- Verify that there will be no obvious instantaneous unfairness.

It is recommended to check:

1. The total amount of tokens is conserved before and after Top-K rotation (promotion migrates seed tokens from others, while promotion does not migrate)
2. When demote, whether the retired bucket stops refilling, retains token/debt, and naturally recycles it after the last permit is released.
3. Whether the seed token comes from `others` when promoting
4. Whether the pending / inflight of the same keyspace are consecutive during the rotation process
5. Is there any abnormal spike in latency/rejection at the moment of rotation?

## Relationship to existing spec

The goal of the unified version of the document is to **replace** `.kiro/specs/keyspace-write-admission/design.md` and become the new higher-level design basis.

However, the abstraction level of the current unified document is still relatively high, and it is mainly responsible for:

- Algorithm selection
- Pattern layering
- Parameter semantics
- rollout and experimental methodology

It is not yet an implementation-level spec that can ultimately be coded directly from.Subsequently, `.kiro/specs/keyspace-write-admission/design.md` should be regenerated or rewritten based on this article, and the implementation details should be completed, for example:

- Rust structure definition
- scheduler insertion point and state machine
- permit life cycle
- The specific data structure of Top-K/others
-Indicators and configuration hot update path

During the replacement process, the relatively mature implementation constraints in the old spec need to be migrated to the new spec, for example:

- scheduler insertion point (admission before latch) and reject behavior
- permit / reconcile / drop life cycle
- rollout and observability requirements

For parts of the old spec that conflict with this article or need to be rewritten, the unified document should prevail. Key points include:

- **Budget Control Law**:
- Linear `budget_shrink_step` / `budget_recover_step` for old spec
- Needs to be replaced with the single `cost_multiplier` AIMD semantics of this article
- **Modelized Governance**:
- Premium and Essential use Top-K + others governor (K defaults to 10), and the current keyspace governance semantics remain consistent
- No more PremiumGovernor / EssentialGovernor trait split
- **Scheduling Semantics**:
- Premium and Essential use equal-quantum round-robin uniformly
- Currently does not introduce differential impact of external weights or priorities on scheduling or local refill
- **keyspace threshold semantics**:
- It is necessary to clearly distinguish the soft threshold semantics of `dominant_threshold` and the hard cap semantics of `max-keyspace-share`
- **borrow**：
- `premium` can continue to support borrow
- `essential` Phase 1 does not superimpose borrow on Top-K/others for the time being, and stabilize the dominant penalty first

### go-ycsb method suggestions

It is recommended to use the existing write path calibration method:

- single keyspace `insert-only` / small write: calibrate `α`, `β` and `cost_knee`
- Large value / batch write: check bytes-heavy `cost_knee`
- Multi-keyspace concurrency: verify fairness and dominant penalty
- Switch hotspot keyspace on the fly: Verify Top-K rotation

It is recommended that the output be uniformly recorded to:

- `doc/design/keyspace_write_path_knee_calibration_template_zh.md`
- `doc/design/keyspace_write_path_fairness_validation_template_zh.md`
- `doc/design/keyspace_write_path_rate_limit_experiment_template_zh.md`

## Rollout

### Phase 1

- Access the front-end resource pressure signal
- Implement global `cost` AIMD bucket
- Implement active-keyspace queue
- `premium` / `essential` The two modes support dry-run first.

### Phase 2

- Access `hotness` to participate in dominant penalty

### Phase 3

- Enhance Top-K observability
- Verify token migration and hotspot drift
- Evaluate whether aggregate penalty needs to be introduced for others

### Phase 4

- Evaluate whether to introduce anti-shake parameters such as `grace-ratio`, `dominant-gap-threshold`
- Evaluate whether to convert back-end debt into future admission pressure

## in conclusion

The core of this unified solution is not to "statically cut a token for each keyspace", but rather:

1. Use a unified `cost = bytes + α * keys + β` to model front-end write consumption, and use a single `cost_multiplier` to control the total amount, allowing the system to oversell when the pressure is low and quickly fall back when the pressure is high;
2. Use `dominant_threshold` and penalty with `hotness` to limit the dominant keyspace to exceed the system capability ratio for a long time;
3. Premium and Essential share the same set of Top-K + others governor (K defaults to 10). Currently, all keyspaces use the same `dominant_threshold`/local governor semantics; when `active_count <= K`, no others reservation is required;
4. Control the state scale in high-density tenant scenarios within an acceptable range through Top-K rotation, others reservation based on `1.5 / K`, and the retired bucket life cycle;
5. Use clear knee calibration and fairness validation processes to calibrate capacity first and then go online to limit current.

This not only retains the advantages of dominant penalty and multi-mode hierarchical governance, but also unifies the three types of front-end write loads, small-key, high QPS, and large value, into the same token bucket and the same set of stress measurement and calibration methods.
