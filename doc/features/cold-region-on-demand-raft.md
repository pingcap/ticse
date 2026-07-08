# Cold Region On-Demand Raft Activity

## Background

In a cluster with many regions, when a TiKV store goes down, regions whose
former leader was on that store gradually hit election timeout on followers.
For active regions, automatic election is required to restore availability. For
cold regions that have not received tenant traffic for a long time, a large
number of automatic elections can consume raft workers and slow down recovery
for regions that are actually serving requests.

This design targets TiDB Cloud and rfstore deployments. Cold regions do not run
periodic Raft ticks in the background, do not send periodic Raft heartbeats, and
do not campaign automatically. A cold leader still reports region heartbeat
through the existing interface every five minutes. When a read request, write
request, or down-store recovery need appears, the peer performs read-index,
campaign, or normal proposal work on demand.

## Core Assumptions

- One region covers the data of one whole tenant or one whole keyspace.
- An active tenant periodically writes the `gc_safe_point` of that keyspace, and
  that write is reflected in the shard `max_ts`.
- Under that premise, `max_ts` represents tenant or keyspace activity. A
  frequently accessed active keyspace will not have no writes for a long time.
- Cold tenants do not become hot in large batches at the same time.
- A cold region accepts one extra quorum read-index or election delay on first
  access.

## Goals

- A cold region has almost zero Raft background overhead when it receives no
  access.
- After the leader store is down, if a client request reaches a follower, the
  follower uses normal read-index when it knows a leader; if it does not know
  any leader, it campaigns immediately and returns a retryable response.
- Even without client requests, TiKV can restore necessary cold regions in a
  controlled way according to local unreachable observations and the grace
  period, so the cluster observes a new leader again.
- A cold leader reports region heartbeat every five minutes.
- Raft safety is preserved and stale reads are not introduced.

## Key Behavior

`Cold` stops periodic Raft ticks, periodic Raft heartbeats, and automatic
campaigns. If the leader becomes unavailable, the region is restored by
request-driven campaign or down-store recovery. Region heartbeat continues to
use the existing message format and is sent every five minutes.

## Cold Eligibility

The shard `max_ts` is the main cold-data signal, but it is not used alone.
Before entering `Cold`, the peer also verifies in-memory state, keyspace
ownership, and Raft state.

Necessary conditions for entering `Cold`:

- The memtable is empty, so there are no recent unflushed writes and no data
  that still needs foreground flush or compaction.
- `shard.max_ts < now_tso - cold_region_max_ts_threshold`; the default threshold
  is 24 hours.
- The region belongs to a single keyspace and covers a whole tenant or whole
  keyspace, or the region is an empty region without user data.
- The peer is initialized.
- A peer entering `Cold` from active state has `applied_index == last_index`.
  A peer already in `Cold` may remain `Cold` across short Raft-only unapplied
  gaps, such as election no-op entries.
- Shard state has been refreshed, so `max_ts` is not read from a stale cache.

Empty regions are handled as a special case. As long as the peer confirms that
there is no user data, the memtable is empty, and no local initialization state
is unfinished, it does not depend on keyspace data timestamps.

`max_ts` represents hotness not because user reads update it, but because of an
important business premise: active keyspaces periodically write `gc_safe_point`,
and that write advances the region `max_ts`. If this premise no longer holds,
`max_ts` alone cannot represent hotness and access-side signals must be
introduced again.

## State Machine

Only one stable state is introduced:

```text
Cold
  Enter directly after all cold conditions are met.
  Does not run periodic Raft ticks.
  Does not send periodic Raft heartbeats.
  Does not campaign automatically.
  Reports region heartbeat every five minutes.
```

Entering `Cold` must be deterministic. At the end of a tick or message
processing round, if all cold conditions and required guards are satisfied, the
peer directly marks itself as `Cold`.

Leaving `Cold` stays simple: the peer leaves only when cold eligibility is no
longer true.

- If a write request advances `max_ts` or makes the memtable non-empty, the next
  eligibility check naturally leaves `Cold`.
- Triggering a cold campaign does not leave `Cold`. Raft messages produced by
  the campaign are handled by the normal ready path, while follow-up campaign
  attempts are driven by the bounded cold campaign retry queue.

## Read Path

### Follower Receives A Read Request

Under the target workload, a follower read for a cold tenant is rare. If the
follower still knows a leader, it follows the normal read-index path through
that leader while staying `Cold`. If the follower does not know any leader, it
does not enqueue the read into `pending_reads`; it immediately starts a
request-driven campaign and returns a retryable `NotLeader` without a leader
hint.

```text
if the follower knows a leader:
    send a normal read-index request through raft-rs
    if the read-index timeout has elapsed:
        start request-driven pre-vote / campaign while staying in Cold
        return a retryable error for the timed-out request if role change clears it
else:
    start request-driven pre-vote / campaign while staying in Cold
    return retryable NotLeader(region, None)
```

The timeout is request-local and does not depend on periodic Raft ticks.
For the known-leader path, the timeout path is allowed to return `StaleCommand`
for the original request. That retry is intentional: the campaign only restores
leadership, and the client retry then uses the new leader or a fresh read-index
request. After timeout, the candidate does not rejoin regular Raft ticks. If the
first campaign attempt is lost or rejected, the peer registers a cold campaign
retry deadline. The raft worker caps the first expired read-timeout dispatch per
receive loop, then drains the retry queue at a bounded rate per raft base tick,
so a burst of cold recovery work does not turn into an immediate ordinary Raft
tick burst. Request-driven retry is also time-bounded; it stops after a small
window, after a new leader is observed, when this peer becomes leader, or when
the peer is no longer cold.

For the leaderless path, the foreground request is not preserved. It starts
campaign immediately and returns `NotLeader(region, None)`; normal client retry
uses the recovered leader or repeats the request-driven campaign if needed.

Tradeoffs:

- If the old leader is alive but `Cold`, an unnecessary leader change can still
  happen.
- The first follower read can pay probe timeout and election RTT, then retry
  through the normal read path.

## Heartbeat And Tick Strategy

### Cold Leader

- Does not run periodic Raft ticks.
- Does not send periodic Raft heartbeats.
- Reports region heartbeat once every five minutes.

### Region Heartbeat

A `Cold` leader reports region heartbeat on the cold region sweep tick. The
message format is unchanged:

```text
for each cold region reached by the sweep:
    if the current peer is local leader and its region heartbeat is due:
        send one normal region heartbeat to PD
```

The frequency is lowered from the regular one-minute interval to five minutes.

### Cold Region Sweep Tick

The raft worker owns a separate cold region ticker when `cold-region.enabled` is
true. It registers all cold peers, not only cold leaders. The ticker uses
`cold-region.region-heartbeat-interval` as the full sweep interval, with 1024
segments. A peer that becomes cold is only registered into this segmented
ticker; registration does not immediately send a cold tick, so startup or bulk
transition into `Cold` is smoothed over the sweep window.

On `PeerMsg::ColdRegionTick`, the peer first refreshes cold eligibility. If it
is no longer cold, it leaves the cold ticker through the next schedule update.
If it is still cold:

- A leader sends the low-frequency region heartbeat to PD when due.
- A follower with a known leader does nothing in the background.
- A follower with `leader_id == INVALID_ID` sends a read-index probe to up to
  two other voter peers. If a probe response arrives, the peer restores the
  cached leader id. If the probe times out, it campaigns while staying `Cold`
  and any follow-up campaign is driven by the bounded cold retry queue.

### Cold Follower

- Does not campaign automatically.
- When it receives a client request and has a cached leader, it uses the normal
  follower read-index path while staying in `Cold`.
- When it receives a client request and has no cached leader, it campaigns
  immediately while staying in `Cold` and returns retryable
  `NotLeader(region, None)`.
- When the cold sweep reaches a follower with no cached leader, it sends a
  bounded leader-discovery probe. Probe timeout campaigns while staying `Cold`.
  Follow-up campaign attempts are driven by the bounded cold campaign retry
  queue, not by ordinary Raft ticks.

## Recovery After Leader Store Down

If the leader store goes down and no client request reaches a follower, a cold
region does not elect automatically and does not produce a new leader region
heartbeat.

The target recovery path is handled by the local TiKV down-store recovery path:

```text
TiKV observes store S as unreachable
wait cold-region.store-down-grace-period
store tick starts a down-store recovery cursor
each tick scans a batch of cold follower regions
filter regions whose cached leader is on S
if the local peer is the deterministic candidate among non-suspected voters,
    campaign while staying in Cold
finish scanning local affected cold followers within the configured duration
the new leader reports region heartbeat
```

```text
TiDB path:
  foreground requests trigger read-index through a known leader or immediate
  campaign when the leader is unknown

TiKV path:
  TiKV scans affected cold regions on store tick according to local unreachable
  observations and the grace period
```

This implementation intentionally does not add an HTTP admin wake path. Cold
regions remain in the main worker and campaign only through foreground requests
or the local down-store recovery scan.

Implementation note: rfstore does not currently feed PD's transient "down"
store status into the store FSM. The first implementation records
`StoreUnreachable`, waits `cold-region.store-down-grace-period`, and clears the
suspected state when raft messages from that store are observed or after one
bounded recovery window. A future revision should replace this approximation
with an explicit PD down-store signal.

### Local TiKV Activation Rules

For each cold region:

- If the cached leader store is still suspected unreachable after the grace
  period:
  - When store tick scans this peer, the local peer campaigns while staying
    `Cold` only if it is the deterministic candidate among voters not in the
    current suspected-down set.
  - Follow-up campaign attempts stay on the bounded cold campaign retry queue
    and stop after the recovery target window, after a new leader is observed,
    when this peer becomes leader, or when the peer is no longer cold.
  - If the local peer is not the candidate, it remains `Cold` but responds to
    votes and pre-votes.
- If the cached leader store is offline but still reachable:
  - This is planned decommissioning and does not trigger cold recovery.
- If the leader is on an available store:
  - The cold sweep drives the leader's five-minute region heartbeat.
- If a store is only temporarily unreachable:
  - TiKV enters a grace period and does not immediately campaign a large number
    of cold regions. If the store communicates again during the grace period,
    TiKV clears the suspected unreachable state.

Candidate selection example:

```text
candidate = hash(region_id, region_epoch, down_store_id) % alive_voters
```

This avoids multiple followers of the same region campaigning at the same time.

## Replacing Rfstore Idle

`Cold` replaces the existing rfstore idle worker semantics. Raft background load
reduction is controlled by the `Cold` state.

Implementation convergence:

- `peer_idle_duration` remains as a compatibility configuration and no longer
  drives peer state migration when cold-region mode is enabled.
- Peer activity is determined by cold eligibility.
- `StoreUnreachable` is recorded as suspected unreachability. Recovery enters
  the local cold recovery scan after the grace period.
- Existing idle metrics and configuration are migrated to `Cold` metrics and
  configuration so the system does not maintain independent idle and cold state
  machines.

Implementation notes:

- Add a `Cold` state or cold epoch to `Peer` or `PeerFsm`.
- At the Raft base tick entry, skip periodic ticks for `Cold`.
- Handle request-driven Raft actions at read-index and proposal entries.
- Scan cold followers from store tick according to suspected unreachable stores
  and the grace period.
- Add a low-frequency, segmented cold region ticker for all cold peers. The
  default full sweep interval is five minutes and the current implementation
  uses 1024 segments.

## Availability Analysis

### Leader Store Down, Client Reaches The Old Leader

- The request times out or the connection fails.
- TiDB or the client region cache retries another peer.
- Retrying on a follower either uses the cached leader for read-index or starts
  campaign immediately when the leader is unknown.

### Leader Store Down, Client Directly Reaches A Follower

- If the follower has a cached leader, it uses the normal follower read-index
  path. If that read-index times out, it campaigns on demand while staying
  `Cold`.
- If the follower has no cached leader, it campaigns immediately while staying
  `Cold` and returns retryable `NotLeader(region, None)`.
- A timed-out pending read may receive `StaleCommand`; the client retry is
  expected to use the newly elected leader or issue a fresh read-index request.

### Leader Store Down, No Client Request

- TiKV starts down-store recovery after the local unreachable grace period.
- Store tick processes a batch of cold followers each time and maintains a scan
  cursor.
- `cold-region.down-store-recovery-target-duration` controls recovery scan speed
  by deriving the per-tick scan batch from the current local region count.

## Concurrency Control

Only local TiKV store-tick batch control is kept:

- Each store tick derives the scan batch from
  `cold-region.down-store-recovery-target-duration` and the current local
  region count.
- The recovery cursor records local scan progress.
- The scan finishes local relevant cold followers within the configured target
  duration.

## Metrics

Add metrics for:

- Number of `Cold` regions.
- Number of `Cold` leaders and followers.
- Request-driven campaign and read-index counts and latency.
- Store-down-driven campaign counts and latency.
- Down-store recovery scanned count, campaign count, cursor progress, and full
  scan duration per tick.
- Cold region heartbeat count, failure count, and latency.
- Cold read-index and campaign distributions.
- First-access latency for cold region reads.
- Reasons why cold eligibility failed and caused a peer to leave `Cold`.

## Configuration

Experimental configuration:

- `cold-region.enabled`
- `cold-region.max-ts-threshold`
- `cold-region.read-index-timeout`
- `cold-region.store-down-grace-period`
- `cold-region.down-store-recovery-target-duration`
- `cold-region.region-heartbeat-interval`; default five minutes

After replacing idle, `peer_idle_duration`, `idle_worker_tick_slow`, and similar
idle-worker configuration are deprecated or kept only as compatibility
placeholders. They no longer drive peer state migration.

Default strategy:

- Initially allow only read-only tenants or test keyspaces.
- A follower receiving a request uses the cached leader for normal read-index
  when possible. If the follower has no cached leader, the foreground request
  starts campaign immediately and returns retryable `NotLeader(region, None)`.
  A timed-out pending read may return a retryable `StaleCommand`; campaign retry
  is bounded inside the cold retry queue and normal client retry issues a fresh
  read.

## Risks And Mitigations

### Many Cold Regions Are Probed

Mitigations:

- Merge requests for the same region.
- The request path only handles the current region and does not trigger batch
  wakeups.
- Background leader discovery is driven by the five-minute cold region sweep,
  split into 1024 segments, and registration into the ticker does not emit an
  immediate cold tick.

### Old Leader Is Alive But Follower Read Takes Leadership

Mitigations:

- Use normal follower read-index when a cached leader exists.
- When foreground read sees no cached leader, it starts campaign immediately.
  With pre-vote enabled, a valid active leader can reject the pre-vote before
  term changes, but an unnecessary leader change is still possible if cold peers
  have forgotten the leader.
- Background leader discovery still uses the bounded cold sweep probe before
  taking leadership.
- Rely on the business assumption that this path is very rare, and accept
  occasional leader changes.

## Validation Plan

Single-region test:

- A `Cold` follower receiving a read with no cached leader starts campaign and
  returns retryable `NotLeader`. If the follower has a cached leader, it uses
  normal follower read-index, and a timed-out pending read may return a
  retryable `StaleCommand`. A cold sweep tick for a leaderless follower sends a
  leader-discovery probe and campaigns on probe timeout.

Failure tests:

- Leader store down and client request reaches a follower: a new leader can be
  elected.
- Leader store down and no client request: TiKV down-store recovery elects a
  leader through store tick.
- Old leader is alive but `Cold`: follower read-index probe succeeds and does
  not campaign.
- `StoreUnreachable` enters observation or grace state, and later recovery is
  triggered after the grace period.
- Store offline does not trigger cold recovery.

Stress tests:

- Many cold regions and one store down: active region recovery is not slowed by
  cold recovery.
- Leader is available while other peers are down or offline: the cold leader
  continues to report low-frequency region heartbeat.

Restart test:

- After rolling restart, cold regions do not automatically elect in bulk.

## Summary

The essence of this design is changing cold region Raft activity from periodic
work to on-demand work:

- A cold leader reports region heartbeat every five minutes.
- The cold region sweep covers all cold peers over five minutes. Leaders send
  PD region heartbeat when due; leaderless followers probe peers and campaign
  on probe timeout while staying in `Cold`.
- When a follower receives a read request, it uses the known leader if present;
  if no leader is known, it starts campaign immediately and returns a retryable
  `NotLeader` for the current request.
- When the leader store is suspected unreachable, TiKV scans and restores
  affected regions through store tick after the grace period.
- Store offline does not trigger cold recovery.

Under the constraints that one region is a whole tenant, active tenants
periodically write `gc_safe_point`, and cold tenants do not become hot in large
batches, this greatly reduces background raft-worker pressure from cold regions
while preserving Raft safety and controlled on-demand recovery.
