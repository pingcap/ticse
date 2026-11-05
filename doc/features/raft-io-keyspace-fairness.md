# Keyspace throughput fairness in Raft IO

Raft IO throughput fairness schedules independently persistable work from different keyspaces before the store calls `rfengine.persist`. A write-heavy keyspace can otherwise keep smaller keyspaces behind its Raft batches. Scheduling applies to both local leader writes and replicated follower writes; separate leaders can still interfere through shared voting followers.

## Configuration

Fairness has one startup-only switch and is disabled by default:

```toml
[raftstore]
io-worker-keyspace-fairness = false
```

Restart with fairness disabled to use FIFO persistence.

## Scheduling contract

The Raft worker applies its write batch to rfengine's in-memory state as usual. With fairness enabled, ordinary batches with consistent keyspace ownership are split into per-peer persistence units. A unit keeps its peer identity, write batch, readies, entry trackers, enqueue timestamp, and post-persist work together. Ready-only and write-batch-only units also retain their peer identity. Scheduling and persistence preserve FIFO order within each keyspace.

The IO worker provides throughput fairness by selecting the eligible keyspace with the smallest accumulated scheduling charge, then charging `max(estimated encoded bytes, 4 KiB)` immediately before the next selection. A large unit keeps its full charge. Newly active and returning keyspaces receive at most 1 MiB of scheduling credit relative to the largest accumulated charge, and a returning queue retains any larger debt it already has. The 4 KiB minimum charge and 1 MiB rejoin credit are fixed internal policy constants. These counters account for scheduled bytes; they are neither a bytes-per-second measurement nor a physical disk-bandwidth quota.

FIFO also applies to one peer across changes in its keyspace attribution. The IO consumer tracks each pending peer's latest attribution and queued-unit count. If a new unit changes attribution while older units remain, the consumer automatically treats it as a global barrier. Counts retire at selection, and the last selection removes the peer's entry. The worker completes the selected batch, including any synchronous persist, before receiving more units, so drained peers need no retained ownership history.

Split, commit-merge, dependency removal, and batches with unknown or conflicting ownership remain ordering barriers. All earlier units are selected first; later units cannot overtake the barrier. A barrier also ends the current physical batch. New cross-peer lifecycle operations must preserve these same dependencies when they build persistence work.

Snapshot replacement and peer destruction defer the old parent-dependency release until their replacement metadata or tombstone has persisted. A peer whose destruction is delayed keeps that dependency until an actual tombstone can be prepared. Destruction also clears any remaining self-dependency after tombstone persistence, even if current metadata no longer has a parent. This prevents parent cleanup from removing the state or logs needed to recover a child whose transition is not yet durable.

Selected units are merged into physical persist batches using `raft-worker-max-batch-size`, which defaults to 512 KiB and also controls Raft worker aggregation. A single unit can exceed that target and remains indivisible. This target is independent of the 1 MiB rejoin credit. After persistence, the worker sends Raft messages and persisted-ready notifications and performs dependency removals with their original ordering requirements.

The fair worker limits lookahead in expanded persistence units and stops draining channel messages once the pending threshold is reached. One already-read batch message can expand into several units, so the threshold is not an absolute memory cap. Queue selection scans the ledger map's capacity, including recently idle ledgers and empty buckets retained after cleanup. Empty ledgers idle for more than five minutes are cleaned up every 1024 pushes.

## Limits and cost

An in-flight persist cannot be preempted. Fairness can reduce interference in queued independent work, but cannot guarantee a hard request-latency bound, reserve physical disk bandwidth, or eliminate node-wide IO saturation. Cross-peer barriers can temporarily restrict reordering. It is independent of request scheduler fairness, read-pool fairness, admission control, and storage flow control.

The enabled path adds per-peer splitting and pending-peer HashMap updates on enqueue and selection; ownership tracking adds no full-map scan. Queue selection cost still grows with the keyspace ledger map's capacity. Evaluate throughput, CPU, memory, and victim latency at the intended tenant count and payload distribution. FIFO behavior remains available with fairness disabled; historical off/on results do not prove universal throughput neutrality.

## Metrics

The queue counters below are aggregate per Store, with no keyspace label.

| Metric | Meaning |
| --- | --- |
| `rfstore_io_fair_pending_units` | Persistence units currently in the fair pending queue, excluding channel messages and the selected persist batch |
| `rfstore_io_fair_active_keyspaces` | Keyspaces with pending units, excluding retained idle ledgers |
| `rfstore_io_fair_charged_bytes_total` | Scheduling charges in bytes, including the minimum unit charge and barrier costs; not physical disk bytes |
| `rfstore_io_fair_barriers_total` | Ordering barriers selected by the fair worker |

The pending-unit and active-keyspace gauges are refreshed after batch selection, rather than after each input envelope, to avoid repeated full-ledger scans while receiving a backlog. They describe that queue snapshot, not continuous queue occupancy.

Use existing IO-worker task wait, persist latency, leader commit-log wait, both tenants' client latency/throughput/errors, and physical disk metrics together. Node-level histograms include all keyspaces; they cannot identify a victim's exact follower wait.

To diagnose specific keyspaces, enable the following startup-only metrics on the stores you want to compare:

```toml
[raftstore]
io-worker-keyspace-fairness = true
io-worker-metrics-keyspaces = [1, 2]
```

The allowlist is empty by default and accepts up to 128 distinct keyspace IDs. These metrics do not feed the limiter. Each observation represents one ordinary fair persistence unit with a nonempty write batch and a consistent peer, keyspace, and Raft role. The role is the local peer's role when its Ready is produced; `follower` does not distinguish voting followers from learners. FIFO writes, ordering barriers, and units without a known role are excluded.

| Metric | Meaning |
| --- | --- |
| `tikv_raftstore_io_persist_unit_events_total{keyspace_id,role,stage}` | Counts `submitted`, `selected`, and `persisted` units. The worker records `submitted` when it receives and classifies the unit, so this counter does not include work still in the channel. |
| `tikv_raftstore_io_persist_unit_duration_seconds{keyspace_id,role,stage,dominant_stage}` | For each successfully persisted unit, records `queue_wait` from submission through channel and fair queue wait, `selected_to_persisted` from selection into the batch through the engine's successful persist return, and `submit_to_persisted` for the full interval. |

All three durations use timestamps from the same unit. They share its `dominant_stage`, the longer of the two parts (ties go to `queue_wait`). Sum over that label to get a stage's overall distribution, or split the total-duration tail by it to see which part took longer for those same units. Do not add or subtract stage percentiles. The second part includes batch formation as well as the physical persist; use the existing engine and writer metrics to separate them. These are local timings, so they do not measure Raft quorum wait.

## Performance evidence

The [controlled three- and four-node test report](https://pingcap.feishu.cn/wiki/X0XJwMvJNizLZukWKgIcnSs0nlK) documents historical same-image fairness off/on comparisons from 2026-09-23, including shared-leader and shared-follower topologies. It is evidence for the scheduling mechanism, not a rerun of the current code. See its image, workload, topology, errors, time-window definitions, and interpretation limits before quoting results.
