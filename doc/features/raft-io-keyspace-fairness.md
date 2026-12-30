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

The Raft worker accumulates live persistence work in a controlled `PersistBatch`, keeping the write batch, Readies, tracker groups, dependency releases, and ordering policy together. It applies the writes to rfengine's in-memory state as usual. With fairness enabled, eligible batches with consistent keyspace ownership are split into per-peer persistence units. A unit keeps its peer identity, write batch, Readies, entry trackers, enqueue timestamp, and post-persist work together. Ready-only and write-batch-only units also retain their peer identity. Scheduling and persistence preserve FIFO order within each keyspace and within a peer across attribution changes.

Reordering permission is attached to each operation as it is added, rather than granted retrospectively to the whole batch. The controlled API exposes audited operations for marked Raft entries, ordinary per-peer Raft state, and per-peer persisted-Ready continuation. Generic metadata writes and access to the mutable raw write batch automatically make the complete envelope a barrier, even when there are no new logs and ownership is known. A permitted log never authorizes accompanying arbitrary metadata or post-persist work. There is no general `allow_reorder` setter or reusable permission token.

The barrier policy is monotonic within an envelope. Adding permitted work cannot clear an earlier veto; raw write-batch merging uses the conservative accessor and retains a barrier. Overwriting metadata, clearing a peer, or truncating away an unclassified log does not remove the recorded veto. The producer transfers all writes, Readies, trackers, dependency work, and policy together before starting a fresh batch. The persistence-worker module constructs an opaque collection of units through its controlled live entry point; other producer modules cannot construct independently schedulable units directly. Bootstrap and offline helpers may still use raw rfengine write batches outside this live queue.

Log eligibility is default-deny. `RaftKv::async_write` grants permission to ordinary inline MVCC writes for one Region, including `ResolveLock` and `SharedLockModifies` from that encoder. File-backed transactions, flashback, and generic proposals of the same transaction log kinds use the ordered path. After proposal hooks, `Peer::pre_propose` validates the pure custom command and records the MVCC permission as `0x20`. It marks a plain single-peer `SwitchMemTable` as `0x40` after validating the final request. Both markers live in the replicated `Entry.context` and use the existing WAL format. The Store's fairness setting controls reordering independently of proposal marking.

Every engine ChangeSet retains its Store barrier, including ordinary L0 flushes and row compactions. The switch that seals a memtable can be scheduled independently. Its later flush cannot. New maintenance entries carry only PRE_PROCESS (0x08). Replicas accept historical 0x88 for preprocessing and WAL replay without granting scheduling permission. The old size-driven rewrite hint has no scheduling effect.

The markers permit cross-peer persistence scheduling only. Same-peer FIFO, keyspace migration fences, lifecycle barriers, and post-persist dependency rules still apply. For inline MVCC and plain switches, consumers accept the exact permission context with an optional `ENCRYPTED` flag. The context is plaintext. Missing or unrecognized permission keeps the barrier. The WAL stores a single context byte, so peers reject the entire incoming append or proposal if an entry carries a longer context, even with fairness disabled.

Both newly appended entries and committed-entry preprocessing check the marker. The append check covers uncommitted follower entries before they reach WAL persistence. The committed-entry check occurs before duplicate-preprocess rejection, because a later Ready can generate persistence work without appending that entry again. Before splitting, the unit builder also checks each stored `RaftLogOp` header: only normal entries with the understood permission are eligible. This final scan uses stored headers. Any unpermitted entry makes the complete original producer envelope a barrier. Snapshot restoration also forces a barrier, including snapshots without a recovery parent. Metadata-only work enters through the same controlled API: a generic write is already a barrier, so an empty log list cannot silently grant permission.

Splitting requires all of the following: fairness is enabled; every operation has retained independent-peer eligibility; no explicit barrier or post-persist dependency removal is present; Ready and tracker-group counts match; each peer's Readies agree on its keyspace; and every write-batch peer has known ownership from its metadata or Readies, with both sources agreeing when both are known. A known default keyspace (`Some(0)`) is valid ownership; missing ownership (`None`) is not. Any failed condition retains the complete original envelope, including interleaved Readies and tracker groups, as a global barrier. Routing IDs alone cannot establish semantic independence. New operations use the conservative raw path until their complete semantics have been audited and a specific controlled API is added.

The IO worker provides throughput fairness by selecting the eligible keyspace with the smallest accumulated scheduling charge, then charging `max(estimated encoded bytes, 4 KiB)` immediately before the next selection. A large unit keeps its full charge. Newly active and returning keyspaces receive at most 1 MiB of scheduling credit relative to the largest accumulated charge, and a returning queue retains any larger debt it already has. The 4 KiB minimum charge and 1 MiB rejoin credit are fixed internal policy constants. These counters account for scheduled bytes; they are neither a bytes-per-second measurement nor a physical disk-bandwidth quota.

FIFO also applies to one peer across changes in its keyspace attribution. The IO consumer tracks each pending peer's latest attribution and queued-unit count. If a new unit changes attribution while older units remain, the consumer automatically treats it as a global barrier. Counts retire at selection, and the last selection removes the peer's entry. The worker completes the selected batch, including any synchronous persist, before receiving more units, so drained peers need no retained ownership history.

Unpermitted logs, snapshots, split, commit-merge, dependency removal, and batches with unknown or conflicting ownership remain ordering barriers. A barrier is local to one Store's IO queue: its envelope is indivisible, all earlier units are selected first, and later units cannot overtake it. Independent predecessors may still reorder among themselves and share the barrier's physical persist batch. The barrier ends that batch, so successors cannot join it. New cross-peer lifecycle operations must preserve these dependencies when they build persistence work.

Snapshot replacement and peer destruction defer the old parent-dependency release until their replacement metadata or tombstone has persisted. A peer whose destruction is delayed keeps that dependency until an actual tombstone can be prepared. Destruction also clears any remaining self-dependency after tombstone persistence, even if current metadata no longer has a parent. This prevents parent cleanup from removing the state or logs needed to recover a child whose transition is not yet durable.

Split preprocessing logs the source Region and each result. Merge preprocessing logs the source, target, result, and the result's recovery parent when present, with a cause for prepare, rollback, or commit. Region fields identify the version and the keyspace bounds at that step. The upper bound is exclusive. A bound at the next keyspace prefix excludes that keyspace, while a bound inside it includes part of that keyspace. Non-API-v2 bounds, unbounded ends, and unavailable metadata are represented separately from keyspace 0.

The `raft recovery dependency` event records both Region IDs, versions, and keyspace ranges. It reads the historical parent from the dependent's existing `ShardMeta.parent` or the equivalent persisted change set. `established` records an edge installed during split preprocessing. `recovered` identifies a successful edge insertion during recovery scan or peer open. The IO worker emits `released_after_persist` only after the persistence fence and a successful removal. It carries the original endpoints and the cause across the existing barrier, including releases from initial flush, snapshot, restore, and destruction. A startup cleanup emits `release_persisted` when its synchronous cleanup write succeeds. A residual self-dependency can have an unknown historical version or range. These diagnostics use existing metadata and in-memory completion work. The Raft log and WAL retain their existing formats.

The IO worker uses `raft-worker-max-batch-size` (default 1 MiB) as a soft byte target. FIFO and fair scheduling both check the accumulated estimated size before taking another unit. The first unit always makes progress. While the batch is below target, the fair worker takes the next winner whole and charges it once in full. A batch closes as soon as it reaches or exceeds the target, runs out of work, or takes a global barrier. A barrier can share a persist with predecessors. No successor can join it, even if there is space left.

This avoids extra physical writes under sustained backlog. A small write selected first can also wait for a large write that joins the same persist. The target also controls Raft worker aggregation and is independent of the 1 MiB rejoin credit. After persistence, the worker sends Raft messages and persisted-ready notifications and performs dependency removals with their original ordering requirements. Successful persistence continues to update the disk-hang detection progress signal.

The fair worker limits lookahead in expanded persistence units and stops draining channel messages once the pending threshold is reached. One already-read batch message can expand into several units, so the threshold is not an absolute memory cap. Queue selection scans the ledger map's capacity, including recently idle ledgers and empty buckets retained after cleanup. Empty ledgers idle for more than five minutes are cleaned up every 1024 pushes.

## Limits and cost

See the [cross-keyspace correctness argument and coverage matrix](raft-io-keyspace-fairness-safety.md) for the dependency classes, crash-recovery oracles, and requirements for future global ordering features.

An in-flight persist cannot be preempted. Fairness can reduce interference in queued independent work, but cannot guarantee a hard request-latency bound, reserve physical disk bandwidth, or eliminate node-wide IO saturation. Cross-peer barriers can temporarily restrict reordering. It is independent of request scheduler fairness, read-pool fairness, admission control, and storage flow control.

The enabled path adds per-peer splitting, appended/committed-entry and stored-log-header eligibility scans, and pending-peer HashMap updates on enqueue and selection; ownership tracking adds no full-map scan. Folding an operation's policy into the batch is constant work; validating a Ready also examines its messages. The controlled API adds no per-operation queue or WAL-format change. Proposal marking remains independent of the local fairness switch. Queue selection cost still grows with the keyspace ledger map's capacity. Internal proposals, raw writes, and unmarked older entries can create barriers that reduce scheduling freedom. Evaluate their frequency alongside throughput and victim latency at the intended tenant count and payload distribution. The inline encoder must route new shared durable effects through the ordered path.

## Metrics

The fair-queue metrics below are emitted only when fairness is enabled.

| Metric | Meaning |
| --- | --- |
| `rfstore_io_fair_pending_units` | Persistence units currently in the fair pending queue, excluding channel messages and the selected persist batch |
| `rfstore_io_fair_active_keyspaces` | Keyspaces with pending units, excluding retained idle ledgers |
| `rfstore_io_fair_charged_bytes_total` | Scheduling charges in bytes, including the minimum unit charge and barrier costs; not physical disk bytes |
| `rfstore_io_fair_keyspace_pending_units{keyspace_id}` | Remaining independently schedulable units per keyspace after batch selection; excludes channel messages, barriers, and the selected batch. Drained queues publish zero. |
| `rfstore_io_fair_keyspace_charged_bytes_total{keyspace_id}` | Selected independently schedulable units' scheduling charges, including the 4 KiB minimum. Excludes barriers, so its sum differs from the Store charged-byte counter. |
| `rfstore_io_fair_barriers_total` | Ordering barriers selected by the fair worker |
| `rfstore_io_fair_barriers_by_reason_total{reason}` | The same selections, with one primary reason per barrier. A specific operation takes precedence over a generic veto in the same envelope. Append-only unmarked entries can precede the committed entry that identifies the operation. |
| `rfstore_io_fair_barrier_mvcc_bytes_total{reason}` | Retained normal log payload bytes with the recognized stored MVCC marker in a selected barrier. This includes ordinary writes carried with the ordered work and excludes WAL framing. |
| `rfstore_io_fair_keyspace_mvcc_entries_total{keyspace_id,blocked}` | Appended MVCC log entries in independently schedulable units. `blocked="true"` counts entries whose unit was the preferred keyspace head at an actual selection but was skipped because of an older barrier. Divide it by both label values for that keyspace to get the entry fraction. Entries carried inside barriers are accounted for in the byte counter above. |
| `rfstore_io_fair_keyspace_barrier_wait_seconds{keyspace_id}` | One observation per blocked MVCC unit, from its first missed selection until the IO worker completes the batch containing its last preceding barrier. This includes time draining the preceding work and completing the barrier batch. |

The pending-unit and active-keyspace gauges are refreshed after batch selection, rather than after each input envelope, to avoid repeated full-ledger scans while receiving a backlog. They describe that queue snapshot, not continuous queue occupancy or high-water marks. The per-keyspace pending snapshot shares the bounded metric ledger with the charge and latency series; excess keyspaces' pending counts are summed into `other`.

These IO metrics are available in both modes:

| Metric | Meaning |
| --- | --- |
| `rfstore_io_fair_enabled` | Actual running worker mode: 0 = FIFO, 1 = fairness. Fairness remains startup-only. |
| `rfstore_io_channel_pending_tasks` | Channel message count observed at worker batch boundaries, including control messages but excluding selected and in-flight work. One message can expand into multiple units; do not add this to fair pending units. |
| `rfstore_io_persist_batch_target_bytes` | Actual running worker batch-size target, including live size changes. A final whole unit can take the total above target even if every unit is smaller than the target. |
| `rfstore_io_persist_unit_estimated_bytes{kind}` | Estimated encoded bytes of a selected unit, before the minimum fairness charge. `fifo` is an unsplit envelope, `fair` a per-peer unit, and `barrier` an ordered envelope or a consumer fence. |
| `rfstore_io_persist_batch_estimated_bytes{kind,stage}` | One observation per nonempty persist at each stage. `selected` sums the unit estimates used to stop batching; `merged` measures the resulting write batch after same-peer operations have been combined. Batch kind is `barrier` when its last unit is a fence; it can include independent predecessors. Both estimates differ from the bytes actually written to the WAL. |
| `rfstore_io_keyspace_persist_stage_seconds{keyspace_id,stage}` | Samples one in eight IO batches. Each Ready whose selected unit contains a marked normal log for that peer contributes the queue time from envelope creation to the start of merging, and the duration of the shared engine persist call. This also samples victim Readies bundled in barriers or FIFO envelopes. Queue time can include barrier delay; the histograms are separate populations from the blocked-unit histogram, so their percentiles cannot be subtracted. |

The per-keyspace metrics retain up to 64 recently active keyspaces per Store. Excess keyspaces use the `other` label. Idle series expire after five minutes during ongoing writes. The denominator counts Raft entries on one Store, and the wait histogram counts units. These populations differ from client RPCs and SQL transactions. Use the IO-worker task wait, persist latency, leader commit-log wait, both tenants' client latency and throughput, and disk metrics together.

The **Raft IO Keyspace Fairness** row follows **Raft IO** in both TiKV Details dashboards. It shows the running mode, channel and fair-queue snapshots, active keyspaces, tenant scheduling charges and pending units, sampled queue/persist P95 and P99, barrier impact and primary reasons, and unit/batch size P95 and P99 against the running target. Tenant queries retain both `instance` and `keyspace_id`; Store-wide charts ignore the keyspace filter. The keyspace dropdown also discovers write-only tenants from these IO metrics. Fair-only charts are gated by the running mode rather than showing a misleading zero when disabled. A zero blocked-entry denominator is no data. Shared persist observations repeat the same engine duration across Readies and keyspaces, so their sums cannot attribute physical IO utilization. Queue time excludes scheduler and Peer Worker delay before the IO handoff. Do not add or subtract these stage percentiles.

## Performance evidence

The [controlled three- and four-node test report](https://pingcap.feishu.cn/wiki/X0XJwMvJNizLZukWKgIcnSs0nlK) documents historical same-image fairness off/on comparisons from 2026-09-23, including shared-leader and shared-follower topologies. It is evidence for the scheduling mechanism, not a rerun of the current code. See its image, workload, topology, errors, time-window definitions, and interpretation limits before quoting results.
