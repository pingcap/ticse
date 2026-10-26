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

Log eligibility is default-deny. `Peer::pre_propose` sets `ProposalContext::INDEPENDENT_PEER_PERSIST` (`0x20`) in `Entry.context` before encryption only for audited simple custom-log kinds: `Prewrite`, `Commit`, `Rollback`, `PessimisticLock`, `PessimisticRollback`, `OnePc`, `SharedLockWritePut`, `SharedLockLockPut`, and `SharedLockLockDelete`. Their custom-log reserved byte must retain its known zero value, and the proposal must be a pure custom command without an accompanying admin/ordinary request or unknown fields in the outer command or custom-request wrapper. The centralized type policy explicitly classifies every current kind; the generic custom-log builder does not grant permission automatically. `EngineMeta`, `TxnFileRef`, `SwitchMemTable`, `TriggerTrimOverBound`, and the composite `ResolveLock` / `SharedLockModifies` logs are conservative barriers. Admin commands and other entries do not receive this permission.

The marker permits cross-peer persistence scheduling only. Same-peer FIFO, keyspace migration fences, lifecycle barriers, and post-persist dependency rules still apply. Consumers accept the permission only with its understood context shape and the optional `ENCRYPTED` flag; missing permission, unknown/control flags, or malformed context force a barrier. The plaintext context lets followers check eligibility without decrypting or decoding the command payload. Old unmarked entries also take the barrier path; the marker does not make an unknown log type executable by old apply code.

Both newly appended entries and committed-entry preprocessing check the marker. The append check covers uncommitted follower entries before they reach WAL persistence. The committed-entry check occurs before duplicate-preprocess rejection, because a later Ready can generate persistence work without appending that entry again. Before splitting, the unit builder also checks each stored `RaftLogOp` header: only normal entries with the understood permission are eligible. These checks inspect headers without parsing or decrypting payloads. Any unpermitted entry makes the complete original producer envelope a barrier. Snapshot restoration also forces a barrier, including snapshots without a recovery parent. Metadata-only work enters through the same controlled API: a generic write is already a barrier, so an empty log list cannot silently grant permission.

Splitting requires all of the following: fairness is enabled; every operation has retained independent-peer eligibility; no explicit barrier or post-persist dependency removal is present; Ready and tracker-group counts match; each peer's Readies agree on its keyspace; and every write-batch peer has known ownership from its metadata or Readies, with both sources agreeing when both are known. A known default keyspace (`Some(0)`) is valid ownership; missing ownership (`None`) is not. Any failed condition retains the complete original envelope, including interleaved Readies and tracker groups, as a global barrier. Routing IDs alone cannot establish semantic independence. New operations use the conservative raw path until their complete semantics have been audited and a specific controlled API is added.

The IO worker provides throughput fairness by selecting the eligible keyspace with the smallest accumulated scheduling charge, then charging `max(estimated encoded bytes, 4 KiB)` immediately before the next selection. A large unit keeps its full charge. Newly active and returning keyspaces receive at most 1 MiB of scheduling credit relative to the largest accumulated charge, and a returning queue retains any larger debt it already has. The 4 KiB minimum charge and 1 MiB rejoin credit are fixed internal policy constants. These counters account for scheduled bytes; they are neither a bytes-per-second measurement nor a physical disk-bandwidth quota.

FIFO also applies to one peer across changes in its keyspace attribution. The IO consumer tracks each pending peer's latest attribution and queued-unit count. If a new unit changes attribution while older units remain, the consumer automatically treats it as a global barrier. Counts retire at selection, and the last selection removes the peer's entry. The worker completes the selected batch, including any synchronous persist, before receiving more units, so drained peers need no retained ownership history.

Unpermitted logs, snapshots, split, commit-merge, dependency removal, and batches with unknown or conflicting ownership remain ordering barriers. A barrier is local to one Store's IO queue: its envelope is indivisible, all earlier units are selected first, and later units cannot overtake it. Independent predecessors may still reorder among themselves and share the barrier's physical persist batch. The barrier ends that batch, so successors cannot join it. New cross-peer lifecycle operations must preserve these dependencies when they build persistence work.

Snapshot replacement and peer destruction defer the old parent-dependency release until their replacement metadata or tombstone has persisted. A peer whose destruction is delayed keeps that dependency until an actual tombstone can be prepared. Destruction also clears any remaining self-dependency after tombstone persistence, even if current metadata no longer has a parent. This prevents parent cleanup from removing the state or logs needed to recover a child whose transition is not yet durable.

Selected units are merged into physical persist batches using `raft-worker-max-batch-size`, which defaults to 512 KiB and also controls Raft worker aggregation. A single unit can exceed that target and remains indivisible. This target is independent of the 1 MiB rejoin credit. After persistence, the worker sends Raft messages and persisted-ready notifications and performs dependency removals with their original ordering requirements. Successful persistence continues to update the disk-hang detection progress signal.

The fair worker limits lookahead in expanded persistence units and stops draining channel messages once the pending threshold is reached. One already-read batch message can expand into several units, so the threshold is not an absolute memory cap. Queue selection scans the ledger map's capacity, including recently idle ledgers and empty buckets retained after cleanup. Empty ledgers idle for more than five minutes are cleaned up every 1024 pushes.

## Limits and cost

See the [cross-keyspace correctness argument and coverage matrix](raft-io-keyspace-fairness-safety.md) for the dependency classes, crash-recovery oracles, and requirements for future global ordering features.

An in-flight persist cannot be preempted. Fairness can reduce interference in queued independent work, but cannot guarantee a hard request-latency bound, reserve physical disk bandwidth, or eliminate node-wide IO saturation. Cross-peer barriers can temporarily restrict reordering. It is independent of request scheduler fairness, read-pool fairness, admission control, and storage flow control.

The enabled path adds per-peer splitting, appended/committed-entry and stored-log-header eligibility scans, and pending-peer HashMap updates on enqueue and selection; ownership tracking adds no full-map scan. Folding an operation's policy into the batch is constant work; validating a Ready also examines its messages. The controlled API adds no per-operation queue or WAL-format change. Proposal marking remains independent of the local fairness switch. Queue selection cost still grows with the keyspace ledger map's capacity. Conservative metadata/composite-log, raw-write and old-entry barriers can reduce scheduling freedom; evaluate their frequency alongside throughput, CPU, memory, and victim latency at the intended tenant count and payload distribution. FIFO behavior remains available with fairness disabled; historical off/on results do not prove universal throughput neutrality. The API makes omitted classification conservative; a new shared dependency added inside an already permitted operation still requires an explicit policy review.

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

## Performance evidence

The [controlled three- and four-node test report](https://pingcap.feishu.cn/wiki/X0XJwMvJNizLZukWKgIcnSs0nlK) documents historical same-image fairness off/on comparisons from 2026-09-23, including shared-leader and shared-follower topologies. It is evidence for the scheduling mechanism, not a rerun of the current code. See its image, workload, topology, errors, time-window definitions, and interpretation limits before quoting results.
