# Rfstore Maintainer Guide
This document is for maintainers of the `rfstore` component in this repo.
It focuses on design intent, invariants, and failure behavior.
It intentionally skips routine API details that are easy to read in code.
When you need exact struct fields, read the source under `components/rfstore/src`.

## Quick index
- Scope and mental model
- Project map and reading order
- Invariants and guardrails
- High level architecture
- Threading model and workers
- Batching, fairness, and backpressure
- Message channels and queues
- Store level FSM and metadata
- Peer lifecycle and state
- Witness recovery boundaries
- Internal data structures and caches
- Raft ready pipeline
- Persistence pipeline (rfengine and IO worker)
- Apply pipeline (applier and apply pool)
- Preprocess pipeline (metadata and ordering)
- Kvengine change set pipeline
- Integration points with kvengine and rfengine
- Custom raft log format
- Read path and read index logic
- Write path and proposal lifecycle
- Split, merge, and conf change
- Snapshot creation and restore
- Dependencies and raft log truncation
- Maintenance and background tasks
- Security and encryption
- Recovery, blacklist, and restore flows
- Schema and storage class integration
- GC and file lifecycle
- PD interaction and statistics
- Errors, drops, and backpressure
- Stale peer handling and membership safety
- Configuration knobs with rationale
- Metrics and slow log signals
- Detailed event sequences
- Debugging playbook
- Tests and references

## Scope and mental model
rfstore is the Raft layer for the cloud engine stack.
It owns Raft groups, proposes commands, and applies committed logs.
It uses `rfengine` for raft log and state persistence.
It uses `kvengine` for user data and shard metadata.
Each rfstore region maps to exactly one kvengine shard.
Each region is replicated by a Raft group of peers.
A `Peer` is the local replica of a region in this store.
A `PeerFsm` wraps a `Peer` plus ticker and message handling.
The store has one `RaftBatchSystem` which wires workers and routers.
All messages flow through typed channels (`StoreMsg`, `PeerMsg`, `ApplyMsg`).
The core execution pipeline is propose -> replicate -> persist -> apply -> post apply.

Key terms used in this guide.
- Region: Raft group metadata, key range, and epoch.
- Shard: kvengine storage unit for a region key range.
- Peer: local replica of a region.
- Peer storage: `PeerStorage` implements `raft::Storage` for a peer.
- Raft log: entries stored in rfengine and replicated by raft-rs.
- Apply: applying committed entries to kvengine state machine.
- Preprocess: rfstore only step that updates metadata before apply.
- Change set: kvengine meta change (flush, compaction, ingest, etc).
- Snapshot: a `kvenginepb::ChangeSet` embedded in raft snapshot data.
- Dependents: parent and child region relationships used to gate truncation.
- Lease: leader lease used for local reads.
- Read index: raft safe read mechanism used for linearizable reads.

Design principles that show up repeatedly in code.
- Keep Raft state persistence on the raft thread, but IO in a separate worker.
- Separate preprocessing from apply to keep metadata consistent under lag.
- Avoid blocking the raft loop with expensive tasks (use background workers).
- Make state transitions explicit and monotonic (apply index, preprocessed index).
- Prefer eventual cleanup over synchronous teardown (dependents and delayed destroy).

## Project map and reading order
Start here if you are new to the code.
- `components/rfstore/src/store/store_fsm.rs` for system wiring and store level FSM.
- `components/rfstore/src/store/peer_worker.rs` for raft worker loops and batching.
- `components/rfstore/src/store/peer_fsm.rs` for peer message handling and proposals.
- `components/rfstore/src/store/peer.rs` for core peer logic and raft ready handling.
- `components/rfstore/src/store/peer_storage.rs` for raft storage and snapshot handling.
- `components/rfstore/src/store/apply.rs` for apply state machine (applier logic).
- `components/rfstore/src/store/read.rs` for local read path and lease checks.
- `components/rfstore/src/store/read_queue.rs` for read index queueing and retries.
- `components/rfstore/src/store/msg.rs` for message types and callbacks.
- `components/rfstore/src/store/rlog/mod.rs` for custom raft log encoding.
- `components/rfstore/src/store/util.rs` for shared helpers and epoch checks.
- `components/rfstore/src/store/worker/pd.rs` for PD worker and heartbeats.
- `components/rfstore/src/store/worker/gc.rs` for local file GC.
- `components/rfstore/src/store/worker/schema.rs` for schema and storage class tasks.
- `components/rfstore/src/store/bootstrap.rs` for bootstrap and initial change set.
- `components/rfstore/src/store/recover.rs` for offline recovery flows and blacklist.
- `components/rfstore/src/store/config.rs` for configuration and defaults.
- `components/rfstore/src/router.rs` and `components/rfstore/src/store/transport.rs` for routing.

Related docs that provide feature level context.
- `doc/features/rfstore.md` for a concise runtime flow overview.
- `doc/features/txn_file.md` for transaction file handling details.
- `components/rfengine/README.md` for raft log persistence details.
- `components/kvengine/README.md` for shard behavior and change sets.

## Invariants and guardrails
These invariants are enforced across rfstore and should not be violated.
They explain many design choices in the code.

Raft state invariants.
- `applied_index` and `applied_index_term` are monotonic per peer.
- `RaftState::last_preprocessed_index` is monotonic per peer.
- `RaftState::last_index` is monotonic unless a snapshot is restored.
- `RaftTruncatedState` only moves forward unless in restore flows.

Metadata invariants.
- `RegionEpoch` must never move backward.
- `preprocessed_region` is always at least as new as `region`.
- `ShardMeta::seq` strictly increases with change sets.
- Change sets for a shard must be applied in sequence order.

Safety invariants.
- A snapshot cannot be applied while dependents exist.
- A peer cannot be destroyed while dependents exist.
- A split or merge proposal is rejected if metadata is known to be stale.
- Local reads require the leader lease to be valid.
- A peer re-syncs max ts from PD when it becomes leader and after commit merge.
  Async-commit and 1PC prewrites are rejected until the sync finishes.

Progress invariants.
- Persisted ready numbers must be applied before apply resumes.
- Read index responses are ordered by proposal time in the read queue.
- Pending apply results must be handled in order.

Guardrails in code.
- `check_region_epoch` and `check_peer_id` guard request validity.
- `cmd_epoch_checker` rejects proposals when metadata is stale.
- `paused_apply_queue` delays apply if a change set is pending.
- `dependents_is_empty_or_only_self` gates snapshot apply and destroy.

## High level architecture
rfstore sits between the network layer and kvengine.
It runs several worker threads and communicates through internal channels.
It also integrates with PD for heartbeats, splits, and stats.

High level flow.
Client request -> Router -> Raft worker -> Raft log persistence -> Apply worker -> kvengine

Key components in one diagram.
```ascii
+-----------------------+         +--------------------+
|   network / service   |         |        PD          |
|   (cloud_server etc)  |         | heartbeats, splits |
+-----------+-----------+         +---------+----------+
            |                               ^
            v                               |
     +------+-------------------------------+------+
     |                rfstore                     |
     | +-----------+   +-----------+   +--------+ |
     | | RaftWorker|   | ApplyWork |   | IoWork | |
     | | (peer FSM)|   |  (apply)  |   | persist| |
     | +-----------+   +-----------+   +--------+ |
     |    ^  ^  ^           ^                |    |
     |    |  |  |           |                v    |
     | StoreMsg PeerMsg   ApplyMsg        rfengine |
     |    |  |  |                                |
     +----+--+--+--------------------------------+
              |
              v
           kvengine
```

## Threading model and workers
rfstore is intentionally multi threaded to keep Raft loops responsive.
Each worker is single purpose and communicates through channels.

Raft worker threads.
- One main Raft worker (`RaftWorker`) runs the main loop.
- Optional auxiliary Raft workers (`RaftAuxWorker`) offload inbox processing.
- Aux workers are enabled dynamically based on `main_worker_max_util` and `aux_worker_max_util`.
- Explicit LogOnly Stores keep peer and Store messages on the main Raft worker.
  Its Store-wide witness admission needs one ordered pending-state frontier;
  auxiliary workers cannot publish independent Raft batches until they share
  that frontier. Other Store modes retain normal auxiliary-worker scheduling.
- Aux workers only take work when the main worker is saturated and `raft_wb` is empty.
- The main worker syncs with aux workers each loop to avoid races.
- Raft workers handle `PeerMsg` and `StoreMsg`, then call `Peer::handle_raft_ready`.
- Raft workers own the `RaftContext` and `StoreContext` lifetimes.

Apply pool threads.
- Apply runs on an async apply pool (`yatp_pool::FuturePool`) created by `RaftBatchSystem`.
- Each region has a small apply queue (`ApplyTaskState`) and an `is_running` flag.
- Raft workers enqueue `ApplyMsg` batches into the per-region queue.
- A per-region `ApplyFuture` is spawned on demand and drains queued tasks.
- `ApplyFuture` yields (reschedules) after a small time slice to improve fairness.
- Apply pool size is configured via `Config::apply_batch_system.pool_size` and can be scaled online.

IO worker thread.
- `IoWorker` persists raft write batches to rfengine.
- It also sends raft messages after persistence and notifies `PeerMsg::Persisted`.
- IO writes are batched to reduce write amplification.

PD worker thread.
- `PdRunner` handles store and region heartbeats, split scheduling, and stats.
- It is wired by `RaftBatchSystem::spawn` and receives `PdTask` from store and peers.

GC worker thread.
- `GcRunner` periodically removes unused local files.
- It also runs IA GC when IA is enabled in kvengine.

Schema worker thread.
- `SchemaRunner` checks schema files and storage class metadata.
- It can request region splits or storage class updates.
- Storage-class transition completion is normally event driven: after apply
  finishes the storage-class change set, the apply side notifies
  `SchemaRunner`; proposal callback errors also notify the runner so false
  inflight entries are removed. The runner's timer is only a low-frequency
  stuck-transition guard.

Split-check worker thread.
- CPU-range fallback uses a dedicated single-thread worker so synchronous SST
  metadata and index reads cannot occupy the shared background pool.
- The scheduler admits at most one task per Store. A busy worker drops new
  best-effort fallback attempts instead of queuing them.
- A task resolves the current active kvengine Shard by Region ID and version
  when it starts, so queued work does not retain or inspect a replaced Shard.

Rationale for this layout.
- Raft loops must stay fast and are isolated from IO and heavy background work.
- Apply is CPU heavy and is parallelized across multiple threads.
- IO batching improves throughput and reduces sync overhead.
- Cold peers avoid regular Raft ticks and use segmented low-frequency scheduling.

Peer ownership and cold criteria.
- All peers remain in the main worker's Store peer map. Main and auxiliary
  workers process inboxes for every state; auxiliary work is synchronized
  before Store messages. State transitions change tick scheduling without
  transferring inbox ownership to another long-lived worker.
- `cold_region.policy` controls role eligibility only: `disabled` permits no
  peer, `enable-follower` permits followers, and `enabled` permits both leaders
  and followers.
- `ColdPeerState` has three runtime-only states: `Regular` runs normal ticks,
  `TempRegular` retains scheduling while safety or progress work drains, and
  `Cold` skips regular Raft ticks. Eligibility requires an initialized,
  persisted full-keyspace or multi-keyspace shard with no data or an old
  `max_ts` and no outstanding progress. Partial single-keyspace shards stay
  active even when empty so restore and ingest can use pre-split ranges. The
  unsplit bootstrap full-range shard also stays active until it is split.
- `TempRegular` suppresses timeout-driven campaigns. A leader continues normal
  Raft ticks only while active replication or other progress requires them.
- `PreCandidate` and `Candidate` peers are always `Regular`, so an explicit
  cold recovery campaign uses normal Raft election retries until it resolves.
- Cold peers use a 4096-segment low-frequency ticker. Cold leaders report to PD
  on the nominal five-minute sweep and send standard Raft heartbeats on a
  distributed nominal thirty-minute cadence driven by completed sweep count.
  Cold followers use the same sweep for stale-peer checks and for leader
  discovery when the leader is unknown or its Store is confirmed down by PD.
- A leader whose Region epoch changes retains one runtime-only PD heartbeat
  retry. Newly split children on the parent leader's Store do the same. The
  retry is cleared by a scheduled heartbeat or consumed before entering `Cold`.
- Foreground reads recover leadership on demand. Probe and read-index timeouts
  can start one campaign for a promotable voter; learners never campaign.
- Startup waits out any pre-restart leader lease. An eligible peer can then
  enter `Cold` immediately and satisfies startup-batch connectivity without a
  leader connection.
- Detailed behavior and invariants are documented in
  `doc/features/cold-region-on-demand-raft.md`.

## Batching, fairness, and backpressure
rfstore batches work to balance throughput and latency.

Batching in the raft worker.
- `RaftWorker::receive_msgs` coalesces peer messages into batches.
- `raft_worker_max_batch_size` caps batch size by estimated message bytes.
- `MAX_BATCH_COUNT` caps batch size by message count.
- Inbox processing is per peer to preserve ordering.

Tick segmentation.
- Peer ticks are segmented by region id hash.
- Base tick delivery is spread over multiple loops. The initial PD heartbeat,
  maintenance, and long-check schedules are additionally placed at a stable
  region-id-hashed offset across their own intervals; interval changes
  recompute the offset without postponing an existing earlier deadline, while
  subsequent runs retain the regular cadence.
- Large stores can enable deterministic startup batching based on a stable hash
  of `region_id`, then `mod startup_batch_count` (derived as
  `ceil(local_peer_count / startup_peer_per_batch)`).
- Startup batching only delays periodic tick activation for loaded peers.
- Loaded peers are still registered immediately, so incoming Raft messages can
  step them before their startup batch is activated.
- A startup batch only begins its connectivity wait timeout after every peer in
  the batch has consumed `PeerMsg::Start` and initialized its ticker.
- An initialized `Cold` peer immediately satisfies the batch connectivity
  condition because it intentionally has no leader connection; its passive
  recovery is delegated to the cold ticker.
- Once the wait begins, the batch can advance after all peers connect, once the
  connected peer ratio reaches `startup_batch_connected_threshold_percent`, or
  when the wait timeout expires.

Apply batching.
- Apply work is queued per region as `ApplyTask` items (each holds a batch of `ApplyMsg`).
- At most one `ApplyFuture` per region runs at a time and drains the per-region queue.
- `ApplyFuture` uses explicit yielding to avoid a single region monopolizing apply threads.

IO batching.
- `IoWorker` merges multiple write batches into one persist call.
- This reduces fsync frequency and write amplification.

Backpressure points.
- Peer and store channels are bounded by `channel_capacity` or worker specific limits.
- `DiscardReason::Full` is returned when channels are saturated.
- The main `RaftRouter` -> raft worker peer queue uses a loose message-count
  bound for `PeerMsg::RaftMessage` only, configured from
  `notify_capacity`. Non-raft peer messages bypass this limiter with
  `force_send`, so they are not rejected by raft-message backlog pressure.
- Raft worker logs slow loops to surface persistent overload.

Fairness tradeoffs.
- Larger batches increase throughput but can increase tail latency.
- Cold peers are excluded from regular tick batches.

## Message channels and queues
rfstore uses typed channels to keep responsibilities clear.

`RaftRouter` contains two senders.
- A store sender for `StoreMsg`.
- A peer sender for `(region_id, PeerMsg)`.
- The peer sender applies the loose count cap only to `PeerMsg::RaftMessage`.
  When the loose cap is reached, additional raft messages may be dropped at
  enqueue time while internal progress messages still flow through `force_send`.

Store messages (`StoreMsg`).
- Tick scheduling for store level periodic tasks.
- Store start and shutdown coordination.
- Incoming raft messages that need peer creation or validation.
- Engine change set notifications from kvengine.
- Region queries for PD or higher layers.
- Apply result forwarding to store FSM.

Peer messages (`PeerMsg`).
- Raft messages from transport (`RaftMessage`).
- Proposals from clients (`RaftCommand`).
- Peer ticks and lifecycle events.
- Apply results and post apply signals.
- Change set preparation results and snapshot events.

Apply messages (`ApplyMsg`).
- Apply committed raft entries (`Apply`).
- Registration when a peer is created or recreated.
- Change set prepare and apply tasks.
- Merge preparation and commit resume tasks.
- Transaction file preparation and resume tasks.
- Maintenance and unsafe destroy requests.

Why three tiers of messages.
- Store level messages gate peer creation and global tasks.
- Peer level messages preserve per region ordering and isolation.
- Apply level messages keep heavy apply work off the raft loop.

## Store level FSM and metadata
The store level FSM (`StoreFsm`) coordinates peers and store tasks.
It is created by `RaftBatchSystem::new` and driven by the main Raft worker.

Store initialization.
- `RaftBatchSystem::spawn` wires workers, PD scheduler, and transports.
- It loads existing peers by scanning rfengine region states.
- Tombstone peers are cleared on restart to avoid resurrecting stale peers.

`StoreMeta` is the shared metadata cache.
- `RegionMap` indexes regions by id and by end key.
- `readers` is a concurrent map of `ReadDelegate` for local reads.
- `pending_msgs` keeps early vote or append messages for newly split regions.
- `black_list` optionally filters regions, keyspaces, or tables.

`RegionMap` tradeoffs.
- End key BTree allows fast range scans for sync region queries.
- Overlap checks remove older entries when a new region arrives.
- Epoch comparison prevents overwriting newer regions with stale metadata.

Store level ticks.
- `STORE_TICK_PD_HEARTBEAT` drives store stats to PD.
- `STORE_TICK_UPDATE_SAFE_TS` updates safe ts via PD.
- `STORE_TICK_LOCAL_FILE_GC` triggers local file GC.

Store message handling highlights.
- `on_raft_message` validates store id and epoch, and respects blacklist.
- `on_apply_result` drains pending apply results and updates store metadata.
- `on_prepare_merge_request` re proposes merge commands after apply.
- `on_destroy_peer` enforces dependent checks before destruction.

Design rationale.
- Store FSM owns region maps to avoid per peer scans.
- Apply results are handled at store scope because they update global maps.
- Blacklist is enforced early to avoid creating peers that should stay isolated.

## Peer lifecycle and state
Peers can be created locally or by incoming raft messages.

Creation paths.
- `PeerFsm::create` is used for bootstrap, split, and merge creation.
- `PeerFsm::replicate` is used for peers created by raft messages.
- `RaftBatchSystem::load_peers` restores peers from rfengine state.

Key state objects inside a peer.
- `PeerStorage` implements `raft::Storage` and owns raft state.
- `RaftState` stores term, vote, commit, last index, and last preprocessed index.
- `RaftApplyState` stores applied index and applied index term.
- `SnapState` tracks snapshot application state (`Relax`, `Applying`, `ApplyAborted`).
- `pending_merge_state` and `want_rollback_merge_peers` track merge progress.
- `preprocessed_region` tracks metadata that has been preprocessed but not yet applied.
- `ApplyTaskState` queues pending apply tasks for the region and tracks whether an `ApplyFuture` is running.

Why `preprocessed_region` exists.
- Apply is async and can lag behind the raft loop.
- Preprocess must update metadata for split and merge validation immediately.
- Using `preprocessed_region` keeps epoch decisions consistent before apply catches up.

Peer destruction path.
- Peers can be destroyed by apply results or stale messages.
- Destruction is delayed if dependents exist or snapshot is applying.
- The store FSM enforces these gates to avoid unsafe log truncation.

## Witness recovery boundaries
A peer with `is_witness` participates in Raft but is never a data-serving
leader. Treat `Peer::is_data_leader` as the capability check for leases,
max-ts, in-memory locks, reads, split/schema work, and data compaction. A
witness rejects KV, replica-read, stale-read, and ordinary admin requests even
while it temporarily leads Raft.
Data observers receive a follower role and no leader hint for a witness leader;
the actual Raft role remains unchanged for consensus and recovery.
See the [progress and leadership consumer matrices](../../doc/features/witness-consumers.md)
when adding an apply-index consumer or leader-only side effect.

A witness leader autonomously probes an active full voter on Raft ticks; PD
is not required. Versioned recovery contexts bind the target, term, epoch and
session to separate durable-log and ordered-apply progress. The prototype waits
for the entire committed prefix to apply, conservatively including KV entries,
before standard raft-rs transfer. It ignores ordinary PD transfer requests and
does not restart an active transfer's timeout. Lost probes and timed-out transfers
are retried; role changes invalidate the session. Regions containing a witness
never enter Cold, so elections and recovery keep ticking without PD.
Unrelated learner snapshots do not block recovery transfer, while the ordinary
transfer path keeps its all-peer snapshot check.

A witness advances a durable control apply cursor in rfengine and preprocesses
ShardMeta updates, but it never applies user data or materializes a KVEngine
shard. Snapshot generation is selected by the target peer: a witness target
receives a tagged LogOnly snapshot, while a full target receives a full
snapshot. A witness source can generate a full snapshot for a full voter from
ShardMeta and the shared DFS files, after the Ready carrying the metadata has
persisted. The receiver still prepares files and completes data installation;
W never materializes them. Data learners, including TiFlash, wait for a full
leader. Existing initial-flush, epoch, request-index and retained-suffix checks
still apply. Startup recovery must likewise exclude witness ShardMeta from
KVEngine recovery; metadata remains in rfengine for Raft and control recovery.

Explicit `raftstore.store-capability = "full" | "log-only"` is a Store-owned,
restart-only admission boundary; the default `legacy` preserves existing mixed
placement. Peer-0 capability state survives peer removal and forbids changing or
disabling an explicit mode. Validate it and all active peers before KV recovery,
then enforce it at peer creation, member proposals and snapshot admission. The
durable Store drain owner is loaded before Store workers start. A LogOnly Store
re-reserves its unfinished physical IO plan on restart; failed re-reservation
stops startup, and Full/Legacy cannot ignore a retained owner marker. The
fixed-size v4/v5 owner record persists separate total/recovery IO counters and
the remaining Full flush-command count. Legacy v2/v3 records fail startup
closed: their physical quote omitted recovery-election IO, and expanding their
shorter marker after pressure begins is unsafe. Peer tombstone, all-log truncation,
and the terminal Store marker share one isolated prepaid batch. On restart the
terminal marker requires the matching durable peer tombstone and truncation; it
keeps the owner claim even though no live peer is loaded. The joined IO worker
drives terminal owners through seal, physical proof, and all-copy durable clear,
including after restart without a peer FSM. Single-flight backend callbacks are
polled with bounded idle retries; shutdown never waits for them or releases an
unfinished claim. Active-owner sealing requires the main admission frontier to
be frozen first; engine indices alone cannot authorize it. The reserved
`cse-store-capability` declaration advertises this local authority to PD;
ordinary placement labels never authorize a different local mode. Explicit-mode
leaders query/cache immutable destination declarations before adding/promoting a
remote peer; unknown targets fail closed without blocking the Raft thread.
Existing-group recovery and transfer do not consult this PD cache.
The [wire protocol version](src/store/capability.rs) is separate from the immutable role label. New LogOnly or
immutable-object membership changes require compatible declarations from the
controller and every resulting remote member, including data learners. Controller
permits bind the Region epoch, expire after five seconds and are consumed once;
HA and scheduling-primary changes cannot reuse a permanent positive cache.
Removal and leaving joint state remain available without those lookups. Positive reader
declarations are sticky for Store identity in PD, even after returning to 3F.

Peer capability is immutable within a conf change. Replacing a full peer with a
witness, or the reverse, requires removing the old peer and adding a new peer.
Split children inherit `is_witness` from the corresponding parent peer.
Full leaders may propose split, merge, and restore-shard commands for witness
groups. Witness preprocessing persists the same topology metadata and emits
ordered control results without preparing data files or creating KV shards.
Split children persist their initial control cursor in the metadata batch.
Committed merge source tombstones take precedence during restart recovery;
parent/dependent gates continue to protect logs and DFS references. A temporary
witness leader cannot initiate topology work, but may hand off after applying
an existing PrepareMerge or joint configuration so the Full leader can finish it.

Never run the full-peer Raft log GC rule on a witness. A follower W may truncate
at most `SafeMax = min(ShardMeta.data_sequence, control applied_index)` after the
metadata Ready has persisted. The checkpoint proves that a Full already created
the shared DFS files and committed their ChangeSet; it does not wait for a
lagging Full to apply. W cannot use the Full-peer empty-memtable shortcut to
advance `data_sequence`. While both percentage and absolute-space guards are
healthy, W retains the checkpointed prefix as optional fast catch-up history.
It truncates to SafeMax at the configured used-space high watermark or when
free space reaches twice the control reserve; the absolute guard prevents a
small Raft device from entering business backpressure before percentage-based
GC becomes eligible. Disk pressure authorizes timing, never a larger boundary.
Pressure feedback charges only the suffix newer than the
sampled SafeMax, so optional history does not repeatedly force another flush.
Filesystem sampling remains asynchronous and unknown/stale samples do not
authorize GC. GC persists ShardMeta, Region state, control cursor and truncated
index/term in one rfengine batch. Parent/dependent, merge and snapshot
installation gates still apply. A temporary W leader pins its entire log suffix
until it steps down, conservatively protecting every active recovery session.
Pending Full-peer restore truncation cannot bypass these limits.

DFS reference inspection combines Full/W ShardMeta, parent chains, the entire
retained suffix (including uncommitted external references), Full-shard pending
files, and durable outgoing-snapshot roots. The versioned status endpoint binds
the inventory to Store/cluster identity. Legacy `/kvengine/files` is fenced
permanently after using witnesses or immutable recovery copies.

With `dfs.immutable-gc` enabled on every participant, incoming log, snapshot and
online topology references get fresh immutable physical copies before the IO
worker persists/acknowledges them. Restart reconstructs protection from ShardMeta
and retained logs; snapshots wait for metadata persistence. Snapshot roots live
under store-owned rfengine state and are retired only after a validated durable
AppendResponse from the target, never by timeout. Lost acknowledgements or
permanently removed targets conservatively retain their object roots.

GC lists each candidate page before collecting references, then mutates only
those exact physical keys. A later publisher creates another key, so even an
old request completing after a crash cannot re-mark its recovery copy. Missing
participants, capability/mode/identity mismatches and concurrent inventory
replacement fail closed. Store-owned capability state rejects disabling key
resolution after restart. See [immutable GC protocol](../../doc/features/witness-immutable-gc.md)
for rollout, storage costs and the prototype's cleanup limits.

## Internal data structures and caches
rfstore maintains several per peer caches for performance.
These caches also affect correctness in subtle ways.

Proposal queues.
- `ProposalQueue` tracks pending proposals with term and index ordering.
- It is used to match committed entries back to callbacks.
- Stale proposals are rejected when terms move forward.

Pending command queue in apply.
- `PendingCmdQueue` mirrors proposals on the apply side.
- Conf change callbacks are tracked separately from normal ones.
- This separation prevents losing a conf change when leadership flips.

Read index queue.
- `ReadIndexQueue` stores `ReadIndexRequest` objects.
- Each request has a UUID context and a propose timestamp.
- For followers, a map tracks UUID to queue offsets.

Lock cache.
- The applier keeps a lock cache for MVCC lock records.
- It avoids repeated reads from kvengine when applying commits.
- The cache is shrunk on maintenance ticks to control memory usage.

Memtable state.
- `MemTableState` tracks writable memtable size and flush thresholds.
- The applier updates it after each write batch.
- Leaders propose a `SwitchMemTable` custom log when needed.

Bucket statistics.
- Bucket metadata and stats are tracked per peer.
- They are updated on apply and reported to PD by the leader.

Per-peer memory.
- A store can host tens of thousands of small keyspaces, one peer each, so
  per-peer fixed cost and retained capacity dominate process memory.
- Per-peer buffers and queues must not keep their high-water capacity: reused
  encryption/decryption buffers are dropped after large entries, rarely used
  change-set maps are freed once empty, and raft-rs inflight buffers are freed
  on the maintenance tick.
- Rarely set large fields are boxed to keep `PeerFsm` within its allocation
  size class.
- `tests/cloud_engine/small_keyspace_memory.rs` measures per-peer cost and
  retained capacity after a write burst.

## Raft ready pipeline
`Peer::handle_raft_ready` is the core raft loop entry point.
It is called from the raft worker after processing peer inbox messages.

Ready handling flow.
- Skip if the peer is pending removal or applying snapshot.
- Skip if no ready is available.
- If a snapshot is pending and dependents exist, defer handling.
- Update reported leader id and notify coprocessor host if changed.
- Get `Ready` from raft-rs and collect `ReadyStats` for logging.
- On leader, build and send raft messages for `ready.messages`.
- Apply read states from `ready.read_states` to serve pending reads.
- Preprocess committed entries and build apply messages.
- Hand off raft entries and snapshot to `PeerStorage::handle_raft_ready`.
- Collect persist messages and build `PersistReady` for IO worker.
- Advance raft append asynchronously and update per ready bookkeeping.

Why snapshots are gated.
- Applying a snapshot clears metadata and truncates logs.
- If dependents exist, they might still need the parent log for recovery.
- The guard avoids destroying data needed by child peers.

## Persistence pipeline (rfengine and IO worker)
Persistence is split between the raft loop and the IO worker.

In raft thread persistence.
- `RaftContext` collects `raft_wb` and `persist_readies` per batch.
- `persist_states` applies the write batch to rfengine and sends an `IoTask`.
- `IoTask` contains persisted readies and merged write batches.
- An owner-funded batch bypasses generic `prepare_io` only when its IO task
  still matches the exact logical write set captured after funding finalized
  the Store owner marker. Raw Ready/state tokens remain restricted to the
  witness peer and permitted Store image. A token minted from the private
  complete Ready projection may additionally carry its exact split/merge peer
  images and ordered DFS/dependency effects; the IO boundary validates all of
  them again and rejects post-prepayment mutation. Checkpoint GC may also
  rewrite the fixed sticky DFS fence in that Store image. A task token can
  cover state-only control/GC writes with no Raft Ready number, after the
  producer constructs the prospective batch before changing live state.
  `post_apply` flushes earlier Store writes, funds a private prospective control
  cursor batch, then advances the live cursor and immediately publishes that task.
  Witness GC likewise flushes earlier writes, plans ShardMeta, Region state,
  control cursor, and truncation atomically, funds the exact image, then advances
  the in-memory truncated cursor and publishes the isolated task.
  RFEngine validates original funding at apply and persist; mixed peer state
  fails before apply.

IO worker flow.
- `IoWorker` receives `IoTask` and merges write batches.
- It persists a combined batch via `rfengine::RfEngine::persist`.
- After successful persistence, it settles an optional Store drain task token
  before routing peer callbacks. Owner durability cannot depend on a peer
  surviving until `PeerMsg::Persisted` is delivered, or on state-only writes
  having a Ready callback. A token without a Store owner fails closed; stale
  incarnation, owner and publication identities are ignored.
- It sends raft messages after persistence to avoid sending unpersisted logs.
- It returns `PeerMsg::Persisted` to the raft worker for each ready.
- It sleeps to enforce `io_worker_min_write_duration` to reduce write amplification.

Why persistence is split.
- Raft loop must not block on IO to maintain responsiveness.
- IO batching improves throughput and reduces sync overhead.
- The `Persisted` callback synchronizes raft state transitions.

## Apply pipeline (applier and apply pool)
Apply is the state machine execution path for committed entries.
It runs on an async apply pool to avoid blocking the raft loop.

Apply execution model.
- Raft workers build `ApplyMsg` batches per region and enqueue them to `ApplyTaskState`.
- A region spawns at most one `ApplyFuture` at a time; the future drains the queued tasks.
- Each apply pool thread owns a thread-local `ApplyContext` used by futures running on that thread.
- `ApplyFuture` may reschedule/yield after a short time slice when more tasks remain.
- Apply latencies are recorded via per-thread local histograms and periodically flushed.

Apply message types (non exhaustive).
- `Apply` holds committed raft entries and proposals.
- `Registration` reinitializes an applier for a peer.
- `PrepareChangeSet` and `ApplyChangeSet` handle kvengine change sets.
- `PrepareMerge` and `PrepareCommitMerge` handle merge sequencing.
- `ResumeCommitMerge` resumes apply after background preparation completes.
- `PrepareTxnFile` and `ResumeTxnFile` handle transaction file flows.
- `Maintenance` triggers lock cache shrink and memtable switching logic.
- `UnsafeDestroy` initiates peer destruction from apply side.

Apply result propagation.
- `Applier::finish_for` builds `MsgApplyResult` with exec results.
- Exec results include split, merge, conf change, and destroy operations.
- Results are sent back to the raft worker via `PeerMsg::ApplyResult`.
- The store FSM consumes results to update global region metadata.

Callback management.
- `PendingCmdQueue` keeps callbacks ordered by index and term.
- Conf change callbacks are separated from normal callbacks.
- Stale callbacks are notified when terms advance or roles change.
- CDC apply-response fence: each committed-entry pass snapshots the CDC
  observing bit once at pass entry. When the snapshot is active, matched
  applied callbacks are retained in applied-entry order, the accumulated
  observer batches are flushed once at the common tail of the pass, the
  retained callbacks are invoked immediately after the flush returns, and
  `finish_for` runs after all callback invocations. This preserves
  `MultiBatch enqueue -> applied response -> commit ts allocation` so CDC
  resolved-ts cannot advance past a lock it has not seen. When the
  snapshot is inactive, matched callbacks are invoked immediately inside
  the entry handler. The tradeoff is deliberate: every matched callback
  variant in an active pass, not only prewrite-class successes, waits for
  the terminal flush, while inactive-pass callbacks, stale callbacks, and
  callbacks outside the committed-entry loop keep their immediate paths.
  The snapshot must not be replaced by per-entry checks: individual
  observe-handle changes and whole-applier registration replacements are
  serialized with apply messages and cannot occur mid-pass, but the
  installed handle's shared atomic observing bit can stop concurrently,
  and a single snapshot prevents mixed callback policy and matched
  callback reordering within one pass.

## Preprocess pipeline (metadata and ordering)
Preprocess is a rfstore specific step performed on the raft thread.
It exists to update metadata and schedule apply tasks before apply executes.

When preprocess is triggered.
- Entries with `ProposalContext::PRE_PROCESS` are preprocessed.
- The flag is set for split, merge, and kvengine change set proposals.
- Custom logs for engine meta and txn file refs also use this path.

Preprocess data structures.
- `PreprocessRef` borrows a peer but only exposes metadata and raft state.
- `PreprocessContext` carries rfengine write batch plus an explicit
  `PreprocessScene` describing whether the caller is online raftstore,
  backup-side restore preprocessing, or merged-engine replay.
- `preprocessed_region` holds metadata after preprocess but before apply.
- `preprocessed_index` prevents reprocessing already preprocessed entries.

Preprocess responsibilities.
- Update `ShardMeta` with change sets before they are applied.
- Persist updated raft state and engine meta into rfengine write batch.
- Schedule apply messages (`ApplyMsg`) for async apply threads.
- Validate split and merge conditions that depend on up to date metadata.
- Enforce scene-specific safety policy for engine-meta logs. In particular,
  the `Restore` scene rejects `restore_shard` before any meta or
  raft-state writes because `restore_shard` is not transactional and has no
  timestamp, so backup-side preprocessing cannot decide whether it belongs before or
  after a later `truncate_ts` boundary.

Why preprocess is separate from apply.
- Apply is async and can lag behind the raft loop.
- Merge and split checks need up to date metadata immediately.
- Preprocess provides a deterministic ordering point for metadata updates.

Failure handling in preprocess.
- Errors are recorded per (term, index) in `PreprocessErrors`.
- When apply callbacks are resolved, preprocess errors are surfaced to clients.
- This preserves correctness without aborting the whole apply pipeline.

## Kvengine change set pipeline
Change sets represent kvengine metadata updates (flush, compaction, ingest, etc).
They are generated by kvengine and replicated via raft to all peers.

Where change sets originate.
- `MetaChangeListener::on_change_set` sends `StoreMsg::GenerateEngineChangeSet`.
  Normal flushes carry a move-only local obligation beside the replicated
  ChangeSet; compaction and other producers carry no obligation.
- The store FSM forwards it to the target peer for proposal.
- The peer wraps the change set in a custom raft log.

Normal-flush obligation ownership follows proposal routing and leader-transfer
retries. It records the exact locally accepted Raft index rather than relying on
the conditional proposed callback. A confirmed rejection rearms the generation;
an accepted entry stays claimed until KVEngine apply removes its immutable
memtable. RFStore rejects a routed envelope if its process-local shard
incarnation no longer matches KVEngine, including same-id/version snapshot
replacement. The obligation and incarnation are local-only and are never
encoded in the Raft log.

Preprocess for change sets.
- Preprocess validates shard version against `ShardMeta`.
- Duplicated change sets are detected and skipped.
- Ingest change sets check overlap (unless legacy ingest).
- `kvengine::Engine::meta_committed` is invoked for bookkeeping.

Meta persistence strategy.
- Full metadata is stored under `KV_ENGINE_META_KEY` in rfengine.
- Diffs are stored under `KV_ENGINE_META_DIFF_KEY` when enabled.
- Snapshot diffs are stored under `KV_ENGINE_META_SNAP_DIFF_KEY`.
- Diffs are merged on load to reconstruct full `ShardMeta`.
- When diffs grow beyond a threshold, metadata is rewritten fully.

Prepare and apply phases.
- `ApplyMsg::PrepareChangeSet` calls `engine.prepare_change_set` in a background thread.
- The result returns to the raft worker as `PeerMsg::PrepareChangeSetResult`.
- `ApplyMsg::ApplyChangeSet` applies prepared change sets in order.

Ordering and pausing.
- `scheduled_change_sets` records change set sequences.
- `prepared_change_sets` stores prepared results by sequence.
- `paused_apply_queue` delays apply when a change set must be applied first.
- This avoids applying raft logs that depend on a change set not yet applied.

Special cases.
- Snapshot change sets reset apply state from snapshot metadata.
- Restore shard change sets bump region version to avoid stale change sets.
- Storage class updates may require reloading existing files.

## Integration points with kvengine and rfengine
rfstore sits between kvengine and rfengine and must honor both contracts.

kvengine integration points.
- Apply path writes MVCC data via kvengine write batches.
- Change sets are prepared and applied by kvengine.
- Shard metadata is stored in rfengine but interpreted by kvengine.
- Memtable switching is triggered from apply and executed in kvengine.
- Storage class updates reload files in kvengine.

rfengine integration points.
- Raft logs and state are persisted to rfengine via write batches.
- Engine meta and meta diffs are stored as state keys in rfengine.
- Dependents are tracked in rfengine and used to gate truncation.
- Peer state is stored with epoch derived keys.

Why meta lives in rfengine.
- Raft metadata must be durable with raft logs to ensure consistency.
- kvengine snapshots use rfengine metadata for recovery coordination.

## Custom raft log format
Custom raft logs encode user data operations efficiently.
They avoid extra lookups and minimize apply overhead.
The physical header is `type(1) | reserved(1) | entries`; the second byte is
reserved and currently not validated or negotiated. Rolling-upgrade safety
therefore relies on the feature gate preventing newly introduced type bytes
from being emitted before every apply node understands them.
Type ids are append only once assigned. In particular, type id `11` is
reserved because older builds used it for `TYPE_TRIGGER_MAJOR_COMPACTION`.

`CustomRaftLogType` highlights.
- Prewrite and PessimisticLock write to `LOCK_CF`.
- Commit writes to `WRITE_CF` and removes locks.
- Rollback records rollback info and optionally deletes locks.
- OnePc combines prewrite and commit semantics.
- EngineMeta carries kvengine change sets.
- ResolveLock applies commit or rollback for a batch.
- SharedLockModifies / SharedLockWritePut / SharedLockLockPut /
  SharedLockLockDelete encode direct write-CF and lock-CF updates for
  shared-lock lifecycle requests whose holder-level lock changes cannot be
  represented by the older compact commit/rollback shortcuts.
- SwitchMemTable forces memtable switching by size.
- TriggerTrimOverBound triggers range trimming based on shard bounds.
- TxnFileRef applies transaction file references.

Why custom logs exist.
- MVCC operations are hot and need minimal overhead in apply.
- The log format is compact and avoids repeated parsing of RaftCmdRequest.
- It allows per entry direct iteration over payload data.
- Shared-lock support extends this scheme without abandoning the fast path:
  normal exclusive commit/rollback still use the existing compact encodings,
  while shared-lock holder updates fall back to explicit replay records that
  let apply rewrite a lock blob in place instead of assuming delete-only lock
  changes.
- The cloud builder intentionally keeps this provenance batch-level only. For
  request types whose compact encodings cannot represent shared-lock holder
  updates, a request marked `shared_lock_lifecycle` is emitted as
  `SharedLockModifies`; otherwise the older compact encodings remain untouched.
  Pessimistic-lock acquire uses the same flag to bypass in-memory lock writes,
  but still replays through the normal pessimistic-lock custom log.
- Apply therefore has to preserve normal MVCC behavior even when a mixed batch
  replays an ordinary commit entry through `SharedLockModifies`, especially for
  long-value `WriteType::Put` records whose default-CF payload already exists.
  For a given key, any `WritePut` replay item must appear before lock-CF
  updates in the same custom log so this fallback can still read the original
  lock state deterministically.

## Transaction file flow and locks
Transaction files are handled through the `TxnFileRef` custom log type.
This flow is easy to break if ordering is not respected.

Preprocess phase.
- `preprocess_txn_file_ref` validates shard version against `ShardMeta`.
- The txn file ref is merged into shard metadata at the log index.
- In the online raftstore scene, `ApplyMsg::PrepareTxnFile` is always scheduled.
- Restore and merged-engine scenes still skip online preparation and rely on
  kvengine fallback during replay.

Apply phase.
- The applier pauses the apply queue at the entry index for txn file refs.
- The applier records GC protection for txn chunks before dispatching the
  txn-chunk worker, so re-registration and destroy cleanup can always observe
  and clear that state.
- `handle_prepare_txn_file` prepares txn chunks and materializes a full
  `TxnFile` on the txn-chunk worker pool.
- `PeerMsg::PrepareTxnFileResult` and `ApplyMsg::ResumeTxnFile` carry an
  in-memory `apply_generation` token in addition to peer/log identity.
- Snapshot-ready re-registration bumps `Peer.apply_generation` before
  enqueuing `ApplyMsg::Registration`, so async txn-file results from the old
  applier lifetime can be identified later.
- Generation validation happens only in the applier. Peer FSM still checks
  `peer_id`, but it must not reject results by generation because the old
  applier stays current until registration is actually applied.
- The applier keeps prepared txn files ordered by raft log index and prunes
  stale entries on snapshot jumps.
- Re-registration and destroy may bulk-drop the old lifetime's txn-file
  pending-file tracking, while a stale same-peer cross-generation result only
  removes pending-file tracking for its exact log index.
- After generation matches, missing pause entries are still treated as logic
  bugs; `pick_unpause()` must continue to succeed for same-generation results.
- `exec_txn_file_ref` writes metadata for primary keys into `EXTRA_CF`.
- It only attaches the prepared `TxnFile` when the entry reaches the real
  write path, then sets `TXN_FILE_REF` for kvengine.

Interaction with split and merge.
- Splits are rejected when `ShardMeta` reports txn file locks.
- Split validation can return key errors derived from txn file locks.
- Leader maintenance ticks can schedule best-effort active resolve for old txn
  file locks independently of split-size heuristics, import mode, and the live
  shard's `initial_flushed` state.
- Tick-triggered active resolve reconstructs `LockInfo` from `TxnFileLocks` by
  using the preprocessed region start key only for region routing; it does not
  need an original txn-file key.
- Split request paths stay side-effect free for active resolve: they still deny
  split immediately and `validate_split_region` still returns `KeyErrors`.
- Active-resolve config now lives under the
  `txn_file_lock_active_resolve` submodule with `threshold` and `concurrency`.
- A threshold value of `0` disables active resolve entirely; non-zero means
  active resolve is enabled online without restarting the worker.
- Execution concurrency is controlled by
  `txn_file_lock_active_resolve.concurrency`; region-level scheduling still
  tracks state per region so only one attempt may be pending or running at a
  time.
- There is no post-attempt cooldown. Once an attempt exits, the region returns
  to `Ready` immediately and may be retried on the next maintenance tick if the
  lock is still present and still old enough.
- Concurrency decreases do not cancel already running tasks. A shared semaphore
  retires idle permits immediately and records shrink debt for permits that must
  be retired when current tasks finish.
- Lock age is always derived from `LockInfo.lock_version`, not from
  `duration_to_last_update_ms`.
- Scheduling is deduplicated per region so repeated maintenance ticks do not
  flood the resolver worker.
- Merge preparation is rejected when txn file locks exist.
- This prevents range changes while txn file data is incomplete.

Recovery interaction.
- In `Restore` and `MergedEngine` scenes, `PreprocessScene` does not carry a
  kvengine handle.
- In that case, chunk preparation is skipped and only metadata is updated.

## Read path and read index logic
rfstore supports multiple read policies based on safety requirements.

Request policy selection.
- `RequestInspector` decides ReadLocal, ReadIndex, or Propose.
- Reads use `ReadIndex` when lease is not valid or term not applied.
- Reads can be handled locally under a valid leader lease.
- `RequestPolicy::StaleRead` is used when the request explicitly allows stale reads.
- Stale reads are treated like local reads and skip leader checks.
- The flag is carried in the request header via `WriteBatchFlags::STALE_READ`.

Local read fast path.
- `LocalReader` uses `ReadDelegate` to serve reads without raft.
- Direct user snapshots require a current Full `ReadDelegate` before opening
  a Shard; missing peers and witnesses fail even if stale user data exists.
- It validates store id, peer id, term, and region epoch.
- It checks the leader lease before executing local reads.
- If validation fails, it forwards the request to raftstore.
- `ThreadReadId` allows reuse of a snapshot within a single RPC context.
- The snapshot time is refreshed if the delegate last valid timestamp advances.

Read index queueing.
- `ReadIndexQueue` batches read index requests per peer.
- It tracks outstanding requests with UUID contexts.
- Requests are merged within a lease window to reduce raft traffic.
- On followers, read index responses are tracked via the contexts map.
- Requests can carry an additional read index request for lock checking.
- If a locked result is returned, the response is sent immediately.

Retry behavior.
- Followers retry read index requests after election timeout.
- The retry uses the same request context to avoid reordering.
- This prevents permanent stalls when `MsgReadIndex` is lost.

Serving read index results.
- Leaders serve read responses when applied index is current term.
- Followers can serve replica reads when safe and requested.
- If a read index response carries a lock check result, it is returned directly.
- Replica reads require `replica_read` on the request header.
- Unsafe replica reads are only served when apply state has caught up.

Lease renewal interactions.
- Read index responses can trigger lease renewal on leaders.
- When lease is suspect, a no-op proposal can be issued to renew.

## Write path and proposal lifecycle
Write and admin requests are funneled through `PeerMsgHandler`.

Proposal pre checks.
- Store id check ensures the request targets the right store.
- Peer id check ensures the request targets the right replica.
- Term check rejects stale leaders.
- Region epoch check prevents stale metadata reads or writes.

Request policy in peer.
- Admin requests choose propose or read behavior via `RequestInspector`.
- Transfer leader requests are handled separately and do not apply logs.
- Conf change requests use special proposal paths.

`pre_propose` flags.
- Split and merge proposals set `ProposalContext::PRE_PROCESS`.
- Engine meta and txn file proposals also set `PRE_PROCESS`.
- User data requests set `ENCRYPTED` when encryption is enabled.
- Prepare merge proposals inject `min_index` to guard log gaps.

Proposal execution.
- `propose_normal` submits data to raft-rs and returns a log index.
- It checks `cmd_epoch_checker` only after applied index reaches current term.
- Admin proposals are rejected if the peer has not applied current term.

Proposal callbacks.
- Proposals carry callbacks with optional proposed and committed hooks.
- Stale proposals are notified when terms advance or leadership changes.
- Conf change callbacks are tracked separately to avoid mixing with normal ops.

## Split, merge, and conf change
Split and merge are the most complex admin flows in rfstore.
They involve preprocess, apply, store FSM updates, and PD coordination.

Split flow (high level).
- A split is scheduled by PD or by local key count checks.
- `validate_split_region` verifies leader role and epoch match.
- Initial flush is required to avoid deadlocks during snapshot creation.
- Txn file locks are checked to prevent unsafe splitting.
- `schedule_ask_split` is the last leader-local gate before PD split
  scheduling. When it sees txn file locks, it skips the PD request and returns
  without scheduling background work.
- `validate_split_region` keeps returning `KeyErrors` for txn file locks and no
  longer enqueues active resolve from the split request path.
- `on_maintenance_tick` is the only periodic scheduling path for active
  resolve. It keeps follower maintenance intact, does not wait for the live
  shard to reach `initial_flushed`, deduplicates in-flight work before lock
  reconstruction, and reconstructs only the eligible old locks with the
  preprocessed region start key as routing metadata.
- Split-denied metrics are phase labeled:
  `schedule_ask_split` and `validate_split_region` are leader-local checks,
  while `preprocess_pending_splits` is replay/apply-side and can run on
  replicas.
- A split proposal carries a change set to update shard metadata.
- Preprocess updates `preprocessed_region` and `ShardMeta` for new shards.
- In `PreprocessScene::MergedEngine`, if child peer metadata is intentionally
  skipped because a newer local child already exists, rfstore records that
  child shard ID in a small `ApplyMsg::PendingSplit.skip_new_shard_ids` list so
  kvengine replay will not materialize a stale child shard.
- Apply creates new regions and sends `ExecResult::SplitRegion`.
- Store FSM updates `RegionMap` and registers new peers.

Why split checks are strict.
- Split changes region ranges and must be serialized with metadata updates.
- Txn file locks may be stored outside the in memory range checks.
- Initial flush ensures snapshot availability for the new shard.

Merge flow (high level).
- `PrepareMerge` and `CommitMerge` are separate admin commands.
- `pre_propose_prepare_merge` enforces log gap checks.
- Merge requires sibling regions and identical peer sets.
- `kvengine::Engine::check_merge` validates shard compatibility.
- Overbound data triggers trim operations instead of merging.
- Unconverted L0s block merges to avoid incorrect data layout.
- Txn file locks block merges for safety.

Merge rollback flow.
- Peers track `want_rollback_merge_peers` for quorum decisions.
- If scheduling fails on a leader, it may propose `RollbackMerge`.
- Followers send extra messages to request rollback.

Conf change flow.
- Conf changes are applied via `ApplyResult::ChangePeer`.
- Apply updates region peer lists and can mark a peer for removal.
- Store FSM updates `RegionMap` and may destroy peers if removed.

## Snapshot creation and restore
Snapshots are encoded as `kvenginepb::ChangeSet` plus region metadata.
The snapshot is carried in raft snapshot data.

Snapshot generation in `PeerStorage`.
- Snapshot is available only after initial flush.
- Snapshot is rejected if `preprocessed_region` is newer than region.
- Snapshot includes region data and change set metadata.
- When initial flush is not ready, the snapshot request is deferred.
- The peer id is recorded in `snapshot_not_ready_peers` to retry later.
- Leaders bump follower progress to avoid followers getting stuck on snapshot requests.

Snapshot restore flow.
- `PeerStorage::restore_snapshot` decodes region and change set.
- It clears old metadata and writes new peer state.
- It updates raft state and applied state to snapshot index.
- It sets `snap_state` to `Applying` and stores `restored_snapshot`.

After persistence.
- `Peer::on_persist_ready` detects restored snapshots.
- It schedules `ApplyMsg::Registration` and `ApplyMsg::PrepareChangeSet`.
- Apply then ingests the snapshot change set into kvengine.

Why snapshots are separated.
- Raft snapshot application must be durable before kvengine ingest.
- Applying the change set can be expensive and must run off the raft loop.

## Dependencies and raft log truncation
Dependencies protect parent logs during split and merge.
They are tracked in rfengine and surfaced to rfstore.

Dependency mechanics.
- A child region depends on its parent until initial flush or snapshot.
- rfengine stores dependent relationships between region ids.
- `remove_dependent` is called after preprocess is persisted.
- When dependents drop to zero, `StoreMsg::DependentsEmpty` is emitted.
- The long-check tick only garbage-collects versioned region/raft state after
  the current shard has completed initial flush and the dependent set is
  strictly empty. It writes tombstones for at most 4096 distinct old versions
  through the normal rfengine write batch, retaining the current version and
  retrying any remainder on later ticks.

Truncation and destroy gates.
- Raft log truncation checks `has_dependents` before truncating.
- Peer destruction is delayed if dependents exist or snapshot is applying.
- `delay_destroy` captures the intent and resumes once dependents clear.

Why this matters.
- A child peer may require parent logs to recover after restart.
- Truncation before child recovery can make data unrecoverable.

## Maintenance and background tasks
Maintenance is handled via ticks to avoid polling overhead.

Peer maintenance tick (`PEER_TICK_MAINTENANCE`).
- Sends `ApplyMsg::Maintenance` to the applier.
- Shrinks the lock cache to control memory usage.
- Frees idle raft-rs inflight buffers.
- Triggers memtable switching when size thresholds are met.
- Calls `check_gc_compaction` to request compaction if safe.
- `check_gc_compaction` uses kvengine `is_critical_low_space()` to skip
  automatic GC compaction when available disk space is below 5% of capacity,
  avoiding temporary local-file growth while local file GC is still catching up.

Memtable switching rationale.
- Memtable size is only known on the apply side.
- Leaders propose a `SwitchMemTable` custom log when needed.
- The proposal is replicated to keep peers consistent.

Store maintenance ticks.
- Store heartbeat to PD includes region count and write stats.
- Safe ts updates are issued at fixed intervals.
- Local file GC runs periodically to reclaim disk space.

## Security and encryption
rfstore integrates with encryption for user data.

Encryption flow.
- A per shard encryption key can be stored in shard properties.
- The runtime currently supports two on-disk property formats:
  - legacy `ENCRYPTION_KEY`
  - CMEK/keyspace-aware `ENCRYPTION_META_KEY`
- Mixed-mode metadata is intentionally avoided for now:
  - shard/snapshot state should carry only one encryption property format
  - if both properties appear unexpectedly, the runtime prefers
    `ENCRYPTION_META_KEY` and warns
  - the process latch is only a best-effort signal for enabling encryption on
    new keyspaces; read/recovery paths still follow shard properties
  - that signal comes from loaded shard properties or, at startup, from a
    real-vendor global master key that seeds legacy mode
- Split-time admission for still-plain regions is conservative:
  - explicit CMEK intent comes from keyspace config carrying both `vendor` and
    `cmek_id`
  - if the global master key is backed by a real KMS vendor, plain regions are
    treated as legacy-preferred and split rejects new CMEK intent
  - if split intent disagrees with the current process latch, the split stops
    instead of silently switching formats
- `ProposalContext::ENCRYPTED` marks entries to be encrypted on proposal.
- Encrypted entries are decrypted in `util::parse_raft_cmd`.
- When an encrypted raft entry cannot be parsed or decrypted because of an
  encryption error, live apply pauses at that raft index instead of panicking.
  The applier keeps the failed entry and later entries in the paused apply
  queue. Periodic apply maintenance retries key resolution; once key resolution
  succeeds, apply resumes from the paused raft index.
- Raft tick, raft message handling, destroy checks, and leader transfer do not
  get special KMS-pause bypasses. Operational recovery for a permanently lost
  key should be handled by an explicit unsafe recovery flow rather than hidden
  peer lifecycle shortcuts.
- Custom logs that are metadata only are not encrypted.

Snapshot and encryption.
- Snapshot change sets may carry encrypted properties.
- On restore, encryption keys are loaded from shard properties.
- Restore flows update `Peer` encryption key accordingly.

Why encryption is tied to proposal context.
- It avoids decrypting non user metadata unnecessarily.
- It keeps the raft log format consistent across peers.

CMEK data key auto rotation.
- `raftstore.enable-cmek-auto-rotation` defaults to false and requires restart.
  When off, `ensure_cmek_auto_rotate_task` creates no tasks or PD polling;
  manual encryption/rotation APIs remain available. Keep Starter disabled and
  explicitly enable all stores in Premium clusters that need automatic rotation.
  Once enabled, a keyspace opts in through the PD keyspace config key
  `encryption_meta_data_rotation_period` (`<int>` seconds or `<int>s|h|d`).
  Missing, empty, or zero disables it; periods below 7 days are raised to
  7 days. `PdKeyspaceEncryptionStatus::cmek_data_key_rotation_period` is only
  the parsed value, not the key name.
- The leader of the keyspace anchor region (start key equals the keyspace
  prefix) runs `run_cmek_auto_rotate_loop` in `worker/pd.rs`, checking once a
  day.
- With the store switch on but no keyspace opt-in (or with encryption off), the
  loop still polls PD daily but neither generates meta nor starts a rollout left
  pending by enable/switch CMEK, a manual rotation, or a canceled job.
- Disabled keyspaces that have opted in may finish pending rollouts, but get no
  new encryption meta until enabled again. The loop keeps polling to discover
  re-enablement.
- Archived and tombstone keyspaces neither get new encryption meta nor start
  pending rollouts. Staged encryption metadata is preserved; already running
  rollouts are not canceled by this check.
- The loops share the single-worker `EncryptionKeyManager` runtime with the
  CMEK health check and master key decryption, so blocking PD reads on the
  generate/start paths run on the blocking pool.

## Recovery, blacklist, and restore flows
rfstore includes a recovery path for offline or special restore flows.

Recover handler overview.
- `RecoverHandler` loads region meta and raft state from rfengine.
- It replays entries from applied index to last preprocessed index.
- It uses `PreprocessRef` to keep metadata consistent during replay.
- If replay reaches an encrypted raft command that cannot be parsed or
  decrypted because of an encryption error, startup recovery defers the
  remaining work to live apply so the process can start and the affected region
  can enter encryption apply pause.

Blacklist handling.
- `BlackList` can filter keyspaces, tables, or region ids.
- It is applied during peer loading and message handling.
- Blacklisted regions are skipped or ignored, not created.

Merged engine mode.
- `RecoverHandler` can operate in merged engine mode.
- In this mode, `region_id` is used as `peer_id` mapping.

Restore shard flow (runtime).
- The request validates range and leader before proposing.
- Online requests additionally require the leader's preprocessed `conf_ver` to
  match the captured value and reject an already pending Raft configuration
  change. This closes the gap between the client PD check and proposal; a later
  configuration change remains safe because it is ordered after restore in the
  same Raft log.
- The snapshot base version is adjusted using current shard write sequence.
- `learner_skip_idx` is advanced to avoid sending restore to learners.
- Preprocess sets `pending_truncate` to trigger later log truncation.
- Region epoch is bumped to invalidate older change sets.

Why blacklist exists.
- Recovery sometimes needs to skip corrupted or irrelevant ranges.
- Filtering early prevents expensive peer creation and log replay.

## Schema and storage class integration
rfstore cooperates with schema management and storage class updates.

Schema worker responsibilities.
- `SchemaRunner` checks shard schema files against metadata.
- It detects overlaps and can request splits for exclusive tables.
- It proposes storage class changes via change sets.

Storage class update flow.
- A change set is built with `STORAGE_CLASS_KEY` property.
- The proposal is sent to the leader via `StoreMsg::GenerateEngineChangeSet`.
- On apply, kvengine reloads files for the target storage class.
- Storage-class updates are admitted by the single-threaded schema worker before
  proposing. Split requests do not consume this region cap. If the cap is full,
  the schema task records the full pending region context. The worker does not
  wait for proposal callbacks after submit; callback errors such as missing
  regions schedule `SchemaTask::StorageClassTransitionProposeFailed` so fake
  inflight entries are removed immediately. When apply finishes an admitted
  storage-class change, the apply side schedules
  `SchemaTask::StorageClassTransitionApplied`; the schema worker confirms the
  target spec, removes the transiting entry, and immediately drains pending
  regions. An apply notification also reconciles a matching pending entry
  before capacity gating, because a new leader may have completed that Region's
  transition while this Store still had it queued. The worker keeps a local
  transiting-region map, so duplicate tasks for the same region are skipped. A
  low-frequency timer remains only as a stuck-slot guard and removes entries
  when the configured wait timeout expires.
- The schema worker mirrors pending/transiting membership into a per-shard
  status flag and clears it when the entry finishes, fails, times out, or is
  discarded. The flag remains set during pending-to-transiting handoff. Status
  does not use `checked_schema_ver`, which remains an internal optimization.
  Completion observes the applied tier and worker state; queued schema tasks,
  follower apply, leadership changes and restart can race with it. Timeout
  clears worker tracking without cancelling a proposal.

Why schema checks live in rfstore.
- Schema overlap can require region splits at the Raft layer.
- Storage class changes must be replicated to keep peers consistent.

## GC and file lifecycle
rfstore manages local file cleanup via the GC worker.

GC worker behavior.
- It scans local directories for orphaned files.
- It compares file ids against shard metadata and blacklist.
- It retries shard snapshot collection up to 20 times; if shard versions keep
  changing, the current GC tick fails instead of looping forever.
- It removes unused SST, blob, columnar, vector, fts and schema files.
- It also cleans up importer files and txn chunk files.

IA GC behavior.
- When IA is enabled, `IaGcRunner` removes expired IA metadata.
- GC configuration may be adjusted in test builds.

Why GC is externalized.
- File deletion is expensive and should not block raft or apply threads.
- Periodic GC keeps disk usage predictable.

## PD interaction and statistics
rfstore relies on PD for scheduling and cluster metadata.

PD tasks issued by rfstore.
- Store heartbeat with engine stats and capacities.
- Region heartbeat with size, key counts, and replication status.
- Split scheduling and batch split reporting.
- Read and write flow statistics.
- Role change notifications.
- Safe ts updates and sync region queries.

GC state synchronization.
- `raftstore.enable-watch-gc-states` is startup-only and defaults off; Starter
  opts in. When enabled, one store-owned task publishes Watch updates in order.
  All failures retry Watch, including unsupported-API errors, to avoid an
  unexpected increase in PD load from full polling. With the flag off, the
  original GetAll -> Legacy v1/v2 path remains intact.
- Disconnection retains the readable cache. The first valid response, even an
  empty one, clears historical entries before rebuilding the cache. Missing
  scopes use zero until their states arrive; see kvengine's
  [safe point rules](../kvengine/MAINTAINER_GUIDE.md#154-safe-point-integration).
- Retries use exponential backoff with jitter. Failure history resets only after
  an accepted stream has remained stable, including silent time, so short-lived
  streams cannot repeatedly trigger full initial loads at the shortest delay.
- Store shutdown synchronously releases the subscription and retry timer even
  if the executor has stopped. An in-progress synchronous cache update can delay
  shutdown. See the [Watch task](src/store/worker/gc_states.rs) for ownership and
  retry details.

Watch compatibility and limitations.
- PD must support Watch before enabling the option. Before downgrading PD to a
  version without Watch, disable the flag and restart CSE or roll CSE back first.
  Switching Starter to full polling requires PD-load evaluation.
- PD does not yet publish all keyspace lifecycle changes. Deleted/disabled
  entries may stay cached, and new ordinary unified-GC keyspaces may remain at
  zero until reconnection. Runtime GC-mode changes are unsupported.

Flow stats reporting.
- `FlowStatsReporter` forwards read and write stats to PD worker.
- It is also used by kvengine integration points.
- Read statistics carry the wall-clock interval covered by each TLS reporting
  window. Load-based split normalizes query counts and read bytes to per-second
  rates, while PD heartbeat accounting keeps the original cumulative counters.
- Synchronous point gets collect query and flow data on the same execution TLS
  and report directly through `FlowStatsReporter`; they must not be merged into
  a read-pool TLS observation with a different reporting window.
- When load-based split is enabled, cloud reads defer query samples until their
  final async read, next to flow accounting and without another yield, so both
  parts enter the same read-pool TLS window. When it is disabled, producers use
  direct count-only accounting: they do not construct the deferred guard or a
  sampled key range, and `RegionInfo` does not retain telemetry `Peer` state.
- Point gets create the deferred guard only when their actual read task starts
  and borrow the request key until recording, so queued or in-flight reads do
  not retain another encoded point range. Snapshot errors are recorded directly;
  tasks rejected before execution do not enter load-split sampling.
- The producer enable check is a lock-free projection published by
  `SplitConfigManager`; read requests capture it once and never lock the split
  config on the hot path.
- Resource metering CPU records are accumulated independently for region
  heartbeat and store heartbeat. Region heartbeat is sent by the leader, but
  it drains the same local-peer scoped counters as read bytes, read keys, and
  query stats, so follower or stale reads served by this store can be included.
  Real store heartbeat consumes the store-side copy for hot read peer
  reporting. Fake store heartbeats must not drain these records because the
  next real heartbeat still needs a full interval.
- The same always-on resource-metering collector feeds heartbeat observability
  and load-based split. Load split must not register or toggle a second
  collector. Its Region and request-range calculations use unified-read CPU
  time. A request contributes its CPU once; multiple forward raw outer-key
  ranges are represented by their minimum start and maximum end, with an empty
  end meaning unbounded. Disabling or semantically reconfiguring detection
  discards queued samples and prior recorder history.
- A load-split config or read-pool-size change drains observations already in
  the bounded channels, primes a new thread-CPU baseline, and skips that
  detection tick. A TLS or resource-metering window already in progress can
  still arrive after the drain; the boundary is best effort until producers
  carry a configuration generation.
- Normal load-split candidates carry only the Region id and split key. The PD
  worker refreshes the Region epoch, then routes the request through the
  current local peer FSM; that peer revalidates leadership, epoch, key range,
  and supplies its current peer identity before asking PD for split ids.
- Candidate dispatch is store local. A hotspot observed only through follower
  reads is rejected by the local leadership check; forwarding such candidates
  to the Region leader is not implemented. Region refreshes are also performed
  sequentially within one candidate batch, so one slow PD lookup delays later
  candidates in that batch.
- CPU-range fallback candidates are routed through the current peer FSM after
  the PD Region refresh. Exact non-empty point ranges remain in CPU accounting,
  but the controller excludes them from split fallback and continues with the
  next hottest non-point range. Region CPU still sums every request; the
  fallback span is chosen only among non-point ranges so a hotter point get
  cannot hide a cooler scan in the same Region. The chosen scan span must
  itself meet the Region CPU-busy ratio against Unified Read Pool usage, so a
  10ms scan cannot consume the fallback slot when 990ms of point CPU made the
  Region look busy. Each detect round replaces or clears the stored scan span
  and its CPU together, so a vanished scan cannot be dispatched from a stale
  recorder. The raw tuple cannot
  distinguish an API v1 empty-key point from a fully unbounded scan;
  `(empty, empty)` keeps the unbounded-scan meaning, so that point is outside
  this fallback guarantee. The peer rejects other point ranges again, then
  revalidates leadership and epoch, converts the recorded raw outer-key range
  to Region encoding, and intersects it with the current Region. Split keys are
  chosen in this order: a current bucket boundary strictly inside the hot span;
  otherwise `approx_split` on that span (WRITE SST start, then overlapping
  loaded WRITE SST block indexes in descending `kv_size` order, capped at 8
  files and 512KiB of current-index bytes), rejecting keys
  that are not strictly inside the span; otherwise, as
  last-resort liveness, the middle internal bucket of the current Region. The
  last step is used only when SST metadata has no in-span candidate and valid
  buckets exist. It may sit outside the hot span so a still-hot Region can keep
  shrinking. When no usable internal bucket exists (including missing, stale,
  unordered, or disabled buckets), a Region-wide WRITE SST/block key is the
  last resort after the hot-span search. It shares the same metadata pass and
  index budget, never scans rows or reloads an index, and can cut cold data
  to let the hot Region keep shrinking. If no candidate fits the budget or
  metadata is incomplete, the check can still return no key. The
  worker resolves the current active Shard by Region ID and version, and its
  store-wide single-flight scheduler drops new attempts while one is pending or
  running. The result returns through the current peer FSM for leader, epoch,
  Region-bound, and split-precondition validation. A recorded range that no
  longer overlaps the current Region, or incomplete SST metadata, produces no
  in-span SST key; index-load errors are counted on
  `kv_engine_half_split_index_error` and the check still continues (later SST
  or last-resort bucket). `tikv_load_base_split_event{type=fallback_index_error}`
  is unused for this path. Analyze and checksum requests carry no ranges in
  their resource-metering tags, and the load-split CPU collector ignores records
  without ranges. Dispatch failures before current-Peer split validation are
  counted separately from final Raft split failures.
- Unified Read Pool "busy" is `thread_count * unified_read_pool_thread_cpu_overload_threshold_ratio`
  (default 0.4). It does not use the effective global read CPU budget
  (`max_read_cpu_ratio`). A store whose reads are quota-capped can stay below
  that line, so CPU fallback may never trigger while QPS/byte split still can.
  Whether quota-limited load should split is a product choice, not a threshold
  tweak.

CPU utilization feedback.
- `CpuUtilCollector` updates raft worker CPU usage.
- The main raft worker uses this to enable or disable aux workers.

## Errors, drops, and backpressure
rfstore contains explicit error types for common failure modes.

Notable error categories.
- `NotLeader` and `RegionNotFound` for stale routing.
- `EpochNotMatch` for stale region metadata.
- `MismatchPeerId` for requests routed to a replaced peer; converted to
  structured `errorpb.MismatchPeerId` so clients can invalidate region cache
  immediately.
- `ReadIndexNotReady` for safe read preconditions.
- `IngestOverlap` for ingest conflicts (tagged by `INGEST_OVERLAP_ERROR_TAG`).
- `Transport` with `DiscardReason` for message drop causes.

Message drop reasons.
- Store id mismatch.
- Stale or missing region epoch.
- Tombstone peers or stale peer ids.
- Blacklist filters.
- Paused or full transport channels (backpressure).
- Bounded raft-message queue pressure in the main router channel. This drop
  path is intentionally limited to `PeerMsg::RaftMessage` and increments both
  `tikv_rfstore_router_raft_message_dropped_total{type="full"}` and the
  compatibility metric `tikv_channel_full_total{type="normal"}`.

Why drops are explicit.
- Raft correctness requires some messages to be ignored rather than processed.
- Explicit counters and logs help diagnose unexpected drops.
- rfstore also treats a stuck rfengine sync-WAL probe as a fatal zombie-store
  condition.
- Without a secondary WAL, all fail-fast targets share one probe thread. With
  a secondary WAL, both sync WAL dirs are probed serially on one WAL thread,
  while raft-data and kv targets share a second thread. Successful sync-WAL
  persistence by the IO worker vetoes either WAL probe because successful
  Raft writes preserve availability.
- When kvengine local dirs live on mounts independent from rfengine, rfstore
  also probes those kv dirs separately with a write+sync pattern, and only
  accepts recent same-dir local publish progress as a veto.
- Fail-fast target wiring is intentionally symmetric at the monitor boundary:
  each target carries a probe kind, probe dir, and an optional recent-progress
  veto timestamp. The timestamp source itself is still target-specific:
  raft WAL uses successful IO-worker Raft persistence, kv uses same-dir local
  temp-file publish progress, and raft data uses successful async WAL sync.
- A target cannot trigger fail-fast until its synthetic probe has succeeded at
  least once. Disabling and re-enabling the monitor clears that eligibility, so
  stale success or failure state cannot cross the disabled period.
- Instead of attempting graceful shutdown, the fail-fast monitor panics so the
  panic hook can terminate the process promptly.

## Stale peer handling and membership safety
rfstore contains logic to avoid resurrecting stale peers.

Stale message handling.
- `StoreMsgHandler::check_msg` validates tombstone state.
- `PeerMsgHandler::check_msg` drops messages to stale peer ids.
- Stale messages may trigger GC messages to peers.

Stale merge handling.
- If merge targets are stale, peers may destroy themselves.
- This is safe because merge prechecks prevent partial merges.

Why this matters.
- Stale peers can cause split brain or incorrect metadata.
- Aggressive rejection is safer than accepting uncertain state.

## Configuration knobs with rationale
rfstore exposes many configuration fields via `Config`.
This section focuses on fields with non obvious impact.
Unknown configuration fields are ignored at normal startup. Strict
`--config-check` and `cse-ctl materialize-config` reject unknown fields, so
removed settings must be deleted from their input files.

Raft timing and elections.
- `raft_base_tick_interval` sets the base tick for all timers.
- Non zero peer/store tick intervals are rounded up to whole base ticks, so values smaller than `raft_base_tick_interval` still run once per base tick.
- `raft_heartbeat_ticks` and `raft_election_timeout_ticks` determine election timing.
- `raft_store_max_leader_lease` sets the lease used for local reads.
- `renew_leader_lease_advance_duration` controls early renewal.

Worker pools and batching.
- `apply_batch_system.pool_size` controls apply pool parallelism.
- `aux_worker_count` enables extra raft workers under CPU load.
- Runtime config preparation caps CPU-limited apply, store, and auxiliary worker
  counts before validation; direct `Config::validate` still rejects unsanitized
  values above those limits.
- CPU-derived apply, auxiliary, and schema worker defaults use the shared
  default-config CPU tier policy, which restores the core reserved for sidecars
  before floor division. This preserves the intended 8/16/32-core sizing tiers
  without promoting arbitrary fractional CPU quotas to the next tier.
- The flattened `apply-*` and `store-*` sections merge explicit values into
  rfstore's outer defaults. Omitting one of these keys must not fall back to the
  independent defaults of `batch_system::Config`.
- `raft_worker_max_batch_size` caps batch size for inbox processing.
- `raft_entry_max_size` defaults to 16 MiB and accepts values up to 128 MiB.
  Values above 16 MiB require the Crossbeam kvengine memtable. Raft workers
  account for normal and custom proposals and do not receive another message
  after the current batch exceeds its target. `RaftCommand` caches its protobuf
  size when constructed for batch accounting.
- Startup and online validation require `max(raft_entry_max_size,
  raft_max_size_per_msg) + 3 * raft_worker_max_batch_size <= 240 MiB`. The
  main/aux and IO aggregation each have one batch-sized allowance. The former
  idle-worker allowance remains extra headroom to preserve the accepted
  configuration range. The bound also leaves framing headroom below rfengine's
  `WAL_BATCH_SIZE_LIMIT`.
- `io_worker_min_write_duration` reduces write amplification in IO worker.

Metadata persistence.
- `enable_kv_engine_meta_diff` enables diff based meta persistence.
- `kv_engine_meta_diff_rewrite_percent` controls when diffs are compacted.

Split and merge behavior.
- `split_region_check_tick_interval` controls periodic split checks. In cold
  mode it also bounds how long a temporarily active peer waits before it can
  return to `Cold`, so it must be nonzero. The default is three seconds.
- `split_region_max_keys` caps split key count per request.
- `region_split_size` and `region_split_keys` influence PD splits.
- `maintenance_tick_interval` is the retry cadence for best-effort active
  resolve once `txn_file_lock_active_resolve.threshold` is enabled.
- `txn_file_lock_active_resolve.threshold` gates when maintenance-tick
  txn-file locks are old enough for best-effort active resolve; `0` disables it
  and the default is `30s`.
- `txn_file_lock_active_resolve.concurrency` caps how many active resolve tasks
  may execute concurrently on one store; the default is `4` and it is online
  configurable with validation `>= 1`.
- `disk_hang_timeout` controls rfstore fail-fast on stuck local sync-backed IO.
  `0s` disables it explicitly, any other value must be `>= 30s`, and it is
  online configurable because the monitor re-reads the live config on each
  probe/check loop.

Cold regions.
- `cold_region.policy` is `disabled`, `enable-follower`, or `enabled`.
  Online activation must proceed on every Store as
  `disabled -> enable-follower -> enabled`; direct enable is rejected.
  `enabled -> enable-follower` is allowed as preparation for a binary rollback,
  but `enable-follower -> disabled` is rejected. Wait more than ten minutes
  after the downgrade propagates before replacing binaries. Regular and cold
  tick structures remain available under all policies; policy changes do not
  scan or wake peers in bulk.
- With Cold disabled, peers keep normal base-interval ticks.
- Other `cold_region` fields require restart. The defaults are a 24-hour
  `max_ts_threshold`, 10-minute `store_down_grace_period`, and five-minute
  nominal `region_heartbeat_interval`, and 30-minute nominal
  `leader_heartbeat_interval`.
- `split_region_check_tick_interval` must be nonzero in cold-region mode, and
  `region_heartbeat_interval` must not be shorter than
  `raft_base_tick_interval`. When leaders may enter `Cold`, the configured
  leader heartbeat rounded up to a whole cold sweep must remain shorter than
  `max_leader_missing_duration`.

Log GC.
- `raft_log_gc_tick_interval` schedules log GC.
- `raft_log_gc_size_limit` and `raft_log_gc_no_kv_count` gate GC triggers.
- `witness_raft_disk_gc_high_watermark` defaults to 90 percent. A fresh async
  Raft-device sample at or above it, or with free bytes no greater than twice
  `witness_control_reserve`, lets a follower W reclaim only its checkpointed
  prefix. Values are in `[1, 99]`, may change online, and must not exceed the
  restart-only `witness_raft_disk_pressure_high_watermark` (default 90), which
  separately governs business admission. Lowering GC timing must not fabricate
  a critical episode; Full still requires real relief to clear a critical latch.
  Updates preserve SafeMax, all pins and the physical owner quote. The read-only
  witness status reports the current trigger, resource health and GC blockers;
  it never schedules a sample or authorizes truncation.

GC and file cleanup.
- `local_file_gc_timeout` and `local_file_gc_tick_interval` control file GC.
- `local_file_gc_timeout` may be increased online and later decreased, but it
  cannot be reduced below the value configured at process startup. CDC derives
  its incremental-scan deadline from that startup value, so this floor keeps
  the deadline conservative for every accepted online update.

Why some defaults differ from upstream raftstore.
- rfstore optimizes for cloud storage and larger shard sizes.
- IO batching and apply parallelism are tuned for higher throughput.

## Witness pressure admission

Finite owner admission advertises LogOnly protocol 3. New membership and
topology activation require that protocol from all retained readers and the
current PD/Scheduling control plane; existing-group recovery stays PD-free.
Explicit Stores durably upgrade fixed-role format 1 to 2 before registration,
preserving the role and making older binaries fail before peer recovery.

W pressure is carried with ordinary Append/Heartbeat exchanges using a Full
leader's term/epoch/session/request fence. The Full consumes it before stepping
the ACK. Critical/unknown feedback pauses business proposals, while checkpoint,
flush, no-op and membership/topology control remain admissible until a finite
Store owner is selected. After selection, new network log input is restricted
to quoted SwitchMemTable/flush entries and recovery no-ops; topology/config
changes wait for the recovered Full leader. A new term or a
timeout does not clear known critical pressure; a fresh low-resource report or
removal of that exact W does. An unreachable W does not stop two healthy Fulls.
Any live Store drain owner independently fences Normal reports across Raft
term/plan changes until physical clear completes. After clear, fresh known
healthy resources let W ignore retransmitted drain plans and answer their
original nonce with Normal instead of immediately selecting another owner.
Ordinary GC can also retire an owner without an election once fresh resources
are healthy and W follows a Full voter; checkpoint, durable control progress,
dependency checks, physical seal and all-copy clear still apply.
Before resource relief, a logically complete owner can freeze and physically
seal its checkpoint while retaining the same owner, counters and protected
recovery window. This lets idle GC cause relief rather than waiting for relief
before reclaiming bytes. A completed seal is bound to the exact owner write
revision: duplicate ticks cannot spend another round, later writes invalidate
reuse, and final retirement can reuse an unchanged completed checkpoint. After
restart only the durable Active record is trusted and the physical seal is
re-established with the recovered finite claim.
Once that checkpoint is sealed, continued percentage-based pressure does not
block a handoff to another Region: the IO worker attempts the same physical
retirement proof, complete all-device next-plan rollover and durable clear.
If backing or capacity is not ready, it reopens the unchanged recovery window
instead of freezing elections until the entire Store becomes healthy.
Recovery-only retirement preserves all logs and ShardMeta parent references,
so it requires durable metadata rather than an initial-flushed GC checkpoint.
A follower may yield back to Full once its control cursor covers the maximum
live/queued commit; waiting for an uncommitted tail would prevent Full from
repairing it. A replacement Full leader may be absent from lagging local
membership: for recovery-only handoff, use the current leader's cached peer hint
when local metadata has no such ID. A known local learner/W overrides that hint.
This is not membership evidence for GC or typed transfer. A dependent candidate
may yield to an ancestor election or temporary-leader tick. Never-funded claims
return the held bundle via unpublished cancellation; published paths retain the
uncommitted tail and require physical rollover.
Follower recovery handoff also requires a real current-term Full leader
Append/Heartbeat within one election timeout. Wall-clock expiry continues
during seal: a dead leader ID and another peer's repeated votes must not keep
resealing the next window and starve W's own election.
That recovery control has a peer/term/epoch/incarnation fence and runs first
after physical seal, complete next-window funding and all-copy clear. The
request is volatile and must be reconstructed after restart; failed rollover
retains the original quota. A validated vote arriving during seal may occupy
that same single slot, but an ancestor demand replaces it to avoid inversion.
Temporary leaders and campaigning peers with parent/dependent obligations
consume held idle credit even after resource relief. Incoming election messages
also reserve before stepping a topology-dependent follower: TimeoutNow can
start the campaign before a later role check. This funds topology before a
leader no-op and prevents a dependent from blocking ancestor transfer.
Candidates without topology dependencies use ordinary prepaid IO with fresh
Normal evidence; idle credit alone must not serialize every healthy election.
Unknown or pressured resources still require the finite recovery window.
Full-drain retirement and snapshot/GC safety bounds remain stricter.
If that Full's membership/epoch is ahead, its current-term heartbeat can still
schedule a rate-limited local disk sample. It cannot acknowledge the mismatched
pressure request. Fresh local evidence prevents immediate owner reselection
from starving the missing configuration after physical clear.
While an owner is frozen, only same-term heartbeats from the known Full voter
leader may enter the follower's Raft. Keep the same Region version, accepting a
newer configuration version from that leader's cached peer hint. Cap commit at
W's local commit, including when an uncommitted tail is retained, so they cannot generate
an unfunded persistent Ready. Heartbeat ACKs prove activity, not persistence.
Their
state-free heartbeat responses bypass the slow physical-seal IO queue, while
empty Ready persistence callbacks retain their original order. This keeps
Full's quorum alive without allowing new owner writes or early persistence
callbacks. Local Raft ticks and cold/pending campaigns also defer mutations
until the finite window reopens, including when Full fails during slow seal.
Duplicate ACK nonces are obsolete evidence: they neither refresh normal-report
TTL nor create missing-report pressure. Valid leader probes drive rate-limited
sampling even when an idle W produces no new persistent Ready.
Raft periodically clears `Progress::recent_active` while checking quorum, so
that bit alone is not a stable admission lease. A real current-term Full voter
Append/Heartbeat response is retained for at most one election timeout; assumed
startup heartbeat timestamps never fund this lease. A fresh fenced W pressure
response already proves W activity and must not be rejected solely because the
independent Raft activity bit was reset.

Only Full marks semantically validated maintenance with `ProposalContext::CONTROL`
before encryption. User KV, transaction-file references, ingest and restore
remain business; `PRE_PROCESS` alone is not a control classification. New
split/PrepareMerge proposals wait for resource recovery; completion of committed
topology and required member repairs remain admissible. Legacy
unmarked entries conservatively consume business admission.

A Full may proactively send a W a durable ShardMeta checkpoint, even from an
older term, through the ordinary to-peer snapshot path. C must be no later than
Full commit/persisted/apply, cover its committed business backlog, and leave
only a bounded explicit control/no-op/config suffix. Uncommitted business is
never included by this shortcut. Missing checkpoint/suffix evidence retains
flush-and-retry; existing pending snapshots and DFS roots are not replaced.

Per-Region admission caches the complete uncommitted suffix as index/length
metadata and trims it only on actual commit. A term/epoch/tip change resamples
the retained log; unknown or partial reads never fund business. This includes
pending AddW before membership apply, with its required-budget marker persisted
beside the accepted ConfChange. Async fetch incarnation and tip checks precede
consumption of the temporary fetched payload. All W business first applies the
current-term no-op; checkpoint recovery does not require that fence. Protocol v2 caps
business admission in contains-W groups at 256 MiB/1024 entries; three-Full
groups bypass this witness gate. W quotes must cover the shared ceilings,
not a different local Full limit. V2 fixes the W Append window at one message
and bounds supported message/entry data to 128 MiB. Explicit Full/LogOnly
profiles enforce this at startup and online updates, so a committed topology
change cannot be stranded by an incompatible online size. Legacy no-W 3F keeps
its generic sizes. Peer creation/restart, new W membership and snapshot targets
also validate this envelope. Complete Ready/metadata projection must still fit
the backend WAL bound; the payload ceiling alone is not that proof.
`witness_admission` projects a finite complete suffix against detached metadata,
with a private batch and a captured Store-serialized pending-state overlay.
Ordinary `ShardMeta::clone` shares mutable properties and cannot isolate a
projection; detached capture preserves parent aliases only within its copy.
`witness_suffix` obtains the complete follower-W suffix on the async read worker
through a separate caller-owned reply channel; the leader-only Raft log fetch
callback cannot be reused. The same bounded result includes the preprocessing
frontier's index/term, so an empty or nonempty suffix can validate an arriving
Append's `prev_log_term` without synchronous IO on the Raft worker. Its storage
preprocessing cursor is authoritative only when peer cursor <= storage cursor
<= commit <= tip. The returned result
must be rechecked against term, epoch, incarnation and tip. The owner selector
first waits for an ordered IO barrier, then captures the Store metadata frontier
while peer/Store dispatch remains parked.
Unknown, partial or oversized reads authorize no owner. This raw log evidence
neither proves metadata durability nor reserves IO.
The versioned Full-to-W plan is constructed only after business admission is
closed and Full reaches `applied == commit == last`. It binds one UUID to the
Full flush-ledger incarnation/revision, writable generation/write sequence,
and the aggregate future ChangeSet/L0 bounds plus the largest single ChangeSet
bound. The maximum is required independently to prove RFEngine's per-Ready
encoding limit. Retransmission preserves that UUID only while every identity
and the sealed Raft frontier still match; any change requires a new plan. A
Full leader installs the plan only after a target W has reported critical
pressure, new business is blocked, Region/preprocessed metadata agree, and
`applied == commit == persisted == last`. Raft `matched` and the W's current
known-space critical report must also prove that sealed source index is durable
on W; otherwise the physical quote would depend on unseen catch-up logs. A
later heartbeat retries coherent flush-ledger capture without widening that
frontier; an unknown ledger or W durable frontier sends no plan. W
rejects unknown plan fields and validates the identity, but never treats the
aggregate as physical capacity. It separately prices one Ready and apply-cursor
batch per future SwitchMemTable/flush command and two final-size ShardMeta
images per flush Ready. Recovery-root quoting uses the larger of that final
ShardMeta bound and existing pinned snapshot items. For each
Full target it charges all eight growing pin images and all eight
late-ACK shrinking images (N² full ChangeSet payloads), plus their Region/Store
state batches and a per-Ready WAL limit check. Initial pinned generations add
ACK frames and rewrite allowances while the next pin window fills. A mixed
Ready bills root/Full-metadata bytes and framing to those components while its
actual election no-op log slots consume the protected quota.
Each target also has a fixed Store0 owner-UUID/generation-count record, priced
in the quote. Pin and count persist atomically; ACK, member removal and restart
never refund a generation. The concurrent root cap alone cannot bound lifetime
rewrites. Both Ready projection and online message construction use the actual
selected owner, including before its first marker is durable. Exhaustion delays
the snapshot instead of publishing an uncharged root or poisoning the owner.
Explicit Store format 3 fences older writers that could ignore these counters.
An owned recovery snapshot can target only a Full voter. W peers and learners
wait for the restored Full leader, because the finite quote covers Full targets.
Upgrading an older format while its persistent owner claim remains is rejected:
that owner's old physical quote did not fund generation records. Finish the
ordinary all-copy retirement first; upgrading never clears or renews a claim.
The typed complete-quote builder
combines those bounds with the exact projected triggering Ready/local suffix,
a conservative key-complete terminal tombstone bound, future flush work, and an
initial GC round plus one checkpoint-driven GC round per future ChangeSet. It
also reserves a finite recovery component for repeated W election hard-state
writes/no-ops, F catch-up, typed transfer, and the replacement Full's no-op.
That component is persisted as a protected sub-budget: Full flush/control
Ready batches are charged only to the non-recovery partition and cannot consume
the last IO needed to finish recovery.
Recovery-only owner records use formats 6/7 with zero business and Full-control
allowances. Every write, including the first marker and later state/root writes,
consumes the protected quota; an inherited larger idle ticket does not enlarge
that quota. Such a record never acknowledges a Full flush plan. Since it admits
no new data debt, logical retirement preserves existing logs, ShardMeta roots
and topology dependencies rather than requiring their truncation/removal.
Durable control progress, physical seal, fresh complete next-window funding
and all-copy clear remain mandatory. Older drain-only readers reject the new
format instead of interpreting it as a Full plan.
Constructing that quote does not reserve capacity. The production selector
builds and revalidates both exact batches before reserving one all-copy RFEngine
owner bundle. The pre-step projector reconciles a parked Append or Heartbeat
against the bounded local suffix and its frontier term, requires the sealed
Full source to be locally committed, rejects business entries after that
source, projects committed metadata and returns a fully priced but unselected
owner candidate. It neither steps Raft nor reserves IO. The main worker parks
the leader packet, publishes all earlier Store batches, and waits for an IO
barrier before scheduling the suffix read. It revalidates the suffix and peer
identity under the Store metadata frontier, then the IO worker atomically
selects the candidate. Only a matching successful completion releases the
packet; `on_raft_message` binds that exact plan UUID and owner UUID before Raft
step. While that owner is active, the main worker checks every Append before
raft-rs: duplicates require the locally retained term; a canonical empty no-op
may overwrite only an uncommitted suffix and consumes fresh protected credit
without refunding discarded physical debt. Earlier packets' possible commits
also fence later packets in the same inbox. Context/unknown-field payloads are
not recovery no-ops. New entries use this no-op or the quoted flush family; incoming
snapshots are rejected. The check is aggregated across one peer inbox so
several messages cannot spend the same persisted counter. Invalid packets are
dropped individually, preserving election/transfer messages needed for
PD-independent recovery. New peers cannot enter this path because a valid plan requires the W to
have already persisted and acknowledged the sealed source.
The fixed Store owner marker is an overlay on every owner-funded Region/state
batch, not an independent Ready sequence: its exact RFEngine bytes repeat for
each bounded batch, its Store peer image adds to a Region-only batch, and its
fixed key/value shape can grow the retained MANIFEST only once. Snapshot-root
batches already contain Store0, so the marker does not add another peer image
there. The complete builder computes this overlay per component before taking
the sequential maximum; applying one aggregate `peer_images = max` rule would
either underquote Region-only batches or overquote root batches.
Pressure responses clear the request's plan payload and acknowledge admission
only with both the matching plan UUID and the selected Store owner UUID. A
partial, unsent, stale-session or same-ID/different-evidence acknowledgement is
invalid; cloning a request into a response is never owner evidence.
The Store pre-step frontier parks a fenced witness Append or Heartbeat carrying
a drain plan, or a typed local recovery control event. Local recovery uses its
own quote and cannot borrow the Full packet's initial Append exemption or ACK.
It reuses an idle prepaid bundle, or selects a fresh one before election/known
physical-pressure control work; a fresh Normal sample keeps ordinary dispatch.
Role is included in local suffix identity so a stable candidate/temporary
leader cannot consume an earlier follower image. Local reads start at the
control cursor and validate the preprocessed backlog without replaying its
metadata. Under physical pressure, an owned follower may reclaim each complete
checkpoint through its quoted GC round before sealing; it must not spend a new
round at every control-cursor increment. See
[`witness-local-admission.md`](../../doc/features/witness-local-admission.md)
for event consumers and the unfinished topology/Store-producer boundaries.
Full-drain and recovery-only windows share the foreign/frozen peer and Store
callback fence. Fenced peers refresh their coalesced read-only resource samples
without relying on Raft ticks; expiry during seal must not cause endless owner
reselection on a healthy Store. Sampling cannot spend IO or bypass admission.
Store ticks remain runnable for liveness: they must never write
RFEngine directly; persistent maintenance returns through an admitted event.
Deferred foreign work cannot hide an owned completion. Optional old-version
and snapshot-budget cleanup prepay isolated ordinary batches before apply;
pending earlier work or denied capacity leaves them for a later tick.
Generation counters may be reclaimed in bounded Store0 pages only after the
in-memory owner is absent and its durable marker has been cleared on every
copy. Active, frozen and newly selected owners defer that work. Counter
cleanup never retires DFS roots or refunds an active owner's lifetime quota.
Heartbeat admission is required because Full publishes the plan
only after W has acknowledged the sealed source, when normal Raft replication
has no new entry to send. A
denied, timed-out or stale selection reopens the frontier only after dropping
that retransmittable trigger and every later state-changing Raft network
message already in the same peer inbox; local ticks, apply results and
callbacks remain queued. A same-term leader heartbeat whose effective commit
is capped by W's local last index may be retained for quorum liveness. Its
denied drain plan is removed while the pressure session remains, so it reaches
Raft instead of immediately re-entering owner admission. Store work received
behind a peer-triggered frontier is unrelated and remains queued. This prevents
both a Store-wide fail-stop on ordinary capacity denial and a later Append from
bypassing the rejected owner's IO decision.
An asynchronous success arriving after timeout, or after the peer fence became
stale, must cancel the exact owner ID only while it has never funded/published
a write. Its complete reservation moves back to the Store idle slot rather
than being released through a capacity gap. Any published/durable owner is not
cancellable and fails closed through the ordinary durable lifecycle.
Its Admission scene records dependency effects without publishing them,
resolving encryption keys, or dispatching data/apply work. The separate complete
Ready projection requires an empty pending Store batch and follows committed
preprocessing, snapshot, append and final HardState order. Moving this private
projection into owner funding captures the finalized logical write set, Ready
identity, and ordered effects in the task token. The independent online pass
must normalize unordered metadata on both sides and match that complete plan
before publishing; a mismatch poisons the owner because live state may already
have changed. The IO boundary checks the same binding again.
Snapshot roots may also retire when a retained source peer preprocesses a
committed removal of that exact target. Its root tombstone shares the Region metadata batch; source
removal, timeouts and voter/learner role changes do not suffice. Snapshot message
construction and the post-persist callback both check the preprocessed member
set, so delayed work cannot repin or send to the removed target before Raft's
configuration-apply callback catches up. Ready projection follows the same
before/after-preprocessing message order. A still-present target without ACK
remains pinned under the existing finite generation bound.
Online preprocessing records dependency additions beside the same Store batch
as DFS adoptions and dependency removals. Additions remain immediate,
conservative GC pins, but IO never replays them after persistence; their
retained identities exist for exact owner-effect comparison.
Normalization is owner-only and preserves log payloads and diff/field order.
The owner schema rejects unknown fields/nonempty maps before constructing ShardMeta;
matching byte counts or a peer-ID wildcard is unsafe.
The same detached Ready shadow emits a terminal bound without changing live
state. It tombstones every durable/projected peer key plus the fixed keys that
future flush, control and GC work may create, truncates all logs, writes the
peer tombstone and retains the Store DFS fence. This is a capacity bound, not a
terminal write to publish early.
An unfunded projection is not an IO ticket. `handle_raft_ready` uses this path
only for an already active Store owner: it first drains the earlier Store batch,
holds the Store-wide frontier through projection and the online pass, and then
publishes the isolated prepaid task. Ordinary LogOnly operation can create an
owner only through the parked pre-step selector above.
Future apply-cursor, checkpoint GC and snapshot-root writes are included in the
typed complete quote, but remain unusable until the pre-step selector reserves
that quote and binds its owner identity to the parked message.
Snapshot replacement clears engine-visible and pending metadata keys; it keeps
parent dependencies until the new checkpoint and DFS references are durable.
Outgoing immutable-recovery roots are planned into the same Ready write set as
the snapshot message. Even a raft-rs pre-persist `MsgSnapshot` is moved to the
Ready's persisted-message callback, so the message cannot outlive an unfunded
or non-durable root. A durable AppendResponse retires roots through an
owner-funded Region-plus-Store state batch; if another Region owns the Store
window, retaining the old root is the fail-safe outcome. Timeouts do not prove
non-delivery, so each `(Region,target)` retains at most eight unacknowledged
generations; snapshot generation waits at that boundary instead of creating
unquotable Store state.
W preserves opaque encryption properties through topology and restart without
resolving their keys; Full continues to resolve them in online preprocessing.
Admission also bounds the W-specific Append window and validates recovery
headroom against maximum message/entry bytes. Filesystem sampling runs on the
async read worker across rlog and all sync WAL disks. It reports the most
occupied device and distinguishes total physical retained history from the
suffix newer than the sampled SafeMax. Received bytes are only subtracted from
incremental pressure after their Ready persistence boundary. A sample beyond
both the local truncation and data/control frontier is unknown. A split child's
already initialized truncation can bound pressure before its first flush; it
does not create a DFS checkpoint or authorize GC/dependency removal. A
zero-frontier, uninitialized W may sample an absent RFEngine row as empty;
completion rechecks storage generation/frontier and still needs real disk
space. Existing peer/file IO errors stay Unknown. These Region budgets are not
a Store-wide physical disk reservation; concurrent Region IO requires separate
Store pending-byte credits. Explicit LogOnly servers therefore open RFEngine's
shared physical-IO ledger: the configured Raft reserve is the mandatory device
floor, the witness control reserve is protected from normal Ready IO, and the
complete Store batch obtains its ticket before in-memory apply and IO-queue
publication. Pressure never overrides W SafeMax/dependency GC fences, including
the RecoveringLeader suffix pin. Common `propose_normal`
admission also covers internal memory-lock proposals and observer rewrites.

## Metrics and slow log signals
rfstore uses metrics to capture performance and health.

Key rfstore specific metrics.
- `tikv_server_is_busy_total{type}` counts busy responses constructed for clients through
  the shared `tikv_util` response-construction metric.
- `rfstore_propose_switch_mem_table_counter` tracks memtable switch proposals.
- `rfstore_cold_regions_count` tracks local peers currently in the `Cold` state.
- `rfstore_cold_region_state_transitions_total` counts cold-region state
  transitions by destination `state` (`regular`, `temp_regular`, or `cold`).
- `rfstore_cold_leader_probe_pending_count` tracks live pending leader probes.
- `rfstore_cold_campaign_events_total` counts actual campaign attempts by
  `reason` (`read_index`, `leader_unknown`, or `store_down`).
- `rfstore_lock_cache_len` and `rfstore_lock_cache_capacity` monitor lock cache.
- `tikv_rfstore_apply_running_duration_secs` tracks apply future running time per poll round.
- `tikv_rfstore_apply_handle_msgs_batch_number` tracks how many apply batches one poll round handles.
- Region heartbeats explicitly distinguish current Full size samples from
  historical and unknown sizes. Only a Full's sampled range version can be
  `SIZE_CURRENT`. A Full piggybacks its last sample on property-bearing
  ChangeSets; ShardMeta persistence and snapshots retain it across W restarts.
  The property binds Region ID and range version, so split/merge/restore cannot
  reuse a parent range's size. A recovering W reports `data_service_ready=false`
  and historical size when available, otherwise explicit unknown. These sizes
  do not authorize scheduling, advance apply/GC, or enter storage metering.
- Region heartbeats update region-level `tikv_store_size_bytes` and maintain
  the keyspace-level aggregate `tikv_keyspace_size_bytes` from the same
  exported storage-size samples.
- IA storage-size samples always report the full IA KV size. The deprecated
  `raftstore.ia-kv-size-discount` key remains parseable for configuration
  compatibility, but its value is ignored and it is omitted from serialized
  configuration.
- The storage-stats task runs once before the first store heartbeat and then
  periodically. It samples IA paths and passes their physical total, available
  bytes, and IA data size into one manager call, rather than using the global
  capacity limited by store configuration. A failed sample skips IA capacity
  reconciliation, preserving the live caps. This report is the sole runtime path that reconciles
  desired IA cache settings into live queue caps. Dynamic-capacity mode uses
  the reported IA size and configured ratio; fixed-capacity mode targets the
  configured memory and disk capacities.
- `skip_storage_size_metrics_threshold` suppresses low-value storage-size
  samples for small whole-keyspace ranges, so those skipped regions are not
  included in `tikv_keyspace_size_bytes`.
- Per-keyspace GC safe point metrics reuse the same storage-size threshold:
  `tikv_raftstore_keyspace_gc_safe_points` is reported only for non-null
  keyspaces whose aggregate storage size reaches the threshold, and stale
  series are removed when a keyspace falls below it or reports a zero safe
  point, or disappears from PD GC state responses.
- The keyspace label for both storage-size metric families is selected at
  startup from PD config: legacy deployments emit `keyspace_id`; Premium emits
  `keyspace_name`.

Slow log signals.
- `SLOW_LOG_DURATION` is used for raft ready and apply path warnings.
- IO worker logs slow raft db writes and large batch sizes.
- Raft worker logs slow batch loops with top slow peers.
- `tikv_rfstore_disk_probe_duration_seconds` tracks fail-fast probe latency for
  the raft WAL mount, the rfengine data mount when different, and independent
  kvengine local dirs.

How to use these metrics.
- Repeated slow raft ready logs often indicate expensive preprocessing or IO backpressure.
- Spikes in lock cache metrics can hint at transaction or lock cleanup issues.
- Repeated fail-fast veto logs mean the direct disk probe looks bad but recent
  sync-backed work is still completing for that target or redundant WAL group,
  so the node has not yet crossed the "no forward progress" threshold.

## Detailed event sequences
This section provides step by step flows for complex operations.
Each sequence aligns with the actual code paths and message types.

Write request (normal, leader).
- Client sends a write request to the leader peer.
- `PeerMsg::RaftCommand` reaches the raft worker inbox.
- `PeerMsgHandler::propose_raft_command` runs pre checks.
- `pre_propose` sets proposal context flags and validates merge state.
- `propose_normal` submits the entry to raft-rs and returns an index.
- A `Proposal` is queued with callbacks and propose time.
- Raft replicates the entry and eventually commits it.
- `Peer::handle_raft_ready` preprocesses committed entries.
- `ApplyMsg::Apply` is enqueued to the region apply queue and executed on the apply pool.
- The applier writes KV data via kvengine write batch.
- `MsgApplyResult` is sent back to raft worker.
- `Peer::post_apply` updates apply state and read delegate.

Read request (local lease fast path).
- Request hits `LocalReader::read`.
- `LocalReader::pre_propose_raft_command` validates delegate and epoch.
- `RequestInspector` selects `ReadLocal` based on lease state.
- `LocalReader::execute` returns data from a region snapshot.
- Callback is invoked without touching raft.

Read request (read index path).
- Request reaches `PeerMsgHandler::propose_raft_command`.
- `RequestInspector` selects `ReadIndex`.
- `Peer::read_index` issues a raft read index request.
- `ReadIndexQueue` stores the request with a UUID context.
- `Ready.read_states` returns the read index for the context.
- `Peer::apply_reads` advances the queue and serves reads.

Engine change set (flush or compaction).
- kvengine calls `MetaChangeListener::on_change_set`.
- Store FSM sends `StoreMsg::GenerateEngineChangeSet` to the peer.
- Peer proposes a custom log with the change set.
- Preprocess applies the change set to `ShardMeta` and writes meta diff.
- `ApplyMsg::PrepareChangeSet` is enqueued and executed on the apply pool.
- Background prepare finishes and returns `PeerMsg::PrepareChangeSetResult`.
- `ApplyMsg::ApplyChangeSet` applies the change set in kvengine.
- Apply resumes any paused raft entry processing.

Split sequence (batch split).
- Leader receives split keys and validates them.
- Leader sends `PdTask::AskBatchSplit` to PD.
- PD responds with split instructions.
- Split is proposed and preprocessed with new shard metadata.
- Apply creates new regions and emits `ExecResult::SplitRegion`.
- Store FSM updates `RegionMap` and registers new peers.

Merge sequence (prepare and commit).
- Leader proposes `PrepareMerge` with min index check.
- Preprocess validates sibling regions and shard compatibility.
- `ApplyResult::PrepareMerge` updates region metadata.
- Leader proposes `CommitMerge` after merge conditions hold.
- Source change set is prepared in background.
- Apply commits merge and emits `ExecResult::CommitMerge`.
- Store FSM updates target region and destroys source peer when safe.

Snapshot restore sequence.
- Follower receives a raft snapshot in `Ready`.
- `PeerStorage::restore_snapshot` updates region and raft state.
- `restored_snapshot` is saved with the ready number.
- IO worker persists the ready and sends `PeerMsg::Persisted`.
- `Peer::on_persist_ready` schedules registration and change set preparation.
- Apply ingests the snapshot change set into kvengine.

## Debugging playbook
Common issues and how to reason about them.

Stuck snapshot application.
- Check if the peer is `SnapState::Applying` in logs.
- Verify dependents are empty (`has_dependents` in rfengine).
- Ensure initial flush completed on the shard.

Read index stalls.
- Verify the leader has applied to the current term.
- Check if the peer is splitting or merging (reads are blocked).
- Look for lost read index responses and retry behavior.

Merge stuck or rolling back.
- Check for txn file locks or unconverted L0 files.
- Check `want_rollback_merge_peers` quorum logs.
- Verify `check_merge` errors from kvengine.

Split rejected or delayed.
- Confirm the split keys are encoded and within the region range.
- Ensure leader role and epoch match.
- Ensure initial flush is complete and no txn file locks exist.

Write latency spikes.
- Inspect IO worker batch size and write duration logs.
- Check `io_worker_min_write_duration` for intentional throttling.
- Look for apply pool saturation, per-region apply queue growth, or paused apply queues.

Unexpected region destruction.
- Look for stale raft messages or tombstone handling.
- Check store FSM logs for `delay_destroy` and `DependentsEmpty`.

## Tests and references
Tests and references to keep handy.
- `tests/rfstore/mod.rs` for rfstore specific tests.
- `tests/cloud_engine` suites for integration flows.
- `cmd/cse-ctl` tools often exercise rfstore APIs for maintenance.

References in code.
- `components/rfstore/src/store/peer.rs` for the primary control flow.
- `components/rfstore/src/store/apply.rs` for apply state machine.
- `components/rfstore/src/store/peer_storage.rs` for snapshot restore details.
- `components/rfstore/src/store/read.rs` and `components/rfstore/src/store/read_queue.rs` for read index logic.
