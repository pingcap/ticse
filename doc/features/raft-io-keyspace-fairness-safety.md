# Cross-keyspace Raft IO ordering and recovery safety

This document classifies the ordering dependencies that Raft IO throughput
fairness must preserve. The scope is the live CSE Raft persistence path, from
producer envelopes through IO selection, physical batching, and recovery. It is
a refinement argument under the existing Raft, rfengine WAL, and Region
lifecycle contracts, rather than a proof of those subsystems or all distributed
failure schedules.

## Required invariants

1. Preserve one peer's persistence order across every keyspace attribution
   change, including Ready-only and write-batch-only work. A keyspace ID is a
   scheduling label; it is not the identity of a Raft log stream.
2. Do not split an envelope with a declared cross-peer recovery dependency.
   Keep split, commit-merge, and dependency-removal envelopes intact. Every
   earlier unit precedes that envelope; every later unit follows it.
3. Release recovery dependencies only after the child replacement metadata or
   tombstone is durable. Retain them while destruction is delayed. Clear a
   destroyed peer's remaining self-edge after persistence.
4. Keep each unit's writes, Readies, tracker groups, and post-persist work
   together. IO-owned Raft messages, persisted-ready notifications, and
   dependency removals follow successful persistence. This does not change
   existing leader pipelining or assert that every client response or Raft
   message waits for a disk write.
5. Preserve accepted work through stop/disconnect. Do not infer durability from
   `RfEngine::apply`, which updates memory before IO submission.
6. Require an audited operation path for all independently scheduled work,
   including metadata-only and Ready-only work. Generic writes automatically
   make the original envelope a barrier. Missing, malformed, unknown, or
   control log context does the same. Eligibility cannot weaken invariants 1–5,
   and a later operation, overwrite, or batch merge cannot clear a veto.

See [`PersistBatch`](../../components/rfstore/src/store/peer_worker/persist.rs),
[`build_persist_units`, `PersistUnit`, `ThroughputFairQueue`, and `IoWorker`](../../components/rfstore/src/store/peer_worker.rs), and
[`RfEngine::apply` / `persist`](../../components/rfengine/src/engine.rs).

## Default-deny log eligibility

`Peer::pre_propose` classifies the custom-log kind before serializing or
encrypting the proposal. Only the audited simple kinds below receive
`ProposalContext::INDEPENDENT_PEER_PERSIST` (`0x20`) in `Entry.context`:

| Policy | Custom-log kinds |
| --- | --- |
| Permit independent-peer persistence | `Prewrite`, `Commit`, `Rollback`, `PessimisticLock`, `PessimisticRollback`, `OnePc`, `SharedLockWritePut`, `SharedLockLockPut`, `SharedLockLockDelete` |
| Barrier | `EngineMeta`, `TxnFileRef`, `SwitchMemTable`, `TriggerTrimOverBound`, `ResolveLock`, `SharedLockModifies`, unknown kinds, and unknown header shapes |

The custom-log reserved byte must remain zero for the permitted shape. A
central exhaustive type policy makes a newly added enum variant require an
explicit choice; the generic `CustomBuilder` never grants this permission by
itself. The proposal must be a pure custom command, with no accompanying admin
or ordinary request and no unknown fields in either the outer command or its
custom-request wrapper. The metadata umbrella and composite logs stay
conservative: knowing the outer kind does not prove that every ChangeSet or
nested operation is independent. Admin/conf-change and other unclassified
entries do not opt in.

Consumers accept only the understood context shape containing the permission
and optionally `ENCRYPTED`. Missing permission, unknown bits, control flags, or
malformed context cause a barrier. The context stays plaintext, so checking it
does not require decrypting or parsing the command payload. This is a scheduling
contract for updated consumers, not permission for old apply code to execute
unknown log kinds. Old entries without the marker remain barriers.

Check all newly appended `Ready.entries` before WAL submission, including
uncommitted entries received by followers. Also check committed entries before
the duplicate-preprocess early return: the entry may have been persisted on an
earlier turn, while the later commit-only Ready produces metadata writes now.
Either check can only set the producer envelope's barrier; a later permitted
entry cannot clear it. One unpermitted entry therefore preserves the complete
original envelope, including other peers' work, rather than placing only that
entry into a separate queue. Snapshot replacement forces the same conservative
barrier even without an old recovery parent.

Before allowing peer splitting, the unit builder additionally checks the
entry-type and context fields of every `RaftLogOp` in the write batch. Only
normal entries with the understood permission pass. This final check catches
unmarked logs from a producer which appends directly to a write batch without
Ready handling. It scans stored headers, not command payloads, and requires no
decryption. Raw context shape is checked before compact log conversion.
Proposal marking remains independent of the local fairness switch so followers
make their own scheduling decision from the replicated permission.

The permission does not bypass same-peer FIFO, attribution-change fences,
ownership validation, snapshot/destroy rules, or deferred dependency release.
It authorizes the particular entry, not arbitrary other operations collected in
the same envelope. The barrier constrains this Store's persistence queue; it
does not define a new cluster-wide apply order or external-object protocol.

## Controlled live persistence operations

`RaftContext` accumulates writes and their completion work in `PersistBatch`.
The underlying mutable `WriteBatch`, Readies, tracker groups, dependency
releases, and eligibility are encapsulated together. Its ordinary read access
does not grant mutable access. The mutable raw-write accessor records a barrier
before returning a reference, so existing metadata helpers and newly added
generic writes are conservative even when they omit an explicit barrier.
Constructing a known ownership record cannot change that decision.

Only specific audited operations retain independent-peer eligibility:

| Operation | Policy |
| --- | --- |
| Append a normal entry with understood independent-peer permission | Retain eligibility; check the original context before compact conversion. |
| Write ordinary per-peer `RaftState` through its typed method | Retain eligibility; the method generates only that peer's versioned Raft-state key. |
| Record a per-peer persisted-Ready continuation and its tracker group | Retain eligibility for the known Raft continuation; no arbitrary completion action is accepted. |
| Generic metadata or raw write-batch mutation, with or without logs | Make the complete envelope a barrier before mutation. |
| Snapshot, split, commit-merge, or dependency release | Retain the required barrier and defer completion work until successful persistence. |

An empty batch is an aggregation identity, not proof that a future operation is
independent. A permitted operation can begin an independent batch, but any
unclassified operation makes that complete batch a barrier. Merging raw write batches uses the conservative accessor and retains the
complete envelope as a barrier; producers have no whole-envelope merge or
permission-override API. Permitted work cannot clear the veto, and
overwriting a state key, clearing a peer, or truncating away a log cannot erase
it. The policy is recorded when an operation occurs, rather than reconstructed
from the final retained bytes. All writes and completion work transfer together
before a producer starts a fresh batch.

There is no public whole-batch permission setter, reusable permission token, or
closure that treats arbitrary writes as independent. The persistence-worker module owns construction of the opaque submission; its
live entry point consumes the controlled batch. Other producer modules cannot
label an arbitrary raw batch with a peer and enqueue it as permitted work. Raw rfengine helpers used by bootstrap and offline recovery remain
outside the live scheduling queue. Bringing their writes into the live batch
uses the conservative mutable accessor.

This closes the omitted-classification case for no-log work as well as logs:
an empty log-list check cannot authorize generic metadata. The remaining trust
boundary is the semantics of the small set of audited methods. A new shared
dependency introduced inside an already permitted method or log kind still
requires policy review; type encapsulation cannot infer that semantic change.

## Scenario classification

Keyspace values reduce to equal, different, known default `Some(0)`, and unknown
`None`; their numeric distance is irrelevant to ordering. Region/peer identities
and lifecycle dependencies, rather than the number of tenants, determine the
following cases.

| Scenario | Ordering requirement and enforcement | Regression coverage |
| --- | --- | --- |
| Independent peers, same keyspace | Preserve the keyspace queue's FIFO order, including multiple Readies for a peer. | Builder Ready/tracker ordering; bounded queue interleavings. |
| Independent peers, different keyspaces | Reordering is permitted only when their durable effects are independent. They may share a physical persist batch. Per-peer log/state records remain distinct. | Size/empty-unit scheduling; batch split/merge contents; real-worker reopen with one and multiple persists. |
| A log lacks a recognized independent-peer permission | Preserve its original producer envelope as a global barrier. Check appended entries, later committed-entry preprocessing before duplicate rejection, and every stored write-batch log header before splitting. A permitted entry cannot override another entry's refusal. | Eligibility classification and mixed-envelope regressions; append, commit-only and direct-write-batch interception tests. |
| A generic metadata/no-log operation omits classification | The mutable write API records a barrier before writing, even with valid ownership or permitted logs in the same envelope. Overwrite/truncate/clear and batch merging retain the veto. | Controlled-batch regressions for omitted classification, mixed operation order, and restrictive aggregation; builder/worker barrier controls. |
| One peer changes attribution, including A→B→A and transitions through 0 | Preserve the peer's original stream order despite different scheduling queues. The first changed attribution with pending predecessors becomes a global barrier. | Bounded exhaustive queue oracle; repeated-migration test; migration and mixed rewrite/truncate/state WAL reopen tests. |
| Ready-only or write-batch-only work | Keep peer identity even without logs or Readies; the same migration fence applies. Only the audited Ready continuation and typed writes can remain eligible; generic no-log work is a barrier. | Builder identity and real-worker migration combinations; controlled-batch no-log fallback. |
| Missing, conflicting, or incomplete ownership | Keep the original envelope intact as a global barrier. Known 0 is usable ownership; unknown metadata is not automatically keyspace 0. | Eight independent fallback causes and ten write-batch/Ready ownership combinations, including tracker-count mismatch and interleaved Readies. |
| A Region spans multiple keyspaces | Schedule its indivisible peer stream under its current attribution. Do not interpret attribution as a guarantee that all keys belong to that tenant. A later attribution change uses the migration fence. | API-v1 boundary and multi-keyspace split; metadata migration through 0. |
| Split with or without an attribution change | Persist the retained parent's update and all new child metadata/initial states in one unsplit barrier. Current CSE split generation retains the rightmost range. | First-persist crash images for unchanged attribution, one keyspace boundary, multiple new children, and API-v1→API-v2 attribution, with fairness OFF and ON. The unchanged-attribution control avoids ownership fallback masking a missing split barrier. |
| Deleted-keyspace merge, either target direction | Persist source tombstone and expanded target metadata atomically. `prepare_merge` and rollback remain per-peer; `commit_merge` declares a cross-peer barrier. | KS42→KS44 and KS44→KS42, first-persist/full-reopen tests, OFF and ON. |
| Merge involving API v1 / default attribution | Preserve live API-v1 data; clear deleted API-v2 data where required. Same atomic commit-merge barrier applies in either direction. | API-v2→API-v1 and API-v1→API-v2 first-persist/full-reopen tests, OFF and ON. |
| Keyspace deletion / prefix cleanup | TiKV `DeletePrefix` is a Region-scoped Raft ChangeSet. Different Regions need no artificial global Raft index. A later cross-keyspace merge still needs its explicit barrier. | Real DeletePrefix before merge; deleted data stays absent and unrelated keyspace data survives full recovery. These fixtures do not execute the complete PD keyspace lifecycle. |
| Snapshot replaces a peer, with or without a split parent | Keep the snapshot envelope as a barrier. Persist replacement state/meta/truncation before releasing any old parent dependency. Resolve an uninitialized peer's parent from current-batch metadata before old engine metadata; respect an explicit tombstone. | Snapshot marker/barrier interception; snapshot × parent-self-edge present/absent × fairness OFF/ON; three recovery-parent precedence tests. |
| Destroy child or delayed parent | A real child dependency keeps the parent alive. Remove parent and self dependencies only after the corresponding tombstone persists; do not revive an edge after late initial-flush completion. | Destroy × parent-self-edge present/absent × fairness OFF/ON; parent-free residual self-edge cleanup in both modes. |
| Initial flush, snapshot/restore ChangeSet, metadata update, log overwrite/truncation | Ordinary changes stay in the peer stream. ChangeSets that remove a recovery parent use the same declared dependency-removal barrier. | Mixed log rewrite/truncate/state recovery; dependency lifecycle fixtures; source audit of the shared preprocessing/deferred-removal paths. Not a separate end-to-end restore campaign. |
| Old and new peer incarnations share a Region ID | They have different peer streams. Recovery resolves the highest peer ID; a newer tombstone suppresses an older live peer, independently of WAL arrival order. | All 16 combinations of old/new live-or-destroyed, forward/reverse persistence order, and merged/separate persists; actual WAL reopen. |
| Existing child, tombstoned child, or duplicate split | Preserve existing lifecycle validation and avoid resurrecting or overwriting the child. | Adjacent existing-peer, existing-tombstone, and duplicate-batch split regressions. |
| Leader, follower, and auxiliary producer | Use the same consumer constraints. Auxiliary work finishes IO submission before producer synchronization completes; Store messages synchronize prior auxiliary work. The reference order is channel submission, not wall-clock request arrival across producers. | Source audit of Raft/Aux worker handoff; worker order and lifecycle tests. No new multi-node consensus failure campaign is implied. |
| FIFO mode, stop/disconnect, batching configuration | OFF keeps original envelopes and submission order. The fairness switch is startup-only. Changing batch targets does not change dependency eligibility. Stop/disconnect drain work accepted before the stop marker. | FIFO migration controls, lifecycle OFF controls, stop/disconnect tests, configuration tests. |
| WAL rotation, background GC/compaction, bootstrap, offline rebuild | Live IO uses one serialized physical writer. Background durable work follows persisted service tasks; an in-memory truncate notification only drops memory. Bootstrap/recovery direct writes run before live IO; offline engines are outside this queue. | Source audit of writer/service/compaction ordering and startup call sites. Existing engine contracts remain assumptions; the lifecycle crash fixtures deliberately avoid rotation/compaction races. |

Raw/non-transactional Region starts currently map to the existing default
attribution because `ApiV2::get_u32_keyspace_id_by_key` recognizes transactional
prefixes. This can reduce scheduling isolation between such workloads; it does
not exempt their peer streams from FIFO, migration fences, or lifecycle
barriers. A Region start and Ready are routing evidence, not semantic proof of
independence.

## Why eligible reordering preserves correctness

Define the reference order as the producer envelopes accepted by the IO
channel. For each envelope, retain the existing per-peer order and any declared
cross-peer dependency. The enabled path may change the order only of independent
peer units between these dependencies.

**Splitting preserves effects.** The controlled writer validates each operation
as it occurs and retains any barrier through subsequent aggregation or
overwriting. Splitting validates this policy, stored log-header eligibility,
ownership, and Ready/tracker associations. It groups Readies
without changing their order for one peer, and partitions the write batch by
peer. rfengine stores logs and state under peer identity. Appended and
committed-entry processing also reject cross-peer reordering for any entry
lacking explicit permission, including commit-only work absent from the current
write batch's log list. Generic writes remain barriers even without logs.
Invalid eligibility/ownership or any declared barrier
retains the complete envelope. No post-persist action is detached from its
writes.

**Selection preserves predecessors.** For an unchanged attribution, a peer's
units enter one FIFO keyspace queue. If pending work exists under a different
attribution, the new unit becomes a global sequence barrier. Selection considers
only queue fronts before the earliest barrier; when none remain, it selects the
barrier. Thus all earlier units precede it and all later units follow it.
Induction handles arbitrarily repeated attribution changes. An unknown or
multi-peer envelope is itself a global barrier, even without a single peer in
the ownership ledger.

Pending-peer counts retire at selection because the same IO thread completes
the selected physical batch before receiving again. A later enqueue therefore
cannot overtake a previously selected but unfinished unit. Ledger expiry only
removes empty keyspace queues; it cannot remove pending tasks or peer counts.
Minimum charges, rejoin credit, and saturating charge arithmetic affect which
eligible independent unit is chosen, not dependency eligibility. Sequence
comparison assumes the submission counter does not wrap during one IO-worker
lifetime.

**Independent effects commute.** Appends, overwrites, truncation, and state
replacement for distinct peers do not overwrite one another's records. Two
incarnations of the same Region are resolved by highest peer identity, rather
than physical record order. Operations sharing parent/child recovery state,
split halves, or merge source/target state are not classified as independent:
their generic writes and explicit lifecycle rules retain barriers and defer
dependency releases. This is why
tenant identity alone would be insufficient.

**Physical persistence preserves the selected order.** The worker merges
selected units in selection order. A barrier ends that physical batch; it may
share the batch with already selected predecessors but never with successors.
Same-peer append/overwrite/truncate effects consequently retain their required
order, whether they share a WAL write or span several writes. An indivisible
unit may exceed the batch-size target without changing these rules.

**Recovery sees a valid dependency-respecting prefix.** Assuming rfengine's
existing successful-persist durability contract, each completed physical batch
contains whole barrier envelopes and per-peer prefixes. A crash before that
persist cannot expose only half of its barrier; a crash after it cannot require
a child to recover from parent metadata already released prematurely. The
result is a prefix of a dependency-respecting serialization, not necessarily a
prefix of the original global arrival order. IO-owned notifications follow that
successful persist. Existing WAL corruption handling, dual-WAL reconciliation,
Raft quorum rules, and application-level cross-Region protocols are unchanged.

## Test oracles and completeness limits

The bounded queue test enumerates every five-unit sequence over two peers,
three keyspaces including 0, and an explicit global barrier: `7^5` ownership
sequences × 42 legal push/pop interleavings × 3 cost patterns = **2,117,682
traces**. Its oracle checks semantic same-peer/barrier predecessors, no loss or
duplication, complete drain, and that independent reordering actually occurs.
It does not duplicate the throughput-selection algorithm. The general ordering
argument above, rather than this finite bound, covers longer streams.

Real-worker tests reopen the WAL to check every expected entry, overwrite term,
truncation boundary, and state version. Lifecycle tests freeze the first
successful physical-persist image exposing any split or merge participant,
before persisted-ready notifications can let live apply repair the state. Every
participant must already be durable. Full rfengine/KV-engine recovery runs on
that frozen copy; graceful shutdown of the live node cannot repair it.

The scenario matrix covers the current queue's dependency equivalence classes
and the audited producers. It does **not** claim exhaustive coverage of
unbounded failure schedules, complete PD deletion/recreation workflows, backup
and restore control-plane races, corruption, rolling upgrades, or every
multi-node network partition. Those remain broader subsystem validation, not
evidence supplied by these single-Store crash fixtures. In particular,
left-derive is not counted as supported coverage: current CSE split generation
always retains the rightmost range.

## Adding a future global ordering feature

A new operation enters the conservative write API until its full durability
and recovery semantics have been audited. Generic access is automatically a
barrier, including work with no new entry. New log kinds remain unpermitted
until the centralized policy
explicitly grants independent-peer persistence after auditing their complete
semantics. Do not grant all `EngineMeta` ChangeSets or composite operations by
outer type. A new shared semantic operation inside an already permitted type
must revoke or refine that type's permission.

For work that depends on another peer, a shared durable object, or a global
before/after relation, retain the conservative policy on every producer route.
Keep the dependent writes in one envelope where atomicity is required, and
defer releases/notifications until successful persistence. Add a specific
independent API only when that operation has no such dependency. Do not expose
mutable raw storage through an independent method or provide a whole-batch
permission override. Equal keyspace IDs, distinguishable peer IDs, ownership
validation, and existing permission labels are not semantic independence proofs.

Add a regression showing that omitted classification still retains the complete
barrier, plus a first-persist crash-image/full-recovery test with fairness OFF
and ON. A negative control should disable the actual enforcing guard and fail
at the dependency assertion; removing a redundant explicit declaration may
remain safe because the generic writer also enforces a barrier. A feature that
cannot express its dependency through these constraints needs an explicit
dependency protocol before its work becomes eligible for reordering.
