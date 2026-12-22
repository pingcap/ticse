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

[`RaftKv::async_write`](../../components/cloud_server/src/raftkv.rs) grants
permission only for the encoder's ordinary inline MVCC output. Each command
changes one addressed Region's MVCC records. The permitted branch includes
ordinary `ResolveLock` and `SharedLockModifies` because their commit, rollback,
and lock updates use the same Region-local apply write batch. `TxnFileRef`
and flashback work remain ordered. Generic callers, including internal
pessimistic-lock materialization before PrepareMerge or TransferLeader, use
the ordered constructor even if their log type matches a transaction log.

The in-memory `RaftCommand` carries the permission to `Peer::pre_propose`.
After proposal hooks, a pure inline custom command with the understood header
shape receives `ProposalContext::INDEPENDENT_PEER_PERSIST` (`0x20`) in
`Entry.context`. The command must have the zero reserved byte, no accompanying
admin or ordinary request, no unknown outer/custom-wrapper fields, and no
control flags or preprocessing work. The existing 1PC header flag is allowed.
The marker is recorded before serialization/encryption. The log encoder owns
the semantic decision and the WAL format stays the same.

After proposal hooks, `Peer::pre_propose` marks an exact single-peer
`SwitchMemTable` request with `INDEPENDENT_MEMTABLE_SWITCH` (`0x40`). The switch
seals the current memtable and can trigger a separate flush. The resulting flush is classified separately. The Store's fairness setting
controls whether marked entries can reorder.

For these two markers, consumers accept only the understood context shape containing the permission
and optionally `ENCRYPTED`. Missing permission, unknown bits, control flags, or
malformed context cause a barrier. The context stays plaintext, so checking it
does not require decrypting or parsing the command payload. This is a scheduling
contract for updated consumers, not permission for old apply code to execute
unknown log kinds. Old entries without the marker remain barriers.

With fairness enabled, an ordinary L0 flush or a size-triggered row SST
rewrite can carry the maintenance candidate bit together with PRE_PROCESS
(`0x88`). Each replica checks the request, shard epoch, initial-flush state,
recovery edges, and lifecycle state at append and commit. A row rewrite also
requires local SST metadata with nonempty, ordered bounds entirely within
this Region for every top and bottom input. A replica missing a file after
preprocessing conservatively keeps the barrier. Only that peer and log index can authorize the stored log and its corresponding manifest update.
Initial flushes, split or merge work, and other ChangeSets keep their barrier.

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
MVCC and plain switch proposals carry their markers independently of the
leader’s fairness setting. Maintenance candidates also require a local audit
for that peer and index before their stored headers can pass.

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

Generic metadata stays ordered even when the envelope has no logs. The trust
boundary includes the inline MVCC encoder, validation of single-peer memtable
switch proposals, classification of flushes and row rewrites, and the audited
persistence methods. If an operation gains
a shared durable effect, route it through the ordered path before it can
acquire permission.

## Scenario classification

Keyspace values reduce to equal, different, known default `Some(0)`, and unknown
`None`; their numeric distance is irrelevant to ordering. Region/peer identities
and lifecycle dependencies, rather than the number of tenants, determine the
following cases.

| Scenario | Ordering requirement and enforcement | Regression coverage |
| --- | --- | --- |
| Independent peers, same keyspace | Preserve the keyspace queue's FIFO order, including multiple Readies for a peer. | Builder Ready/tracker ordering; bounded queue interleavings. |
| Independent peers, different keyspaces | Reordering is permitted only when their durable effects are independent. They may share a physical persist batch. Per-peer log/state records remain distinct. | Size/empty-unit scheduling; batch split/merge contents; real-worker reopen with one and multiple persists. |
| Same transaction log kind from different producers | Only the inline MVCC encoder can grant transaction entry permission. Internal lock proposals keep their default ordering. Inline `ResolveLock` and `SharedLockModifies` use the Region-local apply batch. File-backed writes keep their metadata ordering. | Leader proposal origin control, encoder tests for `ResolveLock`, `SharedLockModifies`, and `TxnFileRef`, and follower append of mixed marked and unmarked copies of the same lock payload. |
| Plain single-peer memtable switch | The proposal marker permits other peers to overtake the switch when fairness is enabled. Same-peer FIFO still applies. Flush metadata is classified independently. | Switch payload validation, FIFO-mode log marking and restart, and a two-keyspace crash image captured after the victim persists ahead of the switch. |
| Ordinary L0 flush or size-triggered row SST rewrite | Require a validated maintenance entry and a peer without recovery dependencies. Keep its manifest update in the same peer stream. | Two-keyspace crash images before and after manifest persistence, with full and delta manifests. Check WAL prefixes, L0 and truncation state, and readable SST contents. |
| A log lacks a recognized independent-peer permission | Preserve its original producer envelope as a global barrier. Check appended entries, later committed-entry preprocessing before duplicate rejection, and every stored write-batch log header before splitting. A permitted entry cannot override another entry's refusal. | Eligibility classification and mixed-envelope regressions; append, commit-only and direct-write-batch interception tests. |
| A generic metadata/no-log operation omits classification | The mutable write API records a barrier before writing, even with valid ownership or permitted logs in the same envelope. Overwrite/truncate/clear and batch merging retain the veto. | Controlled-batch regressions for omitted classification, mixed operation order, and restrictive aggregation; builder/worker barrier controls. |
| One peer changes attribution, including A→B→A and transitions through 0 | Preserve the peer's original stream order despite different scheduling queues. The first changed attribution with pending predecessors becomes a global barrier. | Bounded exhaustive queue oracle; repeated-migration test; migration and mixed rewrite/truncate/state WAL reopen tests. |
| Ready-only or write-batch-only work | Keep peer identity even without logs or Readies; the same migration fence applies. Only the audited Ready continuation and typed writes can remain eligible; generic no-log work is a barrier. | Builder identity and real-worker migration combinations; controlled-batch no-log fallback. |
| Missing, conflicting, or incomplete ownership | Keep the original envelope intact as a global barrier. Known 0 is usable ownership; unknown metadata is not automatically keyspace 0. | Eight independent fallback causes and ten write-batch/Ready ownership combinations, including tracker-count mismatch and interleaved Readies. |
| A Region spans multiple keyspaces | Schedule its indivisible peer stream under its current attribution. Do not interpret attribution as a guarantee that all keys belong to that tenant. A later attribution change uses the migration fence. | API-v1 boundary and multi-keyspace split; metadata migration through 0. |
| Split with or without an attribution change | Persist the retained parent's update and all new child metadata/initial states in one unsplit barrier. Current CSE split generation retains the rightmost range. | Paired crash images around first persist for unchanged attribution, one keyspace boundary, multiple new children, and API-v1→API-v2 attribution, with fairness OFF and ON. The unchanged-attribution control avoids ownership fallback masking a missing split barrier. |
| Deleted-keyspace merge, either target direction | Persist source tombstone and expanded target metadata atomically. `prepare_merge` and rollback remain per-peer; `commit_merge` declares a cross-peer barrier. | KS42→KS44 and KS44→KS42, paired first-persist/full-reopen tests, OFF and ON. |
| Merge involving API v1 / default attribution | Preserve live API-v1 data; clear deleted API-v2 data where required. Same atomic commit-merge barrier applies in either direction. | API-v2→API-v1 and API-v1→API-v2 paired first-persist/full-reopen tests, OFF and ON. |
| Keyspace deletion / prefix cleanup | TiKV `DeletePrefix` is a Region-scoped Raft ChangeSet. Different Regions need no artificial global Raft index. A later cross-keyspace merge still needs its explicit barrier. | Real DeletePrefix before merge; deleted data stays absent and unrelated keyspace data survives full recovery. These fixtures do not execute the complete PD keyspace lifecycle. |
| Snapshot replaces a peer, with or without a split parent | Keep the snapshot envelope as a barrier. Persist replacement state/meta/truncation before releasing any old parent dependency. Resolve an uninitialized peer's parent from current-batch metadata before old engine metadata; respect an explicit tombstone. | Snapshot marker/barrier interception; snapshot × parent-self-edge present/absent × fairness OFF/ON; three recovery-parent precedence tests. |
| Destroy child or delayed parent | A real child dependency keeps the parent alive. Remove parent and self dependencies only after the corresponding tombstone persists; do not revive an edge after late initial-flush completion. | Destroy × parent-self-edge present/absent × fairness OFF/ON; parent-free residual self-edge cleanup in both modes. |
| Initial flush, snapshot/restore ChangeSet, metadata update, log overwrite/truncation | Ordinary changes stay in the peer stream. ChangeSets that remove a recovery parent use the same declared dependency-removal barrier. | Mixed log rewrite/truncate/state recovery; dependency lifecycle fixtures; source audit of the shared preprocessing/deferred-removal paths. Not a separate end-to-end restore campaign. |
| Old and new peer incarnations share a Region ID | They have different peer streams. Recovery resolves the highest peer ID; a newer tombstone suppresses an older live peer, independently of WAL arrival order. | All 16 combinations of old/new live-or-destroyed, forward/reverse persistence order, and merged/separate persists; actual WAL reopen. |
| Existing child, tombstoned child, or duplicate split | Preserve existing lifecycle validation and avoid resurrecting or overwriting the child. | Adjacent existing-peer, existing-tombstone, and duplicate-batch split regressions. |
| Leader, follower, and auxiliary producer | Use the same consumer constraints. Auxiliary work finishes IO submission before producer synchronization completes; Store messages synchronize prior auxiliary work. The reference order is channel submission, not wall-clock request arrival across producers. | Source audit of Raft/Aux worker handoff; worker order and lifecycle tests. No new multi-node consensus failure campaign is implied. |
| FIFO mode, stop/disconnect, batching configuration | OFF keeps original envelopes and submission order. The fairness switch is startup-only. Changing batch targets does not change dependency eligibility. Stop/disconnect drain work accepted before the stop marker. | FIFO migration controls, lifecycle OFF controls, stop/disconnect tests, configuration tests. |
| WAL rotation, background GC/compaction, bootstrap, offline rebuild | Live IO uses one serialized physical writer. Background durable work follows persisted service tasks; an in-memory truncate notification only drops memory. Bootstrap/recovery direct writes run before live IO; offline engines are outside this queue. | Real WAL rotation and compaction-publication images below; source audit of startup and offline call sites. |

Raw/non-transactional Region starts currently map to the existing default
attribution because `ApiV2::get_u32_keyspace_id_by_key` recognizes transactional
prefixes. This can reduce scheduling isolation between such workloads; it does
not exempt their peer streams from FIFO, migration fences, or lifecycle
barriers. A Region start and Ready are routing evidence, not semantic proof of
independence.

The queue also has Store-wide dependencies that carry no tenant label.
`RfEngine::persist` holds the writer lock through WAL append and submission of
the rotation/write service tasks. Background compaction publishes synced log
files through the manifest before retiring obsolete files. These actions follow
physical WAL order and never enter the keyspace selector as independent units.
Direct startup/bootstrap writes and offline rebuild run outside live worker
selection. Application-level coordination, such as 2PC across Regions, uses
Raft and transaction protocols rather than a shared Store WAL index. The
eligibility policy keeps `TxnFileRef`, metadata/ChangeSets, and other control
entries in barriers where a log kind alone cannot establish independence.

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
eligible independent unit is chosen, not dependency eligibility. The queue reserves u64::MAX to mean no pending barrier. On reaching
that value it renumbers all outstanding entries, including barriers, in
arrival order before issuing the next sequence. Charges and peer counts
stay unchanged.

**Independent effects commute.** Appends, overwrites, truncation, and state
replacement for distinct peers do not overwrite one another's records. Two
incarnations of the same Region are resolved by highest peer identity, rather
than physical record order. Operations sharing parent/child recovery state,
split halves, or merge source/target state are not classified as independent:
their generic writes and explicit lifecycle rules retain barriers and defer
dependency releases. This is why
tenant identity alone would be insufficient.

**Physical persistence preserves the selected order.** The worker merges
selected units in selection order. With fairness enabled, a barrier ends that
physical batch and may share it with already selected predecessors. FIFO mode
may combine intact consecutive envelopes in their submission order. Same-peer
append/overwrite/truncate effects retain their required order whether they share
a WAL write or span several writes. An indivisible unit may exceed the
batch-size target without changing these rules.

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

The bounded queue test models five-unit sequences over two peers, three
keyspaces including 0, and an explicit global barrier. The labeled space has
`7^5` ownership sequences × 42 legal push/pop interleavings × 3 cost patterns
× 5 byte limits (0, 4, 64, 128, and unbounded), or **10,588,410 traces**.
Renaming peer and keyspace IDs preserves the modeled predecessor relation.
The test runs **921,060 canonical traces** after eliminating equivalent
ownership sequences. Its oracle checks semantic same-peer/barrier
predecessors, no loss or duplication, complete
drain, and that independent reordering actually occurs. A non-fitting selection
retains its pending unit and starts a fresh batch. Exact fits, empty units, and
oversized units exercise the size bound without splitting a unit.
It does not duplicate the throughput-selection algorithm. The general ordering
argument above, rather than this finite bound, covers longer streams.

Real-worker tests reopen the WAL to check every expected entry, overwrite term,
truncation boundary, and state version. Lifecycle tests freeze the Store just
before and after the first physical persist exposing any split or merge
participant, child replacement, or child tombstone. The after image precedes
persisted-ready notifications. Full rfengine/KV-engine recovery runs on both
copies. With Raft compaction disabled, the fixture copies the WAL files and
MANIFEST, then reopens with a cold KV cache against the original DFS. Local
cache renames during flush cannot invalidate the capture. Missing preallocated
WAL slots or MANIFEST fail the test.
The before image must recover the prior transition state, and the after
image must recover every durable participant of the transition together.

The 512 KiB real-worker fixture checks physical WAL batches across five
keyspaces. Small units stop before a non-fitting successor, a Ready-only unit
still completes, and oversized ordinary and cross-peer barrier units persist
whole and alone. Explicit Stop and channel disconnect both drain accepted
work. Full reopen verifies payloads, notifications, and both barrier
participants. A separate fixture checks an exact-fit barrier and a barrier
that exceeds the remaining space by one byte.

### Fault cuts and denominators

| Layer | Defined cases | Recovery assertion |
| --- | --- | --- |
| [Store-local state exploration](../../components/rfstore/src/store/peer_worker/persistence_fault_model.rs) | **15,543/15,543 crash edges** from 15,745 reachable states. FIFO/fair selection retains one-/three-unit controls, and fair selection also uses byte limits 0, 1, 3, 4, and 8. The seven units have estimated sizes 0, 2, 3, 1, 7, 0, and 1 and include independent work, repeated attribution changes through keyspace 0, a split, child replacement, and parent cleanup. Each reachable phase except the stopped phase has a crash edge. An in-flight write has old-prefix and complete-batch outcomes. | Every reachable image and recovery preserves predecessors, atomic envelopes, notification durability, and reconstruction of the parent edge. Byte-limited batches exceed their limit only for one indivisible unit. The oracle rejects invalid ordering, partial envelopes, early notifications, missing edges, and oversized co-batches. |
| [Real IO worker and single synchronous WAL](../../components/rfstore/src/store/peer_worker/persistence_wal_recovery.rs) | **14 images**, with fairness OFF/ON. For append in the same epoch, test the old prefix, a bad final-record checksum, and a complete record. For rotation, also test an initialized new epoch with no complete record. Each image reopens twice. | The two peers' barrier effects appear together or are both absent. Previously persisted records survive. Recovery repairs the bad tail, and the second reopen recovers the same records. |
| [Region lifecycle](../../tests/cloud_engine_failpoints/cases/test_raft_io_fairness.rs) | **72 paired cases**. Four split shapes, four commit-merge directions, and four child snapshot/destroy shapes, each with fairness OFF/ON and batch targets of 1 byte, 512 KiB, and 1 MiB. The suite also checks destruction with a residual self-edge. | The split parent and merge participants recover with their original ranges before the transition, then recover the whole transition atomically. A child recovers with its parent dependency before replacement/destruction. The recovered edge disappears only once the replacement or tombstone is durable. Acknowledged unaffected writes survive. |
| [Background compaction](../../tests/cloud_engine_failpoints/cases/test_rfengine.rs) | Two images with different-keyspace peers, before directory sync of the compacted files and after manifest publication. This exercises the shared rfengine contract directly. | Reopen reconstructs the exact log entries and peer state from the old WAL or the published compacted files plus newer WAL. |

The state model abstracts durable writes as old-or-complete, treats scheduling
as a choice among all eligible fair heads, and permits resubmission after
reopen. It enumerates repeated crashes in that finite state graph. Distinct
crash edges may yield the same disk image. The other rows run production paths
on specific persisted images and check their own assertions. The single-WAL
fixture submits one two-peer barrier through the worker, with already durable
predecessors. Queue-order and notification constraints are exercised by the
separate worker and lifecycle fixtures. The denominators describe separate
scopes and cannot be combined into a percentage for production failures.

The later WAL and upgrade sections define additional validation for divergent
copies and mixed-version rollout. Power loss inside a filesystem operation,
a second crash during the repair write, arbitrary media corruption, and
broader multi-node failure schedules remain outside the recorded matrices.
Full PD deletion/recreation and backup/restore control-plane races depend on
their own protocols. These split crash images use right derive, which retains
the rightmost range.

## Adding a future global ordering feature

A new operation enters the conservative write API until its full durability
and recovery semantics have been audited. Generic access automatically sets a
barrier, including work with no new entry. Reserve the inline transaction
constructor for the Region-local MVCC encoder. New producers use the ordered
constructor. Keep file references, lifecycle changes, and shared durable
effects on the ordered path when extending an encoder, even if an existing log
type can encode the new effect.

For work that depends on another peer, a shared durable object, or a global
before/after relation, retain the conservative policy on every producer route.
Keep the dependent writes in one envelope where atomicity is required, and
defer releases/notifications until successful persistence. Add a specific
independent API only when that operation has no such dependency. Do not expose
mutable raw storage through an independent method or provide a whole-batch
permission override. Equal keyspace IDs, distinguishable peer IDs, ownership
validation, and existing permission labels are not semantic independence proofs.

A feature whose dependency extends across envelopes needs an explicit
commit and recovery protocol before its work becomes eligible for reordering.

### New Raft write entry point checklist

Copy this checklist into the PR for changes to a live write producer,
proposal marker, persistence API, barrier, or post-persist action. Apply it
also when an existing producer gains a new durable effect or when a new field
can change eligibility. For an inapplicable item, record the reason in the PR.

- [ ] **Entry point and proposal authority.** Name each producer and the
  functions taking it through encode, post-hook proposal, follower append,
  commit-only preprocessing, and submission, where applicable. Include
  callers sharing the same log type, and state which producer can grant
  permission and which routes stay ordered.
- [ ] **Dependency and completion contract.** List the affected Region and
  peer streams, current and historical keyspace ownership, SST/file references,
  parent edges and their generations, metadata, and post-persist actions.
  State what must be durable before each effect becomes visible, including
  which writes must share one envelope and when IO notifications or releases
  can run. Explain why each permitted effect can recover independently of
  another peer's effects.
- [ ] **Rejection behavior.** List the requests and states that reject the
  entire Raft message or retain the entire persistence envelope as a barrier.
  Cover relevant envelope/marker shapes, epoch or ownership conflicts,
  unclassified/unknown work, and recovery edges. State what happens on late
  or duplicate work, WAL replay, and mixed versions if affected. A raw write,
  append overwrite, or batch merge must preserve an existing veto. A new
  completion field must be classified in both Ready handling and pending work.
- [ ] **Named regressions.** Give each impacted decision a test and expected
  outcome. For a permitted route, exercise the real producer and an independent
  peer that advances ahead of it without changing either peer's results. For a
  guarded route, keep other inputs eligible and assert the full rejection or
  barrier with neighboring ordinary work. For cross-peer atomicity, exercise
  before/after first-persist images and reopen with fairness Off and On. For
  changed WAL representations, check the arguments and flags after encode,
  reopen, and follower append. Include same-peer FIFO and matching notifications
  or dependency generations as relevant.
- [ ] **Validation evidence.** Link exact test names, commands, source SHA,
  configurations, and results. For a changed protection, show the regression
  detects omission of the effective guard or record which independent guard
  still enforces the invariant. Classify unverified outcomes explicitly, with
  why they were unexercised and which fixture or proof would resolve them.
  Update the [critical branch audit](raft-io-keyspace-fairness-coverage.md) for
  any affected decision. Register the exact unit name or integration shape
  in the [executed-case check](../../scripts/check-raft-io-tests.py). Update the
  expected count only with the corresponding reviewed cases.

Record the evidence per case as **producer and decision | durable dependency |
rejection or barrier | regression and asserted outcome | gaps and reason**.
Do not grant independent scheduling until the affected dependency and
rejection cases are supported by that evidence.

## Executable liveness and implementation refinement

[The liveness oracles](../../components/rfstore/src/store/peer_worker/persistence_fairness_properties.rs)
fix a finite population and a continuously eligible target head. Its charge A
is sampled before selection. Only heads preceding the earliest barrier are
eligible. For a competitor with initial charge B at most A, at most
`floor((A - B) / minimum_charge) + 1` successful selections can precede the
target. Sum these counts and add one for the target. The queue and oracle take
the same injected minimum charge. A rejected non-fitting selection neither
pops nor charges work and does not count toward this bound. Ties use
`(throughput, sequence, keyspace)`.

Seeded random states, fixed populations through 65 tenants, oversized units,
idle-ledger expiry and reentry, and saturated charges have direct assertions.
The arithmetic bound assumes no new tenant joins and no charge saturation. Saturation has its own FIFO tie-break regression. Progress
also assumes IO returns and preceding barriers eventually complete. An
indivisible large unit has no wall-clock latency guarantee here.

[The model refinement test](../../components/rfstore/src/store/peer_worker/persistence_fault_model.rs)
builds actual persistence envelopes and uses the production builder and queue.
It replays all 429 balanced seven-operation enqueue/select plans in each mode.
There are 264 legal traces after excluding plans that enqueue parent cleanup
before dependency release. Every chosen unit must belong to the abstract
model's allowed head set. Each selected unit is paired with modeled write,
notification, dependency-release and restart boundaries, including both
outcomes of an interrupted write. The model does not duplicate the throughput
selector. This bridge uses a physical batch of one unit. The production queue
enumeration and WAL tests separately cover byte-limited merging and recovery.
These bounds do not change the existing 15,543-case crash-model denominator.

## WAL representations and divergent copies

The Entry round-trip property exhaustively classifies protobuf fields. Within
the supported format, terms fit u32, types are known and contexts contain at
most one byte. Index, data and type survive encoding. A zero context becomes
empty. The deprecated sync_log bit and protobuf bookkeeping are not retained.
MsgAppend and MsgPropose reject the entire message if any entry has an
out-of-range term or a multi-byte context, before stepping Raft. A local
producer bypassing that gate fails at the encoder before any lossy WAL
record is emitted. There is no format change or support for larger terms.

[The WAL recovery tests](../../components/rfstore/src/store/peer_worker/persistence_wal_recovery.rs)
include 50 divergent images across FIFO/fair selection and rotation. They
exercise primary/secondary synchronous WALs and synchronous/asynchronous WALs.
Images contain an older prefix, a checksum-invalid tail or an empty rotated
file. One valid synchronous copy must restore the complete atomic barrier.
When neither synchronous copy contains the new write, only the old prefix
survives. An asynchronous copy cannot make an absent synchronous write durable.
Each image is opened twice. The fixture closes writers before copying and
replaces destination images completely, including obsolete rotated files.
These are manufactured disk images, not a model of every filesystem or device
failure. An IO error propagated from persist follows the existing fail-stop
path before IO-owned completion notification.

## Rolling upgrade boundary

The process regression accepts independently built old/new TiKV binaries. It
uses three real TiKV processes, a mock PD RPC service and mock object storage,
continues transactional writes, changes every node's version and leadership,
enables fairness after upgrade, disables it before rollback, checks the old
configuration, reuses the original disks and verifies data again after reopen.
Run the ignored test in test_cloud_server with RAFT_IO_UPGRADE_OLD_BIN and
RAFT_IO_UPGRADE_NEW_BIN. RAFT_IO_UPGRADE_EVIDENCE_DIR retains process logs.

The upgrade starts at cloud-engine c8871780ff, which includes #7180
(f7caf806f300225324244e54141ae4d21ca2ffae). Starts before #7180 do not emit
0x88. The rolling test keeps fairness off during mixed versions. The
post-split fixture independently forces older-leader candidates on updated
followers in both modes. Shared, missing and malformed inputs retain their
barrier, and valid local input remains eligible when enabled. An older
replica cannot be made to perform a new check by upgrading its neighbours.
Keep the switch off on old binaries. The rollback fixture removes the
fairness key and the four later export and L0 compression keys before using
the old config schema. The workload does not enable Raft log backup.

## Shutdown and fault checks

A successful final asynchronous send may race with the receiver's empty
observation. The receive path rechecks the queue after observing zero senders
with acquire ordering, including after waker registration. The sender owns
the queue through wake. Callers must avoid creating an ownership cycle by
leaving a sender in a message on its own undrained channel. The last-sender
and last-message tests exercise different races.

A Raft log backup publication uses PRE_PROCESS. The live commit path records
the barrier before interpreting the publication. Full and differential
metadata, epoch or revision mismatch and a duplicate entry must all keep
that veto. An export fence also constrains Raft log GC.

[Three-voter fault tests](../../tests/cloud_engine_failpoints/cases/test_raft_io_crash.rs)
kill a TiKV process between successful MVCC persistence and the IO worker's
notifications. The harness verifies the actual target setting, role and
SIGKILL. A second test injects a synchronous WAL write error before the
write system call and requires a logged error and server exit code 1.
In both cases the harness requires the other two voters to make progress,
restarts the failed voter on its original
disk, transfers leadership and checks all acknowledged keys. The in-flight
prewrite has no promised result. Separate tests check follower log catch-up
without a snapshot, and actual snapshot installation after merge followed by
a log-only tail. See the [matrix and limits](raft-io-keyspace-fairness-coverage.md#executed-case-contract).
