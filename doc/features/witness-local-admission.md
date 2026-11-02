# Witness local recovery admission

A Log Store can select a recovery-only owner before a local control event,
without a Full flush plan or a PD request. The Store worker publishes earlier
state batches, waits for its IO barrier, fetches the complete bounded suffix,
projects a local quote, and selects the whole physical bundle on the IO worker.
Only a matching completion releases the event to the Peer FSM. The local and
Full-plan trigger types remain distinct across all asynchronous stages; a local
trigger never gets the Full packet's preprojected-Append exemption or ACK.

Local admission applies while an idle complete bundle is held, under a known
physical GC boundary, or before election/term progress with no fresh Normal
resource evidence. Healthy, normally sampled peers keep their ordinary path.
Suffix identity includes the Raft role, term, epoch, incarnation and log tip;
local recovery can resume a stable candidate or temporary leader as well as a
follower. Every write remains charged to the original protected allowance.

While W follows Full, fresh physical pressure may reclaim the checkpointed
prefix through the owner's quoted GC rounds before sealing. GC waits for the
whole ShardMeta checkpoint to be control-applied, rather than truncating at
each cursor increment. A temporary W leader and topology dependencies retain
their existing pins. Retirement alone never requires or discards older logs.
Recovery-only retirement uses durable ShardMeta even before initial flush:
all parent references and retained logs survive. This metadata boundary is
not a snapshot or GC checkpoint. A follower yields to Full after control apply
covers live/queued commit, retaining any uncommitted tail for Raft to repair.
A replacement Full absent from the stale local members can be recognized from
the current leader's cached peer hint. Local membership takes precedence; a W
or learner hint cannot qualify. This fallback funds no business, changes no
membership and does not relax GC or typed-transfer checks.
Handoff also requires actual current-term leader Append/Heartbeat activity
within one election timeout, measured by wall clock while seal pauses ticks.
A stale leader ID or a lagging Full's votes cannot cause repeated resealing
that prevents W from campaigning in its retained recovery window.
A dependent candidate can yield to a validated ancestor election or a live
temporary ancestor leader's tick. A never-funded selection returns its whole
idle bundle through the existing unpublished-cancellation proof. Published
owners wait until control apply covers commit, retaining any uncommitted
tail. Both published handoff and retirement require physical seal, complete
next-window funding and all-copy clear; failed rollover preserves the old
budget. Restart reconstructs an ancestor demand through retransmission.
During physical seal, same-term heartbeats from the known Full voter leader
keep quorum alive. Their commit is capped at W's frozen local commit before
Raft step; the ACK cannot certify log persistence or advance control apply.
The Region range version must match; a newer configuration version is allowed
so missing ConfChanges cannot suppress these state-free ACKs.
Those current-term probes also drive rate-limited local resource sampling even
when the pressure protocol's exact membership/epoch fence rejects the request.
Sampling grants no plan/session acknowledgement; it lets actual resource relief
stop owner reselection so ordinary replication can apply the missing config.
Append, snapshot, election and term changes still wait for the funded window.

After selection, both Full-drain and recovery-only owners use the same Store
dispatch fence: only the active source peer may produce persistent work.
Foreign or frozen callbacks wait without hiding owned IO/apply completions.
Foreign/frozen peers continue coalesced read-only resource sampling even though
their Raft ticks are fenced. Otherwise a healthy sample can expire during
physical seal and force another recovery owner before ordinary replication
can apply deferred metadata. Samples never spend owner IO or authorize a
larger GC boundary; unknown or critical observations keep admission closed.
Store ticks and unreachable notifications remain runnable: they update memory,
report liveness or route work back to admitted events, and never write
RFEngine directly. Automatic Store ticking starts after the Start notification.

## Peer event consumers

| Input | Persistent effects | Admission / Store owner dispatch |
| --- | --- | --- |
| Tick | Election hard state/no-op, control progress, checkpoint GC | Select before local control when needed. A temporary ancestor leader can retain one tick to request dependent-owner handoff; other foreign/frozen or rejected ticks retry periodically. |
| Vote, PreVote, TimeoutNow and election replies | Term/vote/no-op or recovery messages | Select before Raft step if needed. Keep at most one validated election through physical seal/clear; an ancestor demand takes priority and can request a recovery-only dependent owner handoff. |
| Append/Heartbeat | Commit/preprocessing and optional new entries | Existing owner whitelist applies. Local owners admit no new business or Full flush commands; retained suffix retries and canonical no-ops remain bounded. |
| ApplyResult | Durable control cursor and Store topology notification | Runs for the active owner. Reliable callbacks for another Region or a frozen owner remain queued. |
| Persisted, RaftlogFetched, prepare/snapshot completions | Raft progress and possible next Ready | Runs for the active owner; deferred during its frozen phase and for unrelated Regions. Backend owner IO completion uses its independent path. |
| WitnessResources, witness diagnostics | Memory-only sample/status updates | Remain runnable while admission retries or another Region owns the window. |
| Other reliable commands/callbacks | May propose or advance control state | Preserved for later dispatch rather than dropped. |
| Optional obsolete-version GC | State-key tombstones | Waits until the owner is retired, then prepays an isolated ordinary IO batch. Pending Store work or capacity denial defers cleanup without mutating metadata. |

Deferred peer inboxes are inspected once per processing round. A reliable
callback retained after a denied selection uses a bounded retry delay; resource
samples and diagnostics can pass it without replaying the unfunded mutation.
Retained-log pressure is measured after the larger of the existing Raft
truncation and the data/control accounting frontier. A split child can therefore
report healthy physical space before its first flush even when its data
sequence is zero and its initialized Raft truncation is five. That accounting
start does not authorize GC: an initial-flushed durable ShardMeta checkpoint,
control progress and dependency gates remain mandatory for deleting logs.
An unrelated current-term, non-advancing Full heartbeat may pass the fence to
preserve quorum. Its drain-plan payload is removed, so it cannot claim a second
owner. The single retained recovery control (election or ancestor tick) is
fenced by peer identity, incarnation,
term and epoch, and receives first admission after all-copy clear. It cannot
step Raft through a held owner. Temporary leaders and campaigns with
parent/dependent obligations consume the held window even after resource
relief. Election messages also reserve before stepping a topology-dependent
follower, including TimeoutNow before it becomes a candidate. This funds
topology before a leader no-op creates a control backlog
and prevents dependent reselection while ancestor transfer replies wait.
Candidates without topology dependencies and Full-following W can use ordinary
prepaid IO with fresh Normal evidence; idle credit alone cannot force every
healthy election through Store-wide seal/clear. Unknown or pressured
observations retain finite recovery admission. Other Raft packets and periodic
ticks are retransmittable.

## Store event consumers

| Input | While a Full-drain or recovery-only owner is held |
| --- | --- |
| ApplyResult for the active owner | Runs, including the owned control-cursor publication and subsequent Ready. |
| ApplyResult for another peer or a frozen owner | Preserved in a separate queue, allowing an owned completion behind it to run. |
| ApplyResult after physical clear | Requests a peer control event to select the next local window if required before Store mutation. |
| Read-only lookups, diagnostics, startup notifications, Stop | Remain runnable. |
| Tick and StoreUnreachable | Run without RFEngine writes, including PD heartbeats while the owner is frozen. Any routed peer mutation must pass the peer fence. |
| GcRetiredSnapshotBudgets | Deferred until no in-memory owner or durable owner marker remains. Removes at most 64 counter rows through an isolated prepaid ordinary batch; never removes snapshot roots. Ticks coalesce outstanding requests. |
| Retransmittable Store Raft input | Retried after the selected window. |
| Other state-changing Store work | Preserved until the window retires. |

## Remaining boundaries

This is not a claim that every Store producer has a complete prepaid contract.
Cross-Region split/merge completion can require related-peer tombstones after
preprocessing. The local builder rejects a changed range/version, a projected
related-peer write, an active merge, or an unapplied dependent topology before
selecting an owner. Ordinary progress/resource relief may reopen that input;
fully prepaid topology completion still needs its own typed quote and tests.
Local suffix evidence starts at the control cursor, including the already
preprocessed interval. Its data/no-op/flush entries are validated without
reapplying their metadata; older topology or unknown metadata callbacks are
rejected before selection. Only the later, unprocessed interval is projected.

Before its first snapshot, a zero-frontier W may have no RFEngine peer row.
The async sampler recognizes that absence as an empty retained suffix only
with a captured empty/uninitialized-peer proof and a zero checkpoint. Existing
peer/file-read failures stay Unknown, and real rlog/sync-WAL disk observations
are still mandatory. Completion revalidates the storage generation and empty
frontier, so a replaced snapshot or new log cannot reuse this proof. Healthy
space then opens the ordinary prepaid snapshot path without manufacturing a
recovery owner from a nonexistent checkpoint.

Fresh-peer/snapshot admission under physical pressure without a checkpoint,
the remaining peer maintenance producers, owned Full-drain topology cleanup
and the remaining producer matrix, and historical orphan-root cleanup remain
unfinished. Retired generation counters now have a bounded cleanup path;
active-owner ACKs/removals still never refund their lifetime allowance.
The peer/Store event tables above cover this local entry point. The separate
[progress and leadership consumer matrices](witness-consumers.md) describe
data/control semantics, continuous side effects and open producer contracts.
