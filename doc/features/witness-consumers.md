# Witness progress and leadership consumers

These matrices describe the CSE `rfstore` contracts for fixed-role Full and
LogOnly peers. They include continuous consumers, not only role-change hooks.
They are a review map of implemented guards and remaining work, not proof that
the complete feature or resource-pool acceptance tests have finished.

## Progress meanings

- `A_F` is Full's KV apply position. A user snapshot reports its own Shard write
  sequence; it never reports a witness control cursor.
- `C` is W's ordered control apply position, persisted in RFEngine. W may advance
  it across opaque business entries without materializing their data.
- `D` is the shared-data checkpoint in durable `ShardMeta.data_sequence`. The
  committed ChangeSet proves its proposing Full completed DFS create. It does
  not prove that another Full has applied through `D`.
- Preprocessing can run ahead of control/KV apply. Neither a preprocessed index
  nor `D` substitutes for the target Full's apply acknowledgement.

`PeerStorage::applied_index()` means `A_F` for Full and `C` for W. Callers must
choose a contract explicitly; a control-applied entry is not a KV-applied entry.

## `applied_index` consumer matrix

| Consumer and source | Full contract | W contract and guard |
| --- | --- | --- |
| `RaftApplyState` encoding/getters in [state.rs](../../components/rfstore/src/store/state.rs); `PeerStorage::{new,init_apply_state,load_apply_state,validate_states}` in [peer_storage.rs](../../components/rfstore/src/store/peer_storage.rs) | Load KV apply state from the local Shard. Apply must not exceed commit. | Load the dedicated persisted control state. Never load a leftover Shard as W's apply authority. |
| `Peer::new`, `post_apply`, `build_apply_msg` in [peer.rs](../../components/rfstore/src/store/peer.rs) | Supply KV apply progress to RawNode and maintain callback ordering. | Supply `C` to RawNode; persist the control cursor after ordered control completion. An active physical owner prepays the exact cursor state batch. |
| `Applier::{handle_raft_committed_entries,handle_apply_result,process_apply_msg,handle_registration}` in [apply.rs](../../components/rfstore/src/store/apply.rs) | Apply business entries and update `A_F`. Registration resumes the correct apply generation. | Dispatch through `handle_log_only_committed_entries`: preserve ordered admin/configuration results, skip data preparation/KV apply, and advance `C`. Registration retains fixed capability. |
| `Applier::{apply_prepared_change_set,handle_resume_commit_merge,handle_resume_txn_file}` in [apply.rs](../../components/rfstore/src/store/apply.rs) | Resume prepared data in sequence, fenced by apply generation. | W preprocessing never schedules these data preparations. LogOnly snapshot and topology use their separate typed messages. |
| `recover_with_apply_ctx`, `apply_custom_log_in_recover` and startup Region classification in [recover.rs](../../components/rfstore/src/store/recover.rs) | Replay the suffix after the Shard's applied sequence. | Skip KV recovery for W; recover RFEngine metadata and `C`. A merge source tombstone takes precedence over an older live version. |
| `PeerStorage::{restore_snapshot,note_witness_budget,maybe_clear_witness_budget}`; `PeerFsm::on_apply_snapshot_result` | Install a Full snapshot and its data apply state. | Install tagged LogOnly state and `C` without a Shard. Full targets reject LogOnly snapshots; capability is checked before installation. |
| `ReadDelegate::{from_peer,update}` and `Inspector::has_applied_to_current_term` in [read.rs](../../components/rfstore/src/store/read.rs) | Applied term and lease may authorize a Full read. | The immutable delegate capability rejects W before request-policy, lease or term checks can grant access. A later Region update cannot change that capability. |
| `LocalReader::get_snapshot`, `get_txn_ext`; `RaftContext::get_snapshot`; [RegionSnapshot::get_applied_index](../../components/rfstore/src/store/snapshot.rs) | Require a current Full delegate before opening a user snapshot; expose the snapshot's Shard sequence. | Reject W, including with a readable leftover Shard. Missing delegates fail closed. No W transaction extension is returned to the data path. |
| `Peer::{ready_to_handle_read,ready_to_handle_unsafe_replica_read,retry_pending_reads,post_apply}` | Use `A_F`/applied term for ordinary, replica and stale-read ordering. | Capability rejects W before reads are queued/executed. Data progress publication and applied-current-term observer callbacks require `is_data_leader()`. |
| `Applier::handle_change`; `PeerMsgHandler::on_capture_change` | The two-stage CDC/resolved-ts/PiTR registration obtains a Full snapshot. | Both the second Peer FSM stage and direct Apply message reject W. `C` cannot initialize a data observer, even when a stale Shard exists. |
| `Peer::{maybe_transfer_witness_leader,on_recovery_transfer_reply,execute_recovery_transfer}` | The target reports its own durable-log and ordered-apply progress. | W's `C` is only its local control frontier. Typed transfer separately validates the target Full, term, epoch, session, durable prefix and applied admin prefix. An unrelated learner snapshot cannot block that target. |
| `Peer::{ack_transfer_leader_msg,pre_transfer_leader,execute_transfer_leader,has_applied_to_current_term}` | Preserve the ordinary Full transfer/readiness checks. | Ordinary transfer cannot authorize W data service. Recovery uses the typed path above, not Full's global all-peer snapshot predicate. |
| `Peer::{is_splitting,pre_propose_prepare_merge,pre_propose,propose_conf_change}`; `PeerFsm::check_merge_proposal`; Store `on_prepare_merge_request` | Apply/configuration/encryption fences order new proposals. | W cannot originate ordinary data/admin proposals. Already committed Split/Merge/RestoreShard/configuration commands retain ordered control results and block transfer until its required prefix is ready. |
| `PeerStorage::{witness_gc_limit,commit_witness_raft_log_gc}`; `PeerFsm::on_raft_log_gc_tick`; `Peer::truncate_pending_raft_log` | Existing Full GC still uses applied/data persistence and topology gates. | W truncation is capped by `min(D,C)` after metadata persistence, plus parent/dependent, merge, snapshot and recovery pins. Pending CompactLog never stalls later control progress. Full's restore/empty-memtable shortcuts cannot override the W boundary. |
| `Peer::{attach_witness_pressure,try_send_witness_checkpoint,pressure_quorum_available,witness_blocks_business,maybe_install_witness_drain_plan}` | Proposing Full supplies its own ordered checkpoint and bounded flush plan. | The report's `C`, shared-data checkpoint and resource state are distinct. Optional old history is excluded from the mandatory suffix charge; a larger `C` alone does not reopen business or authorize GC. |
| `WitnessSuffixIdentity::capture`; local/Ready/pre-step projections in [witness_suffix.rs](../../components/rfstore/src/store/witness_suffix.rs) and [witness_admission.rs](../../components/rfstore/src/store/witness_admission.rs) | Full plan evidence binds the source's applied/commit state. | Capture the complete suffix after `C`, validate already preprocessed entries without replaying metadata, and fence term/role/epoch/incarnation/tip changes. `C` is not a data checkpoint. |
| `WitnessDrainFrontier::sealed_index`, plan validation in [witness_drain_plan.rs](../../components/rfstore/src/store/witness_drain_plan.rs); selector/deferral in [peer_worker.rs](../../components/rfstore/src/store/peer_worker.rs) | Require the source's actual sealed applied/commit frontier. | Local recovery can select independently of a Full plan; it cannot claim Full's flush allowance. All persistent work still belongs to one Store-owned prepaid window. |
| `StoreDrainOwner::{freeze_for_parent_recovery,logical_reclaim_ready}` and `PeerFsm::try_advance_witness_owner` in [witness_drain.rs](../../components/rfstore/src/store/witness_drain.rs) | Full drain retains its data/checkpoint/truncation requirements. | Recovery-only retirement uses durable control/metadata completion and preserves logs/roots. Ancestor handoff does not convert durable metadata into a snapshot/GC checkpoint. Physical seal, next-window funding and all-copy clear remain required. |
| `update_encryption_pause_from_apply_result`, `maybe_update_apply_unpersisted_log_state` in [peer.rs](../../components/rfstore/src/store/peer.rs) | Apply fences govern Full's encryption/data operations. | W control may release control bookkeeping; data-unpersisted apply and data-leader effects remain capability gated. |
| Busy-apply tracking, `on_check_peer_complete_apply_logs`, Cold obligations and lag metrics in [peer_fsm.rs](../../components/rfstore/src/store/peer_fsm.rs); `Store::is_down` | Report the appropriate Raft/apply lag; no read authority follows from a metric. | Report control progress only. Witness groups never enter Cold. Being elected or leaving busy tracking does not make W data-ready. |
| `WitnessE2eRegionState::from_peer`, pressure response and debug formatting | Diagnostics identify Full's data-applied index. | Data-applied index is absent; `control_applied_index` carries `C`. Raw Raft status remains a diagnostic, never a data-service advertisement. |

## Raft leadership and continuous side-effect matrix

`is_leader()` continues to mean Raft leadership. `is_data_leader()` requires
both Raft leadership and Full capability. Do not globally replace the former:
W still needs elections, log replication and recovery progress without PD.

| Consumer and source | Required W behavior | Current boundary |
| --- | --- | --- |
| RawNode step/tick, `send_raft_messages`, `check_peers`, `ping`, `on_persisted`, log fetch and lag tracking | Continue consensus, heartbeat, quorum and retransmission as temporary leader. | Retain raw Raft role. Persistent effects pass owner admission under physical pressure. |
| `Peer::on_role_changed` | Expire leases and clear in-memory locks; start recovery rather than data service. | W skips lease renewal, max-ts initialization and lock activation. Term/leader tracking and PD role notification retain the actual Raft state. |
| `Peer::handle_raft_committed_entries`, `maybe_renew_leader_lease`, `post_apply` | Never renew a data lease when new entries commit or control apply completes. | Continuous lease renewal, data read responses and applied-current-term publication require data leadership, not only the initial role hook. |
| `Peer::require_updating_max_ts`; merge completion in [store_fsm.rs](../../components/rfstore/src/store/store_fsm.rs) | Never schedule a TSO/data timestamp task for W. | The common capability guard also covers merge calls. Full followers retain their required post-merge max-ts fence. |
| Memory-lock proposal/activation/reactivation and merge fences | Never make W's lock table writable or propose its contents as business data. | Role entry clears locks; proposal paths reject W; the reactivation tick explicitly requires data leadership. Full transfer/merge lock handling remains intact. |
| `Applier::{on_role_changed,process_apply_msg,set_shard_active}` | Never activate a W Shard or compaction. | W does not set `shard_pending_active`; LogOnly apply bypasses KV operations and data-observer flushing. |
| `CoprocessorHost::on_role_change`; Region Update, UpdateLeader, Create, Destroy, buckets and Cold notifications in Peer/Peer FSM/Store FSM | Never reactivate W through a later metadata notification. | `data_observer_role()` masks W leader as follower; `data_leader_peer()`/observer leader ID omit W on local W and Full followers alike. Actual Raft state is unchanged. |
| `on_capture_change`, `Applier::handle_change` | Reject CDC, resolved-ts and PiTR data registration at either stage. | Both paths check Full capability before opening data snapshots or installing observe handles. |
| [RegionReadProgress](../../components/raftstore/src/store/util.rs), leader-info and merge-safe-ts consumers | Do not publish W control progress as safe-ts or replica-read data progress. | W's read progress is initialized paused/discarded. Structural epoch/leader updates and merge bookkeeping may continue; paused progress cannot publish a data safe-ts. |
| `pre_propose_raft_command`, LocalReader and direct snapshot executors | Reject KV, replica/stale reads and ordinary admin/data commands on W. | Enforced independently of user-Shard absence. Data-routing errors only return a current Full leader hint. |
| `on_check_leader`, ingest, split and restore error responses | Never send a client back to temporary W leadership. | Data APIs use `data_leader_peer()`. RegionLeader/RegionDetail status intentionally expose actual Raft leadership for diagnostics. |
| Split-check/size sampling, schema, trim, columnar/FTS cleanup, failed compaction and refresh ticks in [peer_fsm.rs](../../components/rfstore/src/store/peer_fsm.rs) | W must not originate data maintenance or create a Shard from a leader tick. | Data leadership is checked at each producer, including `maybe_clear_empty_keyspace_columnar` on every PD heartbeat. Committed topology processing is a separate control obligation. |
| `on_pd_heartbeat_tick`, `heartbeat_pd`, `region_heartbeat_size` | Report RecoveringLeader with data service unavailable and reliable historical size when known. | W reads the last reliable size from ShardMeta; unknown is explicit, not an empty-Region observation. PD must freeze data scheduling during recovery. |
| Full checkpoint/pressure plan production and W pressure feedback | Preserve finite recovery credit while stopping unsafe new business. | Full data leadership originates flush plans; W can select its local recovery-only window without PD. Raw Raft role is still needed for quorum and suffix pinning. |
| Witness GC and outgoing snapshot publication | Preserve active recovery logs/roots and target-specific snapshot modes. | A W leader pins its suffix. Full voters may receive a normal Full snapshot from shared metadata/files; data learners wait for Full leadership. |
| `maybe_transfer_witness_leader` and typed recovery replies | Repair one eligible Full and transfer automatically without a PD lookup/operator. | The target's durable/apply/admin progress and identity determine readiness. Unrelated learner snapshot state is excluded. |
| Store split/merge/configuration result handlers | Complete committed control state while keeping W data effects inactive. | Data Shard activation and data observers are capability gated. Complete prepaid cross-Region physical cleanup is still unfinished; see below. |
| Cold entry/probe/read timeout paths and worker role-change scheduling | Keep W elections and recovery ticking. | Any Region containing W is ineligible for Cold. Cold code's remaining raw-role checks do not grant W data capability. |

## Verification and remaining producer boundaries

The targeted tests exercise effects, including real readable Shards, task queues,
callbacks and observer notifications. Important negative/positive pairs are:

- `test_witness_context_snapshot_rejects_a_leftover_user_shard` and
  `test_localreader_rejects_witness_even_with_a_readable_user_shard`;
- `test_witness_never_requests_data_timestamp_initialization` (including Full
  follower and Full leader tasks);
- `test_witness_leadership_is_not_republished_by_region_observers` and
  `test_data_errors_never_redirect_to_witness`;
- `test_witness_rejects_capture_change_at_both_stages` and
  `test_capture_change_requires_full_capability_even_with_a_user_shard`;
- `test_witness_lock_reactivation_tick_keeps_locks_unavailable` (Full still
  reactivates after timeout);
- `test_witness_status_bypasses_selector_and_frozen_owner_without_ready_io`
  (status remains readable without advancing Raft or consuming owner IO);
- typed-transfer topology, snapshot target/persistence, independent GC and
  PD-unavailable log/snapshot/parent-recovery tests in
  [Peer FSM tests](../../components/rfstore/src/store/tests/test_peer_fsm.rs) and
  [transfer integration tests](../../tests/cloud_engine/rfstore/test_transfer_leader.rs).

An effect guard and a physical admission contract are different requirements.
The [local admission tables](witness-local-admission.md) describe runnable versus
deferred events, but the following producer work remains open:

- Full-drain split/merge completion can require related-peer tombstones after
  preprocessing. Its entire Store-level cleanup needs a typed physical quote.
  The local recovery builder currently rejects unpriced topology dependencies;
  lifting that refusal without funding all writes would be unsafe.
- A fresh peer/incoming snapshot without an initialized local checkpoint still
  needs a complete admission path under physical pressure.
- Historical orphan roots remain conservatively retained. Safe cleanup still
  needs proof that their snapshots can no longer arrive or require the files.
  Retired generation counters are independent: bounded optional maintenance
  reclaims them only after physical owner retirement and durable marker clear,
  with ordinary IO prepayment and crash/owner-selection coverage.

Read-only status commands are dispatched separately before selector/owner waits.
They use the normal status validation/response path without executing Raft step
or Ready, so reading state cannot spend a persistent-work allowance. This also
keeps a status command behind a deferred control input observable.

These open items, peripheral rollout compatibility, and the loaded heterogeneous
resource-pool/cost experiments must be closed before declaring full acceptance.
