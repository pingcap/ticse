# Raft IO fairness critical branch audit

The first audit covered the live persistence path at `b75a0ce1f0`, an earlier candidate
for [#7426](https://github.com/pingcap/ticse/pull/7426) based on `cloud-engine`
`c8871780ff`. A change to an entry point, dependency, or completion rule must
update the affected rows and follow the
[new write entry point checklist](raft-io-keyspace-fairness-safety.md#new-raft-write-entry-point-checklist).

## Historical measurement at b75a0ce1f0

129 targeted tests passed with LLVM branch instrumentation on macOS arm64:
91 `rfstore` (88 P0/P1 tests plus three recovery parent precedence tests),
15 `rfengine`, 15 future-channel tests, and eight `cloud_server` encoder tests.
The separate `test_cross_keyspace_reopen_across_compaction_publish` failpoint
test passed on the same source. The 80 P0/P1 Raft IO cluster failpoint instances
and the three-process upgrade/rollback are existing evidence at this SHA.

The original P2 branch profile counts conditions in selected production source
ranges and combines generic instantiations at the same source span. It reports
117 spans with both outcomes, 78 with one, and nine with neither, out of 204
reported spans. Match arms, cfg-disabled paths, compile-time exhaustiveness,
and code that emitted no branch record use source or test evidence. A hit
counts execution. The test assertions below establish the checked property.

To reproduce, compile the named unit targets serially with
`cargo rustc --locked -p <crate> --lib --profile test -- -C instrument-coverage -Z coverage-options=branch`.
Run the resulting executables with the recorded test names, `--test-threads=1`,
and an individual `LLVM_PROFILE_FILE`. Merge with `llvm-profdata merge -sparse`
and export with `llvm-cov export`, using the matching binary for each profile.
The [correctness document](https://pingcap.feishu.cn/wiki/IX1ZwDp50i9RDDkdZDScfNbenVc)
contains the exact invocations, selected source spans, and counts.

| Decision group | Both | One | Neither |
| --- | ---: | ---: | ---: |
| Write encoder and command selection | 1 | 2 | 1 |
| Incoming context width and proposal marker | 17 | 4 | 0 |
| Maintenance admission and commit | 21 | 42 | 1 |
| Snapshot, follower append and parent lookup | 2 | 5 | 3 |
| Pending work and Ready validation | 10 | 4 | 2 |
| Unit eligibility and ownership | 13 | 0 | 0 |
| Queue selection and retirement | 15 | 0 | 0 |
| Handoff and worker exit | 5 | 9 | 0 |
| Batch assembly and completion | 12 | 9 | 2 |
| Dependency generations | 6 | 0 | 0 |
| WAL append hard limit | 1 | 1 | 0 |
| Synchronous WAL copy choice and recovery | 3 | 0 | 0 |
| Sync/async WAL recovery | 6 | 0 | 0 |
| Future channel lifetime and poll | 5 | 2 | 0 |

## Decisions with direct correctness assertions

| Production decision | Test and checked outcome |
| --- | --- |
| [`encode_write` and source propagation](../../components/cloud_server/src/raftkv.rs#L842), [`pre_propose`](../../components/rfstore/src/store/peer.rs#L4920) | `test_mixed_commit_resolve_lock_log_uses_existing_encoding` and `test_shared_lock_commit_uses_shared_lock_replay_log` require inline output. `test_txn_file_write_remains_ordered_with_inline_modifications` requires ordered file-backed output. `test_raft_io_reorder_marks_inline_mvcc_origin_not_log_type` sends the same payload via different origins and distinguishes the markers. `test_pre_propose_marks_only_inline_mvcc_independently_of_local_fairness` covers fairness modes, encrypted flags, one-PC header, mixed requests, unknown fields and malformed reserved byte. `test_plain_memtable_switch_rejects_mixed_or_extended_requests` checks the typed switch boundary. |
| [`Peer::step` before WAL encoding](../../components/rfstore/src/store/peer.rs#L1613) | `test_raft_io_reorder_rejects_multibyte_context_before_raft_step` rejects a valid prefix followed by a multi-byte entry in both MsgAppend and MsgPropose, with fairness Off/On. The term and last index stay unchanged, and a valid append can retry. In the first audit the guard outcomes were hit 24/22 times. `test_raft_io_reorder_permissions_survive_wal_round_trip` checks empty/all one-byte values after reopen. |
| [Leader maintenance proposal](../../components/rfstore/src/store/peer.rs#L6325) | `test_raft_io_reorder_proposal_rechecks_shared_ssts_after_split` checks 12 inputs on both split sides. It requires an exact `0x88` only for fully local SSTs; cross-boundary, missing, non-SST, empty or inverted bounds and later invalid inputs retain `0x08`. Eight omitted-input-check mutations were detected on the earlier P0 candidate. |
| [Follower append](../../components/rfstore/src/store/peer_storage.rs#L851) and [commit-only/duplicate checks](../../components/rfstore/src/store/peer.rs#L2903) | `test_raft_io_reorder_uncommitted_follower_entries_require_permission` checks mixed valid and invalid contexts before commit. `test_raft_io_reorder_committed_only_ready_and_duplicate_keep_barrier` requires the veto without a new append. `test_independent_maintenance_requires_local_epoch_and_no_recovery_edges` and `test_maintenance_commit_keeps_barrier_when_recovery_dependency_exists` isolate the local-state and ChangeSet checks. In the prior cluster regression `test_follower_commit_only_maintenance_rechecks_recovery_edge_before_persisting`, the real follower persists the `0x88` entry first, then a newly installed edge forces commit-only manifest work to remain before the victim. |
| [`PersistBatch::work` and `record_ready`](../../components/rfstore/src/store/peer_worker/persist.rs#L152) | `test_aux_handoff_submits_ready_notifications_in_peer_order` verifies old Ready-only work precedes new auxiliary work in FIFO and fair modes. `test_aux_handoff_keeps_pending_writes_releases_and_barriers_on_main` exercises the KeepOnMain routes. `test_check_merge_ready_fences_the_entire_multi_peer_batch` verifies a notification-only CheckMerge fences both peers, and `test_check_merge_once_after_initial_flush_ready_persists` checks the continuation timing. The P0 field-addition mutation failed to compile because `work` and `into_parts` destructure all fields. |
| [Envelope builder](../../components/rfstore/src/store/peer_worker.rs#L1026) | `test_build_persist_units_fallback_preserves_interleaved_envelope` checks eight reasons and retains original Ready/tracker order, timestamps, writes and releases. `test_build_persist_units_requires_unambiguous_keyspace_ownership` distinguishes known keyspace 0 and unknown/conflicting ownership. `test_build_persist_units_requires_permission_for_every_log` exercises log type/context and wrong peer/index maintenance approvals, including a write-only peer. `test_live_batch_unclassified_metadata_cannot_borrow_log_permission` and the `persist` module's raw-merge and replacement tests check the veto across overwrites, aggregation and Ready-only work. |
| [Queue and physical batch](../../components/rfstore/src/store/peer_worker.rs#L1276) | `test_throughput_queue_preserves_dependencies_in_all_bounded_interleavings` checks semantic predecessors, loss, duplicates and drain over 921,060 canonical traces. `test_throughput_queue_cleanup_preserves_pending_peers_and_reentry` checks TTL retains pending work. `test_random_eligible_heads_obey_parametric_no_starvation_oracle` checks eligibility, ties and refusal without charge. `test_production_builder_and_queue_refine_crash_model` catches loss of the migration fence. `test_io_worker_persists_nonfitting_barrier_in_separate_wal_batch` and `test_io_worker_byte_limit_preserves_oversized_units_and_barriers_on_shutdown` verify physical batch boundaries and complete oversized units. |
| [Completion and shutdown](../../components/rfstore/src/store/peer_worker.rs#L1817) | `test_io_worker_stop_drains_queued_persist_units` and `test_io_worker_disconnect_drains_multiple_persist_batches` check accepted work, Ready order and WAL contents. `test_persist_states_submits_deferred_removal_without_writes` checks removal-only work. `test_main_worker_exit_signals_io_with_config_sender_alive` checks disconnect and unwind even with a live configuration sender. `test_last_sender_keeps_queue_alive_while_waking_receiver` drops the receiver inside wake and checks object lifetime. Existing cluster failpoints take both sides of first persist before IO-owned Ready notification. |
| [Parent generation](../../components/rfengine/src/engine.rs#L545) and [lookup precedence](../../components/rfstore/src/store/peer_storage.rs#L901) | `test_late_release_preserves_resplit_self_edge` and `test_invalid_split_dependency_release` cover missing records, exact match, delayed self release and unexpected generations. The debug build checks the unexpected mismatch assertion. `test_uninitialized_peer_uses_pending_parent_before_engine_parent`, `test_pending_meta_tombstone_does_not_restore_engine_parent`, and `test_initialized_peer_keeps_current_parent_over_pending_metadata` check source precedence. The 72 paired split/merge/snapshot/destroy cases and the three-voter re-split catch-up fixture cover the persisted state and reopen. |
| [WAL encoding and recovery](../../components/rfengine/src/log_batch.rs#L24) | `test_entry_round_trip_covers_every_field_and_term_boundary` asserts all fields and the u32 term premise. `test_io_worker_recovers_atomic_barrier_across_wal_append_faults` and `test_io_barrier_recovers_divergent_sync_and_async_wals` verify 14 single-WAL and 50 divergent two-copy images, each reopened twice. Mirror unit tests hit both copy directions and repair cases. `test_cross_keyspace_reopen_across_compaction_publish` reopens before directory sync and after manifest publication with both peers intact. |

## Direct regressions for three audited gaps

The follow-up adds 13 test instances at the persistence boundaries. All cases use
a positive control or a shared fixture with each rejection condition isolated.

| Boundary | Direct assertions |
| --- | --- |
| Flashback write encoding | [`test_flashback_write_keeps_inline_payload_ordered`](../../components/cloud_server/src/raftkv.rs) encodes the same ResolveLock modifications twice. `for_flashback` selects `Ordered` instead of `InlineMvcc` and the encoded command stays the same. |
| Ready message ownership | [`test_ready_message_ownership_fences_entire_batch`](../../components/rfstore/src/store/peer_worker.rs) varies Region and sending peer IDs separately on the second Ready. Matching ownership permits two units. Each mismatch yields one `ReadyMismatch` barrier with both peer writes, Readies, tracker groups and the message retained. |
| Follower maintenance append | [`test_raft_io_reorder_follower_maintenance_append_checks_local_state`](../../components/rfstore/src/store/tests/test_peer_fsm.rs) feeds an audited `0x88` flush through a real follower Ready. The stable case is eligible. Replacing a persisted uncommitted suffix, a newer preprocessed epoch, applying a snapshot, and destroying each require a barrier. The incoming entry is still present with its marker. |
| Follower maintenance commit-only | [`test_raft_io_reorder_follower_maintenance_commit_rechecks_local_state`](../../components/rfstore/src/store/tests/test_peer_fsm.rs) persists the uncommitted append first, then commits it via a heartbeat. A newer preprocessed epoch, pending merge, and destroying each force the barrier. The stable case is eligible. Every case stages the expected manifest sequence with no new log append. |

The measurements above describe the original P2 run at `b75a0ce1f0`.
The follow-up targets the missing outcomes in the table, with the affected
cases and additional validation recorded in the PR. The follower fixture
sets local transition state directly while using the real Ready paths.
Cluster-wide schedules across those transitions are a separate scope.

The double-writer recovery fixture drains sealed setup epochs before stopping
WAL compaction. It then writes across a rotation within the remaining WAL ring
capacity. The test still truncates either copy and checks that reopening restores
the latest epoch, write offset, and log count.

## Executed-case contract

The current candidate is based on cloud-engine `f59590465e`. The earlier
profile above remains historical. For the final SHA, use the exact ranges,
LLVM outcome counts and uncovered-condition ledger in the
[acceptance record](https://pingcap.feishu.cn/wiki/IX1ZwDp50i9RDDkdZDScfNbenVc).
A Rust match arm, a macro and an actual external process may have separate
evidence even when a unit profile has no corresponding branch record.

`make test-cloud-engine` and `make test-cloud-engine-integration` run
[the matrix checker](../../scripts/check-raft-io-tests.py) against their
own nextest JUnit reports. The independent [unit inventory](../../scripts/raft-io-unit-tests.txt)
fixes the binary, module and full parameterized name. The integration
inventory expands the reviewed shapes below. Each required case must pass
once. Missing, skipped, duplicate, failed and reported flaky cases fail the
check. New cases in dedicated test families require classification. A missing
report fails too. Run these targets without filters.

| Lane | Required cases | Assertions |
| --- | ---: | --- |
| Unit | 169 | 119 rfstore, 17 rfengine, 16 tikv_util, 12 cloud_server, 5 merged_engine. Includes the separate GC regression and the live Raft log backup publication path. |
| Integration, lifecycle | 72 | 4 split shapes, 4 merge directions, 4 destroy/snapshot variants, each Off and On at 1 B, 512 KiB and 1 MiB. |
| Integration, three voters | 36 | Same six settings for re-split log catch-up, merge then snapshot then log catch-up, process death on leader or follower between persist and notify, and a synchronous WAL write error on either role. |
| Integration, other | 16 | Both forced rotation modes, a crash image input check, 2 keyspace name reuse modes, 8 maintenance, destruction and encoder cases, 3 rfengine fault tests. |
| Upgrade | 1 | A separate run with two externally built binaries. It cannot be satisfied by an ignored test in ordinary unit CI. |

To check the explicit upgrade lane, set `RAFT_IO_UPGRADE_OLD_BIN` and
`RAFT_IO_UPGRADE_NEW_BIN` and record both reported Git hashes. Run
`cargo nextest run -P ci -p test_cloud_server --lib --run-ignored only test_raft_io_rolling_upgrade_and_original_disk_rollback`,
then `python3 scripts/check-raft-io-tests.py upgrade target/nextest/ci/junit.xml`.
Archive each JUnit file before running the next lane. The two subprocess
entry points in the integration suite are helpers, excluded from the count.
A green matrix establishes execution of named assertions, not that a test's
semantics or a newly introduced writer were automatically reviewed.

## Follow-up on previously open conditions

| Decision | Direct evidence and limit |
| --- | --- |
| Producer | `test_async_write_origin_survives_proposal_and_persist` compares the same ResolveLock payload in the WAL with the permission present for ordinary input and absent for flashback. Encoder tests cover all transaction variants, 1PC and invalid Noop. |
| Leader and replica maintenance | Header, source, wrapper extensions, repeated L0 outputs and compaction vetoes have isolated regressions. Decoded and replayed commits must agree even for control entries carrying a candidate bit. The shared-SST test uses both split children and both follower modes. Inputs no longer visible after preprocessing force a barrier. |
| Backup publication | `test_raft_io_reorder_backup_publication_fences_cas_miss_and_duplicate` uses the actual proposal marker and live preprocessing with both metadata encodings. It checks adjacent and gapped publications, epoch and revision mismatches, and replay with no writes. |
| Ready and handoff | A detached maintenance permission trips the debug check. Tests cover two auxiliary partitions, a partial group, result disconnect after IO submission, and a real pending limit crossed by a multi-unit message. Failed message transport must still allow each local persisted notification. The test worker initializes Apply thread state before running a real inbox. |
| Sequence and shutdown | Forced counter exhaustion preserves tie and barrier order. Last-send races force the empty/check gap on bounded and unbounded channels through direct, stream and batch receive. Retaining a sender inside its own abandoned queue remains an unsupported ownership cycle. |
| Snapshot and empty work | A snapshot for another Region must fail before modifying Raft or Apply state, shard metadata or pending writes. Clearing the last maintenance write retains its barrier. FIFO checks the one-unit envelope invariant. A zero target at startup or after an update must drain ordinary writes, a Ready without writes and a barrier exactly once, on both stop and disconnect. |
| Administrative cleanup | Clear Regions rejects an external dependent and accepts a closed set. Clearing one of two children preserves the delayed parent, its truncation index and the sibling edge. Clearing the last child destroys the delayed parent. Execution also checks replay state and manifest cleanup. |
| WAL reuse | In both modes, stall compaction before the first rotation. Fill a single or double WAL ring, block either an ordinary unit or a barrier first, and verify the original slot, progress and notifications before reuse. Check the durable prefix after process exit, or both completions and entries after resumption. Only closing the double writer joins both copies. |
| Forced rotation | A single-store cluster with object storage checks an unexpired interval, an expired interval with backup disabled, one rotation and snapshot request after re-enabling backup, and no immediate repeat. Restart on the same disk and read both split children. |
| Failure and repair | A read-only file descriptor causes a real write failure. An injected synchronous write error in the live server must log the error and exit the process. The other two voters continue, and the failed voter must recover on its original disk. An oversized batch trips fail-stop without IO-owned completion. The repair fixture exits before delta write and before sync, or injects an error at sync, on either stale copy. It opens twice and checks both peers. These are process and error boundaries, without a physical power-loss assumption. |
| Keyspace lifecycle | Mock PD retires the old ID after all three stores finish DestroyRange. Recreating the name allocates another ID. Each restarted replica has to lead and serve the new and neighbouring keys while the old key remains absent. A DeletePrefix acknowledgement alone does not establish that the physical files have been cleared. |
| Image capture | With compaction disabled, capture the preallocated WAL rings, the second synchronous writer’s files and the MANIFEST. Recover KV data using the original DFS. The capture regression excludes live cache files and rejects missing required files even when a previous image exists. |
| Cluster and upgrades | Before injecting a process fault, both survivors must have led the Region and all three voters must read the last committed setup key directly. PD membership alone does not prove snapshot installation. Process death, log-only recovery and forced snapshot recovery have separate oracles. The mixed-version run keeps fairness off until upgrade finishes and before rollback. The old version cannot enforce new replica checks. Real PD scheduling, arbitrary simultaneous crashes, and every combination of filesystem/device failures are outside these fixtures. |

The 15,543/15,543 crash-model result retains its fixed seven-unit denominator.
The branch audit, matrix, negative controls and WAL images have separate scopes.
