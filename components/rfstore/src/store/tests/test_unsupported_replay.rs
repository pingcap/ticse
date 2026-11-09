// Copyright 2026 PingCAP, Inc.

//! Replay regressions use the existing durable W control cursor, not a separate
//! poison record. Metadata preprocessing may already be ahead of C after a
//! restart; it is not evidence that the control semantics in (C, commit] were
//! understood. These tests intentionally require the unsupported-entry cases to
//! remain blocked on the current binary without preventing peer construction.

use std::panic::{AssertUnwindSafe, catch_unwind};

use kvengine::{MetaIterator, test_engine::TestEngine};
use kvproto::{
    raft_cmdpb::{AdminCmdType, RaftCmdRequest},
    raft_serverpb::{PeerState, StoreIdent},
};
use protobuf::Message;
use raft_proto::eraftpb::Entry;
use rfengine::{STORE_IDENT_KEY, WITNESS_APPLY_STATE_KEY};
use tikv_util::thread_group::{GroupProperties, mark_shutdown, set_properties};

use super::*;

const CONTROL_INDEX: u64 = RAFT_INIT_LOG_INDEX + 1;
const REPLAY_INDEX: u64 = CONTROL_INDEX + 1;
const SUFFIX_INDEX: u64 = REPLAY_INDEX + 1;
const LOG_TERM: u64 = RAFT_INIT_LOG_TERM + 1;

fn entry(index: u64) -> Entry {
    let mut entry = Entry::default();
    entry.set_index(index);
    entry.set_term(LOG_TERM);
    entry
}

fn request_entry(index: u64, request: RaftCmdRequest, flags: ProposalContext) -> Entry {
    let mut entry = entry(index);
    entry.set_context(flags.to_vec().into());
    entry.set_data(request.write_to_bytes().unwrap().into());
    entry
}

fn known_control_entry(index: u64) -> Entry {
    let mut builder = CustomBuilder::new();
    builder.set_switch_mem_table(0);
    let mut request = RaftCmdRequest::default();
    request.set_custom_request(builder.build());
    request_entry(index, request, ProposalContext::CONTROL)
}

fn unknown_custom_control_entry() -> Entry {
    let mut request = RaftCmdRequest::default();
    // A complete custom header with an unassigned outer type, not truncated
    // protobuf. PRE_PROCESS and CONTROL both require understood semantics.
    request.mut_custom_request().set_data(vec![0xff, 0]);
    request_entry(
        REPLAY_INDEX,
        request,
        ProposalContext::PRE_PROCESS | ProposalContext::CONTROL,
    )
}

fn unsupported_admin_entry(command: AdminCmdType) -> Entry {
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(1);
    request
        .mut_header()
        .set_region_epoch(initial_region(1, 1, 1).get_region_epoch().clone());
    request.mut_admin_request().set_cmd_type(command);
    // These admin commands are unsupported even without PRE_PROCESS. They must
    // not be mistaken for the protocol-approved opaque business bypass.
    request_entry(REPLAY_INDEX, request, ProposalContext::CONTROL)
}

/// Owns the on-disk fixture independently of every reopened engine/peer.
struct WitnessReplayDisk {
    directory: TempDir,
}

impl WitnessReplayDisk {
    fn new(replay: Entry, after_persist: impl FnOnce(&RfEngine)) -> Self {
        set_properties(Some(GroupProperties::default()));
        assert_eq!(replay.index, REPLAY_INDEX);
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);
        region.mut_peers().push(new_peer(2, 2));
        region.mut_peers().push(new_peer(3, 3));
        let (engines, directory) = new_test_engines_with_region(&region);
        // The shared bootstrap helper ingests a Shard even for W. Remove it
        // before constructing any witness, so no KV fallback can mask a bug.
        engines.kv.remove_shard(1);
        assert!(engines.kv.get_shard(1).is_none());

        let mut ident = StoreIdent::default();
        ident.set_cluster_id(1);
        ident.set_store_id(1);
        let mut batch = rfengine::WriteBatch::new();
        batch.set_state(0, 0, 0, STORE_IDENT_KEY, &ident.write_to_bytes().unwrap());
        write_peer_state(&mut batch, 1, &region, PeerState::Normal, None);
        let entries = [
            entry(CONTROL_INDEX),
            replay,
            known_control_entry(SUFFIX_INDEX),
        ];
        for entry in &entries {
            batch.append_raft_log(1, 1, 0, entry);
        }
        let state = RaftState {
            term: LOG_TERM,
            vote: 0,
            commit: SUFFIX_INDEX,
            last_index: SUFFIX_INDEX,
            last_preprocessed_index: SUFFIX_INDEX,
        };
        batch.set_state(1, 1, 0, &rfengine::raft_state_key(1), &state.marshal());
        batch.set_state(
            1,
            1,
            0,
            WITNESS_APPLY_STATE_KEY,
            &RaftApplyState::new(CONTROL_INDEX, LOG_TERM).marshal(),
        );
        engines.raft.write(batch).unwrap();
        for entry in &entries {
            assert_eq!(engines.raft.get_raft_entry(1, entry.index).unwrap(), *entry);
        }
        // Corruption cases remove an already-persisted record in a distinct
        // batch; they do not merely omit it from a synthetic in-memory vector.
        after_persist(&engines.raft);
        engines.kv.close();
        engines.raft.close_writer();
        drop(engines);
        Self { directory }
    }

    fn open(&self) -> OpenWitnessReplay {
        let directory = self.directory.path();
        let mut config = RfEngineConfig::default();
        config.wal_sync_dir = directory.join("wal").to_str().unwrap().to_owned();
        let raft =
            RfEngine::open(&directory.join("rfengine"), &config, Some(directory), None).unwrap();
        let (kv, _sender) = kvengine::test_engine::new_test_engine();
        kv.engine.remove_shard(1);
        assert!(kv.engine.get_shard(1).is_none());
        let engines = Engines::new(kv.engine.clone(), raft, tikv_util::mpsc::unbounded(), None);
        OpenWitnessReplay { engines, _kv: kv }
    }
}

impl Drop for WitnessReplayDisk {
    fn drop(&mut self) {
        mark_shutdown();
    }
}

struct OpenWitnessReplay {
    engines: Engines,
    _kv: TestEngine,
}

impl OpenWitnessReplay {
    fn recover_metadata(&self) -> kvengine::Result<()> {
        let mut emitted_shards = Vec::new();
        let result = RecoverHandler::new(self.engines.raft.clone())
            .iterate(|change| emitted_shards.push(change.shard_id));
        assert!(
            emitted_shards.is_empty(),
            "W must not enter user Shard recovery"
        );
        assert!(self.engines.kv.get_shard(1).is_none());
        result
    }

    fn create_peer(&self) -> crate::Result<PeerFsm> {
        let local = load_last_peer_state(&self.engines.raft, 1).unwrap();
        assert_eq!(local.get_state(), PeerState::Normal);
        assert!(local.get_region().get_peers()[0].get_is_witness());
        assert!(load_engine_meta(&self.engines.raft, 1, 1).is_some());
        PeerFsm::create(
            1,
            &Config::default(),
            self.engines.clone(),
            local.get_region(),
            tikv_util::worker::dummy_scheduler().0,
        )
    }

    fn control_state(&self) -> Option<RaftApplyState> {
        load_witness_apply_state(&self.engines.raft, 1).unwrap()
    }
}

impl Drop for OpenWitnessReplay {
    fn drop(&mut self) {
        self.engines.raft.close_writer();
    }
}

/// Runs the peer's real Ready and apply/result paths synchronously. All entries
/// are already durable; persisting Ready metadata before delivering its
/// callback models the ordinary IO boundary without an IO worker or fabricated
/// results.
struct WitnessReplay {
    fsm: PeerFsm,
    context: RaftContext,
    applier: Applier,
    apply_context: ApplyContext,
    results: crate::RaftRouterReceiver,
    dispatched: Vec<u64>,
}

impl WitnessReplay {
    fn new(opened: &OpenWitnessReplay) -> Self {
        opened
            .recover_metadata()
            .expect("retained unsupported semantics must not abort Store startup");
        let fsm = opened
            .create_peer()
            .expect("retained unsupported semantics must leave a loadable, blocked peer");
        let mut context = new_test_raft_ctx(opened.engines.clone(), None);
        context.global.store.set_id(1);
        context
            .global
            .readers
            .pin()
            .insert(1, ReadDelegate::from_peer(&fsm.peer));
        let applier = Applier::new_from_peer(&fsm);
        let (sender, results) = crate::raft_router_peer_channel(0);
        let apply_context = ApplyContext::new(
            opened.engines.kv.clone(),
            Some(RaftRouter::new(sender, tikv_util::mpsc::unbounded().0)),
            None,
            None,
        );
        assert_eq!(fsm.peer.get_store().commit_index(), SUFFIX_INDEX);
        assert_eq!(
            fsm.peer.get_store().apply_state(),
            opened.control_state().unwrap(),
        );
        assert_eq!(fsm.peer.raft_group.raft.raft_log.applied, CONTROL_INDEX);
        assert!(matches!(
            &fsm.peer.encryption_state,
            cloud_encryption::EncryptionState::Disabled,
        ));
        Self {
            fsm,
            context,
            applier,
            apply_context,
            results,
            dispatched: Vec::new(),
        }
    }

    fn persist_metadata(&mut self) {
        let batch = std::mem::take(&mut self.context.raft_wb);
        if !batch.is_empty() {
            self.context.global.engines.raft.write(batch).unwrap();
        }
    }

    fn handle_ready(&mut self) {
        self.fsm.peer.handle_raft_ready(&mut self.context, None);
        self.persist_metadata();
        for ready in std::mem::take(&mut self.context.persist_readies) {
            assert_eq!(ready.peer_id, 1);
            self.fsm
                .peer
                .on_persist_ready(&mut self.context, ready.ready_number);
        }
        for message in std::mem::take(&mut self.context.apply_msgs.msgs) {
            if let ApplyMsg::Apply { apply, .. } = &message {
                self.dispatched
                    .extend(apply.entries.iter().map(|entry| entry.index));
            }
            self.applier.handle_msg(&mut self.apply_context, message);
        }
    }

    fn deliver_results(&mut self) {
        while let Ok((region_id, message)) = self.results.try_recv() {
            assert_eq!(region_id, 1);
            assert!(matches!(message.as_ref(), PeerMsg::ApplyResult(_)));
            PeerMsgHandler::new(&mut self.fsm, &mut self.context).handle_msgs(&mut vec![message]);
        }
        self.persist_metadata();
        assert!(self.fsm.peer.pending_apply_results.is_empty());
    }

    fn assert_control_index(&self, expected: u64) {
        assert_eq!(self.applier.get_apply_state().applied_index, expected);
        assert_eq!(self.fsm.peer.get_store().applied_index(), expected);
        assert_eq!(self.fsm.peer.raft_group.raft.raft_log.applied, expected);
        assert_eq!(
            load_witness_apply_state(&self.context.global.engines.raft, 1)
                .unwrap()
                .unwrap(),
            RaftApplyState::new(expected, LOG_TERM),
        );
        assert_eq!(self.applier.encryption_paused_index(), None);
        assert!(self.context.global.engines.kv.get_shard(1).is_none());
    }
}

fn assert_unsupported_replay_stays_blocked(replay_entry: Entry, cached_preprocessed: bool) {
    let disk = WitnessReplayDisk::new(replay_entry.clone(), |_| {});
    // Each pass discards every peer/applier/engine instance. Only C and the
    // retained log survive; no process-local failure latch can make this pass.
    for restart in 0..2 {
        let opened = disk.open();
        assert_eq!(opened.control_state().unwrap().applied_index, CONTROL_INDEX);
        assert_eq!(
            opened.engines.raft.get_raft_entry(1, REPLAY_INDEX).unwrap(),
            replay_entry,
        );
        let durable = load_last_raft_state(&opened.engines.raft, 1).unwrap();
        if restart == 0 {
            assert_eq!(durable.last_preprocessed_index, SUFFIX_INDEX);
        }
        let mut replay = WitnessReplay::new(&opened);
        if cached_preprocessed {
            // Exercise the duplicate shortcut explicitly, without assuming the
            // current constructor automatically restores this runtime hint.
            replay.fsm.peer.preprocessed_index = durable.last_preprocessed_index;
        }
        let result = catch_unwind(AssertUnwindSafe(|| {
            replay.handle_ready();
            replay.deliver_results();
        }));
        expect_no_panic(result, "unsupported replay must block this peer, not panic");
        replay.assert_control_index(CONTROL_INDEX);
        assert!(
            replay.fsm.peer.last_applying_idx < REPLAY_INDEX,
            "unsupported P and its suffix must not be scheduled past durable C",
        );
        assert_eq!(opened.control_state().unwrap().applied_index, CONTROL_INDEX);
    }
}

#[test]
fn test_witness_reopen_unknown_custom_control_revalidates_from_c() {
    assert_unsupported_replay_stays_blocked(unknown_custom_control_entry(), false);
}

#[test]
fn test_witness_reopen_unsupported_admin_revalidates_from_c() {
    assert_unsupported_replay_stays_blocked(
        unsupported_admin_entry(AdminCmdType::BatchSwitchWitness),
        false,
    );
}

#[test]
fn test_witness_reopen_uninterpreted_known_admin_revalidates_from_c() {
    // `UpdateGcPeer` decodes in this build but has no epoch or apply semantics.
    assert_unsupported_replay_stays_blocked(
        unsupported_admin_entry(AdminCmdType::UpdateGcPeer),
        false,
    );
}

#[test]
fn test_witness_reopen_unknown_control_is_not_a_preprocessed_duplicate() {
    assert_unsupported_replay_stays_blocked(unknown_custom_control_entry(), true);
}

#[test]
fn test_witness_reopen_missing_failing_log_errors_without_resetting_c() {
    let disk = WitnessReplayDisk::new(unknown_custom_control_entry(), |raft| {
        let mut batch = rfengine::WriteBatch::new();
        // Simulate loss of the required replay prefix while retaining the last
        // log, so init_last_term alone cannot detect the missing P.
        batch.truncate_raft_log(1, 1, 0, REPLAY_INDEX);
        raft.write(batch).unwrap();
    });
    let opened = disk.open();
    assert!(
        opened
            .engines
            .raft
            .get_raft_entry(1, REPLAY_INDEX)
            .is_none()
    );
    assert_eq!(
        opened.engines.raft.get_raft_entry(1, SUFFIX_INDEX).unwrap(),
        known_control_entry(SUFFIX_INDEX),
    );
    let before = opened.control_state();
    assert_eq!(before.unwrap().applied_index, CONTROL_INDEX);
    let result = catch_unwind(AssertUnwindSafe(|| {
        opened.recover_metadata().is_err() || opened.create_peer().is_err()
    }));
    let result = expect_no_panic(
        result,
        "missing replay logs need an explicit error, not a panic",
    );
    assert_eq!(
        opened.control_state(),
        before,
        "startup must not reinitialize C"
    );
    assert!(
        result,
        "startup accepted a gap after durable W control cursor C"
    );
}

#[test]
fn test_witness_reopen_initialized_peer_requires_dedicated_c() {
    let disk = WitnessReplayDisk::new(known_control_entry(REPLAY_INDEX), |raft| {
        let mut batch = rfengine::WriteBatch::new();
        batch.set_state(1, 1, 0, WITNESS_APPLY_STATE_KEY, &[]);
        raft.write(batch).unwrap();
    });
    let opened = disk.open();
    assert!(opened.control_state().is_none());
    assert!(opened.engines.kv.get_shard(1).is_none());
    let result = catch_unwind(AssertUnwindSafe(|| {
        opened.recover_metadata().is_err() || opened.create_peer().is_err()
    }));
    let result = expect_no_panic(
        result,
        "missing dedicated C needs an explicit startup error",
    );
    assert!(
        opened.control_state().is_none(),
        "startup must not bootstrap a new C"
    );
    assert!(
        result,
        "initialized W silently fell back to the bootstrap cursor"
    );
}

fn assert_known_replay_advances(disk: &WitnessReplayDisk, cached_preprocessed: bool) {
    {
        let opened = disk.open();
        let mut replay = WitnessReplay::new(&opened);
        if cached_preprocessed {
            replay.fsm.peer.preprocessed_index = SUFFIX_INDEX;
        }
        replay.handle_ready();
        replay.deliver_results();
        assert_eq!(replay.dispatched, [REPLAY_INDEX, SUFFIX_INDEX]);
        replay.assert_control_index(SUFFIX_INDEX);
    }
    // The observed progress must survive a real close/reopen, not only live
    // apply or a fabricated post_apply result.
    let reopened = disk.open();
    reopened.recover_metadata().unwrap();
    let fsm = reopened.create_peer().unwrap();
    assert_eq!(fsm.peer.get_store().applied_index(), SUFFIX_INDEX);
    assert_eq!(
        reopened.control_state().unwrap().applied_index,
        SUFFIX_INDEX
    );
    assert!(reopened.engines.kv.get_shard(1).is_none());
}

#[test]
fn test_witness_reopen_defined_rejections_do_not_poison_control() {
    const PROPERTY: &str = "unsupported-replay-known-rejection";
    let mut change = kvengine::new_change_set(1, 99);
    change.set_property_key(PROPERTY.to_owned());
    change.set_property_value(b"must not be installed".to_vec());
    let mut builder = CustomBuilder::new();
    builder.set_change_set(&change);
    let mut request = RaftCmdRequest::default();
    request.set_custom_request(builder.build());
    let rejected = request_entry(
        REPLAY_INDEX,
        request,
        ProposalContext::PRE_PROCESS | ProposalContext::CONTROL,
    );
    let disk = WitnessReplayDisk::new(rejected, |_| {});
    {
        let opened = disk.open();
        opened.recover_metadata().unwrap();
        let mut fsm = opened.create_peer().unwrap();
        let mut context = new_test_raft_ctx(opened.engines.clone(), None);
        let entry = opened.engines.raft.get_raft_entry(1, REPLAY_INDEX).unwrap();
        let result = PreprocessRef::from_peer(&mut fsm.peer).preprocess_committed_entry(
            &mut PreprocessContext::from_raft_context(&mut context),
            &entry,
        );
        assert!(matches!(
            result,
            PreprocessResult::Rejected {
                reason: RejectedReason::EpochNotMatch,
                ..
            }
        ));
        let repeated = PreprocessRef::from_peer(&mut fsm.peer).preprocess_committed_entry(
            &mut PreprocessContext::from_raft_context(&mut context),
            &entry,
        );
        assert!(matches!(
            repeated,
            PreprocessResult::Rejected {
                reason: RejectedReason::Duplicated,
                report_err: None,
            }
        ));
        assert!(context.raft_wb.is_empty());
    }
    // The same known rejection is safe behind the duplicate-preprocess hint;
    // neither defined Rejected outcome may poison the later valid control log.
    assert_known_replay_advances(&disk, true);
    let reopened = disk.open();
    let metadata = load_engine_meta(&reopened.engines.raft, 1, 1).unwrap();
    assert!(metadata.get_property(PROPERTY).is_none());
}

#[test]
fn test_witness_reopen_opaque_business_needs_no_decryption_or_shard() {
    let mut opaque = entry(REPLAY_INDEX);
    opaque.set_context(ProposalContext::ENCRYPTED.to_vec().into());
    // Nonzero encryption header and opaque bytes, with no usable local key.
    // This is business (no PRE_PROCESS/CONTROL), not unknown control semantics.
    opaque.set_data(vec![0, 0, 0, 1, 0xff, 0xfd].into());
    let disk = WitnessReplayDisk::new(opaque, |_| {});
    assert_known_replay_advances(&disk, false);
}

#[test]
fn test_witness_old_apply_result_cannot_advance_control_cursor() {
    let disk = WitnessReplayDisk::new(known_control_entry(REPLAY_INDEX), |_| {});
    let opened = disk.open();
    let mut replay = WitnessReplay::new(&opened);
    assert_eq!(
        replay.applier.apply_generation, replay.fsm.peer.apply_generation,
        "fixture generations must start aligned"
    );
    replay.handle_ready();
    assert_eq!(replay.applier.get_apply_state().applied_index, SUFFIX_INDEX);
    let (region_id, old_result) = replay.results.try_recv().unwrap();
    assert_eq!(region_id, 1);
    let PeerMsg::ApplyResult(old_result) = *old_result else {
        panic!("expected an apply result");
    };
    assert_eq!(old_result.apply_generation, 0);
    assert_eq!(opened.control_state().unwrap().applied_index, CONTROL_INDEX);

    // The applier advanced to the suffix while the durable control cursor still
    // stops at the previous entry. A result from that older applier lifetime
    // must be dropped rather than persisted as progress.
    replay.fsm.peer.apply_generation += 1;
    PeerMsgHandler::new(&mut replay.fsm, &mut replay.context)
        .handle_msgs(&mut vec![Box::new(PeerMsg::ApplyResult(old_result))]);
    replay.persist_metadata();
    // The applier already produced the suffix; only the peer-side cursors and
    // the durable control cursor are the authority that must not move.
    assert_eq!(replay.fsm.peer.get_store().applied_index(), CONTROL_INDEX);
    assert_eq!(
        replay.fsm.peer.raft_group.raft.raft_log.applied,
        CONTROL_INDEX
    );
    assert_eq!(opened.control_state().unwrap().applied_index, CONTROL_INDEX);
}
