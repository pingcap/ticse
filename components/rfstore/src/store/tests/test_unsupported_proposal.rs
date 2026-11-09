// Copyright 2026 PingCAP, Inc.

//! Real proposal entry points, including the local path that skips RPC guards.

use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
};

use kvproto::raft_cmdpb::AdminRequest;
use tikv_util::thread_group::{GroupProperties, mark_shutdown, set_properties};

use super::*;
use crate::store::{PeerFsm, PeerMsgHandler, tests::expect_no_panic};

struct Fixture {
    fsm: PeerFsm,
    context: RaftContext,
    _directory: tempfile::TempDir,
}

impl Fixture {
    fn new(witness: bool) -> Self {
        set_properties(Some(GroupProperties::default()));
        let (engines, directory) = crate::store::tests::new_test_engines();
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(witness);
        let mut remote = tikv_util::store::new_peer(2, 2);
        remote.set_is_witness(!witness);
        region.mut_peers().push(remote);
        region.mut_peers().push(tikv_util::store::new_peer(3, 3));
        let mut batch = rfengine::WriteBatch::new();
        write_peer_state(&mut batch, 1, &region, PeerState::Normal, None);
        if witness {
            engines.kv.remove_shard(region.get_id());
            batch.set_state(
                1,
                1,
                0,
                rfengine::WITNESS_APPLY_STATE_KEY,
                &RaftApplyState::default().marshal(),
            );
            assert!(engines.kv.get_shard(region.get_id()).is_none());
        }
        engines.raft.write(batch).unwrap();
        let mut fsm = PeerFsm::create(
            1,
            &Config::default(),
            engines.clone(),
            &region,
            tikv_util::worker::dummy_scheduler().0,
        )
        .unwrap();
        fsm.peer.raft_group.raft.state = StateRole::Leader;
        fsm.peer.raft_group.raft.leader_id = 1;
        fsm.peer.raft_group.raft.term = fsm.peer.get_store().applied_index_term();
        // The independent Full quorum must not mask invalid input with a
        // witness-pressure or not-applied-current-term error.
        let committed = fsm.peer.raft_group.raft.raft_log.committed;
        let remote = fsm.peer.raft_group.raft.mut_prs().get_mut(3).unwrap();
        remote.matched = committed;
        remote.recent_active = true;
        let mut context = crate::store::tests::new_test_raft_ctx(engines, None);
        context.global.store.set_id(1);
        context
            .global
            .readers
            .pin()
            .insert(region.get_id(), ReadDelegate::from_peer(&fsm.peer));
        assert!(fsm.peer.is_initialized());
        assert!(fsm.peer.has_applied_to_current_term());
        assert!(fsm.peer.proposals.is_empty());
        assert!(fsm.peer.cmd_epoch_checker.proposed_admin_cmd.is_empty());
        Self {
            fsm,
            context,
            _directory: directory,
        }
    }

    fn request(&self, command: AdminCmdType) -> RaftCmdRequest {
        let mut request = RaftCmdRequest::default();
        let peer = &self.fsm.peer;
        request.mut_header().set_region_id(peer.region_id);
        request.mut_header().set_peer(peer.peer.clone());
        request.mut_header().set_term(peer.term());
        request
            .mut_header()
            .set_region_epoch(peer.region().get_region_epoch().clone());
        request.mut_admin_request().set_cmd_type(command);
        request
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        mark_shutdown();
    }
}

#[derive(Clone, Copy, Debug)]
enum ProposalPath {
    Rpc,
    Local,
}

fn assert_rejected(
    witness: bool,
    path: ProposalPath,
    request: Option<RaftCmdRequest>,
    command: AdminCmdType,
) {
    let mut fixture = Fixture::new(witness);
    let mut request = request.unwrap_or_else(|| fixture.request(command));
    // The unknown-enum test supplies only its wire-decoded admin body.
    request.set_header(fixture.request(command).take_header());
    let Fixture { fsm, context, .. } = &mut fixture;
    let last_index = fsm.peer.raft_group.raft.raft_log.last_index();
    let apply_state = (
        fsm.peer.get_store().applied_index(),
        fsm.peer.get_store().applied_index_term(),
    );
    let region = fsm.peer.region().clone();
    let metadata = fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal();
    let before_writes = context.raft_wb.logical_writes();
    let before_control =
        load_witness_apply_state(&context.global.engines.raft, fsm.peer_id()).unwrap();
    let before_preprocessed = fsm.peer.preprocessed_index;
    let before_applying = fsm.peer.last_applying_idx;
    let completed = Arc::new(AtomicUsize::new(0));
    let proposed = Arc::new(AtomicUsize::new(0));
    let committed = Arc::new(AtomicUsize::new(0));
    let (sender, receiver) = mpsc::channel();
    let cb = Callback::write_ext(
        Box::new({
            let completed = completed.clone();
            move |response| {
                completed.fetch_add(1, Ordering::SeqCst);
                // A failing admission assertion may drop the receiver before
                // peer teardown reports a stale request. Avoid a second panic.
                let _ = sender.send(response.response);
            }
        }),
        Some(Box::new({
            let proposed = proposed.clone();
            move || {
                proposed.fetch_add(1, Ordering::SeqCst);
            }
        })),
        Some(Box::new({
            let committed = committed.clone();
            move || {
                committed.fetch_add(1, Ordering::SeqCst);
            }
        })),
    );
    let outcome = catch_unwind(AssertUnwindSafe(|| match path {
        ProposalPath::Rpc => PeerMsgHandler::new(fsm, context).propose_raft_command(
            request,
            TraceContext::default(),
            cb,
            None,
        ),
        ProposalPath::Local => fsm.peer.propose(
            context,
            TraceContext::default(),
            cb,
            request,
            RaftCmdResponse::default(),
        ),
    }));
    let outcome = expect_no_panic(
        outcome,
        &format!("{path:?} {command:?} must reject, not panic (witness={witness})"),
    );
    assert_eq!(outcome, None, "unsupported request entered Raft");
    assert_eq!(
        (
            completed.load(Ordering::SeqCst),
            proposed.load(Ordering::SeqCst),
            committed.load(Ordering::SeqCst)
        ),
        (1, 0, 0)
    );
    let response = receiver
        .try_recv()
        .expect("rejection callback must complete synchronously");
    receiver
        .try_recv()
        .expect_err("callback completed more than once");
    assert!(response.get_header().has_error());
    let error = response.get_header().get_error();
    if witness && error.has_not_leader() {
        assert_eq!(error.get_not_leader().get_region_id(), region.get_id());
        assert!(!error.get_not_leader().get_leader().get_is_witness());
    } else {
        let message = error.get_message().to_ascii_lowercase();
        assert!(
            message.contains("unsupported") || message.contains("invalid"),
            "wrong rejection: {:?}",
            error
        );
        assert!(
            !error.has_not_leader() && !error.has_epoch_not_match() && !error.has_server_is_busy(),
            "unrelated guard masked unsupported input: {:?}",
            error
        );
    }
    assert_eq!(fsm.peer.raft_group.raft.raft_log.last_index(), last_index);
    assert!(fsm.peer.proposals.is_empty());
    assert!(fsm.peer.cmd_epoch_checker.proposed_admin_cmd.is_empty());
    assert_eq!(fsm.peer.region(), &region);
    assert_eq!(
        fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal(),
        metadata
    );
    assert_eq!(
        (
            fsm.peer.get_store().applied_index(),
            fsm.peer.get_store().applied_index_term()
        ),
        apply_state
    );
    assert_eq!(
        (fsm.peer.preprocessed_index, fsm.peer.last_applying_idx),
        (before_preprocessed, before_applying)
    );
    assert!(before_writes.matches(&context.raft_wb));
    assert!(context.apply_msgs.msgs.is_empty());
    assert_eq!(
        load_witness_apply_state(&context.global.engines.raft, fsm.peer_id()).unwrap(),
        before_control
    );
    if witness {
        assert!(
            context
                .global
                .engines
                .kv
                .get_shard(region.get_id())
                .is_none()
        );
    }
}

#[test]
fn test_full_rpc_rejects_batch_switch_witness_once_without_proposal() {
    assert_rejected(
        false,
        ProposalPath::Rpc,
        None,
        AdminCmdType::BatchSwitchWitness,
    );
}

#[test]
fn test_full_local_rejects_batch_switch_witness_once_without_proposal() {
    assert_rejected(
        false,
        ProposalPath::Local,
        None,
        AdminCmdType::BatchSwitchWitness,
    );
}

#[test]
fn test_witness_rpc_preserves_typed_capability_rejection() {
    assert_rejected(
        true,
        ProposalPath::Rpc,
        None,
        AdminCmdType::BatchSwitchWitness,
    );
}

#[test]
fn test_witness_local_cannot_bypass_unsupported_admin_rejection() {
    assert_rejected(
        true,
        ProposalPath::Local,
        None,
        AdminCmdType::BatchSwitchWitness,
    );
}

#[test]
fn test_full_rpc_rejects_compact_log_before_raft() {
    assert_rejected(false, ProposalPath::Rpc, None, AdminCmdType::CompactLog);
}

#[test]
fn test_full_local_rejects_compact_log_before_raft() {
    assert_rejected(false, ProposalPath::Local, None, AdminCmdType::CompactLog);
}

#[test]
fn test_witness_local_cannot_propose_compact_log() {
    assert_rejected(true, ProposalPath::Local, None, AdminCmdType::CompactLog);
}

#[test]
fn test_full_preflight_unsupported_admin_error_is_not_boxed_other() {
    let mut fixture = Fixture::new(false);
    let request = fixture.request(AdminCmdType::BatchSwitchWitness);
    let Fixture { fsm, context, .. } = &mut fixture;
    let result = catch_unwind(AssertUnwindSafe(|| {
        PeerMsgHandler::new(fsm, context).pre_propose_raft_command(&request)
    }));
    let result = expect_no_panic(result, "RPC preflight panicked");
    let error = result.expect_err("unsupported admin must be rejected");
    assert!(
        !matches!(error, Error::Other(_)),
        "unsupported admin requires a domain error, not a boxed message: {:?}",
        error
    );
    assert!(
        error.to_string().contains("BatchSwitchWitness"),
        "wrong rejection: {:?}",
        error
    );
}

#[test]
fn test_full_internal_proposer_unsupported_admin_error_is_not_boxed_other() {
    let mut fixture = Fixture::new(false);
    let request = fixture.request(AdminCmdType::BatchSwitchWitness);
    let Fixture { fsm, context, .. } = &mut fixture;
    let result = catch_unwind(AssertUnwindSafe(|| {
        fsm.peer.propose_normal(context, request)
    }));
    let result = expect_no_panic(result, "local proposer panicked");
    let error = result.expect_err("unsupported admin must be rejected");
    assert!(
        !matches!(error, Error::Other(_)),
        "unsupported admin requires a domain error, not a boxed message: {:?}",
        error
    );
    assert!(
        error.to_string().contains("BatchSwitchWitness"),
        "wrong rejection: {:?}",
        error
    );
}

#[test]
fn test_unknown_admin_numeric_value_is_rejected_by_the_decoder() {
    // A mixed-version peer cannot smuggle an unassigned discriminator through a
    // known enum field: the wire decoder refuses it instead of defaulting to
    // `InvalidAdmin`. The matching panic risk is on the raw-entry path, which
    // the committed-entry tests cover.
    let mut admin = AdminRequest::default();
    let error = admin.merge_from_bytes(&[0x08, 0x7f]).unwrap_err();
    assert!(
        format!("{error:?}").contains("InvalidEnumValue"),
        "unexpected decoder outcome: {:?}",
        error
    );
}

#[test]
fn test_full_rpc_rejects_unclassified_known_admin() {
    // `UpdateGcPeer` exists in this kvproto but has no epoch semantics or apply
    // arm, so it must be classified instead of falling into `unimplemented!()`.
    assert_rejected(false, ProposalPath::Rpc, None, AdminCmdType::UpdateGcPeer);
}

#[test]
fn test_full_local_rejects_unclassified_known_admin() {
    assert_rejected(false, ProposalPath::Local, None, AdminCmdType::UpdateGcPeer);
}

#[test]
fn test_witness_local_cannot_propose_unclassified_known_admin() {
    assert_rejected(true, ProposalPath::Local, None, AdminCmdType::UpdateGcPeer);
}

fn custom_request(data: Vec<u8>) -> RaftCmdRequest {
    let mut request = RaftCmdRequest::default();
    request.mut_custom_request().set_data(data);
    request
}

#[test]
fn test_full_rpc_rejects_unknown_custom_before_raft() {
    assert_rejected(
        false,
        ProposalPath::Rpc,
        Some(custom_request(vec![0x7f, 0])),
        AdminCmdType::InvalidAdmin,
    );
}

#[test]
fn test_full_local_rejects_unknown_custom_before_raft() {
    assert_rejected(
        false,
        ProposalPath::Local,
        Some(custom_request(vec![0x7f, 0])),
        AdminCmdType::InvalidAdmin,
    );
}

#[test]
fn test_witness_local_rejects_unknown_custom_before_raft() {
    assert_rejected(
        true,
        ProposalPath::Local,
        Some(custom_request(vec![0x7f, 0])),
        AdminCmdType::InvalidAdmin,
    );
}

#[test]
fn test_full_rpc_rejects_empty_custom_before_raft() {
    assert_rejected(
        false,
        ProposalPath::Rpc,
        Some(custom_request(vec![])),
        AdminCmdType::InvalidAdmin,
    );
}

fn resolve_lock_with_illegal_tail() -> RaftCmdRequest {
    let mut data = vec![
        CustomRaftLogType::ResolveLock as u8,
        0,
        CustomRaftLogType::Commit as u8,
    ];
    data.extend_from_slice(&1u16.to_le_bytes());
    data.push(b'k');
    data.extend_from_slice(&10u64.to_le_bytes());
    data.push(CustomRaftLogType::EngineMeta as u8);
    custom_request(data)
}

#[test]
fn test_full_local_rejects_invalid_nested_tail_before_raft() {
    assert_rejected(
        false,
        ProposalPath::Local,
        Some(resolve_lock_with_illegal_tail()),
        AdminCmdType::InvalidAdmin,
    );
}

#[test]
fn test_witness_local_rejects_invalid_nested_tail_before_raft() {
    assert_rejected(
        true,
        ProposalPath::Local,
        Some(resolve_lock_with_illegal_tail()),
        AdminCmdType::InvalidAdmin,
    );
}

#[test]
fn test_supported_admin_still_passes_rpc_preflight() {
    let mut fixture = Fixture::new(false);
    let mut request = fixture.request(AdminCmdType::TransferLeader);
    request
        .mut_admin_request()
        .mut_transfer_leader()
        .set_peer(tikv_util::store::new_peer(3, 3));
    let Fixture { fsm, context, .. } = &mut fixture;
    assert!(
        PeerMsgHandler::new(fsm, context)
            .pre_propose_raft_command(&request)
            .unwrap()
            .is_none()
    );
}
