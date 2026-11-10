// Copyright 2026 PingCAP, Inc.

//! Helper panic probes and committed-entry boundary regressions.
//!
//! A committed entry with unknown control semantics must stop preprocessing
//! before side effects and must not reach apply. Defined `Rejected` results
//! retain their existing semantics. Helper probes alone do not establish typed
//! proposal rejection or restart safety; those use separate peer-level tests.

use std::panic::{AssertUnwindSafe, catch_unwind};

use kvproto::{
    raft_cmdpb::{AdminCmdType, CustomRequest, RaftCmdRequest},
    raft_serverpb::PeerState,
};
use protobuf::Message;
use raft_proto::eraftpb::{Entry, EntryType};
use raftstore::store::util::is_supported_admin_cmd;
use tikv_util::thread_group::{GroupProperties, set_properties};

use super::*;
use crate::store::rlog::{CustomRaftLog, validate_custom_log};

/// `CustomRaftLog` header: one type byte plus one reserved byte.
const HEADER_SIZE: usize = 2;

/// The reserved header byte is currently written as zero.
const RESERVED: u8 = 0;

fn custom_log_payload(outer_type: u8, body: &[u8]) -> Vec<u8> {
    let mut data = Vec::with_capacity(HEADER_SIZE + body.len());
    data.push(outer_type);
    data.push(RESERVED);
    data.extend_from_slice(body);
    data
}

/// Encodes one `ResolveLockLogEntry::Commit` sub-entry: key length (u16 LE),
/// key bytes, then the commit ts (u64 LE).
fn resolve_lock_commit_sub_entry(key: &[u8], commit_ts: u64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + 2 + key.len() + 8);
    buf.push(CustomRaftLogType::Commit as u8);
    buf.extend_from_slice(&(key.len() as u16).to_le_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(&commit_ts.to_le_bytes());
    buf
}

#[test]
fn test_batch_switch_witness_admin_cmd_is_rejected_without_panicking() {
    // A Full peer can reach this helper through request epoch validation and
    // proposal checks, so an old/manual PD operator that sends
    // SwitchWitnesses must not be able to panic the Store.
    let supported = catch_unwind(|| is_supported_admin_cmd(AdminCmdType::BatchSwitchWitness));
    assert!(
        !expect_no_panic(
            supported,
            "admin classification must reject BatchSwitchWitness instead of panicking",
        ),
        "BatchSwitchWitness must be classified as unsupported"
    );
}

#[test]
fn test_unknown_custom_log_tag_is_rejected_without_panicking() {
    // 0x7f is not assigned by CustomRaftLogType. A peer that receives such an
    // entry from a newer writer must reject it deterministically.
    let data = custom_log_payload(0x7f, &[]);
    let result = catch_unwind(AssertUnwindSafe(|| validate_custom_log(&data)));
    let rejected = expect_no_panic(
        result,
        "an unknown custom raft log tag must be rejected instead of panicking",
    );
    rejected.expect_err("unknown tag must be rejected");
}

#[test]
fn test_empty_custom_log_header_is_rejected_without_panicking() {
    // Untrusted payloads go through the validator, which must not index the
    // header unconditionally.
    let data: Vec<u8> = Vec::new();
    let result = catch_unwind(AssertUnwindSafe(|| validate_custom_log(&data)));
    let rejected = expect_no_panic(
        result,
        "an empty custom raft log payload must be rejected instead of panicking",
    );
    rejected.expect_err("an empty payload must be rejected");
}

#[test]
fn test_truncated_custom_log_payload_is_rejected_without_panicking() {
    // A `ResolveLock` log whose single `Commit` sub-entry declares a key length
    // that runs past the payload.
    let mut body = Vec::new();
    body.push(CustomRaftLogType::Commit as u8);
    body.extend_from_slice(&16u16.to_le_bytes()); // key_len = 16, but only 3 bytes follow
    body.extend_from_slice(b"abc");
    let data = custom_log_payload(CustomRaftLogType::ResolveLock as u8, &body);
    let result = catch_unwind(AssertUnwindSafe(|| validate_custom_log(&data)));
    let rejected = expect_no_panic(
        result,
        "a truncated custom raft log payload must be rejected instead of panicking",
    );
    rejected.expect_err("a truncated payload must be rejected");
}

#[test]
fn test_resolve_lock_rejects_known_but_illegal_inner_type_before_any_callback() {
    // A legal `Commit` prefix followed by an inner `EngineMeta` (tag 7). The
    // inner tag is a known enum value, so an outer-tag check cannot catch it;
    // the whole payload must be validated before any entry is published.
    let mut body = resolve_lock_commit_sub_entry(b"k1", 42);
    body.push(CustomRaftLogType::EngineMeta as u8); // Known, but illegal here.
    let data = custom_log_payload(CustomRaftLogType::ResolveLock as u8, &body);

    let mut published = 0usize;
    let result = catch_unwind(AssertUnwindSafe(|| {
        let log = CustomRaftLog::new_from_data(&data);
        match validate_custom_log(log.get_raw()) {
            Ok(_) => {
                log.iterate_resolve_lock_entries(|_| published += 1);
                None
            }
            Err(err) => Some(err.to_string()),
        }
    }));
    let rejection = expect_no_panic(
        result,
        "a known-but-illegal inner resolve-lock type must be rejected instead \
         of panicking",
    );
    assert!(
        rejection.is_some() && published == 0,
        "invalid resolve-lock tail: published_callbacks={}, rejection={:?}",
        published,
        rejection,
    );
}

// ---------------------------------------------------------------------------
// Peer-level entry points
// ---------------------------------------------------------------------------

/// Builds a running peer whose local capability is `local_is_witness`.
fn peer_fixture(local_is_witness: bool) -> (Engines, PeerFsm, RaftContext, TempDir) {
    set_properties(Some(GroupProperties::default()));
    let (engines, directory) = new_test_engines();
    let mut region = initial_region(1, 1, 1);
    region.mut_peers()[0].set_is_witness(local_is_witness);
    // Keep a 2F1W shape so the local capability is not the only peer type.
    let mut remote = tikv_util::store::new_peer(2, 2);
    remote.set_is_witness(!local_is_witness);
    region.mut_peers().push(remote);
    region.mut_peers().push(tikv_util::store::new_peer(3, 3));

    let mut batch = rfengine::WriteBatch::new();
    write_peer_state(&mut batch, 1, &region, PeerState::Normal, None);
    if local_is_witness {
        // The generic bootstrap helper creates a Full Shard. W fixtures must
        // start without it and with an explicit durable control cursor.
        engines.kv.remove_shard(region.get_id());
        batch.set_state(
            1,
            region.get_id(),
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
    fsm.peer.raft_group.raft.state = raft::StateRole::Leader;
    fsm.peer.raft_group.raft.leader_id = 1;
    fsm.peer.raft_group.raft.term = RAFT_INIT_LOG_TERM + 1;
    let mut context = new_test_raft_ctx(engines.clone(), None);
    context.global.store.set_id(1);
    context
        .global
        .readers
        .pin()
        .insert(region.get_id(), ReadDelegate::from_peer(&fsm.peer));
    (engines, fsm, context, directory)
}

fn noop_entry(index: u64) -> Entry {
    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryNormal);
    entry.set_term(RAFT_INIT_LOG_TERM + 1);
    entry.set_index(index);
    entry
}

/// A `PRE_PROCESS` custom log carrying `payload` as its raw custom-log bytes.
fn custom_entry(region: &metapb::Region, index: u64, payload: Vec<u8>) -> Entry {
    let mut custom = CustomRequest::default();
    custom.set_data(payload);
    let mut req = RaftCmdRequest::default();
    req.mut_header().set_region_id(region.get_id());
    req.mut_header()
        .set_region_epoch(region.get_region_epoch().clone());
    req.set_custom_request(custom);

    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryNormal);
    entry.set_term(RAFT_INIT_LOG_TERM + 1);
    entry.set_index(index);
    entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    entry.set_data(req.write_to_bytes().unwrap().into());
    entry
}

/// A custom log whose log-type tag is not assigned to any known type.
fn unknown_tag_custom_entry(region: &metapb::Region, index: u64) -> Entry {
    custom_entry(region, index, vec![0x7f, 0])
}

fn queued_apply_indices(context: &RaftContext) -> Vec<u64> {
    context
        .apply_msgs
        .msgs
        .iter()
        .filter_map(|msg| match msg {
            ApplyMsg::Apply { apply, .. } => Some(apply.entries.iter().map(|entry| entry.index)),
            _ => None,
        })
        .flatten()
        .collect()
}

#[test]
fn test_committed_batch_stops_before_unprocessable_entry() {
    // [noop(6), unknown-tag(7), noop(8)]: the already-successful prefix may
    // advance, entry 7 and its suffix must not.
    //
    // Current behaviour is worse than a panic here: `is_engine_meta_log` and
    // `is_txn_file_ref` are raw tag comparisons, so an unknown custom log is
    // neither classified nor rejected -- it is skipped and the cursor still
    // advances to 8. An unprocessable control entry must instead stop at 6.
    let (_engines, mut fsm, mut context, _directory) = peer_fixture(false);
    let bad = unknown_tag_custom_entry(fsm.peer.region(), 7);
    let entries = vec![noop_entry(6), bad, noop_entry(8)];

    let result = catch_unwind(AssertUnwindSafe(|| {
        fsm.peer
            .handle_raft_committed_entries(&mut context, entries, None);
    }));
    expect_no_panic(
        result,
        "an unprocessable committed entry must be rejected instead of panicking",
    );
    assert_eq!(
        (
            fsm.peer.preprocessed_index,
            fsm.peer.last_applying_idx,
            queued_apply_indices(&context)
        ),
        (6, 6, vec![6]),
        "preprocessing and the actual apply queue must stop before index 7"
    );
}

#[test]
fn test_witness_committed_batch_stops_before_unprocessable_entry() {
    let (engines, mut fsm, mut context, _directory) = peer_fixture(true);
    let bad = unknown_tag_custom_entry(fsm.peer.region(), 7);
    let entries = vec![noop_entry(6), bad, noop_entry(8)];

    let result = catch_unwind(AssertUnwindSafe(|| {
        fsm.peer
            .handle_raft_committed_entries(&mut context, entries, None);
    }));
    expect_no_panic(
        result,
        "an unprocessable committed entry must be rejected instead of panicking",
    );
    assert_eq!(
        (
            fsm.peer.preprocessed_index,
            fsm.peer.last_applying_idx,
            queued_apply_indices(&context)
        ),
        (6, 6, vec![6]),
        "W preprocessing and the actual apply queue must stop before index 7"
    );
    assert!(
        engines.kv.get_shard(1).is_none(),
        "rejecting an entry must not create a user Shard"
    );
}

#[test]
fn test_empty_custom_payload_in_committed_entry_does_not_panic() {
    // A committed custom log with an empty payload reaches `is_engine_meta_log`
    // in preprocessing, which indexes `data[0]` unconditionally.
    let (_engines, mut fsm, mut context, _directory) = peer_fixture(false);
    let entry = custom_entry(fsm.peer.region(), 5, Vec::new());

    let result = catch_unwind(AssertUnwindSafe(|| {
        fsm.peer
            .handle_raft_committed_entries(&mut context, vec![entry], None);
    }));
    expect_no_panic(
        result,
        "an empty custom payload in a committed entry must be rejected instead of panicking",
    );
    assert!(
        fsm.peer.preprocessed_index < 5,
        "the rejected entry must not advance the preprocessing cursor"
    );
}

#[test]
fn test_defined_compact_log_is_not_an_uninterpretable_control_entry() {
    // `CompactLog` is understood: it has no epoch effect, actual truncation is
    // driven by the GC tick, and apply answers a defined error result. It must
    // keep flowing instead of blocking the Region like unknown semantics.
    assert!(is_supported_admin_cmd(AdminCmdType::CompactLog));
    let epoch = raftstore::store::util::admin_cmd_epoch_state(AdminCmdType::CompactLog)
        .expect("CompactLog must stay classified");
    assert!(!epoch.check_ver && !epoch.check_conf_ver);
    assert!(!epoch.change_ver && !epoch.change_conf_ver);

    let (_engines, mut fsm, mut context, _directory) = peer_fixture(false);
    let region = fsm.peer.region().clone();
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(region.get_id());
    request
        .mut_header()
        .set_region_epoch(region.get_region_epoch().clone());
    let mut admin = kvproto::raft_cmdpb::AdminRequest::default();
    admin.set_cmd_type(AdminCmdType::CompactLog);
    request.set_admin_request(admin);
    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryNormal);
    entry.set_term(RAFT_INIT_LOG_TERM + 1);
    entry.set_index(6);
    entry.set_context(ProposalContext::CONTROL.to_vec().into());
    entry.set_data(request.write_to_bytes().unwrap().into());

    fsm.peer
        .handle_raft_committed_entries(&mut context, vec![entry], None);
    assert!(
        fsm.peer.blocked_index.is_none(),
        "a defined command must not block the Region"
    );
    assert_eq!(queued_apply_indices(&context), vec![6]);
}

#[test]
fn test_blocked_batch_does_not_queue_an_empty_apply() {
    // The very first committed entry is unprocessable, so the whole batch is
    // withheld. Nothing may be handed to the applier, not even an empty batch.
    let (_engines, mut fsm, mut context, _directory) = peer_fixture(false);
    let bad = unknown_tag_custom_entry(fsm.peer.region(), 6);
    fsm.peer
        .handle_raft_committed_entries(&mut context, vec![bad], None);
    assert_eq!(fsm.peer.blocked_index.map(|(index, _)| index), Some(6));
    assert!(
        context.apply_msgs.msgs.is_empty(),
        "a blocked committed batch must not queue an empty apply message"
    );
    assert_eq!(fsm.peer.last_applying_idx, RAFT_INIT_LOG_INDEX);
}

#[test]
fn test_blocked_control_is_reported_through_the_diagnostic_state() {
    // Operators need to see which committed entry a peer is withholding
    // without reading Store logs or stepping Raft.
    let (_engines, mut fsm, mut context, _directory) = peer_fixture(false);
    let (sender, receiver) = std::sync::mpsc::channel();
    let callback: Box<dyn FnOnce(WitnessE2eRegionState) + Send> =
        Box::new(move |state| sender.send(state).unwrap());
    let before = catch_unwind(AssertUnwindSafe(|| {
        PeerMsgHandler::new(&mut fsm, &mut context).handle_msgs(&mut vec![Box::new(
            PeerMsg::CasualMessage(CasualMessage::WitnessE2eRegionState { callback }),
        )]);
    }));
    expect_no_panic(before, "diagnostics must not panic");
    let state = receiver.try_recv().expect("diagnostics callback");
    assert_eq!(state.schema_version, 2);
    assert_eq!(
        (state.blocked_control_index, state.blocked_control_term),
        (None, None)
    );

    let bad = unknown_tag_custom_entry(fsm.peer.region(), 6);
    fsm.peer
        .handle_raft_committed_entries(&mut context, vec![bad], None);
    let (sender, receiver) = std::sync::mpsc::channel();
    let callback: Box<dyn FnOnce(WitnessE2eRegionState) + Send> =
        Box::new(move |state| sender.send(state).unwrap());
    PeerMsgHandler::new(&mut fsm, &mut context).handle_msgs(&mut vec![Box::new(
        PeerMsg::CasualMessage(CasualMessage::WitnessE2eRegionState { callback }),
    )]);
    let state = receiver.try_recv().expect("diagnostics callback");
    assert_eq!(
        (state.blocked_control_index, state.blocked_control_term),
        (Some(6), Some(RAFT_INIT_LOG_TERM + 1)),
        "the blocked control entry must be visible to operators"
    );
    assert_eq!(
        state.control_applied_index, None,
        "Full peers report no control cursor"
    );
}

#[test]
fn test_duplicated_entry_keeps_existing_rejected_semantics() {
    // `RejectedReason::Duplicated` is a defined result, not poison: it must be
    // skipped without blocking later entries.
    let (_engines, mut fsm, mut context, _directory) = peer_fixture(false);
    fsm.peer.preprocessed_index = 5;
    let entries = vec![noop_entry(5), noop_entry(6)];

    let result = catch_unwind(AssertUnwindSafe(|| {
        fsm.peer
            .handle_raft_committed_entries(&mut context, entries, None);
    }));
    expect_no_panic(result, "a duplicated entry must not panic");
    assert_eq!(
        fsm.peer.preprocessed_index, 6,
        "a duplicated entry must not block the following entry"
    );
}

fn property_entry(region: &metapb::Region, index: u64, version: u64) -> Entry {
    let mut change = kvengine::new_change_set(region.get_id(), version);
    change.set_property_key("unsupported-input-probe".to_owned());
    change.set_property_value(index.to_le_bytes().to_vec());
    let mut builder = CustomBuilder::new();
    builder.set_change_set(&change);
    custom_entry(region, index, builder.build().get_data().to_vec())
}

fn assert_metadata_prefix(local_is_witness: bool) {
    let (engines, mut fsm, mut context, _directory) = peer_fixture(local_is_witness);
    let region = fsm.peer.region().clone();
    let version = region.get_region_epoch().get_version();
    let entries = vec![
        property_entry(&region, 6, version),
        unknown_tag_custom_entry(&region, 7),
        property_entry(&region, 8, version),
    ];
    let result = catch_unwind(AssertUnwindSafe(|| {
        fsm.peer
            .handle_raft_committed_entries(&mut context, entries, None);
    }));
    expect_no_panic(
        result,
        "unknown committed control must block without a panic",
    );
    let prepared: Vec<_> = context
        .apply_msgs
        .msgs
        .iter()
        .filter_map(|msg| match msg {
            ApplyMsg::PrepareChangeSet { cs, .. } => Some(cs.get_sequence()),
            _ => None,
        })
        .collect();
    let expected_prepared = if local_is_witness { vec![] } else { vec![6] };
    let meta = fsm.peer.get_store().shard_meta.as_ref().unwrap();
    assert_eq!(
        (meta.seq, queued_apply_indices(&context), prepared),
        (6, vec![6], expected_prepared),
        "entry 8 must not mutate metadata or schedule preparation before apply sees the error"
    );
    let snapshot = meta.to_change_set();
    assert_eq!(
        kvengine::get_shard_property(
            "unsupported-input-probe",
            snapshot.get_snapshot().get_properties()
        ),
        Some(6u64.to_le_bytes().to_vec()),
    );
    if local_is_witness {
        assert!(engines.kv.get_shard(region.get_id()).is_none());
    }
}

#[test]
fn test_full_unknown_control_blocks_suffix_metadata_and_preparation() {
    assert_metadata_prefix(false);
}

#[test]
fn test_witness_unknown_control_blocks_suffix_metadata_without_data_preparation() {
    assert_metadata_prefix(true);
}

#[test]
fn test_epoch_rejected_change_set_does_not_block_following_entry() {
    for local_is_witness in [false, true] {
        let (_engines, mut fsm, mut context, _directory) = peer_fixture(local_is_witness);
        let before = fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal();
        let region = fsm.peer.region();
        let rejected = property_entry(region, 6, region.get_region_epoch().get_version() + 1);
        fsm.peer
            .handle_raft_committed_entries(&mut context, vec![rejected, noop_entry(7)], None);
        assert_eq!(
            (
                fsm.peer.preprocessed_index,
                fsm.peer.last_applying_idx,
                queued_apply_indices(&context)
            ),
            (7, 7, vec![6, 7]),
            "a defined EpochNotMatch result is not unprocessable control semantics"
        );
        assert_eq!(
            fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal(),
            before
        );
    }
}

fn persist_committed_entries(engines: &Engines, fsm: &mut PeerFsm, entries: &[Entry]) {
    let mut batch = rfengine::WriteBatch::new();
    for entry in entries {
        batch.append_raft_log(fsm.peer_id(), fsm.region_id(), 0, entry);
    }
    let last = entries.last().unwrap();
    let mut state = fsm.peer.get_store().raft_state;
    state.term = last.term;
    state.commit = last.index;
    state.last_index = last.index;
    batch.set_state(
        fsm.peer_id(),
        fsm.region_id(),
        0,
        &rfengine::raft_state_key(fsm.peer.region().get_region_epoch().get_version()),
        &state.marshal(),
    );
    engines.raft.write(batch).unwrap();
    fsm.peer.raft_group.raft.raft_log.append(entries);
    fsm.peer.raft_group.raft.raft_log.committed = last.index;
    fsm.peer.raft_group.raft.raft_log.persisted = last.index;
    fsm.peer.mut_store().raft_state = state;
}

fn apply_result(peer_id: u64, index: u64) -> MsgApplyResult {
    apply_result_at_generation(peer_id, index, 0)
}

fn apply_result_at_generation(peer_id: u64, index: u64, apply_generation: u64) -> MsgApplyResult {
    MsgApplyResult {
        peer_id,
        apply_generation,
        results: Default::default(),
        apply_state: RaftApplyState::new(index, RAFT_INIT_LOG_TERM + 1),
        metrics: Default::default(),
        bucket_stat: None,
        encryption_paused_index: None,
    }
}

fn deliver_apply_result(fsm: &mut PeerFsm, context: &mut RaftContext, result: MsgApplyResult) {
    PeerMsgHandler::new(fsm, context)
        .handle_msgs(&mut vec![Box::new(PeerMsg::ApplyResult(result))]);
}

#[test]
fn test_witness_inflight_successful_prefix_can_persist_after_unknown_control() {
    let (engines, mut fsm, mut context, _directory) = peer_fixture(true);
    let entries = vec![
        noop_entry(6),
        unknown_tag_custom_entry(fsm.peer.region(), 7),
        noop_entry(8),
    ];
    persist_committed_entries(&engines, &mut fsm, &entries);

    // Entry 6 is already in flight when the next batch discovers P=7.
    fsm.peer
        .handle_raft_committed_entries(&mut context, entries[..1].to_vec(), None);
    assert_eq!(queued_apply_indices(&context), vec![6]);
    fsm.peer
        .handle_raft_committed_entries(&mut context, entries[1..].to_vec(), None);
    let peer_id = fsm.peer_id();
    deliver_apply_result(&mut fsm, &mut context, apply_result(peer_id, 6));
    engines
        .raft
        .write(std::mem::take(&mut context.raft_wb))
        .unwrap();
    assert_eq!(
        load_witness_apply_state(&engines.raft, peer_id).unwrap(),
        Some(RaftApplyState::new(6, RAFT_INIT_LOG_TERM + 1))
    );
    assert_eq!(fsm.peer.get_store().applied_index(), 6);
    assert_eq!(
        queued_apply_indices(&context),
        vec![6],
        "P and its suffix must never enter apply"
    );
    assert!(engines.kv.get_shard(fsm.region_id()).is_none());
}

#[test]
fn test_witness_post_apply_rejects_results_crossing_unknown_control() {
    let (engines, mut fsm, mut context, _directory) = peer_fixture(true);
    let entries = vec![
        noop_entry(6),
        unknown_tag_custom_entry(fsm.peer.region(), 7),
        noop_entry(8),
    ];
    persist_committed_entries(&engines, &mut fsm, &entries);
    fsm.peer
        .handle_raft_committed_entries(&mut context, entries, None);
    let peer_id = fsm.peer_id();
    deliver_apply_result(&mut fsm, &mut context, apply_result(peer_id, 6));
    engines
        .raft
        .write(std::mem::take(&mut context.raft_wb))
        .unwrap();

    // A defensive result-side fence is required as well as the dispatch fence.
    // Do not clamp index 8 while retaining its term or other execution effects.
    deliver_apply_result(&mut fsm, &mut context, apply_result(peer_id, 8));
    engines
        .raft
        .write(std::mem::take(&mut context.raft_wb))
        .unwrap();
    assert_eq!(
        load_witness_apply_state(&engines.raft, peer_id).unwrap(),
        Some(RaftApplyState::new(6, RAFT_INIT_LOG_TERM + 1))
    );
    assert_eq!(fsm.peer.raft_group.raft.raft_log.applied, 6);
}

#[test]
fn test_witness_ignores_old_peer_apply_result_before_advancing_prefix() {
    let (engines, mut fsm, mut context, _directory) = peer_fixture(true);
    let entries = vec![
        noop_entry(6),
        unknown_tag_custom_entry(fsm.peer.region(), 7),
    ];
    persist_committed_entries(&engines, &mut fsm, &entries);
    fsm.peer
        .handle_raft_committed_entries(&mut context, entries, None);
    let peer_id = fsm.peer_id();
    // A result from a previous peer incarnation must never move the cursors,
    // even when its own apply state is ahead of the durable control cursor.
    fsm.peer.apply_generation = 2;
    deliver_apply_result(
        &mut fsm,
        &mut context,
        apply_result_at_generation(peer_id, 7, 1),
    );
    assert_eq!(fsm.peer.get_store().applied_index(), RAFT_INIT_LOG_INDEX);
    assert_eq!(
        load_witness_apply_state(&engines.raft, peer_id).unwrap(),
        Some(RaftApplyState::default())
    );
    // The current generation is still allowed to persist the successful prefix.
    deliver_apply_result(
        &mut fsm,
        &mut context,
        apply_result_at_generation(peer_id, 6, 2),
    );
    engines
        .raft
        .write(std::mem::take(&mut context.raft_wb))
        .unwrap();
    assert_eq!(
        load_witness_apply_state(&engines.raft, peer_id).unwrap(),
        Some(RaftApplyState::new(6, RAFT_INIT_LOG_TERM + 1))
    );
}
