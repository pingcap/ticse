// Copyright 2026 PingCAP, Inc.

use std::{collections::BTreeMap, sync::Arc};

use protobuf::Message;
use tikv_util::thread_group::{GroupProperties, mark_shutdown, set_properties};
use txn_types::Key;

use super::*;
use crate::store::{
    Engines, IoWorkerTask, PeerFsm, PersistReady, RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM,
    peer_storage::{
        encode_log_only_snap_data, load_engine_meta, load_last_peer_state, load_last_raft_state,
    },
    peer_worker::validate_prepaid_owner_batch,
    rlog::CustomBuilder,
    tests::{new_test_engines, new_test_engines_with_io_budget},
    witness_drain::{
        DrainLimits, DrainOwnerRecord, DrainReady, DrainSelection, DrainStart, StoreDrainOwner,
    },
    witness_suffix::WitnessSuffixEntries,
};

fn fixture() -> (Engines, PeerFsm, tempfile::TempDir) {
    fixture_with_io_budget(false)
}

fn fixture_with_io_budget(budgeted: bool) -> (Engines, PeerFsm, tempfile::TempDir) {
    set_properties(Some(GroupProperties::default()));
    let mut base_region = super::super::initial_region(1, 1, 1);
    base_region.mut_peers()[0].set_is_witness(true);
    base_region
        .mut_peers()
        .push(tikv_util::store::new_peer(2, 2));
    base_region
        .mut_peers()
        .push(tikv_util::store::new_peer(3, 3));
    let (engines, directory) = if budgeted {
        new_test_engines_with_io_budget(&base_region)
    } else {
        new_test_engines()
    };
    engines.kv.remove_shard(1);
    let region = base_region;
    let mut batch = WriteBatch::new();
    write_peer_state(&mut batch, 1, &region, PeerState::Normal, None);
    batch.set_state(
        1,
        1,
        0,
        rfengine::WITNESS_APPLY_STATE_KEY,
        &RaftApplyState::new(RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM).marshal(),
    );
    let mut metadata = load_engine_meta(&engines.raft, 1, 1).unwrap();
    // A tiny split entry can duplicate a much larger metadata image into every
    // child. Charging only its payload must not pass this test.
    metadata.set_property("admission-padding", &vec![b'x'; 64 * 1024]);
    write_engine_meta(&mut batch, 1, &metadata);
    engines.raft.write(batch).unwrap();
    let fsm = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    (engines, fsm, directory)
}

fn project(
    fsm: &mut PeerFsm,
    engines: &Engines,
    entries: &[Entry],
) -> Result<WitnessMetadataProjection> {
    // This fixture has no Ready IO queue; every prior engine.write was synchronous.
    let admission = WitnessMetadataAdmission::default();
    let frontier = admission.capture(|_| {});
    project_witness_metadata(
        &PreprocessRef::from_peer(&mut fsm.peer),
        &engines.raft,
        &Config::default(),
        &std::collections::HashSet::new(),
        &frontier,
        entries,
    )
}

fn split_entry(region: &metapb::Region) -> Entry {
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(region.get_id());
    request
        .mut_header()
        .set_region_epoch(region.get_region_epoch().clone());
    request
        .mut_admin_request()
        .set_cmd_type(AdminCmdType::BatchSplit);
    for (offset, key) in [b'f', b'm', b't'].iter().enumerate() {
        let id = 10 + offset as u64;
        let mut split = kvproto::raft_cmdpb::SplitRequest::default();
        split.set_split_key(Key::from_raw(&[*key]).into_encoded());
        split.set_new_region_id(id);
        split.set_new_peer_ids(vec![id, id + 100, id + 200]);
        request
            .mut_admin_request()
            .mut_splits()
            .mut_requests()
            .push(split);
    }
    let mut entry = Entry::default();
    entry.set_index(6);
    entry.set_term(6);
    entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    entry.set_data(request.write_to_bytes().unwrap().into());
    entry
}

fn metadata_entry(change: &kvenginepb::ChangeSet, index: u64) -> Entry {
    let mut builder = CustomBuilder::new();
    builder.set_change_set(change);
    let mut request = RaftCmdRequest::default();
    request.set_custom_request(builder.build());
    let mut entry = Entry::default();
    entry.set_index(index);
    entry.set_term(6);
    entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    entry.set_data(request.write_to_bytes().unwrap().into());
    entry
}

fn stage_local_recovery_suffix(engines: &Engines, fsm: &mut PeerFsm, entries: &[Entry]) {
    let region = fsm.peer.region().clone();
    let metadata = fsm.peer.get_store().shard_meta.as_ref().unwrap();
    let mut state = fsm.peer.get_store().raft_state;
    let mut batch = WriteBatch::new();
    for entry in entries {
        batch.append_raft_log(1, 1, 0, entry);
    }
    if let Some(last) = entries.last() {
        state.last_index = last.index;
        state.term = last.term;
    }
    write_raft_state(&mut batch, 1, metadata, &state);
    engines.raft.write(batch).unwrap();
    *fsm = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
}

fn local_recovery_quote(engines: &Engines, fsm: &mut PeerFsm) -> Result<DrainOwnerRecord> {
    let request = super::super::witness_suffix::WitnessSuffixRequest::capture_recovery(
        &fsm.peer,
        super::super::witness_suffix::MAX_WITNESS_SUFFIX_ENTRIES,
        super::super::witness_suffix::MAX_WITNESS_SUFFIX_ENCODED_BYTES,
    )
    .unwrap();
    let suffix = request
        .clone()
        .fetch(&engines.raft)
        .into_entries_if_identity_current(&request, &fsm.peer)
        .unwrap();
    let admission = WitnessMetadataAdmission::default();
    let frontier = admission.capture(|_| {});
    let config = Config {
        store_capability: super::super::StoreCapability::LogOnly,
        ..Default::default()
    };
    project_witness_local_recovery(
        fsm,
        &engines.raft,
        &config,
        &std::collections::HashSet::new(),
        &frontier,
        suffix,
    )
}

#[test]
fn test_local_recovery_rejects_unpriced_store_topology_without_mutation() {
    let (engines, mut fsm, _directory) = fixture_with_io_budget(true);
    let split = split_entry(fsm.peer.region());
    stage_local_recovery_suffix(&engines, &mut fsm, &[split]);
    let before = durable_states(&engines.raft);
    let error = local_recovery_quote(&engines, &mut fsm).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("quoted Store topology completion"),
        "unexpected local admission rejection: {}",
        error
    );
    assert_eq!(durable_states(&engines.raft), before);
    mark_shutdown();
}

#[test]
fn test_local_recovery_rejects_preprocessed_topology_after_restart() {
    let (engines, mut fsm, _directory) = fixture();
    let region = fsm.peer.region().clone();
    let split = split_entry(&region);
    stage_local_recovery_suffix(&engines, &mut fsm, &[split]);
    let mut state = fsm.peer.get_store().raft_state;
    state.commit = 6;
    state.last_preprocessed_index = 6;
    let mut batch = WriteBatch::new();
    write_raft_state(
        &mut batch,
        1,
        fsm.peer.get_store().shard_meta.as_ref().unwrap(),
        &state,
    );
    engines.raft.write(batch).unwrap();
    fsm = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();

    // An empty suffix after preprocessing must not hide the older Store
    // callback. Recovery reads from apply and refuses unquoted topology IO.
    let before = durable_states(&engines.raft);
    let error = local_recovery_quote(&engines, &mut fsm).unwrap_err();
    assert!(error.to_string().contains("local recovery control backlog"));
    assert_eq!(durable_states(&engines.raft), before);
    mark_shutdown();
}

#[test]
fn test_local_recovery_quote_covers_empty_and_uncommitted_suffix_without_mutation() {
    let (engines, mut fsm, _directory) = fixture_with_io_budget(true);
    let empty = local_recovery_quote(&engines, &mut fsm).unwrap();
    assert!(empty.is_recovery_only());
    assert_eq!(empty.limits().business_bytes, 0);
    assert_eq!(empty.limits().full_control_entries, 0);
    assert_eq!(empty.limits().io.log_entries, 32);
    assert!(empty.limits().io.ready_batches > 128);
    let mut business = Entry::default();
    business.set_index(6);
    business.set_term(6);
    business.set_data(vec![b'x'; 4096].into());
    stage_local_recovery_suffix(&engines, &mut fsm, &[business]);
    let before = durable_states(&engines.raft);
    let metadata = fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal();
    let term = fsm.peer.term();
    let candidate = local_recovery_quote(&engines, &mut fsm).unwrap();
    assert!(candidate.limits().io.ready_batches > empty.limits().io.ready_batches);
    // Retained business is already on disk. The quote admits only new no-ops,
    // not another payload window or a fabricated Full flush allowance.
    assert_eq!(candidate.limits().io.log_entries, 32);
    assert_eq!(
        candidate.limits().io.ready_batches,
        candidate.limits().recovery_io.ready_batches
    );
    assert_eq!(fsm.peer.term(), term);
    assert_eq!(
        fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal(),
        metadata
    );
    assert_eq!(durable_states(&engines.raft), before);
    mark_shutdown();
}

#[test]
fn test_local_recovery_quote_preserves_intermediate_metadata_peak() {
    let mut quotes = Vec::new();
    for padding in [32, 512 * 1024] {
        let (engines, mut fsm, _directory) = fixture_with_io_budget(true);
        let mut grow = kvengine::new_change_set(1, 1);
        grow.set_property_key("recovery-peak".to_owned());
        grow.set_property_value(vec![b'x'; padding]);
        let mut shrink = kvengine::new_change_set(1, 1);
        shrink.set_property_key("recovery-peak".to_owned());
        let entries = [metadata_entry(&grow, 6), metadata_entry(&shrink, 7)];
        stage_local_recovery_suffix(&engines, &mut fsm, &entries);
        let before = durable_states(&engines.raft);
        let final_projection = project(&mut fsm, &engines, &entries).unwrap();
        let candidate = local_recovery_quote(&engines, &mut fsm).unwrap();
        let mut final_metadata = final_projection.metadata().to_change_set();
        canonicalize_metadata(&mut final_metadata).unwrap();
        quotes.push((
            candidate.limits().io.uncompressed_bytes,
            final_metadata.write_to_bytes().unwrap(),
        ));
        assert_eq!(durable_states(&engines.raft), before);
        mark_shutdown();
    }
    assert!(
        quotes[0].1 == quotes[1].1,
        "canonical final metadata differs"
    );
    assert!(quotes[1].0 > quotes[0].0 + (512 * 1024 - 32) * 64);
}

#[test]
fn test_local_and_full_quotes_cover_late_acks_of_larger_existing_roots() {
    let (engines, mut fsm, _directory) = fixture_with_io_budget(true);
    // Today's small checkpoint follows all eight old snapshot generations.
    // Keep its Raft, preprocessing and control frontiers consistent with it.
    let region = fsm.peer.region().clone();
    let entries: Vec<_> = (6..=20)
        .map(|index| {
            let mut entry = Entry::default();
            entry.set_index(index);
            entry.set_term(RAFT_INIT_LOG_TERM);
            entry
        })
        .collect();
    stage_local_recovery_suffix(&engines, &mut fsm, &entries);
    let mut metadata = fsm
        .peer
        .get_store()
        .shard_meta
        .as_ref()
        .unwrap()
        .detached_clone();
    metadata.seq = 20;
    metadata.data_sequence = 20;
    let mut state = fsm.peer.get_store().raft_state;
    state.commit = 20;
    state.last_preprocessed_index = 20;
    let mut checkpoint = WriteBatch::new();
    write_engine_meta(&mut checkpoint, 1, &metadata);
    write_raft_state(&mut checkpoint, 1, &metadata, &state);
    checkpoint.set_state(
        1,
        1,
        0,
        rfengine::WITNESS_APPLY_STATE_KEY,
        &RaftApplyState::new(20, RAFT_INIT_LOG_TERM).marshal(),
    );
    engines.raft.write(checkpoint).unwrap();
    fsm = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    let mut noop = Entry::default();
    noop.set_index(21);
    noop.set_term(fsm.peer.term());
    let (message, _) = pre_step_message(&fsm, 20, noop);
    let full_quote = |fsm: &mut PeerFsm| {
        let admission = WitnessMetadataAdmission::default();
        let frontier = admission.capture(|_| {});
        project_witness_pre_step_message(
            &mut fsm.peer,
            &engines.raft,
            &Config::default(),
            &std::collections::HashSet::new(),
            &frontier,
            WitnessSuffixEntries {
                base_index: 20,
                base_term: RAFT_INIT_LOG_TERM,
                entries: vec![],
                encoded_bytes: 0,
            },
            &message,
        )
        .unwrap()
        .into_candidate()
    };
    let before_roots = full_quote(&mut fsm);
    let mut old_metadata = fsm
        .peer
        .get_store()
        .shard_meta
        .as_ref()
        .unwrap()
        .detached_clone();
    old_metadata.set_property("older-root-padding", &vec![b'x'; 1024 * 1024]);
    for index in 1..=8 {
        let mut snapshot = old_metadata.to_change_set();
        snapshot.set_sequence(index);
        snapshot.mut_snapshot().set_data_sequence(index);
        super::super::file_refs::pin_recovery_snapshot(&engines.raft, 1, 2, index, &snapshot)
            .unwrap();
    }
    let before = durable_states(&engines.raft);
    let corrected_full = full_quote(&mut fsm);
    let corrected_local = local_recovery_quote(&engines, &mut fsm).unwrap();
    let mut actual_ack_bytes = 0;
    for index in 1..=8 {
        let mut batch = WriteBatch::new();
        assert!(
            super::super::file_refs::plan_recovery_snapshot_release(
                &engines.raft,
                &mut batch,
                1,
                2,
                index
            )
            .unwrap()
        );
        batch.set_state(
            1,
            1,
            0,
            rfengine::WITNESS_APPLY_STATE_KEY,
            &RaftApplyState::new(20, RAFT_INIT_LOG_TERM).marshal(),
        );
        actual_ack_bytes += engines
            .raft
            .owner_io_footprint(&batch)
            .unwrap()
            .uncompressed_bytes;
    }
    // Pricing only today's small ShardMeta cannot even cover the old ACK
    // rewrites, before counting elections, repair or any new snapshot pins.
    assert!(actual_ack_bytes > before_roots.limits().io.uncompressed_bytes);
    assert!(corrected_full.limits().io.uncompressed_bytes > actual_ack_bytes);
    assert!(corrected_local.limits().io.uncompressed_bytes > actual_ack_bytes);
    assert_eq!(durable_states(&engines.raft), before);
    mark_shutdown();
}

#[test]
fn test_local_recovery_quote_includes_already_preprocessed_cursor_backlog() {
    let (engines, mut fsm, _directory) = fixture_with_io_budget(true);
    let region = fsm.peer.region().clone();
    let entries: Vec<_> = (6..=10)
        .map(|index| {
            let mut entry = Entry::default();
            entry.set_index(index);
            entry.set_term(6);
            entry
        })
        .collect();
    stage_local_recovery_suffix(&engines, &mut fsm, &entries);
    let mut state = fsm.peer.get_store().raft_state;
    state.commit = 10;
    state.last_preprocessed_index = 10;
    let mut batch = WriteBatch::new();
    write_raft_state(
        &mut batch,
        1,
        fsm.peer.get_store().shard_meta.as_ref().unwrap(),
        &state,
    );
    engines.raft.write(batch).unwrap();
    fsm = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    let lagging = local_recovery_quote(&engines, &mut fsm).unwrap();
    let mut batch = WriteBatch::new();
    batch.set_state(
        1,
        1,
        0,
        rfengine::WITNESS_APPLY_STATE_KEY,
        &RaftApplyState::new(10, 6).marshal(),
    );
    engines.raft.write(batch).unwrap();
    fsm = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    let caught_up = local_recovery_quote(&engines, &mut fsm).unwrap();
    assert_eq!(
        lagging.limits().io.ready_batches,
        caught_up.limits().io.ready_batches + 10
    );
    assert!(lagging.limits().io.uncompressed_bytes > caught_up.limits().io.uncompressed_bytes);
    mark_shutdown();
}

#[test]
fn test_witness_metadata_rejects_malformed_or_unknown_proposal_context() {
    let (engines, mut fsm, _directory) = fixture_with_io_budget(true);
    let before = durable_states(&engines.raft);
    for context in [vec![0, 0], vec![0x80]] {
        let mut entry = Entry::default();
        entry.set_index(6);
        entry.set_term(6);
        entry.set_context(context.into());
        project(&mut fsm, &engines, &[entry]).unwrap_err();
        assert_eq!(durable_states(&engines.raft), before);
    }
    mark_shutdown();
}

fn pre_step_message(fsm: &PeerFsm, source_index: u64, entry: Entry) -> (RaftMessage, uuid::Uuid) {
    let plan_id = uuid::Uuid::new_v4();
    let mut plan = kvproto::raft_serverpb::WitnessDrainPlan::default();
    plan.set_format_version(super::super::witness_drain_plan::WITNESS_DRAIN_PLAN_FORMAT_VERSION);
    plan.set_plan_id(plan_id.as_bytes().to_vec());
    plan.set_source_applied_index(source_index);
    plan.set_source_commit_index(source_index);
    plan.set_source_last_index(source_index);
    plan.set_flush_ledger_incarnation(1);
    plan.set_flush_ledger_revision(1);
    plan.set_writable_generation(1);
    plan.set_writable_write_sequence(1);
    plan.set_flush_change_sets(1);
    plan.set_flush_change_set_bytes(1024);
    plan.set_flush_l0_files(1);
    plan.set_max_flush_change_set_bytes(1024);
    let mut pressure = kvproto::raft_serverpb::WitnessLogPressure::default();
    pressure.set_session_id(uuid::Uuid::new_v4().as_bytes().to_vec());
    pressure.set_request_id(1);
    pressure.set_drain_plan(plan);

    let store = fsm.peer.get_store();
    let mut raft = eraftpb::Message::default();
    raft.set_msg_type(eraftpb::MessageType::MsgAppend);
    raft.set_from(2);
    raft.set_to(1);
    raft.set_term(fsm.peer.term());
    raft.set_index(store.last_index());
    raft.set_log_term(store.last_term());
    raft.set_commit(entry.get_index());
    raft.set_entries(vec![entry].into());
    let mut message = RaftMessage::default();
    message.set_region_id(fsm.peer.region_id);
    message.set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    message.set_from_peer(fsm.peer.region().get_peers()[1].clone());
    message.set_to_peer(fsm.peer.peer.clone());
    message.set_message(raft);
    message.set_witness_log_pressure(pressure);
    (message, plan_id)
}

#[test]
fn test_witness_pre_step_prices_append_and_heartbeat_and_rejects_future_business() {
    let (engines, mut fsm, _directory) = fixture_with_io_budget(true);
    let before = durable_states(&engines.raft);
    let base_index = fsm.peer.get_store().last_index();
    let base_term = fsm.peer.get_store().last_term();
    let mut control = Entry::default();
    control.set_index(base_index + 1);
    control.set_term(fsm.peer.term());
    let (message, plan_id) = pre_step_message(&fsm, base_index, control);
    let admission = WitnessMetadataAdmission::default();
    let frontier = admission.capture(|_| {});
    let projection = project_witness_pre_step_message(
        &mut fsm.peer,
        &engines.raft,
        &Config::default(),
        &std::collections::HashSet::new(),
        &frontier,
        WitnessSuffixEntries {
            base_index,
            base_term,
            entries: vec![],
            encoded_bytes: 0,
        },
        &message,
    )
    .unwrap();
    assert_eq!(projection.plan_id(), plan_id);
    assert!(!projection.owner_id().is_nil());
    let candidate = projection.into_candidate();
    assert_eq!(candidate.region_id(), 1);
    assert_eq!(candidate.peer_id(), 1);
    assert!(candidate.limits().io.log_entries > 0);
    assert!(candidate.limits().io.ready_batches > 1);
    assert_eq!(durable_states(&engines.raft), before);

    // Full publishes the plan only after W has acknowledged the sealed source.
    // The next ordinary Raft packet is therefore a Heartbeat, not necessarily
    // another Append. Future flush entries keep the total owner log bound
    // nonzero even though this triggering packet carries no entries.
    let mut heartbeat_control = Entry::default();
    heartbeat_control.set_index(base_index + 1);
    heartbeat_control.set_term(fsm.peer.term());
    let (mut heartbeat, heartbeat_plan_id) = pre_step_message(&fsm, base_index, heartbeat_control);
    heartbeat
        .mut_message()
        .set_msg_type(eraftpb::MessageType::MsgHeartbeat);
    heartbeat.mut_message().clear_entries();
    heartbeat.mut_message().set_index(0);
    heartbeat.mut_message().set_log_term(0);
    heartbeat.mut_message().set_commit(base_index);
    let heartbeat_projection = project_witness_pre_step_message(
        &mut fsm.peer,
        &engines.raft,
        &Config::default(),
        &std::collections::HashSet::new(),
        &frontier,
        WitnessSuffixEntries {
            base_index,
            base_term,
            entries: vec![],
            encoded_bytes: 0,
        },
        &heartbeat,
    )
    .unwrap();
    assert_eq!(heartbeat_projection.plan_id(), heartbeat_plan_id);
    assert!(
        heartbeat_projection
            .into_candidate()
            .limits()
            .io
            .log_entries
            > 0
    );
    assert_eq!(durable_states(&engines.raft), before);

    let mut business = Entry::default();
    business.set_index(base_index + 1);
    business.set_term(fsm.peer.term());
    business.set_data(vec![1].into());
    let (message, _) = pre_step_message(&fsm, base_index, business);
    project_witness_pre_step_message(
        &mut fsm.peer,
        &engines.raft,
        &Config::default(),
        &std::collections::HashSet::new(),
        &frontier,
        WitnessSuffixEntries {
            base_index,
            base_term,
            entries: vec![],
            encoded_bytes: 0,
        },
        &message,
    )
    .unwrap_err();

    let mut control = Entry::default();
    control.set_index(base_index + 1);
    control.set_term(fsm.peer.term());
    let (message, _) = pre_step_message(&fsm, base_index + 1, control);
    project_witness_pre_step_message(
        &mut fsm.peer,
        &engines.raft,
        &Config::default(),
        &std::collections::HashSet::new(),
        &frontier,
        WitnessSuffixEntries {
            base_index,
            base_term,
            entries: vec![],
            encoded_bytes: 0,
        },
        &message,
    )
    .unwrap_err();
    assert_eq!(durable_states(&engines.raft), before);
    mark_shutdown();
}

fn online(engines: &Engines, fsm: &mut PeerFsm, entries: &[Entry]) -> WriteBatch {
    online_with_pending(engines, fsm, entries, &WriteBatch::new())
}

fn online_with_pending(
    engines: &Engines,
    fsm: &mut PeerFsm,
    entries: &[Entry],
    pending: &WriteBatch,
) -> WriteBatch {
    let router = crate::RaftRouter::new(
        crate::raft_router_peer_channel(0).0,
        tikv_util::mpsc::unbounded().0,
    );
    let mut batch = WriteBatch::new();
    pending.copy_states_to(&mut batch);
    let mut messages = ApplyMsgs::default();
    let mut remove_dependents = vec![];
    let mut destroying = Default::default();
    let config = Config::default();
    let mut context = PreprocessContext {
        store_id: 1,
        raft: &engines.raft,
        raft_wb: &mut batch,
        dfs_file_adoptions: None,
        remove_dependents: &mut remove_dependents,
        apply_msgs: &mut messages,
        cfg: &config,
        destroying: &mut destroying,
        scene: PreprocessScene::Online {
            kv: &engines.kv,
            router: &router,
            add_dependents: None,
        },
    };
    for entry in entries {
        let result =
            PreprocessRef::from_peer(&mut fsm.peer).preprocess_committed_entry(&mut context, entry);
        assert!(matches!(result, super::super::peer::PreprocessResult::Ok));
    }
    batch
}

fn states(batch: &WriteBatch) -> BTreeMap<(u64, Vec<u8>), Vec<u8>> {
    let mut result = BTreeMap::new();
    for peer_id in batch.get_region_peer_map().into_values() {
        batch.iterate_peer_states(peer_id, |key, value| {
            result.insert((peer_id, key.to_vec()), value.to_vec());
        });
    }
    result
}

fn durable_states(raft: &RfEngine) -> BTreeMap<(u64, Vec<u8>), Vec<u8>> {
    let mut result = BTreeMap::new();
    raft.iterate_all_states(false, |peer_id, _, key, value| {
        result.insert((peer_id, key.to_vec()), value.to_vec());
        true
    });
    result
}

#[test]
fn test_witness_admission_split_matches_online_without_publishing_children() {
    let (engines, mut fsm, _directory) = fixture();
    let entry = split_entry(fsm.peer.region());
    let before = durable_states(&engines.raft);
    let region = fsm.peer.region().clone();
    let metadata = fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal();
    let cursor = fsm.peer.preprocessed_index;
    let projection = project(&mut fsm, &engines, std::slice::from_ref(&entry)).unwrap();
    assert_eq!(durable_states(&engines.raft), before);
    assert_eq!(fsm.peer.region(), &region);
    assert_eq!(fsm.peer.preprocessed_index, cursor);
    assert_eq!(
        fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal(),
        metadata
    );
    assert!(!engines.raft.has_dependents(region.get_id()));
    assert!(engines.kv.get_shard(region.get_id()).is_none());
    // Store peer zero, the original peer, and every actual child are included.
    assert_eq!(projection.batch().len(), 5);
    assert!(projection.batch().estimated_size() > entry.data.len() * 100);
    for child in [10, 11, 12] {
        assert!(
            projection
                .batch()
                .get_state(child, rfengine::WITNESS_APPLY_STATE_KEY)
                .is_some()
        );
    }
    assert_eq!(projection.preprocessed_index(), entry.index);
    let actual = online(&engines, &mut fsm, std::slice::from_ref(&entry));
    assert_eq!(states(projection.batch()), states(&actual));
    assert_eq!(projection.batch().estimated_size(), actual.estimated_size());
    assert!(engines.raft.has_dependents(region.get_id()));
    assert_eq!(
        fsm.peer.get_store().get_preprocessed_region(),
        projection.region()
    );
    mark_shutdown();
}

#[test]
fn test_witness_admission_failure_after_split_keeps_all_live_state_unchanged() {
    let (engines, mut fsm, _directory) = fixture();
    let entry = split_entry(fsm.peer.region());
    let before = durable_states(&engines.raft);
    let mut malformed = Entry::default();
    malformed.set_index(7);
    malformed.set_term(6);
    malformed.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    malformed.set_data(vec![0xff].into());
    project(&mut fsm, &engines, &[entry, malformed])
        .expect_err("malformed metadata must fail admission");
    assert_eq!(durable_states(&engines.raft), before);
    assert_eq!(fsm.peer.preprocessed_index, 0);
    assert!(fsm.peer.get_store().preprocessed_region.is_none());
    assert!(!engines.raft.has_dependents(1));
    let mut gap = Entry::default();
    gap.set_index(7);
    gap.set_term(6);
    project(&mut fsm, &engines, &[gap]).expect_err("a plan must contain the missing prefix");
    mark_shutdown();
}

#[test]
fn test_witness_admission_multiple_metadata_entries_use_the_same_overlay() {
    let (engines, mut fsm, _directory) = fixture();
    let mut first = kvengine::new_change_set(1, 1);
    first.set_property_key("admission-first".to_owned());
    first.set_property_value(vec![b'a'; 4096]);
    let mut second = kvengine::new_change_set(1, 1);
    second.set_property_key("admission-second".to_owned());
    second.set_property_value(vec![b'b'; 8192]);
    let entries = [metadata_entry(&first, 6), metadata_entry(&second, 7)];
    let projection = project(&mut fsm, &engines, &entries).unwrap();
    assert_eq!(
        projection
            .metadata()
            .get_property("admission-first")
            .unwrap()
            .as_ref(),
        first.get_property_value()
    );
    assert_eq!(
        projection
            .metadata()
            .get_property("admission-second")
            .unwrap()
            .as_ref(),
        second.get_property_value()
    );
    let actual = online(&engines, &mut fsm, &entries);
    assert_eq!(states(projection.batch()), states(&actual));
    assert_eq!(projection.batch().estimated_size(), actual.estimated_size());
    mark_shutdown();
}

#[test]
fn test_witness_admission_snapshot_charges_historical_state_tombstones() {
    let (engines, mut fsm, _directory) = fixture();
    let metadata = fsm.peer.get_store().shard_meta.as_ref().unwrap();
    let mut snapshot = eraftpb::Snapshot::default();
    snapshot.set_data(encode_log_only_snap_data(
        fsm.peer.region(),
        &metadata.to_change_set(),
    ));
    snapshot.mut_metadata().set_index(5);
    snapshot.mut_metadata().set_term(5);
    // The fixture has no async Ready queue; every preceding write is synchronous.
    let admission = WitnessMetadataAdmission::default();
    let frontier = admission.capture(|_| {});
    let baseline = project_witness_snapshot(
        &PreprocessRef::from_peer(&mut fsm.peer),
        &engines.raft,
        &Config::default(),
        &frontier,
        &snapshot,
    )
    .unwrap();
    drop(frontier);
    let mut history = WriteBatch::new();
    for version in 2..34 {
        history.set_state(1, 1, 0, &rfengine::raft_state_key(version), &[0; 40]);
    }
    engines.raft.write(history).unwrap();
    let before = durable_states(&engines.raft);
    let pending_key = rfengine::raft_state_key(1000);
    let mut pending = WriteBatch::new();
    pending.set_state(1, 1, 0, &pending_key, &[0; 40]);
    // This queued Ready has not reached engine.apply, much less persistence.
    // Its historical key is part of the locked capture, not the engine scan.
    let frontier = admission.capture(|overlay| pending.copy_states_to(overlay));
    let projection = project_witness_snapshot(
        &PreprocessRef::from_peer(&mut fsm.peer),
        &engines.raft,
        &Config::default(),
        &frontier,
        &snapshot,
    )
    .unwrap();
    assert_eq!(durable_states(&engines.raft), before);
    for version in 2..34 {
        assert_eq!(
            projection
                .batch()
                .get_state(1, &rfengine::raft_state_key(version)),
            Some(&[][..])
        );
    }
    assert_eq!(
        projection.batch().estimated_size() - baseline.batch().estimated_size(),
        32 * (6 + rfengine::raft_state_key(2).len()) + 6 + pending_key.len()
    );
    assert_eq!(engines.raft.get_state(1, &pending_key), None);
    assert_eq!(projection.batch().get_state(1, &pending_key), Some(&[][..]));
    // ShardMeta properties are a map; serialization order is not semantic.
    let property_map = |metadata: &ShardMeta| {
        let properties = metadata.get_properties_pb();
        properties
            .get_keys()
            .iter()
            .cloned()
            .zip(properties.get_values().iter().cloned())
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(
        property_map(projection.metadata()),
        property_map(baseline.metadata())
    );
    assert_eq!(projection.region(), baseline.region());
    assert_eq!(projection.metadata().seq, baseline.metadata().seq);
    assert_eq!(
        projection.metadata().data_sequence,
        baseline.metadata().data_sequence
    );
    let mut projected = projection.metadata().to_change_set();
    let mut expected = baseline.metadata().to_change_set();
    projected.mut_snapshot().clear_properties();
    expected.mut_snapshot().clear_properties();
    assert_eq!(projected, expected);
    assert_eq!(fsm.peer.get_store().truncated_index(), RAFT_INIT_LOG_INDEX);
    mark_shutdown();
}

#[test]
fn test_witness_keeps_encryption_metadata_opaque_through_restore_and_restart() {
    let (engines, mut fsm, _directory) = fixture();
    let opaque = b"opaque-not-a-valid-encryption-meta";
    let mut change = kvengine::new_change_set(1, 1);
    change.set_property_key(kvengine::ENCRYPTION_META_KEY.to_owned());
    change.set_property_value(opaque.to_vec());
    let entry = metadata_entry(&change, 6);
    let projection = project(&mut fsm, &engines, std::slice::from_ref(&entry)).unwrap();
    assert_eq!(
        projection
            .metadata()
            .get_property(kvengine::ENCRYPTION_META_KEY)
            .unwrap()
            .as_ref(),
        opaque
    );
    let mut batch = online(&engines, &mut fsm, std::slice::from_ref(&entry));
    batch.append_raft_log(1, 1, 0, &entry);
    assert!(matches!(
        fsm.peer.encryption_state,
        EncryptionState::Disabled
    ));
    engines.raft.write(batch).unwrap();
    let mut restore = kvengine::new_change_set(1, 1);
    restore.set_restore_shard(
        fsm.peer
            .get_store()
            .shard_meta
            .as_ref()
            .unwrap()
            .to_change_set()
            .take_snapshot(),
    );
    restore
        .mut_restore_shard()
        .mut_schema_meta()
        .set_restore_version(1);
    let entry = metadata_entry(&restore, 7);
    let mut batch = online(&engines, &mut fsm, std::slice::from_ref(&entry));
    batch.append_raft_log(1, 1, 0, &entry);
    assert!(matches!(
        fsm.peer.encryption_state,
        EncryptionState::Disabled
    ));
    let store = fsm.peer.get_store();
    let mut raft_state = store.raft_state;
    raft_state.last_preprocessed_index = 7;
    raft_state.last_index = 7;
    raft_state.commit = 7;
    raft_state.term = 6;
    batch.set_state(
        1,
        1,
        0,
        rfengine::WITNESS_APPLY_STATE_KEY,
        &RaftApplyState::new(7, 6).marshal(),
    );
    // Reopen only after both metadata and its Raft/control progress are durable.
    // Key resolution must remain absent on this ordinary restart path.
    write_raft_state(
        &mut batch,
        1,
        store.shard_meta.as_ref().unwrap(),
        &raft_state,
    );
    engines.raft.write(batch).unwrap();
    let region = load_last_peer_state(&engines.raft, 1)
        .unwrap()
        .take_region();
    assert_eq!(region.get_region_epoch().get_version(), 2);
    assert_eq!(
        load_last_raft_state(&engines.raft, 1)
            .unwrap()
            .last_preprocessed_index,
        7
    );
    let restarted = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    assert!(matches!(
        restarted.peer.encryption_state,
        EncryptionState::Disabled
    ));
    assert_eq!(
        restarted
            .peer
            .get_store()
            .shard_meta
            .as_ref()
            .unwrap()
            .get_property(kvengine::ENCRYPTION_META_KEY)
            .unwrap()
            .as_ref(),
        opaque
    );
    assert!(engines.kv.get_shard(1).is_none());
    mark_shutdown();
}

#[test]
fn test_witness_admission_reads_pending_metadata_before_engine_apply() {
    let (engines, mut fsm, _directory) = fixture();
    let mut first = kvengine::new_change_set(1, 1);
    first.set_property_key("pending-first".to_owned());
    first.set_property_value(vec![b'a'; 4096]);
    let pending = online(&engines, &mut fsm, &[metadata_entry(&first, 6)]);
    let before = durable_states(&engines.raft);
    let pending_before = states(&pending);
    let mut second = kvengine::new_change_set(1, 1);
    second.set_property_key("pending-second".to_owned());
    second.set_property_value(vec![b'b'; 4096]);
    let entries = [metadata_entry(&second, 7)];
    let admission = WitnessMetadataAdmission::default();
    let frontier = admission.capture(|overlay| pending.copy_states_to(overlay));
    let projection = project_witness_metadata(
        &PreprocessRef::from_peer(&mut fsm.peer),
        &engines.raft,
        &Config::default(),
        &std::collections::HashSet::new(),
        &frontier,
        &entries,
    )
    .unwrap();
    assert_eq!(durable_states(&engines.raft), before);
    assert_eq!(states(&pending), pending_before);
    assert_eq!(fsm.peer.preprocessed_index, 6);
    let actual = online_with_pending(&engines, &mut fsm, &entries, &pending);
    assert_eq!(states(projection.batch()), states(&actual));
    assert_eq!(projection.batch().estimated_size(), actual.estimated_size());
    mark_shutdown();
}

#[test]
fn test_witness_admission_skips_old_epoch_metadata_and_never_decrypts_business() {
    let (engines, mut fsm, _directory) = fixture();
    let before = fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal();
    let change = kvengine::new_change_set(1, 99);
    let projection = project(&mut fsm, &engines, &[metadata_entry(&change, 6)]).unwrap();
    assert!(projection.batch().is_empty());
    assert_eq!(projection.metadata().marshal(), before);
    assert_eq!(projection.preprocessed_index(), 6);
    assert_eq!(fsm.peer.preprocessed_index, 0);

    let mut encrypted = Entry::default();
    encrypted.set_index(6);
    encrypted.set_term(6);
    encrypted.set_data(vec![0xff; 32].into());
    encrypted.set_context(ProposalContext::ENCRYPTED.to_vec().into());
    let projection = project(&mut fsm, &engines, std::slice::from_ref(&encrypted)).unwrap();
    assert!(projection.batch().is_empty());
    assert_eq!(projection.metadata().marshal(), before);
    encrypted.set_context(
        (ProposalContext::ENCRYPTED | ProposalContext::PRE_PROCESS)
            .to_vec()
            .into(),
    );
    project(&mut fsm, &engines, &[encrypted]).expect_err("metadata cannot be encrypted");
    assert_eq!(fsm.peer.preprocessed_index, 0);
    mark_shutdown();
}

fn append_ready(fsm: &mut PeerFsm, entries: Vec<Entry>, commit: u64) -> raft::Ready {
    let mut message = eraftpb::Message::default();
    message.set_msg_type(eraftpb::MessageType::MsgAppend);
    message.set_from(2);
    message.set_to(1);
    message.set_term(6);
    message.set_index(RAFT_INIT_LOG_INDEX);
    message.set_log_term(RAFT_INIT_LOG_TERM);
    message.set_commit(commit);
    message.set_entries(entries.into());
    fsm.peer.raft_group.step(message).unwrap();
    fsm.peer.raft_group.ready()
}

fn committed_ready_with_new_tail(
    engines: &Engines,
    fsm: &mut PeerFsm,
    entries: Vec<Entry>,
) -> raft::Ready {
    stage_committed_ready_with_new_tail(engines, fsm, entries);
    fsm.peer.raft_group.ready()
}

fn stage_committed_ready_with_new_tail(engines: &Engines, fsm: &mut PeerFsm, entries: Vec<Entry>) {
    let committed = entries.last().unwrap().index;
    let mut ready = append_ready(fsm, entries, committed);
    // raft-rs only releases committed entries after their append is durable.
    // Exercise that actual boundary before projecting their metadata effects.
    assert!(ready.committed_entries().is_empty());
    let ready_number = ready.number();
    let mut context = crate::store::tests::new_test_raft_ctx(engines.clone(), None);
    let last_applying = fsm.peer.last_applying_idx;
    fsm.peer
        .mut_store()
        .handle_raft_ready(&mut context, &mut ready, last_applying);
    engines
        .raft
        .write(std::mem::take(&mut context.raft_wb))
        .unwrap();
    fsm.peer.raft_group.advance_append_async(ready);
    fsm.peer.raft_group.on_persist_ready(ready_number);

    // The next Ready combines committed topology with a new unstable suffix
    // and a newer HardState; projection must include all three components.
    let mut entry = Entry::default();
    entry.set_index(committed + 1);
    entry.set_term(7);
    entry.set_data(b"new uncommitted tail".to_vec().into());
    let mut message = eraftpb::Message::default();
    message.set_msg_type(eraftpb::MessageType::MsgAppend);
    message.set_from(2);
    message.set_to(1);
    message.set_term(7);
    message.set_index(committed);
    message.set_log_term(6);
    message.set_commit(committed);
    message.set_entries(vec![entry].into());
    fsm.peer.raft_group.step(message).unwrap();
}

fn assert_ready_writes_equal(expected: &WriteBatch, actual: &WriteBatch) {
    let identities = |batch: &WriteBatch| {
        let mut result = BTreeMap::new();
        batch.iterate_peers(|peer, region, keyspace| {
            result.insert(peer, (region, keyspace));
        });
        result
    };
    let expected_ids = identities(expected);
    assert_eq!(expected_ids, identities(actual));
    for peer_id in expected_ids.into_keys() {
        assert_eq!(
            expected.get_truncated_idx(peer_id),
            actual.get_truncated_idx(peer_id),
            "peer {peer_id} truncation differs"
        );
        for (left, right) in [(expected, actual), (actual, expected)] {
            left.iterate_peer_states(peer_id, |key, value| {
                let other = right.get_state(peer_id, key);
                assert!(
                    Some(value) == other,
                    "peer {peer_id} key {key:?}: lengths {} / {:?}, first difference {:?}",
                    value.len(),
                    other.map(<[u8]>::len),
                    other.and_then(|other| value.iter().zip(other).position(|(a, b)| a != b))
                );
            });
        }
        expected.read_peer_logs(peer_id, |left| actual.read_peer_logs(peer_id, |right| {
            assert_eq!(left.len(), right.len(), "peer {peer_id} log count differs");
            for (left, right) in left.iter().zip(right) {
                assert!(left == right,
                    "peer {peer_id} log differs: index {} / {}, term {} / {}, type {} / {}, context {} / {}, data length {} / {}",
                    left.index, right.index, left.term, right.term, left.e_type, right.e_type,
                    left.context, right.context, left.data.len(), right.data.len());
            }
        }));
    }
    // Also checks identity fields (including keyspace) not exposed by the
    // diagnostic iterators. Comparison never ignores the exact write bytes.
    assert!(expected.same_writes(actual), "Ready write identity differs");
}

fn compare_ready_with_online(
    engines: &Engines,
    fsm: &mut PeerFsm,
    ready: raft::Ready,
) -> WitnessReadyProjection {
    compare_ready_with_config(engines, fsm, ready, &Config::default())
}

fn compare_ready_with_config(
    engines: &Engines,
    fsm: &mut PeerFsm,
    mut ready: raft::Ready,
    config: &Config,
) -> WitnessReadyProjection {
    let admission = WitnessMetadataAdmission::default();
    let frontier = admission.capture(|_| {});
    let before = durable_states(&engines.raft);
    let region = fsm.peer.region().clone();
    let cursor = fsm.peer.preprocessed_index;
    let metadata = fsm
        .peer
        .get_store()
        .shard_meta
        .as_ref()
        .map(ShardMeta::marshal);
    let projection = project_witness_ready(
        &mut fsm.peer,
        &engines.raft,
        config,
        &Default::default(),
        &frontier,
        &ready,
        None,
    )
    .unwrap();
    assert_eq!(projection.number(), ready.number());
    assert_eq!(durable_states(&engines.raft), before);
    assert_eq!(fsm.peer.region(), &region);
    assert_eq!(fsm.peer.preprocessed_index, cursor);
    assert!(
        fsm.peer
            .get_store()
            .shard_meta
            .as_ref()
            .map(ShardMeta::marshal)
            == metadata,
        "Ready projection changed live metadata"
    );
    let mut context = crate::store::tests::new_test_raft_ctx(engines.clone(), None);
    context.global.store.set_id(1);
    context.cfg = config.clone();
    let role = ready.ss().map(|state| state.raft_state);
    fsm.peer
        .handle_raft_committed_entries(&mut context, ready.take_committed_entries(), role);
    let last_applying = fsm.peer.last_applying_idx;
    fsm.peer
        .mut_store()
        .handle_raft_ready(&mut context, &mut ready, last_applying);
    // This is the future owner prepare contract, not a claim that ordinary
    // Ready metadata bytes are deterministic without canonicalization.
    canonicalize_witness_ready_metadata(&mut context.raft_wb, &mut context.dfs_file_adoptions)
        .unwrap();
    assert_ready_writes_equal(projection.batch(), &context.raft_wb);
    assert_eq!(
        projection.effects().dfs_file_adoptions,
        context.dfs_file_adoptions
    );
    assert_eq!(
        projection.effects().add_dependents,
        *context.add_dependents.borrow()
    );
    assert_eq!(
        projection.effects().remove_dependents,
        context.remove_dependents
    );
    projection
}

#[test]
fn test_witness_ready_projects_split_children_logs_and_final_hard_state() {
    let (engines, mut fsm, _directory) = fixture();
    let split = split_entry(fsm.peer.region());
    let ready = committed_ready_with_new_tail(&engines, &mut fsm, vec![split]);
    assert_eq!(ready.committed_entries().len(), 1);
    let projection = compare_ready_with_online(&engines, &mut fsm, ready);
    assert_eq!(projection.effects().add_dependents.len(), 4);
    assert_eq!(projection.effects().dfs_file_adoptions.len(), 4);
    assert!(engines.raft.has_dependents(1));
    for child in [10, 11, 12] {
        assert!(
            projection
                .batch()
                .get_state(child, rfengine::WITNESS_APPLY_STATE_KEY)
                .is_some()
        );
    }
    projection.batch().read_peer_logs(1, |logs| {
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].index, 7);
    });
    let terminal = projection.terminal_bound();
    assert_eq!(
        terminal.get_truncated_idx(1),
        Some(rfengine::TRUNCATE_ALL_INDEX)
    );
    let tombstone = terminal.get_latest_peer_state(1).unwrap();
    assert_eq!(tombstone.get_state(), PeerState::Tombstone);
    assert_eq!(tombstone.get_region().get_id(), 1);
    assert_eq!(
        terminal.get_state(0, rfengine::WITNESS_DFS_GC_FENCE_KEY),
        Some(&[1][..])
    );
    for key in [
        rfengine::KV_ENGINE_META_KEY,
        rfengine::KV_ENGINE_META_DIFF_KEY,
        rfengine::KV_ENGINE_META_SNAP_DIFF_KEY,
        rfengine::RAFT_TRUNCATED_STATE_KEY,
        rfengine::WITNESS_APPLY_STATE_KEY,
        crate::store::witness_log_budget::REQUIRED_KEY,
    ] {
        assert_eq!(terminal.get_state(1, key), Some(&[][..]));
    }
    let peers = terminal.get_region_peer_map();
    assert_eq!(peers.len(), 2);
    assert_eq!(peers.get(&0), Some(&0));
    assert_eq!(peers.get(&1), Some(&1));
    mark_shutdown();
}

#[test]
fn test_witness_snapshot_message_with_exhausted_owner_budget_is_delayed() {
    let (engines, mut fsm, _directory) = fixture_with_io_budget(true);
    let mut batch = WriteBatch::new();
    batch.set_state(0, 0, 0, rfengine::IMMUTABLE_DFS_GC_REQUIRED_KEY, &[1]);
    engines.raft.write(batch).unwrap();
    let candidate = local_recovery_quote(&engines, &mut fsm).unwrap();
    let id = candidate.id();
    let owner = Arc::new(StoreDrainOwner::load(&engines.raft).unwrap());
    assert_eq!(
        owner.try_select(candidate, &engines.raft).unwrap(),
        DrainSelection::Selected(id)
    );
    let mut context = crate::store::tests::new_test_raft_ctx(engines.clone(), None);
    context.global.store.set_id(1);
    context.global.witness_drain_owner = Some(owner.clone());
    let mut change = fsm
        .peer
        .get_store()
        .shard_meta
        .as_ref()
        .unwrap()
        .to_change_set();
    let index = change.get_snapshot().get_data_sequence();
    let mut message = eraftpb::Message::default();
    message.set_msg_type(eraftpb::MessageType::MsgSnapshot);
    message.set_from(1);
    message.set_to(2);
    message.set_term(fsm.peer.term());
    message.mut_snapshot().mut_metadata().set_index(index);
    for generation in 1..=super::super::file_refs::MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET {
        change.set_sequence(generation as u64);
        message
            .mut_snapshot()
            .set_data(super::super::peer_storage::encode_snap_data(
                fsm.peer.region(),
                &change,
            ));
        assert_eq!(
            fsm.peer
                .build_raft_messages(&mut context, vec![message.clone()])
                .len(),
            1
        );
        // Retiring every root leaves all concurrent slots empty. The finite
        // owner nevertheless pays for each pin from the same original ticket.
        assert!(
            super::super::file_refs::plan_recovery_snapshot_release(
                &engines.raft,
                &mut context.raft_wb,
                1,
                2,
                index
            )
            .unwrap()
        );
        fsm.peer
            .get_store()
            .write_witness_apply_state(&mut context.raft_wb);
        let token = owner.prepare_state_write(id, &mut context.raft_wb).unwrap();
        engines
            .raft
            .write(std::mem::take(&mut context.raft_wb))
            .unwrap();
        owner.on_persisted(token);
    }
    change.set_sequence(99);
    message
        .mut_snapshot()
        .set_data(super::super::peer_storage::encode_snap_data(
            fsm.peer.region(),
            &change,
        ));
    assert!(
        fsm.peer
            .build_raft_messages(&mut context, vec![message])
            .is_empty()
    );
    assert!(context.raft_wb.is_empty());
    assert!(
        fsm.peer
            .get_store()
            .snapshot_not_ready_peers
            .borrow()
            .contains(&2)
    );
    assert_eq!(
        owner.phase(id),
        Some(super::super::witness_drain::DrainPhase::Active)
    );
    let mut bypass = WriteBatch::new();
    assert_eq!(
        super::super::file_refs::plan_recovery_snapshot_pin(
            &engines.raft,
            &mut bypass,
            1,
            2,
            index,
            &change,
            None
        )
        .unwrap(),
        super::super::file_refs::RecoverySnapshotPlan::Blocked
    );
    assert!(bypass.is_empty());
    assert!(
        super::super::file_refs::plan_recovery_snapshot_pin(
            &engines.raft,
            &mut bypass,
            1,
            2,
            index,
            &change,
            Some(uuid::Uuid::new_v4())
        )
        .unwrap_err()
        .to_string()
        .contains("stale recovery snapshot budget owner")
    );
    assert!(bypass.is_empty());
    mark_shutdown();
}

#[test]
fn test_witness_snapshot_projection_charges_selected_owner_before_marker_persists() {
    let (engines, mut fsm, _directory) = fixture_with_io_budget(true);
    let mut batch = WriteBatch::new();
    batch.set_state(0, 0, 0, rfengine::IMMUTABLE_DFS_GC_REQUIRED_KEY, &[1]);
    engines.raft.write(batch).unwrap();
    let candidate = local_recovery_quote(&engines, &mut fsm).unwrap();
    let id = candidate.id();
    let owner = Arc::new(StoreDrainOwner::load(&engines.raft).unwrap());
    assert_eq!(
        owner.try_select(candidate, &engines.raft).unwrap(),
        DrainSelection::Selected(id)
    );
    assert!(
        engines
            .raft
            .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
            .is_none()
    );

    // A newly selected owner is not visible to the storage preflight yet.
    // Both the private Ready and online message path must use its actual UUID.
    let change = fsm
        .peer
        .get_store()
        .shard_meta
        .as_ref()
        .unwrap()
        .to_change_set();
    let mut message = eraftpb::Message::default();
    message.set_msg_type(eraftpb::MessageType::MsgSnapshot);
    message.set_from(1);
    message.set_to(2);
    message.set_term(fsm.peer.term());
    message
        .mut_snapshot()
        .mut_metadata()
        .set_index(change.get_snapshot().get_data_sequence());
    message
        .mut_snapshot()
        .set_data(super::super::peer_storage::encode_snap_data(
            fsm.peer.region(),
            &change,
        ));
    fsm.peer.raft_group.raft.msgs.push(message);
    let mut ready = fsm.peer.raft_group.ready();
    let admission = WitnessMetadataAdmission::default();
    let frontier = admission.capture(|_| {});
    let projection = project_witness_ready(
        &mut fsm.peer,
        &engines.raft,
        &Config::default(),
        &Default::default(),
        &frontier,
        &ready,
        Some(id),
    )
    .unwrap();
    let funded = owner
        .prepare_projected_ready(
            id,
            DrainReady {
                number: ready.number(),
                term: fsm.peer.term(),
                epoch: fsm.peer.region().get_region_epoch(),
                entries: ready.entries(),
                recovery_control: true,
            },
            projection,
        )
        .unwrap();
    let mut context = crate::store::tests::new_test_raft_ctx(engines.clone(), None);
    context.global.store.set_id(1);
    context.global.witness_drain_owner = Some(owner.clone());
    let messages = ready
        .messages()
        .iter()
        .chain(ready.persisted_messages())
        .cloned()
        .collect();
    let outgoing = fsm.peer.build_raft_messages(&mut context, messages);
    assert_eq!(outgoing.len(), 1);
    let role = ready.ss().map(|state| state.raft_state);
    fsm.peer
        .handle_raft_committed_entries(&mut context, ready.take_committed_entries(), role);
    let last_applying = fsm.peer.last_applying_idx;
    fsm.peer
        .mut_store()
        .handle_raft_ready(&mut context, &mut ready, last_applying);
    canonicalize_witness_ready_metadata(&mut context.raft_wb, &mut context.dfs_file_adoptions)
        .unwrap();
    owner
        .validate_projected_ready(
            &funded,
            &mut context.raft_wb,
            &WitnessReadyEffects::default(),
        )
        .unwrap();
    let (batch, _, token) = funded.into_parts();
    engines.raft.write(batch).unwrap();
    owner.on_persisted(token);
    assert_eq!(
        DrainOwnerRecord::durable_snapshot_owner(&engines.raft, 1).unwrap(),
        Some(id)
    );
    let mut budgets = 0;
    engines.raft.iterate_peer_states(0, false, |key, value| {
        if super::super::file_refs::valid_recovery_snapshot_budget(key, value) {
            budgets += 1;
        }
        true
    });
    assert_eq!(budgets, 1);
    mark_shutdown();
}

#[test]
fn test_projected_owner_ready_binds_multi_peer_writes_and_effects() {
    let (engines, mut fsm, _directory) = fixture_with_io_budget(true);
    let split = split_entry(fsm.peer.region());
    let mut ready = committed_ready_with_new_tail(&engines, &mut fsm, vec![split]);
    let admission = WitnessMetadataAdmission::default();
    let frontier = admission.capture(|_| {});
    let projection = project_witness_ready(
        &mut fsm.peer,
        &engines.raft,
        &Config::default(),
        &Default::default(),
        &frontier,
        &ready,
        None,
    )
    .unwrap();

    let store = fsm.peer.get_store();
    let candidate = DrainOwnerRecord::candidate(
        fsm.peer.region(),
        fsm.peer.peer_id(),
        fsm.peer.term(),
        DrainStart {
            data_persisted_index: store.snapshot_index(),
            truncated_index: store.truncated_index(),
            last_index: store.last_index(),
        },
        DrainLimits {
            business_bytes: 1 << 20,
            io: rfengine::OwnerIoLimits {
                uncompressed_bytes: 1 << 24,
                log_entries: 64,
                peer_images: 32,
                ready_batches: 4,
                manifest_growth_bytes: 1 << 24,
            },
            recovery_io: rfengine::OwnerIoLimits {
                uncompressed_bytes: 1 << 20,
                log_entries: 16,
                peer_images: 2,
                ready_batches: 1,
                manifest_growth_bytes: 1 << 20,
            },
            full_control_entries: 8,
        },
    )
    .unwrap();
    let owner_id = candidate.id();
    let owner = StoreDrainOwner::load(&engines.raft).unwrap();
    assert_eq!(
        owner.try_select(candidate, &engines.raft).unwrap(),
        DrainSelection::Selected(owner_id)
    );
    let funded = owner
        .prepare_projected_ready(
            owner_id,
            DrainReady {
                number: ready.number(),
                term: fsm.peer.term(),
                epoch: fsm.peer.region().get_region_epoch(),
                entries: ready.entries(),
                recovery_control: false,
            },
            projection,
        )
        .unwrap();

    // Run the independent online path after funding, then compare every write
    // and ordered effect before the prepaid task may cross the IO boundary.
    let mut context = crate::store::tests::new_test_raft_ctx(engines.clone(), None);
    context.global.store.set_id(1);
    let role = ready.ss().map(|state| state.raft_state);
    fsm.peer
        .handle_raft_committed_entries(&mut context, ready.take_committed_entries(), role);
    let last_applying = fsm.peer.last_applying_idx;
    fsm.peer
        .mut_store()
        .handle_raft_ready(&mut context, &mut ready, last_applying);
    canonicalize_witness_ready_metadata(&mut context.raft_wb, &mut context.dfs_file_adoptions)
        .unwrap();
    let actual_effects = WitnessReadyEffects {
        dfs_file_adoptions: context.dfs_file_adoptions.clone(),
        add_dependents: context.add_dependents.borrow().clone(),
        remove_dependents: context.remove_dependents.clone(),
    };
    owner
        .validate_projected_ready(&funded, &mut context.raft_wb, &actual_effects)
        .unwrap();
    let (mut batch, effects, token) = funded.into_parts();
    let persisted = PersistReady {
        region_id: fsm.peer.region_id,
        peer_id: fsm.peer.peer_id(),
        ready_number: ready.number(),
        _commit_idx: fsm.peer.get_store().commit_index(),
        raft_messages: Vec::new(),
    };
    assert_eq!(
        validate_prepaid_owner_batch(
            &batch,
            Some(&token),
            std::slice::from_ref(&persisted),
            &effects.dfs_file_adoptions,
            &effects.add_dependents,
            &effects.remove_dependents,
        ),
        Ok(true)
    );

    // A caller cannot reuse the same token after changing either a child
    // image or one ordered topology effect.
    batch.set_state(999, 999, 0, b"unfunded", b"write");
    assert_eq!(
        validate_prepaid_owner_batch(
            &batch,
            Some(&token),
            std::slice::from_ref(&persisted),
            &effects.dfs_file_adoptions,
            &effects.add_dependents,
            &effects.remove_dependents,
        ),
        Err("projected Store drain Ready changed after prepayment")
    );
    batch.clear_peer(999);
    let mut changed_adds = effects.add_dependents.clone();
    changed_adds.push((1, 999));
    assert_eq!(
        validate_prepaid_owner_batch(
            &batch,
            Some(&token),
            std::slice::from_ref(&persisted),
            &effects.dfs_file_adoptions,
            &changed_adds,
            &effects.remove_dependents,
        ),
        Err("projected Store drain Ready changed after prepayment")
    );
    mark_shutdown();
}

#[test]
fn test_active_owner_handle_ready_publishes_projected_split_task() {
    let (engines, mut fsm, _directory) = fixture_with_io_budget(true);
    let split = split_entry(fsm.peer.region());
    stage_committed_ready_with_new_tail(&engines, &mut fsm, vec![split]);

    let store = fsm.peer.get_store();
    let candidate = DrainOwnerRecord::candidate(
        fsm.peer.region(),
        fsm.peer.peer_id(),
        fsm.peer.term(),
        DrainStart {
            data_persisted_index: store.snapshot_index(),
            truncated_index: store.truncated_index(),
            last_index: store.last_index(),
        },
        DrainLimits {
            business_bytes: 1 << 20,
            io: rfengine::OwnerIoLimits {
                uncompressed_bytes: 1 << 24,
                log_entries: 64,
                peer_images: 32,
                ready_batches: 4,
                manifest_growth_bytes: 1 << 24,
            },
            recovery_io: rfengine::OwnerIoLimits {
                uncompressed_bytes: 1 << 20,
                log_entries: 16,
                peer_images: 2,
                ready_batches: 1,
                manifest_growth_bytes: 1 << 20,
            },
            full_control_entries: 8,
        },
    )
    .unwrap();
    let owner_id = candidate.id();
    let owner = Arc::new(StoreDrainOwner::load(&engines.raft).unwrap());
    assert_eq!(
        owner.try_select(candidate, &engines.raft).unwrap(),
        DrainSelection::Selected(owner_id)
    );
    let mut context = crate::store::tests::new_test_raft_ctx(engines.clone(), None);
    context.global.store.set_id(1);
    context.global.witness_drain_owner = Some(owner.clone());
    let (io_sender, io_receiver) = tikv_util::mpsc::unbounded();
    context.owner_io_sender = Some(io_sender);

    // The production handler must hold the Store admission frontier across
    // projection, online preprocessing, exact comparison and IO publication.
    fsm.peer.handle_raft_ready(&mut context, None);
    assert!(context.raft_wb.is_empty());
    assert!(context.persist_readies.is_empty());
    assert!(context.dfs_file_adoptions.is_empty());
    assert!(context.add_dependents.borrow().is_empty());
    assert!(context.remove_dependents.is_empty());
    let mut task = match io_receiver.try_recv().unwrap().unwrap() {
        IoWorkerTask::IoTask(task) => task,
        IoWorkerTask::Barrier { .. } => panic!("unexpected IO barrier"),
        IoWorkerTask::SelectWitnessOwner { .. } => panic!("unexpected owner selection"),
        IoWorkerTask::SealWitnessOwner { .. } => panic!("unexpected owner seal"),
        IoWorkerTask::UpdateConfig { .. } => panic!("unexpected IO config task"),
    };
    assert!(io_receiver.try_recv().is_err());
    assert_eq!(task.readies.len(), 1);
    assert_eq!(task.readies[0].region_id, 1);
    assert_eq!(task.readies[0].peer_id, 1);
    assert_eq!(task.dfs_file_adoptions.len(), 4);
    assert_eq!(task.add_dependents.len(), 4);
    assert!(task.drain_token.is_some());
    assert!(
        task.raft_wb
            .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
            .is_some()
    );
    for child in [10, 11, 12] {
        assert!(
            task.raft_wb
                .get_state(child, rfengine::WITNESS_APPLY_STATE_KEY)
                .is_some()
        );
    }
    assert_eq!(
        owner.record().unwrap().epoch(),
        fsm.peer.get_preprocessed_region().get_region_epoch()
    );
    engines.raft.persist(task.raft_wb).unwrap();
    let ready_number = task.readies[0].ready_number;
    owner.on_persisted(task.drain_token.take().unwrap());
    fsm.peer.on_persist_ready(&mut context, ready_number);

    // Heartbeat responses have a PersistReady callback but no RFEngine or
    // topology writes. Repeated message-only Readies must not consume the
    // finite owner Ready allowance or enqueue owner IO tasks.
    let owner_usage = owner.record().unwrap().io_used();
    for _ in 0..8 {
        let mut heartbeat = eraftpb::Message::default();
        heartbeat.set_msg_type(eraftpb::MessageType::MsgHeartbeat);
        heartbeat.set_from(2);
        heartbeat.set_to(1);
        heartbeat.set_term(fsm.peer.term());
        heartbeat.set_commit(fsm.peer.raft_group.raft.raft_log.committed);
        fsm.peer.raft_group.step(heartbeat).unwrap();
        assert!(fsm.peer.raft_group.has_ready());
        fsm.peer.handle_raft_ready(&mut context, None);
        assert!(context.raft_wb.is_empty());
        assert!(context.dfs_file_adoptions.is_empty());
        assert!(context.add_dependents.borrow().is_empty());
        assert!(context.remove_dependents.is_empty());
        assert_eq!(context.persist_readies.len(), 1);
        assert_eq!(context.raft_wb_entry_trackers.len(), 1);
        assert!(io_receiver.try_recv().is_err());
        assert_eq!(owner.record().unwrap().io_used(), owner_usage);
        let persisted = context.persist_readies.pop().unwrap();
        context.raft_wb_entry_trackers.clear();
        fsm.peer
            .on_persist_ready(&mut context, persisted.ready_number);
    }
    mark_shutdown();
}

#[test]
fn test_witness_ready_projects_uncommitted_logs_and_witness_budget_marker() {
    let (engines, mut fsm, _directory) = fixture();
    fsm.peer.mut_store().note_witness_budget(6);
    let mut entry = Entry::default();
    entry.set_index(6);
    entry.set_term(6);
    entry.set_data(b"opaque uncommitted write".to_vec().into());
    let ready = append_ready(&mut fsm, vec![entry], RAFT_INIT_LOG_INDEX);
    assert!(ready.committed_entries().is_empty());
    let projection = compare_ready_with_online(&engines, &mut fsm, ready);
    assert_eq!(
        projection
            .batch()
            .get_state(1, super::super::witness_log_budget::REQUIRED_KEY),
        Some(6_u64.to_le_bytes().as_slice())
    );
    mark_shutdown();
}

fn snapshot_ready(fsm: &mut PeerFsm) -> raft::Ready {
    snapshot_ready_with_tail(fsm, false)
}

fn snapshot_ready_with_tail(fsm: &mut PeerFsm, append_tail: bool) -> raft::Ready {
    let metadata = fsm.peer.get_store().shard_meta.as_ref().unwrap();
    let mut snapshot = eraftpb::Snapshot::default();
    snapshot.set_data(encode_log_only_snap_data(
        fsm.peer.region(),
        &metadata.to_change_set(),
    ));
    snapshot.mut_metadata().set_index(10);
    snapshot.mut_metadata().set_term(6);
    snapshot
        .mut_metadata()
        .mut_conf_state()
        .set_voters(vec![1, 2, 3]);
    let mut message = eraftpb::Message::default();
    message.set_msg_type(eraftpb::MessageType::MsgSnapshot);
    message.set_from(2);
    message.set_to(1);
    message.set_term(9);
    message.set_snapshot(snapshot);
    fsm.peer.raft_group.step(message).unwrap();
    if append_tail {
        let mut entry = Entry::default();
        entry.set_index(11);
        entry.set_term(9);
        entry.set_data(b"post-snapshot tail".to_vec().into());
        let mut message = eraftpb::Message::default();
        message.set_msg_type(eraftpb::MessageType::MsgAppend);
        message.set_from(2);
        message.set_to(1);
        message.set_term(9);
        message.set_index(10);
        message.set_log_term(6);
        message.set_commit(10);
        message.set_entries(vec![entry].into());
        fsm.peer.raft_group.step(message).unwrap();
    }
    fsm.peer.raft_group.ready()
}

#[test]
fn test_witness_ready_projects_snapshot_history_control_and_newer_hard_state() {
    let (engines, mut fsm, _directory) = fixture();
    let mut history = WriteBatch::new();
    history.set_state(1, 1, 0, &rfengine::raft_state_key(1000), &[0; 40]);
    engines.raft.write(history).unwrap();
    let ready = snapshot_ready(&mut fsm);
    assert_eq!(ready.snapshot().get_metadata().get_term(), 6);
    assert_eq!(ready.hs().unwrap().get_term(), 9);
    let projection = compare_ready_with_online(&engines, &mut fsm, ready);
    assert_eq!(projection.batch().get_truncated_idx(1), Some(10));
    assert_eq!(
        projection
            .batch()
            .get_state(1, &rfengine::raft_state_key(1000)),
        Some(&[][..])
    );
    assert_eq!(
        projection
            .batch()
            .get_state(1, rfengine::WITNESS_APPLY_STATE_KEY),
        Some(RaftApplyState::new(10, 6).marshal().as_ref())
    );
    assert_eq!(fsm.peer.get_store().raft_state.term, 9);
    mark_shutdown();
}

#[test]
fn test_snapshot_restore_clears_metadata_present_only_in_pending_batch() {
    let (engines, mut fsm, _directory) = fixture();
    let mut ready = snapshot_ready(&mut fsm);
    let mut context = crate::store::tests::new_test_raft_ctx(engines.clone(), None);
    let key = rfengine::raft_state_key(1000);
    assert!(engines.raft.get_state(1, &key).is_none());
    context.raft_wb.set_state(1, 1, 0, &key, &[7; 40]);
    fsm.peer
        .mut_store()
        .handle_raft_ready(&mut context, &mut ready, 5);
    assert_eq!(context.raft_wb.get_state(1, &key), Some(&[][..]));
    mark_shutdown();
}

#[test]
fn test_witness_ready_rejects_unisolated_pending_writes() {
    let (engines, mut fsm, _directory) = fixture();
    let ready = append_ready(&mut fsm, vec![], RAFT_INIT_LOG_INDEX);
    let admission = WitnessMetadataAdmission::default();
    let frontier = admission.capture(|batch| batch.set_state(99, 99, 0, b"foreign", b"value"));
    assert!(
        project_witness_ready(
            &mut fsm.peer,
            &engines.raft,
            &Config::default(),
            &Default::default(),
            &frontier,
            &ready,
            None,
        )
        .is_err()
    );
    mark_shutdown();
}

#[test]
fn test_snapshot_restore_releases_parent_only_after_io_persists_checkpoint() {
    use std::{
        sync::{Arc, atomic::AtomicU64},
        time::Duration,
    };

    use crate::store::{IoTask, IoWorkerTask, StoreMsg, peer_worker::IoWorker};

    let (engines, mut fsm, _directory) = fixture();
    let mut ready = snapshot_ready(&mut fsm);
    // The incoming standalone checkpoint replaces a child that still depends
    // on its parent's durable metadata and logs.
    let mut parent = fsm.peer.get_store().shard_meta.as_ref().unwrap().clone();
    parent.id = 99;
    fsm.peer.mut_store().shard_meta.as_mut().unwrap().parent = Some(Box::new(parent));
    engines.raft.add_dependent(99, 1);
    let mut context = crate::store::tests::new_test_raft_ctx(engines.clone(), None);
    fsm.peer
        .mut_store()
        .handle_raft_ready(&mut context, &mut ready, 5);
    assert!(engines.raft.has_dependents(99));
    assert_eq!(context.remove_dependents, vec![(99, 1)]);
    engines.raft.apply(&context.raft_wb);
    assert!(engines.raft.has_dependents(99));

    let (peer_sender, _peer_receiver) = crate::raft_router_peer_channel(0);
    let (store_sender, store_receiver) = tikv_util::mpsc::unbounded();
    let router = crate::RaftRouter::new(peer_sender, store_sender);
    let (mut worker, sender) = IoWorker::new(
        engines.raft.clone(),
        None,
        Arc::new(kvengine::dfs::InMemFs::new()),
        router,
        Box::new(crate::store::tests::MockTransport::new()),
        1 << 20,
        Duration::ZERO,
        0,
        false,
        Arc::new(AtomicU64::new(0)),
    );
    let worker = std::thread::spawn(move || worker.run());
    sender
        .send(Some(IoWorkerTask::IoTask(IoTask {
            dfs_file_adoptions: std::mem::take(&mut context.dfs_file_adoptions),
            readies: vec![],
            raft_wb: std::mem::take(&mut context.raft_wb),
            drain_token: None,
            add_dependents: std::mem::take(context.add_dependents.get_mut()),
            remove_dependents: std::mem::take(&mut context.remove_dependents),
            raft_wb_entry_trackers: vec![],
            send_time: tikv_util::time::Instant::now(),
        })))
        .unwrap();
    assert!(matches!(
        store_receiver
            .recv_timeout(Duration::from_secs(10))
            .unwrap(),
        StoreMsg::DependentsEmpty(99)
    ));
    assert!(!engines.raft.has_dependents(99));
    assert_eq!(
        load_last_raft_state(&engines.raft, 1).unwrap().last_index,
        10
    );
    sender.send(None).unwrap();
    worker.join().unwrap();
    mark_shutdown();
}

#[test]
fn test_witness_ready_projects_merge_source_tombstone_and_membership() {
    let (engines, mut fsm, _directory) = fixture();
    let mut target_change = fsm
        .peer
        .get_store()
        .shard_meta
        .as_ref()
        .unwrap()
        .to_change_set();
    target_change.mut_snapshot().set_outer_start(b"m".to_vec());
    fsm.peer.mut_store().shard_meta = Some(ShardMeta::new(1, &target_change));
    fsm.peer
        .mut_store()
        .region
        .set_start_key(Key::from_raw(b"m").into_encoded());
    let mut source_region = super::super::initial_region(1, 10, 10);
    source_region.mut_peers()[0].set_is_witness(true);
    source_region.set_end_key(Key::from_raw(b"m").into_encoded());
    let mut source = super::super::initial_change_set(10, 1).change_set;
    source.mut_snapshot().set_outer_end(b"m".to_vec());
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(1);
    request
        .mut_header()
        .set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    request
        .mut_admin_request()
        .set_cmd_type(AdminCmdType::CommitMerge);
    request
        .mut_admin_request()
        .mut_commit_merge()
        .set_source(source_region);
    request.mut_admin_request().mut_commit_merge().set_commit(6);
    request
        .mut_admin_request()
        .mut_commit_merge()
        .set_source_meta(source.write_to_bytes().unwrap());
    let mut merge = Entry::default();
    merge.set_index(6);
    merge.set_term(6);
    merge.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    merge.set_data(request.write_to_bytes().unwrap().into());

    // The membership command follows the version change in the SAME Ready.
    let mut membership = RaftCmdRequest::default();
    membership.mut_header().set_region_id(1);
    let mut epoch = fsm.peer.region().get_region_epoch().clone();
    epoch.set_version(2);
    membership.mut_header().set_region_epoch(epoch);
    membership
        .mut_admin_request()
        .set_cmd_type(AdminCmdType::ChangePeer);
    let change = membership.mut_admin_request().mut_change_peer();
    change.set_change_type(eraftpb::ConfChangeType::AddLearnerNode);
    change.set_peer(tikv_util::store::new_learner_peer(4, 4));
    let mut conf_change = eraftpb::ConfChange::default();
    conf_change.set_change_type(eraftpb::ConfChangeType::AddLearnerNode);
    conf_change.set_node_id(4);
    conf_change.set_context(membership.write_to_bytes().unwrap().into());
    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryConfChange);
    entry.set_index(7);
    entry.set_term(6);
    entry.set_data(conf_change.write_to_bytes().unwrap().into());
    let ready = committed_ready_with_new_tail(&engines, &mut fsm, vec![merge, entry]);
    let projection = compare_ready_with_online(&engines, &mut fsm, ready);
    assert_eq!(
        projection
            .batch()
            .get_latest_peer_state(10)
            .unwrap()
            .get_state(),
        PeerState::Tombstone
    );
    let state = projection.batch().get_latest_peer_state(1).unwrap();
    assert!(
        state
            .get_region()
            .get_peers()
            .iter()
            .any(|peer| peer.get_id() == 4)
    );
    assert_eq!(projection.effects().dfs_file_adoptions.len(), 1);
    mark_shutdown();
}

#[test]
fn test_witness_ready_retires_removed_snapshot_target_with_exact_projection() {
    let (engines, mut fsm, _directory) = fixture();
    let mut batch = WriteBatch::new();
    batch.set_state(0, 0, 0, rfengine::IMMUTABLE_DFS_GC_REQUIRED_KEY, &[1]);
    engines.raft.write(batch).unwrap();
    let change = fsm
        .peer
        .get_store()
        .shard_meta
        .as_ref()
        .unwrap()
        .to_change_set();
    for target in [2, 3] {
        super::super::file_refs::pin_recovery_snapshot(
            &engines.raft,
            1,
            target,
            change.get_snapshot().get_data_sequence(),
            &change,
        )
        .unwrap();
    }
    let root_key = |target: u64| {
        let mut key = vec![rfengine::RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX];
        key.extend_from_slice(&1u64.to_be_bytes());
        key.extend_from_slice(&target.to_be_bytes());
        key
    };
    let retained = engines.raft.get_state(0, &root_key(3)).unwrap();
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(1);
    request
        .mut_header()
        .set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    request
        .mut_admin_request()
        .set_cmd_type(AdminCmdType::ChangePeer);
    request
        .mut_admin_request()
        .mut_change_peer()
        .set_change_type(eraftpb::ConfChangeType::RemoveNode);
    request
        .mut_admin_request()
        .mut_change_peer()
        .set_peer(fsm.peer.region().get_peers()[1].clone());
    let mut conf = eraftpb::ConfChange::default();
    conf.set_change_type(eraftpb::ConfChangeType::RemoveNode);
    conf.set_node_id(2);
    conf.set_context(request.write_to_bytes().unwrap().into());
    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryConfChange);
    entry.set_index(6);
    entry.set_term(6);
    entry.set_data(conf.write_to_bytes().unwrap().into());
    let ready = committed_ready_with_new_tail(&engines, &mut fsm, vec![entry]);
    let projection = compare_ready_with_online(&engines, &mut fsm, ready);
    assert_eq!(projection.batch().get_state(0, &root_key(2)), Some(&[][..]));
    assert!(projection.batch().get_state(0, &root_key(3)).is_none());
    assert_eq!(engines.raft.get_state(0, &root_key(3)).unwrap(), retained);
    assert!(engines.raft.get_state(0, &root_key(2)).is_some());
    mark_shutdown();
}

#[test]
fn test_witness_ready_projects_hard_state_without_log_writes() {
    let (engines, mut fsm, _directory) = fixture();
    let ready = append_ready(&mut fsm, vec![], RAFT_INIT_LOG_INDEX);
    assert!(ready.entries().is_empty());
    assert!(ready.hs().is_some());
    compare_ready_with_online(&engines, &mut fsm, ready);
    mark_shutdown();
}

#[test]
fn test_witness_ready_projects_snapshot_and_unstable_tail_in_one_batch() {
    let (engines, mut fsm, _directory) = fixture();
    fsm.peer.mut_store().note_witness_budget(6);
    let ready = snapshot_ready_with_tail(&mut fsm, true);
    assert!(!ready.snapshot().is_empty());
    assert_eq!(ready.entries().len(), 1);
    let projection = compare_ready_with_online(&engines, &mut fsm, ready);
    assert_eq!(projection.batch().get_truncated_idx(1), Some(10));
    assert_eq!(fsm.peer.get_store().raft_state.last_index, 11);
    assert_eq!(fsm.peer.get_store().raft_state.commit, 10);
    assert_eq!(
        projection
            .batch()
            .get_state(1, super::super::witness_log_budget::REQUIRED_KEY),
        Some(6_u64.to_le_bytes().as_slice())
    );
    mark_shutdown();
}

#[test]
fn test_rejected_witness_projection_preserves_live_merge_properties_and_parent() {
    let (engines, mut fsm, _directory) = fixture();
    let store = fsm.peer.mut_store();
    let mut parent = store.shard_meta.as_ref().unwrap().clone();
    parent.id = 99;
    store.shard_meta.as_mut().unwrap().parent = Some(Box::new(parent));
    let before = store.shard_meta.as_ref().unwrap().marshal();
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(1);
    request
        .mut_header()
        .set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    request
        .mut_admin_request()
        .set_cmd_type(AdminCmdType::PrepareMerge);
    request
        .mut_admin_request()
        .mut_prepare_merge()
        .set_min_index(6);
    request
        .mut_admin_request()
        .mut_prepare_merge()
        .set_target(super::super::initial_region(1, 10, 10));
    let mut prepare = Entry::default();
    prepare.set_index(6);
    prepare.set_term(6);
    prepare.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    prepare.set_data(request.write_to_bytes().unwrap().into());
    let mut malformed = Entry::default();
    malformed.set_index(7);
    malformed.set_term(6);
    malformed.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    malformed.set_data(vec![0xff].into());
    project(&mut fsm, &engines, &[prepare, malformed]).unwrap_err();
    assert!(
        fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal() == before,
        "failed projection changed live root or recursive parent properties"
    );
    assert!(fsm.peer.pending_merge_state.is_none());
    assert_eq!(fsm.peer.preprocessed_index, 0);
    mark_shutdown();
}

fn unordered_metadata(reverse: bool) -> kvenginepb::ChangeSet {
    let mut metadata = kvengine::new_change_set(1, 1);
    let snapshot = metadata.mut_snapshot();
    let ids = if reverse { [2, 1] } else { [1, 2] };
    for id in ids {
        snapshot
            .mut_properties()
            .mut_keys()
            .push(format!("property-{id}"));
        snapshot.mut_properties().mut_values().push(vec![id as u8]);
        let mut row = kvenginepb::L0Create::default();
        row.set_id(id);
        snapshot.mut_l0_creates().push(row);
        let mut table = kvenginepb::TableCreate::default();
        table.set_id(id);
        snapshot.mut_table_creates().push(table);
        let mut blob = kvenginepb::BlobCreate::default();
        blob.set_id(id);
        snapshot.mut_blob_creates().push(blob);
        let mut columnar = kvenginepb::ColumnarCreate::default();
        columnar.set_id(id);
        snapshot.mut_columnar_creates().push(columnar);
        let mut index = kvenginepb::fts::TableIndexId::default();
        index.set_table_id(1);
        index.set_index_id(id as i64);
        snapshot.mut_fts_indexes().push(index);
        let mut tracked = kvenginepb::fts::FtsTrackedIndexMeta::default();
        tracked.set_table_id(1);
        tracked.set_index_id(id as i64);
        // Field ordinals have semantic order and must not be sorted.
        for col_id in [9, 3] {
            let mut field = kvenginepb::fts::FullTextIndexFieldDef::default();
            field.set_col_id(col_id);
            tracked.mut_index_fields().push(field);
        }
        snapshot.mut_fts_index_metas().push(tracked);
        snapshot.mut_unconverted_l0s().push(id);
        snapshot.mut_fts_pending_l0_ids().push(id);
        let mut packed = kvenginepb::FtsPackedFileInfo::default();
        packed.set_id(id);
        snapshot.mut_fts_l0_files().push(packed.clone());
        snapshot.mut_fts_l1_files().push(packed);
        let mut dedicated = kvenginepb::FtsDedFileInfo::default();
        dedicated.set_id(id);
        snapshot.mut_fts_l2_files().push(dedicated);
    }
    let mut parent = metadata.clone();
    parent.set_shard_id(99);
    metadata.set_parent(parent);
    metadata
}

#[test]
fn test_witness_ready_canonical_metadata_preserves_identity_and_log_bytes() {
    let first = unordered_metadata(false);
    let second = unordered_metadata(true);
    let mut diffs = kvenginepb::ChangeSets::default();
    for sequence in [2, 1] {
        let mut change = kvengine::new_change_set(1, 1);
        change.set_sequence(sequence);
        diffs.mut_change_sets().push(change);
    }
    let diff_bytes = diffs.write_to_bytes().unwrap();
    let make_batch = |metadata: &kvenginepb::ChangeSet| {
        let mut batch = WriteBatch::new();
        // Distinct peers sharing a Region must not collapse during iteration.
        for peer in [1, 2] {
            batch.set_state(
                peer,
                10,
                30,
                rfengine::KV_ENGINE_META_KEY,
                &metadata.write_to_bytes().unwrap(),
            );
            batch.set_state(peer, 10, 30, rfengine::KV_ENGINE_META_DIFF_KEY, &diff_bytes);
        }
        let mut entry = Entry::default();
        entry.set_index(7);
        entry.set_term(6);
        entry.set_data(b"keep Raft payload".to_vec().into());
        batch.append_raft_log(1, 10, 30, &entry);
        batch
    };
    let mut expected = make_batch(&first);
    let mut actual = make_batch(&second);
    let mut expected_adoptions = vec![first.clone()];
    let mut actual_adoptions = vec![second];
    canonicalize_witness_ready_metadata(&mut expected, &mut expected_adoptions).unwrap();
    canonicalize_witness_ready_metadata(&mut actual, &mut actual_adoptions).unwrap();
    assert_ready_writes_equal(&expected, &actual);
    assert_eq!(expected_adoptions, actual_adoptions);
    let canonical: kvenginepb::ChangeSet =
        protobuf::parse_from_bytes(expected.get_state(1, rfengine::KV_ENGINE_META_KEY).unwrap())
            .unwrap();
    assert_eq!(
        canonical.get_snapshot().get_fts_index_metas()[0]
            .get_index_fields()
            .iter()
            .map(|field| field.get_col_id())
            .collect::<Vec<_>>(),
        vec![9, 3]
    );
    assert_eq!(
        expected.get_state(1, rfengine::KV_ENGINE_META_DIFF_KEY),
        Some(diff_bytes.as_slice())
    );
    expected.read_peer_logs(1, |logs| {
        assert_eq!(logs[0].data.as_ref(), b"keep Raft payload")
    });

    // Canonicalization must not turn same-length content changes into equality.
    let mut changed = canonical;
    changed.mut_snapshot().mut_properties().mut_values()[0][0] ^= 1;
    actual.set_state(
        1,
        10,
        30,
        rfengine::KV_ENGINE_META_KEY,
        &changed.write_to_bytes().unwrap(),
    );
    canonicalize_witness_ready_metadata(&mut actual, &mut actual_adoptions).unwrap();
    assert!(!expected.same_writes(&actual));
}

#[test]
fn test_witness_ready_canonical_metadata_preserves_duplicates_and_rejects_mismatched_properties() {
    let mut metadata = kvengine::new_change_set(1, 1);
    let properties = metadata.mut_snapshot().mut_properties();
    properties.set_keys(vec!["dup".into(), "a".into(), "dup".into()].into());
    properties.set_values(vec![vec![1], vec![0], vec![2]].into());
    canonicalize_metadata(&mut metadata).unwrap();
    assert_eq!(
        metadata.get_snapshot().get_properties().get_keys(),
        &["a", "dup", "dup"]
    );
    assert_eq!(
        metadata.get_snapshot().get_properties().get_values(),
        &[vec![0], vec![1], vec![2]]
    );
    assert!(
        metadata
            .mut_snapshot()
            .mut_properties()
            .mut_values()
            .pop()
            .is_some()
    );
    let mut batch = WriteBatch::new();
    batch.set_state(
        1,
        1,
        0,
        rfengine::KV_ENGINE_META_KEY,
        &metadata.write_to_bytes().unwrap(),
    );
    canonicalize_witness_ready_metadata(&mut batch, &mut []).unwrap_err();
}

#[test]
fn test_witness_ready_rejects_unknown_metadata_recursively_without_modifying_inputs() {
    for location in ["root-one", "root-many", "parent", "fts-option"] {
        let mut unsupported = unordered_metadata(true);
        let message: &mut dyn Message = match location {
            "root-one" | "root-many" => &mut unsupported,
            "parent" => unsupported.mut_parent().mut_parent().mut_snapshot(),
            "fts-option" => unsupported.mut_snapshot().mut_fts_index_metas()[0].mut_index_fields()
                [0]
            .mut_index_field_option(),
            _ => unreachable!(),
        };
        message.mut_unknown_fields().add_varint(1000, 7);
        if location != "root-one" {
            message
                .mut_unknown_fields()
                .add_length_delimited(1001, b"future".to_vec());
        }
        let original = unsupported.write_to_bytes().unwrap();
        let mut batch = WriteBatch::new();
        batch.set_state(1, 1, 0, rfengine::KV_ENGINE_META_KEY, &original);
        canonicalize_witness_ready_metadata(&mut batch, &mut []).expect_err(location);
        assert_eq!(
            batch.get_state(1, rfengine::KV_ENGINE_META_KEY),
            Some(original.as_slice())
        );
        // Adoption preflight also rejects before canonicalizing other writes.
        let known = unordered_metadata(true).write_to_bytes().unwrap();
        batch.set_state(1, 1, 0, rfengine::KV_ENGINE_META_KEY, &known);
        let before = unsupported.clone();
        let mut adoptions = vec![unsupported];
        canonicalize_witness_ready_metadata(&mut batch, &mut adoptions).unwrap_err();
        assert_eq!(
            batch.get_state(1, rfengine::KV_ENGINE_META_KEY),
            Some(known.as_slice())
        );
        assert_eq!(adoptions, vec![before]);
    }
    let mut future_map = kvenginepb::EncryptionMeta::default();
    future_map
        .mut_data_keys()
        .insert(1, kvenginepb::DataKey::default());
    require_known_metadata(&future_map).unwrap_err();
}

#[test]
fn test_witness_projection_rejects_unknown_inputs_before_shard_meta_decoding() {
    let (engines, mut fsm, _directory) = fixture();
    let before = fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal();
    let mut checkpoint = fsm
        .peer
        .get_store()
        .shard_meta
        .as_ref()
        .unwrap()
        .to_change_set();
    checkpoint
        .mut_snapshot()
        .mut_unknown_fields()
        .add_varint(1000, 1);
    checkpoint
        .mut_snapshot()
        .mut_unknown_fields()
        .add_varint(1001, 2);
    let mut snapshot = eraftpb::Snapshot::default();
    snapshot.set_data(encode_log_only_snap_data(fsm.peer.region(), &checkpoint));
    snapshot.mut_metadata().set_index(10);
    snapshot.mut_metadata().set_term(6);
    let admission = WitnessMetadataAdmission::default();
    let frontier = admission.capture(|_| {});
    project_witness_snapshot(
        &PreprocessRef::from_peer(&mut fsm.peer),
        &engines.raft,
        &Config::default(),
        &frontier,
        &snapshot,
    )
    .unwrap_err();
    drop(frontier);
    project(&mut fsm, &engines, &[metadata_entry(&checkpoint, 6)]).unwrap_err();
    assert!(fsm.peer.get_store().shard_meta.as_ref().unwrap().marshal() == before);
    assert_eq!(fsm.peer.preprocessed_index, 0);
    mark_shutdown();
}

#[test]
fn test_witness_ready_canonicalizes_trim_over_bound_full_metadata_rewrite() {
    let (engines, mut fsm, _directory) = fixture();
    let metadata = fsm.peer.mut_store().shard_meta.as_mut().unwrap();
    metadata.unconverted_l0s = (1..=32).rev().collect();
    let mut batch = WriteBatch::new();
    write_engine_meta(&mut batch, 1, metadata);
    engines.raft.write(batch).unwrap();
    let mut change = kvengine::new_change_set(1, 1);
    change.set_trim_over_bound(kvenginepb::TableChange::default());
    let ready = committed_ready_with_new_tail(&engines, &mut fsm, vec![metadata_entry(&change, 6)]);
    let config = Config {
        enable_kv_engine_meta_diff: true,
        kv_engine_meta_diff_rewrite_percent: 0,
        ..Default::default()
    };
    let projection = compare_ready_with_config(&engines, &mut fsm, ready, &config);
    let rewritten: kvenginepb::ChangeSet = protobuf::parse_from_bytes(
        projection
            .batch()
            .get_state(1, rfengine::KV_ENGINE_META_KEY)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        rewritten.get_snapshot().get_unconverted_l0s(),
        &(1..=32).collect::<Vec<_>>()
    );
    assert_eq!(
        projection
            .batch()
            .get_state(1, rfengine::KV_ENGINE_META_DIFF_KEY),
        Some(&[][..])
    );
    mark_shutdown();
}

#[test]
fn test_witness_projection_checks_stored_metadata_and_overlay_tombstones() {
    for key in [
        rfengine::KV_ENGINE_META_KEY,
        rfengine::KV_ENGINE_META_DIFF_KEY,
        rfengine::KV_ENGINE_META_SNAP_DIFF_KEY,
    ] {
        let (engines, mut fsm, _directory) = fixture();
        let mut change = kvengine::new_change_set(1, 1);
        change.mut_unknown_fields().add_varint(1000, 7);
        change.mut_unknown_fields().add_varint(1001, 9);
        let value = if key == rfengine::KV_ENGINE_META_DIFF_KEY {
            let mut changes = kvenginepb::ChangeSets::default();
            changes.mut_change_sets().push(change);
            changes.write_to_bytes().unwrap()
        } else {
            change.write_to_bytes().unwrap()
        };
        let mut batch = WriteBatch::new();
        batch.set_state(1, 1, 0, key, &value);
        engines.raft.write(batch).unwrap();
        project(&mut fsm, &engines, &[]).unwrap_err();
        let admission = WitnessMetadataAdmission::default();
        let frontier = admission.capture(|batch| batch.set_state(1, 1, 0, key, &[]));
        validate_stored_metadata(&engines.raft, &frontier, 1).unwrap();
        // Output diffs are checked without sorting or erasing unknown data.
        let mut output = WriteBatch::new();
        output.set_state(1, 1, 0, key, &value);
        canonicalize_witness_ready_metadata(&mut output, &mut []).unwrap_err();
        assert_eq!(output.get_state(1, key), Some(value.as_slice()));
        mark_shutdown();
    }
}

#[test]
fn test_witness_projection_checks_lite_region_and_opaque_merge_source() {
    let (engines, mut fsm, _directory) = fixture();
    let mut region = fsm.peer.region().clone();
    region.mut_peers()[0]
        .mut_unknown_fields()
        .add_varint(1000, 1);
    require_known_region(&region).unwrap_err();
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(1);
    request
        .mut_header()
        .set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    request
        .mut_admin_request()
        .set_cmd_type(AdminCmdType::CommitMerge);
    request
        .mut_admin_request()
        .mut_commit_merge()
        .set_source(super::super::initial_region(1, 10, 10));
    let mut source = super::super::initial_change_set(10, 1).change_set;
    source
        .mut_snapshot()
        .mut_unknown_fields()
        .add_varint(1000, 1);
    request
        .mut_admin_request()
        .mut_commit_merge()
        .set_source_meta(source.write_to_bytes().unwrap());
    let mut entry = Entry::default();
    entry.set_index(6);
    entry.set_term(6);
    entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    entry.set_data(request.write_to_bytes().unwrap().into());
    project(&mut fsm, &engines, &[entry]).unwrap_err();
    assert_eq!(fsm.peer.preprocessed_index, 0);
    mark_shutdown();
}
