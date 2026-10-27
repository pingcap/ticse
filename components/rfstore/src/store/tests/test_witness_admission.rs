// Copyright 2026 PingCAP, Inc.

use std::collections::BTreeMap;

use protobuf::Message;
use tikv_util::thread_group::{GroupProperties, mark_shutdown, set_properties};
use txn_types::Key;

use super::*;
use crate::store::{
    Engines, PeerFsm, RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM,
    peer_storage::{
        encode_log_only_snap_data, load_engine_meta, load_last_peer_state, load_last_raft_state,
    },
    rlog::CustomBuilder,
    tests::new_test_engines,
};

fn fixture() -> (Engines, PeerFsm, tempfile::TempDir) {
    set_properties(Some(GroupProperties::default()));
    let (engines, directory) = new_test_engines();
    engines.kv.remove_shard(1);
    let mut region = super::super::initial_region(1, 1, 1);
    region.mut_peers()[0].set_is_witness(true);
    region.mut_peers().push(tikv_util::store::new_peer(2, 2));
    region.mut_peers().push(tikv_util::store::new_peer(3, 3));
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
