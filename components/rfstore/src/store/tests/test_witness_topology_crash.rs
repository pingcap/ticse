// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use tikv_util::thread_group::{GroupProperties, mark_shutdown, set_properties};

use super::*;
use crate::store::peer::{PreprocessContext, PreprocessRef, PreprocessScene, ProposalContext};

fn split_entry(region: &Region) -> eraftpb::Entry {
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(1);
    request
        .mut_header()
        .set_region_epoch(region.get_region_epoch().clone());
    request
        .mut_admin_request()
        .set_cmd_type(AdminCmdType::BatchSplit);
    let mut split = kvproto::raft_cmdpb::SplitRequest::default();
    split.set_split_key(Key::from_raw(b"m").into_encoded());
    split.set_new_region_id(2);
    split.set_new_peer_ids(vec![2]);
    request
        .mut_admin_request()
        .mut_splits()
        .mut_requests()
        .push(split);
    let mut entry = eraftpb::Entry::default();
    entry.set_index(6);
    entry.set_term(6);
    entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    entry.set_data(request.write_to_bytes().unwrap().into());
    entry
}

fn preprocess_split(
    engines: &Engines,
    fsm: &mut PeerFsm,
    entry: &eraftpb::Entry,
    scenario: &str,
) -> (rfengine::WriteBatch, ApplyMsgs) {
    let (peer_sender, _) = crate::raft_router_peer_channel(0);
    let router = RaftRouter::new(peer_sender, tikv_util::mpsc::unbounded().0);
    let mut batch = rfengine::WriteBatch::new();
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
    let result =
        PreprocessRef::from_peer(&mut fsm.peer).preprocess_committed_entry(&mut context, entry);
    let expected_restore_replay = get_preprocess_cmd(entry)
        .ok()
        .flatten()
        .and_then(|request| {
            if !request.has_custom_request() {
                return None;
            }
            rlog::CustomRaftLog::new_from_data(request.get_custom_request().get_data())
                .get_change_set()
                .ok()
        })
        .filter(|change| change.has_restore_shard())
        .is_some_and(|change| {
            // After metadata publication but before the control cursor, restore's
            // retained old-version ChangeSet is rejected with an explicit epoch
            // error. Accept that exact replay outcome only after durable metadata
            // proves the restore; every other reported error still fails below.
            let peer_id = fsm.peer.peer_id();
            let Some(metadata) = load_engine_meta(&engines.raft, 1, peer_id) else {
                return false;
            };
            let Some(local) = load_last_peer_state(&engines.raft, peer_id) else {
                return false;
            };
            metadata.id == change.shard_id
                && local.get_region().get_id() == change.shard_id
                && metadata.ver == change.shard_ver + 1
                && metadata.seq >= entry.index
                && metadata.data_sequence >= entry.index
                && metadata.range.outer_start.as_ref()
                    == change.get_restore_shard().get_outer_start()
                && metadata.range.outer_end.as_ref() == change.get_restore_shard().get_outer_end()
                && local.get_state() == kvproto::raft_serverpb::PeerState::Normal
                && local.get_region().get_region_epoch().get_version() == metadata.ver
                && matches!(
                    &result,
                    PreprocessResult::Rejected {
                        reason: RejectedReason::EpochNotMatch,
                        report_err: Some(crate::Error::EpochNotMatch(_, _)),
                    }
                )
        });
    assert!(
        matches!(
            &result,
            PreprocessResult::Ok
                | PreprocessResult::Rejected {
                    report_err: None,
                    ..
                }
        ) || expected_restore_replay,
        "{}: unexpected preprocess result {:?}",
        scenario,
        result
    );
    // In the online path, PeerStorage::handle_raft_ready follows preprocessing
    // in this same IO batch. Restore changes ShardMeta.ver there, so the final
    // Ready state must also be written under the new version before publishing
    // the batch. Stopping after preprocessing alone is not a durable boundary.
    let store = fsm.peer.get_store();
    let mut raft_state = store.raft_state;
    raft_state.last_preprocessed_index = entry.index;
    write_raft_state(
        context.raft_wb,
        fsm.peer.peer_id(),
        store.shard_meta.as_ref().unwrap(),
        &raft_state,
    );
    (batch, messages)
}

#[test]
fn test_witness_topology_crash_child() {
    set_properties(Some(GroupProperties::default()));
    let Ok(marker) = std::env::var("CSE_WITNESS_TOPOLOGY_CRASH_MARKER") else {
        return;
    };
    let phase = std::env::var("CSE_WITNESS_TOPOLOGY_CRASH_PHASE").unwrap();
    let (engines, directory) = crate::store::tests::new_test_engines();
    std::fs::write(marker, directory.path().to_str().unwrap()).unwrap();
    engines.kv.remove_shard(1);
    let mut region = initial_region(1, 1, 1);
    region.mut_peers()[0].set_is_witness(true);
    let entry = split_entry(&region);
    let mut batch = rfengine::WriteBatch::new();
    write_peer_state(
        &mut batch,
        1,
        &region,
        kvproto::raft_serverpb::PeerState::Normal,
        None,
    );
    batch.set_state(
        1,
        1,
        0,
        rfengine::WITNESS_APPLY_STATE_KEY,
        &RaftApplyState::new(5, RAFT_INIT_LOG_TERM).marshal(),
    );
    batch.append_raft_log(1, 1, 0, &entry);
    let state = RaftState {
        last_index: 6,
        commit: 6,
        term: 6,
        vote: 0,
        last_preprocessed_index: 5,
    };
    batch.set_state(1, 1, 0, &rfengine::raft_state_key(1), &state.marshal());
    engines.raft.write(batch).unwrap();
    let mut fsm = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    let (batch, _) = preprocess_split(&engines, &mut fsm, &entry, &format!("split/{phase}/child"));
    if phase != "before-metadata" {
        engines.raft.write(batch).unwrap();
    }
    if phase == "after-control" {
        let mut control = rfengine::WriteBatch::new();
        control.set_state(
            1,
            1,
            0,
            rfengine::WITNESS_APPLY_STATE_KEY,
            &RaftApplyState::new(6, 6).marshal(),
        );
        engines.raft.write(control).unwrap();
    }
    // No destructors, background-worker shutdown, or orderly engine close.
    std::process::exit(86);
}

#[test]
fn test_witness_split_recovers_metadata_control_order_after_crash() {
    set_properties(Some(GroupProperties::default()));
    let parent = ::test_util::temp_dir("witness_topology_crash", true);
    for phase in ["before-metadata", "after-metadata", "after-control"] {
        let marker = parent.path().join(phase);
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "store::apply::witness_topology_crash_tests::test_witness_topology_crash_child",
                "--nocapture",
            ])
            .env("CSE_WITNESS_TOPOLOGY_CRASH_MARKER", &marker)
            .env("CSE_WITNESS_TOPOLOGY_CRASH_PHASE", phase)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let directory = std::path::PathBuf::from(std::fs::read_to_string(marker).unwrap());
        let mut config = rfengine::RfEngineConfig::default();
        config.wal_sync_dir = directory.join("wal").to_str().unwrap().to_owned();
        let raft =
            rfengine::RfEngine::open(&directory.join("rfengine"), &config, Some(&directory), None)
                .unwrap();
        let state = load_last_peer_state(&raft, 1).unwrap();
        let cursor = load_witness_apply_state(&raft, 1).unwrap().unwrap();
        assert_eq!(
            state.get_region().get_region_epoch().get_version(),
            if phase == "before-metadata" { 1 } else { 2 }
        );
        assert_eq!(
            cursor.applied_index,
            if phase == "after-control" { 6 } else { 5 }
        );
        assert_eq!(
            load_last_peer_state(&raft, 2).is_some(),
            phase != "before-metadata"
        );

        // Recreate a W from only durable Region metadata and control cursor.
        // Before metadata persistence the retained committed entry repeats
        // preprocessing. Afterwards the restored epoch already represents
        // the split, so replay must not split or register children twice.
        let (engine, _receiver) = kvengine::test_engine::new_test_engine();
        engine.engine.remove_shard(1);
        let engines = Engines::new(
            engine.engine.clone(),
            raft.clone(),
            tikv_util::mpsc::unbounded(),
            None,
        );
        let mut fsm = PeerFsm::create(
            1,
            &Config::default(),
            engines.clone(),
            state.get_region(),
            tikv_util::worker::dummy_scheduler().0,
        )
        .unwrap();
        let mut applier = Applier::new_from_peer(&fsm);
        if cursor.applied_index < 6 {
            let entry = raft.get_raft_entry(1, 6).unwrap();
            let (batch, messages) =
                preprocess_split(&engines, &mut fsm, &entry, &format!("split/{phase}/replay"));
            if !batch.is_empty() {
                raft.write(batch).unwrap();
            }
            let mut context = test_util::new_test_apply_ctx(engine.engine.clone());
            for message in messages.msgs {
                applier.handle_msg(&mut context, message);
            }
            context.exec_log_index = 6;
            context.exec_log_term = 6;
            applier.handle_log_only_normal_entry(&mut context, &entry);
        }
        assert_eq!(applier.region.get_region_epoch().get_version(), 2);
        assert_eq!(applier.get_apply_state().applied_index, 6);
        assert!(
            load_last_peer_state(&raft, 2)
                .unwrap()
                .get_region()
                .get_peers()[0]
                .get_is_witness()
        );
        assert_eq!(
            load_witness_apply_state(&raft, 2)
                .unwrap()
                .unwrap()
                .applied_index,
            RAFT_INIT_LOG_INDEX
        );
        assert!(engine.engine.get_shard(1).is_none());
        assert!(engine.engine.get_shard(2).is_none());
        drop(applier);
        drop(fsm);
        drop(engines);
        raft.close_writer();
        drop(raft);
        std::fs::remove_dir_all(directory).unwrap();
    }
    mark_shutdown();
}

fn control_entry(
    region: &Region,
    operation: &str,
    index: u64,
    source: Option<(&Region, &kvenginepb::ChangeSet)>,
) -> eraftpb::Entry {
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(region.get_id());
    request
        .mut_header()
        .set_region_epoch(region.get_region_epoch().clone());
    match operation {
        "prepare" => {
            let admin = request.mut_admin_request();
            admin.set_cmd_type(AdminCmdType::PrepareMerge);
            let mut target = initial_region(1, 2, 2);
            target.mut_peers()[0].set_is_witness(true);
            target.set_start_key(Key::from_raw(b"m").into_encoded());
            admin.mut_prepare_merge().set_target(target);
            admin.mut_prepare_merge().set_min_index(6);
        }
        "rollback" => {
            let admin = request.mut_admin_request();
            admin.set_cmd_type(AdminCmdType::RollbackMerge);
            admin.mut_rollback_merge().set_commit(6);
        }
        operation if operation.starts_with("commit") => {
            let (source_region, source_meta) = source.unwrap();
            let admin = request.mut_admin_request();
            admin.set_cmd_type(AdminCmdType::CommitMerge);
            admin.mut_commit_merge().set_source(source_region.clone());
            admin.mut_commit_merge().set_commit(6);
            admin
                .mut_commit_merge()
                .set_source_meta(source_meta.write_to_bytes().unwrap());
        }
        "restore" => {
            let mut change = source.unwrap().1.clone();
            let mut snapshot = change.take_snapshot();
            snapshot.mut_schema_meta().set_restore_version(1);
            change.clear_parent();
            change.set_restore_shard(snapshot);
            let mut builder = rlog::CustomBuilder::new();
            builder.set_change_set(&change);
            request.set_custom_request(builder.build());
        }
        _ => panic!("unexpected topology operation"),
    }
    let mut entry = eraftpb::Entry::default();
    entry.set_index(index);
    entry.set_term(8);
    entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    entry.set_data(request.write_to_bytes().unwrap().into());
    entry
}

fn seed_control_entry(
    engines: &Engines,
    region: &Region,
    entry: &eraftpb::Entry,
    preprocessed: u64,
) {
    let peer_id = region.get_peers()[0].get_id();
    let mut batch = rfengine::WriteBatch::new();
    batch.append_raft_log(peer_id, region.get_id(), 0, entry);
    let state = RaftState {
        last_index: entry.index,
        commit: entry.index,
        term: entry.term,
        vote: 0,
        last_preprocessed_index: preprocessed,
    };
    batch.set_state(
        peer_id,
        region.get_id(),
        0,
        &rfengine::raft_state_key(region.get_region_epoch().get_version()),
        &state.marshal(),
    );
    engines.raft.write(batch).unwrap();
}

fn control_fsm(engines: &Engines, peer_id: u64) -> PeerFsm {
    let state = load_last_peer_state(&engines.raft, peer_id).unwrap();
    let mut peer = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        state.get_region(),
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    if state.get_state() == kvproto::raft_serverpb::PeerState::Merging {
        peer.peer.pending_merge_state = Some(state.get_merge_state().clone());
    }
    peer
}

fn seed_control_fixture(engines: &Engines, operation: &str) -> (PeerFsm, eraftpb::Entry) {
    engines.kv.remove_shard(1);
    let mut source = initial_region(1, 1, 1);
    source.mut_peers()[0].set_is_witness(true);
    source.set_end_key(Key::from_raw(b"m").into_encoded());
    let mut target = initial_region(1, 2, 2);
    target.mut_peers()[0].set_is_witness(true);
    target.set_start_key(source.get_end_key().to_vec());
    let mut source_meta = initial_change_set(1, 1).change_set;
    source_meta.mut_snapshot().set_outer_end(b"m".to_vec());
    let original_source_meta = source_meta.clone();
    let mut target_meta = initial_change_set(2, 1).change_set;
    target_meta.mut_snapshot().set_outer_start(b"m".to_vec());
    let mut batch = rfengine::WriteBatch::new();
    let mut ident = kvproto::raft_serverpb::StoreIdent::default();
    ident.set_store_id(1);
    ident.set_cluster_id(1);
    batch.set_state(
        0,
        0,
        0,
        rfengine::STORE_IDENT_KEY,
        &ident.write_to_bytes().unwrap(),
    );
    for (region, meta) in [(&source, &source_meta), (&target, &target_meta)] {
        let peer_id = region.get_peers()[0].get_id();
        write_peer_state(
            &mut batch,
            peer_id,
            region,
            kvproto::raft_serverpb::PeerState::Normal,
            None,
        );
        write_initial_raft_state(&mut batch, peer_id, region.get_id(), 1, 0);
        write_engine_meta(&mut batch, peer_id, &kvengine::ShardMeta::new(1, meta));
        batch.set_state(
            peer_id,
            region.get_id(),
            0,
            rfengine::WITNESS_APPLY_STATE_KEY,
            &RaftApplyState::new(5, RAFT_INIT_LOG_TERM).marshal(),
        );
    }
    engines.raft.write(batch).unwrap();

    if operation == "rollback" || operation.starts_with("commit") {
        // PrepareMerge is committed before the tested action. Empty user data
        // permits an empty DFS baseline, representing the Full leader's
        // completed initial flush before scheduling CommitMerge.
        let prepare = control_entry(&source, "prepare", 6, None);
        seed_control_entry(engines, &source, &prepare, 5);
        let mut peer = control_fsm(engines, 1);
        let (batch, _) = preprocess_split(engines, &mut peer, &prepare, "seed/prepare");
        engines.raft.write(batch).unwrap();
        drop(peer);
        source = load_last_peer_state(&engines.raft, 1)
            .unwrap()
            .take_region();
        let mut meta = load_engine_meta(&engines.raft, 1, 1).unwrap();
        meta.parent = None;
        meta.seq = 7;
        source_meta = meta.to_change_set();
        let mut batch = rfengine::WriteBatch::new();
        write_engine_meta(&mut batch, 1, &meta);
        batch.append_raft_log(
            1,
            1,
            0,
            &eraftpb::Entry {
                index: 7,
                term: 8,
                ..Default::default()
            },
        );
        let state = RaftState {
            last_index: 7,
            commit: 7,
            term: 8,
            vote: 0,
            last_preprocessed_index: 7,
        };
        batch.set_state(1, 1, 0, &rfengine::raft_state_key(2), &state.marshal());
        batch.set_state(
            1,
            1,
            0,
            rfengine::WITNESS_APPLY_STATE_KEY,
            &RaftApplyState::new(7, 8).marshal(),
        );
        if operation == "commit-lagging" {
            // The target can receive CommitMerge before the local source group
            // has applied PrepareMerge. Its newer tombstone must still win over
            // the source's old ShardMeta version during startup cleanup.
            write_engine_meta(
                &mut batch,
                1,
                &kvengine::ShardMeta::new(1, &original_source_meta),
            );
            batch.set_state(1, 1, 0, &rfengine::region_state_key(2), &[]);
            batch.set_state(1, 1, 0, &rfengine::raft_state_key(2), &[]);
            batch.set_state(
                1,
                1,
                0,
                rfengine::WITNESS_APPLY_STATE_KEY,
                &RaftApplyState::new(5, RAFT_INIT_LOG_TERM).marshal(),
            );
        }
        if operation == "commit-dependent" {
            // An independent child still needs the retired source's history.
            // Recovery must keep its old metadata, logs and object references.
            let mut child = initial_region(1, 3, 3);
            child.mut_peers()[0].set_is_witness(true);
            let mut child_meta = initial_change_set(3, 1).change_set;
            child_meta.set_parent(original_source_meta.clone());
            write_peer_state(
                &mut batch,
                3,
                &child,
                kvproto::raft_serverpb::PeerState::Normal,
                None,
            );
            write_initial_raft_state(&mut batch, 3, 3, 1, 0);
            write_engine_meta(&mut batch, 3, &kvengine::ShardMeta::new(1, &child_meta));
            batch.set_state(
                3,
                3,
                0,
                rfengine::WITNESS_APPLY_STATE_KEY,
                &RaftApplyState::new(5, RAFT_INIT_LOG_TERM).marshal(),
            );
        }
        engines.raft.write(batch).unwrap();
    }
    let (region, index, preprocessed) = if operation.starts_with("commit") {
        (&target, 6, 5)
    } else if operation == "rollback" {
        (&source, 8, 7)
    } else {
        (&source, 6, 5)
    };
    let entry = control_entry(region, operation, index, Some((&source, &source_meta)));
    seed_control_entry(engines, region, &entry, preprocessed);
    (control_fsm(engines, region.get_peers()[0].get_id()), entry)
}

#[test]
fn test_witness_merge_restore_crash_child() {
    set_properties(Some(GroupProperties::default()));
    let Ok(marker) = std::env::var("CSE_WITNESS_CONTROL_CRASH_MARKER") else {
        return;
    };
    let phase = std::env::var("CSE_WITNESS_CONTROL_CRASH_PHASE").unwrap();
    let operation = std::env::var("CSE_WITNESS_CONTROL_CRASH_OPERATION").unwrap();
    let (engines, directory) = crate::store::tests::new_test_engines();
    std::fs::write(marker, directory.path().to_str().unwrap()).unwrap();
    let (mut peer, entry) = seed_control_fixture(&engines, &operation);
    let (batch, _) = preprocess_split(
        &engines,
        &mut peer,
        &entry,
        &format!("{operation}/{phase}/child"),
    );
    if phase == "after-apply" {
        engines.raft.apply(&batch);
    } else if phase != "before-metadata" {
        engines.raft.write(batch).unwrap();
    }
    if phase == "after-control" {
        let mut batch = rfengine::WriteBatch::new();
        batch.set_state(
            peer.peer.peer_id(),
            peer.region_id(),
            0,
            rfengine::WITNESS_APPLY_STATE_KEY,
            &RaftApplyState::new(entry.index, entry.term).marshal(),
        );
        engines.raft.write(batch).unwrap();
    }
    std::process::exit(86);
}

#[test]
fn test_witness_merge_restore_recovers_control_and_source_lifecycle_after_crash() {
    set_properties(Some(GroupProperties::default()));
    use kvengine::MetaIterator;
    use kvproto::raft_serverpb::PeerState;

    let parent = ::test_util::temp_dir("witness_control_crash", true);
    for operation in [
        "prepare",
        "rollback",
        "commit",
        "commit-lagging",
        "commit-dependent",
        "restore",
    ] {
        for phase in [
            "before-metadata",
            "after-apply",
            "after-metadata",
            "after-control",
        ] {
            let marker = parent.path().join(format!("{operation}-{phase}"));
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "store::apply::witness_topology_crash_tests::test_witness_merge_restore_crash_child", "--nocapture"])
                .env("CSE_WITNESS_CONTROL_CRASH_MARKER", &marker)
                .env("CSE_WITNESS_CONTROL_CRASH_OPERATION", operation)
                .env("CSE_WITNESS_CONTROL_CRASH_PHASE", phase).output().unwrap();
            assert_eq!(
                output.status.code(),
                Some(86),
                "{operation}/{phase}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let directory = std::path::PathBuf::from(std::fs::read_to_string(marker).unwrap());
            let mut config = rfengine::RfEngineConfig::default();
            config.wal_sync_dir = directory.join("wal").to_str().unwrap().to_owned();
            let raft = rfengine::RfEngine::open(
                &directory.join("rfengine"),
                &config,
                Some(&directory),
                None,
            )
            .unwrap();
            let persisted = matches!(phase, "after-metadata" | "after-control");
            let subject = if operation.starts_with("commit") {
                2
            } else {
                1
            };
            let action_index = if operation == "rollback" { 8 } else { 6 };
            let expected_version = match operation {
                "prepare" | "restore" => {
                    if persisted {
                        2
                    } else {
                        1
                    }
                }
                "rollback" => {
                    if persisted {
                        3
                    } else {
                        2
                    }
                }
                _ => {
                    if persisted {
                        3
                    } else {
                        1
                    }
                }
            };
            let local = load_last_peer_state(&raft, subject).unwrap();
            assert_eq!(
                local.get_region().get_region_epoch().get_version(),
                expected_version,
                "{operation}/{phase}"
            );
            assert!(
                load_peer_raft_state(&raft, subject, expected_version).is_some(),
                "{}/{}: missing versioned Ready state after reopen",
                operation,
                phase
            );
            let cursor = load_witness_apply_state(&raft, subject).unwrap().unwrap();
            assert_eq!(
                cursor.applied_index,
                if phase == "after-control" {
                    action_index
                } else if operation == "rollback" {
                    7
                } else {
                    5
                }
            );

            // Use the actual startup metadata iterator, including parent graph
            // reconstruction and source tombstone cleanup before W is skipped.
            let mut recover = RecoverHandler::new(raft.clone());
            recover
                .iterate(|_| panic!("a W metadata record was materialized as user data"))
                .unwrap();
            if operation.starts_with("commit") && persisted {
                let source = load_last_peer_state(&raft, 1).unwrap();
                assert_eq!(source.get_state(), PeerState::Tombstone);
                if operation == "commit-dependent" {
                    assert!(raft.has_dependents(1));
                    assert!(raft.get_raft_entry(1, 6).is_some());
                    assert!(load_raft_engine_meta(&raft, 1).is_some());
                } else {
                    assert!(!raft.get_region_peer_map().contains_key(&1));
                    assert!(raft.get_raft_entry(1, 6).is_none());
                }
            }
            let (engine, _receiver) = kvengine::test_engine::new_test_engine();
            engine.engine.remove_shard(1);
            let engines = Engines::new(
                engine.engine.clone(),
                raft.clone(),
                tikv_util::mpsc::unbounded(),
                None,
            );
            let mut fsm = control_fsm(&engines, subject);
            let mut applier = Applier::new_from_peer(&fsm);
            if cursor.applied_index < action_index {
                let entry = raft.get_raft_entry(subject, action_index).unwrap();
                let (batch, messages) = preprocess_split(
                    &engines,
                    &mut fsm,
                    &entry,
                    &format!("{operation}/{phase}/replay"),
                );
                if !batch.is_empty() {
                    raft.write(batch).unwrap();
                }
                let mut context = test_util::new_test_apply_ctx(engine.engine.clone());
                for message in messages.msgs {
                    applier.handle_msg(&mut context, message);
                }
                context.exec_log_index = action_index;
                context.exec_log_term = entry.term;
                let result = applier.handle_log_only_normal_entry(&mut context, &entry);
                if operation == "restore" && persisted {
                    assert!(
                        matches!(result, ApplyResult::None),
                        "durable restore replay must not repeat a topology result"
                    );
                }
            }
            assert_eq!(
                applier.region.get_region_epoch().get_version(),
                if matches!(operation, "prepare" | "restore") {
                    2
                } else {
                    3
                },
                "{operation}/{phase}"
            );
            assert_eq!(
                applier.get_apply_state().applied_index,
                action_index,
                "{operation}/{phase}"
            );
            assert_eq!(
                load_last_peer_state(&raft, subject).unwrap().get_state(),
                if operation == "prepare" {
                    PeerState::Merging
                } else {
                    PeerState::Normal
                }
            );
            if operation.starts_with("commit") {
                assert_eq!(
                    load_last_peer_state(&raft, 1).unwrap().get_state(),
                    PeerState::Tombstone
                );
            }
            if operation == "restore" && persisted {
                // This is the stale-epoch replay accepted by the helper above.
                // Startup has already installed exactly the restored Region in
                // the Peer FSM and RegionMap; the replay only acknowledges its
                // missing control cursor and never repeats restore side effects.
                let local = load_last_peer_state(&raft, subject).unwrap();
                assert_eq!(fsm.peer.region(), local.get_region());
                assert_eq!(&applier.region, local.get_region());
                let meta = load_engine_meta(&raft, 1, subject).unwrap();
                assert_eq!(meta.id, subject);
                assert_eq!(meta.ver, 2);
                assert!(meta.seq >= action_index && meta.data_sequence >= action_index);
                let raft_context = crate::store::tests::new_test_raft_ctx(engines.clone(), None);
                let store_meta = std::sync::Arc::new(std::sync::Mutex::new(StoreMeta::new(16)));
                let mut store_context = crate::store::store_fsm::StoreContext::new(
                    raft_context,
                    store_meta,
                    Default::default(),
                );
                store_context
                    .store_meta
                    .lock()
                    .unwrap()
                    .region_map
                    .put(local.get_region().clone());
                let applied = crate::store::MsgApplyResult {
                    peer_id: fsm.peer.peer_id(),
                    apply_generation: 0,
                    results: Default::default(),
                    apply_state: applier.get_apply_state(),
                    metrics: Default::default(),
                    bucket_stat: None,
                    encryption_paused_index: None,
                };
                fsm.peer.post_apply(&mut store_context.raft_ctx, &applied);
                raft.write(std::mem::take(&mut store_context.raft_ctx.raft_wb))
                    .unwrap();
                assert_eq!(fsm.peer.get_store().applied_index(), action_index);
                assert_eq!(
                    store_context
                        .store_meta
                        .lock()
                        .unwrap()
                        .region_map
                        .get(subject),
                    Some(fsm.peer.region())
                );
                assert_eq!(
                    load_witness_apply_state(&raft, subject)
                        .unwrap()
                        .unwrap()
                        .applied_index,
                    action_index
                );
                let reopened = control_fsm(&engines, subject);
                assert_eq!(reopened.peer.region(), local.get_region());
                assert_eq!(reopened.peer.get_store().applied_index(), action_index);
            }
            assert!(engine.engine.get_shard(1).is_none());
            assert!(engine.engine.get_shard(2).is_none());
            drop(applier);
            drop(fsm);
            drop(engines);
            raft.close_writer();
            drop(raft);
            std::fs::remove_dir_all(directory).unwrap();
        }
    }
    mark_shutdown();
}
