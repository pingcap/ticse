// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use super::*;

fn witness_applier() -> Applier {
    let mut region = initial_region(1, 1, 1);
    region.mut_peers()[0].set_is_witness(true);
    Applier::default(
        region.get_peers()[0].clone(),
        region,
        RaftApplyState::new(5, 1),
    )
}

fn admin_request(applier: &Applier, command: AdminCmdType) -> RaftCmdRequest {
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(applier.region_id());
    request
        .mut_header()
        .set_region_epoch(applier.region.get_region_epoch().clone());
    request.mut_admin_request().set_cmd_type(command);
    request
}

fn apply_entry(
    applier: &mut Applier,
    ctx: &mut ApplyContext,
    request: RaftCmdRequest,
    index: u64,
) -> ApplyResult {
    let mut entry = eraftpb::Entry::default();
    entry.set_index(index);
    entry.set_term(1);
    entry.set_data(request.write_to_bytes().unwrap().into());
    ctx.exec_log_index = index;
    ctx.exec_log_term = 1;
    applier.handle_log_only_normal_entry(ctx, &entry)
}

#[test]
fn test_witness_topology_requires_successful_ordered_preprocessing() {
    let (engine, _receiver) = kvengine::test_engine::new_test_engine();
    engine.engine.remove_shard(1);
    let mut ctx = test_util::new_test_apply_ctx(engine.engine.clone());
    let mut applier = witness_applier();
    let original = applier.region.clone();

    // Failed preprocessing must not be replaced by a successful local
    // PrepareMerge merely because W has no files to check.
    applier.handle_msg(&mut ctx, ApplyMsg::PrepareMerge);
    let request = admin_request(&applier, AdminCmdType::PrepareMerge);
    assert!(matches!(
        apply_entry(&mut applier, &mut ctx, request, 6),
        ApplyResult::None
    ));
    assert_eq!(applier.region, original);

    let mut merging = original.clone();
    merging
        .mut_region_epoch()
        .set_version(original.get_region_epoch().get_version() + 1);
    let request = admin_request(&applier, AdminCmdType::PrepareMerge);
    applier.handle_msg(
        &mut ctx,
        ApplyMsg::LogOnlyTopology {
            index: 7,
            result: ExecResult::PrepareMerge {
                region: merging.clone(),
            },
        },
    );
    assert!(matches!(
        apply_entry(&mut applier, &mut ctx, request, 7),
        ApplyResult::Res(ExecResult::PrepareMerge { .. })
    ));
    assert_eq!(applier.region, merging);
    assert_eq!(applier.get_apply_state().get_applied_index(), 7);
    assert!(applier.pending_log_only_topology.is_none());
    assert!(engine.engine.get_shard(1).is_none());

    let mut rolled_back = merging.clone();
    rolled_back
        .mut_region_epoch()
        .set_version(merging.get_region_epoch().get_version() + 1);
    applier.handle_msg(&mut ctx, ApplyMsg::PrepareRollbackMerge(100));
    let request = admin_request(&applier, AdminCmdType::RollbackMerge);
    applier.handle_msg(
        &mut ctx,
        ApplyMsg::LogOnlyTopology {
            index: 8,
            result: ExecResult::RollbackMerge {
                region: rolled_back.clone(),
                commit: 7,
            },
        },
    );
    assert!(matches!(
        apply_entry(&mut applier, &mut ctx, request, 8),
        ApplyResult::Res(ExecResult::RollbackMerge { .. })
    ));
    assert_eq!(applier.region, rolled_back);
    assert!(!applier.is_paused());
    assert!(engine.engine.get_shard(1).is_none());

    // CommitMerge preparation must not load source tables on a Log Store.
    let mut source = kvenginepb::ChangeSet::default();
    source.set_shard_id(2);
    source.mut_snapshot().set_data_sequence(8);
    applier.handle_msg(
        &mut ctx,
        ApplyMsg::PrepareCommitMerge {
            source,
            commit_index: 9,
        },
    );
    assert!(!applier.is_paused());
    let mut merged = rolled_back;
    merged.mut_region_epoch().set_version(4);
    let request = admin_request(&applier, AdminCmdType::CommitMerge);
    applier.handle_msg(
        &mut ctx,
        ApplyMsg::LogOnlyTopology {
            index: 9,
            result: ExecResult::CommitMerge {
                index: 9,
                region: merged.clone(),
                source: initial_region(1, 2, 2),
            },
        },
    );
    assert!(matches!(
        apply_entry(&mut applier, &mut ctx, request, 9),
        ApplyResult::Res(ExecResult::CommitMerge { .. })
    ));
    assert_eq!(applier.region, merged);
    assert!(engine.engine.get_shard(1).is_none());
    assert!(engine.engine.get_shard(2).is_none());
}

#[test]
fn test_witness_restore_control_is_epoch_fenced_and_cleared_on_registration() {
    let (engine, _receiver) = kvengine::test_engine::new_test_engine();
    engine.engine.remove_shard(1);
    let mut ctx = test_util::new_test_apply_ctx(engine.engine.clone());
    let mut applier = witness_applier();
    let mut cs = kvenginepb::ChangeSet::default();
    cs.set_shard_id(1);
    cs.set_shard_ver(applier.region.get_region_epoch().get_version());
    cs.set_sequence(6);
    cs.mut_restore_shard().set_data_sequence(6);
    let mut builder = rlog::CustomBuilder::new();
    builder.set_change_set(&cs);
    let mut request = admin_request(&applier, AdminCmdType::InvalidAdmin);
    request.clear_admin_request();
    request.set_custom_request(builder.build());
    let replay = request.clone();
    applier.handle_msg(
        &mut ctx,
        ApplyMsg::LogOnlyTopology {
            index: 6,
            result: ExecResult::RestoreShard { cs: cs.clone() },
        },
    );
    assert!(matches!(
        apply_entry(&mut applier, &mut ctx, request, 6),
        ApplyResult::Res(ExecResult::RestoreShard { .. })
    ));
    assert_eq!(
        applier.region.get_region_epoch().get_version(),
        cs.shard_ver + 1
    );
    assert_eq!(applier.get_apply_state().get_applied_index(), 6);
    assert!(engine.engine.get_shard(1).is_none());

    // Snapshot registration replaces the pending topology lifetime. An old
    // prepared result cannot rewind the restored Region or leak forever.
    applier.handle_msg(
        &mut ctx,
        ApplyMsg::LogOnlyTopology {
            index: 8,
            result: ExecResult::RestoreShard { cs },
        },
    );
    applier.handle_registration(MsgRegistration {
        peer: applier.peer.clone(),
        term: 2,
        apply_generation: 1,
        apply_state: RaftApplyState::new(7, 2),
        region: applier.region.clone(),
        encryption_state: EncryptionState::Disabled,
    });
    assert!(applier.pending_log_only_topology.is_none());
    assert!(matches!(
        apply_entry(&mut applier, &mut ctx, replay, 8),
        ApplyResult::None
    ));
    assert_eq!(applier.region.get_region_epoch().get_version(), 2);
    assert!(engine.engine.get_shard(1).is_none());
}

#[test]
fn test_stale_registration_is_refused_without_panicking() {
    // A registration below the applier's produced cursor cannot be honoured.
    // It must not crash the apply worker; it marks the applier stopped and
    // keeps the existing state so the inconsistency stays visible.
    let mut applier = witness_applier();
    applier.apply_state = RaftApplyState::new(12, 2);
    applier.apply_generation = 3;

    applier.handle_registration(MsgRegistration {
        peer: applier.peer.clone(),
        term: 2,
        apply_generation: 4,
        apply_state: RaftApplyState::new(6, 2),
        region: applier.region.clone(),
        encryption_state: EncryptionState::Disabled,
    });

    assert!(
        applier.stopped,
        "a stale registration must stop the applier"
    );
    assert_eq!(applier.apply_state.applied_index, 12);
    assert_eq!(applier.apply_generation, 3);
}

#[test]
fn test_witness_split_publishes_children_without_kvengine_shards() {
    let (engine, _receiver) = kvengine::test_engine::new_test_engine();
    engine.engine.remove_shard(1);
    let mut ctx = test_util::new_test_apply_ctx(engine.engine.clone());
    let mut applier = witness_applier();
    let mut request = admin_request(&applier, AdminCmdType::BatchSplit);
    let mut split = kvproto::raft_cmdpb::SplitRequest::default();
    split.set_new_region_id(2);
    split.set_new_peer_ids(vec![2]);
    split.set_split_key(Key::from_raw(b"m").into_encoded());
    request
        .mut_admin_request()
        .mut_splits()
        .mut_requests()
        .push(split);
    let mut cs = kvenginepb::ChangeSet::default();
    cs.set_shard_id(1);
    cs.set_sequence(6);
    applier.handle_msg(
        &mut ctx,
        ApplyMsg::PendingSplit(PendingSplit {
            cs,
            skip_new_shard_ids: vec![],
        }),
    );
    let result = apply_entry(&mut applier, &mut ctx, request, 6);
    let ApplyResult::Res(ExecResult::SplitRegion { regions }) = result else {
        panic!("W did not publish its split children");
    };
    assert_eq!(regions.len(), 2);
    assert!(
        regions
            .iter()
            .all(|region| region.get_peers()[0].get_is_witness())
    );
    assert_eq!(applier.region, *regions.last().unwrap());
    assert!(engine.engine.get_shard(1).is_none());
    assert!(engine.engine.get_shard(2).is_none());
}
