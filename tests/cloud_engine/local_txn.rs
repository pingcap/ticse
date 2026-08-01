// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryFrom,
    error::Error as StdError,
    sync::{Arc, Barrier},
    thread,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use futures::executor::block_on;
use kvproto::{
    kvrpcpb::IsolationLevel,
    metapb::Region,
    table_grouppb::{
        CapacityBudget, CapacityLimitAction, CapacityState, CapacityStatus, PlacementIntent,
        SplitPolicy, SplitPolicyMode, TableGroup, TableGroupIdentity, TableGroupMember,
        TableGroupMembership, TableGroupOperation, TableGroupOperationKind,
        TableGroupRegionBinding, TableGroupState,
    },
};
use pd_client::PdClient;
use raftstore::coprocessor::RegionInfoProvider;
use test_cloud_server::{ServerCluster, alloc_node_id_vec};
use test_pd_client::PdClientExt;
use tikv::{
    config::TikvConfig,
    storage::{
        local_txn::{
            BeginRequest, CapacityFailure, CatalogTransitionRequest, CommitKind, Error,
            LocalTransaction, LocalTransactionHandle, PessimisticLockIntent,
            PessimisticLockRequest, PostApplyPinStatus, ScanRequest, TransactionMode,
        },
        table_group_codec::TableGroupKeyCodec,
    },
};
use tikv_util::{
    codec::bytes::encode_bytes,
    config::{ReadableDuration, ReadableSize},
};
use txn_types::Key;

use crate::{i_to_key, i_to_val};

const WAIT_TIMEOUT: Duration = Duration::from_secs(20);
const KEYSPACE_ID: u32 = 42;
const TABLE_GROUP_ID: u64 = 4_242;

pub(super) fn configure_local_transactions(_: u16, config: &mut TikvConfig) {
    config.raft_store.table_group.enabled = true;
    config.raft_store.table_group.refresh_interval = ReadableDuration::millis(100);
    config.raft_store.table_group.negative_cache_ttl = ReadableDuration::millis(100);
    config.raft_store.table_group.retry_initial_backoff = ReadableDuration::millis(50);
    config.raft_store.table_group.retry_max_backoff = ReadableDuration::millis(100);
    config.raft_store.table_group.capacity_sampling_enabled = true;
    config.raft_store.table_group.capacity_sample_max_age = ReadableDuration::secs(2);
    config.raft_store.table_group.minimum_recovery_throughput = ReadableSize::mb(1);
    config.raft_store.pd_heartbeat_tick_interval = ReadableDuration::secs(1);

    config.storage.local_transaction.enabled = true;
    config.storage.local_transaction.measurement_enabled = true;
    config.storage.local_transaction.timestamp_lease_windows = 1;
    config.storage.local_transaction.timestamp_lease_count = 32_768;
    config.storage.local_transaction.id_lease_windows = 1;
    config.storage.local_transaction.id_lease_count = 16_384;
    config.storage.local_transaction.max_evidence_samples = 128;
}

fn exact_keyspace_region(
    cluster: &ServerCluster,
    keyspace_id: u32,
    replica_count: usize,
) -> Region {
    let (raw_start, raw_end) = ApiV2::get_txn_keyspace_range(keyspace_id);
    let client = cluster.new_client();
    client.try_split_by_pd(&raw_start, 10).unwrap();
    client.try_split_by_pd(&raw_end, 10).unwrap();
    cluster.wait_region_replicated(&raw_start, replica_count);

    let region = cluster
        .get_pd_client()
        .get_region(&encode_bytes(&raw_start))
        .unwrap();
    assert_eq!(region.get_start_key(), encode_bytes(&raw_start));
    assert_eq!(region.get_end_key(), encode_bytes(&raw_end));
    assert_eq!(region.get_peers().len(), replica_count);
    region
}

fn table_group(region: &Region, metadata_version: u64, state: TableGroupState) -> TableGroup {
    let mut identity = TableGroupIdentity::default();
    identity.set_keyspace_id(KEYSPACE_ID);
    identity.set_table_group_id(TABLE_GROUP_ID);

    let mut membership = TableGroupMembership::default();
    membership.set_version(1);

    let mut binding = TableGroupRegionBinding::default();
    binding.set_region_id(region.get_id());
    binding.set_region_epoch(region.get_region_epoch().clone());
    binding.set_shard_id(region.get_id());
    binding.set_applied_metadata_version(metadata_version.saturating_sub(1));

    let mut split_policy = SplitPolicy::default();
    split_policy.set_mode(SplitPolicyMode::SplitPolicyModeForbid);

    let mut budget = CapacityBudget::default();
    budget.set_max_data_bytes(1 << 50);
    budget.set_max_write_bytes_per_second(1 << 40);
    budget.set_max_requests_per_second(1 << 30);
    budget.set_max_raft_log_bytes(1 << 50);
    budget.set_max_snapshot_bytes(1 << 50);
    budget.set_max_recovery_seconds(1 << 30);
    budget.set_limit_action(CapacityLimitAction::CapacityLimitActionReject);

    let mut capacity_status = CapacityStatus::default();
    capacity_status.set_state(CapacityState::CapacityStateHealthy);

    let mut placement = PlacementIntent::default();
    placement.set_replica_count(region.get_peers().len() as u32);

    let mut group = TableGroup::default();
    group.set_identity(identity);
    group.set_metadata_version(metadata_version);
    group.set_status_version(metadata_version);
    group.set_state(state);
    group.set_active_membership(membership);
    group.set_region_binding(binding);
    group.set_split_policy(split_policy);
    group.set_capacity_budget(budget);
    group.set_capacity_status(capacity_status);
    group.set_placement_intent(placement);

    if state == TableGroupState::TableGroupStateCreating {
        let mut operation = TableGroupOperation::default();
        operation.set_token(b"local-transaction-integration".to_vec());
        operation.set_kind(TableGroupOperationKind::TableGroupOperationKindCreate);
        operation.set_base_metadata_version(metadata_version - 1);
        operation.set_target_metadata_version(metadata_version);
        group.set_pending_operation(operation);
    }
    group
}

fn prepared_table_group(region: &Region) -> TableGroup {
    let mut group = table_group(
        region,
        3,
        TableGroupState::TableGroupStateUpdatingMembership,
    );
    let mut prepared_membership = TableGroupMembership::default();
    prepared_membership.set_version(2);
    let mut member = TableGroupMember::default();
    member.set_table_id(1_001);
    member.mut_index_ids().extend([2_001, 2_002]);
    prepared_membership.mut_members().push(member);
    group.set_prepared_membership(prepared_membership);

    let mut operation = TableGroupOperation::default();
    operation.set_token(b"catalog-transition-integration".to_vec());
    operation.set_kind(TableGroupOperationKind::TableGroupOperationKindUpdateMembership);
    operation.set_base_metadata_version(2);
    operation.set_target_metadata_version(3);
    group.set_pending_operation(operation);
    group
}

fn wait_for_applied_mirror(cluster: &ServerCluster, region_id: u64, metadata_version: u64) {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        let applied_everywhere = cluster.get_nodes().into_iter().all(|node_id| {
            cluster
                .get_region_info_accessor(node_id)
                .find_region_by_id(region_id)
                .is_some_and(|region| {
                    region.region.has_table_group()
                        && region
                            .region
                            .get_table_group()
                            .get_applied_metadata_version()
                            == metadata_version
                })
        });
        if applied_everywhere {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "Table Group mirror did not reach metadata version {}",
            metadata_version,
        );
        thread::sleep(Duration::from_millis(50));
    }
}

pub(super) fn install_active_table_group(cluster: &ServerCluster, replica_count: usize) -> Region {
    let region = exact_keyspace_region(cluster, KEYSPACE_ID, replica_count);
    let pd_client = cluster.get_pd_client();

    pd_client.put_table_group(table_group(
        &region,
        1,
        TableGroupState::TableGroupStateCreating,
    ));
    wait_for_applied_mirror(cluster, region.get_id(), 1);

    pd_client.put_table_group(table_group(
        &region,
        2,
        TableGroupState::TableGroupStateActive,
    ));
    wait_for_applied_mirror(cluster, region.get_id(), 2);
    region
}

fn key(suffix: &[u8]) -> Key {
    let mut raw = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
    raw.extend_from_slice(suffix);
    Key::from_raw(&raw)
}

pub(super) fn request(region_id: u64, mode: TransactionMode) -> BeginRequest {
    BeginRequest::new(region_id, mode, IsolationLevel::Si)
}

pub(super) fn wait_for_begin(
    runtime: &LocalTransactionHandle,
    request: BeginRequest,
) -> Box<dyn LocalTransaction> {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        match block_on(runtime.begin(request)) {
            Ok(transaction) => return transaction,
            Err(
                Error::Registry { .. }
                | Error::RegionUnavailable
                | Error::NotLocalLeader
                | Error::StalePin { .. }
                | Error::Capacity {
                    failure: CapacityFailure::Unknown,
                },
            ) => {}
            Err(error) => panic!("local transaction begin failed permanently: {}", error),
        }
        assert!(
            Instant::now() < deadline,
            "local transaction runtime did not become ready"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn wait_for_catalog_transition(
    runtime: &LocalTransactionHandle,
    request: CatalogTransitionRequest,
) -> Box<dyn LocalTransaction> {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        match block_on(runtime.begin_catalog_transition(request.clone())) {
            Ok(transaction) => return transaction,
            Err(
                Error::Registry { .. }
                | Error::RegionUnavailable
                | Error::NotLocalLeader
                | Error::StalePin { .. }
                | Error::Capacity {
                    failure: CapacityFailure::Unknown,
                },
            ) => {}
            Err(error) => panic!("catalog transition begin failed permanently: {}", error),
        }
        assert!(
            Instant::now() < deadline,
            "catalog transition runtime did not become ready"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn assert_one_pc(result: tikv::storage::local_txn::CommitResult) {
    assert_eq!(result.kind(), CommitKind::OnePhase);
    assert!(result.used_one_pc());
    assert!(result.applied());
    assert_eq!(result.participant_count(), 1);
    assert!(!result.commit_ts().unwrap().is_zero());
    assert_eq!(result.post_apply_pin(), PostApplyPinStatus::Current);
}

#[test]
fn local_transaction_composes_storage_capacity_and_restart() {
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, configure_local_transactions);
    cluster.wait_region_replicated(&[], 1);

    // Establish the exact whole-keyspace Region and wait for production mirror
    // and capacity publication before measuring transaction behavior.
    let region = install_active_table_group(&cluster, 1);
    let runtime = cluster.get_local_transaction(node_id).unwrap();
    let budget = block_on(runtime.prefetch_leases()).unwrap();
    assert_eq!(budget.timestamp_values, 32_768);
    assert_eq!(budget.object_ids, 16_384);
    let ready = wait_for_begin(
        &runtime,
        request(region.get_id(), TransactionMode::Optimistic),
    );
    assert_eq!(ready.group().keyspace_id(), KEYSPACE_ID);
    assert_eq!(ready.group().table_group_id(), TABLE_GROUP_ID);
    assert_eq!(ready.group().region_id(), region.get_id());
    assert_eq!(ready.group().shard_id(), region.get_id());
    assert_eq!(ready.group().region_epoch(), region.get_region_epoch());
    block_on(ready.rollback()).unwrap();

    // Exercise successful optimistic and pessimistic multi-key 1PC, reads,
    // scans, and rollback inside one evidence epoch.
    let epoch = runtime.start_measurement().unwrap();
    let first = key(b"a");
    let second = key(b"b");
    let mut optimistic =
        block_on(runtime.begin(request(region.get_id(), TransactionMode::Optimistic))).unwrap();
    optimistic.put(first.clone(), b"one".to_vec()).unwrap();
    optimistic.put(second.clone(), b"two".to_vec()).unwrap();
    assert_one_pc(block_on(optimistic.commit()).unwrap());

    let mut reader =
        block_on(runtime.begin(request(region.get_id(), TransactionMode::Optimistic))).unwrap();
    assert_eq!(
        block_on(reader.get(first.clone())).unwrap(),
        Some(b"one".to_vec())
    );
    let rows = block_on(reader.scan(ScanRequest {
        start_key: key(b"a"),
        end_key: key(b"z"),
        limit: 10,
        reverse: false,
    }))
    .unwrap();
    assert_eq!(
        rows.iter()
            .map(|(_, value)| value.as_slice())
            .collect::<Vec<_>>(),
        vec![b"one".as_slice(), b"two".as_slice()]
    );
    let read_only = block_on(reader.commit()).unwrap();
    assert_eq!(read_only.kind(), CommitKind::ReadOnly);
    assert_eq!(read_only.participant_count(), 0);

    let third = key(b"c");
    let fourth = key(b"d");
    let mut pessimistic =
        block_on(runtime.begin(request(region.get_id(), TransactionMode::Pessimistic))).unwrap();
    let start_ts = pessimistic.start_ts();
    block_on(
        pessimistic.acquire_pessimistic_locks(
            PessimisticLockRequest::with_intents(
                vec![
                    PessimisticLockIntent::new(third.clone(), false, true).unwrap(),
                    PessimisticLockIntent::new(fourth.clone(), false, true).unwrap(),
                ],
                third.clone(),
                start_ts,
                3_000,
                None,
            )
            .unwrap(),
        ),
    )
    .unwrap();
    pessimistic.put(third, b"three".to_vec()).unwrap();
    pessimistic.put(fourth, b"four".to_vec()).unwrap();
    assert_one_pc(block_on(pessimistic.commit()).unwrap());

    let mut rolled_back =
        block_on(runtime.begin(request(region.get_id(), TransactionMode::Optimistic))).unwrap();
    rolled_back
        .put(key(b"rolled-back"), b"discarded".to_vec())
        .unwrap();
    block_on(rolled_back.rollback()).unwrap();

    let evidence = runtime.stop_measurement(epoch).unwrap();
    assert!(evidence.measurement_valid);
    assert_eq!(evidence.transactions_begun, 4);
    assert_eq!(evidence.transactions_committed, 3);
    assert_eq!(evidence.transactions_rolled_back, 1);
    assert_eq!(evidence.one_pc_commits, 2);
    assert_eq!(evidence.participant_total, 2);
    assert_eq!(evidence.two_pc_commits, 0);
    assert_eq!(evidence.non_raft_internal_rpcs, 0);
    assert_eq!(evidence.lease_refills, 0);
    assert_eq!(evidence.errors, 0);

    // A transaction that started before a newer committed write observes the
    // existing MVCC write-conflict error rather than a false 1PC success.
    let conflict_key = key(b"conflict");
    let mut stale =
        block_on(runtime.begin(request(region.get_id(), TransactionMode::Optimistic))).unwrap();
    let mut winner =
        block_on(runtime.begin(request(region.get_id(), TransactionMode::Optimistic))).unwrap();
    winner
        .put(conflict_key.clone(), b"winner".to_vec())
        .unwrap();
    assert_one_pc(block_on(winner.commit()).unwrap());
    stale.put(conflict_key.clone(), b"stale".to_vec()).unwrap();
    let conflict = match block_on(stale.commit()) {
        Ok(result) => panic!("stale transaction unexpectedly committed: {:?}", result),
        Err(error) => error,
    };
    assert!(matches!(
        conflict,
        Error::Storage { .. } | Error::StorageShared { .. }
    ));
    assert!(!conflict.is_undetermined());
    assert!(StdError::source(&conflict).is_some());

    let mut verify =
        block_on(runtime.begin(request(region.get_id(), TransactionMode::Optimistic))).unwrap();
    assert_eq!(
        block_on(verify.get(conflict_key)).unwrap(),
        Some(b"winner".to_vec())
    );
    assert_eq!(block_on(verify.get(key(b"rolled-back"))).unwrap(), None);
    block_on(verify.rollback()).unwrap();

    // Restart creates a new Starting runtime, rejects use before refetch, and
    // recovers the exact durable Table Group mirror before admitting work.
    let old_runtime = runtime.clone();
    drop(runtime);
    cluster.restart_node(node_id, Duration::ZERO, false, |_, _| {});
    assert!(matches!(
        block_on(old_runtime.begin(request(region.get_id(), TransactionMode::Optimistic,))),
        Err(Error::ShuttingDown)
    ));
    let restarted = cluster.get_local_transaction(node_id).unwrap();
    assert!(matches!(
        block_on(restarted.begin(request(region.get_id(), TransactionMode::Optimistic,))),
        Err(Error::NotReady { .. })
    ));
    block_on(restarted.prefetch_leases()).unwrap();
    let recovered = wait_for_begin(
        &restarted,
        request(region.get_id(), TransactionMode::Optimistic),
    );
    assert_eq!(recovered.group().table_group_id(), TABLE_GROUP_ID);
    assert_eq!(recovered.group().region_id(), region.get_id());
    assert_eq!(recovered.group().shard_id(), region.get_id());
    block_on(recovered.rollback()).unwrap();
    cluster.stop();
}

#[test]
fn catalog_transition_composes_prepared_authority_and_strict_one_pc() {
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, configure_local_transactions);
    cluster.wait_region_replicated(&[], 1);

    // Establish the durable base mirror and wait for the production capacity
    // sample used by both ordinary and transition admission.
    let region = install_active_table_group(&cluster, 1);
    let runtime = cluster.get_local_transaction(node_id).unwrap();
    block_on(runtime.prefetch_leases()).unwrap();
    let prepared = prepared_table_group(&region);
    cluster.get_pd_client().put_table_group(prepared.clone());
    let transition_request = CatalogTransitionRequest::new(
        region.get_id(),
        b"catalog-transition-integration".to_vec(),
        2,
        3,
        1,
        2,
        TransactionMode::Optimistic,
    )
    .unwrap();
    let mut transition = wait_for_catalog_transition(&runtime, transition_request.clone());
    assert!(matches!(
        block_on(runtime.begin(request(region.get_id(), TransactionMode::Optimistic))),
        Err(Error::Registry { .. })
    ));

    // Commit one catalog record through the public erased U4 interface while
    // PREPARED keeps the durable mirror at the base metadata version.
    let codec = TableGroupKeyCodec::new(KEYSPACE_ID, TABLE_GROUP_ID).unwrap();
    let catalog_key = codec.catalog_root_key().unwrap();
    transition
        .insert(catalog_key.clone(), b"staged-catalog".to_vec())
        .unwrap();
    assert_one_pc(block_on(transition.commit()).unwrap());

    let mut transition_reader = wait_for_catalog_transition(&runtime, transition_request);
    assert_eq!(
        block_on(transition_reader.get(catalog_key.clone())).unwrap(),
        Some(b"staged-catalog".to_vec())
    );
    assert_eq!(
        block_on(transition_reader.commit()).unwrap().kind(),
        CommitKind::ReadOnly
    );

    // PD ACTIVE is the only authority state that advances the mirror. The
    // resulting ordinary Ready pin sees the catalog mutation committed above.
    let target_membership = prepared.get_prepared_membership().clone();
    let mut active = prepared;
    active.set_metadata_version(4);
    active.set_status_version(4);
    active.set_state(TableGroupState::TableGroupStateActive);
    active.set_active_membership(target_membership);
    active.clear_prepared_membership();
    active.clear_pending_operation();
    cluster.get_pd_client().put_table_group(active);
    wait_for_applied_mirror(&cluster, region.get_id(), 4);

    let mut ordinary = wait_for_begin(
        &runtime,
        request(region.get_id(), TransactionMode::Optimistic),
    );
    assert_eq!(
        block_on(ordinary.get(catalog_key)).unwrap(),
        Some(b"staged-catalog".to_vec())
    );
    assert_eq!(
        block_on(ordinary.commit()).unwrap().kind(),
        CommitKind::ReadOnly
    );
    cluster.stop();
}

#[test]
fn concurrent_reads_do_not_force_strict_one_pc_fallback() {
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, configure_local_transactions);
    cluster.wait_region_replicated(&[], 1);
    let region = install_active_table_group(&cluster, 1);
    let runtime = cluster.get_local_transaction(node_id).unwrap();
    block_on(runtime.prefetch_leases()).unwrap();
    let seed_key = key(b"concurrent-seed");
    let mut seed = wait_for_begin(
        &runtime,
        request(region.get_id(), TransactionMode::Optimistic),
    );
    seed.put(seed_key.clone(), b"seed".to_vec()).unwrap();
    assert_one_pc(block_on(seed.commit()).unwrap());

    let region_id = region.get_id();
    let barrier = Arc::new(Barrier::new(16));
    let handles = (0..16)
        .map(|worker| {
            let runtime = runtime.clone();
            let barrier = barrier.clone();
            let seed_key = seed_key.clone();
            thread::spawn(move || {
                let mut transaction =
                    block_on(runtime.begin(request(region_id, TransactionMode::Optimistic)))
                        .unwrap();
                assert_eq!(
                    block_on(transaction.get(seed_key)).unwrap(),
                    Some(b"seed".to_vec())
                );
                transaction
                    .put(
                        key(format!("concurrent-{worker:02}").as_bytes()),
                        vec![u8::try_from(worker).unwrap()],
                    )
                    .unwrap();
                barrier.wait();
                block_on(transaction.commit()).unwrap()
            })
        })
        .collect::<Vec<_>>();
    for handle in handles {
        assert_one_pc(handle.join().unwrap());
    }
    cluster.stop();
}

#[test]
fn active_local_transaction_blocks_leader_transfer_until_release() {
    let node_ids = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(node_ids, configure_local_transactions);
    cluster.wait_region_replicated(&[], 3);
    let region = install_active_table_group(&cluster, 3);

    for node_id in cluster.get_nodes() {
        let runtime = cluster.get_local_transaction(node_id).unwrap();
        block_on(runtime.prefetch_leases()).unwrap();
    }

    // Pin on the original leader and ask PD to transfer leadership. The
    // Region-local transaction must fence every retry until its handle is
    // released.
    let old_leader = cluster.leader_of_region(region.get_id()).unwrap();
    let old_node = cluster
        .get_server_node_id(old_leader.get_store_id())
        .unwrap();
    let old_runtime = cluster.get_local_transaction(old_node).unwrap();
    let pinned = wait_for_begin(
        &old_runtime,
        request(region.get_id(), TransactionMode::Optimistic),
    );
    let new_leader = cluster.get_other_peer(region.get_id()).unwrap();
    let new_node = cluster
        .get_server_node_id(new_leader.get_store_id())
        .unwrap();
    cluster
        .get_pd_client()
        .transfer_leader(region.get_id(), new_leader.clone(), Vec::new());
    let fence_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < fence_deadline {
        assert_eq!(
            cluster.leader_of_region(region.get_id()),
            Some(old_leader.clone()),
            "active local transaction did not fence leader transfer"
        );
        thread::sleep(Duration::from_millis(50));
    }
    block_on(pinned.rollback()).unwrap();

    // The pending PD operator retries after the transaction releases its
    // Region guard, so leadership can then move without manual state repair.
    assert!(cluster.wait_leader(region.get_id(), new_leader.clone(), WAIT_TIMEOUT));

    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        let old_is_follower = cluster
            .get_region_info_accessor(old_node)
            .find_region_by_id(region.get_id())
            .is_some_and(|info| !info.is_leader());
        let new_is_leader = cluster
            .get_region_info_accessor(new_node)
            .find_region_by_id(region.get_id())
            .is_some_and(|info| info.is_leader());
        if old_is_follower && new_is_leader {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "local leader roles did not converge"
        );
        thread::sleep(Duration::from_millis(50));
    }

    let new_runtime = cluster.get_local_transaction(new_node).unwrap();
    let current = wait_for_begin(
        &new_runtime,
        request(region.get_id(), TransactionMode::Optimistic),
    );
    assert_eq!(current.group().region_id(), region.get_id());
    assert_eq!(current.group().shard_id(), region.get_id());
    block_on(current.rollback()).unwrap();
    assert_eq!(old_runtime.evidence().non_raft_internal_rpcs, 0);
    assert_eq!(new_runtime.evidence().non_raft_internal_rpcs, 0);
    cluster.stop();
}

#[test]
fn disabled_local_transactions_preserve_ordinary_storage() {
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, |_, _| {});
    cluster.wait_region_replicated(&[], 1);
    assert!(cluster.get_local_transaction(node_id).is_none());

    let mut client = cluster.new_client();
    let commit_ts = client.put_kv(0..1, i_to_key, i_to_val);
    assert_eq!(
        client
            .get_key_version(&i_to_key(0), commit_ts.into_inner())
            .unwrap(),
        Some(i_to_val(0))
    );
    cluster.stop();
}

mod gate_f1 {
    use std::{
        collections::HashMap,
        convert::TryFrom,
        env, fs,
        path::PathBuf,
        sync::{
            Arc, Barrier,
            atomic::{AtomicU64, AtomicUsize, Ordering},
        },
    };

    use rfstore::store::table_group::CapacityObservationState;
    use serde_json::{Value, json};

    use super::*;

    const CLIENTS: usize = 16;
    const WAREHOUSES: usize = 100;
    const FORMAL_WARM_UP_SECONDS: u64 = 600;
    const FORMAL_MEASUREMENT_SECONDS: u64 = 1_800;
    const DEFAULT_LOAD_CAP_PER_MINUTE: f64 = 84_000.0;
    const DEFAULT_RAW_SAMPLE_LIMIT: usize = 8_192;

    struct GateProfile {
        name: String,
        warm_up: Duration,
        measurement: Duration,
        load_cap_per_minute: f64,
        raw_sample_limit: usize,
        output: Option<PathBuf>,
    }

    impl GateProfile {
        fn from_environment() -> Self {
            let name = env::var("TG_M1_GATE_F1_PROFILE").unwrap_or_else(|_| "formal".to_owned());
            let clients = env_usize("TG_M1_GATE_F1_CLIENTS", CLIENTS);
            let warehouses = env_usize("TG_M1_GATE_F1_WAREHOUSES", WAREHOUSES);
            assert_eq!(clients, CLIENTS, "Gate F1 requires exactly 16 clients");
            assert_eq!(
                warehouses, WAREHOUSES,
                "Gate F1 requires 100 warehouse domains"
            );
            Self {
                name,
                warm_up: Duration::from_secs(env_u64(
                    "TG_M1_GATE_F1_WARM_UP_SECONDS",
                    FORMAL_WARM_UP_SECONDS,
                )),
                measurement: Duration::from_secs(env_u64(
                    "TG_M1_GATE_F1_MEASUREMENT_SECONDS",
                    FORMAL_MEASUREMENT_SECONDS,
                )),
                load_cap_per_minute: env_f64(
                    "TG_M1_GATE_F1_LOAD_CAP_PER_MINUTE",
                    DEFAULT_LOAD_CAP_PER_MINUTE,
                ),
                raw_sample_limit: env_usize(
                    "TG_M1_GATE_F1_RAW_SAMPLE_LIMIT",
                    DEFAULT_RAW_SAMPLE_LIMIT,
                ),
                output: env::var_os("TG_M1_GATE_F1_OUTPUT").map(PathBuf::from),
            }
        }

        fn formal(&self) -> bool {
            self.name == "formal"
                && self.warm_up == Duration::from_secs(FORMAL_WARM_UP_SECONDS)
                && self.measurement == Duration::from_secs(FORMAL_MEASUREMENT_SECONDS)
        }
    }

    struct LatencyReservoir {
        next: AtomicUsize,
        samples: Box<[AtomicU64]>,
    }

    impl LatencyReservoir {
        fn new(limit: usize) -> Arc<Self> {
            Arc::new(Self {
                next: AtomicUsize::new(0),
                samples: (0..limit)
                    .map(|_| AtomicU64::new(0))
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            })
        }

        fn record(&self, duration: Duration) {
            if let Ok(index) = self
                .next
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |next| {
                    (next < self.samples.len()).then_some(next + 1)
                })
            {
                self.samples[index].store(duration_nanos(duration), Ordering::Release);
            }
        }

        fn values(&self) -> Vec<u64> {
            let count = self.next.load(Ordering::Acquire).min(self.samples.len());
            self.samples[..count]
                .iter()
                .map(|sample| sample.load(Ordering::Acquire))
                .collect()
        }
    }

    struct PhaseResult {
        applied_commits: u64,
        elapsed: Duration,
        error_classes: HashMap<&'static str, u64>,
        errors: u64,
        transactions: u64,
    }

    struct CapacityMonitor {
        max_age_nanos: AtomicU64,
        missing_observations: AtomicU64,
        stale_observations: AtomicU64,
    }

    impl CapacityMonitor {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                max_age_nanos: AtomicU64::new(0),
                missing_observations: AtomicU64::new(0),
                stale_observations: AtomicU64::new(0),
            })
        }

        fn observe(&self, runtime: &LocalTransactionHandle, region_id: u64) {
            match runtime.capacity_evidence(region_id) {
                Ok(evidence) => {
                    self.max_age_nanos
                        .fetch_max(duration_nanos(evidence.age), Ordering::Relaxed);
                    if evidence.state != CapacityObservationState::Fresh {
                        self.stale_observations.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(_) => {
                    self.missing_observations.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    fn configure_gate_f1(node_id: u16, config: &mut TikvConfig) {
        configure_local_transactions(node_id, config);
        // The generic cloud-engine fixture uses a 16 KiB memtable to exercise
        // flushes quickly. Gate F1 restores the production default so the
        // storage ceiling is not dominated by test-only compaction churn.
        config.rocksdb.writecf.write_buffer_size = ReadableSize::mb(128);
        config.storage.local_transaction.timestamp_lease_windows = 32;
        config.storage.local_transaction.timestamp_lease_count = 262_142;
        config.storage.local_transaction.id_lease_windows = 4;
        config.storage.local_transaction.id_lease_count = 262_144;
        config.storage.local_transaction.max_evidence_samples = 65_536;
    }

    fn env_u64(name: &str, default: u64) -> u64 {
        env::var(name)
            .map(|value| value.parse().expect("invalid Gate F1 integer"))
            .unwrap_or(default)
    }

    fn env_usize(name: &str, default: usize) -> usize {
        usize::try_from(env_u64(name, default as u64)).expect("Gate F1 value exceeds usize")
    }

    fn env_f64(name: &str, default: f64) -> f64 {
        env::var(name)
            .map(|value| value.parse().expect("invalid Gate F1 float"))
            .unwrap_or(default)
    }

    fn duration_nanos(duration: Duration) -> u64 {
        u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
    }

    fn warehouse_key(warehouse: usize) -> Key {
        let mut raw = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
        raw.push(b'w');
        raw.push(u8::try_from(warehouse).unwrap());
        Key::from_raw(&raw)
    }

    fn transaction_key(kind: u8, phase: u8, worker: usize, sequence: u64) -> Key {
        let mut raw = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
        raw.extend_from_slice(&[kind, phase, u8::try_from(worker).unwrap()]);
        raw.extend_from_slice(&sequence.to_be_bytes());
        Key::from_raw(&raw)
    }

    fn seed_warehouses(runtime: &LocalTransactionHandle, region_id: u64) {
        let mut transaction =
            wait_for_begin(runtime, request(region_id, TransactionMode::Optimistic));
        for warehouse in 0..WAREHOUSES {
            transaction
                .put(
                    warehouse_key(warehouse),
                    vec![u8::try_from(warehouse).unwrap()],
                )
                .unwrap();
        }
        assert_one_pc(block_on(transaction.commit()).unwrap());
    }

    fn verify_conflict_and_rollback(runtime: &LocalTransactionHandle, region_id: u64) {
        let conflict_key = transaction_key(b'c', 0, 0, 0);
        let mut stale = wait_for_begin(runtime, request(region_id, TransactionMode::Optimistic));
        let mut winner = wait_for_begin(runtime, request(region_id, TransactionMode::Optimistic));
        winner
            .put(conflict_key.clone(), b"winner".to_vec())
            .unwrap();
        assert_one_pc(block_on(winner.commit()).unwrap());
        stale.put(conflict_key, b"stale".to_vec()).unwrap();
        let _ = block_on(stale.commit()).unwrap_err();

        let rollback_key = transaction_key(b'r', 0, 0, 0);
        let mut rolled_back =
            wait_for_begin(runtime, request(region_id, TransactionMode::Optimistic));
        rolled_back
            .put(rollback_key.clone(), b"discarded".to_vec())
            .unwrap();
        block_on(rolled_back.rollback()).unwrap();
        let mut reader = wait_for_begin(runtime, request(region_id, TransactionMode::Optimistic));
        assert_eq!(block_on(reader.get(rollback_key)).unwrap(), None);
        block_on(reader.rollback()).unwrap();
    }

    fn run_transaction(
        runtime: &LocalTransactionHandle,
        region_id: u64,
        phase: u8,
        worker: usize,
        sequence: u64,
    ) -> tikv::storage::local_txn::Result<Duration> {
        let started = Instant::now();
        let warehouse = (worker + usize::try_from(sequence).unwrap_or(0)) % WAREHOUSES;
        let mut transaction =
            block_on(runtime.begin(request(region_id, TransactionMode::Optimistic)))?;
        let _ = block_on(transaction.get(warehouse_key(warehouse)))?;
        if sequence.is_multiple_of(32) {
            let _ = block_on(transaction.scan(ScanRequest {
                start_key: warehouse_key(0),
                end_key: warehouse_key(WAREHOUSES),
                limit: 4,
                reverse: false,
            }))?;
        }
        let value = sequence.to_be_bytes().to_vec();
        transaction.put(
            transaction_key(b'o', phase, worker, sequence),
            value.clone(),
        )?;
        transaction.put(transaction_key(b's', phase, worker, sequence), value)?;
        let commit = block_on(transaction.commit())?;
        if commit.kind() != CommitKind::OnePhase
            || !commit.used_one_pc()
            || !commit.applied()
            || commit.participant_count() != 1
        {
            return Err(Error::StrictOnePcFallback);
        }
        Ok(started.elapsed())
    }

    fn error_class(error: &Error) -> &'static str {
        match error {
            Error::Storage { .. } | Error::StorageShared { .. } => "storage",
            Error::Capacity {
                failure: CapacityFailure::Unknown,
            } => "capacity_unknown",
            Error::Capacity {
                failure: CapacityFailure::Throttle,
            } => "capacity_throttle",
            Error::Capacity {
                failure: CapacityFailure::Reject,
            } => "capacity_reject",
            Error::LimitExceeded { .. } => "limit",
            Error::StalePin { .. } => "stale_pin",
            Error::RegionUnavailable => "region_unavailable",
            Error::NotLocalLeader => "not_local_leader",
            Error::StrictOnePcFallback => "one_pc_fallback",
            Error::Undetermined => "undetermined",
            Error::LeaseExhausted { .. } => "lease_exhausted",
            _ => "other",
        }
    }

    fn run_phase(
        runtime: &LocalTransactionHandle,
        region_id: u64,
        phase: u8,
        duration: Duration,
        load_cap_per_minute: f64,
        reservoir: Option<Arc<LatencyReservoir>>,
        capacity: Arc<CapacityMonitor>,
    ) -> PhaseResult {
        assert!(!duration.is_zero());
        assert!(load_cap_per_minute.is_finite() && load_cap_per_minute > 0.0);
        let barrier = Arc::new(Barrier::new(CLIENTS + 1));
        let transactions = Arc::new(AtomicU64::new(0));
        let applied_commits = Arc::new(AtomicU64::new(0));
        let errors = Arc::new(AtomicU64::new(0));
        let error_classes = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let interval =
            Duration::from_secs_f64(f64::from(CLIENTS as u32) * 60.0 / load_cap_per_minute);
        let started = Instant::now();
        thread::scope(|scope| {
            for worker in 0..CLIENTS {
                let runtime = runtime.clone();
                let barrier = barrier.clone();
                let transactions = transactions.clone();
                let applied_commits = applied_commits.clone();
                let errors = errors.clone();
                let error_classes = error_classes.clone();
                let reservoir = reservoir.clone();
                let capacity = capacity.clone();
                scope.spawn(move || {
                    barrier.wait();
                    let deadline = Instant::now() + duration;
                    let mut sequence = 0_u64;
                    let mut next_start = Instant::now();
                    while Instant::now() < deadline {
                        match run_transaction(&runtime, region_id, phase, worker, sequence) {
                            Ok(elapsed) => {
                                transactions.fetch_add(1, Ordering::Relaxed);
                                applied_commits.fetch_add(1, Ordering::Relaxed);
                                if let Some(reservoir) = &reservoir {
                                    reservoir.record(elapsed);
                                }
                            }
                            Err(error) => {
                                errors.fetch_add(1, Ordering::Relaxed);
                                let class = error_class(&error);
                                *error_classes.lock().unwrap().entry(class).or_default() += 1;
                                capacity.observe(&runtime, region_id);
                                eprintln!("TG_M1_GATE_F1_ERROR class={}", class);
                                break;
                            }
                        }
                        if sequence.is_multiple_of(128) {
                            capacity.observe(&runtime, region_id);
                        }
                        sequence = sequence.saturating_add(1);
                        next_start += interval;
                        let now = Instant::now();
                        if next_start > now {
                            thread::sleep(next_start - now);
                        } else {
                            next_start = now;
                        }
                    }
                });
            }
            barrier.wait();
        });
        let error_classes = error_classes.lock().unwrap().clone();
        PhaseResult {
            applied_commits: applied_commits.load(Ordering::Acquire),
            elapsed: started.elapsed(),
            error_classes,
            errors: errors.load(Ordering::Acquire),
            transactions: transactions.load(Ordering::Acquire),
        }
    }

    fn histogram_buckets(
        metrics: &str,
        name: &str,
        labels: &[(&str, &str)],
    ) -> HashMap<String, u64> {
        let prefix = format!("{}_bucket", name);
        metrics
            .lines()
            .filter(|line| line.starts_with(&prefix))
            .filter(|line| {
                labels
                    .iter()
                    .all(|(key, value)| line.contains(&format!("{}=\"{}\"", key, value)))
            })
            .filter_map(|line| {
                let le_start = line.find("le=\"")? + 4;
                let le_end = line[le_start..].find('"')? + le_start;
                let count = line.rsplit_once(' ')?.1.parse().ok()?;
                Some((line[le_start..le_end].to_owned(), count))
            })
            .collect()
    }

    fn histogram_p99_ms(
        before: &str,
        after: &str,
        name: &str,
        labels: &[(&str, &str)],
    ) -> Option<f64> {
        let before = histogram_buckets(before, name, labels);
        let after = histogram_buckets(after, name, labels);
        let mut deltas = after
            .into_iter()
            .filter_map(|(upper, count)| {
                let delta = count.saturating_sub(before.get(&upper).copied().unwrap_or(0));
                let parsed = if upper == "+Inf" {
                    f64::INFINITY
                } else {
                    upper.parse().ok()?
                };
                Some((parsed, delta))
            })
            .collect::<Vec<_>>();
        deltas.sort_by(|left, right| left.0.total_cmp(&right.0));
        let count = deltas
            .iter()
            .find(|(upper, _)| upper.is_infinite())
            .map(|(_, count)| *count)?;
        if count == 0 {
            return None;
        }
        let target = count.saturating_mul(99).div_ceil(100);
        deltas
            .into_iter()
            .find(|(_, cumulative)| *cumulative >= target)
            .and_then(|(upper, _)| upper.is_finite().then_some(upper * 1_000.0))
    }

    fn raw_p99_ms(samples: &[u64]) -> Option<f64> {
        if samples.is_empty() {
            return None;
        }
        let mut ordered = samples.to_vec();
        ordered.sort_unstable();
        let rank = ordered.len().saturating_mul(99).div_ceil(100);
        Some(ordered[rank.saturating_sub(1)] as f64 / 1_000_000.0)
    }

    fn counter_value(metrics: &str, name: &str, labels: &[(&str, &str)]) -> u64 {
        metrics
            .lines()
            .find(|line| {
                (line.starts_with(&format!("{}{{", name))
                    || line.starts_with(&format!("{} ", name)))
                    && labels
                        .iter()
                        .all(|(key, value)| line.contains(&format!("{}=\"{}\"", key, value)))
            })
            .and_then(|line| line.rsplit_once(' '))
            .and_then(|(_, value)| value.parse().ok())
            .unwrap_or(0)
    }

    fn capacity_invalidation_deltas(before: &str, after: &str) -> Value {
        const METRIC: &str = "tikv_rfstore_table_group_capacity_invalidation_total";
        let mut deltas = serde_json::Map::new();
        for reason in [
            "sampling_disabled",
            "peer_identity",
            "interval",
            "retained_log",
            "usage",
            "sample_age",
            "registry",
            "role_change",
            "peer_destroy",
        ] {
            let labels = [("reason", reason)];
            let delta = counter_value(after, METRIC, &labels)
                .saturating_sub(counter_value(before, METRIC, &labels));
            deltas.insert(reason.to_owned(), Value::from(delta));
        }
        Value::Object(deltas)
    }

    fn evidence_json(evidence: tikv::storage::local_txn::EvidenceSnapshot) -> Value {
        json!({
            "errors": evidence.errors,
            "lease_refills": evidence.lease_refills,
            "measurement_generation": evidence.measurement_generation,
            "measurement_valid": evidence.measurement_valid,
            "non_raft_internal_rpcs": evidence.non_raft_internal_rpcs,
            "one_pc_commits": evidence.one_pc_commits,
            "participant_total": evidence.participant_total,
            "retained_samples": evidence.retained_samples,
            "transactions_begun": evidence.transactions_begun,
            "transactions_committed": evidence.transactions_committed,
            "transactions_rolled_back": evidence.transactions_rolled_back,
            "two_pc_commits": evidence.two_pc_commits,
        })
    }

    #[test]
    #[ignore = "Gate F1 is a manual 16-client performance probe"]
    fn local_transaction_gate_f1_ceiling() {
        let profile = GateProfile::from_environment();
        let node_ids = alloc_node_id_vec(1);
        let node_id = node_ids[0];
        let mut cluster = ServerCluster::new(node_ids, configure_gate_f1);
        cluster.wait_region_replicated(&[], 1);
        let region = install_active_table_group(&cluster, 1);
        let runtime = cluster.get_local_transaction(node_id).unwrap();
        let lease_budget = block_on(runtime.prefetch_leases()).unwrap();
        let ready = wait_for_begin(
            &runtime,
            request(region.get_id(), TransactionMode::Optimistic),
        );
        block_on(ready.rollback()).unwrap();
        seed_warehouses(&runtime, region.get_id());
        verify_conflict_and_rollback(&runtime, region.get_id());

        let capacity = CapacityMonitor::new();
        let warm_up = run_phase(
            &runtime,
            region.get_id(),
            1,
            profile.warm_up,
            profile.load_cap_per_minute,
            None,
            capacity.clone(),
        );
        let metrics_before = tikv_util::metrics::dump(false);
        let epoch = runtime.start_measurement().unwrap();
        let reservoir = LatencyReservoir::new(profile.raw_sample_limit);
        let measurement = run_phase(
            &runtime,
            region.get_id(),
            2,
            profile.measurement,
            profile.load_cap_per_minute,
            Some(reservoir.clone()),
            capacity.clone(),
        );
        let evidence = runtime.stop_measurement(epoch).unwrap();
        let metrics_after = tikv_util::metrics::dump(false);
        let capacity_evidence = runtime.capacity_evidence(region.get_id()).unwrap();
        let capacity_invalidations = capacity_invalidation_deltas(&metrics_before, &metrics_after);
        let raw_samples = reservoir.values();
        let throughput_per_minute =
            measurement.transactions as f64 / measurement.elapsed.as_secs_f64() * 60.0;
        let proposal_p99_ms = histogram_p99_ms(
            &metrics_before,
            &metrics_after,
            "tikv_raftstore_store_wf_send_proposal_duration_seconds",
            &[],
        )
        .or_else(|| {
            histogram_p99_ms(
                &metrics_before,
                &metrics_after,
                "tikv_raftstore_store_wf_before_write_duration_seconds",
                &[],
            )
        });
        let stage_p99_ms = json!({
            "apply": histogram_p99_ms(
                &metrics_before,
                &metrics_after,
                "tikv_raftstore_apply_duration_secs",
                &[],
            ),
            "get": histogram_p99_ms(
                &metrics_before,
                &metrics_after,
                "tikv_local_transaction_duration_seconds",
                &[("operation", "get")],
            ),
            "persist": histogram_p99_ms(
                &metrics_before,
                &metrics_after,
                "tikv_raftstore_store_wf_persist_duration_seconds",
                &[],
            ),
            "proposal": proposal_p99_ms,
            "scan": histogram_p99_ms(
                &metrics_before,
                &metrics_after,
                "tikv_local_transaction_duration_seconds",
                &[("operation", "scan")],
            ),
            "scheduler_queue": histogram_p99_ms(
                &metrics_before,
                &metrics_after,
                "tikv_scheduler_latch_wait_duration_seconds",
                &[("type", "prewrite")],
            ),
            "total_commit": raw_p99_ms(&raw_samples),
        });
        let result = json!({
            "applied_commits": measurement.applied_commits,
            "capacity": {
                "dimensions": {
                    "data_bytes": capacity_evidence.data_bytes,
                    "raft_log_bytes": capacity_evidence.raft_log_bytes,
                    "recovery_seconds": capacity_evidence.recovery_seconds,
                    "requests_per_second": capacity_evidence.requests_per_second,
                    "snapshot_bytes": capacity_evidence.snapshot_bytes,
                    "write_bytes_per_second": capacity_evidence.write_bytes_per_second,
                },
                "final_age_millis": capacity_evidence.age.as_secs_f64() * 1_000.0,
                "max_age_millis": capacity_evidence.max_age.as_secs_f64() * 1_000.0,
                "max_observed_age_millis": capacity.max_age_nanos.load(Ordering::Acquire) as f64 / 1_000_000.0,
                "missing_observations": capacity.missing_observations.load(Ordering::Acquire),
                "invalidations": capacity_invalidations,
                "stale_observations": capacity.stale_observations.load(Ordering::Acquire),
                "state": if capacity_evidence.state == CapacityObservationState::Fresh { "fresh" } else { "stale" },
            },
            "clients": CLIENTS,
            "evidence": evidence_json(evidence),
            "gate_eligible": profile.formal(),
            "lease_budget": {
                "object_ids": lease_budget.object_ids,
                "timestamp_values": lease_budget.timestamp_values,
            },
            "load_cap_per_minute": profile.load_cap_per_minute,
            "measurement": {
                "applied_commits": measurement.applied_commits,
                "elapsed_seconds": measurement.elapsed.as_secs_f64(),
                "error_classes": measurement.error_classes,
                "errors": measurement.errors,
                "requested_seconds": profile.measurement.as_secs(),
                "transactions": measurement.transactions,
            },
            "profile": profile.name,
            "raw_commit_latency_ns": raw_samples,
            "schema_version": "1.0",
            "stage_p99_ms": stage_p99_ms,
            "throughput_per_minute": throughput_per_minute,
            "warehouses": WAREHOUSES,
            "warm_up": {
                "applied_commits": warm_up.applied_commits,
                "elapsed_seconds": warm_up.elapsed.as_secs_f64(),
                "error_classes": warm_up.error_classes,
                "errors": warm_up.errors,
                "requested_seconds": profile.warm_up.as_secs(),
                "transactions": warm_up.transactions,
            },
        });

        if let Some(output) = &profile.output {
            fs::write(output, serde_json::to_vec(&result).unwrap()).unwrap();
        }
        println!(
            "TG_M1_GATE_F1_RESULT {}",
            json!({
                "errors": measurement.errors,
                "profile": profile.name,
                "stage_p99_ms": stage_p99_ms,
                "throughput_per_minute": throughput_per_minute,
            })
        );
        assert_eq!(warm_up.errors, 0, "Gate F1 warm-up encountered errors");
        assert_eq!(
            measurement.errors, 0,
            "Gate F1 measurement encountered errors"
        );
        cluster.stop();
    }
}
