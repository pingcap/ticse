// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    error::Error as StdError,
    thread,
    time::{Duration, Instant},
};

use api_version::{ApiV2, table_group::TableGroupKeyspace};
use futures::executor::block_on;
use kvproto::{
    kvrpcpb::IsolationLevel,
    metapb::Region,
    table_grouppb::{
        CapacityBudget, CapacityLimitAction, CapacityState, CapacityStatus, PlacementIntent,
        SplitPolicy, SplitPolicyMode, TableGroup, TableGroupFragmentBinding,
        TableGroupHashAlgorithm, TableGroupIdentity, TableGroupMembership, TableGroupOperation,
        TableGroupOperationKind, TableGroupPartitionMethod, TableGroupPartitioning,
        TableGroupRegionBinding, TableGroupState,
    },
};
use pd_client::PdClient;
use raftstore::coprocessor::RegionInfoProvider;
use test_cloud_server::{ServerCluster, alloc_node_id_vec};
use test_rfstore::load_region_local_state;
use tikv::{
    config::TikvConfig,
    storage::local_txn::{
        BeginRequest, CapacityFailure, CommitKind, Error, LocalTransaction, LocalTransactionHandle,
        PessimisticLockBatchResult, PessimisticLockIntent, PessimisticLockRequest,
        PessimisticLockValidation, TransactionMode, TransactionState,
    },
};
use tikv_util::{
    codec::bytes::encode_bytes,
    config::{ReadableDuration, ReadableSize},
};
use txn_types::Key;

use crate::cases::{FailpointGuard, cfg_notify_once};

const WAIT_TIMEOUT: Duration = Duration::from_secs(20);
const KEYSPACE_ID: u32 = 43;
const TABLE_GROUP_ID: u64 = 4_343;

fn configure_local_transactions(_: u16, config: &mut TikvConfig) {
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
    config.storage.local_transaction.timestamp_lease_windows = 1;
    config.storage.local_transaction.timestamp_lease_count = 32_768;
    config.storage.local_transaction.id_lease_windows = 1;
    config.storage.local_transaction.id_lease_count = 16_384;
    config.storage.local_transaction.drain_timeout = ReadableDuration::secs(5);
}

fn configure_short_callback_timeout(node_id: u16, config: &mut TikvConfig) {
    configure_local_transactions(node_id, config);
    config.storage.local_transaction.drain_timeout = ReadableDuration::millis(200);
}

fn exact_keyspace_region(cluster: &ServerCluster) -> Region {
    let (raw_start, raw_end) = ApiV2::get_txn_keyspace_range(KEYSPACE_ID);
    let client = cluster.new_client();
    client.try_split_by_pd(&raw_start, 10).unwrap();
    client.try_split_by_pd(&raw_end, 10).unwrap();
    cluster.wait_region_replicated(&raw_start, 1);

    let region = cluster
        .get_pd_client()
        .get_region(&encode_bytes(&raw_start))
        .unwrap();
    assert_eq!(region.get_start_key(), encode_bytes(&raw_start));
    assert_eq!(region.get_end_key(), encode_bytes(&raw_end));
    assert_eq!(region.get_peers().len(), 1);
    region
}

fn exact_partitioned_regions(cluster: &ServerCluster, partition_count: u32) -> Vec<Region> {
    exact_keyspace_region(cluster);
    let ranges = (0..partition_count)
        .map(|fragment_id| {
            TableGroupKeyspace::fragmented(KEYSPACE_ID, TABLE_GROUP_ID, fragment_id)
                .unwrap()
                .fragment_region_range(partition_count)
                .unwrap()
        })
        .collect::<Vec<_>>();
    let client = cluster.new_client();
    for split_key in ranges.iter().skip(1).map(|range| &range.0) {
        client.try_split_by_pd(split_key, 10).unwrap();
    }
    for range in &ranges {
        cluster.wait_region_replicated(&range.0, 1);
    }

    let regions = ranges
        .iter()
        .map(|range| {
            cluster
                .get_pd_client()
                .get_region(&encode_bytes(&range.0))
                .unwrap()
        })
        .collect::<Vec<_>>();
    for ((region, expected), fragment_id) in regions.iter().zip(&ranges).zip(0..partition_count) {
        assert_eq!(region.get_start_key(), encode_bytes(&expected.0));
        assert_eq!(region.get_end_key(), encode_bytes(&expected.1));
        assert_ne!(region.get_id(), 0, "fragment {fragment_id}");
    }
    regions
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
    placement.set_replica_count(1);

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
        operation.set_token(b"local-transaction-failpoint".to_vec());
        operation.set_kind(TableGroupOperationKind::TableGroupOperationKindCreate);
        operation.set_base_metadata_version(metadata_version - 1);
        operation.set_target_metadata_version(metadata_version);
        group.set_pending_operation(operation);
    }
    group
}

fn partitioned_table_group(regions: &[Region], metadata_version: u64) -> TableGroup {
    let mut group = table_group(
        &regions[0],
        metadata_version,
        TableGroupState::TableGroupStateActive,
    );
    group.clear_region_binding();
    let mut partitioning = TableGroupPartitioning::default();
    partitioning.set_method(TableGroupPartitionMethod::TableGroupPartitionMethodHash);
    partitioning.set_partition_count(regions.len() as u32);
    partitioning.set_hash_algorithm(TableGroupHashAlgorithm::TableGroupHashAlgorithmModuloU64V1);
    group.set_partitioning(partitioning);
    let fragments = regions
        .iter()
        .enumerate()
        .map(|(fragment_id, region)| {
            let mut binding = TableGroupRegionBinding::default();
            binding.set_region_id(region.get_id());
            binding.set_region_epoch(region.get_region_epoch().clone());
            binding.set_shard_id(region.get_id());
            binding.set_applied_metadata_version(metadata_version.saturating_sub(1));
            let mut fragment = TableGroupFragmentBinding::default();
            fragment.set_fragment_id(fragment_id as u32);
            fragment.set_region_binding(binding);
            fragment
        })
        .collect::<Vec<_>>();
    group.set_fragment_bindings(fragments.into());
    group
}

fn wait_for_converged_partitioned_authority(
    cluster: &ServerCluster,
    metadata_version: u64,
    partition_count: u32,
) -> TableGroup {
    let mut identity = TableGroupIdentity::default();
    identity.set_keyspace_id(KEYSPACE_ID);
    identity.set_table_group_id(TABLE_GROUP_ID);
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        if let Some(authority) = block_on(cluster.get_pd_client().get_table_group(identity.clone()))
            .unwrap()
            .filter(|authority| {
                authority.get_fragment_bindings().len() == partition_count as usize
                    && authority.get_fragment_bindings().iter().enumerate().all(
                        |(fragment_id, fragment)| {
                            fragment.get_fragment_id() == fragment_id as u32
                                && fragment.get_region_binding().get_applied_metadata_version()
                                    == metadata_version
                        },
                    )
            })
        {
            return authority;
        }
        assert!(
            Instant::now() < deadline,
            "partitioned Table Group authority did not converge"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn wait_for_applied_mirror(cluster: &ServerCluster, region_id: u64, metadata_version: u64) {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        let applied = cluster.get_nodes().into_iter().all(|node_id| {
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
        if applied {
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

fn wait_for_persisted_mirror(
    cluster: &ServerCluster,
    node_id: u16,
    region: &Region,
    metadata_version: u64,
) {
    let store_id = cluster.get_store_id(node_id);
    let peer = region
        .get_peers()
        .iter()
        .find(|peer| peer.get_store_id() == store_id)
        .unwrap();
    let engine = cluster.get_rfengine(node_id);
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        let persisted = load_region_local_state(&engine, peer.get_id()).is_some_and(|state| {
            state.get_region().has_table_group()
                && state
                    .get_region()
                    .get_table_group()
                    .get_applied_metadata_version()
                    == metadata_version
        });
        if persisted {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "Table Group mirror did not reach durable metadata version {}",
            metadata_version
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn install_active_table_group(cluster: &ServerCluster) -> Region {
    let region = exact_keyspace_region(cluster);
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

fn start_cluster(
    configure: fn(u16, &mut TikvConfig),
) -> (ServerCluster, Region, LocalTransactionHandle) {
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let cluster = ServerCluster::new(node_ids, configure);
    cluster.wait_region_replicated(&[], 1);
    let region = install_active_table_group(&cluster);
    let runtime = cluster.get_local_transaction(node_id).unwrap();
    block_on(runtime.prefetch_leases()).unwrap();
    let ready = wait_for_begin(&runtime, region.get_id());
    block_on(ready.rollback()).unwrap();
    (cluster, region, runtime)
}

fn key(suffix: &[u8]) -> Key {
    let mut raw = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
    raw.extend_from_slice(suffix);
    Key::from_raw(&raw)
}

fn begin_request(region_id: u64) -> BeginRequest {
    BeginRequest::new(region_id, TransactionMode::Optimistic, IsolationLevel::Si)
}

fn wait_for_begin(runtime: &LocalTransactionHandle, region_id: u64) -> Box<dyn LocalTransaction> {
    wait_for_begin_with_mode(runtime, region_id, TransactionMode::Optimistic)
}

fn wait_for_routed_begin(
    runtime: &LocalTransactionHandle,
    routing_value: u64,
) -> Box<dyn LocalTransaction> {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        let request = BeginRequest::routed(
            KEYSPACE_ID,
            TABLE_GROUP_ID,
            routing_value,
            TransactionMode::Optimistic,
            IsolationLevel::Si,
        );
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
            Err(error) => panic!(
                "routed local transaction begin failed permanently: {}",
                error
            ),
        }
        assert!(
            Instant::now() < deadline,
            "routed local transaction runtime did not become ready"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn wait_for_pessimistic_begin(
    runtime: &LocalTransactionHandle,
    region_id: u64,
) -> Box<dyn LocalTransaction> {
    wait_for_begin_with_mode(runtime, region_id, TransactionMode::Pessimistic)
}

fn wait_for_begin_with_mode(
    runtime: &LocalTransactionHandle,
    region_id: u64,
    mode: TransactionMode,
) -> Box<dyn LocalTransaction> {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        match block_on(runtime.begin(BeginRequest::new(region_id, mode, IsolationLevel::Si))) {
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

fn acquire_pessimistic_lock(
    transaction: &mut dyn LocalTransaction,
    target: Key,
    should_not_exist: bool,
    need_value: bool,
    wait_timeout_millis: Option<u64>,
) -> Result<PessimisticLockBatchResult, Error> {
    let for_update_ts = transaction.start_ts();
    acquire_pessimistic_lock_at(
        transaction,
        target.clone(),
        target,
        for_update_ts,
        should_not_exist,
        need_value,
        wait_timeout_millis,
    )
}

fn acquire_pessimistic_lock_at(
    transaction: &mut dyn LocalTransaction,
    target: Key,
    primary: Key,
    for_update_ts: txn_types::TimeStamp,
    should_not_exist: bool,
    need_value: bool,
    wait_timeout_millis: Option<u64>,
) -> Result<PessimisticLockBatchResult, Error> {
    let request = PessimisticLockRequest::with_intents(
        vec![PessimisticLockIntent::new(target, should_not_exist, need_value).unwrap()],
        primary,
        for_update_ts,
        3_000,
        wait_timeout_millis,
    )
    .unwrap();
    block_on(transaction.acquire_pessimistic_locks(request))
}

fn wait_for_value(
    runtime: &LocalTransactionHandle,
    region_id: u64,
    key: &Key,
    expected: Option<&[u8]>,
) {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        let mut reader = wait_for_begin(runtime, region_id);
        let actual = block_on(reader.get(key.clone()));
        block_on(reader.rollback()).unwrap();
        if actual
            .as_ref()
            .is_ok_and(|value| value.as_deref() == expected)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "key did not reach expected visibility"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn assert_one_pc(result: tikv::storage::local_txn::CommitResult) {
    assert_eq!(result.kind(), CommitKind::OnePhase);
    assert!(result.used_one_pc());
    assert!(result.applied());
    assert_eq!(result.participant_count(), 1);
    assert!(!result.commit_ts().unwrap().is_zero());
}

#[test]
fn routed_partitioned_begin_recovers_after_apply_publication_crash() {
    const PARTITION_COUNT: u32 = 9;
    const ROUTING_VALUE: u64 = 8;

    // Persist all nine fragment mirrors while suppressing their volatile
    // Registry publication, matching a crash at the apply/publication seam.
    let failpoint = FailpointGuard::new().cfg("table_group_before_apply_publication", "return");
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, configure_local_transactions);
    cluster.wait_region_replicated(&[], 1);
    let regions = exact_partitioned_regions(&cluster, PARTITION_COUNT);
    cluster
        .get_pd_client()
        .put_table_group(partitioned_table_group(&regions, 1));
    for region in &regions {
        wait_for_persisted_mirror(&cluster, node_id, region, 1);
    }
    let runtime = cluster.get_local_transaction(node_id).unwrap();
    block_on(runtime.prefetch_leases()).unwrap();
    let blocked = block_on(runtime.begin(BeginRequest::routed(
        KEYSPACE_ID,
        TABLE_GROUP_ID,
        ROUTING_VALUE,
        TransactionMode::Optimistic,
        IsolationLevel::Si,
    )));
    assert!(matches!(blocked, Err(Error::Registry { .. })));
    drop(runtime);

    // Restart without the failpoint, converge one complete authority record,
    // and prove routing value eight pins the nonzero fragment eight Region.
    drop(failpoint);
    cluster.restart_node(node_id, Duration::ZERO, false, |_, _| {});
    for region in &regions {
        wait_for_applied_mirror(&cluster, region.get_id(), 1);
    }
    let authority = wait_for_converged_partitioned_authority(&cluster, 1, PARTITION_COUNT);
    cluster.get_pd_client().put_table_group(authority);
    let runtime = cluster.get_local_transaction(node_id).unwrap();
    block_on(runtime.prefetch_leases()).unwrap();
    let transaction = wait_for_routed_begin(&runtime, ROUTING_VALUE);
    assert_eq!(transaction.group().fragment_id(), ROUTING_VALUE as u32);
    assert_eq!(
        transaction.group().region_id(),
        regions[ROUTING_VALUE as usize].get_id()
    );
    assert!(transaction.group().uses_fragmented_key_layout());
    block_on(transaction.rollback()).unwrap();
}

#[test]
fn callback_loss_after_apply_is_undetermined_without_cleanup() {
    let (mut cluster, region, runtime) = start_cluster(configure_local_transactions);
    let node_id = cluster.get_nodes()[0];
    let target = key(b"callback-loss");
    let mut transaction = wait_for_begin(&runtime, region.get_id());
    transaction
        .put(target.clone(), b"committed".to_vec())
        .unwrap();

    let guard = FailpointGuard::new().cfg("applied_cb_return_undetermined_err", "return()");
    let error = block_on(transaction.commit()).unwrap_err();
    assert!(error.is_undetermined());
    assert!(StdError::source(&error).is_some());
    drop(guard);

    // Restart before reading so only durable MVCC/Raft state can identify the
    // winner; the old process cannot guess cleanup or retry after uncertainty.
    drop(runtime);
    cluster.restart_node(node_id, Duration::ZERO, false, |_, _| {});
    let runtime = cluster.get_local_transaction(node_id).unwrap();
    block_on(runtime.prefetch_leases()).unwrap();
    let ready = wait_for_begin(&runtime, region.get_id());
    block_on(ready.rollback()).unwrap();
    wait_for_value(&runtime, region.get_id(), &target, Some(b"committed"));
    cluster.stop();
}

#[test]
fn pessimistic_lock_determined_failures_leave_transaction_reusable() {
    let (mut cluster, region, runtime) = start_cluster(configure_local_transactions);
    let mut transaction = wait_for_pessimistic_begin(&runtime, region.get_id());

    let busy_key = key(b"lock-scheduler-busy");
    let guard = FailpointGuard::new().cfg("txn_scheduler_busy", "return()");
    let error =
        acquire_pessimistic_lock(transaction.as_mut(), busy_key, true, false, None).unwrap_err();
    assert!(!error.is_undetermined());
    assert!(matches!(error, Error::Storage { .. }));
    drop(guard);
    assert_eq!(transaction.state(), TransactionState::Active);

    let processing_key = key(b"lock-processing-error");
    let guard = FailpointGuard::new().cfg(
        "acquire_pessimistic_lock",
        "return(local-lock-processing-error)",
    );
    let error = acquire_pessimistic_lock(transaction.as_mut(), processing_key, true, false, None)
        .unwrap_err();
    assert!(!error.is_undetermined());
    assert!(matches!(error, Error::Storage { .. }));
    drop(guard);
    assert_eq!(transaction.state(), TransactionState::Active);

    let reuse_key = key(b"lock-failure-reuse");
    acquire_pessimistic_lock(transaction.as_mut(), reuse_key.clone(), true, false, None).unwrap();
    transaction
        .insert(reuse_key.clone(), b"reused".to_vec())
        .unwrap();
    assert_one_pc(block_on(transaction.commit()).unwrap());
    wait_for_value(&runtime, region.get_id(), &reuse_key, Some(b"reused"));
    cluster.stop();
}

#[test]
fn pessimistic_lock_wait_resume_returns_latest_value() {
    let (mut cluster, region, runtime) = start_cluster(configure_local_transactions);
    let target = key(b"wait-resume-latest");
    let mut seed = wait_for_begin(&runtime, region.get_id());
    seed.put(target.clone(), b"10".to_vec()).unwrap();
    assert_one_pc(block_on(seed.commit()).unwrap());

    let mut owner = wait_for_pessimistic_begin(&runtime, region.get_id());
    let owner_result =
        acquire_pessimistic_lock(owner.as_mut(), target.clone(), false, true, None).unwrap();
    assert_eq!(owner_result.values(), &[Some(b"10".to_vec())]);
    owner.put(target.clone(), b"11".to_vec()).unwrap();

    let mut waiter = wait_for_pessimistic_begin(&runtime, region.get_id());
    let waiter_start_ts = waiter.start_ts();
    let waiter_target = target.clone();
    let (arrived, guard) = cfg_notify_once("local_txn_pessimistic_lock_wait_registered");
    let waiting = thread::spawn(move || {
        let result =
            acquire_pessimistic_lock(waiter.as_mut(), waiter_target, false, true, Some(5_000));
        (waiter, result)
    });
    let release = block_on(arrived).unwrap();

    release.send(()).unwrap();
    drop(guard);
    assert_one_pc(block_on(owner.commit()).unwrap());
    let (mut waiter, result) = waiting.join().unwrap();
    let result = result.unwrap();
    assert_eq!(result.values(), &[Some(b"11".to_vec())]);
    assert!(result.for_update_ts() > waiter_start_ts);

    let follow_up = key(b"wait-resume-follow-up");
    let follow_up_result = acquire_pessimistic_lock_at(
        waiter.as_mut(),
        follow_up.clone(),
        target.clone(),
        result.for_update_ts(),
        true,
        false,
        None,
    )
    .unwrap();
    assert_eq!(follow_up_result.for_update_ts(), result.for_update_ts());
    waiter.put(target.clone(), b"12".to_vec()).unwrap();
    waiter
        .insert(follow_up.clone(), b"continued".to_vec())
        .unwrap();
    assert_one_pc(block_on(waiter.commit()).unwrap());
    wait_for_value(&runtime, region.get_id(), &target, Some(b"12"));
    wait_for_value(&runtime, region.get_id(), &follow_up, Some(b"continued"));
    cluster.stop();
}

#[test]
fn pessimistic_lock_applied_result_ambiguity_is_terminal() {
    for (suffix, failpoint, action, expected_validation) in [
        (
            b"corrupt-result".as_slice(),
            "local_txn_corrupt_pessimistic_lock_result",
            "return(count)",
            Some(PessimisticLockValidation::ResultCount),
        ),
        (
            b"lost-callback".as_slice(),
            "applied_cb_return_undetermined_err",
            "return()",
            None,
        ),
    ] {
        let (mut cluster, region, runtime) = start_cluster(configure_local_transactions);
        let target = key(suffix);
        let mut transaction = wait_for_pessimistic_begin(&runtime, region.get_id());
        let guard = FailpointGuard::new().cfg(failpoint, action);
        let error =
            acquire_pessimistic_lock(transaction.as_mut(), target, true, false, None).unwrap_err();
        assert!(error.is_undetermined());
        if let Some(reason) = expected_validation {
            assert!(matches!(
                error,
                Error::InvalidPessimisticLock { reason: actual } if actual == reason
            ));
        } else {
            assert!(StdError::source(&error).is_some());
        }
        assert_eq!(transaction.state(), TransactionState::Undetermined);
        drop(guard);
        drop(transaction);
        cluster.stop();
    }
}

#[test]
fn pessimistic_cleanup_retries_determined_error_but_not_lost_response() {
    let (mut cluster, region, runtime) = start_cluster(configure_local_transactions);
    let determined_key = key(b"determined-cleanup-error");
    let mut determined = wait_for_pessimistic_begin(&runtime, region.get_id());
    acquire_pessimistic_lock(
        determined.as_mut(),
        determined_key.clone(),
        false,
        false,
        None,
    )
    .unwrap();
    let guard = FailpointGuard::new().cfg(
        "pessimistic_rollback",
        "1*return(local-pessimistic-cleanup-error)",
    );
    let error = block_on(determined.rollback()).unwrap_err();
    assert!(!error.is_undetermined());
    drop(guard);

    let mut after_determined = wait_for_pessimistic_begin(&runtime, region.get_id());
    acquire_pessimistic_lock(
        after_determined.as_mut(),
        determined_key.clone(),
        true,
        false,
        Some(5_000),
    )
    .unwrap();
    after_determined
        .insert(determined_key.clone(), b"after-determined".to_vec())
        .unwrap();
    assert_one_pc(block_on(after_determined.commit()).unwrap());

    let lost_response_key = key(b"cleanup-lost-response");
    let mut lost_response = wait_for_pessimistic_begin(&runtime, region.get_id());
    acquire_pessimistic_lock(
        lost_response.as_mut(),
        lost_response_key.clone(),
        false,
        false,
        None,
    )
    .unwrap();
    let guard = FailpointGuard::new().cfg("applied_cb_return_undetermined_err", "return()");
    let error = block_on(lost_response.rollback()).unwrap_err();
    assert!(error.is_undetermined());
    drop(guard);

    let mut after_lost_response = wait_for_pessimistic_begin(&runtime, region.get_id());
    acquire_pessimistic_lock(
        after_lost_response.as_mut(),
        lost_response_key.clone(),
        true,
        false,
        None,
    )
    .unwrap();
    after_lost_response
        .insert(lost_response_key.clone(), b"after-lost-response".to_vec())
        .unwrap();
    assert_one_pc(block_on(after_lost_response.commit()).unwrap());
    wait_for_value(
        &runtime,
        region.get_id(),
        &determined_key,
        Some(b"after-determined"),
    );
    wait_for_value(
        &runtime,
        region.get_id(),
        &lost_response_key,
        Some(b"after-lost-response"),
    );
    cluster.stop();
}

#[test]
fn shutdown_drains_pessimistic_drop_cleanup() {
    let (mut cluster, region, runtime) = start_cluster(configure_local_transactions);
    let target = key(b"drop-cleanup-shutdown");
    let mut transaction = wait_for_pessimistic_begin(&runtime, region.get_id());
    acquire_pessimistic_lock(transaction.as_mut(), target, false, false, None).unwrap();

    let (arrived, guard) = cfg_notify_once("rfstore_on_handle_apply");
    drop(transaction);
    let release = block_on(arrived).unwrap();
    let shutdown_runtime = runtime.clone();
    let shutdown = thread::spawn(move || block_on(shutdown_runtime.shutdown()));
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        match block_on(runtime.begin(begin_request(region.get_id()))) {
            Err(Error::ShuttingDown) => break,
            Ok(transaction) => drop(transaction),
            Err(error) => panic!("unexpected begin result during shutdown: {}", error),
        }
        assert!(Instant::now() < deadline, "runtime did not enter shutdown");
        thread::yield_now();
    }

    release.send(()).unwrap();
    let report = shutdown.join().unwrap().unwrap();
    assert_eq!(report.drained_callbacks, 2);
    assert_eq!(report.undetermined_callbacks, 0);
    drop(guard);
    cluster.stop();
}

#[test]
fn determined_one_pc_fallback_cleans_locks_before_returning() {
    let (mut cluster, region, runtime) = start_cluster(configure_local_transactions);
    let target = key(b"fallback-cleanup");
    let mut transaction = wait_for_begin(&runtime, region.get_id());
    transaction
        .put(target.clone(), b"fallback".to_vec())
        .unwrap();

    let guard = FailpointGuard::new().cfg("async_commit_1pc_force_fallback", "return()");
    assert!(matches!(
        block_on(transaction.commit()),
        Err(Error::StrictOnePcFallback)
    ));
    drop(guard);

    wait_for_value(&runtime, region.get_id(), &target, None);
    let mut retry = wait_for_begin(&runtime, region.get_id());
    retry.put(target.clone(), b"reused".to_vec()).unwrap();
    assert_one_pc(block_on(retry.commit()).unwrap());
    wait_for_value(&runtime, region.get_id(), &target, Some(b"reused"));
    cluster.stop();
}

#[test]
fn determined_fallback_cleanup_error_retries_from_drop() {
    let (mut cluster, region, runtime) = start_cluster(configure_local_transactions);
    let target = key(b"fallback-cleanup-retry");
    let mut transaction = wait_for_begin(&runtime, region.get_id());
    transaction
        .put(target.clone(), b"fallback".to_vec())
        .unwrap();

    let guard = FailpointGuard::new()
        .cfg("async_commit_1pc_force_fallback", "return()")
        .cfg("cleanup", "1*return(local-cleanup-error)");
    assert!(matches!(
        block_on(transaction.commit()),
        Err(Error::Storage { .. }) | Err(Error::StorageShared { .. })
    ));
    drop(guard);

    wait_for_value(&runtime, region.get_id(), &target, None);
    let mut retry = wait_for_begin(&runtime, region.get_id());
    retry.put(target.clone(), b"reused".to_vec()).unwrap();
    assert_one_pc(block_on(retry.commit()).unwrap());
    wait_for_value(&runtime, region.get_id(), &target, Some(b"reused"));
    cluster.stop();
}

#[test]
fn determined_pessimistic_commit_cleanup_error_retries_asynchronously() {
    let (mut cluster, region, runtime) = start_cluster(configure_local_transactions);
    let target = key(b"pessimistic-commit-cleanup-retry");
    let mut transaction = wait_for_pessimistic_begin(&runtime, region.get_id());
    acquire_pessimistic_lock(transaction.as_mut(), target.clone(), false, false, None).unwrap();

    let guard = FailpointGuard::new().cfg(
        "pessimistic_rollback",
        "1*return(local-pessimistic-commit-cleanup-error)",
    );
    assert!(matches!(
        block_on(transaction.commit()),
        Err(Error::Storage { .. }) | Err(Error::StorageShared { .. })
    ));
    drop(guard);

    let mut retry = wait_for_pessimistic_begin(&runtime, region.get_id());
    acquire_pessimistic_lock(retry.as_mut(), target.clone(), true, false, Some(1_000)).unwrap();
    retry.insert(target.clone(), b"reused".to_vec()).unwrap();
    assert_one_pc(block_on(retry.commit()).unwrap());
    wait_for_value(&runtime, region.get_id(), &target, Some(b"reused"));
    cluster.stop();
}

#[test]
fn apply_pause_past_callback_deadline_is_undetermined() {
    let (mut cluster, region, runtime) = start_cluster(configure_short_callback_timeout);
    let target = key(b"apply-timeout");
    let mut transaction = wait_for_begin(&runtime, region.get_id());
    transaction
        .put(target.clone(), b"applied-later".to_vec())
        .unwrap();

    let (arrived, guard) = cfg_notify_once("rfstore_on_handle_apply");
    let commit = thread::spawn(move || block_on(transaction.commit()));
    let release = block_on(arrived).unwrap();
    let error = commit.join().unwrap().unwrap_err();
    assert!(error.is_undetermined());

    release.send(()).unwrap();
    drop(guard);
    wait_for_value(&runtime, region.get_id(), &target, Some(b"applied-later"));
    cluster.stop();
}

#[test]
fn shutdown_drains_a_submitted_apply_callback() {
    let (mut cluster, region, runtime) = start_cluster(configure_local_transactions);
    let target = key(b"shutdown-drain");
    let mut transaction = wait_for_begin(&runtime, region.get_id());
    transaction.put(target, b"committed".to_vec()).unwrap();

    let (arrived, guard) = cfg_notify_once("rfstore_on_handle_apply");
    let commit = thread::spawn(move || block_on(transaction.commit()));
    let release = block_on(arrived).unwrap();

    let shutdown_runtime = runtime.clone();
    let shutdown = thread::spawn(move || block_on(shutdown_runtime.shutdown()));
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        match block_on(runtime.begin(begin_request(region.get_id()))) {
            Err(Error::ShuttingDown) => break,
            Ok(transaction) => drop(transaction),
            Err(error) => panic!("unexpected begin result during shutdown: {}", error),
        }
        assert!(Instant::now() < deadline, "runtime did not enter shutdown");
        thread::yield_now();
    }

    release.send(()).unwrap();
    assert_one_pc(commit.join().unwrap().unwrap());
    let report = shutdown.join().unwrap().unwrap();
    assert_eq!(report.drained_callbacks, 1);
    assert_eq!(report.undetermined_callbacks, 0);
    drop(guard);
    cluster.stop();
}

#[test]
fn leader_recheck_rejects_stale_pin_continuation() {
    let (mut cluster, region, runtime) = start_cluster(configure_local_transactions);
    let target = key(b"leader-recheck");
    let mut transaction = wait_for_begin(&runtime, region.get_id());
    transaction
        .put(target.clone(), b"must-not-commit".to_vec())
        .unwrap();

    // This is the final peer-side leader fence after the local immutable pin
    // checks. It models a leadership change not yet visible to the accessor.
    let guard = FailpointGuard::new().cfg("check_leader_peer_is_leader", "return(false)");
    let error = block_on(transaction.commit()).unwrap_err();
    assert!(!error.is_undetermined());
    assert!(matches!(
        error,
        Error::Storage { .. } | Error::StorageShared { .. }
    ));
    assert!(StdError::source(&error).is_some());
    drop(guard);

    wait_for_value(&runtime, region.get_id(), &target, None);
    let mut retry = wait_for_begin(&runtime, region.get_id());
    retry
        .put(target.clone(), b"current-leader".to_vec())
        .unwrap();
    assert_one_pc(block_on(retry.commit()).unwrap());
    wait_for_value(&runtime, region.get_id(), &target, Some(b"current-leader"));
    cluster.stop();
}
