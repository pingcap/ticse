// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use api_version::{ApiV2, table_group::TableGroupKeyspace};
use futures::executor::block_on;
use kvproto::{
    metapb::{self, Region},
    raft_cmdpb::{AdminCmdType, AdminRequest, BatchSplitRequest, SplitRequest},
    raft_serverpb::RaftMessage,
    table_grouppb::{
        CapacityBudget, CapacityLimitAction, CapacityState, CapacityStatus, PlacementIntent,
        SplitPolicy, SplitPolicyMode, SplitSource as TableGroupSplitSource, TableGroup,
        TableGroupFragmentBinding, TableGroupHashAlgorithm, TableGroupIdentity,
        TableGroupMembership, TableGroupOperation, TableGroupOperationKind,
        TableGroupPartitionMethod, TableGroupPartitioning, TableGroupRegionBinding,
        TableGroupState,
    },
};
use pd_client::PdClient;
use raft::eraftpb::MessageType;
use rfstore::store::{
    Callback, CasualMessage, SplitSource,
    table_group::{QuarantineReason, RegistryError, TableGroupPhase, TableGroupStatus},
    transport::CasualRouter,
};
use test_raftstore::new_admin_request;
use test_rfstore::*;
use tikv_util::{
    HandyRwLock,
    codec::bytes::encode_bytes,
    config::{ReadableDuration, ReadableSize},
};

const WAIT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, PartialEq)]
struct RegionShardIdentity {
    region: Region,
    shard_id: u64,
    shard_version: u64,
    shard_start: Vec<u8>,
    shard_end: Vec<u8>,
    shard_keyspace_id: u32,
}

struct SnapshotCounter {
    region_id: u64,
    target_store_id: u64,
    isolate: Arc<AtomicBool>,
    count: Arc<AtomicUsize>,
}

impl Filter for SnapshotCounter {
    fn before(&self, msgs: &mut Vec<RaftMessage>) -> rfstore::Result<()> {
        let isolate = self.isolate.load(Ordering::SeqCst);
        let snapshots = msgs
            .iter()
            .filter(|msg| {
                !isolate
                    && msg.get_region_id() == self.region_id
                    && msg.get_to_peer().get_store_id() == self.target_store_id
                    && msg.get_message().get_msg_type() == MessageType::MsgSnapshot
            })
            .count();
        self.count.fetch_add(snapshots, Ordering::SeqCst);
        if isolate {
            msgs.retain(|msg| {
                msg.get_region_id() != self.region_id
                    || msg.get_to_peer().get_store_id() != self.target_store_id
            });
        }
        Ok(())
    }
}

fn configure_table_group(cluster: &mut Cluster<NodeCluster>) {
    cluster.cfg.raft_store.table_group.enabled = true;
    cluster.cfg.raft_store.table_group.refresh_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.table_group.negative_cache_ttl = ReadableDuration::millis(100);
    cluster.cfg.raft_store.table_group.retry_initial_backoff = ReadableDuration::millis(50);
    cluster.cfg.raft_store.table_group.retry_max_backoff = ReadableDuration::millis(100);
    cluster.cfg.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(50);
}

fn exact_keyspace_region(cluster: &mut Cluster<NodeCluster>, keyspace_id: u32) -> Region {
    let (raw_start, raw_end) = ApiV2::get_txn_keyspace_range(keyspace_id);
    let start = encode_bytes(&raw_start);
    let end = encode_bytes(&raw_end);

    let mut region = cluster.pd_client.get_region(&start).unwrap();
    if region.get_start_key() != start {
        cluster.must_split(&region, &start);
        region = cluster.pd_client.get_region(&start).unwrap();
    }
    if region.get_end_key() != end {
        cluster.must_split(&region, &end);
        region = cluster.pd_client.get_region(&start).unwrap();
    }

    assert_eq!(region.get_start_key(), start);
    assert_eq!(region.get_end_key(), end);
    region
}

fn table_group(
    region: &Region,
    keyspace_id: u32,
    table_group_id: u64,
    metadata_version: u64,
    state: TableGroupState,
) -> TableGroup {
    let mut identity = TableGroupIdentity::default();
    identity.set_keyspace_id(keyspace_id);
    identity.set_table_group_id(table_group_id);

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
    budget.set_max_data_bytes(1_000_000);
    budget.set_max_write_bytes_per_second(1_000_000);
    budget.set_max_requests_per_second(1_000_000);
    budget.set_max_raft_log_bytes(1_000_000);
    budget.set_max_snapshot_bytes(1_000_000);
    budget.set_max_recovery_seconds(1_000);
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
        operation.set_token(b"integration-create".to_vec());
        operation.set_kind(TableGroupOperationKind::TableGroupOperationKindCreate);
        operation.set_base_metadata_version(metadata_version - 1);
        operation.set_target_metadata_version(metadata_version);
        group.set_pending_operation(operation);
    } else if state == TableGroupState::TableGroupStateUpdatingMembership {
        let mut prepared = TableGroupMembership::default();
        prepared.set_version(2);
        group.set_prepared_membership(prepared);

        let mut operation = TableGroupOperation::default();
        operation.set_token(b"integration-membership".to_vec());
        operation.set_kind(TableGroupOperationKind::TableGroupOperationKindUpdateMembership);
        operation.set_base_metadata_version(metadata_version - 1);
        operation.set_target_metadata_version(metadata_version);
        group.set_pending_operation(operation);
    }
    group
}

fn exact_partitioned_regions(
    cluster: &mut Cluster<NodeCluster>,
    keyspace_id: u32,
    table_group_id: u64,
    partition_count: u32,
) -> Vec<Region> {
    exact_keyspace_region(cluster, keyspace_id);
    let ranges = (0..partition_count)
        .map(|fragment_id| {
            TableGroupKeyspace::fragmented(keyspace_id, table_group_id, fragment_id)
                .unwrap()
                .fragment_region_range(partition_count)
                .unwrap()
        })
        .collect::<Vec<_>>();
    for split_key in ranges.iter().skip(1).map(|range| encode_bytes(&range.0)) {
        let region = cluster.pd_client.get_region(&split_key).unwrap();
        if region.get_start_key() != split_key {
            cluster.must_split(&region, &split_key);
        }
    }

    let regions = block_on(cluster.pd_client.scan_regions(
        encode_bytes(&ranges.first().unwrap().0),
        encode_bytes(&ranges.last().unwrap().1),
        partition_count as usize + 1,
    ))
    .unwrap()
    .into_iter()
    .map(|mut region| region.take_region())
    .collect::<Vec<_>>();
    assert_eq!(regions.len(), partition_count as usize);
    for ((region, expected), fragment_id) in regions.iter().zip(&ranges).zip(0..partition_count) {
        assert_eq!(region.get_start_key(), encode_bytes(&expected.0));
        assert_eq!(region.get_end_key(), encode_bytes(&expected.1));
        assert_ne!(region.get_id(), 0, "fragment {fragment_id}");
    }
    regions
}

fn partitioned_table_group(
    regions: &[Region],
    keyspace_id: u32,
    table_group_id: u64,
    metadata_version: u64,
) -> TableGroup {
    let mut group = table_group(
        &regions[0],
        keyspace_id,
        table_group_id,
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
    cluster: &Cluster<NodeCluster>,
    keyspace_id: u32,
    table_group_id: u64,
    metadata_version: u64,
    partition_count: u32,
) -> TableGroup {
    let mut identity = TableGroupIdentity::default();
    identity.set_keyspace_id(keyspace_id);
    identity.set_table_group_id(table_group_id);
    let timer = Instant::now();
    loop {
        if let Some(authority) = block_on(cluster.pd_client.get_table_group(identity.clone()))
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
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!(
                "Table Group {}/{} did not converge all {} fragments at metadata version {}",
                keyspace_id, table_group_id, partition_count, metadata_version
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_partitioned_routes(
    cluster: &Cluster<NodeCluster>,
    regions: &[Region],
    leaders: &[metapb::Peer],
    keyspace_id: u32,
    table_group_id: u64,
) {
    assert_eq!(regions.len(), leaders.len());
    let timer = Instant::now();
    loop {
        let routes_match =
            regions
                .iter()
                .zip(leaders)
                .enumerate()
                .all(|(fragment_id, (region, leader))| {
                    cluster
                        .sim
                        .wl()
                        .table_group_registry(leader.get_store_id())
                        .route_snapshot(keyspace_id, table_group_id, fragment_id as u64)
                        .is_ok_and(|snapshot| {
                            snapshot.fragment_id() == fragment_id as u32
                                && snapshot.region_id() == region.get_id()
                                && snapshot.fragment_count() == regions.len() as u32
                        })
                });
        if routes_match {
            return;
        }
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!(
                "Table Group {keyspace_id}/{table_group_id} did not expose one converged route snapshot for all {} fragments",
                regions.len()
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn registry_status(
    cluster: &Cluster<NodeCluster>,
    store_id: u64,
    region_id: u64,
) -> Option<TableGroupStatus> {
    cluster
        .sim
        .wl()
        .table_group_registry(store_id)
        .status(region_id)
}

fn region_shard_identity(
    cluster: &Cluster<NodeCluster>,
    store_id: u64,
    region_id: u64,
) -> RegionShardIdentity {
    let region = block_on(cluster.pd_client.get_region_by_id(region_id))
        .unwrap()
        .unwrap();
    let peer = region
        .get_peers()
        .iter()
        .find(|peer| peer.get_store_id() == store_id)
        .unwrap();
    let local_state = cluster.region_local_state(peer.get_id(), store_id).unwrap();
    let shard = cluster.get_engine(store_id).get_shard(region_id).unwrap();

    RegionShardIdentity {
        region: local_state.get_region().clone(),
        shard_id: shard.id,
        shard_version: shard.ver,
        shard_start: shard.range.outer_start.to_vec(),
        shard_end: shard.range.outer_end.to_vec(),
        shard_keyspace_id: shard.range.keyspace_id,
    }
}

fn wait_for_store_phase(
    cluster: &Cluster<NodeCluster>,
    store_id: u64,
    region_id: u64,
    metadata_version: u64,
    phase: TableGroupPhase,
) {
    let timer = Instant::now();
    loop {
        let status = registry_status(cluster, store_id, region_id);
        let identity = region_shard_identity(cluster, store_id, region_id);
        if status.is_some_and(|status| {
            status.phase == phase
                && status
                    .mirror
                    .is_some_and(|mirror| mirror.applied_metadata_version() == metadata_version)
        }) && identity.region.has_table_group()
            && identity
                .region
                .get_table_group()
                .get_applied_metadata_version()
                == metadata_version
        {
            return;
        }
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!(
                "store {} Table Group Region {} did not reach {:?} at metadata version {}",
                store_id, region_id, phase, metadata_version
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn split_with_source(
    cluster: &mut Cluster<NodeCluster>,
    region: &Region,
    split_key: &[u8],
    source: SplitSource,
) -> kvproto::raft_cmdpb::RaftCmdResponse {
    let leader = cluster.leader_of_region(region.get_id()).unwrap();
    let router = cluster.sim.rl().get_router(leader.get_store_id()).unwrap();
    let (tx, rx) = mpsc::channel();
    CasualRouter::send(
        &router,
        region.get_id(),
        CasualMessage::SplitRegion {
            region_epoch: region.get_region_epoch().clone(),
            split_keys: vec![split_key.to_vec()],
            callback: Callback::write(Box::new(move |response| {
                tx.send(response.response).unwrap();
            })),
            source,
        },
    );
    rx.recv_timeout(WAIT_TIMEOUT).unwrap()
}

fn force_initial_flush(cluster: &mut Cluster<NodeCluster>, region: &Region) {
    let leader = cluster.leader_of_region(region.get_id()).unwrap();
    let router = cluster.sim.rl().get_router(leader.get_store_id()).unwrap();
    let (tx, rx) = mpsc::channel();
    CasualRouter::send(
        &router,
        region.get_id(),
        CasualMessage::ForceSwitchMemTable {
            current_size: 0,
            callback: Callback::write(Box::new(move |response| {
                tx.send(response.response).unwrap();
            })),
        },
    );
    let response = rx.recv_timeout(WAIT_TIMEOUT).unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);

    let timer = Instant::now();
    loop {
        let flushed = region.get_peers().iter().all(|peer| {
            cluster
                .get_engine(peer.get_store_id())
                .get_shard(region.get_id())
                .is_some_and(|shard| shard.get_initial_flushed())
        });
        if flushed {
            return;
        }
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!(
                "Table Group Region {} did not complete initial flush",
                region.get_id()
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn table_group_data_key(keyspace_id: u32, suffix: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let mut raw_key = ApiV2::get_txn_keyspace_prefix(keyspace_id);
    raw_key.extend_from_slice(suffix);
    let encoded_key = encode_bytes(&raw_key);
    (raw_key, encoded_key)
}

fn wait_for_phase(
    cluster: &mut Cluster<NodeCluster>,
    region_id: u64,
    metadata_version: u64,
    phase: TableGroupPhase,
) -> metapb::Peer {
    let timer = Instant::now();
    loop {
        if let Some(leader) = cluster.leader_of_region(region_id) {
            let status = registry_status(cluster, leader.get_store_id(), region_id);
            let persisted = block_on(cluster.pd_client.get_region_by_id(region_id))
                .unwrap()
                .and_then(|region| {
                    region
                        .get_peers()
                        .iter()
                        .find(|peer| peer.get_store_id() == leader.get_store_id())
                        .and_then(|peer| {
                            load_region_local_state(
                                &cluster.get_raft_engine(leader.get_store_id()),
                                peer.get_id(),
                            )
                        })
                });
            let persisted_version = persisted.and_then(|state| {
                state.get_region().has_table_group().then(|| {
                    state
                        .get_region()
                        .get_table_group()
                        .get_applied_metadata_version()
                })
            });
            if status.is_some_and(|status| {
                status.phase == phase
                    && status
                        .mirror
                        .is_some_and(|mirror| mirror.applied_metadata_version() == metadata_version)
            }) && persisted_version == Some(metadata_version)
            {
                return leader;
            }
        }
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!(
                "Table Group Region {} did not reach {:?} at metadata version {}; leader: {:?}, status: {:?}",
                region_id,
                phase,
                metadata_version,
                cluster.leader_of_region(region_id),
                cluster
                    .leader_of_region(region_id)
                    .and_then(|leader| registry_status(cluster, leader.get_store_id(), region_id))
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_quarantine(
    cluster: &mut Cluster<NodeCluster>,
    region_id: u64,
    reason: QuarantineReason,
) {
    let timer = Instant::now();
    loop {
        if let Some(leader) = cluster.leader_of_region(region_id) {
            if registry_status(cluster, leader.get_store_id(), region_id).is_some_and(|status| {
                status.phase == TableGroupPhase::Quarantined
                    && status.quarantine_reason == Some(reason)
            }) {
                return;
            }
        }
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!(
                "Table Group Region {} was not quarantined with {:?}",
                region_id, reason
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_lookup_after(cluster: &Cluster<NodeCluster>, previous: usize) {
    let timer = Instant::now();
    while cluster.pd_client.table_group_lookup_count() <= previous {
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!("Table Group authority lookup did not run");
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn assert_local_mirror(
    cluster: &Cluster<NodeCluster>,
    store_id: u64,
    region_id: u64,
    metadata_version: u64,
    phase: TableGroupPhase,
) {
    let status = registry_status(cluster, store_id, region_id).unwrap();
    assert_eq!(status.phase, phase);
    assert_eq!(
        status.mirror.unwrap().applied_metadata_version(),
        metadata_version
    );

    let identity = region_shard_identity(cluster, store_id, region_id);
    assert!(identity.region.has_table_group());
    assert_eq!(
        identity
            .region
            .get_table_group()
            .get_applied_metadata_version(),
        metadata_version
    );
}

#[test]
fn test_table_group_discovery_activation_leader_change_and_pd_outage() {
    // Attach a creating authority, then refresh it to the active version.
    let mut cluster = new_node_cluster(31, 3);
    configure_table_group(&mut cluster);
    cluster.run();
    let region = exact_keyspace_region(&mut cluster, 7);

    cluster.pd_client.put_table_group(table_group(
        &region,
        7,
        9001,
        1,
        TableGroupState::TableGroupStateCreating,
    ));
    wait_for_phase(
        &mut cluster,
        region.get_id(),
        1,
        TableGroupPhase::MirrorOnly,
    );

    cluster.pd_client.put_table_group(table_group(
        &region,
        7,
        9001,
        2,
        TableGroupState::TableGroupStateActive,
    ));
    let leader = wait_for_phase(&mut cluster, region.get_id(), 2, TableGroupPhase::Ready);

    // A matching refresh leaves both the registry and durable mirror unchanged.
    let lookups = cluster.pd_client.table_group_lookup_count();
    wait_for_lookup_after(&cluster, lookups);
    thread::sleep(Duration::from_millis(100));
    assert_local_mirror(
        &cluster,
        leader.get_store_id(),
        region.get_id(),
        2,
        TableGroupPhase::Ready,
    );

    // Transfer leadership and prove the new leader rehydrates the same version.
    let current = block_on(cluster.pd_client.get_region_by_id(region.get_id()))
        .unwrap()
        .unwrap();
    let next_leader = current
        .get_peers()
        .iter()
        .find(|peer| peer.get_store_id() != leader.get_store_id())
        .unwrap()
        .clone();
    cluster.must_transfer_leader(region.get_id(), next_leader.clone());
    let transferred = wait_for_phase(&mut cluster, region.get_id(), 2, TableGroupPhase::Ready);
    assert_eq!(transferred.get_store_id(), next_leader.get_store_id());

    // A transport outage cannot revoke an already applied mirror or readiness.
    let lookups = cluster.pd_client.table_group_lookup_count();
    cluster.pd_client.set_table_group_available(false);
    wait_for_lookup_after(&cluster, lookups);
    let registry = cluster
        .sim
        .wl()
        .table_group_registry(next_leader.get_store_id());
    assert!(registry.is_ready(region.get_id()));

    let (raw_start, _) = ApiV2::get_txn_keyspace_range(7);
    let mut raw_split_key = raw_start;
    raw_split_key.push(b'm');
    let split_key = encode_bytes(&raw_split_key);
    let (tx, rx) = mpsc::channel();
    cluster.split_region(
        &current,
        &split_key,
        Callback::write(Box::new(move |response| {
            tx.send(response.response).unwrap();
        })),
    );
    let response = rx.recv_timeout(WAIT_TIMEOUT).unwrap();
    assert!(response.get_header().has_error());
    assert!(
        response
            .get_header()
            .get_error()
            .get_message()
            .contains("SplitForbidden")
    );
    assert_eq!(
        cluster.pd_client.get_region(&split_key).unwrap().get_id(),
        region.get_id()
    );

    // An unrelated ordinary Region retains the existing write path.
    let ordinary = cluster.pd_client.get_region(b"ordinary").unwrap();
    assert!(!ordinary.has_table_group());
    assert_eq!(
        registry_status(&cluster, next_leader.get_store_id(), ordinary.get_id()),
        None
    );
    cluster.must_put(b"ordinary", b"value");
    assert_eq!(cluster.get(b"ordinary").unwrap(), b"value");

    // An authoritative NOT_FOUND revokes readiness until matching authority
    // reappears, without removing the durable mirror.
    cluster.pd_client.set_table_group_available(true);
    cluster.pd_client.remove_table_group(7, 9001);
    wait_for_quarantine(
        &mut cluster,
        region.get_id(),
        QuarantineReason::AuthorityMissing,
    );
    cluster.pd_client.put_table_group(table_group(
        &region,
        7,
        9001,
        2,
        TableGroupState::TableGroupStateActive,
    ));
    wait_for_phase(&mut cluster, region.get_id(), 2, TableGroupPhase::Ready);
}

#[test]
fn test_table_group_prepared_membership_holds_base_mirror_until_active() {
    // Activate the base authority and record the durable mirror owner.
    let mut cluster = new_node_cluster(35, 1);
    configure_table_group(&mut cluster);
    cluster.run();
    let region = exact_keyspace_region(&mut cluster, 35);
    cluster.pd_client.put_table_group(table_group(
        &region,
        35,
        9501,
        2,
        TableGroupState::TableGroupStateActive,
    ));
    let leader = wait_for_phase(&mut cluster, region.get_id(), 2, TableGroupPhase::Ready);

    // PREPARED becomes UpdatePending but never advances the durable mirror.
    let prepared = table_group(
        &region,
        35,
        9501,
        3,
        TableGroupState::TableGroupStateUpdatingMembership,
    );
    cluster.pd_client.put_table_group(prepared.clone());
    wait_for_phase(
        &mut cluster,
        region.get_id(),
        2,
        TableGroupPhase::UpdatePending,
    );
    let lookups = cluster.pd_client.table_group_lookup_count();
    wait_for_lookup_after(&cluster, lookups);
    thread::sleep(Duration::from_millis(100));
    assert_local_mirror(
        &cluster,
        leader.get_store_id(),
        region.get_id(),
        2,
        TableGroupPhase::UpdatePending,
    );

    // PD ACTIVE advances metadata again and is the only target applied by CSE.
    let mut active = prepared;
    active.set_metadata_version(4);
    active.set_status_version(4);
    active.set_state(TableGroupState::TableGroupStateActive);
    active.set_active_membership(active.get_prepared_membership().clone());
    active.clear_prepared_membership();
    active.clear_pending_operation();
    cluster.pd_client.put_table_group(active);
    wait_for_phase(&mut cluster, region.get_id(), 4, TableGroupPhase::Ready);
}

#[test]
fn test_table_group_discovery_quarantines_binding_mismatches() {
    // Start one cluster and isolate each malformed authority in its own keyspace.
    let mut cluster = new_node_cluster(32, 1);
    configure_table_group(&mut cluster);
    cluster.run();

    // A keyspace mismatch is detected against the live Shard keyspace.
    let keyspace_region = exact_keyspace_region(&mut cluster, 21);
    let keyspace_group = table_group(
        &keyspace_region,
        121,
        9101,
        1,
        TableGroupState::TableGroupStateActive,
    );
    cluster
        .pd_client
        .put_table_group_for_region(21, keyspace_region.get_id(), keyspace_group);
    wait_for_quarantine(
        &mut cluster,
        keyspace_region.get_id(),
        QuarantineReason::ShardMismatch,
    );

    // Region identity must match both the lookup and live Region.
    let region_mismatch = exact_keyspace_region(&mut cluster, 22);
    let mut region_group = table_group(
        &region_mismatch,
        22,
        9102,
        1,
        TableGroupState::TableGroupStateActive,
    );
    region_group
        .mut_region_binding()
        .set_region_id(region_mismatch.get_id() + 1000);
    cluster
        .pd_client
        .put_table_group_for_region(22, region_mismatch.get_id(), region_group);
    wait_for_quarantine(
        &mut cluster,
        region_mismatch.get_id(),
        QuarantineReason::RegionMismatch,
    );

    // Region epoch changes cannot be accepted as an authority refresh.
    let epoch_mismatch = exact_keyspace_region(&mut cluster, 23);
    let mut epoch_group = table_group(
        &epoch_mismatch,
        23,
        9103,
        1,
        TableGroupState::TableGroupStateActive,
    );
    let next_epoch = epoch_group
        .get_region_binding()
        .get_region_epoch()
        .get_version()
        + 1;
    epoch_group
        .mut_region_binding()
        .mut_region_epoch()
        .set_version(next_epoch);
    cluster
        .pd_client
        .put_table_group_for_region(23, epoch_mismatch.get_id(), epoch_group);
    wait_for_quarantine(
        &mut cluster,
        epoch_mismatch.get_id(),
        QuarantineReason::EpochMismatch,
    );

    // Shard identity is checked independently from Region identity.
    let shard_mismatch = exact_keyspace_region(&mut cluster, 24);
    let mut shard_group = table_group(
        &shard_mismatch,
        24,
        9104,
        1,
        TableGroupState::TableGroupStateActive,
    );
    shard_group
        .mut_region_binding()
        .set_shard_id(shard_mismatch.get_id() + 1000);
    cluster
        .pd_client
        .put_table_group_for_region(24, shard_mismatch.get_id(), shard_group);
    wait_for_quarantine(
        &mut cluster,
        shard_mismatch.get_id(),
        QuarantineReason::ShardMismatch,
    );

    // Unrelated ordinary traffic remains available after all quarantines.
    cluster.must_put(b"ordinary-mismatch-control", b"value");
}

#[test]
fn test_table_group_split_sources_and_restart_preserve_identity() {
    // Attach one active Table Group and capture its complete Region/Shard state.
    let mut cluster = new_node_cluster(33, 1);
    configure_table_group(&mut cluster);
    cluster.run();
    let region = exact_keyspace_region(&mut cluster, 30);

    let active = table_group(&region, 30, 9301, 2, TableGroupState::TableGroupStateActive);
    cluster.pd_client.put_table_group(active.clone());
    let leader = wait_for_phase(&mut cluster, region.get_id(), 2, TableGroupPhase::Ready);
    let before = region_shard_identity(&cluster, leader.get_store_id(), region.get_id());

    // Exercise every external split entry point before checking the policy API.
    let (_, split_key) = table_group_data_key(30, b"split");
    for source in [
        SplitSource::Load,
        SplitSource::Schema,
        SplitSource::Pd("table-group-integration"),
        SplitSource::Peer("table-group-integration".to_owned()),
    ] {
        let response = split_with_source(&mut cluster, &region, &split_key, source);
        assert!(response.get_header().has_error());
        assert!(
            response
                .get_header()
                .get_error()
                .get_message()
                .contains("SplitForbidden")
        );
    }

    let mut admin = AdminRequest::default();
    admin.set_cmd_type(AdminCmdType::BatchSplit);
    let mut batch = BatchSplitRequest::default();
    let mut split = SplitRequest::default();
    split.set_split_key(split_key.clone());
    split.set_new_region_id(33_001);
    split.set_new_peer_ids(vec![33_002]);
    split.set_right_derive(true);
    batch.mut_requests().push(split);
    admin.set_splits(batch);
    let request = new_admin_request(region.get_id(), region.get_region_epoch(), admin);
    let response = cluster
        .call_command_on_leader(request, WAIT_TIMEOUT)
        .unwrap();
    assert!(response.get_header().has_error());
    assert!(
        response
            .get_header()
            .get_error()
            .get_message()
            .contains("SplitForbidden")
    );

    // The registry rejects the complete stable split-source enum as well.
    let registry = cluster.sim.wl().table_group_registry(leader.get_store_id());
    for source in [
        TableGroupSplitSource::SplitSourceAutomaticSize,
        TableGroupSplitSource::SplitSourceAutomaticKeyCount,
        TableGroupSplitSource::SplitSourceAutomaticLoad,
        TableGroupSplitSource::SplitSourceManualRequest,
        TableGroupSplitSource::SplitSourceAdminCommand,
        TableGroupSplitSource::SplitSourceRecoveryReplay,
    ] {
        assert!(matches!(
            registry.ensure_split_allowed(&before.region, source),
            Err(RegistryError::SplitForbidden { split_source, .. }) if split_source == source
        ));
    }
    assert_eq!(
        region_shard_identity(&cluster, leader.get_store_id(), region.get_id()),
        before
    );

    // Restart against a structural authority conflict and preserve exact local
    // identity while entering sticky quarantine.
    cluster.stop_node(leader.get_store_id());
    let mut conflicting = active;
    conflicting.set_metadata_version(3);
    conflicting.set_status_version(3);
    conflicting
        .mut_region_binding()
        .set_shard_id(region.get_id() + 1);
    cluster.pd_client.put_table_group(conflicting);
    cluster.run_node(leader.get_store_id()).unwrap();
    wait_for_quarantine(
        &mut cluster,
        region.get_id(),
        QuarantineReason::ShardMismatch,
    );
    assert_eq!(
        region_shard_identity(&cluster, leader.get_store_id(), region.get_id()),
        before
    );

    cluster.pd_client.put_table_group(table_group(
        &region,
        30,
        9301,
        2,
        TableGroupState::TableGroupStateActive,
    ));
    let lookup_count = cluster.pd_client.table_group_lookup_count();
    wait_for_lookup_after(&cluster, lookup_count);
    assert_eq!(
        registry_status(&cluster, leader.get_store_id(), region.get_id())
            .unwrap()
            .phase,
        TableGroupPhase::Quarantined
    );

    // An explicit restart is the operator intervention that clears volatile
    // structural quarantine before matching authority can restore readiness.
    cluster.stop_node(leader.get_store_id());
    cluster.run_node(leader.get_store_id()).unwrap();
    wait_for_phase(&mut cluster, region.get_id(), 2, TableGroupPhase::Ready);
}

#[test]
fn test_partitioned_table_group_routes_nine_regions_after_full_restart() {
    const KEYSPACE_ID: u32 = 36;
    const TABLE_GROUP_ID: u64 = 9_601;
    const PARTITION_COUNT: u32 = 9;

    // Build the exact nine-Region chain and publish one logical authority.
    let mut cluster = new_node_cluster(36, 3);
    configure_table_group(&mut cluster);
    cluster.run();
    let regions =
        exact_partitioned_regions(&mut cluster, KEYSPACE_ID, TABLE_GROUP_ID, PARTITION_COUNT);
    cluster.pd_client.put_table_group(partitioned_table_group(
        &regions,
        KEYSPACE_ID,
        TABLE_GROUP_ID,
        2,
    ));

    // Every fragment becomes independently Ready, then PD publishes one
    // converged authority record for every Registry route lookup.
    let leaders = regions
        .iter()
        .map(|region| wait_for_phase(&mut cluster, region.get_id(), 2, TableGroupPhase::Ready))
        .collect::<Vec<_>>();
    let authority = wait_for_converged_partitioned_authority(
        &cluster,
        KEYSPACE_ID,
        TABLE_GROUP_ID,
        2,
        PARTITION_COUNT,
    );
    cluster.pd_client.put_table_group(authority);
    wait_for_partitioned_routes(&cluster, &regions, &leaders, KEYSPACE_ID, TABLE_GROUP_ID);

    // Stop and restart the complete data plane, then prove durable mirrors
    // rebuild the same nine fragment routes without changing authority.
    for store_id in 1..=3 {
        cluster.stop_node(store_id);
    }
    for store_id in 1..=3 {
        cluster.run_node(store_id).unwrap();
    }
    let leaders = regions
        .iter()
        .map(|region| wait_for_phase(&mut cluster, region.get_id(), 2, TableGroupPhase::Ready))
        .collect::<Vec<_>>();
    wait_for_partitioned_routes(&cluster, &regions, &leaders, KEYSPACE_ID, TABLE_GROUP_ID);
}

#[test]
fn test_table_group_snapshot_retains_exact_mirror_and_shard_identity() {
    // Configure aggressive log truncation so the isolated follower needs a
    // real Raft snapshot.
    let mut cluster = new_node_cluster(34, 3);
    configure_table_group(&mut cluster);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(20);
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(5);
    cluster.cfg.raft_store.raft_log_gc_size_limit = Some(ReadableSize(1));
    cluster.cfg.raft_store.merge_max_log_gap = 4;
    cluster.cfg.raft_store.raft_log_gc_threshold = 5;
    cluster.run();
    let region = exact_keyspace_region(&mut cluster, 31);

    // Attach the group on all peers and flush initial Shard state.
    cluster.pd_client.put_table_group(table_group(
        &region,
        31,
        9401,
        2,
        TableGroupState::TableGroupStateActive,
    ));
    wait_for_phase(&mut cluster, region.get_id(), 2, TableGroupPhase::Ready);
    wait_for_store_phase(&cluster, 3, region.get_id(), 2, TableGroupPhase::Ready);
    force_initial_flush(&mut cluster, &region);

    // Isolate store 3 after recording the exact pre-snapshot identity.
    let store_one_peer = region
        .get_peers()
        .iter()
        .find(|peer| peer.get_store_id() == 1)
        .unwrap()
        .clone();
    cluster.must_transfer_leader(region.get_id(), store_one_peer);
    let before = region_shard_identity(&cluster, 3, region.get_id());
    let store_three_peer = region
        .get_peers()
        .iter()
        .find(|peer| peer.get_store_id() == 3)
        .unwrap();
    let follower_last_index = cluster
        .raft_state(store_three_peer.get_id(), 3)
        .unwrap()
        .get_last_index();
    let snapshot_count = Arc::new(AtomicUsize::new(0));
    let isolate = Arc::new(AtomicBool::new(true));
    cluster.add_send_filter_on_node(
        1,
        Box::new(SnapshotCounter {
            region_id: region.get_id(),
            target_store_id: 3,
            isolate: Arc::clone(&isolate),
            count: Arc::clone(&snapshot_count),
        }),
    );

    let (raw_key, encoded_key) = table_group_data_key(31, b"snapshot");
    for _ in 0..300 {
        cluster
            .put_custom(&encoded_key, new_put_cmd(&raw_key, b"value"))
            .unwrap();
    }

    let leader = cluster.leader_of_region(region.get_id()).unwrap();
    let leader_store_id = leader.get_store_id();
    cluster.wait_log_truncated(leader.get_id(), leader_store_id, follower_last_index + 1);

    isolate.store(false, Ordering::SeqCst);
    must_get_equal(&cluster.get_engine(3), region.get_id(), &raw_key, b"value");

    let timer = Instant::now();
    while snapshot_count.load(Ordering::SeqCst) == 0 {
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!("Table Group follower did not receive a Raft snapshot");
        }
        thread::sleep(Duration::from_millis(20));
    }
    wait_for_store_phase(&cluster, 3, region.get_id(), 2, TableGroupPhase::MirrorOnly);
    assert_eq!(region_shard_identity(&cluster, 3, region.get_id()), before);
    cluster.clear_send_filters();
}
