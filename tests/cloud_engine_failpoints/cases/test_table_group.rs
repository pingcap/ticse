// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use futures::executor::block_on;
use kvproto::{
    metapb::Region,
    raft_serverpb::RaftMessage,
    table_grouppb::{
        CapacityBudget, CapacityLimitAction, CapacityState, CapacityStatus, PlacementIntent,
        SplitPolicy, SplitPolicyMode, TableGroup, TableGroupIdentity, TableGroupMembership,
        TableGroupRegionBinding, TableGroupState,
    },
};
use pd_client::PdClient;
use rfstore::store::{
    Callback, CasualMessage,
    table_group::{TableGroupPhase, TableGroupStatus},
    transport::CasualRouter,
};
use test_rfstore::*;
use tikv_util::{
    HandyRwLock,
    codec::bytes::encode_bytes,
    config::{ReadableDuration, ReadableSize},
};

use super::FailpointGuard;

const WAIT_TIMEOUT: Duration = Duration::from_secs(10);

struct SnapshotGate {
    region_id: u64,
    target_store_id: u64,
    isolate: Arc<AtomicBool>,
}

impl Filter for SnapshotGate {
    fn before(&self, msgs: &mut Vec<RaftMessage>) -> rfstore::Result<()> {
        if self.isolate.load(Ordering::SeqCst) {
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
    region
}

fn active_table_group(
    region: &Region,
    keyspace_id: u32,
    table_group_id: u64,
    metadata_version: u64,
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
    group.set_state(TableGroupState::TableGroupStateActive);
    group.set_active_membership(membership);
    group.set_region_binding(binding);
    group.set_split_policy(split_policy);
    group.set_capacity_budget(budget);
    group.set_capacity_status(capacity_status);
    group.set_placement_intent(placement);
    group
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

fn persisted_region(cluster: &Cluster<NodeCluster>, store_id: u64, region_id: u64) -> Region {
    let region = block_on(cluster.pd_client.get_region_by_id(region_id))
        .unwrap()
        .unwrap();
    let peer = region
        .get_peers()
        .iter()
        .find(|peer| peer.get_store_id() == store_id)
        .unwrap();
    cluster
        .region_local_state(peer.get_id(), store_id)
        .unwrap()
        .take_region()
}

fn wait_for_mirror(
    cluster: &Cluster<NodeCluster>,
    store_id: u64,
    region_id: u64,
    metadata_version: u64,
) {
    let timer = Instant::now();
    loop {
        let region = persisted_region(cluster, store_id, region_id);
        if region.has_table_group()
            && region.get_table_group().get_applied_metadata_version() == metadata_version
        {
            return;
        }
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!(
                "store {} did not persist Table Group Region {} version {}",
                store_id, region_id, metadata_version
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_phase(
    cluster: &mut Cluster<NodeCluster>,
    region_id: u64,
    metadata_version: u64,
    phase: TableGroupPhase,
) {
    let timer = Instant::now();
    loop {
        if let Some(leader) = cluster.leader_of_region(region_id) {
            let status = registry_status(cluster, leader.get_store_id(), region_id);
            if status.is_some_and(|status| {
                status.phase == phase
                    && status
                        .mirror
                        .is_some_and(|mirror| mirror.applied_metadata_version() == metadata_version)
            }) {
                wait_for_mirror(cluster, leader.get_store_id(), region_id, metadata_version);
                return;
            }
        }
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!(
                "Table Group Region {} did not reach {:?} at version {}",
                region_id, phase, metadata_version
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn force_initial_flush(cluster: &mut Cluster<NodeCluster>, region: &Region) {
    let leader = cluster.leader_of_region(region.get_id()).unwrap();
    let router = cluster.sim.rl().get_router(leader.get_store_id()).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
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
    while !region.get_peers().iter().all(|peer| {
        cluster
            .get_engine(peer.get_store_id())
            .get_shard(region.get_id())
            .is_some_and(|shard| shard.get_initial_flushed())
    }) {
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!("Table Group Region did not complete initial flush");
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn run_crash_before_rfengine_persistence() {
    // Hold proposals before durability and prove no mirror becomes visible.
    let failpoint = FailpointGuard::new().cfg("table_group_before_rfengine_persistence", "return");
    let mut cluster = new_node_cluster(41, 1);
    configure_table_group(&mut cluster);
    cluster.run();
    let region = exact_keyspace_region(&mut cluster, 41);
    let lookups = cluster.pd_client.table_group_lookup_count();
    cluster
        .pd_client
        .put_table_group(active_table_group(&region, 41, 9501, 1));

    let timer = Instant::now();
    while cluster.pd_client.table_group_lookup_count() <= lookups {
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!("Table Group discovery did not reach the pre-persistence boundary");
        }
        thread::sleep(Duration::from_millis(20));
    }
    thread::sleep(Duration::from_millis(200));
    assert!(!persisted_region(&cluster, 1, region.get_id()).has_table_group());
    assert!(
        !cluster
            .sim
            .wl()
            .table_group_registry(1)
            .is_ready(region.get_id())
    );

    // Restart without the failpoint and complete the original attachment.
    cluster.stop_node(1);
    drop(failpoint);
    cluster.run_node(1).unwrap();
    wait_for_phase(&mut cluster, region.get_id(), 1, TableGroupPhase::Ready);
}

fn run_crash_after_persistence_before_publication() {
    // Persist the mirror while preventing its volatile registry publication.
    let failpoint = FailpointGuard::new().cfg("table_group_before_apply_publication", "return");
    let mut cluster = new_node_cluster(42, 1);
    configure_table_group(&mut cluster);
    cluster.run();
    let region = exact_keyspace_region(&mut cluster, 42);
    cluster
        .pd_client
        .put_table_group(active_table_group(&region, 42, 9502, 1));

    wait_for_mirror(&cluster, 1, region.get_id(), 1);
    assert!(
        !cluster
            .sim
            .wl()
            .table_group_registry(1)
            .is_ready(region.get_id())
    );
    // Restart from the durable mirror and rehydrate matching authority.
    cluster.stop_node(1);
    drop(failpoint);
    cluster.run_node(1).unwrap();
    wait_for_phase(&mut cluster, region.get_id(), 1, TableGroupPhase::Ready);
}

fn run_crash_after_publication_before_heartbeat() {
    // Publish readiness while suppressing the immediate activation heartbeat.
    let failpoint = FailpointGuard::new().cfg(
        "table_group_after_apply_publication_before_heartbeat",
        "return",
    );
    let mut cluster = new_node_cluster(43, 1);
    configure_table_group(&mut cluster);
    cluster.run();
    let region = exact_keyspace_region(&mut cluster, 43);
    cluster
        .pd_client
        .put_table_group(active_table_group(&region, 43, 9503, 1));

    wait_for_phase(&mut cluster, region.get_id(), 1, TableGroupPhase::Ready);
    // Restart and prove ordinary refresh repairs the missed heartbeat boundary.
    cluster.stop_node(1);
    drop(failpoint);
    cluster.run_node(1).unwrap();
    wait_for_phase(&mut cluster, region.get_id(), 1, TableGroupPhase::Ready);
}

fn run_crash_during_snapshot_recovery() {
    // Configure a three-peer cluster that forces snapshot recovery for store 3.
    let mut cluster = new_node_cluster(44, 3);
    configure_table_group(&mut cluster);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(20);
    cluster.cfg.raft_store.raft_log_gc_size_limit = Some(ReadableSize(1));
    cluster.cfg.raft_store.merge_max_log_gap = 4;
    cluster.run();
    let region = exact_keyspace_region(&mut cluster, 44);
    cluster
        .pd_client
        .put_table_group(active_table_group(&region, 44, 9504, 1));
    wait_for_phase(&mut cluster, region.get_id(), 1, TableGroupPhase::Ready);
    wait_for_mirror(&cluster, 3, region.get_id(), 1);
    force_initial_flush(&mut cluster, &region);

    // Isolate the follower after the Table Group mirror is durable everywhere.
    let store_one_peer = region
        .get_peers()
        .iter()
        .find(|peer| peer.get_store_id() == 1)
        .unwrap()
        .clone();
    cluster.must_transfer_leader(region.get_id(), store_one_peer);
    let store_three_peer = region
        .get_peers()
        .iter()
        .find(|peer| peer.get_store_id() == 3)
        .unwrap();
    let follower_last_index = cluster
        .raft_state(store_three_peer.get_id(), 3)
        .unwrap()
        .get_last_index();

    let isolate = Arc::new(AtomicBool::new(true));
    cluster.add_send_filter_on_node(
        1,
        Box::new(SnapshotGate {
            region_id: region.get_id(),
            target_store_id: 3,
            isolate: Arc::clone(&isolate),
        }),
    );
    let mut raw_key = ApiV2::get_txn_keyspace_prefix(44);
    raw_key.extend_from_slice(b"snapshot-crash");
    let encoded_key = encode_bytes(&raw_key);
    for _ in 0..300 {
        cluster
            .put_custom(&encoded_key, new_put_cmd(&raw_key, b"value"))
            .unwrap();
    }
    let leader = cluster.leader_of_region(region.get_id()).unwrap();
    cluster.wait_log_truncated(leader.get_id(), 1, follower_last_index + 1);

    let failpoint = FailpointGuard::new().cfg("table_group_during_snapshot_recovery", "return");
    isolate.store(false, Ordering::SeqCst);
    must_get_equal(&cluster.get_engine(3), region.get_id(), &raw_key, b"value");

    let timer = Instant::now();
    loop {
        if registry_status(&cluster, 3, region.get_id())
            .is_some_and(|status| status.phase == TableGroupPhase::MirrorOnly)
        {
            break;
        }
        if timer.elapsed() >= WAIT_TIMEOUT {
            panic!("snapshot recovery failpoint did not publish mirror-only state");
        }
        thread::sleep(Duration::from_millis(20));
    }

    cluster.stop_node(3);
    drop(failpoint);
    cluster.run_node(3).unwrap();
    cluster.clear_send_filters();
    let store_three_peer = region
        .get_peers()
        .iter()
        .find(|peer| peer.get_store_id() == 3)
        .unwrap()
        .clone();
    cluster.must_transfer_leader(region.get_id(), store_three_peer);
    wait_for_phase(&mut cluster, region.get_id(), 1, TableGroupPhase::Ready);
}

#[test]
fn test_table_group_crash_boundaries_recover_after_restart() {
    run_crash_before_rfengine_persistence();
    run_crash_after_persistence_before_publication();
    run_crash_after_publication_before_heartbeat();
    run_crash_during_snapshot_recovery();
}
