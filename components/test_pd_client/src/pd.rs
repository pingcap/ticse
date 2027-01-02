// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cmp,
    collections::{
        BTreeMap,
        Bound::{Excluded, Unbounded},
        HashMap as StdHashMap, hash_map,
    },
    iter::FromIterator,
    str::FromStr,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant as StdInstant, SystemTime},
};

use cloud_encryption::KeyspaceEncryptionConfig;
use collections::{HashMap, HashMapEntry, HashSet};
use fail::fail_point;
use futures::{
    channel::mpsc::{self, UnboundedReceiver, UnboundedSender},
    compat::Future01CompatExt,
    executor::block_on,
    future::{BoxFuture, FutureExt, err, ok, ready},
    stream,
    stream::StreamExt,
};
use keys::{self, data_key, enc_end_key, enc_start_key};
use kvproto::{
    metapb::{self, PeerRole},
    pdpb::{
        self, ChangePeer, ChangePeerV2, CheckPolicy, Merge, RegionHeartbeatResponse, SplitRegion,
        TransferLeader,
    },
    replication_modepb::{
        DrAutoSyncState, RegionReplicationStatus, ReplicationMode, ReplicationStatus,
        StoreDrAutoSyncStatus,
    },
};
use pd_client::{
    BucketMeta, BucketStat, Error, FeatureGate, Key, PdClient, PdFuture, RegionInfo, RegionStat,
    Result,
};
use raft::eraftpb::ConfChangeType;
use security::GetSecurityManager;
use tikv_util::{
    Either, HandyRwLock,
    config::ReadableDuration,
    store::{QueryStats, check_key_in_region, find_peer, is_learner, new_learner_peer, new_peer},
    time::{Instant, UnixSecs},
    timer::GLOBAL_TIMER_HANDLE,
};
use tokio_timer::timer::Handle;
use txn_types::{GcState, NULL_KEYSPACE_ID, TSO_PHYSICAL_SHIFT_BITS, TimeStamp};

use super::*;

pub const INIT_EPOCH_CONF_VER: u64 = 1;
pub const INIT_EPOCH_VER: u64 = 1;

fn pd_test_wait_retry_count() -> usize {
    if std::env::var_os("LLVM_PROFILE_FILE").is_some() {
        // Slower when running with coverage, increase the retry count to avoid CI
        // failure.
        2_000
    } else {
        500
    }
}

struct Store {
    store: metapb::Store,
    region_ids: HashSet<u64>,
    sender: UnboundedSender<pdpb::RegionHeartbeatResponse>,
    receiver: Option<UnboundedReceiver<pdpb::RegionHeartbeatResponse>>,
}

impl Default for Store {
    fn default() -> Store {
        let (tx, rx) = mpsc::unbounded();
        Store {
            store: Default::default(),
            region_ids: Default::default(),
            sender: tx,
            receiver: Some(rx),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum SchedulePolicy {
    /// Repeat an Operator.
    Repeat(isize),
    /// Repeat till succcess.
    TillSuccess,
    /// Stop immediately.
    Stop,
}

impl SchedulePolicy {
    fn schedule(&mut self) -> bool {
        match *self {
            SchedulePolicy::Repeat(ref mut c) => {
                if *c > 0 {
                    *c -= 1;
                    true
                } else {
                    false
                }
            }
            SchedulePolicy::TillSuccess => true,
            SchedulePolicy::Stop => false,
        }
    }
}

#[derive(Clone, Debug)]
enum Operator {
    AddPeer {
        // Left: to be added.
        // Right: pending peer.
        peer: Either<metapb::Peer, metapb::Peer>,
        policy: SchedulePolicy,
    },
    RemovePeer {
        peer: metapb::Peer,
        policy: SchedulePolicy,
    },
    TransferLeader {
        peer: metapb::Peer,
        peers: Vec<metapb::Peer>,
        policy: SchedulePolicy,
    },
    MergeRegion {
        source_region_id: u64,
        target_region_id: u64,
        policy: Arc<RwLock<SchedulePolicy>>,
    },
    SplitRegion {
        region_epoch: metapb::RegionEpoch,
        policy: pdpb::CheckPolicy,
        keys: Vec<Vec<u8>>,
    },
    LeaveJoint {
        policy: SchedulePolicy,
    },
    JointConfChange {
        add_peers: Vec<metapb::Peer>,
        to_add_peers: Vec<metapb::Peer>,
        remove_peers: Vec<metapb::Peer>,
        policy: SchedulePolicy,
    },
}

pub fn sleep_ms(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

fn change_peer(change_type: ConfChangeType, peer: metapb::Peer) -> pdpb::ChangePeer {
    let mut cp = pdpb::ChangePeer::default();
    cp.set_change_type(change_type);
    cp.set_peer(peer);
    cp
}

pub fn new_pd_change_peer(
    change_type: ConfChangeType,
    peer: metapb::Peer,
) -> RegionHeartbeatResponse {
    let mut change_peer = ChangePeer::default();
    change_peer.set_change_type(change_type);
    change_peer.set_peer(peer);

    let mut resp = RegionHeartbeatResponse::default();
    resp.set_change_peer(change_peer);
    resp
}

pub fn new_pd_change_peer_v2(changes: Vec<ChangePeer>) -> RegionHeartbeatResponse {
    let mut change_peer = ChangePeerV2::default();
    change_peer.set_changes(changes.into());

    let mut resp = RegionHeartbeatResponse::default();
    resp.set_change_peer_v2(change_peer);
    resp
}

pub fn new_split_region(policy: CheckPolicy, keys: Vec<Vec<u8>>) -> RegionHeartbeatResponse {
    let mut split_region = SplitRegion::default();
    split_region.set_policy(policy);
    split_region.set_keys(keys.into());
    let mut resp = RegionHeartbeatResponse::default();
    resp.set_split_region(split_region);
    resp
}

pub fn new_pd_transfer_leader(
    peer: metapb::Peer,
    peers: Vec<metapb::Peer>,
) -> RegionHeartbeatResponse {
    let mut transfer_leader = TransferLeader::default();
    transfer_leader.set_peer(peer);
    transfer_leader.set_peers(peers.into());

    let mut resp = RegionHeartbeatResponse::default();
    resp.set_transfer_leader(transfer_leader);
    resp
}

pub fn new_pd_merge_region(target_region: metapb::Region) -> RegionHeartbeatResponse {
    let mut merge = Merge::default();
    merge.set_target(target_region);

    let mut resp = RegionHeartbeatResponse::default();
    resp.set_merge(merge);
    resp
}

impl Operator {
    fn make_region_heartbeat_response(
        &self,
        region_id: u64,
        cluster: &PdCluster,
    ) -> pdpb::RegionHeartbeatResponse {
        match *self {
            Operator::AddPeer { ref peer, .. } => {
                if let Either::Left(ref peer) = *peer {
                    let conf_change_type = if is_learner(peer) {
                        ConfChangeType::AddLearnerNode
                    } else {
                        ConfChangeType::AddNode
                    };
                    new_pd_change_peer_v2(vec![change_peer(conf_change_type, peer.clone())])
                } else {
                    pdpb::RegionHeartbeatResponse::default()
                }
            }
            Operator::RemovePeer { ref peer, .. } => {
                new_pd_change_peer_v2(vec![change_peer(ConfChangeType::RemoveNode, peer.clone())])
            }
            Operator::TransferLeader {
                ref peer,
                ref peers,
                ..
            } => new_pd_transfer_leader(peer.clone(), peers.clone()),
            Operator::MergeRegion {
                target_region_id, ..
            } => {
                if target_region_id == region_id {
                    pdpb::RegionHeartbeatResponse::default()
                } else {
                    let region = match cluster.get_region_by_id(target_region_id).unwrap() {
                        Some(region) => region,
                        None => {
                            // Target region not found would happen when test cases keep retrying
                            // even if the merge had succeeded. Ignore the stale merge request.
                            warn!("target region not found, region id {}", target_region_id);
                            return pdpb::RegionHeartbeatResponse::default();
                        }
                    };
                    if cluster.check_merge_target_integrity {
                        let mut all_exist = true;
                        for peer in region.get_peers() {
                            if cluster.pending_peers.contains_key(&peer.get_id()) {
                                all_exist = false;
                                break;
                            }
                        }
                        if all_exist {
                            new_pd_merge_region(region)
                        } else {
                            pdpb::RegionHeartbeatResponse::default()
                        }
                    } else {
                        new_pd_merge_region(region)
                    }
                }
            }
            Operator::SplitRegion {
                policy, ref keys, ..
            } => new_split_region(policy, keys.clone()),
            Operator::LeaveJoint { .. } => new_pd_change_peer_v2(vec![]),
            Operator::JointConfChange {
                ref to_add_peers,
                ref remove_peers,
                ..
            } => {
                let mut cps = Vec::with_capacity(to_add_peers.len() + remove_peers.len());
                for peer in to_add_peers.iter() {
                    let conf_change_type = if is_learner(peer) {
                        ConfChangeType::AddLearnerNode
                    } else {
                        ConfChangeType::AddNode
                    };
                    cps.push(change_peer(conf_change_type, peer.clone()));
                }
                for peer in remove_peers.iter() {
                    cps.push(change_peer(ConfChangeType::RemoveNode, peer.clone()));
                }
                new_pd_change_peer_v2(cps)
            }
        }
    }

    fn try_finished(
        &mut self,
        cluster: &PdCluster,
        region: &metapb::Region,
        leader: &metapb::Peer,
    ) -> bool {
        match *self {
            Operator::AddPeer {
                ref mut peer,
                ref mut policy,
            } => {
                if !policy.schedule() {
                    return true;
                }
                let pr = peer.clone();
                if let Either::Left(pr) = pr {
                    if region.get_peers().iter().any(|p| p == &pr) {
                        // TiKV is adding the peer right now,
                        // set it to Right so it will not be scheduled again.
                        *peer = Either::Right(pr);
                    } else {
                        // TiKV rejects AddNode.
                        return false;
                    }
                }
                if let Either::Right(ref pr) = *peer {
                    // Still adding peer?
                    return !cluster.pending_peers.contains_key(&pr.get_id());
                }
                unreachable!()
            }
            Operator::SplitRegion {
                ref region_epoch, ..
            } => region.get_region_epoch() != region_epoch,
            Operator::RemovePeer {
                ref peer,
                ref mut policy,
            } => region.get_peers().iter().all(|p| p != peer) || !policy.schedule(),
            Operator::TransferLeader {
                ref peer,
                ref peers,
                ref mut policy,
            } => leader == peer || peers.iter().any(|peer| leader == peer) || !policy.schedule(),
            Operator::MergeRegion {
                source_region_id,
                ref mut policy,
                ..
            } => {
                if cluster
                    .get_region_by_id(source_region_id)
                    .unwrap()
                    .is_none()
                {
                    *policy.write().unwrap() = SchedulePolicy::Stop;
                    false
                } else {
                    !policy.write().unwrap().schedule()
                }
            }
            Operator::LeaveJoint { ref mut policy } => {
                region.get_peers().iter().all(|p| {
                    p.get_role() != PeerRole::IncomingVoter
                        && p.get_role() != PeerRole::DemotingVoter
                }) || !policy.schedule()
            }
            Operator::JointConfChange {
                ref add_peers,
                ref remove_peers,
                ref mut policy,
                ..
            } => {
                let add = add_peers
                    .iter()
                    .all(|peer| region.get_peers().iter().any(|p| p == peer));

                let remove = remove_peers
                    .iter()
                    .all(|peer| region.get_peers().iter().all(|p| p != peer));

                add && remove || !policy.schedule()
            }
        }
    }
}

struct PdCluster {
    meta: metapb::Cluster,
    stores: HashMap<u64, Store>,
    regions: BTreeMap<Key, metapb::Region>,
    region_id_keys: HashMap<u64, Key>,
    region_approximate_size: HashMap<u64, u64>,
    region_approximate_keys: HashMap<u64, u64>,
    region_cpu_stats: HashMap<u64, pdpb::CpuStats>,
    region_last_report_ts: HashMap<u64, UnixSecs>,
    region_last_report_term: HashMap<u64, u64>,
    base_id: AtomicUsize,
    buckets: HashMap<u64, BucketStat>,

    store_stats: HashMap<u64, pdpb::StoreStats>,
    store_hotspots: HashMap<u64, HashMap<u64, pdpb::PeerStat>>,
    split_count: usize,

    // region id -> Operator
    operators: HashMap<u64, Operator>,
    enable_peer_count_check: bool,

    // region id -> leader
    leaders: HashMap<u64, metapb::Peer>,
    down_peers: HashMap<u64, pdpb::PeerStats>,
    pending_peers: HashMap<u64, metapb::Peer>,
    is_bootstraped: bool,

    gc_safe_point: u64,
    gc_service_safe_points: HashMap<String, GcServiceSafePoint>,
    global_gc_barriers: HashMap<String, (u64, Option<StdInstant>)>,
    global_gc_barrier_clock_offset: Duration,
    tso_window_floor: Option<u64>,
    global_gc_barrier_unimplemented: bool,
    keyspace_service_safe_points: HashMap<u32, HashMap<String, GcServiceSafePoint>>,
    min_resolved_ts: u64,
    keyspace_info_provider: Option<Arc<dyn KeyspaceInfoProvider>>,
    keyspace_gc_states: HashMap<u32, GcState>,
    gc_state_watchers: Vec<mpsc::Sender<Result<Vec<txn_types::GcStateChange>>>>,

    replication_status: Option<ReplicationStatus>,
    region_replication_status: HashMap<u64, RegionReplicationStatus>,

    // for merging
    pub check_merge_target_integrity: bool,

    unsafe_recovery_store_reports: HashMap<u64, pdpb::StoreReport>,
    unsafe_recovery_plan: HashMap<u64, pdpb::RecoveryPlan>,
}

impl PdCluster {
    fn new(cluster_id: u64) -> PdCluster {
        let mut meta = metapb::Cluster::default();
        meta.set_id(cluster_id);
        meta.set_max_peer_count(3);
        // To distinguish different test cases when running in parallel.
        let base_id = AtomicUsize::new(1000 * cluster_id as usize);

        let mut cluster = PdCluster {
            meta,
            stores: HashMap::default(),
            regions: BTreeMap::new(),
            region_id_keys: HashMap::default(),
            region_approximate_size: HashMap::default(),
            region_approximate_keys: HashMap::default(),
            region_cpu_stats: HashMap::default(),
            region_last_report_ts: HashMap::default(),
            region_last_report_term: HashMap::default(),
            base_id,
            store_stats: HashMap::default(),
            store_hotspots: HashMap::default(),
            split_count: 0,
            operators: HashMap::default(),
            enable_peer_count_check: true,
            leaders: HashMap::default(),
            down_peers: HashMap::default(),
            pending_peers: HashMap::default(),
            is_bootstraped: false,

            gc_safe_point: 0,
            gc_service_safe_points: HashMap::default(),
            global_gc_barriers: HashMap::default(),
            global_gc_barrier_clock_offset: Duration::ZERO,
            tso_window_floor: Some(0),
            global_gc_barrier_unimplemented: false,
            keyspace_service_safe_points: HashMap::default(),
            keyspace_info_provider: None,
            keyspace_gc_states: HashMap::default(),
            gc_state_watchers: Vec::new(),
            min_resolved_ts: 0,
            replication_status: None,
            region_replication_status: HashMap::default(),
            check_merge_target_integrity: true,
            unsafe_recovery_store_reports: HashMap::default(),
            unsafe_recovery_plan: HashMap::default(),
            buckets: HashMap::default(),
        };

        // Initialize the gc safe point as 0.
        // Otherwise the first `set_gc_safe_point` would fail if it's later than another
        // `update_service_safe_point`.
        cluster.set_gc_safe_point(0).unwrap();
        cluster
    }

    fn bootstrap(&mut self, store: metapb::Store, region: metapb::Region) {
        // Now, some tests use multi peers in bootstrap,
        // disable this check.
        // TODO: enable this check later.
        // assert_eq!(region.get_peers().len(), 1);
        let store_id = store.get_id();
        let mut s = Store {
            store,
            ..Default::default()
        };

        s.region_ids.insert(region.get_id());

        self.stores.insert(store_id, s);

        self.add_region(&region);
        self.is_bootstraped = true;
    }

    fn set_bootstrap(&mut self, is_bootstraped: bool) {
        self.is_bootstraped = is_bootstraped
    }

    // We don't care cluster id here, so any value like 0 in tests is ok.
    fn alloc_id(&self) -> Result<u64> {
        Ok(self.base_id.fetch_add(1, Ordering::Relaxed) as u64)
    }

    fn put_store(&mut self, store: metapb::Store) -> Result<()> {
        let store_id = store.get_id();
        // There is a race between put_store and handle_region_heartbeat_response. If
        // store id is 0, it means it's a placeholder created by latter, we just need to
        // update the meta. Otherwise we should overwrite it.
        if self
            .stores
            .get(&store_id)
            .is_none_or(|s| s.store.get_id() != 0)
        {
            self.stores.insert(
                store_id,
                Store {
                    store,
                    ..Default::default()
                },
            );
        } else {
            self.stores.get_mut(&store_id).unwrap().store = store;
        }
        Ok(())
    }

    fn get_store(&self, store_id: u64) -> Result<metapb::Store> {
        match self.stores.get(&store_id) {
            Some(s) if s.store.get_id() != 0 => {
                if s.store.state != metapb::StoreState::Tombstone {
                    Ok(s.store.clone())
                } else {
                    Err(Error::StoreTombstone(format!("{:?}", s.store)))
                }
            }
            _ => Err(box_err!("store {} not found", store_id)),
        }
    }

    fn get_all_stores(&self, exclude_tombstone: bool) -> Result<Vec<metapb::Store>> {
        Ok(self
            .stores
            .values()
            .filter_map(|s| {
                if s.store.get_id() != 0
                    && (!exclude_tombstone || s.store.state != metapb::StoreState::Tombstone)
                {
                    Some(s.store.clone())
                } else {
                    None
                }
            })
            .collect())
    }

    fn get_region(&self, key: Vec<u8>) -> Option<metapb::Region> {
        self.regions
            .range((Excluded(key), Unbounded))
            .next()
            .map(|(_, region)| region.clone())
    }

    fn scan_regions(&self, key: Vec<u8>, end_key: Vec<u8>, limit: usize) -> Vec<pdpb::Region> {
        let search_key = data_key(&key);
        let mut regions = vec![];
        // The upper bound of `range` should not be `Included(end_key)`, as `end_key`
        // of last expected regions can be bigger than `end_key`.
        for (_, region) in self.regions.range((Excluded(search_key), Unbounded)) {
            let mut pd_region = pdpb::Region::default();
            pd_region.set_region(region.clone());
            if let Some(p) = self.leaders.get(&region.id) {
                pd_region.set_leader(p.clone());
            }
            // TODO: set down_peers, pending_peers.

            regions.push(pd_region);
            if regions.len() == limit {
                break;
            }
            if !end_key.is_empty() && end_key.as_slice() <= region.get_end_key() {
                break;
            }
        }
        regions
    }

    fn get_region_by_id(&self, region_id: u64) -> Result<Option<metapb::Region>> {
        Ok(self
            .region_id_keys
            .get(&region_id)
            .and_then(|k| self.regions.get(k).cloned()))
    }

    fn get_region_approximate_size(&self, region_id: u64) -> Option<u64> {
        self.region_approximate_size.get(&region_id).cloned()
    }

    fn get_region_approximate_keys(&self, region_id: u64) -> Option<u64> {
        self.region_approximate_keys.get(&region_id).cloned()
    }

    fn get_region_cpu_stats(&self, region_id: u64) -> Option<pdpb::CpuStats> {
        self.region_cpu_stats.get(&region_id).cloned()
    }

    fn get_region_last_report_ts(&self, region_id: u64) -> Option<UnixSecs> {
        self.region_last_report_ts.get(&region_id).cloned()
    }

    fn get_region_last_report_term(&self, region_id: u64) -> Option<u64> {
        self.region_last_report_term.get(&region_id).cloned()
    }

    fn get_store_hotspots(&self, store_id: u64) -> Option<HashMap<u64, pdpb::PeerStat>> {
        self.store_hotspots.get(&store_id).cloned()
    }

    fn get_stores(&self) -> Vec<metapb::Store> {
        self.stores
            .values()
            .filter(|s| s.store.get_id() != 0)
            .map(|s| s.store.clone())
            .collect()
    }

    fn get_regions_number(&self) -> usize {
        self.regions.len()
    }

    fn add_region(&mut self, region: &metapb::Region) {
        let end_key = enc_end_key(region);
        assert!(
            self.regions
                .insert(end_key.clone(), region.clone())
                .is_none()
        );
        assert!(
            self.region_id_keys
                .insert(region.get_id(), end_key)
                .is_none()
        );
    }

    fn remove_region(&mut self, region: &metapb::Region) {
        let end_key = enc_end_key(region);
        assert!(self.regions.remove(&end_key).is_some());
        assert!(self.region_id_keys.remove(&region.get_id()).is_some());
    }

    fn get_overlap(&self, start_key: Vec<u8>, end_key: Vec<u8>) -> Vec<metapb::Region> {
        self.regions
            .range((Excluded(start_key), Unbounded))
            .map(|(_, r)| r.clone())
            .take_while(|exist_region| end_key > enc_start_key(exist_region))
            .collect()
    }

    fn check_put_region(&mut self, region: metapb::Region) -> Result<Vec<metapb::Region>> {
        let (start_key, end_key, incoming_epoch) = (
            enc_start_key(&region),
            enc_end_key(&region),
            region.get_region_epoch().clone(),
        );
        assert!(end_key > start_key);
        let created_by_unsafe_recovery = (!start_key.is_empty() || !end_key.is_empty())
            && incoming_epoch.get_version() == 0
            && incoming_epoch.get_conf_ver() == 0;
        let overlaps = self.get_overlap(start_key, end_key);
        if created_by_unsafe_recovery {
            // Allow recreated region by unsafe recover to overwrite other regions with a
            // "older" epoch.
            return Ok(overlaps);
        }
        for r in overlaps.iter() {
            if incoming_epoch.get_version() < r.get_region_epoch().get_version() {
                return Err(box_err!("epoch {:?} is stale.", incoming_epoch));
            }
        }
        if let Some(o) = self.get_region_by_id(region.get_id())? {
            let exist_epoch = o.get_region_epoch();
            if incoming_epoch.get_version() < exist_epoch.get_version()
                || incoming_epoch.get_conf_ver() < exist_epoch.get_conf_ver()
            {
                return Err(box_err!("epoch {:?} is stale.", incoming_epoch));
            }
        }
        Ok(overlaps)
    }

    fn handle_heartbeat(
        &mut self,
        mut region: metapb::Region,
        leader: metapb::Peer,
    ) -> Result<pdpb::RegionHeartbeatResponse> {
        let overlaps = self.check_put_region(region.clone())?;
        let same_region = {
            let (ver, conf_ver, start_key, end_key) = (
                region.get_region_epoch().get_version(),
                region.get_region_epoch().get_conf_ver(),
                region.get_start_key(),
                region.get_end_key(),
            );
            overlaps.len() == 1
                && overlaps[0].get_id() == region.get_id()
                && overlaps[0].get_region_epoch().get_version() == ver
                && overlaps[0].get_region_epoch().get_conf_ver() == conf_ver
                && overlaps[0].get_start_key() == start_key
                && overlaps[0].get_end_key() == end_key
        };
        if !same_region {
            debug!("region changed"; "from" => ?overlaps, "to" => ?region, "leader" => ?leader);
            // remove overlap regions
            for r in overlaps {
                self.remove_region(&r);
            }
            // remove stale region that have same id but different key range
            if let Some(o) = self.get_region_by_id(region.get_id())? {
                self.remove_region(&o);
            }
            self.add_region(&region);
        }
        let resp = self
            .poll_heartbeat_responses(region.clone(), leader.clone())
            .unwrap_or_else(|| {
                let mut resp = pdpb::RegionHeartbeatResponse::default();
                resp.set_region_id(region.get_id());
                resp.set_region_epoch(region.take_region_epoch());
                resp.set_target_peer(leader);
                resp
            });
        Ok(resp)
    }

    // max_peer_count check, the default operator for handling region heartbeat.
    fn handle_heartbeat_max_peer_count(
        &mut self,
        region: &metapb::Region,
        leader: &metapb::Peer,
    ) -> Option<Operator> {
        let max_peer_count = self.meta.get_max_peer_count() as usize;
        let peer_count = region.get_peers().len();
        match peer_count.cmp(&max_peer_count) {
            cmp::Ordering::Less => {
                // find the first store which the region has not covered.
                for store_id in self.stores.keys() {
                    if region
                        .get_peers()
                        .iter()
                        .all(|x| x.get_store_id() != *store_id)
                    {
                        let peer =
                            Either::Left(new_learner_peer(*store_id, self.alloc_id().unwrap()));
                        let policy = SchedulePolicy::Repeat(1);
                        return Some(Operator::AddPeer { peer, policy });
                    }
                }
            }
            cmp::Ordering::Greater => {
                // find the first peer which not leader.
                let pos = region
                    .get_peers()
                    .iter()
                    .position(|x| x.get_store_id() != leader.get_store_id())
                    .unwrap();
                let peer = region.get_peers()[pos].clone();
                let policy = SchedulePolicy::Repeat(1);
                return Some(Operator::RemovePeer { peer, policy });
            }
            _ => {
                if let Some(learner) = region
                    .get_peers()
                    .iter()
                    .find(|p| p.get_role() == PeerRole::Learner)
                {
                    let policy = SchedulePolicy::Repeat(1);
                    let mut voter = learner.clone();
                    voter.role = PeerRole::Voter;
                    return Some(Operator::AddPeer {
                        peer: Either::Left(voter),
                        policy,
                    });
                }
            }
        }

        None
    }

    fn poll_heartbeat_responses_for(
        &mut self,
        store_id: u64,
    ) -> Vec<pdpb::RegionHeartbeatResponse> {
        let mut resps = vec![];
        for (region_id, leader) in self.leaders.clone() {
            if leader.get_store_id() != store_id {
                continue;
            }
            if let Ok(Some(region)) = self.get_region_by_id(region_id) {
                if let Some(resp) = self.poll_heartbeat_responses(region, leader) {
                    resps.push(resp);
                }
            }
        }

        resps
    }

    fn poll_heartbeat_responses(
        &mut self,
        mut region: metapb::Region,
        leader: metapb::Peer,
    ) -> Option<pdpb::RegionHeartbeatResponse> {
        let region_id = region.get_id();
        let mut operator = None;
        if let Some(mut op) = self.operators.remove(&region_id) {
            if !op.try_finished(self, &region, &leader) {
                operator = Some(op);
            };
        } else if self.enable_peer_count_check {
            // There is no on-going operator, start next round.
            operator = self.handle_heartbeat_max_peer_count(&region, &leader);
        }

        let operator = operator?;
        debug!(
            "[region {}] schedule {:?} to {:?}, region: {:?}",
            region_id, operator, leader, region
        );

        let mut resp = operator.make_region_heartbeat_response(region.get_id(), self);
        self.operators.insert(region_id, operator);
        resp.set_region_id(region_id);
        resp.set_region_epoch(region.take_region_epoch());
        resp.set_target_peer(leader);
        Some(resp)
    }

    fn region_heartbeat(
        &mut self,
        term: u64,
        region: metapb::Region,
        leader: metapb::Peer,
        region_stat: RegionStat,
        replication_status: Option<RegionReplicationStatus>,
        bucket_meta: Option<metapb::BucketMeta>,
    ) -> Result<pdpb::RegionHeartbeatResponse> {
        for peer in region.get_peers() {
            self.down_peers.remove(&peer.get_id());
            self.pending_peers.remove(&peer.get_id());
        }
        for peer in region_stat.down_peers {
            self.down_peers.insert(peer.get_peer().get_id(), peer);
        }
        for p in region_stat.pending_peers {
            self.pending_peers.insert(p.get_id(), p);
        }
        if let Some(bucket) = bucket_meta {
            let mut meta = BucketMeta::from(&bucket);
            meta.region_id = region.get_id();
            meta.region_epoch = region.get_region_epoch().clone();

            self.buckets
                .entry(region.get_id())
                .and_modify(|current| {
                    if current.meta.version < meta.version {
                        *current = BucketStat {
                            meta: Arc::new(meta.clone()),
                            ..current.clone()
                        }
                    }
                })
                .or_insert(BucketStat {
                    meta: Arc::new(meta),
                    ..Default::default()
                });
        }
        self.leaders.insert(region.get_id(), leader.clone());

        self.region_approximate_size
            .insert(region.get_id(), region_stat.approximate_size);
        self.region_approximate_keys
            .insert(region.get_id(), region_stat.approximate_keys);
        self.region_cpu_stats
            .insert(region.get_id(), region_stat.cpu_stats);
        self.region_last_report_ts
            .insert(region.get_id(), region_stat.last_report_ts);
        self.region_last_report_term.insert(region.get_id(), term);

        if let Some(status) = replication_status {
            self.region_replication_status.insert(region.id, status);
        }
        fail_point!("test_raftstore::pd::region_heartbeat");

        self.handle_heartbeat(region, leader)
    }

    // Used by gc_worker to advance gc safe point.
    fn set_gc_safe_point(&mut self, safe_point: u64) -> Result<u64 /* new gc_safe_point */> {
        let svc_safe_point = GcServiceSafePoint {
            service: "gc_worker".to_owned(),
            safe_point,
        };
        self.update_gc_service_safe_point(svc_safe_point)
    }

    fn get_gc_safe_point(&self) -> u64 {
        self.gc_safe_point
    }

    fn global_gc_barrier_now(&self) -> StdInstant {
        StdInstant::now() + self.global_gc_barrier_clock_offset
    }

    fn min_active_global_gc_barrier(&self, now: StdInstant) -> Option<u64> {
        self.global_gc_barriers
            .values()
            .filter_map(|&(ts, expires_at)| expires_at.is_none_or(|exp| now <= exp).then_some(ts))
            .min()
    }

    fn global_gc_barrier_floor(&self, now: StdInstant) -> Result<u64> {
        if let Some(ts) = self.min_active_global_gc_barrier(now) {
            return Ok(ts);
        }
        let window = self
            .tso_window_floor
            .ok_or_else(|| -> Error { box_err!("missing persisted TSO window") })?;
        let unified_txn_safe_point = self
            .keyspace_gc_states
            .get(&NULL_KEYSPACE_ID)
            .map_or(0, |state| state.txn_safe_point.into_inner());
        Ok(window.max(unified_txn_safe_point).max(self.gc_safe_point))
    }

    fn set_global_gc_barrier(
        &mut self,
        barrier_id: String,
        requested: TimeStamp,
        ttl: Duration,
    ) -> Result<TimeStamp> {
        if self.global_gc_barrier_unimplemented {
            return Err(Error::Incompatible);
        }
        if !self.is_bootstraped {
            return Err(Error::ClusterNotBootstrapped(self.meta.get_id()));
        }
        if barrier_id.is_empty() || ttl.is_zero() {
            return Err(box_err!(
                "global GC barrier requires a nonempty ID and positive TTL"
            ));
        }

        let now = self.global_gc_barrier_now();
        let floor = self.global_gc_barrier_floor(now)?;
        let ts = if requested.is_zero() {
            floor
        } else {
            let ts = requested.into_inner();
            if ts < floor {
                return Err(Error::UnsafeGlobalGcBarrier {
                    requested,
                    message: format!(
                        "[PD:gc:ErrGlobalGCBarrierTSUnsafe] barrier timestamp is below floor {}",
                        floor
                    ),
                });
            }
            ts
        };
        let secs = ttl
            .as_secs()
            .saturating_add(u64::from(ttl.subsec_nanos() != 0));
        let expires_at = if secs >= i64::MAX as u64 {
            None
        } else {
            now.checked_add(Duration::from_secs(secs))
        };
        self.global_gc_barriers.insert(barrier_id, (ts, expires_at));
        Ok(ts.into())
    }

    fn set_keyspace_info_provider(
        &mut self,
        keyspace_info_provider: Option<Arc<dyn KeyspaceInfoProvider>>,
    ) {
        self.keyspace_info_provider = keyspace_info_provider;
    }

    fn get_all_keyspaces(&self) -> HashMap<u32, KeyspaceInfo> {
        match &self.keyspace_info_provider {
            Some(p) => p.get_all_keyspaces(),
            None => HashMap::from_iter(std::iter::once((
                NULL_KEYSPACE_ID,
                KeyspaceInfo {
                    id: NULL_KEYSPACE_ID,
                    name: "".into(),
                    keyspace_level_gc_enabled: false,
                    is_active: true,
                },
            ))),
        }
    }

    fn get_keyspace_info(&self, keyspace_id: u32) -> Option<KeyspaceInfo> {
        match &self.keyspace_info_provider {
            Some(p) => p.get_keyspace_info(keyspace_id),
            None => {
                if keyspace_id == NULL_KEYSPACE_ID {
                    Some(KeyspaceInfo {
                        id: NULL_KEYSPACE_ID,
                        name: "".into(),
                        keyspace_level_gc_enabled: false,
                        is_active: true,
                    })
                } else {
                    None
                }
            }
        }
    }

    fn mut_gc_state(&mut self, keyspace_id: u32) -> Result<&mut GcState> {
        if let Some(keyspace_info) = self.get_keyspace_info(keyspace_id) {
            if !keyspace_info.is_active {
                return Err(Error::Other(
                    format!(
                        "keyspace {} (\"{}\") is not in an active state",
                        keyspace_id, keyspace_info.name
                    )
                    .into(),
                ));
            }
        } else {
            return Err(Error::Other(
                format!("keyspace id {} not found", keyspace_id).into(),
            ));
        }

        Ok(self
            .keyspace_gc_states
            .entry(keyspace_id)
            .or_insert_with(|| GcState::default(keyspace_id)))
    }

    fn advance_txn_safe_point(
        &mut self,
        keyspace_id: u32,
        target: TimeStamp,
    ) -> Result<(TimeStamp, TimeStamp)> {
        let barrier = self.min_active_global_gc_barrier(self.global_gc_barrier_now());
        let state = self.mut_gc_state(keyspace_id)?;
        let old_txn_safe_point = state.txn_safe_point;
        if target < old_txn_safe_point {
            return Err(Error::Other("decreasing txn safe point".into()));
        }
        let new_txn_safe_point = barrier
            .map_or(target, |ts| target.min(ts.into()))
            .max(old_txn_safe_point);
        state.txn_safe_point = new_txn_safe_point;
        let state = state.clone();
        self.publish_gc_state(state);
        Ok((old_txn_safe_point, new_txn_safe_point))
    }

    fn advance_gc_safe_point(
        &mut self,
        keyspace_id: u32,
        target: TimeStamp,
    ) -> Result<(TimeStamp, TimeStamp)> {
        let state = self.mut_gc_state(keyspace_id)?;

        let old_gc_safe_point = state.gc_safe_point;
        if target < old_gc_safe_point {
            return Err(Error::Other("decreasing gc safe point".into()));
        }
        if target > state.txn_safe_point {
            return Err(Error::Other("gc safe point exceeds txn safe point".into()));
        }
        state.gc_safe_point = target;
        let state = state.clone();
        self.publish_gc_state(state);
        Ok((old_gc_safe_point, target))
    }

    // PD publishes the full state on every successful advance, so a new
    // subscriber can learn the current safe points even from a same-target retry.
    fn publish_gc_state(&mut self, state: GcState) {
        self.gc_state_watchers.retain_mut(|watcher| {
            watcher
                .try_send(Ok(vec![txn_types::GcStateChange::Upsert(state.clone())]))
                .is_ok()
        });
    }

    fn get_all_keyspace_gc_states(&self) -> HashMap<u32, GcState> {
        let keyspaces = self.get_all_keyspaces();
        let mut keyspace_gc_states = self.keyspace_gc_states.clone();
        keyspace_gc_states.retain(|id, _| keyspaces.get(id).is_some_and(|v| v.is_active));
        for (id, keyspace_info) in keyspaces {
            if keyspace_info.is_active && !keyspace_gc_states.contains_key(&id) {
                keyspace_gc_states.insert(id, GcState::default(id));
            }
        }
        keyspace_gc_states
    }

    fn update_keyspace_service_safe_point(
        &mut self,
        keyspace_id: u32,
        service: String,
        safe_point: TimeStamp,
        remove: bool,
    ) -> Result<u64> {
        let gc_safe_point = self.mut_gc_state(keyspace_id)?.gc_safe_point.into_inner();
        let service_safe_points = self
            .keyspace_service_safe_points
            .entry(keyspace_id)
            .or_default();
        if remove {
            service_safe_points.remove(&service);
        } else {
            let safe_point = safe_point.into_inner();
            if safe_point < gc_safe_point {
                return Err(Error::UnsafeServiceGcSafePoint {
                    requested: safe_point.into(),
                    current_minimal: gc_safe_point.into(),
                });
            }
            if let Some(current) = service_safe_points.get(&service) {
                if safe_point < current.safe_point {
                    return Err(Error::UnsafeServiceGcSafePoint {
                        requested: safe_point.into(),
                        current_minimal: current.safe_point.into(),
                    });
                }
            }
            service_safe_points.insert(
                service.clone(),
                GcServiceSafePoint {
                    service,
                    safe_point,
                },
            );
        }
        Ok(service_safe_points
            .values()
            .map(|service| service.safe_point)
            .min()
            .unwrap_or(gc_safe_point))
    }

    fn update_gc_service_safe_point(
        &mut self,
        svc_safe_point: GcServiceSafePoint,
    ) -> Result<u64 /* new gc_safe_point */> {
        info!("update_gc_service_safe_point: {:?}", svc_safe_point);
        match self
            .gc_service_safe_points
            .entry(svc_safe_point.service.clone())
        {
            hash_map::Entry::Occupied(mut e) => {
                if e.get().safe_point > svc_safe_point.safe_point {
                    warn!(
                        "service safe point rollback, current {:?}, requested {:?}",
                        e.get(),
                        svc_safe_point
                    );
                    return Err(Error::UnsafeServiceGcSafePoint {
                        requested: svc_safe_point.safe_point.into(),
                        current_minimal: e.get().safe_point.into(),
                    });
                }
                e.insert(svc_safe_point);
            }
            hash_map::Entry::Vacant(e) => {
                if self.gc_safe_point > svc_safe_point.safe_point {
                    warn!(
                        "service safe point smaller than gc safe point {}, requested {:?}",
                        self.gc_safe_point, svc_safe_point
                    );
                    return Err(Error::UnsafeServiceGcSafePoint {
                        requested: svc_safe_point.safe_point.into(),
                        current_minimal: self.gc_safe_point.into(),
                    });
                }
                e.insert(svc_safe_point);
            }
        }

        let new_safe_point = self.refresh_gc_safe_point();
        info!(
            "update_gc_service_safe_point: new gc_safe_point {}",
            new_safe_point
        );
        Ok(new_safe_point)
    }

    fn remove_gc_service_safe_point(&mut self, service: &str) {
        info!("remove_gc_service_safe_point: {}", service);
        self.gc_service_safe_points.remove(service);
        self.refresh_gc_safe_point();
    }

    fn refresh_gc_safe_point(&mut self) -> u64 {
        let service_safe_point = self
            .gc_service_safe_points
            .values()
            .map(|x| x.safe_point)
            .min()
            .unwrap_or(0);
        self.gc_safe_point = self
            .min_active_global_gc_barrier(self.global_gc_barrier_now())
            .map_or(service_safe_point, |ts| {
                service_safe_point.min(ts).max(self.gc_safe_point)
            });
        self.gc_safe_point
    }

    pub fn get_gc_service_safe_points(&self) -> Vec<GcServiceSafePoint> {
        self.gc_service_safe_points.values().cloned().collect()
    }

    fn set_min_resolved_ts(&mut self, min_resolved_ts: u64) {
        self.min_resolved_ts = min_resolved_ts;
    }

    fn get_min_resolved_ts(&self) -> u64 {
        self.min_resolved_ts
    }

    fn handle_store_heartbeat(&mut self, store_id: u64) -> Result<pdpb::StoreHeartbeatResponse> {
        debug!("Unsafe recovery, a heartbeat"; "store_id" => store_id, "plan" => ?self.unsafe_recovery_plan);
        let mut resp = pdpb::StoreHeartbeatResponse::default();
        if let Some((_, plan)) = self.unsafe_recovery_plan.remove_entry(&store_id) {
            debug!("Unsafe recovery, sending recovery plan"; "store_id" => store_id, "plan" => ?plan);
            resp.set_recovery_plan(plan);
        }

        Ok(resp)
    }

    fn set_unsafe_recovery_plan(&mut self, store_id: u64, recovery_plan: pdpb::RecoveryPlan) {
        self.unsafe_recovery_plan.insert(store_id, recovery_plan);
    }

    fn get_store_report(&mut self, store_id: u64) -> Option<pdpb::StoreReport> {
        self.unsafe_recovery_store_reports.remove(&store_id)
    }

    fn set_store_report(&mut self, store_id: u64, report: pdpb::StoreReport) {
        let _ = self.unsafe_recovery_store_reports.insert(store_id, report);
    }
}

fn check_stale_region(region: &metapb::Region, check_region: &metapb::Region) -> Result<()> {
    let epoch = region.get_region_epoch();
    let check_epoch = check_region.get_region_epoch();

    if check_epoch.get_version() < epoch.get_version()
        || check_epoch.get_conf_ver() < epoch.get_conf_ver()
    {
        return Err(box_err!(
            "epoch not match {:?}, we are now {:?}",
            check_epoch,
            epoch
        ));
    }
    Ok(())
}

// For test when a node is already bootstraped the cluster with the first region
pub fn bootstrap_with_first_region(pd_client: Arc<TestPdClient>) -> Result<()> {
    let mut region = metapb::Region::default();
    region.set_id(1);
    region.set_start_key(keys::EMPTY_KEY.to_vec());
    region.set_end_key(keys::EMPTY_KEY.to_vec());
    region.mut_region_epoch().set_version(INIT_EPOCH_VER);
    region.mut_region_epoch().set_conf_ver(INIT_EPOCH_CONF_VER);
    let peer = new_peer(1, 1);
    region.mut_peers().push(peer);
    pd_client.add_region(&region);
    pd_client.set_bootstrap(true);
    Ok(())
}

/// Test-only simulation of pd-cse keyspace-group TSO domains.
/// Each group is an independent monotonic TSO domain; allocation is a pure
/// counter (no wall clock) so tests are fully deterministic.
struct KeyspaceGroupTso {
    /// keyspace_id -> group_id (unmapped keyspaces use group 0).
    keyspace_to_group: HashMap<u32, u32>,
    /// group_id -> last allocated ts (monotonic per group).
    groups: HashMap<u32, AtomicU64>,
    /// Max value ever returned by `get_min_tso`. A new group must be
    /// initialized above this floor so its future allocations stay above
    /// every min-ts already handed out.
    min_tso_floor: AtomicU64,
}

pub struct TestPdClient {
    cluster_id: u64,
    cluster: Arc<RwLock<PdCluster>>,
    timer: Handle,
    is_incompatible: bool,
    tso: AtomicU64,
    trigger_tso_failure: AtomicBool,
    feature_gate: FeatureGate,
    trigger_leader_info_loss: AtomicBool,
    keyspace_encryption: RwLock<HashMap<u32, KeyspaceEncryptionConfig>>,
    keyspace_config: RwLock<StdHashMap<u32, StdHashMap<String, String>>>,
    /// Subscribers of `watch_keyspaces`, notified on keyspace config patches.
    keyspace_watchers: RwLock<Vec<UnboundedSender<Result<Vec<kvproto::keyspacepb::KeyspaceMeta>>>>>,
    scheduling_deny_rules: RwLock<StdHashMap<String, SchedulingDenyRule>>,
    keyspace_group_tso: RwLock<Option<KeyspaceGroupTso>>,
    fixed_min_tso: RwLock<Option<TimeStamp>>,
}

struct SchedulingDenyRule {
    ranges: Vec<(Vec<u8>, Vec<u8>)>,
    valid_until: StdInstant,
}

#[derive(Debug, PartialEq, Clone)]
pub struct GcServiceSafePoint {
    pub service: String,
    pub safe_point: u64,
    // Positive-TTL expiration is not supported for simplicity. A zero TTL
    // still removes the service, matching PD behavior.
    // pub expire_time: Option<Instant>,
}

impl TestPdClient {
    pub fn new(cluster_id: u64, is_incompatible: bool) -> TestPdClient {
        let feature_gate = FeatureGate::default();
        // For easy testing, most cases don't test upgrading.
        feature_gate.set_version("999.0.0").unwrap();
        TestPdClient {
            cluster_id,
            cluster: Arc::new(RwLock::new(PdCluster::new(cluster_id))),
            timer: GLOBAL_TIMER_HANDLE.clone(),
            is_incompatible,
            tso: AtomicU64::new(1),
            trigger_tso_failure: AtomicBool::new(false),
            trigger_leader_info_loss: AtomicBool::new(false),
            feature_gate,
            keyspace_encryption: Default::default(),
            keyspace_config: Default::default(),
            keyspace_watchers: Default::default(),
            scheduling_deny_rules: Default::default(),
            keyspace_group_tso: Default::default(),
            fixed_min_tso: Default::default(),
        }
    }

    /// Replaces a Region label rule used by test schedulers.
    pub fn set_region_label_rule(
        &self,
        rule: &pd_client::pd_control::LabelRule,
    ) -> std::result::Result<(), String> {
        let deny_label = rule
            .labels
            .iter()
            .find(|label| label.key == "schedule" && label.value == "deny");
        let mut rules = self.scheduling_deny_rules.write().unwrap();
        rules.retain(|_, rule| StdInstant::now() < rule.valid_until);
        let Some(label) = deny_label else {
            rules.remove(&rule.id);
            return Ok(());
        };
        if rule.rule_type != "key-range" {
            return Err(format!(
                "unsupported schedule=deny rule type {}",
                rule.rule_type
            ));
        }
        let ttl = ReadableDuration::from_str(&label.ttl)
            .map_err(|err| format!("invalid schedule=deny TTL {}: {err}", label.ttl))?
            .0;
        let valid_until = StdInstant::now()
            .checked_add(ttl)
            .ok_or_else(|| format!("schedule=deny TTL {} is too large", label.ttl))?;
        let ranges = rule
            .data
            .iter()
            .map(|range| {
                Ok((
                    hex::decode(&range.start_key)
                        .map_err(|err| format!("invalid schedule=deny start key: {err}"))?,
                    hex::decode(&range.end_key)
                        .map_err(|err| format!("invalid schedule=deny end key: {err}"))?,
                ))
            })
            .collect::<std::result::Result<Vec<_>, String>>()?;
        rules.insert(
            rule.id.clone(),
            SchedulingDenyRule {
                ranges,
                valid_until,
            },
        );
        Ok(())
    }

    /// Returns whether an active `schedule=deny` rule overlaps the Region.
    pub fn is_scheduling_denied(&self, region: &metapb::Region) -> bool {
        let now = StdInstant::now();
        self.scheduling_deny_rules
            .read()
            .unwrap()
            .values()
            .filter(|rule| now < rule.valid_until)
            .flat_map(|rule| &rule.ranges)
            .any(|(start_key, end_key)| {
                (end_key.is_empty() || region.get_start_key() < end_key.as_slice())
                    && (region.get_end_key().is_empty()
                        || start_key.as_slice() < region.get_end_key())
            })
    }

    /// Send the current metadata of `keyspace_id` to `watch_keyspaces`
    /// subscribers.
    fn notify_keyspace_watchers(&self, keyspace_id: u32) {
        let Some(info) = self.cluster.rl().get_keyspace_info(keyspace_id) else {
            return;
        };
        let Ok(meta) = self.keyspace_meta_from_info(info) else {
            return;
        };
        self.keyspace_watchers
            .write()
            .unwrap()
            .retain(|watcher| watcher.unbounded_send(Ok(vec![meta.clone()])).is_ok());
    }

    fn keyspace_meta_from_info(
        &self,
        info: KeyspaceInfo,
    ) -> Result<kvproto::keyspacepb::KeyspaceMeta> {
        let mut meta = kvproto::keyspacepb::KeyspaceMeta::default();
        meta.set_id(info.id);
        meta.set_name(info.name);

        let mut config = self
            .keyspace_config
            .read()
            .unwrap()
            .get(&meta.get_id())
            .cloned()
            .unwrap_or_default();

        if let Some(cfg) = self
            .keyspace_encryption
            .read()
            .unwrap()
            .get(&meta.get_id())
            .cloned()
        {
            let value = serde_json::to_string(&cfg).map_err(|e| {
                Error::Other(format!("serialize keyspace encryption: {}", e).into())
            })?;
            config.insert("encryption".to_owned(), value);
        }

        meta.set_config(config);
        Ok(meta)
    }

    pub fn get_stores(&self) -> Result<Vec<metapb::Store>> {
        Ok(self.cluster.rl().get_stores())
    }

    fn check_bootstrap(&self) -> Result<()> {
        if !self.is_cluster_bootstrapped().unwrap() {
            return Err(Error::ClusterNotBootstrapped(self.cluster_id));
        }

        Ok(())
    }

    fn is_regions_empty(&self) -> bool {
        self.cluster.rl().regions.is_empty()
    }

    fn schedule_operator(&self, region_id: u64, op: Operator) {
        let mut cluster = self.cluster.wl();
        match cluster.operators.entry(region_id) {
            HashMapEntry::Occupied(mut e) => {
                debug!(
                    "[region {}] schedule operator {:?} and remove {:?}",
                    region_id,
                    op,
                    e.get()
                );
                e.insert(op);
            }
            HashMapEntry::Vacant(e) => {
                debug!("[region {}] schedule operator {:?}", region_id, op);
                e.insert(op);
            }
        }
    }

    pub fn get_region_epoch(&self, region_id: u64) -> metapb::RegionEpoch {
        block_on(self.get_region_by_id(region_id))
            .unwrap()
            .unwrap()
            .take_region_epoch()
    }

    pub fn disable_default_operator(&self) {
        self.cluster.wl().enable_peer_count_check = false;
    }

    /// Takes a queued operator response for a store using the mock RPC server.
    /// In-process clients consume the same queue through their heartbeat
    /// stream.
    pub fn take_region_heartbeat_response(
        &self,
        store_id: u64,
    ) -> Option<pdpb::RegionHeartbeatResponse> {
        self.cluster
            .wl()
            .stores
            .get_mut(&store_id)?
            .receiver
            .as_mut()?
            .try_recv()
            .ok()
    }

    pub fn enable_default_operator(&self) {
        self.cluster.wl().enable_peer_count_check = true;
    }

    pub fn must_have_peer(&self, region_id: u64, peer: metapb::Peer) {
        for _ in 0..pd_test_wait_retry_count() {
            sleep_ms(10);
            let region = match block_on(self.get_region_by_id(region_id)).unwrap() {
                Some(region) => region,
                None => continue,
            };

            if let Some(p) = find_peer(&region, peer.get_store_id()) {
                if p == &peer {
                    return;
                }
            }
        }
        let region = block_on(self.get_region_by_id(region_id)).unwrap();
        panic!("region {:?} has no peer {:?}", region, peer);
    }

    pub fn must_none_peer(&self, region_id: u64, peer: metapb::Peer) {
        for _ in 0..pd_test_wait_retry_count() {
            sleep_ms(10);
            let region = match block_on(self.get_region_by_id(region_id)).unwrap() {
                Some(region) => region,
                None => continue,
            };
            match find_peer(&region, peer.get_store_id()) {
                None => return,
                Some(p) if p != &peer => return,
                _ => continue,
            }
        }
        let region = block_on(self.get_region_by_id(region_id)).unwrap();
        panic!("region {:?} has peer {:?}", region, peer);
    }

    pub fn must_none_pending_peer(&self, peer: metapb::Peer) {
        for _ in 0..pd_test_wait_retry_count() {
            sleep_ms(10);
            if self.cluster.rl().pending_peers.contains_key(&peer.get_id()) {
                continue;
            }
            return;
        }
        panic!("peer {:?} shouldn't be pending any more", peer);
    }

    pub fn must_finish_joint_confchange(
        &self,
        region_id: u64,
        add_peers: Vec<metapb::Peer>,
        remove_peers: Vec<metapb::Peer>,
    ) {
        for _ in 0..pd_test_wait_retry_count() {
            sleep_ms(10);
            let region = match block_on(self.get_region_by_id(region_id)).unwrap() {
                Some(region) => region,
                None => continue,
            };
            let add = add_peers
                .iter()
                .all(|peer| find_peer(&region, peer.get_store_id()) == Some(peer));
            let remove = remove_peers
                .iter()
                .all(|peer| find_peer(&region, peer.get_store_id()) != Some(peer));
            if add && remove {
                return;
            }
        }
        let region = block_on(self.get_region_by_id(region_id)).unwrap();
        panic!(
            "region {:?} did not apply joint confchange, add peers: {:?}, remove peers: {:?}",
            region, add_peers, remove_peers
        );
    }

    pub fn must_not_in_joint(&self, region_id: u64) {
        for _ in 0..pd_test_wait_retry_count() {
            sleep_ms(10);
            let region = match block_on(self.get_region_by_id(region_id)).unwrap() {
                Some(region) => region,
                None => continue,
            };
            let in_joint = region.get_peers().iter().any(|p| {
                p.get_role() == PeerRole::IncomingVoter || p.get_role() == PeerRole::DemotingVoter
            });
            if !in_joint {
                return;
            }
        }
        let region = block_on(self.get_region_by_id(region_id)).unwrap();
        panic!("region {:?} failed to leave joint", region);
    }

    pub fn add_region(&self, region: &metapb::Region) {
        self.cluster.wl().add_region(region)
    }

    pub fn try_transfer_leader(&self, region_id: u64, peer: metapb::Peer) {
        let op = Operator::TransferLeader {
            peer,
            peers: vec![],
            policy: SchedulePolicy::Repeat(5),
        };
        self.schedule_operator(region_id, op);
    }

    pub fn add_peer(&self, region_id: u64, peer: metapb::Peer) {
        let op = Operator::AddPeer {
            peer: Either::Left(peer),
            policy: SchedulePolicy::TillSuccess,
        };
        self.schedule_operator(region_id, op);
    }

    pub fn remove_peer(&self, region_id: u64, peer: metapb::Peer) {
        let op = Operator::RemovePeer {
            peer,
            policy: SchedulePolicy::TillSuccess,
        };
        self.schedule_operator(region_id, op);
    }

    pub fn try_remove_peer(&self, region_id: u64, peer: metapb::Peer) {
        let op = Operator::RemovePeer {
            peer,
            policy: SchedulePolicy::Repeat(5),
        };
        self.schedule_operator(region_id, op);
    }

    pub fn joint_confchange(
        &self,
        region_id: u64,
        mut changes: Vec<(ConfChangeType, metapb::Peer)>,
    ) -> (Vec<metapb::Peer>, Vec<metapb::Peer>) {
        let region = block_on(self.get_region_by_id(region_id)).unwrap().unwrap();
        let (mut add_peers, mut remove_peers) = (Vec::new(), Vec::new());

        let to_add_peers = changes
            .iter()
            .filter(|(c, _)| *c != ConfChangeType::RemoveNode)
            .map(|(_, p)| p)
            .cloned()
            .collect();

        // Simple confchange
        if changes.len() == 1 {
            match changes.pop().unwrap() {
                (ConfChangeType::RemoveNode, p) => remove_peers.push(p),
                (_, p) => add_peers.push(p),
            }
        } else {
            // Joint confchange
            for (change, mut peer) in changes {
                match (
                    find_peer(&region, peer.get_store_id()).map(|p| p.get_role()),
                    change,
                ) {
                    (None, ConfChangeType::AddNode) => {
                        peer.set_role(PeerRole::IncomingVoter);
                        add_peers.push(peer);
                    }
                    (Some(PeerRole::Voter), ConfChangeType::AddLearnerNode) => {
                        peer.set_role(PeerRole::DemotingVoter);
                        add_peers.push(peer);
                    }
                    (Some(PeerRole::Learner), ConfChangeType::AddNode) => {
                        peer.set_role(PeerRole::IncomingVoter);
                        add_peers.push(peer);
                    }
                    (_, ConfChangeType::RemoveNode) => remove_peers.push(peer),
                    _ => add_peers.push(peer),
                }
            }
        }
        let op = Operator::JointConfChange {
            add_peers: add_peers.clone(),
            to_add_peers,
            remove_peers: remove_peers.clone(),
            policy: SchedulePolicy::TillSuccess,
        };
        self.schedule_operator(region_id, op);
        (add_peers, remove_peers)
    }

    pub fn leave_joint(&self, region_id: u64) {
        let op = Operator::LeaveJoint {
            policy: SchedulePolicy::TillSuccess,
        };
        self.schedule_operator(region_id, op);
    }

    pub fn is_in_joint(&self, region_id: u64) -> bool {
        let region = block_on(self.get_region_by_id(region_id))
            .unwrap()
            .expect("region not exist");
        region.get_peers().iter().any(|p| {
            p.get_role() == PeerRole::IncomingVoter || p.get_role() == PeerRole::DemotingVoter
        })
    }

    pub fn must_add_peer(&self, region_id: u64, peer: metapb::Peer) {
        self.add_peer(region_id, peer.clone());
        self.must_have_peer(region_id, peer);
    }

    pub fn must_joint_confchange(
        &self,
        region_id: u64,
        changes: Vec<(ConfChangeType, metapb::Peer)>,
    ) {
        let (add, remove) = self.joint_confchange(region_id, changes);
        self.must_finish_joint_confchange(region_id, add, remove);
    }

    pub fn must_leave_joint(&self, region_id: u64) {
        self.leave_joint(region_id);
        self.must_not_in_joint(region_id);
    }

    pub fn must_merge(&self, from: u64, target: u64) {
        self.merge_region(from, target);

        self.check_merged_timeout(from, Duration::from_secs(30));
    }

    pub fn check_merged(&self, from: u64) -> bool {
        block_on(self.get_region_by_id(from)).unwrap().is_none()
    }

    pub fn check_merged_timeout(&self, from: u64, duration: Duration) {
        let timer = Instant::now();
        loop {
            let region = block_on(self.get_region_by_id(from)).unwrap();
            if let Some(r) = region {
                if timer.saturating_elapsed() > duration {
                    panic!("region {:?} is still not merged.", r);
                }
            } else {
                return;
            }
            sleep_ms(10);
        }
    }

    pub fn region_leader_must_be(&self, region_id: u64, peer: metapb::Peer) {
        for _ in 0..pd_test_wait_retry_count() {
            sleep_ms(10);
            if let Some(p) = self.cluster.rl().leaders.get(&region_id) {
                if *p == peer {
                    return;
                }
            }
        }
        panic!("region {} must have leader: {:?}", region_id, peer);
    }

    // check whether region is split by split_key or not.
    pub fn check_split(&self, region: &metapb::Region, split_key: &[u8]) -> bool {
        // E.g, 1 [a, c) -> 1 [a, b) + 2 [b, c)
        // use a to find new [a, b).
        // use b to find new [b, c)
        let left = match self.get_region(region.get_start_key()) {
            Err(_) => return false,
            Ok(left) => left,
        };

        if left.get_end_key() != split_key {
            return false;
        }

        let right = match self.get_region(split_key) {
            Err(_) => return false,
            Ok(right) => right,
        };

        if right.get_start_key() != split_key {
            return false;
        }
        left.get_region_epoch().get_version() > region.get_region_epoch().get_version()
            && right.get_region_epoch().get_version() > region.get_region_epoch().get_version()
    }

    pub fn get_store_stats(&self, store_id: u64) -> Option<pdpb::StoreStats> {
        self.cluster.rl().store_stats.get(&store_id).cloned()
    }

    pub fn get_split_count(&self) -> usize {
        self.cluster.rl().split_count
    }

    pub fn get_down_peers(&self) -> HashMap<u64, pdpb::PeerStats> {
        self.cluster.rl().down_peers.clone()
    }

    pub fn get_pending_peers(&self) -> HashMap<u64, metapb::Peer> {
        self.cluster.rl().pending_peers.clone()
    }

    pub fn set_bootstrap(&self, is_bootstraped: bool) {
        self.cluster.wl().set_bootstrap(is_bootstraped);
    }

    /// Returns the number of open GC state subscriptions for test
    /// synchronization.
    pub fn gc_state_watch_count(&self) -> usize {
        self.cluster
            .rl()
            .gc_state_watchers
            .iter()
            .filter(|watcher| !watcher.is_closed())
            .count()
    }

    pub fn configure_dr_auto_sync(&self, label_key: &str) {
        let mut status = ReplicationStatus::default();
        status.set_mode(ReplicationMode::DrAutoSync);
        status.mut_dr_auto_sync().label_key = label_key.to_owned();
        let mut cluster = self.cluster.wl();
        status.mut_dr_auto_sync().state_id = cluster
            .replication_status
            .as_ref()
            .map(|s| s.get_dr_auto_sync().state_id + 1)
            .unwrap_or(1);
        cluster.replication_status = Some(status);
    }

    pub fn switch_replication_mode(&self, state: DrAutoSyncState, available_stores: Vec<u64>) {
        let mut cluster = self.cluster.wl();
        let status = cluster.replication_status.as_mut().unwrap();
        let dr = status.mut_dr_auto_sync();
        dr.state_id += 1;
        dr.set_state(state);
        dr.available_stores = available_stores;
    }

    pub fn region_replication_status(&self, region_id: u64) -> RegionReplicationStatus {
        self.cluster
            .rl()
            .region_replication_status
            .get(&region_id)
            .unwrap()
            .to_owned()
    }

    pub fn get_region_approximate_size(&self, region_id: u64) -> Option<u64> {
        self.cluster.rl().get_region_approximate_size(region_id)
    }

    pub fn get_region_approximate_keys(&self, region_id: u64) -> Option<u64> {
        self.cluster.rl().get_region_approximate_keys(region_id)
    }

    pub fn get_region_cpu_stats(&self, region_id: u64) -> Option<pdpb::CpuStats> {
        self.cluster.rl().get_region_cpu_stats(region_id)
    }

    pub fn get_region_last_report_ts(&self, region_id: u64) -> Option<UnixSecs> {
        self.cluster.rl().get_region_last_report_ts(region_id)
    }

    pub fn get_region_last_report_term(&self, region_id: u64) -> Option<u64> {
        self.cluster.rl().get_region_last_report_term(region_id)
    }

    pub fn get_store_hotspots(&self, store_id: u64) -> Option<HashMap<u64, pdpb::PeerStat>> {
        self.cluster.rl().get_store_hotspots(store_id)
    }

    /// Set the GC safe point. The return "new gc_safe_point" would be less
    /// than the given one when there is any service safe point blocking the
    /// advancing of GC safe point.
    pub fn set_gc_safe_point(&self, safe_point: u64) -> Result<u64 /* new gc_safe_point */> {
        self.cluster.wl().set_gc_safe_point(safe_point)
    }

    pub fn get_gc_service_safe_points(&self) -> Vec<GcServiceSafePoint> {
        self.cluster.rl().get_gc_service_safe_points()
    }

    /// Set the persisted TSO window floor used when no global barrier is
    /// active.
    pub fn set_tso_window_floor(&self, floor: Option<u64>) {
        self.cluster.wl().tso_window_floor = floor;
    }

    /// Toggle support for the native barrier RPC.
    pub fn set_global_gc_barrier_unimplemented(&self, unimplemented: bool) {
        self.cluster.wl().global_gc_barrier_unimplemented = unimplemented;
    }

    /// Advance the clock used to check global barrier expiration.
    pub fn advance_global_gc_barrier_clock(&self, offset: Duration) {
        self.cluster.wl().global_gc_barrier_clock_offset += offset;
    }

    /// Inspect a stored barrier. A permanent barrier has no expiration.
    pub fn global_gc_barrier(&self, id: &str) -> Option<(u64, Option<StdInstant>)> {
        self.cluster.rl().global_gc_barriers.get(id).copied()
    }

    pub(crate) fn update_service_gc_safe_point(
        &self,
        name: String,
        safe_point: TimeStamp,
        ttl: Duration,
    ) -> Result<u64> {
        let mut cluster = self.cluster.wl();
        if !cluster.global_gc_barrier_unimplemented && name == "native_br" {
            if !cluster.is_bootstraped {
                return Err(Error::ClusterNotBootstrapped(cluster.meta.get_id()));
            }
            if ttl.is_zero() {
                cluster.global_gc_barriers.remove(&name);
                cluster.refresh_gc_safe_point();
                return Ok(0);
            }
            return match cluster.set_global_gc_barrier(name, safe_point, ttl) {
                Ok(ts) => {
                    if ts > safe_point {
                        Err(Error::UnsafeServiceGcSafePoint {
                            requested: safe_point,
                            current_minimal: ts,
                        })
                    } else {
                        Ok(ts.into_inner())
                    }
                }
                Err(Error::UnsafeGlobalGcBarrier { requested, .. }) => {
                    let floor = cluster.global_gc_barrier_floor(cluster.global_gc_barrier_now())?;
                    Err(Error::UnsafeServiceGcSafePoint {
                        requested,
                        current_minimal: floor.into(),
                    })
                }
                Err(err) => Err(err),
            };
        }
        if ttl.is_zero() {
            cluster.remove_gc_service_safe_point(&name);
            return Ok(cluster.gc_safe_point);
        }
        cluster.update_gc_service_safe_point(GcServiceSafePoint {
            service: name,
            safe_point: safe_point.into_inner(),
        })
    }

    pub fn get_min_resolved_ts(&self) -> u64 {
        self.cluster.rl().get_min_resolved_ts()
    }

    pub fn trigger_tso_failure(&self) {
        self.trigger_tso_failure.store(true, Ordering::SeqCst);
    }

    pub fn trigger_leader_info_loss(&self) {
        self.trigger_leader_info_loss.store(true, Ordering::SeqCst);
    }

    pub fn shutdown_store(&self, store_id: u64) {
        match self.cluster.write() {
            Ok(mut c) => {
                c.stores.remove(&store_id);
            }
            Err(e) => {
                safe_panic!("failed to acquire write lock: {:?}", e)
            }
        }
    }

    pub fn ignore_merge_target_integrity(&self) {
        self.cluster.wl().check_merge_target_integrity = false;
    }

    /// The next generated TSO will be `ts + 1`. See `get_tso()` and
    /// `batch_get_tso()`.
    pub fn set_tso(&self, ts: TimeStamp) {
        let old = self.tso.swap(ts.into_inner(), Ordering::SeqCst);
        if old > ts.into_inner() {
            panic!(
                "cannot decrease tso. current tso: {}; trying to set to: {}",
                old, ts
            );
        }
    }

    /// Makes GetMinTS return the given timestamp until this method is called
    /// again.
    pub fn set_fixed_min_tso(&self, ts: TimeStamp) {
        *self.fixed_min_tso.wl() = Some(ts);
    }

    /// Maps a keyspace to a TSO group, enabling keyspace-group TSO mode.
    ///
    /// Test-only: simulates pd-cse per-keyspace-group TSO domains, where each
    /// group is an independent monotonic TSO oracle.
    pub fn set_keyspace_tso_group(&self, keyspace_id: u32, group_id: u32) {
        let mut guard = self.keyspace_group_tso_config();
        guard
            .as_mut()
            .unwrap()
            .keyspace_to_group
            .insert(keyspace_id, group_id);
    }

    /// Sets the last-allocated ts of a TSO group (deterministic skew/base),
    /// enabling keyspace-group TSO mode.
    ///
    /// Test-only. Group TSOs never go backwards, so setting an existing group
    /// to a smaller ts panics. Inserting a new group requires `ts` to exceed
    /// every ts already returned by `get_min_tso`, so the new group's future
    /// allocations stay above all handed-out min timestamps; otherwise it
    /// panics.
    pub fn set_group_tso(&self, group_id: u32, ts: u64) {
        let mut guard = self.keyspace_group_tso_config();
        let group_tso = guard.as_mut().unwrap();
        match group_tso.groups.entry(group_id) {
            HashMapEntry::Occupied(entry) => {
                let prev = entry.get().fetch_max(ts, Ordering::SeqCst);
                if ts < prev {
                    panic!(
                        "cannot rewind TSO of keyspace group {}: current {}, trying to set {}",
                        group_id, prev, ts
                    );
                }
            }
            HashMapEntry::Vacant(entry) => {
                let floor = group_tso.min_tso_floor.load(Ordering::SeqCst);
                if ts <= floor {
                    panic!(
                        "cannot initialize keyspace group {} at ts {}: not exceeding min_tso_floor {}",
                        group_id, ts, floor
                    );
                }
                entry.insert(AtomicU64::new(ts));
            }
        }
    }

    /// Allocates the next ts from the TSO group of the given keyspace
    /// (unmapped keyspaces use the default group 0).
    ///
    /// Test-only: for test scripts driving txn timestamps in keyspace-group
    /// TSO mode. Panics if keyspace-group TSO mode is not enabled or the
    /// mapped group was never initialized via `set_group_tso`.
    pub fn get_tso_for_keyspace(&self, keyspace_id: u32) -> TimeStamp {
        let guard = self.keyspace_group_tso.read().unwrap();
        let group_tso = guard
            .as_ref()
            .expect("keyspace-group TSO mode is not enabled");
        let group_id = group_tso
            .keyspace_to_group
            .get(&keyspace_id)
            .copied()
            .unwrap_or(0);
        let counter = group_tso.groups.get(&group_id).unwrap_or_else(|| {
            panic!(
                "keyspace group {} is not initialized; call set_group_tso first",
                group_id
            )
        });
        (counter.fetch_add(1, Ordering::SeqCst) + 1).into()
    }

    /// Enables keyspace-group TSO mode on first use and returns a write guard
    /// for configuration. The default group 0 is pre-seeded.
    fn keyspace_group_tso_config(
        &self,
    ) -> std::sync::RwLockWriteGuard<'_, Option<KeyspaceGroupTso>> {
        let mut guard = self.keyspace_group_tso.write().unwrap();
        if guard.is_none() {
            *guard = Some(KeyspaceGroupTso {
                keyspace_to_group: HashMap::default(),
                groups: HashMap::from_iter([(0, AtomicU64::new(0))]),
                min_tso_floor: AtomicU64::new(0),
            });
        }
        guard
    }

    pub fn reset_version(&self, version: &str) {
        unsafe { self.feature_gate.reset_version(version).unwrap() }
    }

    pub fn must_get_store_report(&self, store_id: u64) -> Option<pdpb::StoreReport> {
        self.cluster.wl().get_store_report(store_id)
    }

    pub fn must_set_unsafe_recovery_plan(&self, store_id: u64, plan: pdpb::RecoveryPlan) {
        self.cluster.wl().set_unsafe_recovery_plan(store_id, plan)
    }

    fn must_get_region_by_id(&self, region_id: u64) -> PdFuture<metapb::Region> {
        self.check_bootstrap().unwrap();
        let region = self
            .cluster
            .rl()
            .get_region_by_id(region_id)
            .unwrap_or_else(|e| {
                panic!("failed to get region {}: {:?}", region_id, e);
            })
            .unwrap_or_else(|| {
                panic!("region {} not found", region_id);
            });
        Box::pin(ok(region))
    }

    pub(crate) fn set_keyspace_info_provider(
        &self,
        keyspace_info_provider: Option<Arc<dyn KeyspaceInfoProvider>>,
    ) {
        self.cluster
            .wl()
            .set_keyspace_info_provider(keyspace_info_provider);
    }
}

impl GetSecurityManager for TestPdClient {}

impl PdClient for TestPdClient {
    fn load_global_config_by_path(
        &self,
        _path: String,
    ) -> PdFuture<std::collections::HashMap<String, Vec<u8>>> {
        Box::pin(ok(std::collections::HashMap::default()))
    }

    fn get_cluster_id(&self) -> Result<u64> {
        Ok(self.cluster_id)
    }

    fn bootstrap_cluster(
        &self,
        store: metapb::Store,
        region: metapb::Region,
    ) -> Result<Option<ReplicationStatus>> {
        if self.is_cluster_bootstrapped().unwrap() || !self.is_regions_empty() {
            self.cluster.wl().set_bootstrap(true);
            return Err(Error::ClusterBootstrapped(self.cluster_id));
        }

        let mut cluster = self.cluster.wl();
        cluster.bootstrap(store, region);
        Ok(cluster.replication_status.clone())
    }

    fn is_cluster_bootstrapped(&self) -> Result<bool> {
        Ok(self.cluster.rl().is_bootstraped)
    }

    fn alloc_id(&self) -> Result<u64> {
        self.cluster.rl().alloc_id()
    }

    fn put_store(&self, store: metapb::Store) -> Result<Option<ReplicationStatus>> {
        self.check_bootstrap()?;
        fail::fail_point!("test_pd::before_put_store");
        let mut cluster = self.cluster.wl();
        cluster.put_store(store)?;
        Ok(cluster.replication_status.clone())
    }

    fn get_all_stores(&self, exclude_tombstone: bool) -> Result<Vec<metapb::Store>> {
        self.check_bootstrap()?;

        fail::fail_point!("test_pd::get_all_stores");
        self.cluster.rl().get_all_stores(exclude_tombstone)
    }

    fn get_all_stores_async(&self, exclude_tombstone: bool) -> PdFuture<Vec<metapb::Store>> {
        match self.get_all_stores(exclude_tombstone) {
            Ok(stores) => Box::pin(ok(stores)),
            Err(e) => Box::pin(err(e)),
        }
    }

    fn get_store(&self, store_id: u64) -> Result<metapb::Store> {
        self.check_bootstrap()?;
        self.cluster.rl().get_store(store_id)
    }

    fn get_store_async(&self, store_id: u64) -> PdFuture<metapb::Store> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        match self.cluster.rl().get_store(store_id) {
            Ok(store) => Box::pin(ok(store)),
            Err(e) => Box::pin(err(e)),
        }
    }

    fn get_region(&self, key: &[u8]) -> Result<metapb::Region> {
        self.check_bootstrap()?;

        for _ in 0..pd_test_wait_retry_count() {
            sleep_ms(10);
            if let Some(region) = self.cluster.rl().get_region(data_key(key)) {
                if check_key_in_region(key, &region) {
                    return Ok(region);
                }
            }
        }

        Err(box_err!(
            "no region contains key {}",
            log_wrappers::hex_encode_upper(key)
        ))
    }

    fn get_region_async<'k>(&'k self, key: &'k [u8]) -> BoxFuture<'k, Result<metapb::Region>> {
        let timer = self.timer.clone();
        Box::pin(async move {
            self.check_bootstrap()?;
            for _ in 0..pd_test_wait_retry_count() {
                timer
                    .delay(std::time::Instant::now() + Duration::from_millis(10))
                    .compat()
                    .await
                    .unwrap();
                if let Some(region) = self.cluster.rl().get_region(data_key(key)) {
                    if check_key_in_region(key, &region) {
                        return Ok(region);
                    }
                }
            }

            Err(box_err!(
                "no region contains key {}",
                log_wrappers::hex_encode_upper(key)
            ))
        })
    }

    fn scan_regions(
        &self,
        key: Vec<u8>,
        end_key: Vec<u8>,
        limit: usize,
    ) -> PdFuture<Vec<pdpb::Region>> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        let regions = self.cluster.rl().scan_regions(key, end_key, limit);
        Box::pin(ok(regions))
    }

    fn get_region_info(&self, key: &[u8]) -> Result<RegionInfo> {
        let region = self.get_region(key)?;
        let leader = self.cluster.rl().leaders.get(&region.get_id()).cloned();
        Ok(RegionInfo::new(region, leader))
    }

    fn get_region_info_async<'k>(&'k self, key: &'k [u8]) -> BoxFuture<'k, Result<RegionInfo>> {
        Box::pin(async move {
            let region = self.get_region_async(key).await?;
            let leader = self.cluster.rl().leaders.get(&region.get_id()).cloned();
            Ok(RegionInfo::new(region, leader))
        })
    }

    fn get_region_by_id(&self, region_id: u64) -> PdFuture<Option<metapb::Region>> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        match self.cluster.rl().get_region_by_id(region_id) {
            Ok(resp) => Box::pin(ok(resp)),
            Err(e) => Box::pin(err(e)),
        }
    }

    fn get_region_leader_by_id(
        &self,
        region_id: u64,
    ) -> PdFuture<Option<(metapb::Region, metapb::Peer)>> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        let cluster = self.cluster.rl();
        match cluster.get_region_by_id(region_id) {
            Ok(resp) => {
                let leader = if self.trigger_leader_info_loss.load(Ordering::SeqCst) {
                    new_peer(0, 0)
                } else {
                    cluster.leaders.get(&region_id).cloned().unwrap_or_default()
                };
                Box::pin(ok(resp.map(|r| (r, leader))))
            }
            Err(e) => Box::pin(err(e)),
        }
    }

    fn get_cluster_config(&self) -> Result<metapb::Cluster> {
        self.check_bootstrap()?;
        Ok(self.cluster.rl().meta.clone())
    }

    fn region_heartbeat(
        &self,
        term: u64,
        region: metapb::Region,
        leader: metapb::Peer,
        region_stat: RegionStat,
        replication_status: Option<RegionReplicationStatus>,
        bucket_meta: Option<metapb::BucketMeta>,
    ) -> PdFuture<()> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        let resp = self.cluster.wl().region_heartbeat(
            term,
            region,
            leader.clone(),
            region_stat,
            replication_status,
            bucket_meta,
        );
        match resp {
            Ok(resp) => {
                let store_id = leader.get_store_id();
                if let Some(store) = self.cluster.wl().stores.get(&store_id) {
                    store.sender.unbounded_send(resp).unwrap();
                }
                Box::pin(ok(()))
            }
            Err(e) => Box::pin(err(e)),
        }
    }

    fn handle_region_heartbeat_response(
        &self,
        store_id: u64,
        f: Box<dyn Fn(pdpb::RegionHeartbeatResponse) + Send + 'static>,
    ) -> PdFuture<()>
    where
        Self: Sized,
    {
        let cluster1 = Arc::clone(&self.cluster);
        let timer = self.timer.clone();
        let mut cluster = self.cluster.wl();
        let store = cluster
            .stores
            .entry(store_id)
            .or_insert_with(Store::default);
        let rx = store.receiver.take().unwrap();
        let st1 = rx.map(|resp| vec![resp]);
        let st2 = stream::unfold(
            (timer, cluster1, store_id),
            |(timer, cluster1, store_id)| async move {
                timer
                    .delay(std::time::Instant::now() + Duration::from_millis(500))
                    .compat()
                    .await
                    .unwrap();
                let mut cluster = cluster1.wl();
                let resps = cluster.poll_heartbeat_responses_for(store_id);
                drop(cluster);
                Some((resps, (timer, cluster1, store_id)))
            },
        );
        Box::pin(
            stream::select(st1, st2)
                .for_each(move |resps| {
                    for resp in resps {
                        f(resp);
                    }
                    futures::future::ready(())
                })
                .map(|_| Ok(())),
        )
    }

    fn ask_split(&self, region: metapb::Region) -> PdFuture<pdpb::AskSplitResponse> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }

        // Must ConfVer and Version be same?
        let cur_region = self
            .cluster
            .rl()
            .get_region_by_id(region.get_id())
            .unwrap()
            .unwrap();
        if let Err(e) = check_stale_region(&cur_region, &region) {
            return Box::pin(err(e));
        }

        let mut resp = pdpb::AskSplitResponse::default();
        resp.set_new_region_id(self.alloc_id().unwrap());
        let mut peer_ids = vec![];
        for _ in region.get_peers() {
            peer_ids.push(self.alloc_id().unwrap());
        }
        resp.set_new_peer_ids(peer_ids);

        Box::pin(ok(resp))
    }

    fn ask_batch_split(
        &self,
        region: metapb::Region,
        count: usize,
        _reason: pdpb::SplitReason,
    ) -> PdFuture<pdpb::AskBatchSplitResponse> {
        if self.is_incompatible {
            return Box::pin(err(Error::Incompatible));
        }

        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }

        // Must ConfVer and Version be same?
        let cur_region = self.cluster.rl().get_region_by_id(region.get_id()).unwrap();
        if cur_region.is_none() {
            return Box::pin(err(box_err!("region not found")));
        }
        let cur_region = cur_region.unwrap();
        if let Err(e) = check_stale_region(&cur_region, &region) {
            return Box::pin(err(e));
        }

        let mut resp = pdpb::AskBatchSplitResponse::default();
        for _ in 0..count {
            let mut id = pdpb::SplitId::default();
            id.set_new_region_id(self.alloc_id().unwrap());
            for _ in region.get_peers() {
                id.mut_new_peer_ids().push(self.alloc_id().unwrap());
            }
            resp.mut_ids().push(id);
        }

        Box::pin(ok(resp))
    }

    // The number of returned region_ids would be less than number of keys.
    // Since split_regions is not an atomic operation, a latter splitted region
    // would have the same region id with a former one.
    // Ref: https://github.com/tidbcloud/pd-cse/blob/release-8.1-keyspace/pkg/schedule/splitter/region_splitter.go
    fn split_regions_opt(
        &self,
        keys: Vec<Vec<u8>>,
        _request_timeout: Duration,
        retry_limit: usize,
    ) -> BoxFuture<'_, Result<(Vec<u64>, u64)>> {
        let total_keys = keys.len();
        let mut keys_set: HashSet<Vec<u8>> = HashSet::from_iter(keys);
        let mut region_ids: HashSet<u64> = HashSet::default();

        let timer = self.timer.clone();
        let start = Instant::now_coarse();
        let mut retry = 0;
        let mut retry_dur = Duration::from_millis(100);
        Box::pin(async move {
            while !keys_set.is_empty() && retry < retry_limit {
                retry += 1;
                let mut region_map: HashMap<
                    u64, // region_id
                    (metapb::Region, Vec<Vec<u8>> /* keys */),
                > = HashMap::default();
                for key in keys_set.clone() {
                    let Ok(region) = self.get_region_async(&key).await else {
                        continue;
                    };
                    if key.as_slice() == region.get_start_key() {
                        keys_set.remove(&key);
                        if retry > 1 {
                            // The region is already split will not be returned.
                            // Ref: RegionSplitter.groupKeysByRegion (https://github.com/tidbcloud/pd-cse/blob/release-8.1-keyspace/pkg/schedule/splitter/region_splitter.go)
                            region_ids.insert(region.get_id());
                        }
                        continue;
                    }

                    // Group split keys by region.
                    region_map
                        .entry(region.get_id())
                        .or_insert((region, vec![]))
                        .1
                        .push(key);
                }

                if region_map.is_empty() {
                    debug_assert!(keys_set.is_empty());
                    break;
                }
                for (region, keys) in region_map.into_values() {
                    self.split_region(region, CheckPolicy::Usekey, keys);
                }
                timer
                    .delay(std::time::Instant::now() + retry_dur)
                    .compat()
                    .await
                    .unwrap();
                retry_dur = (retry_dur * 2).min(Duration::from_secs(30));
            }

            if !keys_set.is_empty() {
                warn!(
                    "split_regions not finished, rest of keys: {:?}, elapsed: {:?}",
                    keys_set,
                    start.saturating_elapsed()
                );
            }

            let finished_percent = 100 - keys_set.len() * 100 / total_keys;
            Ok((region_ids.into_iter().collect(), finished_percent as u64))
        })
    }

    fn store_heartbeat(
        &self,
        stats: pdpb::StoreStats,
        report: Option<pdpb::StoreReport>,
        _: Option<StoreDrAutoSyncStatus>,
    ) -> PdFuture<pdpb::StoreHeartbeatResponse> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        // Cache it directly now.
        let store_id = stats.get_store_id();
        let mut cluster = self.cluster.wl();
        if let Some(store) = cluster.stores.get_mut(&store_id) {
            let now = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            store
                .store
                .set_last_heartbeat(now.min(i64::MAX as u128) as i64);
        }
        let hot_spots = cluster
            .store_hotspots
            .entry(store_id)
            .or_insert_with(HashMap::default);
        for peer_stat in stats.get_peer_stats() {
            let region_id = peer_stat.get_region_id();
            let peer_stat_sum = hot_spots
                .entry(region_id)
                .or_insert_with(pdpb::PeerStat::default);
            let read_keys = peer_stat.get_read_keys() + peer_stat_sum.get_read_keys();
            let read_bytes = peer_stat.get_read_bytes() + peer_stat_sum.get_read_bytes();
            let mut read_query_stats = QueryStats::default();
            read_query_stats.add_query_stats(peer_stat.get_query_stats());
            read_query_stats.add_query_stats(peer_stat_sum.get_query_stats());
            peer_stat_sum.set_read_keys(read_keys);
            peer_stat_sum.set_read_bytes(read_bytes);
            peer_stat_sum.set_query_stats(read_query_stats.0);
            let mut cpu_stats = peer_stat_sum.take_cpu_stats();
            cpu_stats.set_unified_read(
                cpu_stats.get_unified_read() + peer_stat.get_cpu_stats().get_unified_read(),
            );
            cpu_stats.set_scheduler(
                cpu_stats.get_scheduler() + peer_stat.get_cpu_stats().get_scheduler(),
            );
            peer_stat_sum.set_cpu_stats(cpu_stats);
            peer_stat_sum.set_region_id(region_id);
        }

        cluster.store_stats.insert(store_id, stats);

        if let Some(store_report) = report {
            cluster.set_store_report(store_id, store_report);
        }

        let mut resp = cluster.handle_store_heartbeat(store_id).unwrap();

        if let Some(ref status) = cluster.replication_status {
            resp.set_replication_status(status.clone());
        }
        Box::pin(ok(resp))
    }

    fn report_batch_split(&self, regions: Vec<metapb::Region>) -> PdFuture<()> {
        // pd just uses this for history show, so here we just count it.
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        self.cluster.wl().split_count += regions.len() - 1;
        Box::pin(ok(()))
    }

    fn get_gc_safe_point(&self) -> PdFuture<u64> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }

        let safe_point = self.cluster.rl().get_gc_safe_point();
        Box::pin(ok(safe_point))
    }

    fn advance_txn_safe_point(
        &self,
        keyspace_id: u32,
        target: TimeStamp,
    ) -> PdFuture<(TimeStamp, TimeStamp)> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        Box::pin(ready(
            self.cluster
                .wl()
                .advance_txn_safe_point(keyspace_id, target),
        ))
    }

    fn advance_gc_safe_point(
        &self,
        keyspace_id: u32,
        target: TimeStamp,
    ) -> PdFuture<(TimeStamp, TimeStamp)> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        Box::pin(ready(
            self.cluster.wl().advance_gc_safe_point(keyspace_id, target),
        ))
    }

    fn watch_gc_states(&self) -> PdFuture<pd_client::GcStatesStream> {
        if let Err(error) = self.check_bootstrap() {
            return Box::pin(err(error));
        }
        let (sender, receiver) = mpsc::channel(128);
        self.cluster.wl().gc_state_watchers.push(sender);
        Box::pin(ok(Box::pin(receiver) as pd_client::GcStatesStream))
    }

    fn get_all_keyspaces_gc_states(&self) -> PdFuture<txn_types::ClusterGcStates> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        let req_start_time = Instant::now();
        let keyspace_gc_states = self.cluster.rl().get_all_keyspace_gc_states();
        Box::pin(ok(txn_types::ClusterGcStates::new(
            keyspace_gc_states,
            req_start_time,
        )))
    }

    fn get_store_stats_async(&self, store_id: u64) -> BoxFuture<'_, Result<pdpb::StoreStats>> {
        let cluster = self.cluster.rl();
        let stats = cluster.store_stats.get(&store_id);
        ready(match stats {
            Some(s) => Ok(s.clone()),
            None => Err(Error::StoreTombstone(format!("store_id:{}", store_id))),
        })
        .boxed()
    }

    fn get_operator(&self, region_id: u64) -> Result<pdpb::GetOperatorResponse> {
        let mut header = pdpb::ResponseHeader::default();
        header.set_cluster_id(self.cluster_id);
        let mut resp = pdpb::GetOperatorResponse::default();
        resp.set_header(header);
        resp.set_region_id(region_id);
        Ok(resp)
    }

    fn batch_get_tso(&self, count: u32) -> PdFuture<TimeStamp> {
        fail_point!("test_raftstore_get_tso", |t| {
            let duration = Duration::from_millis(t.map_or(1000, |t| t.parse().unwrap()));
            Box::pin(async move {
                let _ = GLOBAL_TIMER_HANDLE
                    .delay(std::time::Instant::now() + duration)
                    .compat()
                    .await;
                Err(box_err!("get tso fail"))
            })
        });
        if self.trigger_tso_failure.swap(false, Ordering::SeqCst) {
            return Box::pin(err(pd_client::errors::Error::Grpc(
                grpcio::Error::RpcFailure(grpcio::RpcStatus::with_message(
                    grpcio::RpcStatusCode::UNKNOWN,
                    "tso error".to_owned(),
                )),
            )));
        }

        assert!(count > 0);
        assert!(count < (1 << TSO_PHYSICAL_SHIFT_BITS));

        let group_mode_ts = {
            let guard = self.keyspace_group_tso.read().unwrap();
            guard.as_ref().map(|group_tso| {
                // Keyspace-agnostic TSO requests are served by the default
                // group 0 (matching pd-cse API-service mode), as a pure
                // counter without wall clock.
                let counter = group_tso.groups.get(&0).unwrap();
                counter.fetch_add(count as u64, Ordering::SeqCst) + count as u64
            })
        };
        if let Some(ts) = group_mode_ts {
            return Box::pin(ok(ts.into()));
        }

        let current_physical = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let mut old_tso = self.tso.load(Ordering::SeqCst);
        loop {
            let old_ts: TimeStamp = old_tso.into();

            let (mut physical, mut logical) = if current_physical > old_ts.physical() {
                // Assign to physical part.
                (current_physical, (count - 1) as u64)
            } else {
                // Add to logical part if in the same physical millisecond.
                // Also tolerate system clock fall back.
                (old_ts.physical(), old_ts.logical() + count as u64)
            };

            // When logical part is overflow, add to physical part.
            // Moreover, logical part must not less than `count-1`, as the
            // generated batch of TSO is treated as of the same physical time.
            // Refer to real PD's implementation:
            // https://github.com/tikv/pd/blob/v6.2.0/server/tso/tso.go#L361
            if logical >= (1 << TSO_PHYSICAL_SHIFT_BITS) {
                physical += 1;
                logical = (count - 1) as u64;
            }

            let new_tso = TimeStamp::compose(physical, logical);
            match self.tso.compare_exchange_weak(
                old_tso,
                new_tso.into_inner(),
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return Box::pin(ok(new_tso)),
                Err(x) => old_tso = x,
            }
        }
    }

    fn get_min_tso(&self) -> PdFuture<TimeStamp> {
        if let Some(ts) = *self.fixed_min_tso.rl() {
            return Box::pin(ok(ts));
        }
        let group_mode_min = {
            let guard = self.keyspace_group_tso.read().unwrap();
            guard.as_ref().map(|group_tso| {
                // PD allocates one timestamp from each group before taking the minimum.
                let min = group_tso
                    .groups
                    .values()
                    .map(|counter| counter.fetch_add(1, Ordering::SeqCst) + 1)
                    .min()
                    .expect("group 0 is always present");
                group_tso.min_tso_floor.fetch_max(min, Ordering::SeqCst);
                min
            })
        };
        match group_mode_min {
            Some(min) => Box::pin(ok(min.into())),
            None => self.get_tso(),
        }
    }

    fn set_global_gc_barrier(
        &self,
        barrier_id: String,
        barrier_ts: TimeStamp,
        ttl: Duration,
    ) -> PdFuture<TimeStamp> {
        Box::pin(ready(
            self.cluster
                .wl()
                .set_global_gc_barrier(barrier_id, barrier_ts, ttl),
        ))
    }

    fn update_service_safe_point(
        &self,
        name: String,
        safe_point: TimeStamp,
        ttl: Duration,
    ) -> PdFuture<()> {
        Box::pin(ready(
            self.update_service_gc_safe_point(name, safe_point, ttl)
                .map(|_| ()),
        ))
    }

    fn update_keyspace_service_safe_point(
        &self,
        keyspace_id: u32,
        name: String,
        safe_point: TimeStamp,
        ttl: Duration,
    ) -> PdFuture<u64> {
        if let Err(error) = self.check_bootstrap() {
            return Box::pin(err(error));
        }
        Box::pin(ready(self.cluster.wl().update_keyspace_service_safe_point(
            keyspace_id,
            name,
            safe_point,
            ttl.is_zero(),
        )))
    }

    fn feature_gate(&self) -> &FeatureGate {
        &self.feature_gate
    }

    fn report_min_resolved_ts(&self, _store_id: u64, min_resolved_ts: u64) -> PdFuture<()> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        self.cluster.wl().set_min_resolved_ts(min_resolved_ts);
        Box::pin(ok(()))
    }

    fn report_region_buckets(&self, buckets: &BucketStat, _period: Duration) -> PdFuture<()> {
        if let Err(e) = self.check_bootstrap() {
            return Box::pin(err(e));
        }
        let mut buckets = buckets.clone();
        self.cluster
            .wl()
            .buckets
            .entry(buckets.meta.region_id)
            .and_modify(|current| {
                if current.meta < buckets.meta {
                    std::mem::swap(current, &mut buckets);
                    return;
                }

                pd_client::merge_bucket_stats(
                    &current.meta.keys,
                    &mut current.stats,
                    &buckets.meta.keys,
                    &buckets.stats,
                );
            })
            .or_insert(buckets);
        ready(Ok(())).boxed()
    }

    fn scatter_regions_by_id(&self, regions_id: Vec<u64>) -> Result<()> {
        self.check_bootstrap()?;
        info!("scatter regions: {:?}", regions_id);
        // TODO: implement this method
        Ok(())
    }

    fn set_keyspace_encryption(
        &self,
        keyspace_id: u32,
        cfg: KeyspaceEncryptionConfig,
    ) -> Result<()> {
        let cfg_json = serde_json::to_string(&cfg)
            .map_err(|e| Error::Other(format!("serialize keyspace encryption: {}", e).into()))?;
        self.keyspace_encryption
            .write()
            .unwrap()
            .insert(keyspace_id, cfg);
        self.keyspace_config
            .write()
            .unwrap()
            .entry(keyspace_id)
            .or_default()
            .insert("encryption".to_owned(), cfg_json);
        Ok(())
    }

    fn get_keyspace_encryption(&self, keyspace_id: u32) -> Result<KeyspaceEncryptionConfig> {
        let guard = self.keyspace_encryption.read().unwrap();
        Ok(guard.get(&keyspace_id).cloned().unwrap_or_default())
    }

    fn load_keyspace(&self, keyspace_name: String) -> Result<kvproto::keyspacepb::KeyspaceMeta> {
        let keyspace = self
            .cluster
            .rl()
            .get_all_keyspaces()
            .into_values()
            .find(|info| info.name == keyspace_name)
            .ok_or_else(|| Error::Other(format!("keyspace not found: {keyspace_name}").into()))?;
        self.keyspace_meta_from_info(keyspace)
    }

    fn load_keyspace_by_id(&self, keyspace_id: u32) -> Result<kvproto::keyspacepb::KeyspaceMeta> {
        let info = self
            .cluster
            .rl()
            .get_keyspace_info(keyspace_id)
            .ok_or(Error::KeyspaceNotFound(keyspace_id))?;
        self.keyspace_meta_from_info(info)
    }

    fn get_all_keyspaces(
        &self,
        start_id: Option<u32>,
        limit: Option<u32>,
    ) -> Result<Vec<kvproto::keyspacepb::KeyspaceMeta>> {
        let mut keyspaces = self
            .cluster
            .rl()
            .get_all_keyspaces()
            .into_values()
            .filter(|info| info.id != NULL_KEYSPACE_ID)
            .collect::<Vec<_>>();
        keyspaces.sort_by_key(|info| info.id);

        let start_id = start_id.unwrap_or(0);
        let limit = limit.unwrap_or(u32::MAX) as usize;
        keyspaces
            .into_iter()
            .filter(|info| info.id >= start_id)
            .take(limit)
            .map(|info| self.keyspace_meta_from_info(info))
            .collect()
    }

    fn patch_keyspace_config(
        &self,
        keyspace_id: u32,
        config: StdHashMap<String, Option<String>>,
        preconditions: Option<StdHashMap<String, Option<String>>>,
    ) -> PdFuture<()> {
        let keyspace_exists = self.cluster.rl().get_keyspace_info(keyspace_id).is_some();
        if !keyspace_exists {
            return Box::pin(err(Error::KeyspaceNotFound(keyspace_id)));
        }

        {
            let mut guard = self.keyspace_config.write().unwrap();
            let keyspace_config = guard.entry(keyspace_id).or_default();
            let mut keyspace_encryption = self.keyspace_encryption.write().unwrap();

            // Atomically check preconditions (server-side CAS) before applying.
            if let Some(ref preconditions) = preconditions {
                for (k, expected) in preconditions {
                    let actual = keyspace_config.get(k);
                    match expected {
                        Some(v) => {
                            let matched = if k == "encryption" {
                                match (actual, serde_json::from_str::<serde_json::Value>(v)) {
                                    (Some(raw), Ok(expected_val)) => {
                                        match serde_json::from_str::<serde_json::Value>(raw) {
                                            Ok(actual_val) => actual_val == expected_val,
                                            Err(_) => false,
                                        }
                                    }
                                    _ => false,
                                }
                            } else {
                                actual == Some(v)
                            };
                            if !matched {
                                return Box::pin(err(Error::Other(
                                    format!(
                                        "keyspace config precondition failed: key={}, expected=Some({}), actual={:?}",
                                        k, v, actual
                                    )
                                    .into(),
                                )));
                            }
                        }
                        None => {
                            if actual.is_some() {
                                return Box::pin(err(Error::Other(
                                    format!(
                                        "keyspace config precondition failed: key={}, expected=None, actual={:?}",
                                        k, actual
                                    )
                                    .into(),
                                )));
                            }
                        }
                    }
                }
            }

            for (key, value) in config {
                match value {
                    Some(value) => {
                        if key == "encryption" {
                            let cfg = KeyspaceEncryptionConfig::from_pd_config_value(&value)
                                .map_err(|e| {
                                    Error::Other(format!("parse keyspace encryption: {}", e).into())
                                });
                            match cfg {
                                Ok(cfg) => {
                                    keyspace_encryption.insert(keyspace_id, cfg);
                                }
                                Err(e) => return Box::pin(err(e)),
                            }
                        }
                        keyspace_config.insert(key, value);
                    }
                    None => {
                        if key == "encryption" {
                            keyspace_encryption.remove(&keyspace_id);
                        }
                        keyspace_config.remove(&key);
                    }
                }
            }
        }
        self.notify_keyspace_watchers(keyspace_id);

        Box::pin(ok(()))
    }

    fn watch_keyspaces(&self) -> PdFuture<pd_client::KeyspacesStream> {
        // Subscribe before listing, so a concurrent patch is not lost.
        let (sender, receiver) = mpsc::unbounded();
        self.keyspace_watchers.write().unwrap().push(sender);
        let keyspaces = match self.get_all_keyspaces(None, None) {
            Ok(keyspaces) => keyspaces,
            Err(error) => return Box::pin(err(error)),
        };
        let stream = stream::iter([Ok(keyspaces)]).chain(receiver);
        Box::pin(ok(Box::pin(stream) as pd_client::KeyspacesStream))
    }

    fn get_buckets(&self, region_id: u64) -> Option<BucketStat> {
        self.cluster.rl().buckets.get(&region_id).cloned()
    }

    fn get_buckets_async(&self, region_id: u64) -> PdFuture<Option<BucketStat>> {
        let buckets = self.get_buckets(region_id);
        Box::pin(async move { Ok(buckets) })
    }
}

impl PdClientExt for TestPdClient {
    fn get_regions_number(&self) -> usize {
        self.cluster.rl().get_regions_number()
    }

    fn get_all_regions(&self) -> Vec<metapb::Region> {
        self.cluster.rl().regions.values().cloned().collect()
    }

    fn transfer_leader(&self, region_id: u64, peer: metapb::Peer, peers: Vec<metapb::Peer>) {
        let op = Operator::TransferLeader {
            peer,
            peers,
            policy: SchedulePolicy::TillSuccess,
        };
        self.schedule_operator(region_id, op);
    }

    fn region_leader_must_be(&self, region_id: u64, peer: metapb::Peer) {
        for _ in 0..pd_test_wait_retry_count() {
            sleep_ms(10);
            if let Some(p) = self.cluster.rl().leaders.get(&region_id) {
                if *p == peer {
                    return;
                }
            }
        }
        panic!("region {} must have leader: {:?}", region_id, peer);
    }

    fn must_remove_peer(&self, region_id: u64, peer: metapb::Peer) {
        self.remove_peer(region_id, peer.clone());
        self.must_none_peer(region_id, peer);
    }

    fn must_split_region_opt(
        &self,
        mut region: metapb::Region,
        policy: pdpb::CheckPolicy,
        keys: Vec<Vec<u8>>,
        timeout: Duration,
    ) -> Result<()> {
        let expect_region_count = self.get_regions_number()
            + if policy == pdpb::CheckPolicy::Usekey {
                keys.len()
            } else {
                1
            };
        self.split_region(region.clone(), policy, keys.clone());
        let start = Instant::now_coarse();
        let mut i = 0;
        while start.saturating_elapsed() < timeout {
            sleep_ms(10);
            if self.get_regions_number() == expect_region_count {
                return Ok(());
            }
            i += 1;
            if i % 50 == 0 {
                // Region epoch may have been changed. Refresh every 500ms.
                region = block_on(self.must_get_region_by_id(region.get_id())).unwrap();
                self.split_region(region.clone(), policy, keys.clone());
            }
        }
        Err(Error::Other(box_err!(
            "region {:?} is still not split.",
            region
        )))
    }

    fn split_region(
        &self,
        mut region: metapb::Region,
        policy: pdpb::CheckPolicy,
        mut keys: Vec<Vec<u8>>,
    ) {
        // Make sure the keys are sorted.
        keys.sort();
        let op = Operator::SplitRegion {
            region_epoch: region.take_region_epoch(),
            policy,
            keys,
        };
        self.schedule_operator(region.get_id(), op);
    }

    fn merge_region(&self, from: u64, target: u64) {
        let op = Operator::MergeRegion {
            source_region_id: from,
            target_region_id: target,
            policy: Arc::new(RwLock::new(SchedulePolicy::TillSuccess)),
        };
        self.schedule_operator(from, op.clone());
        self.schedule_operator(target, op);
    }

    fn try_merge_region(&self, from: u64, target: u64) {
        let op = Operator::MergeRegion {
            source_region_id: from,
            target_region_id: target,
            policy: Arc::new(RwLock::new(SchedulePolicy::Repeat(5))),
        };
        self.schedule_operator(from, op);
    }

    fn must_add_peer(&self, region_id: u64, peer: metapb::Peer) {
        self.add_peer(region_id, peer.clone());
        self.must_have_peer(region_id, peer);
    }
}

/// The abstract keyspace info decoupled with the actual implementation of
/// KeyspaceMeta.
#[derive(Debug, Clone)]
pub struct KeyspaceInfo {
    pub id: u32,
    pub name: String,
    pub keyspace_level_gc_enabled: bool,
    /// Marks whether this keyspace is in an active (enabled) state. Set to
    /// false when the keyspace is being deleted (archived), disabled, etc.
    pub is_active: bool,
}

/// The abstract source of keyspace information.
pub trait KeyspaceInfoProvider: Send + Sync {
    /// Returns a map of all keyspaces in the cluster. The implementation should
    /// guarantee that there always exist a *null keyspace* such that:
    ///
    /// - id == [`NULL_KEYSPACE_ID`]
    /// - name is empty
    /// - keyspace_level_gc_enabled is false
    /// - is_active is true
    ///
    /// It's also guaranteed that the `id` field of each [`KeyspaceInfo`] always
    /// matches the key of the map.
    fn get_all_keyspaces(&self) -> HashMap<u32, KeyspaceInfo>;

    fn get_keyspace_info(&self, keyspace_id: u32) -> Option<KeyspaceInfo> {
        self.get_all_keyspaces().get(&keyspace_id).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockKeyspaceInfoProvider(HashMap<u32, KeyspaceInfo>);

    impl KeyspaceInfoProvider for MockKeyspaceInfoProvider {
        fn get_all_keyspaces(&self) -> HashMap<u32, KeyspaceInfo> {
            self.0.clone()
        }

        fn get_keyspace_info(&self, keyspace_id: u32) -> Option<KeyspaceInfo> {
            self.0.get(&keyspace_id).cloned()
        }
    }

    #[test]
    fn test_scan_regions() {
        let mut cluster = PdCluster::new(1);

        let peer = metapb::Peer::default();

        let region0 = metapb::Region {
            id: 0,
            end_key: b"10".to_vec(),
            peers: vec![peer.clone()].into(),
            ..Default::default()
        };
        let region10 = metapb::Region {
            id: 10,
            start_key: b"10".to_vec(),
            end_key: b"20".to_vec(),
            peers: vec![peer.clone()].into(),
            ..Default::default()
        };
        let region20 = metapb::Region {
            id: 20,
            start_key: b"20".to_vec(),
            end_key: b"30".to_vec(),
            peers: vec![peer.clone()].into(),
            ..Default::default()
        };
        let region30 = metapb::Region {
            id: 30,
            start_key: b"30".to_vec(),
            peers: vec![peer].into(),
            ..Default::default()
        };

        cluster.add_region(&region0);
        cluster.add_region(&region10);
        cluster.add_region(&region20);
        cluster.add_region(&region30);

        type ScanCase = (&'static [u8], &'static [u8], usize, Vec<u64>);
        let cases: Vec<ScanCase> = vec![
            (b"", b"0", usize::MAX, vec![0]),
            (b"", b"10", usize::MAX, vec![0]),
            (b"", b"11", usize::MAX, vec![0, 10]),
            (b"", b"20", usize::MAX, vec![0, 10]),
            (b"", b"21", usize::MAX, vec![0, 10, 20]),
            (b"05", b"21", usize::MAX, vec![0, 10, 20]),
            (b"05", b"21", 2, vec![0, 10]),
            (b"10", b"20", usize::MAX, vec![10]),
            (b"15", b"25", usize::MAX, vec![10, 20]),
            (b"30", b"31", usize::MAX, vec![30]),
            (b"31", b"32", usize::MAX, vec![30]),
            (b"", b"", usize::MAX, vec![0, 10, 20, 30]),
            (b"", b"", 3, vec![0, 10, 20]),
        ];

        for (i, (start_key, end_key, limit, expected)) in cases.into_iter().enumerate() {
            let regions = cluster.scan_regions(start_key.to_vec(), end_key.to_vec(), limit);
            let region_ids = regions
                .into_iter()
                .map(|x| x.get_region().get_id())
                .collect::<Vec<_>>();
            assert_eq!(region_ids, expected, "case {}", i);
        }
    }

    #[test]
    fn test_gc_safe_points() {
        let pd_client = TestPdClient::new(1, false);
        pd_client.set_bootstrap(true);

        let update_svc_safe_point = |service: &str, safe_point: u64| -> Result<()> {
            block_on(pd_client.update_service_safe_point(
                service.to_string(),
                safe_point.into(),
                Duration::from_secs(3600),
            ))
        };
        let get_gc_safe_point = || -> u64 { block_on(pd_client.get_gc_safe_point()).unwrap() };

        assert_eq!(get_gc_safe_point(), 0);
        assert_eq!(pd_client.set_gc_safe_point(10).unwrap(), 10);
        assert_eq!(get_gc_safe_point(), 10);

        {
            // Test invalid update (rollback of itself).
            update_svc_safe_point("svc", 5).unwrap_err();
            update_svc_safe_point("svc", 15).unwrap();
            assert_eq!(get_gc_safe_point(), 10);
        }

        assert_eq!(pd_client.set_gc_safe_point(20).unwrap(), 15);
        assert_eq!(get_gc_safe_point(), 15);

        {
            // Test invalid update (smaller than gc safe point).
            update_svc_safe_point("svc", 100).unwrap();
            update_svc_safe_point("svc1", 10).unwrap_err();
            assert_eq!(get_gc_safe_point(), 20);
        }

        {
            // Test multiple services.
            assert_eq!(pd_client.set_gc_safe_point(30).unwrap(), 30);
            assert_eq!(get_gc_safe_point(), 30);

            update_svc_safe_point("svc1", 31).unwrap();
            update_svc_safe_point("svc2", 32).unwrap();
            assert_eq!(get_gc_safe_point(), 30);

            assert_eq!(pd_client.set_gc_safe_point(40).unwrap(), 31);
            assert_eq!(get_gc_safe_point(), 31);
            update_svc_safe_point("svc1", 41).unwrap();
            assert_eq!(get_gc_safe_point(), 32);
        }
    }

    #[tokio::test]
    async fn test_global_gc_barrier_limits_gc_until_expiration() {
        let pd = TestPdClient::new(1, false);
        pd.set_bootstrap(true);
        let ttl = Duration::from_secs(60);
        pd.set_tso_window_floor(Some(30));
        assert_eq!(
            pd.set_global_gc_barrier("backup".to_owned(), TimeStamp::zero(), ttl)
                .await
                .unwrap(),
            30.into()
        );

        assert_eq!(pd.set_gc_safe_point(50).unwrap(), 30);
        assert_eq!(pd.get_gc_safe_point().await.unwrap(), 30);
        assert_eq!(
            pd.advance_txn_safe_point(NULL_KEYSPACE_ID, 50.into())
                .await
                .unwrap(),
            (0.into(), 30.into())
        );
        pd.advance_gc_safe_point(NULL_KEYSPACE_ID, 31.into())
            .await
            .unwrap_err();
        pd.advance_gc_safe_point(NULL_KEYSPACE_ID, 30.into())
            .await
            .unwrap();

        pd.advance_global_gc_barrier_clock(ttl + Duration::from_nanos(1));
        assert_eq!(pd.set_gc_safe_point(51).unwrap(), 51);
        assert_eq!(
            pd.advance_txn_safe_point(NULL_KEYSPACE_ID, 51.into())
                .await
                .unwrap(),
            (30.into(), 51.into())
        );
        pd.advance_gc_safe_point(NULL_KEYSPACE_ID, 51.into())
            .await
            .unwrap();
        assert_eq!(
            pd.set_global_gc_barrier("backup".to_owned(), TimeStamp::zero(), ttl)
                .await
                .unwrap(),
            51.into()
        );
    }

    #[tokio::test]
    async fn test_global_gc_barrier_floor_includes_legacy_gc_safe_point() {
        let pd = TestPdClient::new(1, false);
        pd.set_bootstrap(true);
        assert_eq!(pd.set_gc_safe_point(50).unwrap(), 50);
        let ttl = Duration::from_secs(60);

        assert!(matches!(
            pd.set_global_gc_barrier("backup".to_owned(), 40.into(), ttl)
                .await,
            Err(Error::UnsafeGlobalGcBarrier { requested, .. }) if requested.into_inner() == 40
        ));
        let selected = pd
            .set_global_gc_barrier("backup".to_owned(), TimeStamp::zero(), ttl)
            .await
            .unwrap();
        assert_eq!(selected.into_inner(), 50);
    }

    #[tokio::test]
    async fn test_global_gc_barrier_floor_uses_window_without_scanning_keyspaces() {
        let pd = TestPdClient::new(1, false);
        pd.set_bootstrap(true);
        let keyspace_id = 1;
        let keyspace = KeyspaceInfo {
            id: keyspace_id,
            name: "k1".to_owned(),
            keyspace_level_gc_enabled: true,
            is_active: true,
        };
        pd.set_keyspace_info_provider(Some(Arc::new(MockKeyspaceInfoProvider(
            HashMap::from_iter([(keyspace_id, keyspace)]),
        ))));
        assert_eq!(
            pd.advance_txn_safe_point(keyspace_id, 60.into())
                .await
                .unwrap(),
            (0.into(), 60.into())
        );
        let ttl = Duration::from_secs(60);

        // Admission does not scan keyspace-level txn safe points; it relies on
        // the persisted TSO window and the unified GC scope.
        pd.set_tso_window_floor(Some(45));
        assert!(matches!(
            pd.set_global_gc_barrier("backup".to_owned(), 40.into(), ttl)
                .await,
            Err(Error::UnsafeGlobalGcBarrier { requested, .. }) if requested.into_inner() == 40
        ));
        let selected = pd
            .set_global_gc_barrier("backup".to_owned(), TimeStamp::zero(), ttl)
            .await
            .unwrap();
        assert_eq!(selected.into_inner(), 45);
    }

    #[tokio::test]
    async fn test_legacy_native_br_routes_to_global_gc_barrier_when_native_is_enabled() {
        let pd = TestPdClient::new(1, false);
        pd.set_bootstrap(true);
        let ttl = Duration::from_secs(60);
        pd.set_tso_window_floor(Some(50));

        assert!(matches!(
            pd.update_service_safe_point("native_br".to_owned(), 40.into(), ttl)
                .await,
            Err(Error::UnsafeServiceGcSafePoint {
                requested,
                current_minimal,
            }) if requested.into_inner() == 40 && current_minimal.into_inner() == 50
        ));
        assert!(pd.global_gc_barrier("native_br").is_none());

        pd.update_service_safe_point("native_br".to_owned(), 60.into(), ttl)
            .await
            .unwrap();
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, 60);

        pd.update_service_safe_point("native_br".to_owned(), TimeStamp::zero(), Duration::ZERO)
            .await
            .unwrap();
        assert!(pd.global_gc_barrier("native_br").is_none());
    }

    #[tokio::test]
    async fn test_global_gc_barrier_rounds_ttl_up_and_includes_expiration_instant() {
        let pd = TestPdClient::new(1, false);
        pd.set_bootstrap(true);
        let before = StdInstant::now();
        pd.set_global_gc_barrier("backup".to_owned(), 30.into(), Duration::from_millis(1))
            .await
            .unwrap();
        let after = StdInstant::now();
        let expires_at = pd.global_gc_barrier("backup").unwrap().1.unwrap();
        assert!(expires_at >= before + Duration::from_secs(1));
        assert!(expires_at <= after + Duration::from_secs(1));

        let cluster = pd.cluster.rl();
        let start = expires_at - Duration::from_secs(1);
        assert_eq!(
            cluster.min_active_global_gc_barrier(start + Duration::from_millis(10)),
            Some(30)
        );
        assert_eq!(cluster.min_active_global_gc_barrier(expires_at), Some(30));
        assert_eq!(
            cluster.min_active_global_gc_barrier(expires_at + Duration::from_nanos(1)),
            None
        );
    }

    #[tokio::test]
    async fn test_global_gc_barrier_with_max_ttl_is_permanent() {
        let pd = TestPdClient::new(1, false);
        pd.set_bootstrap(true);
        pd.set_global_gc_barrier("backup".to_owned(), 30.into(), Duration::MAX)
            .await
            .unwrap();

        assert_eq!(pd.global_gc_barrier("backup"), Some((30, None)));
        pd.advance_global_gc_barrier_clock(Duration::from_secs(365 * 24 * 3600));
        assert_eq!(pd.set_gc_safe_point(50).unwrap(), 30);
    }

    #[tokio::test]
    async fn test_global_gc_barrier_validates_bootstrap_and_request() {
        let pd = TestPdClient::new(1, false);
        let ttl = Duration::from_secs(60);
        assert!(matches!(
            pd.set_global_gc_barrier("backup".to_owned(), 30.into(), ttl)
                .await,
            Err(Error::ClusterNotBootstrapped(1))
        ));
        pd.set_bootstrap(true);
        pd.set_global_gc_barrier(String::new(), 30.into(), ttl)
            .await
            .unwrap_err();
        pd.set_global_gc_barrier("backup".to_owned(), 30.into(), Duration::ZERO)
            .await
            .unwrap_err();
        assert!(pd.global_gc_barrier("backup").is_none());
        assert!(pd.global_gc_barrier("").is_none());
    }

    #[tokio::test]
    async fn test_gc_states() {
        let keyspaces = MockKeyspaceInfoProvider(
            vec![
                KeyspaceInfo {
                    id: NULL_KEYSPACE_ID,
                    name: "".to_string(),
                    keyspace_level_gc_enabled: false,
                    is_active: true,
                },
                KeyspaceInfo {
                    id: 0,
                    name: "DEFAULT".to_string(),
                    keyspace_level_gc_enabled: false,
                    is_active: true,
                },
                KeyspaceInfo {
                    id: 1,
                    name: "k1".to_string(),
                    keyspace_level_gc_enabled: true,
                    is_active: true,
                },
                KeyspaceInfo {
                    id: 2,
                    name: "k2".to_string(),
                    keyspace_level_gc_enabled: true,
                    is_active: false,
                },
            ]
            .into_iter()
            .map(|k| (k.id, k))
            .collect(),
        );

        let pd_client = TestPdClient::new(1, false);
        pd_client.set_bootstrap(true);
        pd_client.set_keyspace_info_provider(Some(Arc::new(keyspaces)));

        assert_eq!(
            pd_client
                .update_keyspace_service_safe_point(
                    1,
                    "service-1".to_string(),
                    5.into(),
                    Duration::from_secs(60),
                )
                .await
                .unwrap(),
            5
        );
        assert_eq!(
            pd_client
                .update_keyspace_service_safe_point(
                    1,
                    "service-2".to_string(),
                    8.into(),
                    Duration::from_secs(60),
                )
                .await
                .unwrap(),
            5
        );
        assert_eq!(
            pd_client
                .update_keyspace_service_safe_point(
                    1,
                    "service-1".to_string(),
                    7.into(),
                    Duration::from_secs(60),
                )
                .await
                .unwrap(),
            7
        );
        pd_client
            .update_keyspace_service_safe_point(
                1,
                "service-1".to_string(),
                6.into(),
                Duration::from_secs(60),
            )
            .await
            .unwrap_err();
        assert_eq!(
            pd_client
                .remove_keyspace_service_safe_point(1, "service-1".to_string())
                .await
                .unwrap(),
            8
        );
        assert_eq!(
            pd_client
                .remove_keyspace_service_safe_point(1, "service-2".to_string())
                .await
                .unwrap(),
            0
        );
        pd_client
            .update_keyspace_service_safe_point(
                2,
                "inactive-keyspace".to_string(),
                1.into(),
                Duration::from_secs(60),
            )
            .await
            .unwrap_err();

        pd_client
            .advance_txn_safe_point(NULL_KEYSPACE_ID, 10.into())
            .await
            .unwrap();
        // GC safe point never exceeds txn safe point.
        pd_client
            .advance_gc_safe_point(NULL_KEYSPACE_ID, 11.into())
            .await
            .unwrap_err();
        pd_client
            .advance_gc_safe_point(NULL_KEYSPACE_ID, 8.into())
            .await
            .unwrap();

        pd_client
            .advance_txn_safe_point(0, 20.into())
            .await
            .unwrap();
        // Txn safe point never decreases.
        pd_client
            .advance_txn_safe_point(0, 15.into())
            .await
            .unwrap_err();
        pd_client.advance_gc_safe_point(0, 20.into()).await.unwrap();
        // GC safe point never decreases either.
        pd_client
            .advance_gc_safe_point(0, 15.into())
            .await
            .unwrap_err();

        pd_client
            .advance_txn_safe_point(1, 30.into())
            .await
            .unwrap();
        pd_client.advance_gc_safe_point(1, 30.into()).await.unwrap();
        pd_client
            .update_keyspace_service_safe_point(
                1,
                "stale-service".to_string(),
                29.into(),
                Duration::from_secs(60),
            )
            .await
            .unwrap_err();

        let cluster_gc_states = pd_client.get_all_keyspaces_gc_states().await.unwrap();
        // Inactive keyspace (2) won't be collected.
        assert_eq!(cluster_gc_states.keyspace_gc_states.len(), 3);
        assert_eq!(
            cluster_gc_states
                .keyspace_gc_states
                .get(&NULL_KEYSPACE_ID)
                .unwrap()
                .txn_safe_point,
            10.into()
        );
        assert_eq!(
            cluster_gc_states
                .keyspace_gc_states
                .get(&NULL_KEYSPACE_ID)
                .unwrap()
                .gc_safe_point,
            8.into()
        );
        assert_eq!(
            cluster_gc_states
                .keyspace_gc_states
                .get(&0)
                .unwrap()
                .txn_safe_point,
            20.into()
        );
        assert_eq!(
            cluster_gc_states
                .keyspace_gc_states
                .get(&0)
                .unwrap()
                .gc_safe_point,
            20.into()
        );
        assert_eq!(
            cluster_gc_states
                .keyspace_gc_states
                .get(&1)
                .unwrap()
                .txn_safe_point,
            30.into()
        );
        assert_eq!(
            cluster_gc_states
                .keyspace_gc_states
                .get(&1)
                .unwrap()
                .gc_safe_point,
            30.into()
        );
    }

    #[tokio::test]
    async fn test_watch_gc_states_delivers_only_live_changes_after_subscribing() {
        let pd_client = TestPdClient::new(1, false);
        pd_client.set_bootstrap(true);
        pd_client.set_keyspace_info_provider(Some(Arc::new(MockKeyspaceInfoProvider(
            HashMap::from_iter([(
                1,
                KeyspaceInfo {
                    id: 1,
                    name: "k1".to_string(),
                    keyspace_level_gc_enabled: true,
                    is_active: true,
                },
            )]),
        ))));
        pd_client
            .advance_txn_safe_point(1, 40.into())
            .await
            .unwrap();

        for (before_subscribe, after_subscribe) in [(10u64, 20u64), (30, 30)] {
            pd_client
                .advance_gc_safe_point(1, before_subscribe.into())
                .await
                .unwrap();
            let mut stream = pd_client.watch_gc_states().await.unwrap();
            assert!(stream.next().now_or_never().is_none());
            pd_client
                .advance_gc_safe_point(1, after_subscribe.into())
                .await
                .unwrap();

            let changes = tokio::time::timeout(Duration::from_secs(5), stream.next())
                .await
                .expect("live GC update timed out")
                .expect("GC state stream ended")
                .unwrap();
            let [txn_types::GcStateChange::Upsert(state)] = changes.as_slice() else {
                panic!("expected an upsert for keyspace 1, got {:?}", changes);
            };
            assert_eq!(state.keyspace_id, 1);
            assert!(state.is_keyspace_level_gc);
            assert_eq!(state.txn_safe_point, 40.into());
            assert_eq!(state.gc_safe_point, after_subscribe.into());
        }
    }

    #[test]
    fn test_keyspace_group_tso() {
        let pd_client = TestPdClient::new(1, false);

        // Default mode: `get_min_tso` delegates to `get_tso`, so both are
        // wall-clock based and non-decreasing.
        let t = block_on(pd_client.get_tso()).unwrap();
        let m = block_on(pd_client.get_min_tso()).unwrap();
        assert!(t <= m);
        let m_next = block_on(pd_client.get_min_tso()).unwrap();
        assert!(m < m_next);

        // Group mode: keyspace 100 uses group 1; keyspace-agnostic `get_tso`
        // and unmapped keyspaces use the default group 0. Initialize any new
        // group before raising an existing one, so a `get_min_tso` call
        // interleaved with the setup can never raise `min_tso_floor` past a
        // not-yet-inserted group's base (which would panic the insertion).
        pd_client.set_group_tso(1, 500);
        pd_client.set_group_tso(0, 1000);
        pd_client.set_keyspace_tso_group(100, 1);

        assert_eq!(block_on(pd_client.get_tso()).unwrap().into_inner(), 1001);
        assert_eq!(block_on(pd_client.get_tso()).unwrap().into_inner(), 1002);

        assert_eq!(pd_client.get_tso_for_keyspace(100).into_inner(), 501);
        assert_eq!(pd_client.get_tso_for_keyspace(100).into_inner(), 502);
        assert_eq!(block_on(pd_client.get_tso()).unwrap().into_inner(), 1003);
        assert_eq!(pd_client.get_tso_for_keyspace(999).into_inner(), 1004);

        // Each minimum query allocates in both the slow and the fast group.
        let m = block_on(pd_client.get_min_tso()).unwrap();
        assert_eq!(m.into_inner(), 503);
        let m_next = block_on(pd_client.get_min_tso()).unwrap();
        assert_eq!(m_next.into_inner(), 504);
        assert_eq!(pd_client.get_tso_for_keyspace(100).into_inner(), 505);
        assert_eq!(pd_client.get_tso_for_keyspace(999).into_inner(), 1007);
    }

    #[test]
    #[should_panic(expected = "cannot rewind TSO of keyspace group 0")]
    fn test_keyspace_group_tso_rewind_panics() {
        let pd_client = TestPdClient::new(1, false);
        pd_client.set_group_tso(0, 1000);
        // pd-cse group TSOs never go backwards: a rewind would invalidate
        // previously returned `get_min_tso` results.
        pd_client.set_group_tso(0, 999);
    }

    #[test]
    #[should_panic(expected = "cannot initialize keyspace group 1")]
    fn test_keyspace_group_tso_new_group_below_min_tso_floor_panics() {
        let pd_client = TestPdClient::new(1, false);
        pd_client.set_group_tso(0, 1000);
        // The allocation publishes a min-ts floor of 1001.
        assert_eq!(
            block_on(pd_client.get_min_tso()).unwrap().into_inner(),
            1001
        );
        // A new group's future allocations must exceed every min-ts already
        // handed out.
        pd_client.set_group_tso(1, 500);
    }

    #[test]
    fn test_watch_keyspaces_sends_list_then_patched_keyspaces() {
        let pd = TestPdClient::new(0, false);
        let mut stream = futures::executor::block_on(pd.watch_keyspaces()).unwrap();
        // The full list leaves out the null keyspace, the only one here.
        assert!(
            futures::executor::block_on(stream.next())
                .unwrap()
                .unwrap()
                .is_empty()
        );

        let config = StdHashMap::from([("ratio".to_owned(), Some("0.5".to_owned()))]);
        futures::executor::block_on(pd.patch_keyspace_config(NULL_KEYSPACE_ID, config, None))
            .unwrap();
        let metas = futures::executor::block_on(stream.next()).unwrap().unwrap();
        assert_eq!(metas.len(), 1);
        assert_eq!(metas[0].get_config()["ratio"], "0.5");
    }
}
