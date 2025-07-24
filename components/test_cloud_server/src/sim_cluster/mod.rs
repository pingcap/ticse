// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{hash_map::Entry, HashMap, HashSet},
    ops::RangeInclusive,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use futures::executor::block_on;
use kvproto::{metapb, pdpb};
use pd_client::{PdClient, RegionStat};
use protobuf::ProtobufEnum;
use rand::{seq::SliceRandom, thread_rng, Rng};
use tikv_util::mpsc;

/// SimStore is a mock implementation of a tikv-server to test pd scheduling
/// logic. It doesn't have any read data, but supports the following features:
/// - heartbeat region info
/// - heartbeat store info
/// - perform conf change
/// - split (auto by size or PD directive)
/// - merge
/// - transfer leader
/// - stop & restart
/// - update size & read/workload for each region
pub struct SimCluster {
    pd_cli: Arc<dyn PdClient>,
    stores: HashMap<u64, SimStore>,
    regions: HashMap<u64, SimRegion>,
    msg_tx: mpsc::Sender<SimMsg>,
    msg_rx: mpsc::Receiver<SimMsg>,
    split_size: u64,
    split_seq: u64,
}

struct SimStore {
    store: metapb::Store,
    running: bool,
    leader_regions: HashSet<u64>,
}

#[derive(Clone)]
pub struct SimRegion {
    pub region: metapb::Region,
    pub leader: metapb::Peer,
    pub write_bytes: u64,
    pub read_bytes: u64,
    pub approximate_size: u64,
    pending_peers: Vec<metapb::Peer>,
}

enum SimMsg {
    RegionHeartbeatResp {
        store_id: u64,
        resp: pdpb::RegionHeartbeatResponse,
    },
}

const CHANGE_ADD_NODE: i32 = 0;
const CHANGE_REMOVE_NODE: i32 = 1;
const CHANGE_ADD_LEARNER_NODE: i32 = 2;

impl SimCluster {
    pub fn new(pd_cli: Arc<dyn PdClient>, split_size: u64, initial_region: metapb::Region) -> Self {
        let (msg_tx, msg_rx) = mpsc::unbounded();
        let mut cluster = Self {
            pd_cli,
            stores: HashMap::new(),
            regions: HashMap::new(),
            msg_tx,
            msg_rx,
            split_size,
            split_seq: 0,
        };
        let leader = choose_random_leader(&initial_region);
        cluster.insert_region(initial_region, leader);
        cluster
    }

    /// Register a store and start listening for PD heartbeat responses.
    pub fn add_store(&mut self, store: metapb::Store) {
        let store_id = store.get_id();
        let inserted = match self.stores.entry(store_id) {
            Entry::Occupied(mut o) => {
                o.get_mut().store = store.clone();
                false
            }
            Entry::Vacant(v) => {
                v.insert(SimStore {
                    store: store.clone(),
                    running: true,
                    leader_regions: HashSet::new(),
                });
                true
            }
        };
        // Inform PD so scheduled operators work properly.
        let _ = self.pd_cli.put_store(store);

        if inserted {
            self.spawn_region_resp_handler(store_id);
        }
    }

    /// Update workload related stats for a region; auto split when exceeding
    /// split_size.
    pub fn update_region_workload(
        &mut self,
        region_id: u64,
        write_bytes: u64,
        read_bytes: u64,
        approximate_size: u64,
    ) {
        if let Some(region) = self.regions.get_mut(&region_id) {
            region.write_bytes = write_bytes;
            region.read_bytes = read_bytes;
            region.approximate_size = approximate_size;
        }
        if self.split_size > 0 && approximate_size > self.split_size {
            self.split_region_by_size(region_id);
        }
    }

    pub fn stop_store(&mut self, store_id: u64) {
        if let Some(store) = self.stores.get_mut(&store_id) {
            store.running = false;
        }
    }

    pub fn restart_store(&mut self, store_id: u64) {
        if let Some(store) = self.stores.get_mut(&store_id) {
            store.running = true;
        }
    }

    pub fn region(&self, region_id: u64) -> Option<&SimRegion> {
        self.regions.get(&region_id)
    }

    /// Tick once: consume PD responses then send heartbeats reflecting the
    /// current state.
    pub fn tick(&mut self) {
        self.process_pd_messages();
        self.send_region_heartbeats();
        self.send_store_heartbeats();
    }

    fn spawn_region_resp_handler(&self, store_id: u64) {
        let tx = self.msg_tx.clone();
        let pd_cli = self.pd_cli.clone();
        thread::spawn(move || {
            let fut = pd_cli.handle_region_heartbeat_response(
                store_id,
                Box::new(move |resp: pdpb::RegionHeartbeatResponse| {
                    let _ = tx.send(SimMsg::RegionHeartbeatResp { store_id, resp });
                }),
            );
            let _ = block_on(fut);
        });
    }

    fn process_pd_messages(&mut self) {
        while let Ok(msg) = self.msg_rx.try_recv() {
            match msg {
                SimMsg::RegionHeartbeatResp { store_id, resp } => {
                    self.handle_region_heartbeat_response(store_id, resp)
                }
            }
        }
    }

    fn handle_region_heartbeat_response(
        &mut self,
        store_id: u64,
        mut resp: pdpb::RegionHeartbeatResponse,
    ) {
        let region_id = resp.get_region_id();
        let Some(region) = self.regions.get(&region_id) else {
            return;
        };
        // Ignore stale responses that are not targeting the current leader.
        if region.leader.get_store_id() != store_id {
            return;
        }

        if resp.has_change_peer() {
            self.apply_change_peer(region_id, resp.take_change_peer());
        } else if resp.has_change_peer_v2() {
            let mut change_peer_v2 = resp.take_change_peer_v2();
            let changes = change_peer_v2.take_changes().into_vec();
            let leave_joint = changes.is_empty();
            for cp in changes {
                self.apply_change_peer(region_id, cp);
            }
            // Leave joint conf change: no changes means reset roles.
            if leave_joint {
                self.reset_joint_state(region_id);
            }
        } else if resp.has_transfer_leader() {
            let mut transfer = resp.take_transfer_leader();
            self.apply_transfer_leader(region_id, transfer.take_peer());
        } else if resp.has_split_region() {
            self.apply_split(region_id, resp.take_split_region());
        } else if resp.has_merge() {
            self.apply_merge(region_id, resp.take_merge());
        }
    }

    fn apply_change_peer(&mut self, region_id: u64, mut cp: pdpb::ChangePeer) {
        let mut new_leader = None;
        {
            let Some(region) = self.regions.get_mut(&region_id) else {
                return;
            };
            let change_type = cp.get_change_type().value();
            let peer = cp.take_peer();
            let peer_id = peer.get_id();

            let mut peers = region.region.take_peers().into_vec();

            match change_type {
                CHANGE_ADD_NODE | CHANGE_ADD_LEARNER_NODE => {
                    if let Some(existing) = peers.iter_mut().find(|p| p.get_id() == peer_id) {
                        *existing = peer.clone();
                    } else {
                        peers.push(peer.clone());
                    }
                    region.pending_peers.push(peer);
                }
                CHANGE_REMOVE_NODE => {
                    peers.retain(|p| p.get_id() != peer_id);
                    // If leader is removed, pick the first remaining peer as the new leader.
                    if region.leader.get_id() == peer_id {
                        new_leader = peers.first().cloned();
                    }
                }
                _ => {}
            }
            region.region.set_peers(peers.into());
            let conf_ver = region.region.get_region_epoch().get_conf_ver();
            region.region.mut_region_epoch().set_conf_ver(conf_ver + 1);
        }

        if let Some(leader) = new_leader {
            self.move_leader(region_id, leader);
        }
    }

    fn apply_transfer_leader(&mut self, region_id: u64, target: metapb::Peer) {
        self.move_leader(region_id, target);
    }

    fn apply_split(&mut self, region_id: u64, mut split: pdpb::SplitRegion) {
        let Some(origin) = self.regions.get(&region_id).cloned() else {
            return;
        };
        let keys = split.take_keys().into_vec();
        if keys.is_empty() {
            return;
        }

        let mut boundaries = Vec::with_capacity(keys.len() + 2);
        boundaries.push(origin.region.get_start_key().to_vec());
        boundaries.extend(keys);
        boundaries.push(origin.region.get_end_key().to_vec());

        let mut regions = Vec::new();
        for (idx, pair) in boundaries.windows(2).enumerate() {
            if let [start, end] = pair {
                let mut new_region = origin.region.clone();
                if idx == 0 {
                    new_region.set_id(region_id);
                } else {
                    new_region.set_id(self.alloc_id_or(region_id + idx as u64));
                    // Assign fresh peer ids to better mimic real split behavior.
                    let mut new_peers = Vec::with_capacity(new_region.get_peers().len());
                    for p in origin.region.get_peers() {
                        let mut peer = p.clone();
                        peer.set_id(self.alloc_id_or(peer.get_id()));
                        new_peers.push(peer);
                    }
                    new_region.set_peers(new_peers.into());
                }
                new_region.set_start_key(start.clone());
                new_region.set_end_key(end.clone());
                let new_version = new_region.get_region_epoch().get_version() + 1;
                new_region.mut_region_epoch().set_version(new_version);
                regions.push(new_region);
            }
        }

        // Keep the first as the original region and add the rest as new regions.
        if let Some(first) = regions.first().cloned() {
            if let Some(existing) = self.regions.get_mut(&region_id) {
                existing.region = first;
            }
        }

        for new_region in regions.into_iter().skip(1) {
            let leader = match find_peer_with_store(&new_region, origin.leader.get_store_id()) {
                Some(p) => p,
                None => new_region.get_peers().first().cloned().unwrap_or_default(),
            };
            self.insert_region(new_region, leader);
        }
    }

    fn apply_merge(&mut self, source_region_id: u64, mut merge: pdpb::Merge) {
        let Some(source_region) = self.regions.remove(&source_region_id) else {
            return;
        };
        let source_start = source_region.region.get_start_key().to_vec();
        let source_end = source_region.region.get_end_key().to_vec();
        let source_conf_ver = source_region.region.get_region_epoch().get_conf_ver();
        let source_version = source_region.region.get_region_epoch().get_version();

        for store in self.stores.values_mut() {
            store.leader_regions.remove(&source_region_id);
        }

        let mut target_meta = merge.take_target();
        let target_id = target_meta.get_id();
        let target_start = target_meta.get_start_key().to_vec();
        let target_end = target_meta.get_end_key().to_vec();
        let mut peers = target_meta.take_peers().into_vec();
        let mut seen_stores: HashSet<u64> = peers.iter().map(|p| p.get_store_id()).collect();
        for p in source_region.region.get_peers() {
            if seen_stores.insert(p.get_store_id()) {
                peers.push(p.clone());
            }
        }

        let mut new_start = target_start.clone();
        if target_start.is_empty() || (!source_start.is_empty() && source_start < target_start) {
            new_start = source_start.clone();
        }
        let new_end = match (target_end.is_empty(), source_end.is_empty()) {
            (true, _) => target_end.clone(),
            (_, true) => source_end.clone(),
            _ => {
                if source_end > target_end {
                    source_end.clone()
                } else {
                    target_end.clone()
                }
            }
        };
        let mut new_conf_ver = target_meta.get_region_epoch().get_conf_ver();
        new_conf_ver = new_conf_ver.max(source_conf_ver);
        let mut new_version = target_meta.get_region_epoch().get_version();
        new_version = new_version.max(source_version) + 1;

        if let Some(target_region) = self.regions.get_mut(&target_id) {
            target_region.region.set_start_key(new_start);
            target_region.region.set_end_key(new_end);
            target_region.region.set_peers(peers.into());
            target_region
                .region
                .mut_region_epoch()
                .set_conf_ver(new_conf_ver);
            target_region
                .region
                .mut_region_epoch()
                .set_version(new_version);
        } else {
            target_meta.set_start_key(new_start);
            target_meta.set_end_key(new_end);
            target_meta.set_peers(peers.into());
            target_meta.mut_region_epoch().set_conf_ver(new_conf_ver);
            target_meta.mut_region_epoch().set_version(new_version);
            let leader = target_meta
                .get_peers()
                .first()
                .cloned()
                .unwrap_or_else(metapb::Peer::default);
            self.insert_region(target_meta, leader);
        }
    }

    fn reset_joint_state(&mut self, region_id: u64) {
        if let Some(region) = self.regions.get_mut(&region_id) {
            let mut peers = region.region.take_peers().into_vec();
            for peer in peers.iter_mut() {
                peer.set_role(metapb::PeerRole::Voter);
            }
            region.region.set_peers(peers.into());
        }
    }

    fn move_leader(&mut self, region_id: u64, leader: metapb::Peer) {
        if let Some(region) = self.regions.get_mut(&region_id) {
            let old_store = region.leader.get_store_id();
            region.leader = leader.clone();
            let new_store = leader.get_store_id();
            if let Some(store) = self.stores.get_mut(&old_store) {
                store.leader_regions.remove(&region_id);
            }
            if let Some(store) = self.stores.get_mut(&new_store) {
                store.leader_regions.insert(region_id);
            }
        }
    }

    fn send_region_heartbeats(&mut self) {
        for (_region_id, info) in self.regions.iter_mut() {
            let leader_store_id = info.leader.get_store_id();
            if !self
                .stores
                .get(&leader_store_id)
                .map(|s| s.running)
                .unwrap_or(false)
            {
                continue;
            }

            let mut region_stat = RegionStat::default();
            region_stat.written_bytes = info.write_bytes;
            region_stat.read_bytes = info.read_bytes;
            region_stat.approximate_size = info.approximate_size;
            region_stat.pending_peers = info.pending_peers.clone();

            let fut = self.pd_cli.region_heartbeat(
                0,
                info.region.clone(),
                info.leader.clone(),
                region_stat,
                None,
            );
            let _ = block_on(fut);
            // Pending peers are reported once then cleared to simulate completion.
            info.pending_peers.clear();
        }
    }

    fn send_store_heartbeats(&mut self) {
        for (store_id, store) in self.stores.iter() {
            if !store.running {
                continue;
            }
            let mut stats = pdpb::StoreStats::default();
            stats.set_store_id(*store_id);
            stats.set_region_count(store.leader_regions.len() as u32);
            let _ = block_on(self.pd_cli.store_heartbeat(stats, None, None));
        }
    }

    fn alloc_id_or(&self, default: u64) -> u64 {
        self.pd_cli.alloc_id().unwrap_or(default)
    }

    fn insert_region(&mut self, region: metapb::Region, leader: metapb::Peer) {
        let region_id = region.get_id();
        let leader_store_id = leader.get_store_id();
        if let Some(store) = self.stores.get_mut(&leader_store_id) {
            store.leader_regions.insert(region_id);
        }
        self.regions.insert(
            region_id,
            SimRegion {
                region,
                leader,
                write_bytes: 0,
                read_bytes: 0,
                approximate_size: 0,
                pending_peers: vec![],
            },
        );
    }

    fn split_region_by_size(&mut self, region_id: u64) {
        let Some(origin) = self.regions.get(&region_id).cloned() else {
            return;
        };
        let split_key = match choose_split_key(
            origin.region.get_start_key(),
            origin.region.get_end_key(),
            self.split_seq,
        ) {
            Some(k) => k,
            None => return,
        };
        self.split_seq = self.split_seq.wrapping_add(1);

        let mut left_region = origin.region.clone();
        left_region.set_end_key(split_key.clone());
        let mut left_epoch = left_region.get_region_epoch().clone();
        left_epoch.set_version(left_epoch.get_version() + 1);
        left_region.set_region_epoch(left_epoch);

        let mut right_region = origin.region.clone();
        right_region.set_start_key(split_key);
        right_region.set_id(self.alloc_id_or(region_id + 1));
        let mut right_epoch = right_region.get_region_epoch().clone();
        right_epoch.set_version(right_epoch.get_version() + 1);
        right_region.set_region_epoch(right_epoch);
        let mut right_peers = Vec::with_capacity(right_region.get_peers().len());
        for p in right_region.get_peers() {
            let mut peer = p.clone();
            peer.set_id(self.alloc_id_or(peer.get_id() + 1000));
            right_peers.push(peer);
        }
        right_region.set_peers(right_peers.into());

        let right_leader = find_peer_with_store(&right_region, origin.leader.get_store_id())
            .or_else(|| right_region.get_peers().first().cloned())
            .unwrap_or_default();

        let new_size = origin.approximate_size / 2;
        if let Some(left) = self.regions.get_mut(&region_id) {
            left.region = left_region;
            left.approximate_size = new_size;
        }
        let right_id = right_region.get_id();
        self.insert_region(right_region, right_leader);
        if let Some(right) = self.regions.get_mut(&right_id) {
            right.approximate_size = new_size;
        }
    }
}

/// Configuration for `RandomWorkloadGenerator`.
#[derive(Clone, Debug)]
pub struct RandomWorkloadConfig {
    /// The minimum duration between two workload updates. A zero duration
    /// updates regions on every [`RandomWorkloadGenerator::tick`] call.
    pub update_interval: Duration,
    /// How many regions to update every round. Set to `0` to update every
    /// region in the cluster.
    pub regions_per_tick: usize,
    /// Maximum absolute delta applied to the existing written-bytes stat per
    /// update. The generator randomly decides to add or subtract that delta,
    /// saturating at zero.
    pub write_bytes_range: RangeInclusive<u64>,
    /// Maximum absolute delta applied to the existing read-bytes stat.
    pub read_bytes_range: RangeInclusive<u64>,
    /// Maximum absolute delta applied to the existing approximate-size stat.
    pub approximate_size_range: RangeInclusive<u64>,
}

const SIZE_MB: u64 = 1024 * 1024;

impl Default for RandomWorkloadConfig {
    fn default() -> Self {
        Self {
            update_interval: Duration::from_secs(5),
            regions_per_tick: 8,
            write_bytes_range: 0..=64 * SIZE_MB,
            read_bytes_range: 0..=512 * SIZE_MB,
            approximate_size_range: 4 * SIZE_MB..=768 * SIZE_MB,
        }
    }
}

/// Generates random workload metrics for [`SimCluster`] regions.
pub struct RandomWorkloadGenerator {
    config: RandomWorkloadConfig,
    last_update: Instant,
    needs_initial_emit: bool,
}

impl RandomWorkloadGenerator {
    pub fn new(config: RandomWorkloadConfig) -> Self {
        Self {
            config,
            last_update: Instant::now(),
            needs_initial_emit: true,
        }
    }

    /// Returns the current generator configuration.
    pub fn config(&self) -> &RandomWorkloadConfig {
        &self.config
    }

    /// Returns a mutable reference to the generator configuration.
    pub fn config_mut(&mut self) -> &mut RandomWorkloadConfig {
        &mut self.config
    }

    /// Update the workload of several regions if the configured interval has
    /// elapsed. Returns `true` when at least one region was updated.
    pub fn tick(&mut self, cluster: &mut SimCluster) -> bool {
        if cluster.regions.is_empty() {
            return false;
        }
        let should_update = self.needs_initial_emit
            || self.config.update_interval.is_zero()
            || self.last_update.elapsed() >= self.config.update_interval;
        if !should_update {
            return false;
        }
        self.needs_initial_emit = false;
        self.last_update = Instant::now();
        self.apply_random_workload(cluster)
    }

    fn apply_random_workload(&self, cluster: &mut SimCluster) -> bool {
        let mut region_ids: Vec<_> = cluster.regions.keys().copied().collect();
        if region_ids.is_empty() {
            return false;
        }
        let mut rng = thread_rng();
        region_ids.shuffle(&mut rng);
        let apply_count = if self.config.regions_per_tick == 0 {
            region_ids.len()
        } else {
            self.config.regions_per_tick.min(region_ids.len())
        };
        for region_id in region_ids.into_iter().take(apply_count) {
            let (mut write_bytes, mut read_bytes, mut size) = cluster
                .regions
                .get(&region_id)
                .map(|r| (r.write_bytes, r.read_bytes, r.approximate_size))
                .unwrap_or((0, 0, 0));
            write_bytes = apply_delta(write_bytes, &self.config.write_bytes_range, &mut rng);
            read_bytes = apply_delta(read_bytes, &self.config.read_bytes_range, &mut rng);
            size = apply_delta(size, &self.config.approximate_size_range, &mut rng);
            cluster.update_region_workload(region_id, write_bytes, read_bytes, size);
        }
        true
    }
}

fn apply_delta(value: u64, delta_range: &RangeInclusive<u64>, rng: &mut impl Rng) -> u64 {
    if delta_range.is_empty() {
        return value;
    }
    let delta = rng.gen_range(delta_range.clone());
    if delta == 0 {
        value
    } else if rng.gen_bool(0.5) {
        value.saturating_add(delta)
    } else {
        value.saturating_sub(delta)
    }
}

fn find_peer_with_store(region: &metapb::Region, store_id: u64) -> Option<metapb::Peer> {
    region
        .get_peers()
        .iter()
        .find(|p| p.get_store_id() == store_id)
        .cloned()
}

fn choose_random_leader(region: &metapb::Region) -> metapb::Peer {
    let mut rng = thread_rng();
    region
        .get_peers()
        .choose(&mut rng)
        .cloned()
        .unwrap_or_else(metapb::Peer::default)
}

fn choose_split_key(start: &[u8], end: &[u8], seq: u64) -> Option<Vec<u8>> {
    if end.is_empty() {
        let mut key = start.to_vec();
        key.push(0);
        key.extend_from_slice(&seq.to_be_bytes());
        return Some(key);
    }

    let mut key = Vec::new();
    let mut diverged = false;
    for (a, b) in start.iter().zip(end.iter()) {
        if a == b {
            key.push(*a);
            continue;
        }
        let mid = (*a as u16 + *b as u16) / 2;
        if mid > *a as u16 && mid < *b as u16 {
            key.push(mid as u8);
            diverged = true;
            break;
        } else {
            key.push(*a);
            key.push(0);
            diverged = true;
            break;
        }
    }
    if !diverged {
        key = start.to_vec();
        key.push(0);
    }
    if key.as_slice() < end {
        Some(key)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::{thread, time::Duration};

    use kvproto::metapb::{Peer, Store};
    use test_pd_client::TestPdClient;

    use super::*;

    fn new_store(id: u64, addr: &str) -> Store {
        let mut store = Store::default();
        store.set_id(id);
        store.set_address(addr.to_string());
        store
    }

    fn new_peer(store_id: u64, peer_id: u64) -> Peer {
        let mut peer = Peer::default();
        peer.set_store_id(store_id);
        peer.set_id(peer_id);
        peer
    }

    fn new_region(
        region_id: u64,
        start: Vec<u8>,
        end: Vec<u8>,
        peers: Vec<Peer>,
    ) -> metapb::Region {
        let mut region = metapb::Region::default();
        region.set_id(region_id);
        region.set_start_key(start);
        region.set_end_key(end);
        region.mut_region_epoch().set_conf_ver(1);
        region.mut_region_epoch().set_version(1);
        region.set_peers(peers.into());
        region
    }

    #[test]
    fn test_change_peer_and_transfer_leader() {
        let pd_client = Arc::new(TestPdClient::new(1, false));
        let store1 = new_store(1, "s1");
        let store2 = new_store(2, "s2");
        let peer1 = new_peer(1, 1);

        let region = new_region(1, vec![], vec![], vec![peer1.clone()]);
        pd_client
            .bootstrap_cluster(store1.clone(), region.clone())
            .unwrap();
        pd_client.put_store(store2.clone()).unwrap();

        let mut cluster = SimCluster::new(pd_client.clone(), 1024, region.clone());
        cluster.add_store(store1);
        cluster.add_store(store2.clone());

        let peer2 = new_peer(2, 2);
        pd_client.add_peer(region.get_id(), peer2.clone());
        wait_ticks(&mut cluster, 20, |c| {
            c.region(region.get_id())
                .map(|sim_region| {
                    sim_region
                        .region
                        .get_peers()
                        .iter()
                        .any(|p| p.get_store_id() == store2.get_id())
                })
                .unwrap_or(false)
        });

        pd_client.try_transfer_leader(region.get_id(), peer2.clone());
        wait_ticks(&mut cluster, 20, |c| {
            c.region(region.get_id())
                .map(|sim_region| sim_region.leader.get_store_id() == peer2.get_store_id())
                .unwrap_or(false)
        });
    }

    #[test]
    fn test_merge_region_with_six_stores() {
        let pd_client = Arc::new(TestPdClient::new(1, false));
        let stores: Vec<_> = (1..=6).map(|id| new_store(id, &format!("s{id}"))).collect();
        let peers: Vec<_> = (1..=6).map(|id| new_peer(id, id)).collect();

        let region1 = new_region(
            1,
            b"".to_vec(),
            b"k1".to_vec(),
            vec![peers[0].clone(), peers[1].clone(), peers[2].clone()],
        );
        let region1_id = region1.get_id();

        pd_client
            .bootstrap_cluster(stores[0].clone(), region1.clone())
            .unwrap();
        for s in stores.iter().skip(1) {
            pd_client.put_store(s.clone()).unwrap();
        }
        let mut cluster = SimCluster::new(pd_client.clone(), 1024, region1.clone());
        for store in &stores {
            cluster.add_store(store.clone());
        }

        // Split the initial region by faking a large size instead of inserting a
        // second region directly.
        cluster.update_region_workload(region1_id, 0, 0, 2048);
        let region2_id = cluster
            .regions
            .keys()
            .copied()
            .find(|id| *id != region1_id)
            .expect("region split creates another region");
        // Keep region1 leader on store1 to make the later assertion deterministic.
        cluster.move_leader(region1_id, peers[0].clone());

        for _ in 0..5 {
            cluster.tick();
        }

        let pd_clone = pd_client.clone();
        let from = region2_id;
        let target = region1_id;
        let merge_handle = std::thread::spawn(move || {
            pd_clone.must_merge(from, target);
        });

        while !merge_handle.is_finished() {
            cluster.tick();
        }
        merge_handle.join().expect("merge thread succeeded");
        wait_ticks(&mut cluster, 20, |c| c.region(region2_id).is_none());
        let merged = cluster
            .region(region1_id)
            .expect("region1 exists after merge");
        assert_eq!(merged.leader.get_store_id(), peers[0].get_store_id());
        assert_eq!(cluster.regions.len(), 1);
    }

    #[test]
    fn test_random_workload_generator_updates_regions() {
        let pd_client = Arc::new(TestPdClient::new(1, false));
        let store1 = new_store(1, "s1");
        let peer1 = new_peer(1, 1);
        let region = new_region(1, vec![], vec![], vec![peer1]);
        pd_client
            .bootstrap_cluster(store1.clone(), region.clone())
            .unwrap();

        let mut cluster = SimCluster::new(pd_client, 1024, region.clone());
        cluster.add_store(store1);
        let base_write = 1_000;
        let base_read = 500;
        let base_size = 800;
        cluster.update_region_workload(region.get_id(), base_write, base_read, base_size);
        let mut generator = RandomWorkloadGenerator::new(RandomWorkloadConfig {
            update_interval: Duration::from_millis(0),
            regions_per_tick: 1,
            write_bytes_range: 100..=200,
            read_bytes_range: 50..=75,
            approximate_size_range: 500..=600,
        });
        assert!(generator.tick(&mut cluster));
        let info = cluster.region(region.get_id()).unwrap();
        assert!(info.write_bytes.abs_diff(base_write) <= 200);
        assert!(info.read_bytes.abs_diff(base_read) <= 75);
        assert!(info.approximate_size.abs_diff(base_size) <= 600);
    }

    #[test]
    fn test_random_workload_generator_respects_interval() {
        let pd_client = Arc::new(TestPdClient::new(1, false));
        let store1 = new_store(1, "s1");
        let peer1 = new_peer(1, 1);
        let region = new_region(1, vec![], vec![], vec![peer1]);
        pd_client
            .bootstrap_cluster(store1.clone(), region.clone())
            .unwrap();

        let mut cluster = SimCluster::new(pd_client, 1024, region.clone());
        cluster.add_store(store1);
        let mut generator = RandomWorkloadGenerator::new(RandomWorkloadConfig {
            update_interval: Duration::from_millis(50),
            regions_per_tick: 1,
            write_bytes_range: 1..=1,
            read_bytes_range: 1..=1,
            approximate_size_range: 1..=1,
        });

        assert!(generator.tick(&mut cluster));
        assert!(
            !generator.tick(&mut cluster),
            "should skip updates before interval elapses"
        );
        thread::sleep(Duration::from_millis(60));
        assert!(generator.tick(&mut cluster));
    }

    fn wait_ticks<F: Fn(&SimCluster) -> bool>(cluster: &mut SimCluster, max_ticks: usize, ok: F) {
        for _ in 0..max_ticks {
            if ok(cluster) {
                return;
            }
            cluster.tick();
        }
        panic!("condition not met after {} ticks", max_ticks);
    }
}
