// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Memory footprint harness for stores hosting many small keyspaces.
//!
//! Every keyspace is its own Region/Shard, so the per-peer fixed cost of
//! rfstore, rfengine and kvengine dominates the process memory. The harness
//! records jemalloc `allocated` bytes at these checkpoints:
//!
//! - `created`: the fixed cost of an empty keyspace.
//! - `first_write` and `round_*`: the steady cost of a keyspace with small
//!   writes, reads, memtable flushes and leader transfers. Raft and PD ticks of
//!   the test cluster are accelerated, so a few rounds cover many hours of
//!   production ticking.
//! - `burst` and `post_burst_*`: one large transaction per keyspace, then small
//!   writes again. Memory kept after the burst is high-water capacity retained
//!   by per-peer buffers, which is how memory slowly rises in long-running
//!   stores.
//! - `idle`: only ticks and background workers.
//!
//! It is ignored by default because the numbers are only meaningful with the
//! jemalloc allocator. Run it alone:
//!
//! ```sh
//! SMALL_KS_MEM_KEYSPACES=1024 SMALL_KS_MEM_ROUNDS=4 \
//! cargo test -p tests --test cloud_engine --features testexport,jemalloc,mem-profiling \
//!     test_small_keyspace_memory_footprint -- --ignored --nocapture
//! ```
//!
//! `SMALL_KS_MEM_ENCRYPTION=false` disables keyspace encryption. With
//! `SMALL_KS_MEM_PROFILE_DIR` set and `MALLOC_CONF=prof:true`, a heap profile
//! is dumped at every checkpoint, so two checkpoints can be diffed with
//! `jeprof --base`.
//!
//! `test_cold_region_releases_buffers_and_wakes` explicitly enables Cold and
//! asserts retained capacities on every replica before and after encrypted
//! bursts, flushes, and wakeups. To also measure actual jemalloc allocations,
//! run `test_cold_region_memory_footprint` alone with the same features and
//! `--ignored --nocapture`. Each row identifies one replica and reports the
//! usable bytes of the Vec allocations targeted by shrink before and after
//! its Cold sweep. Separate process checkpoints include shared engine/cache
//! costs.

use std::{
    collections::{HashMap, VecDeque},
    env,
    str::FromStr,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use cloud_encryption::KeyspaceEncryptionConfig;
use futures::executor::block_on;
use pd_client::PdClient;
use rfstore::{
    RaftRouter, RaftStoreRouter,
    store::{ColdRegionPolicy, PeerMemorySnapshot, PeerMsg, StoreMsg},
};
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder, alloc_node_id_vec, client::ClusterClient,
};
use test_pd_client::{PdClientExt, TestPdClient};
use tikv_util::{
    codec::bytes::encode_bytes,
    config::{ReadableDuration, ReadableSize},
    info,
};

use crate::i_to_key_with_keyspace;

const NODE_COUNT: usize = 3;
const SPLIT_BATCH: usize = 64;
const CLIENT_THREADS: usize = 8;
const KEYS_PER_TXN: usize = 4;
const BURST_KEYS: usize = 32;
const BURST_VALUE_SIZE: usize = 4096;
const POST_BURST_ROUNDS: usize = 2;
const SETTLE_MIN_DURATION: Duration = Duration::from_secs(3);
const SETTLE_MAX_DURATION: Duration = Duration::from_secs(30);
const SETTLE_SAMPLE_INTERVAL: Duration = Duration::from_millis(500);
const SETTLE_WINDOW: usize = 6;

fn env_or<T: FromStr>(name: &str, default: T) -> T {
    env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn allocated_bytes() -> u64 {
    let stats = tikv_alloc::fetch_stats()
        .unwrap()
        .expect("jemalloc is required");
    stats.iter().find(|(k, _)| *k == "allocated").unwrap().1 as u64
}

/// Records allocated memory at named checkpoints.
struct MemoryRecorder {
    peer_count: usize,
    profile_dir: Option<String>,
    checkpoints: Vec<(String, u64)>,
}

impl MemoryRecorder {
    fn new(profile_dir: Option<String>) -> Self {
        if let Some(dir) = &profile_dir {
            std::fs::create_dir_all(dir).unwrap();
            if let Err(err) = tikv_alloc::activate_prof() {
                panic!(
                    "activate heap profiling failed, set MALLOC_CONF=prof:true: {:?}",
                    err
                );
            }
        }
        Self {
            peer_count: 0,
            profile_dir,
            checkpoints: vec![],
        }
    }

    /// Waits until allocated memory stops moving, so in-flight flushes and
    /// compactions are not counted, then records the minimum of the stable
    /// window as the retained memory.
    fn checkpoint(&mut self, name: &str) {
        thread::sleep(SETTLE_MIN_DURATION);
        let start = Instant::now();
        let mut window = VecDeque::with_capacity(SETTLE_WINDOW);
        let allocated = loop {
            thread::sleep(SETTLE_SAMPLE_INTERVAL);
            if window.len() == SETTLE_WINDOW {
                window.pop_front();
            }
            window.push_back(allocated_bytes());
            let min = *window.iter().min().unwrap();
            let max = *window.iter().max().unwrap();
            let stable = window.len() == SETTLE_WINDOW && (max - min) * 100 < min;
            if stable || start.elapsed() > SETTLE_MAX_DURATION {
                break min;
            }
        };
        if let Some(dir) = &self.profile_dir {
            let path = format!("{dir}/{:02}_{name}.heap", self.checkpoints.len());
            tikv_alloc::dump_prof(&path).unwrap();
        }
        let prev = self.checkpoints.last().map_or(allocated, |(_, v)| *v);
        let delta = allocated as i64 - prev as i64;
        info!("small keyspace memory checkpoint";
            "name" => name, "allocated_mb" => allocated / 1024 / 1024,
            "delta_kb" => delta / 1024, "delta_per_peer" => self.per_peer(delta));
        self.checkpoints.push((name.to_string(), allocated));
    }

    fn per_peer(&self, delta: i64) -> i64 {
        if self.peer_count == 0 {
            0
        } else {
            delta / self.peer_count as i64
        }
    }

    fn report(&self) -> String {
        let mut out = format!(
            "\n{:<24} {:>14} {:>14} {:>16}\n",
            "checkpoint", "allocated(MB)", "delta(KB)", "delta/peer(B)"
        );
        let mut prev = None;
        for (name, allocated) in &self.checkpoints {
            let delta = prev.map_or(0, |p| *allocated as i64 - p as i64);
            out.push_str(&format!(
                "{:<24} {:>14.1} {:>14} {:>16}\n",
                name,
                *allocated as f64 / 1024.0 / 1024.0,
                delta / 1024,
                self.per_peer(delta),
            ));
            prev = Some(*allocated);
        }
        out
    }
}

fn keyspace_region_key(keyspace_id: u32) -> Vec<u8> {
    encode_bytes(&ApiV2::get_txn_keyspace_prefix(keyspace_id))
}

fn split_keyspaces(pd: &TestPdClient, keyspace_ids: &[u32]) {
    let mut split_keys: Vec<Vec<u8>> = keyspace_ids
        .iter()
        .map(|id| keyspace_region_key(*id))
        .collect();
    split_keys.push(keyspace_region_key(*keyspace_ids.last().unwrap() + 1));
    for batch in split_keys.chunks(SPLIT_BATCH) {
        block_on(pd.split_regions_with_retry(batch.to_vec(), Duration::from_secs(120))).unwrap();
    }
}

fn region_id_of(pd: &TestPdClient, keyspace_id: u32) -> u64 {
    pd.get_region(&keyspace_region_key(keyspace_id))
        .unwrap()
        .get_id()
}

/// Runs `f` for every keyspace on a small pool of client threads.
fn for_each_keyspace(
    client: &ClusterClient,
    keyspace_ids: &[u32],
    f: impl Fn(&mut ClusterClient, u32) + Sync,
) {
    let chunk = keyspace_ids.len().div_ceil(CLIENT_THREADS);
    thread::scope(|s| {
        for ids in keyspace_ids.chunks(chunk) {
            let mut client = client.clone();
            let f = &f;
            s.spawn(move || {
                for id in ids {
                    f(&mut client, *id);
                }
            });
        }
    });
}

/// Writes one small transaction to the keyspace. Each round overwrites the
/// same keys so the data size of a keyspace stays small, as in production.
fn write_small_txn(client: &mut ClusterClient, keyspace_id: u32, round: usize) {
    client.put_kv(0..KEYS_PER_TXN, i_to_key_with_keyspace(keyspace_id), |i| {
        format!("value_{round}_{i}").into_bytes()
    });
}

/// Writes one large transaction, like an occasional batch import, so every
/// per-peer buffer sees a high-water mark once. The keys are then overwritten
/// with small values so the reference store of the test client stays small.
fn write_large_txn(client: &mut ClusterClient, keyspace_id: u32) {
    let keys = KEYS_PER_TXN..KEYS_PER_TXN + BURST_KEYS;
    client.put_kv(keys.clone(), i_to_key_with_keyspace(keyspace_id), |_| {
        vec![b'v'; BURST_VALUE_SIZE]
    });
    client.put_kv(keys, i_to_key_with_keyspace(keyspace_id), |_| b"v".to_vec());
}

/// Moves the leaders of a rotating subset of regions to another peer.
fn transfer_some_leaders(pd: &Arc<TestPdClient>, region_ids: &[u64], round: usize) {
    for region_id in region_ids.iter().skip(round % 4).step_by(4) {
        let Ok(Some((region, leader))) = block_on(pd.get_region_leader_by_id(*region_id)) else {
            continue;
        };
        if let Some(target) = region
            .get_peers()
            .iter()
            .find(|p| p.get_id() != leader.get_id())
        {
            pd.transfer_leader(*region_id, target.clone(), vec![]);
        }
    }
}

#[test]
#[ignore = "memory measurement harness, requires the jemalloc feature"]
fn test_small_keyspace_memory_footprint() {
    test_util::init_log_for_test();
    let keyspace_count: u32 = env_or("SMALL_KS_MEM_KEYSPACES", 256);
    let rounds: usize = env_or("SMALL_KS_MEM_ROUNDS", 8);
    let idle_secs: u64 = env_or("SMALL_KS_MEM_IDLE_SECS", 30);
    let encryption: bool = env_or("SMALL_KS_MEM_ENCRYPTION", true);
    let mut recorder = MemoryRecorder::new(env::var("SMALL_KS_MEM_PROFILE_DIR").ok());

    let profiling = recorder.profile_dir.is_some();
    let mut cluster = ServerCluster::new(alloc_node_id_vec(NODE_COUNT), |_, conf| {
        if profiling {
            // Server start resets the sample rate; a fine rate attributes small
            // per-peer allocations precisely.
            conf.memory.profiling_sample_per_bytes = ReadableSize::kb(32);
        }
    });
    cluster.wait_region_replicated(&[], NODE_COUNT);
    let pd = cluster.get_pd_client();
    recorder.checkpoint("boot");

    // Create the keyspaces, one Region each.
    let start = Instant::now();
    let keyspace_ids: Vec<u32> = (1..=keyspace_count).collect();
    if encryption {
        for id in &keyspace_ids {
            let cfg = KeyspaceEncryptionConfig {
                enabled: true,
                ..Default::default()
            };
            pd.set_keyspace_encryption(*id, cfg).unwrap();
        }
    }
    split_keyspaces(&pd, &keyspace_ids);
    for id in &keyspace_ids {
        cluster.wait_region_replicated(&keyspace_region_key(*id), NODE_COUNT);
    }
    let region_ids: Vec<u64> = keyspace_ids
        .iter()
        .map(|id| region_id_of(&pd, *id))
        .collect();
    recorder.peer_count = region_ids.len() * NODE_COUNT;
    info!("keyspaces created"; "count" => keyspace_count, "elapsed" => ?start.elapsed());
    recorder.checkpoint("created");

    // The first write makes every Shard own a memtable with data.
    let client = cluster.new_client();
    for_each_keyspace(&client, &keyspace_ids, |c, id| write_small_txn(c, id, 0));
    recorder.checkpoint("first_write");

    // Aging: small writes and reads, memtable flushes and leader transfers.
    let run_aging_round = |round: usize| {
        let start = Instant::now();
        for_each_keyspace(&client, &keyspace_ids, |c, id| {
            write_small_txn(c, id, round)
        });
        for region_id in region_ids.iter().skip(round % 2).step_by(2) {
            let _ = cluster.flush_memtable(*region_id);
        }
        transfer_some_leaders(&pd, &region_ids, round);
        info!("aging round done"; "round" => round, "elapsed" => ?start.elapsed());
    };
    for round in 1..=rounds {
        run_aging_round(round);
        recorder.checkpoint(&format!("round_{round}"));
    }

    // Burst: one large write per keyspace, then back to small writes. Memory
    // that stays after the burst is capacity retained by per-peer buffers.
    for_each_keyspace(&client, &keyspace_ids, write_large_txn);
    recorder.checkpoint("burst");
    for i in 1..=POST_BURST_ROUNDS {
        run_aging_round(rounds + i);
        recorder.checkpoint(&format!("post_burst_{i}"));
    }

    // Idle: only ticks, heartbeats and background workers run.
    thread::sleep(Duration::from_secs(idle_secs));
    recorder.checkpoint("idle");

    println!("{}", recorder.report());
    info!("small keyspace memory report"; "report" => recorder.report());
    cluster.stop();
}

fn query_peer_memory(router: &RaftRouter, region_id: u64) -> Option<PeerMemorySnapshot> {
    let (tx, rx) = mpsc::channel();
    router.send_store_msg(StoreMsg::QueryPeerMemory {
        region_id,
        callback: Box::new(move |snapshot| {
            let _ = tx.send(snapshot);
        }),
    });
    rx.recv_timeout(Duration::from_secs(10))
        .expect("Store did not answer memory probe")
}

fn wait_peer_memory(
    router: &RaftRouter,
    store_id: u64,
    region_id: u64,
    mut ready: impl FnMut(&PeerMemorySnapshot) -> bool,
) -> PeerMemorySnapshot {
    let start = Instant::now();
    loop {
        // A follower can publish its KV shard before its Store registers the split
        // Peer.
        let snapshot = query_peer_memory(router, region_id);
        match snapshot {
            Some(s) if ready(&s) => return s,
            other => assert!(
                start.elapsed() < Duration::from_secs(60),
                "memory probe timed out for store {}, region {}: {:?}",
                store_id,
                region_id,
                other
            ),
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn wait_cold_buffers_released(
    router: &RaftRouter,
    store_id: u64,
    region_id: u64,
) -> PeerMemorySnapshot {
    wait_peer_memory(router, store_id, region_id, |s| {
        if !s.cold || !s.apply_idle {
            return false;
        }
        if s.capacities.iter().all(|(_, capacity)| *capacity == 0) {
            return true;
        }
        // Advance the production Cold sweep without waiting an hour. An occupied
        // Apply queue is eligible again when the next tick arrives.
        router.send_peer_msg_for_test(region_id, PeerMsg::ColdRegionTick(0));
        false
    })
}

fn run_cold_region_memory_test(keyspace_count: u32, mut recorder: Option<MemoryRecorder>) {
    test_util::init_log_for_test();
    let routers = Arc::new(Mutex::new(HashMap::new()));
    let hook_routers = routers.clone();
    let mut cluster = ServerClusterBuilder::new(alloc_node_id_vec(NODE_COUNT), |_, conf| {
        conf.raft_store.cold_region.policy = ColdRegionPolicy::Enabled;
        conf.raft_store.cold_region.max_ts_threshold = ReadableDuration::millis(100);
        conf.raft_store.split_region_check_tick_interval = ReadableDuration::millis(100);
        // One injected full sweep represents one nominal hour for every region.
        conf.raft_store.cold_region.region_heartbeat_interval = ReadableDuration::hours(1);
        conf.raft_store.maintenance_tick_interval = ReadableDuration::hours(1);
    })
    .memory_capacity_ratio(1.0 / NODE_COUNT as f64)
    .before_run_server(move |node_id, server| {
        hook_routers
            .lock()
            .unwrap()
            .insert(node_id, server.get_raft_router());
    })
    .build();
    cluster.wait_region_replicated(&[], NODE_COUNT);
    let routers: Vec<_> = routers
        .lock()
        .unwrap()
        .iter()
        .map(|(&node_id, router)| (cluster.get_store_id(node_id), router.clone()))
        .collect();
    assert_eq!(routers.len(), NODE_COUNT);
    assert!(query_peer_memory(&routers[0].1, 0).is_none());
    let pd = cluster.get_pd_client();
    if let Some(recorder) = recorder.as_mut() {
        recorder.checkpoint("cold_boot");
    }

    // Create encrypted whole-keyspace regions so both crypt scratch buffers run.
    let keyspace_ids: Vec<_> = (1..=keyspace_count).collect();
    for &id in &keyspace_ids {
        pd.set_keyspace_encryption(
            id,
            KeyspaceEncryptionConfig {
                enabled: true,
                ..Default::default()
            },
        )
        .unwrap();
    }
    split_keyspaces(&pd, &keyspace_ids);
    for &id in &keyspace_ids {
        cluster.wait_region_replicated(&ApiV2::get_txn_keyspace_prefix(id), NODE_COUNT);
    }
    let region_ids: Vec<_> = keyspace_ids
        .iter()
        .map(|&id| region_id_of(&pd, id))
        .collect();
    for (store_id, router) in &routers {
        for &region_id in &region_ids {
            wait_cold_buffers_released(router, *store_id, region_id);
        }
    }
    if let Some(recorder) = recorder.as_mut() {
        recorder.peer_count = routers.len() * region_ids.len();
        recorder.checkpoint("cold_empty");
    }

    let mut client = cluster.new_client();
    for round in 0..2 {
        // Burst from Cold, then flush every region. Keep the encrypted entry below
        // the oversized-buffer threshold so the Cold trim itself must release it.
        let mut burst_bytes = HashMap::new();
        let put_time = tikv_util::time::Instant::now();
        for (&id, &region_id) in keyspace_ids.iter().zip(&region_ids) {
            client.put_kv(0..BURST_KEYS, i_to_key_with_keyspace(id), |_| {
                vec![b'a' + round; 512]
            });
            let mut encryption_capacity = 0;
            for (store_id, router) in &routers {
                let snapshot = wait_peer_memory(router, *store_id, region_id, |s| {
                    s.apply_idle
                        && !s.cold
                        && s.capacities
                            .iter()
                            .any(|(name, capacity)| *name == "decryption" && *capacity > 0)
                });
                let encryption = snapshot
                    .capacities
                    .iter()
                    .find(|(name, _)| *name == "encryption")
                    .unwrap()
                    .1;
                encryption_capacity += encryption;
                if let Some(bytes) = snapshot.vec_allocated_bytes {
                    let decryption = snapshot
                        .capacities
                        .iter()
                        .find(|(name, _)| *name == "decryption")
                        .unwrap()
                        .1;
                    assert!(
                        bytes >= encryption + decryption,
                        "region {}, {:?}",
                        region_id,
                        snapshot
                    );
                } else {
                    assert!(recorder.is_none(), "footprint test requires jemalloc");
                }
                assert!(
                    burst_bytes
                        .insert(snapshot.peer_id, snapshot.vec_allocated_bytes)
                        .is_none()
                );
            }
            assert!(encryption_capacity > 0);
        }
        for &region_id in &region_ids {
            cluster.flush_memtable(region_id).unwrap();
        }
        for (store_id, router) in &routers {
            for &region_id in &region_ids {
                let snapshot = wait_cold_buffers_released(router, *store_id, region_id);
                let before = burst_bytes
                    .remove(&snapshot.peer_id)
                    .expect("peer changed after burst");
                if let Some(before) = before {
                    let after = snapshot.vec_allocated_bytes.unwrap();
                    assert_eq!(
                        after, 0,
                        "store {}, region {}, {:?}",
                        store_id, region_id, snapshot
                    );
                    if recorder.is_some() {
                        println!(
                            "round={round} store={store_id} region={region_id} peer={} vec_bytes_burst={before} vec_bytes_cold={after}",
                            snapshot.peer_id,
                        );
                    }
                }
            }
        }
        assert!(burst_bytes.is_empty());
        if let Some(recorder) = recorder.as_mut() {
            recorder.checkpoint(&format!("cold_after_burst_{round}"));
        }

        // Read while Cold, then the next round wakes the replicas with writes.
        for &id in &keyspace_ids {
            for i in 0..BURST_KEYS {
                let key = i_to_key_with_keyspace(id)(i);
                assert_eq!(
                    client.must_get_key(&key, put_time).0,
                    vec![b'a' + round; 512]
                );
            }
        }
    }
    if let Some(recorder) = recorder.as_ref() {
        println!("{}", recorder.report());
        let boot = recorder.checkpoints[0].1;
        for (name, allocated) in &recorder.checkpoints[1..] {
            println!(
                "{name}: {} allocated bytes per target peer above boot (includes shared engine/cache costs)",
                recorder.per_peer(*allocated as i64 - boot as i64)
            );
        }
    }
    cluster.stop();
}

#[test]
fn test_cold_region_releases_buffers_and_wakes() {
    run_cold_region_memory_test(2, None);
}

#[test]
#[ignore = "memory measurement harness, run alone with the jemalloc feature"]
fn test_cold_region_memory_footprint() {
    let recorder = MemoryRecorder::new(env::var("SMALL_KS_MEM_PROFILE_DIR").ok());
    run_cold_region_memory_test(env_or("SMALL_KS_MEM_KEYSPACES", 32), Some(recorder));
}
