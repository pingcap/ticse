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

//! Compare local foreground admission with the placement of replicated
//! memtables.

use std::{
    thread,
    time::{Duration, Instant},
};

use kvproto::{
    kvrpcpb::{Context, Mutation, Op, PrewriteRequest},
    tikvpb::TikvClient,
};
use test_cloud_server::{ServerCluster, alloc_node_id_vec, client::ClusterClient};
use tikv_util::config::{ReadableDuration, ReadableSize};

use crate::generate_keyspace_key;

const MIB: u64 = 1 << 20;
const SOFT_MIB: u64 = 16;
const HARD_MIB: u64 = 128;

struct Writer {
    kv: TikvClient,
    context: Context,
    client: ClusterClient,
    serial: usize,
    value_bytes: usize,
    interval: Duration,
}

impl Writer {
    fn pin(cluster: &ServerCluster, tenant: u32, node: u16, kib: usize, interval_ms: u64) -> Self {
        let mut client = cluster.new_client();
        let key = generate_keyspace_key(tenant)(0);
        cluster.wait_region_replicated(&key, 3);
        let region = client.get_region_by_key(&key);
        let store = cluster.get_store_id(node);
        let peer = region.peers.iter().find(|p| p.store_id == store).unwrap();
        if cluster.leader_of_region(region.id).as_ref() != Some(peer) {
            cluster.transfer_leader(region.id, peer.clone());
        }
        let mut context = client.new_rpc_ctx(region.id, &key).unwrap();
        context.set_peer(peer.clone());
        context.set_keyspace_id(tenant);
        Self {
            kv: client.get_kv_client(store),
            context,
            client,
            serial: 0,
            value_bytes: kib * 1024,
            interval: Duration::from_millis(interval_ms),
        }
    }

    fn write(&mut self) {
        let key = generate_keyspace_key(self.context.get_keyspace_id())(self.serial);
        self.serial += 1;
        let mut request = PrewriteRequest {
            start_version: self.client.get_ts().into_inner(),
            primary_lock: key.clone(),
            txn_size: 1,
            try_one_pc: true,
            lock_ttl: 3000,
            ..Default::default()
        };
        request.set_context(self.context.clone());
        request.mut_mutations().push(Mutation {
            op: Op::Put,
            key,
            value: vec![7; self.value_bytes],
            ..Default::default()
        });
        let response = self.kv.kv_prewrite(&request).unwrap();
        assert!(response.get_one_pc_commit_ts() > 0, "{:?}", response);
    }

    fn run(&mut self, until: Instant) {
        while Instant::now() < until {
            let start = Instant::now();
            self.write();
            thread::sleep(self.interval.saturating_sub(start.elapsed()));
        }
    }
}

// The three in-process Stores share a registry. Each case uses unique keyspaces
// and sends RPCs directly to a pinned leader, so each series has one producer.
#[derive(Default)]
struct Window {
    granted: u64,
    a_limited: u64,
    waits: u64,
    limited: u64,
    buckets: Vec<(f64, u64)>,
}

impl Window {
    fn read(a: u32, b: u32) -> Self {
        let (a, b) = (a.to_string(), b.to_string());
        let mut window = Self::default();
        for family in prometheus::gather() {
            for metric in family.get_metric() {
                let has = |name: &str, value: &str| {
                    metric
                        .get_label()
                        .iter()
                        .any(|l| l.get_name() == name && l.get_value() == value)
                };
                match family.get_name() {
                    "tikv_tenant_store_limiter_bytes_total"
                        if has("keyspace", &a) && has("event", "granted") =>
                    {
                        window.granted = metric.get_counter().get_value() as u64;
                    }
                    "tikv_tenant_store_limiter_wait_seconds"
                        if has("keyspace", &a) && has("path", "limited") =>
                    {
                        window.a_limited += metric.get_histogram().get_sample_count();
                    }
                    "tikv_tenant_store_limiter_wait_seconds" if has("keyspace", &b) => {
                        let hist = metric.get_histogram();
                        window.waits += hist.get_sample_count();
                        if has("path", "limited") {
                            window.limited += hist.get_sample_count();
                        }
                        for (i, bucket) in hist.get_bucket().iter().enumerate() {
                            if i == window.buckets.len() {
                                window.buckets.push((bucket.get_upper_bound(), 0));
                            }
                            window.buckets[i].1 += bucket.get_cumulative_count();
                        }
                    }
                    _ => {}
                }
            }
        }
        window
    }

    // Same linear bucket interpolation as histogram_quantile over the window.
    fn p99_ms(&self, before: &Self) -> f64 {
        let rank = (self.waits - before.waits) as f64 * 0.99;
        let (mut lower, mut previous) = (0.0, 0);
        for (i, &(upper, count)) in self.buckets.iter().enumerate() {
            let count = count - before.buckets.get(i).map_or(0, |b| b.1);
            if count as f64 >= rank {
                return 1000.0
                    * (lower
                        + (upper - lower) * (rank - previous as f64) / (count - previous) as f64);
            }
            (lower, previous) = (upper, count);
        }
        lower * 1000.0
    }
}

fn placement_case(a_id: u32, colocated: bool) {
    let nodes = alloc_node_id_vec(3);
    let (s1, s2) = (nodes[0], nodes[1]);
    let cluster = ServerCluster::new(nodes, |node, cfg| {
        let fc = &mut cfg.storage.flow_control;
        fc.enable = true;
        fc.tenant_aware_mode = "enforce".into();
        fc.soft_store_mem_limit = Some(ReadableSize::mb(if node == s2 { SOFT_MIB } else { 256 }));
        fc.hard_store_mem_limit = Some(ReadableSize::mb(if node == s2 { HARD_MIB } else { 512 }));
        fc.soft_region_mem_limit = ReadableSize::mb(128);
        fc.hard_region_mem_limit = ReadableSize::mb(256);
        // Above soft pressure S2's existing StoreLimiter curve gives 1 MiB/s.
        if node == s2 {
            cfg.raft_store.pd_store_heartbeat_tick_interval = ReadableDuration::secs(HARD_MIB);
        }
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::mb(128);
        cfg.rfengine.target_file_size = ReadableSize::mb(64);
        cfg.rfengine.rlog_file_size = ReadableSize::mb(8);
        cfg.rfengine.wal_chunk_target_file_size = ReadableSize::mb(8);
    });
    cluster.wait_region_replicated(&[], 3);
    let b_id = a_id + 1;
    cluster.new_client().split_keyspaces([a_id, b_id]);
    let mut a = Writer::pin(&cluster, a_id, if colocated { s2 } else { s1 }, 64, 16);
    let mut b = Writer::pin(&cluster, b_id, s2, 16, 8);
    assert_ne!(a.context.region_id, b.context.region_id);

    // Fill only A. Read A's actual replica on S2 before issuing any B writes.
    let engine = cluster.get_kvengine(s2);
    let shard = engine.get_shard(a.context.region_id).unwrap();
    let deadline = Instant::now() + Duration::from_secs(90);
    while shard.get_writable_mem_table().memory_usage() <= SOFT_MIB * MIB {
        assert!(Instant::now() < deadline, "A did not produce soft pressure");
        a.write();
    }
    let run = |a: &mut Writer, b: &mut Writer, duration| {
        let until = Instant::now() + duration;
        thread::scope(|s| {
            s.spawn(|| a.run(until));
            b.run(until);
        });
    };
    // Let the sampler and the five-second classification window see both writers.
    run(&mut a, &mut b, Duration::from_secs(5));
    let before = Window::read(a_id, b_id);
    let (a_start, b_start) = (a.serial, b.serial);
    let start = Instant::now();
    run(&mut a, &mut b, Duration::from_secs(5));
    let elapsed = start.elapsed().as_secs_f64();
    let after = Window::read(a_id, b_id);
    let waits = after.waits - before.waits;
    let limited = after.limited - before.limited;
    let granted = after.granted - before.granted;
    assert!(waits > 0 && granted > 0);
    assert_eq!(waits, (b.serial - b_start) as u64);
    assert!(granted >= ((a.serial - a_start) * a.value_bytes) as u64);
    let a_mem = shard.get_writable_mem_table().memory_usage();
    let store_mem = engine.collect_store_usage_stats().mem_tables_memory_usage;
    assert!((SOFT_MIB * MIB..HARD_MIB * MIB).contains(&store_mem));
    assert!(a_mem > SOFT_MIB * MIB);
    for w in [&a, &b] {
        assert_eq!(
            cluster.leader_of_region(w.context.region_id).as_ref(),
            Some(w.context.get_peer())
        );
    }
    let a_limited = after.a_limited - before.a_limited;
    if colocated {
        assert!(a_limited > 0, "S2 should rank and limit A's local writes");
    } else {
        assert_eq!(a_limited, 0, "S2 pressure should not limit A on S1");
        assert!(limited > 0, "S2 should limit its local B writes");
    }
    println!(
        "colocated={colocated} S2_A_mem_MiB={:.2} S2_total_mem_MiB={:.2} B_store_wait_p99_ms={:.3} B_limited={limited}/{waits} A_granted_MiB_s={:.3} elapsed_s={elapsed:.3}",
        a_mem as f64 / MIB as f64,
        store_mem as f64 / MIB as f64,
        after.p99_ms(&before),
        granted as f64 / MIB as f64 / elapsed
    );
}

#[test]
fn test_tenant_store_admission_with_follower_and_leader_pressure() {
    placement_case(840_020, false);
    placement_case(840_030, true);
}
