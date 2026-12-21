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

use std::time::{Duration, Instant};

use kvproto::{
    kvrpcpb::{BatchGetRequest, GetRequest},
    metapb::{Peer, Region},
};
use pd_client::PdClient;
use rand::{RngCore, SeedableRng, rngs::StdRng};
use test_cloud_server::{
    MajorCompactionTarget, ServerCluster, ServerClusterBuilder, ServerClusterExt,
    alloc_node_id_vec, must_wait,
};
use test_raftstore::{new_admin_request, new_transfer_leader_cmd};
use tikv::config::TikvConfig;
use tikv_util::config::ReadableSize;
use txn_types::Key;

use super::{cfg_notify_once, i_to_keyspace_key};

fn key(i: usize) -> Vec<u8> {
    i_to_keyspace_key(42)(i)
}

// Keep the compressed fixture large enough for distinct point and witness
// blocks.
fn value(i: usize) -> Vec<u8> {
    let mut bytes = vec![0; 256];
    StdRng::seed_from_u64(i as u64).fill_bytes(&mut bytes);
    bytes
}

fn engine(cluster: &ServerCluster, peer: &Peer) -> kvengine::Engine {
    cluster.get_kvengine(cluster.get_server_node_id(peer.store_id).unwrap())
}

fn setup(configure: impl Fn(&mut TikvConfig)) -> (ServerClusterExt, Region) {
    let cluster = ServerClusterBuilder::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.kvengine.leader_transfer_cache_read_bandwidth = Some(ReadableSize::mb(50));
        configure(cfg);
    })
    .build_ext();
    let mut client = cluster.new_client();
    client.split_keyspace(42);
    client.put_kv(0..64, key, value);
    cluster.wait_region_replicated(&key(0), 3);
    let region = cluster
        .get_pd_client()
        .get_region(Key::from_raw(&key(0)).as_encoded())
        .unwrap();
    cluster.flush_memtable(region.id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region.id, Duration::from_secs(30)));
    cluster.request_major_compaction(
        MajorCompactionTarget::Region(region.id),
        true,
        Duration::from_secs(30),
    );
    for peer in &region.peers {
        let kv = engine(&cluster, peer);
        must_wait(
            || kv.get_shard_stat(region.id).is_major_compacted(),
            30,
            || format!("waiting for SSTs on store {}", peer.store_id),
        );
    }
    (cluster, region)
}

// Return on proposal so each test controls when to wait for leadership.
fn start_transfer(cluster: &ServerCluster, region: &Region, from: &Peer, to: &Peer) {
    let mut cmd = new_admin_request(
        region.id,
        region.get_region_epoch(),
        new_transfer_leader_cmd(to.clone()),
    );
    cmd.mut_header().set_peer(from.clone());
    let response = cluster.send_raft_command(cmd).unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
}

fn read_until_sampled(
    engine: &kvengine::Engine,
    region: &Region,
    i: usize,
    mut read: impl FnMut(),
) {
    let encoded = Key::from_raw(&key(i));
    for _ in 0..2048 {
        read();
        if engine.test_has_hint(region, &encoded) {
            return;
        }
    }
    panic!("point {i} missing from Region {} transfer hints", region.id);
}

#[test]
fn test_leader_and_lock_fence_progress_while_prefetch_is_paused() {
    let (mut cluster, region) = setup(|cfg| {
        cfg.kvengine.value_cache_capacity = (1 << 20).into();
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = Some(true);
    });
    let mut client = cluster.new_client();
    let source = cluster.leader_of_region(region.id).unwrap();
    let target = cluster.get_other_peer(region.id).unwrap();
    let source_kv = engine(&cluster, &source);
    let rpc = client.get_kv_client(source.store_id);

    // put_kv verifies the first key. Use a different one to isolate BatchGet.
    let mut batch = BatchGetRequest::default();
    batch.set_context(client.new_rpc_ctx(region.id, &key(17)).unwrap());
    batch.set_version(u64::MAX);
    batch.set_keys(vec![key(17)].into());
    let expected = value(17);
    let read = |req: &BatchGetRequest| {
        let resp = rpc.kv_batch_get(req).unwrap();
        assert_eq!(resp.get_pairs()[0].get_value(), expected);
    };
    batch.mut_context().set_not_fill_cache(true);
    for _ in 0..128 {
        read(&batch);
    }
    assert!(!source_kv.test_has_hint(&region, &Key::from_raw(&key(17))));
    batch.mut_context().set_not_fill_cache(false);
    read_until_sampled(&source_kv, &region, 17, || read(&batch));
    let point = source_kv.test_point_block_key(region.id, &key(17)).unwrap();
    let target_kv = engine(&cluster, &target);

    let ts = client.get_ts();
    let lock = key(1);
    let (_, errors) = client
        .kv_pessimistic_lock(
            lock.clone().into(),
            vec![lock.clone().into()],
            ts,
            5000,
            ts,
            None,
        )
        .unwrap();
    assert!(errors.is_empty());

    // The successor must serve reads and preserve the lock before prefetch resumes.
    let (entered, guard) = cfg_notify_once("leader_cache_before_prefetch");
    start_transfer(&cluster, &region, &source, &target);
    let resume = cluster.get_dfs().unwrap().get_runtime().block_on(async {
        tokio::time::timeout(Duration::from_secs(3), entered)
            .await
            .unwrap()
            .unwrap()
    });
    assert!(cluster.wait_leader(region.id, target, Duration::from_secs(3)));
    // The first Get must be able to fill the sampled block on its own.
    assert!(!target_kv.test_block_resident(&point));
    assert_eq!(
        client.get_key_version(&key(17), u64::MAX).unwrap(),
        Some(expected)
    );
    assert!(target_kv.test_block_resident(&point));
    client.must_locked_with_properties(&lock, &lock, ts, txn_types::LockType::Pessimistic);
    let _ = resume.send(());
    drop(guard);

    // A restarted, nonparticipating target still answers the normal probe.
    let node = cluster.get_server_node_id(source.store_id).unwrap();
    cluster.stop_node_force(node, true);
    cluster.start_node(node, |_, cfg| {
        cfg.kvengine.leader_transfer_cache_read_bandwidth = Some(ReadableSize(0))
    });
    cluster.transfer_leader(region.id, source);
}

#[test]
fn test_leader_cache_transfer_preloads_sampled_points() {
    let (cluster, region) = setup(|cfg| {
        cfg.kvengine.value_cache_capacity = 0.into();
        cfg.rocksdb.writecf.block_size = ReadableSize(1024);
        cfg.rocksdb.writecf.target_file_size_base = ReadableSize::kb(8);
    });
    let mut client = cluster.new_client();
    let source = cluster.leader_of_region(region.id).unwrap();
    let mut followers = region.peers.iter().filter(|p| p.id != source.id);
    let first = followers.next().unwrap();
    let second = followers.next().unwrap();
    let mut req = GetRequest::default();
    req.set_context(client.new_rpc_ctx(region.id, &key(0)).unwrap());
    req.set_version(u64::MAX);
    let mut from = &source;

    // Revisit a previous leader, then give the last transfer a busy destination.
    for (round, to) in [first, &source, first, second].iter().copied().enumerate() {
        let src = engine(&cluster, from);
        let dst = engine(&cluster, to);
        let old = client.get_kv_client(from.store_id);
        let i = round * 16;
        req.mut_context().set_peer(from.clone());
        for j in [i, i + 8] {
            req.set_key(key(j));
            let expected = value(j);
            read_until_sampled(&src, &region, j, || {
                assert_eq!(old.kv_get(&req).unwrap().get_value(), expected);
            });
        }
        let point = src.test_point_block_key(region.id, &key(i)).unwrap();
        let witness = src.test_point_block_key(region.id, &key(i + 8)).unwrap();
        assert_ne!(point, witness);
        assert!(!dst.test_block_resident(&point));
        assert!(!dst.test_block_resident(&witness));

        let busy = (to == second).then(|| dst.test_hold_handoff(region.id));
        let kv = client.get_kv_client(to.store_id);
        req.mut_context().set_peer(to.clone());
        req.set_key(key(i));
        assert!(kv.kv_get(&req).unwrap().has_region_error());
        start_transfer(&cluster, &region, from, to);

        // Isolate the warm first Get on the first transfer. In subsequent
        // rounds, race the successor's readiness against prefetch as usual.
        let wait_for_prefetch = round == 0;
        if wait_for_prefetch {
            must_wait(
                || dst.test_block_resident(&point),
                2,
                || "waiting for the sampled block before the first Get".to_owned(),
            );
        }
        let start = Instant::now();
        let resp = loop {
            let resp = kv.kv_get(&req).unwrap();
            if !resp.has_region_error() {
                break resp;
            }
            let err = resp.get_region_error();
            assert!(
                err.has_not_leader()
                    || err.has_stale_command()
                    || err.get_message() == "stale command",
                "{:?}",
                err
            );
            assert!(start.elapsed() < Duration::from_secs(5), "{:?}", err);
        };
        assert_eq!(resp.get_value(), value(i));
        let details = resp.get_exec_details_v2().get_ru_v2();
        assert_eq!(details.get_storage_processed_keys_get(), 1);
        if wait_for_prefetch {
            assert_eq!(details.get_kv_engine_cache_miss(), 0);
        }

        // Only prefetch can populate the witness. A rejected hint leaves it cold.
        if busy.is_some() {
            assert!(!dst.test_block_resident(&witness));
            assert!(details.get_kv_engine_cache_miss() > 0);
        } else {
            must_wait(
                || dst.test_block_resident(&witness),
                2,
                || "waiting for untouched hot block".to_owned(),
            );
        }
        from = to;
    }
}
