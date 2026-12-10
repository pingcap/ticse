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

use std::time::Duration;

use api_version::ApiV2;
use pd_client::PdClient;
use test_cloud_server::alloc_node_id_vec;
use tikv_util::config::ReadableSize;

fn key(i: usize) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(42);
    key.extend_from_slice(format!("key{i:06}").as_bytes());
    key
}

#[test]
fn test_leader_and_lock_fence_progress_while_prefetch_is_paused() {
    use test_cloud_server::{MajorCompactionTarget, ServerClusterBuilder};
    use test_pd_client::PdWrapper;

    let (_certs, tls) = test_cloud_server::util::loopback_tls_config();
    let pd = PdWrapper::new_test(0, &tls, None);
    let mut cluster = ServerClusterBuilder::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.security.ca_path = tls.ca_path.clone();
        cfg.security.cert_path = tls.cert_path.clone();
        cfg.security.key_path = tls.key_path.clone();
        cfg.kvengine.leader_transfer_cache_read_bandwidth = Some(ReadableSize::mb(50));
        cfg.kvengine.value_cache_capacity = (1 << 20).into();
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    })
    .pd(pd)
    .build_ext();
    let mut client = cluster.new_client();
    client.split_keyspace(42);
    client.put_kv(0..64, key, |_| vec![42; 256]);
    cluster.wait_region_replicated(&key(0), 3);
    let region = cluster
        .get_pd_client()
        .get_region(&tikv_util::codec::bytes::encode_bytes(&key(0)))
        .unwrap();
    cluster.flush_memtable(region.id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region.id, Duration::from_secs(30)));
    cluster.request_major_compaction(
        MajorCompactionTarget::Region(region.id),
        true,
        Duration::from_secs(30),
    );
    let source = cluster.leader_of_region(region.id).unwrap();
    let target = region
        .peers
        .iter()
        .find(|p| p.id != source.id)
        .unwrap()
        .clone();
    let source_kv = cluster.get_kvengine(cluster.get_server_node_id(source.store_id).unwrap());
    let heartbeat_interval = cluster
        .get_any_node_config()
        .unwrap()
        .raft_store
        .pd_store_heartbeat_tick_interval
        .0;
    test_cloud_server::must_wait(
        || source_kv.get_shard_stat(region.id).is_major_compacted(),
        30,
        || "waiting for SST".to_owned(),
    );
    let mut batch = kvproto::kvrpcpb::BatchGetRequest::default();
    batch.set_context(client.new_rpc_ctx(region.id, &key(0)).unwrap());
    batch.set_version(u64::MAX);
    batch.set_keys(vec![key(17)].into());
    let rpc = client.get_kv_client(source.store_id);
    let samples = source_kv.cache_transfer.samples.as_ref().unwrap();
    // put_kv verifies the first key with a Get. Check a different key here.
    let encoded = txn_types::Key::from_raw(&key(17));
    let sampled = || {
        samples
            .hints(&region, heartbeat_interval)
            .windows(encoded.len())
            .any(|k| k == encoded.as_encoded())
    };
    batch.mut_context().set_not_fill_cache(true);
    for _ in 0..128 {
        assert_eq!(
            rpc.kv_batch_get(&batch).unwrap().get_pairs()[0].get_value(),
            &[42; 256]
        );
    }
    assert!(!sampled());
    batch.mut_context().set_not_fill_cache(false);
    for _ in 0..2048 {
        assert_eq!(
            rpc.kv_batch_get(&batch).unwrap().get_pairs()[0].get_value(),
            &[42; 256]
        );
        if sampled() {
            break;
        }
    }
    assert!(sampled());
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
    let (entered, guard) = super::cfg_notify_once("leader_cache_before_prefetch");
    let mut cmd = test_raftstore::new_admin_request(
        region.id,
        region.get_region_epoch(),
        test_raftstore::new_transfer_leader_cmd(target.clone()),
    );
    cmd.mut_header().set_peer(source.clone());
    assert!(
        !cluster
            .send_raft_command(cmd)
            .unwrap()
            .get_header()
            .has_error()
    );
    let resume = cluster.get_dfs().unwrap().get_runtime().block_on(async {
        tokio::time::timeout(Duration::from_secs(3), entered)
            .await
            .unwrap()
            .unwrap()
    });
    assert!(cluster.wait_leader(region.id, target.clone(), Duration::from_secs(3)));
    client.must_locked_with_properties(&lock, &lock, ts, txn_types::LockType::Pessimistic);
    assert_eq!(
        client.get_key_version(&key(0), u64::MAX).unwrap(),
        Some(vec![42; 256])
    );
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
    race_first_get(0);
}

#[test]
#[ignore = "local timing under concurrent foreground traffic"]
fn measure_first_get_under_foreground_traffic() {
    race_first_get(8);
}

fn race_first_get(background_readers: usize) {
    use std::thread;

    use api_version::ApiV2;
    use kvproto::kvrpcpb::GetRequest;
    use rand::{RngCore, SeedableRng, rngs::StdRng};
    use test_cloud_server::{
        MajorCompactionTarget, ServerClusterBuilder, alloc_node_id_vec, must_wait,
    };
    use test_pd_client::PdWrapper;
    use test_raftstore::{new_admin_request, new_transfer_leader_cmd};

    fn key(i: usize) -> Vec<u8> {
        let mut key = ApiV2::get_keyspace_prefix_by_id(42);
        key.extend_from_slice(format!("cache-{i:04}").as_bytes());
        key
    }

    // Keep the compressed fixture large enough to produce several L1+ SSTs.
    fn value(i: usize) -> Vec<u8> {
        let mut bytes = vec![0; 256];
        StdRng::seed_from_u64(i as u64).fill_bytes(&mut bytes);
        bytes
    }

    fn load_key(i: usize) -> Vec<u8> {
        let mut key = ApiV2::get_keyspace_prefix_by_id(43);
        key.extend_from_slice(&(i as u32).to_be_bytes());
        key
    }

    fn assert_leadership_retry(error: &kvproto::errorpb::Error) {
        assert!(
            error.has_not_leader()
                || error.has_stale_command()
                || error.get_message() == "stale command",
            "{:?}",
            error
        );
    }

    let (_certs, tls) = test_cloud_server::util::loopback_tls_config();
    let pd = PdWrapper::new_test(0, &tls, None);
    let cluster = ServerClusterBuilder::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.security.ca_path = tls.ca_path.clone();
        cfg.security.cert_path = tls.cert_path.clone();
        cfg.security.key_path = tls.key_path.clone();
        cfg.kvengine.leader_transfer_cache_read_bandwidth = Some(ReadableSize::mb(50));
        cfg.kvengine.value_cache_capacity = 0.into();
        cfg.rocksdb.writecf.block_size = ReadableSize(1024);
        // Force distinct files and data blocks for the point and its witness.
        cfg.rocksdb.writecf.target_file_size_base = ReadableSize::kb(8);
    })
    .pd(pd)
    .build_ext();
    let mut client = cluster.new_client();
    client.split_keyspace(42);
    client.put_kv(0..64, key, value);
    let load_region = (background_readers > 0).then(|| {
        client.split_keyspace(43);
        client.put_kv(0..512, load_key, value);
        cluster.wait_region_replicated(&load_key(0), 3);
        let region = client.get_region_id(&load_key(0));
        cluster.flush_memtable(region).unwrap();
        assert!(cluster.wait_for_memtable_flushed(region, Duration::from_secs(30)));
        cluster.request_major_compaction(
            MajorCompactionTarget::Region(region),
            true,
            Duration::from_secs(30),
        );
        cluster
            .get_pd_client()
            .get_region(&tikv_util::codec::bytes::encode_bytes(&load_key(0)))
            .unwrap()
    });
    cluster.wait_region_replicated(&key(0), 3);
    let region = client.get_region_id(&key(0));
    cluster.flush_memtable(region).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region, Duration::from_secs(30)));
    cluster.request_major_compaction(
        MajorCompactionTarget::Region(region),
        true,
        Duration::from_secs(30),
    );
    let source = cluster.leader_of_region(region).unwrap();
    let region_meta = cluster
        .get_pd_client()
        .get_region(&tikv_util::codec::bytes::encode_bytes(&key(0)))
        .unwrap();
    let targets: Vec<_> = region_meta
        .peers
        .iter()
        .filter(|p| p.id != source.id)
        .cloned()
        .collect();
    let engine = |store| cluster.get_kvengine(cluster.get_server_node_id(store).unwrap());
    let heartbeat_interval = cluster
        .get_any_node_config()
        .unwrap()
        .raft_store
        .pd_store_heartbeat_tick_interval
        .0;
    for peer in &region_meta.peers {
        let kv = engine(peer.store_id);
        assert!(kv.cache_transfer.samples.is_some());
        must_wait(
            || kv.get_shard_stat(region).is_major_compacted(),
            30,
            || "waiting for replicated SSTs".to_owned(),
        );
    }

    // Address the successor directly. Its first accepted Get races the actual
    // handoff instead of starting after the PD leader polling interval.
    let mut base = client.new_rpc_ctx(region, &key(0)).unwrap();
    base.set_region_epoch(region_meta.get_region_epoch().clone());
    let mut from = source.clone();
    for (round, to) in [
        targets[0].clone(),
        source.clone(),
        targets[0].clone(),
        targets[1].clone(),
    ]
    .iter()
    .cloned()
    .enumerate()
    {
        // Put unrelated foreground reads on the successor without touching
        // the Region or cache blocks whose arrival is being measured.
        let load = load_region.as_ref().map(|region| {
            let peer = region
                .peers
                .iter()
                .find(|p| p.store_id == to.store_id)
                .unwrap();
            if cluster.leader_of_region(region.id).as_ref() != Some(peer) {
                cluster.transfer_leader(region.id, peer.clone());
            }
            let mut ctx = client.new_rpc_ctx(region.id, &load_key(0)).unwrap();
            ctx.set_region_epoch(region.get_region_epoch().clone());
            ctx.set_peer(peer.clone());
            let requests: Vec<_> = (0..512)
                .map(|n| {
                    let mut req = GetRequest::default();
                    req.set_context(ctx.clone());
                    req.set_key(load_key(n));
                    req.set_version(u64::MAX);
                    req
                })
                .collect();
            (client.get_kv_client(to.store_id), requests)
        });
        let i = round * 16;
        let mut req = GetRequest::default();
        req.set_context(base.clone());
        req.mut_context().set_peer(from.clone());
        req.set_key(key(i));
        req.set_version(u64::MAX);
        let old = client.get_kv_client(from.store_id);
        for j in [i, i + 8] {
            req.set_key(key(j));
            let encoded = txn_types::Key::from_raw(&key(j));
            let src = engine(from.store_id);
            for _ in 0..2048 {
                let resp = old.kv_get(&req).unwrap();
                assert_eq!(resp.get_value(), value(j));
                if src
                    .cache_transfer
                    .samples
                    .as_ref()
                    .unwrap()
                    .hints(&region_meta, heartbeat_interval)
                    .windows(encoded.len())
                    .any(|k| k == encoded.as_encoded())
                {
                    break;
                }
            }
        }
        req.set_key(key(i));
        let dst = engine(to.store_id);
        let physical = engine(from.store_id)
            .test_point_block_key(region, &key(i))
            .unwrap();
        let witness = engine(from.store_id)
            .test_point_block_key(region, &key(i + 8))
            .unwrap();
        assert_ne!(physical, witness);
        assert!(!dst.test_block_resident(&witness));
        assert!(!dst.test_block_resident(&physical));
        let busy = (round == 3).then(|| dst.cache_transfer.try_receive(region).unwrap());
        req.mut_context().set_peer(to.clone());
        let kv = client.get_kv_client(to.store_id);
        assert!(kv.kv_get(&req).unwrap().has_region_error());
        let mut cmd = new_admin_request(
            region,
            base.get_region_epoch(),
            new_transfer_leader_cmd(to.clone()),
        );
        cmd.mut_header().set_peer(from.clone());
        let (tx, rx) = std::sync::mpsc::sync_channel(0);
        thread::scope(|scope| {
            let begin = std::time::Instant::now();
            let mut readers = Vec::new();
            if let Some((kv, requests)) = &load {
                for worker in 0..background_readers {
                    readers.push(scope.spawn(move || {
                        let mut count = 0;
                        while begin.elapsed() < Duration::from_millis(1500) {
                            let req = &requests[(count * 17 + worker * 61) % requests.len()];
                            let response = kv.kv_get(req).unwrap();
                            if response.has_region_error() {
                                assert_leadership_retry(response.get_region_error());
                                continue;
                            }
                            assert_eq!(response.get_value().len(), 256, "{:?}", response);
                            count += 1;
                        }
                        assert!(count > 0);
                        count
                    }));
                }
                thread::sleep(Duration::from_millis(650));
            }
            let start = std::time::Instant::now();
            let dst = &dst;
            let reader = scope.spawn(move || {
                tx.send(()).unwrap();
                let mut rejected = 0;
                let mut first_resident_us = None;
                loop {
                    assert!(start.elapsed() < Duration::from_secs(5));
                    let resident = dst.test_block_resident(&physical);
                    let sent = start.elapsed();
                    if resident {
                        first_resident_us.get_or_insert(sent.as_micros());
                    }
                    let resp = kv.kv_get(&req).unwrap();
                    if resp.has_region_error() {
                        assert_leadership_retry(resp.get_region_error());
                        rejected += 1;
                        continue;
                    }
                    let details = resp.get_exec_details_v2().get_ru_v2();
                    assert_eq!(resp.get_value(), value(i));
                    assert_eq!(details.get_storage_processed_keys_get(), 1);
                    let misses = details.get_kv_engine_cache_miss();
                    println!(
                        "handoff round={round} send_us={} done_us={} preceding_rejections={rejected} \
                         first_resident_us={first_resident_us:?} point_resident={resident} misses={misses}",
                        sent.as_micros(),
                        start.elapsed().as_micros(),
                    );
                    return misses;
                }
            });
            rx.recv().unwrap();
            let response = cluster.send_raft_command(cmd).unwrap();
            assert!(!response.get_header().has_error());
            let misses = reader.join().unwrap();
            if busy.is_some() {
                assert!(!dst.test_block_resident(&witness));
                assert!(misses > 0);
            }
            if !readers.is_empty() {
                let gets: usize = readers.into_iter().map(|r| r.join().unwrap()).sum();
                println!(
                    "background round={round} gets={gets} secs={:.4}",
                    begin.elapsed().as_secs_f64()
                );
            }
        });
        // The foreground trial ran past the prefetch deadline. Count missed
        // transfers as observations even when the client filled its own block.
        if background_readers > 0 {
            println!(
                "witness round={round} resident={}",
                dst.test_block_resident(&witness)
            );
        } else if round < 3 {
            // The client never reads this second block on the successor.
            must_wait(
                || dst.test_block_resident(&witness),
                2,
                || "waiting for untouched hot block".to_owned(),
            );
        }
        from = to;
    }
}
