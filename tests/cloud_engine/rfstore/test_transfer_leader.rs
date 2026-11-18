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

use std::{sync::Arc, thread, time::Duration};

use pd_client::PdClient;
use test_pd_client::PdClientExt;
use test_raftstore::{
    new_admin_request, new_get_cmd, new_peer, new_request, new_transfer_leader_cmd, sleep_ms,
};
use test_rfstore::*;
use tikv_util::debug;

#[test]
fn test_server_basic_transfer_leader() {
    let mut cluster = new_node_cluster(0, 3);
    // heartbeat ticks can't be higher than election timeout ticks.
    cluster.cfg.raft_store.raft_heartbeat_ticks = 9;
    let reserved_time = Duration::from_millis(
        cluster.cfg.raft_store.raft_base_tick_interval.as_millis()
            * cluster.cfg.raft_store.raft_heartbeat_ticks as u64
            + cluster
                .cfg
                .raft_store
                .max_entry_cache_warmup_duration
                .as_millis(),
    );
    cluster.run();

    // transfer leader to (2, 2) first to make address resolve happen early.
    cluster.must_transfer_leader(1, new_peer(2, 2));
    cluster.must_transfer_leader(1, new_peer(1, 1));

    let mut region = cluster.get_region(b"k3");

    // ensure follower has latest entries before transfer leader.
    cluster.must_put(b"k1", b"v1");
    must_get_equal(&cluster.get_engine(2), region.id, b"k1", b"v1");

    // check if transfer leader is fast enough.
    let leader = cluster.leader_of_region(1).unwrap();
    let admin_req = new_transfer_leader_cmd(new_peer(2, 2));
    let mut req = new_admin_request(1, region.get_region_epoch(), admin_req);
    req.mut_header().set_peer(leader);
    cluster.call_command(req, Duration::from_secs(3)).unwrap();
    thread::sleep(reserved_time);
    assert_eq!(
        cluster.query_leader(2, 1, Duration::from_secs(5)),
        Some(new_peer(2, 2))
    );

    let mut req = new_write_request(
        region.get_id(),
        region.take_region_epoch(),
        new_put_cmd(b"k3", b"v3"),
    );
    req.mut_header().set_peer(new_peer(2, 2));
    // transfer leader to (1, 1)
    cluster.must_transfer_leader(1, new_peer(1, 1));
    // send request to old leader (2, 2) directly and verify it fails
    let resp = cluster.call_command(req, Duration::from_secs(5)).unwrap();
    assert!(resp.get_header().get_error().has_not_leader());
}

#[test]
fn test_server_pd_transfer_leader() {
    let mut cluster = new_node_cluster(0, 3);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    cluster.must_put(b"k", b"v");

    // call command on this leader directly, must successfully.
    let mut region = cluster.get_region(b"");
    let mut req = new_request(
        region.get_id(),
        region.take_region_epoch(),
        vec![new_get_cmd(b"k")],
        false,
    );

    for id in 1..4 {
        // select a new leader to transfer
        pd_client.transfer_leader(region.get_id(), new_peer(id, id), vec![]);

        for _ in 0..100 {
            // reset leader and wait transfer successfully.
            cluster.reset_leader_of_region(1);

            sleep_ms(20);

            if let Some(leader) = cluster.leader_of_region(1) {
                if leader.get_id() == id {
                    // make sure new leader apply an entry on its term
                    // so we can use its local reader safely
                    cluster.must_put(b"k1", b"v1");
                    break;
                }
            }
        }

        assert_eq!(cluster.leader_of_region(1), Some(new_peer(id, id)));
        req.mut_header().set_peer(new_peer(id, id));
        debug!("requesting {:?}", req);
        let resp = cluster
            .call_command(req.clone(), Duration::from_secs(5))
            .unwrap();
        assert!(!resp.get_header().has_error(), "{:?}", resp);
        assert_eq!(resp.get_responses()[0].get_get().get_value(), b"v");
    }
}

#[test]
#[ignore = "need to cherry pick https://github.com/tikv/tikv/pull/11063"]
fn test_server_pd_transfer_leader_multi_target() {
    let mut cluster = new_node_cluster(0, 3);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    let mut region = pd_client.get_region(b"k").unwrap();

    cluster.must_put(b"k1", b"v1");
    must_get_equal(&cluster.get_engine(3), region.id, b"k1", b"v1");
    cluster.add_send_filter(IsolationFilterFactory::new(3));
    cluster.must_put(b"k2", b"v2");
    // append index of the cluster will finally be 2, 2, 1
    must_get_equal(&cluster.get_engine(1), region.id, b"k2", b"v2");
    must_get_equal(&cluster.get_engine(2), region.id, b"k2", b"v2");
    must_get_none(&cluster.get_engine(3), region.id, b"k2");

    // select multi target leaders to transfer
    // set `peer` to 3, make sure the new leader comes from `peers`
    pd_client.transfer_leader(
        region.get_id(),
        new_peer(3, 3),
        vec![new_peer(2, 2), new_peer(3, 3)],
    );

    for _ in 0..100 {
        // reset leader and wait transfer successfully.
        cluster.reset_leader_of_region(1);

        sleep_ms(20);

        if let Some(leader) = cluster.leader_of_region(1) {
            if leader.get_id() == 2 {
                break;
            }
        }
    }

    // Give some time for leader to commit the first entry
    // todo: It shouldn't need this, but for now and for v2, without it, the test is
    // not stable.
    thread::sleep(Duration::from_millis(100));

    // call command on this leader directly, must successfully.
    let mut req = new_request(
        region.get_id(),
        region.take_region_epoch(),
        vec![new_get_cmd(b"k1")],
        false,
    );
    let leader = cluster.leader_of_region(1).unwrap();
    assert_eq!(leader, new_peer(2, 2), "leader {:?}", leader);
    req.mut_header()
        .set_peer(new_peer(leader.store_id, leader.id));
    let resp = cluster.call_command(req, Duration::from_secs(5)).unwrap();
    assert!(!resp.get_header().has_error(), "{:?}", resp);
    assert_eq!(resp.get_responses()[0].get_get().get_value(), b"v1");
}

#[test]
fn test_leader_cache_transfer_serves_first_reads_from_received_blocks() {
    use api_version::ApiV2;
    use kvproto::kvrpcpb::GetRequest;
    use rand::{RngCore, SeedableRng, rngs::StdRng};
    use test_cloud_server::{
        MajorCompactionTarget, ServerClusterBuilder, alloc_node_id_vec, must_wait,
    };
    use test_pd_client::PdWrapper;
    use tikv_util::config::ReadableSize;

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

    let (_certs, tls) = test_cloud_server::util::loopback_tls_config();
    let pd = PdWrapper::new_test(0, &tls, None);
    let cluster = ServerClusterBuilder::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.security.ca_path = tls.ca_path.clone();
        cfg.security.cert_path = tls.cert_path.clone();
        cfg.security.key_path = tls.key_path.clone();
        cfg.kvengine.leader_transfer_cache_concurrency = 1;
        cfg.kvengine.value_cache_capacity = 0.into();
        cfg.rocksdb.writecf.block_size = ReadableSize(1024);
        cfg.rocksdb.writecf.target_file_size_base = ReadableSize::kb(2);
    })
    .pd(pd)
    .build_ext();
    let mut client = cluster.new_client();
    client.split_keyspace(42);
    client.put_kv(0..64, key, value);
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
    let peers = cluster
        .get_pd_client()
        .get_region(&tikv_util::codec::bytes::encode_bytes(&key(0)))
        .unwrap()
        .peers;
    let targets: Vec<_> = peers
        .iter()
        .filter(|p| p.id != source.id)
        .cloned()
        .collect();
    let engine = |store| cluster.get_kvengine(cluster.get_server_node_id(store).unwrap());
    for peer in &peers {
        let kv = engine(peer.store_id);
        assert!(kv.cache_transfer.enabled());
        must_wait(
            || kv.get_shard_stat(region).is_major_compacted(),
            30,
            || "waiting for replicated SSTs".to_owned(),
        );
    }

    // Warm only the current leader, then measure each successor's first Get for
    // every key.
    let read = |store| {
        let mut client = cluster.new_client();
        let kv = client.get_kv_client(store);
        let mut misses = 0;
        for i in 0..64 {
            let mut req = GetRequest::default();
            let ctx = client.new_rpc_ctx(region, &key(i)).unwrap();
            assert_eq!(ctx.get_peer().store_id, store);
            req.set_context(ctx);
            req.set_key(key(i));
            req.set_version(u64::MAX);
            let resp = kv.kv_get(&req).unwrap();
            assert!(!resp.has_region_error(), "{:?}", resp.get_region_error());
            assert_eq!(resp.get_value(), value(i));
            let details = resp.get_exec_details_v2().get_ru_v2();
            assert_eq!(details.get_storage_processed_keys_get(), 1);
            misses += details.get_kv_engine_cache_miss();
        }
        misses
    };
    read(source.store_id);
    let published = || {
        ["filter", "index", "data"].map(|kind| {
            let metric = kvengine::metrics::LEADER_CACHE_PUBLISHED_SIZE.with_label_values(&[kind]);
            (metric.get_sample_count(), metric.get_sample_sum() as u64)
        })
    };
    let batch = &*kvengine::metrics::LEADER_CACHE_BATCH_TABLES;
    let before = published();
    let (prior_calls, prior_groups) = (batch.get_sample_count(), batch.get_sample_sum() as u64);
    cluster.transfer_leader(region, targets[0].clone());
    let after = published();
    let delta =
        std::array::from_fn::<_, 3, _>(|i| (after[i].0 - before[i].0, after[i].1 - before[i].1));
    assert!(delta.iter().all(|&(items, bytes)| items > 0 && bytes > 0));
    let calls = batch.get_sample_count() - prior_calls;
    let groups = batch.get_sample_sum() as u64 - prior_groups;
    assert!(
        groups > calls,
        "expected multi-SST batches, got {} groups in {} responses",
        groups,
        calls
    );
    let warm_misses = read(targets[0].store_id);
    assert_eq!(warm_misses, 0);

    // Exhaust receiver admission on the third Store. The same handoff completes
    // cold.
    let cold = engine(targets[1].store_id);
    let _busy = cold.cache_transfer.try_receive().unwrap();
    cluster.transfer_leader(region, targets[1].clone());
    let cold_misses = read(targets[1].store_id);
    assert!(cold_misses > 0);
    println!(
        "leader cache: filter/index/data (entries, bytes)={delta:?}, {groups} SST groups in {calls} responses, warm_misses={warm_misses}, cold_misses={cold_misses}"
    );
}
