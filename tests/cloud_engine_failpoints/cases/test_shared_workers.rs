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

use std::{
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use futures::{SinkExt, StreamExt, executor::block_on};
use grpcio::{ChannelBuilder, EnvBuilder, WriteFlags};
use kvengine::table::sstable::BlockCacheType;
use kvproto::{
    coprocessor,
    kvrpcpb::{BatchGetRequest, GetRequest, ScanRequest},
    tikvpb::{BatchCommandsRequest, BatchCommandsRequestRequest, TikvClient},
};
use protobuf::Message;
use rfstore::RaftStoreRouter;
use test_cloud_server::{ServerCluster, alloc_node_id, try_wait};
use tikv::coprocessor::REQ_TYPE_CHECKSUM;
use tikv_util::{PANIC_REGION_FILE_PREFIX, config::ReadableSize, poll_watch::Work};
use tipb::{ChecksumRequest, ChecksumResponse};
use tracker::GLOBAL_TRACKERS;

use crate::cases::FailpointGuard;

fn key(i: usize) -> Vec<u8> {
    format!("x123key_{:03}", i).into_bytes()
}

fn value(i: usize) -> Vec<u8> {
    format!("value_{:03}", i).into_bytes()
}

fn trackers() -> usize {
    let mut count = 0;
    GLOBAL_TRACKERS.for_each(|_| count += 1);
    count
}

fn running_workers() -> i64 {
    prometheus::gather()
        .iter()
        .filter(|family| family.get_name() == "tikv_shared_worker_count")
        .flat_map(|family| family.get_metric())
        .map(|metric| metric.get_gauge().get_value() as i64)
        .sum()
}

/// How many reads of local files a thread of the store waited for in a read.
fn blocked_reads() -> u64 {
    prometheus::gather()
        .iter()
        .filter(|family| family.get_name() == "tikv_shared_worker_blocked_duration_seconds")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            let has = |value| metric.get_label().iter().any(|l| l.get_value() == value);
            has(Work::Read.name()) && has("local_read")
        })
        .map(|metric| metric.get_histogram().get_sample_count())
        .sum()
}

/// Reads left their thread this often because a file was not in memory.
fn misses() -> u64 {
    kvengine::metrics::ENGINE_DEFERRED_READ_MISSES
        .with_label_values(&["not_in_memory"])
        .get()
}

/// No kind of read keeps a shared worker while the disk works.
#[test]
fn test_no_read_waits_for_the_disk() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.server.shared_worker_count = 2;
        conf.kvengine.block_cache_type = BlockCacheType::None;
    });
    let mut client = cluster.new_client();
    client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
    client.put_kv(0..100, key, value);
    let region_id = client.get_region_id(&key(0));
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(20)));
    let ctx = client.new_rpc_ctx(region_id, &key(0)).unwrap();
    let version = client.get_ts().into_inner();
    let channel = ChannelBuilder::new(Arc::new(EnvBuilder::new().cq_count(1).build()))
        .connect(&cluster.get_node_config(node_id).server.addr);
    let tikv = TikvClient::new(channel);
    let get = |i| {
        let mut req = GetRequest::default();
        req.set_context(ctx.clone());
        req.set_key(key(i));
        req.set_version(version);
        req
    };

    let get_one = || assert_eq!(tikv.kv_get(&get(7)).unwrap().get_value(), value(7));
    // The store keeps values that point reads found, so each kind has its keys.
    let batch_get = || {
        let mut req = BatchGetRequest::default();
        req.set_context(ctx.clone());
        req.set_keys((0..50).map(key).collect::<Vec<_>>().into());
        req.set_version(version);
        assert_eq!(tikv.kv_batch_get(&req).unwrap().get_pairs().len(), 50);
    };
    // The store reads the gets of one message together.
    let get_together = || {
        let (mut sender, mut receiver) = tikv.batch_commands().unwrap();
        let mut batch = BatchCommandsRequest::default();
        for i in 50..100 {
            let mut req = BatchCommandsRequestRequest::default();
            req.set_get(get(i));
            batch.mut_requests().push(req);
            batch.mut_request_ids().push(i as u64);
        }
        block_on(sender.send((batch, WriteFlags::default()))).unwrap();
        let mut answered = 0;
        while answered < 50 {
            let resp = block_on(receiver.next()).unwrap().unwrap();
            for (id, resp) in resp.get_request_ids().iter().zip(resp.get_responses()) {
                assert_eq!(resp.get_get().get_value(), value(*id as usize));
                answered += 1;
            }
        }
    };
    let scan = || {
        let mut req = ScanRequest::default();
        req.set_context(ctx.clone());
        req.set_start_key(key(0));
        req.set_end_key(key(100));
        req.set_limit(1000);
        req.set_version(version);
        assert_eq!(tikv.kv_scan(&req).unwrap().get_pairs().len(), 100);
    };
    let checksum = || {
        let mut range = coprocessor::KeyRange::default();
        range.set_start(key(0));
        range.set_end(key(100));
        let mut req = coprocessor::Request::default();
        req.set_context(ctx.clone());
        req.set_tp(REQ_TYPE_CHECKSUM);
        req.set_start_ts(version);
        req.set_data(ChecksumRequest::default().write_to_bytes().unwrap());
        req.set_ranges(vec![range].into());
        let resp = tikv.coprocessor(&req).unwrap();
        let mut sum = ChecksumResponse::default();
        sum.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(sum.get_total_kvs(), 100, "{:?}", resp);
    };

    let _guard = FailpointGuard::new().cfg("local_file_page_cache_miss", "return");
    let reads: [(&str, &dyn Fn()); 5] = [
        ("get", &get_one),
        ("batch get", &batch_get),
        ("gets in one message", &get_together),
        ("scan", &scan),
        ("coprocessor", &checksum),
    ];
    let counts = reads.map(|(kind, read)| {
        let before = (misses(), blocked_reads());
        read();
        (kind, misses() - before.0, blocked_reads() - before.1)
    });
    for (kind, misses, blocked) in counts {
        assert!(misses > 0 && blocked == 0, "{} {:?}", kind, counts);
    }
    cluster.stop();
}

/// A read whose client gives up must not keep its tracker. The store has a
/// fixed number of them.
#[test]
fn test_cancelled_reads_return_their_trackers() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.server.shared_worker_count = 2;
    });
    let mut client = cluster.new_client();
    client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
    client.put_kv(0..100, key, value);
    let region_id = client.get_region_id(&key(0));
    let ctx = client.new_rpc_ctx(region_id, &key(0)).unwrap();
    let version = client.get_ts().into_inner();
    let channel = ChannelBuilder::new(Arc::new(EnvBuilder::new().cq_count(1).build()))
        .connect(&cluster.get_node_config(node_id).server.addr);
    let tikv = TikvClient::new(channel);
    let mut get = GetRequest::default();
    get.set_context(ctx.clone());
    get.set_key(key(1));
    get.set_version(version);
    let mut batch_get = BatchGetRequest::default();
    batch_get.set_context(ctx);
    batch_get.set_keys((0..100).map(key).collect::<Vec<_>>().into());
    batch_get.set_version(version);
    assert_eq!(tikv.kv_get(&get).unwrap().get_value(), value(1));
    assert_eq!(
        tikv.kv_batch_get(&batch_get).unwrap().get_pairs().len(),
        100
    );

    let before = trackers();
    for _ in 0..20 {
        // Dropping a call cancels it, some of them halfway.
        let gets: Vec<_> = (0..50).map(|_| tikv.kv_get_async(&get).unwrap()).collect();
        let batch_gets: Vec<_> = (0..50)
            .map(|_| tikv.kv_batch_get_async(&batch_get).unwrap())
            .collect();
        std::thread::sleep(Duration::from_millis(1));
        drop((gets, batch_gets));
        // They arrive after all calls before them.
        assert_eq!(tikv.kv_get(&get).unwrap().get_value(), value(1));
    }
    let returned = try_wait(|| trackers() <= before, 10);
    assert!(returned, "{} trackers before, {} after", before, trackers());
    cluster.stop();
}

/// A panic while a shared worker handles a region leaves the file that names
/// the region, as on the Raft store's own threads.
#[test]
fn test_panic_names_the_region() {
    const DATA_DIR: &str = "TIKV_TEST_SHARED_WORKER_PANIC_DIR";
    if let Ok(dir) = std::env::var(DATA_DIR) {
        test_util::init_log_for_test();
        let cluster = ServerCluster::new(vec![alloc_node_id()], |_, conf| {
            conf.server.shared_worker_count = 2;
        });
        let mut client = cluster.new_client();
        client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
        client.put_kv(0..100, key, value);
        let region = client.get_region_id(&key(0)).to_string();
        std::fs::write(std::path::Path::new(&dir).join("region"), region).unwrap();
        tikv_util::set_panic_hook(false, &dir);
        let _guard = FailpointGuard::new().cfg("raft_propose_pause", "panic");
        client.put_kv(0..100, key, value);
        unreachable!("the store should end the process");
    }

    let dir = tempfile::tempdir().unwrap();
    let begin = Instant::now();
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "--nocapture"])
        .arg("cases::test_shared_workers::test_panic_names_the_region")
        .env(DATA_DIR, dir.path())
        .output()
        .unwrap();
    let log = String::from_utf8_lossy(&output.stdout) + String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    let region = std::fs::read_to_string(dir.path().join("region")).unwrap();
    let file = dir
        .path()
        .join(format!("{PANIC_REGION_FILE_PREFIX}{region}"));
    assert!(file.exists(), "after {:?}:\n{}", begin.elapsed(), log);
    let on_shared_worker = log.lines().any(|line| {
        line.contains(&format!("current_region: {region}")) && line.contains("goroutine-worker")
    });
    assert!(on_shared_worker, "{}", log);
}

/// A store that stopped is freed.
#[test]
fn test_stopped_stores_are_freed() {
    test_util::init_log_for_test();
    for workers in [0, 2] {
        let node_id = alloc_node_id();
        let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
            conf.server.shared_worker_count = workers;
        });
        let mut client = cluster.new_client();
        client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
        client.put_kv(0..100, key, value);
        // The routers of the store share it.
        let router = cluster.get_raft_router(node_id);
        let lodging = Arc::downgrade(&router.lodging().unwrap());
        drop(router);
        cluster.stop();
        // The receiver of PD's orders keeps one until PD ends the stream, and a
        // shared worker the last one it used until it works for another store.
        assert!(
            try_wait(|| lodging.strong_count() <= 1 + workers, 10),
            "{} workers: {} routers are left",
            workers,
            lodging.strong_count()
        );
    }
}

/// Only gRPC keeps to a limit on its memory, so the store then runs no shared
/// workers, and says so.
#[test]
fn test_memory_quota_leaves_shared_workers_off() {
    test_util::init_log_for_test();
    for (quota, workers) in [(None, 2), (Some(ReadableSize::gb(32)), 0)] {
        let mut cluster = ServerCluster::new(vec![alloc_node_id()], |_, conf| {
            conf.server.shared_worker_count = 2;
            if let Some(quota) = quota {
                conf.server.grpc_memory_pool_quota = quota;
            }
            conf.validate().unwrap();
        });
        let mut client = cluster.new_client();
        client.split_keyspace(ApiV2::get_u32_keyspace_id_by_key(b"x123").unwrap_or_default());
        client.put_kv(0..100, key, value);
        assert_eq!(client.verify_data_with_ref_store(), (100, 0));
        assert_eq!(running_workers(), workers);
        cluster.stop();
        assert_eq!(running_workers(), 0);
    }
}
