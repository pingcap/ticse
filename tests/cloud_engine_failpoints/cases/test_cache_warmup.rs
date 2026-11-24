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
    thread,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use kvengine::cache_warmup::CacheWarmupManifest;
use test_cloud_server::{MajorCompactionTarget, ServerCluster, alloc_node_id_vec, must_wait};
use tikv_util::{config::ReadableSize, future::block_on_timeout};
use tokio::sync::oneshot::{Receiver, Sender};

use super::{FailpointGuard, cfg_notify_once};

fn wait_for_hit(rx: Receiver<Sender<()>>) -> Sender<()> {
    block_on_timeout(rx, Duration::from_secs(5))
        .expect("warmup did not hit failpoint")
        .unwrap()
}

fn wait_until_ready(engine: &kvengine::Engine) {
    must_wait(
        || engine.cache_warmup_ready(),
        5,
        || "transfer admission stayed closed".to_owned(),
    );
}

fn key(i: usize) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(42);
    key.extend_from_slice(format!("key{i:06}").as_bytes());
    key
}

fn setup(replicas: usize, concurrency: usize) -> (ServerCluster, u16, u64, CacheWarmupManifest) {
    let cluster = ServerCluster::new(alloc_node_id_vec(replicas), |_, conf| {
        conf.kvengine.cache_warmup_concurrency = concurrency;
        conf.rocksdb.writecf.block_size = ReadableSize(512);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize(512);
    });
    let mut client = cluster.new_client();
    client.split_keyspace(42);
    client.put_kv(0..64, key, |_| vec![42; 1024]);
    cluster.wait_region_replicated(&key(0), replicas);
    let region = client.get_region_id(&key(0));
    cluster.flush_memtable(region).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region, Duration::from_secs(30)));
    cluster.request_major_compaction(
        MajorCompactionTarget::Region(region),
        true,
        Duration::from_secs(30),
    );
    let leader = cluster.leader_of_region(region).unwrap();
    let node = cluster.get_server_node_id(leader.store_id).unwrap();
    must_wait(
        || {
            cluster
                .get_kvengine(node)
                .get_shard_stat(region)
                .is_major_compacted()
        },
        30,
        || "warmup fixture compaction did not finish".to_owned(),
    );
    for i in 0..64 {
        assert_eq!(
            client.get_key_version(&key(i), u64::MAX).unwrap(),
            Some(vec![42; 1024])
        );
    }
    let manifest = cluster.get_kvengine(node).capture_cache_warmup();
    assert!(manifest.capture.selected_blocks > 0);
    (cluster, node, region, manifest)
}

#[test]
fn test_cache_warmup_restart_and_automatic_leader_return() {
    let (mut cluster, node, region, manifest) = setup(3, 2);
    let target = cluster.leader_of_region(region).unwrap();
    let source = cluster.get_other_peer(region).unwrap();
    let path = cluster.get_kvengine(node).opts.local_dirs[0].join("cache-warmup.json");

    // Shutdown captures resident blocks; startup consumes and replays the file.
    cluster.transfer_leader(region, source.clone());
    cluster.stop_node(node);
    assert!(path.exists());
    cluster.start_node(node, |_, _| {});
    let engine = cluster.get_kvengine(node);
    wait_until_ready(&engine);
    assert!(!path.exists());
    let restored = engine.capture_cache_warmup();
    assert!(
        restored.capture.selected_cache_bytes * 10 >= manifest.capture.selected_cache_bytes * 9
    );

    // No explicit replay call is needed before returning traffic to this node.
    cluster.transfer_leader(region, target.clone());
    let mut client = cluster.new_client();
    assert_eq!(
        client.get_key_version(&key(0), u64::MAX).unwrap(),
        Some(vec![42; 1024])
    );
    // A damaged hint must not hold up restart or voluntary leader return.
    cluster.transfer_leader(region, source);
    cluster.stop_node(node);
    std::fs::write(&path, b"{").unwrap();
    cluster.start_node(node, |_, _| {});
    let engine = cluster.get_kvengine(node);
    wait_until_ready(&engine);
    cluster.transfer_leader(region, target);

    // An old startup hint must not remove the next shutdown's snapshot.
    cluster.stop_node(node);
    let (opened, _opened_guard) = cfg_notify_once("cache_warmup_hint_opened");
    let (publishing, _publishing_guard) = cfg_notify_once("cache_warmup_before_hint_publish");
    cluster.start_node(node, |_, _| {});
    let engine = cluster.get_kvengine(node);
    let release_reader = wait_for_hit(opened);
    thread::scope(|scope| {
        scope.spawn(move || {
            wait_for_hit(publishing).send(()).unwrap();
            thread::sleep(Duration::from_millis(100));
            release_reader.send(()).unwrap();
        });
        cluster.stop_node(node);
    });
    wait_until_ready(&engine);
    assert!(path.exists());
    cluster.stop();
}

#[test]
fn test_cache_warmup_startup_timeout_allows_leader_return_during_blocked_read() {
    let (mut cluster, node, region, _) = setup(3, 1);
    let target = cluster.leader_of_region(region).unwrap();
    let source = cluster.get_other_peer(region).unwrap();
    cluster.transfer_leader(region, source.clone());
    cluster.stop_node(node);

    // Hold the real startup worker in IO, with a shortened five-minute deadline.
    let _deadline = FailpointGuard::new().cfg("cache_warmup_startup_timeout", "return(3000)");
    let (entered, _guard) = cfg_notify_once("cache_warmup_before_read");
    cluster.start_node(node, |_, _| {});
    let resume = wait_for_hit(entered);
    let engine = cluster.get_kvengine(node);
    assert!(!engine.cache_warmup_ready());
    cluster
        .get_pd_client_ext()
        .transfer_leader(region, target.clone(), vec![]);
    thread::sleep(Duration::from_millis(100));
    assert_eq!(cluster.leader_of_region(region).unwrap(), source);

    // The current leader still serves writes; timeout releases transfers even
    // though the warmup read has not returned.
    let mut client = cluster.new_client();
    client.put_kv(64..65, key, |_| vec![42; 1024]);
    wait_until_ready(&engine);
    cluster.transfer_leader(region, target);
    assert_eq!(
        client.get_key_version(&key(64), u64::MAX).unwrap(),
        Some(vec![42; 1024])
    );
    // Shutdown also proceeds without joining the blocked startup worker.
    let stopped = Instant::now();
    cluster.stop_node(node);
    assert!(stopped.elapsed() < Duration::from_secs(5));
    resume.send(()).unwrap();
    cluster.stop();
}

#[test]
fn test_cache_warmup_other_worker_progresses_during_blocked_read() {
    let (mut cluster, node, _, manifest) = setup(1, 2);
    assert!(manifest.capture.selected_filters > 1);
    cluster.stop_node(node);
    let (entered, _guard) = cfg_notify_once("cache_warmup_before_read");
    cluster.start_node(node, |_, _| {});
    let resume = wait_for_hit(entered);
    let engine = cluster.get_kvengine(node);
    // Inspect the cache without issuing foreground reads that could fill it.
    must_wait(
        || engine.capture_cache_warmup().capture.selected_blocks > 0,
        5,
        || "other SSTs did not warm while one worker was blocked".to_owned(),
    );
    resume.send(()).unwrap();
    cluster.stop();
}
