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
use kvengine::cache_warmup::CacheWarmupManifest;
use test_cloud_server::{MajorCompactionTarget, ServerCluster, must_wait};
use tikv_util::config::ReadableSize;

pub fn key(i: usize) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(42);
    key.extend_from_slice(format!("key{i:06}").as_bytes());
    key
}

pub fn setup(
    nodes: Vec<u16>,
    concurrency: usize,
) -> (ServerCluster, u16, u64, CacheWarmupManifest) {
    let replica_count = nodes.len();
    let cluster = ServerCluster::new(nodes, |_, conf| {
        conf.kvengine.cache_warmup_concurrency = concurrency;
        conf.rocksdb.writecf.block_size = ReadableSize(512);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize(512);
    });
    let mut client = cluster.new_client();
    client.split_keyspace(42);
    client.put_kv(0..64, key, |_| vec![42; 1024]);
    cluster.wait_region_replicated(&key(0), replica_count);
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
