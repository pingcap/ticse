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

use std::{fs, path::Path, time::Duration};

use kvengine::table::tiny_meta::{MetaPackReader, TinyMeta};
use test_cloud_server::{MajorCompactionTarget, ServerCluster, must_wait};

use crate::{alloc_node_id, generate_keyspace_key};

#[test]
fn test_meta_pack_reuses_metadata_on_server_restart() {
    let node = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node], |_, conf| {
        conf.kvengine.meta_pack.enabled = true;
    });
    let path = Path::new(&cluster.get_node_config(node).storage.data_dir).join("metas.pack");
    let key = generate_keyspace_key(42);
    let mut client = cluster.new_client();
    client.split_keyspace(42);
    client.put_kv(0..10, &key, |_| b"value".to_vec());
    let region = client.get_region_id(&key(0));

    // Populate the cache with non-L0 SSTs through the normal server apply path.
    cluster.flush_memtable(region).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region, Duration::from_secs(30)));
    cluster.request_major_compaction(
        MajorCompactionTarget::Region(region),
        false,
        Duration::from_secs(30),
    );
    must_wait(
        || {
            cluster
                .get_kvengine(node)
                .get_shard_stat(region)
                .is_major_compacted()
        },
        30,
        || "major compaction did not finish".to_owned(),
    );
    let (files, _) = cluster
        .get_kvengine(node)
        .get_shard(region)
        .unwrap()
        .get_local_sst_files();
    assert!(!files.is_empty());
    cluster.stop_node(node);
    let reader = MetaPackReader::open(&path, false).unwrap();
    for &file_id in &files {
        assert!(reader.get(file_id).is_some(), "missing SST {}", file_id);
    }
    let cached = fs::read(&path).unwrap();

    // Cache hits must avoid enqueueing duplicate metadata during recovery.
    cluster.restart_node(node, Duration::ZERO, false, |_, _| {});
    let mut client = cluster.new_client();
    for i in 0..10 {
        assert_eq!(
            client.get_key_version(&key(i), u64::MAX).unwrap(),
            Some(b"value".to_vec())
        );
    }
    cluster.stop_node(node);
    let restarted = fs::read(path).unwrap();
    assert!(restarted.starts_with(&cached));
    // Background compaction may add new SSTs; recovery must not repack old ones.
    let mut appended = &restarted[cached.len()..];
    while !appended.is_empty() {
        let meta = TinyMeta::unmarshal(&mut appended).unwrap();
        assert!(!files.contains(&meta.file_id));
    }
    cluster.stop();
}

#[test]
fn test_meta_pack_disabled_or_unavailable_allows_server_startup() {
    let node = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node], |_, _| {});
    assert!(!cluster.get_node_config(node).kvengine.meta_pack.enabled);
    let path = Path::new(&cluster.get_node_config(node).storage.data_dir).join("metas.pack");
    assert!(!path.exists());
    cluster.stop_node(node);

    // An unsafe cache path must be left untouched while the server starts normally.
    fs::create_dir(&path).unwrap();
    cluster.restart_node(node, Duration::ZERO, false, |_, conf| {
        conf.kvengine.meta_pack.enabled = true;
    });
    let key = generate_keyspace_key(42);
    let mut client = cluster.new_client();
    client.split_keyspace(42);
    client.put_kv(0..1, &key, |_| b"value".to_vec());
    assert_eq!(
        client.get_key_version(&key(0), u64::MAX).unwrap(),
        Some(b"value".to_vec())
    );
    assert!(path.is_dir());
    cluster.stop();
}
