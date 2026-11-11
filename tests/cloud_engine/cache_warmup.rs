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

use kvengine::cache_warmup::CaptureLimits;
use test_cloud_server::{alloc_node_id_vec, must_wait};

#[path = "../cache_warmup_support/mod.rs"]
mod support;

#[test]
fn test_cache_warmup_restart_and_automatic_leader_return() {
    let (mut cluster, node, region, manifest) = support::setup(alloc_node_id_vec(3));
    let target = cluster.leader_of_region(region).unwrap();
    let source = cluster.get_other_peer(region).unwrap();
    let path = cluster.get_kvengine(node).opts.local_dirs[0].join("cache-warmup.json");

    // Shutdown captures resident blocks; startup consumes and replays the file.
    cluster.transfer_leader(region, source.clone());
    cluster.stop_node(node);
    assert!(path.exists());
    cluster.start_node(node, |_, _| {});
    let engine = cluster.get_kvengine(node);
    must_wait(
        || engine.cache_warmup_ready(),
        10,
        || "startup warmup did not finish".to_owned(),
    );
    assert!(!path.exists());
    let restored = engine
        .capture_cache_warmup(
            &[region],
            &CaptureLimits {
                shards: 1,
                tables: 128,
                index_entries: 4096,
                manifest_bytes: 1 << 20,
                timeout: Duration::from_secs(1),
            },
        )
        .unwrap();
    assert!(
        restored.capture.selected_cache_bytes * 10 >= manifest.capture.selected_cache_bytes * 9
    );

    // No explicit replay call is needed before returning traffic to this node.
    cluster.transfer_leader(region, target.clone());
    let mut client = cluster.new_client();
    for i in 0..64 {
        assert_eq!(
            client.get_key_version(&support::key(i), u64::MAX).unwrap(),
            Some(vec![42; 1024])
        );
    }
    // A damaged hint must not hold up restart or voluntary leader return.
    cluster.transfer_leader(region, source);
    cluster.stop_node(node);
    std::fs::write(&path, b"{").unwrap();
    cluster.start_node(node, |_, _| {});
    let engine = cluster.get_kvengine(node);
    must_wait(
        || engine.cache_warmup_ready(),
        5,
        || "invalid hint held admission".to_owned(),
    );
    cluster.transfer_leader(region, target);
    cluster.stop();
}
