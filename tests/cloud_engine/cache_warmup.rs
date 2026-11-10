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

use kvengine::cache_warmup::{CacheWarmupManifest, WarmupMode};
use test_cloud_server::alloc_node_id_vec;

#[path = "../cache_warmup_support/mod.rs"]
mod support;

#[test]
fn test_cache_warmup_restart_and_explicit_leader_return() {
    let (mut cluster, node, region, manifest) = support::setup(alloc_node_id_vec(3));
    let target = cluster.leader_of_region(region).unwrap();
    let source = cluster.get_other_peer(region).unwrap();
    let encoded = serde_json::to_vec(&manifest).unwrap();
    let mut reports = Vec::new();
    for mode in [WarmupMode::OsOnly, WarmupMode::QuickCache] {
        // Reopen the same files with a fresh cache while another peer serves.
        cluster.transfer_leader(region, source.clone());
        cluster.restart_node(node, Duration::ZERO, false, |_, _| {});
        let restored: CacheWarmupManifest = serde_json::from_slice(&encoded).unwrap();
        let report = cluster
            .get_kvengine(node)
            .replay_cache_warmup(restored, mode, support::budget())
            .unwrap();
        assert_eq!(report.failed_blocks, 0);
        assert_eq!(
            report.completed_blocks as usize,
            manifest.capture.selected_blocks
        );
        reports.push(report);

        // Verify actual leader return and readable data after replay.
        cluster.transfer_leader(region, target.clone());
        assert!(cluster.wait_leader(region, target.clone(), Duration::from_secs(10)));
        let mut client = cluster.new_client();
        for i in 0..64 {
            assert_eq!(
                client.get_key_version(&support::key(i), u64::MAX).unwrap(),
                Some(vec![42; 1024])
            );
        }
    }
    let [os, quick] = reports.as_slice() else {
        unreachable!()
    };
    assert_eq!(os.inserted_items, 0);
    assert!(quick.inserted_items > 0);
    assert_eq!(os.read_bytes, quick.read_bytes);
    assert_eq!(os.read_operations, quick.read_operations);
    cluster.stop();
}
