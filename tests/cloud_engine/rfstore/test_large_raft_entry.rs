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

use test_raftstore::find_peer;
use test_rfstore::{configure_for_snapshot, must_get_equal, new_node_cluster};
use tikv_util::config::ReadableSize;

#[test]
fn test_large_raft_entry_survives_snapshot_and_restart() {
    test_util::init_log_for_test();
    let mut cluster = new_node_cluster(0, 3);
    configure_for_snapshot(&mut cluster);
    cluster.cfg.kvengine.enable_crossbeam_memtable = true;
    cluster.cfg.raft_store.raft_entry_max_size = ReadableSize::mb(32);
    cluster.cfg.raft_store.raft_log_gc_size_limit = Some(ReadableSize(1));
    cluster.run();

    let key = b"large-entry";
    let value = crate::random_value(20 * 1024 * 1024);
    let region = cluster.get_region(key);
    let leader = find_peer(&region, 1).unwrap().clone();
    cluster.must_transfer_leader(region.id, leader.clone());

    // Keep one replica behind, then compact past the large entry so it must
    // catch up through a snapshot rather than raft log replication.
    cluster.stop_node(3);
    cluster.must_put(key, &value);
    for store_id in 1..=2 {
        must_get_equal(&cluster.get_engine(store_id), region.id, key, &value);
    }
    let large_entry_index = cluster
        .get_raft_engine(1)
        .get_peer_stats(leader.id)
        .last_idx;
    for index in 0u64..300 {
        cluster.must_put(b"log-gc-trigger", &index.to_le_bytes());
        if cluster
            .truncated_state(leader.id, 1)
            .is_some_and(|state| state.get_index() >= large_entry_index)
        {
            break;
        }
    }
    cluster.wait_log_truncated(leader.id, 1, large_entry_index);

    cluster.run_node(3).unwrap();
    must_get_equal(&cluster.get_engine(3), region.id, key, &value);

    // Verify the snapshot-restored value also survives full process recovery.
    for store_id in 1..=3 {
        cluster.stop_node(store_id);
    }
    for store_id in 1..=3 {
        cluster.run_node(store_id).unwrap();
    }
    for store_id in 1..=3 {
        must_get_equal(&cluster.get_engine(store_id), region.id, key, &value);
    }
}
