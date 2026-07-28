// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use test_rfstore::{must_get_equal, new_node_cluster};
use tikv_util::config::ReadableSize;

#[test]
fn test_replicate_and_apply_entry_larger_than_legacy_memtable_limit() {
    test_util::init_log_for_test();
    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.raft_entry_max_size = ReadableSize::mb(32);
    cluster.run();

    let key = b"large-entry";
    let value = crate::random_value(20 * 1024 * 1024);
    cluster.must_put(key, &value);

    let region_id = cluster.get_region_id(key);
    for store_id in 1..=3 {
        must_get_equal(&cluster.get_engine(store_id), region_id, key, &value);
    }
}
