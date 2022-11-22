// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{thread, time::Duration};

use rfstore::WRITE_CF;
use test_cloud_server::ServerCluster;
use tikv_util::config::ReadableSize;

use super::*;
use crate::alloc_node_id;

#[test]
fn test_shard_stats() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        conf.rocksdb.writecf.max_write_buffer_number = 1;
    });
    let mut client = cluster.new_client();
    let engine = cluster.get_kvengine(node_id);

    for i in 0..=10 {
        if i > 0 {
            client.put_kv((i - 1) * 100..i * 100, i_to_key, i_to_val);
        }

        // Wait for memtable flushing. As we do NOT calculate kv size in memtable.
        let mut all_shard_stats = vec![];
        let mut mem_table_size: u64 = u64::MAX;
        for _ in 0..30 {
            all_shard_stats = engine.get_all_shard_stats();
            mem_table_size = all_shard_stats
                .iter()
                .map(|stats| stats.mem_table_size)
                .sum();
            if mem_table_size == 0 {
                break;
            }
            thread::sleep(Duration::from_millis(200));
        }
        assert_eq!(mem_table_size, 0, "stats_vec: {:?}", all_shard_stats);
        if i == 10 {
            // Verify we cover levels lower than l0.
            // The logics for l0 are different with other levels.
            let kv_size_lower_than_0: u64 = all_shard_stats
                .iter()
                .map(|stats| -> u64 {
                    stats.cfs[WRITE_CF]
                        .levels
                        .iter()
                        .map(|lv_stats| lv_stats.kv_size)
                        .sum()
                })
                .sum();
            assert!(kv_size_lower_than_0 > 0, "{:?}", all_shard_stats);
        }

        let expect_kv_size = (i * 100 * (KEY_SIZE + VAL_SIZE)) as u64;

        let total_kv_size: u64 = all_shard_stats.iter().map(|stats| stats.kv_size).sum();
        assert_eq!(total_kv_size, expect_kv_size, "{:?}", all_shard_stats);

        let engine_stats = kvengine::Engine::get_engine_stats(all_shard_stats);
        assert_eq!(engine_stats.kv_size, expect_kv_size, "{:?}", engine_stats);

        let estimated_kv_size: u64 = engine
            .get_all_shard_id_vers()
            .into_iter()
            .map(|id_ver| engine.get_shard(id_ver.id))
            .map(|shard| {
                let shard = shard.unwrap();
                shard.refresh_states();
                shard.get_estimated_kv_size()
            })
            .sum();
        assert_eq!(estimated_kv_size, total_kv_size);
    }

    cluster.stop();
}
