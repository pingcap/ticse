// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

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
        // Split region to test multiple shards. `split_max_keys` will be 600 (400x3/2).
        conf.coprocessor.region_split_keys = Some(400);
    });
    let mut client = cluster.new_client();
    let engine = cluster.get_kvengine(node_id);

    for i in 0..=10 {
        if i > 0 {
            client.put_kv((i - 1) * 100..i * 100, i_to_key, i_to_val);
        }

        if i > 6 {
            // Wait for split
            assert!(
                try_wait(|| engine.get_all_shard_id_vers().len() >= 2, 10),
                "not split as expected"
            );
        }

        // Wait for memtable flushing. As we do NOT calculate kv size in memtable.
        let empty_mem_table = try_wait(
            || {
                let mem_table_size: u64 = engine
                    .get_all_shard_stats()
                    .iter()
                    .map(|stats| stats.mem_table_size)
                    .sum();
                mem_table_size == 0
            },
            10,
        );
        let all_shard_stats = engine.get_all_shard_stats();
        assert!(
            empty_mem_table,
            "memtable is not empty. Shards: {:?}",
            all_shard_stats
        );
        if i == 10 {
            // Verify we cover levels lower than l0.
            // The logics for l0 are different with other levels.
            let kv_size_lower_l0: u64 = all_shard_stats
                .iter()
                .map(|stats| -> u64 {
                    stats.cfs[WRITE_CF]
                        .levels
                        .iter()
                        .map(|lv_stats| lv_stats.kv_size)
                        .sum()
                })
                .sum();
            assert!(
                kv_size_lower_l0 > 0,
                ">=l1 not covered. Shards: {:?}",
                all_shard_stats
            );
        }

        let expect_kv_size = (i * 100 * (KEY_SIZE + VAL_SIZE)) as u64;

        let total_kv_size: u64 = all_shard_stats.iter().map(|stats| stats.kv_size).sum();
        assert_eq!(
            total_kv_size, expect_kv_size,
            "kv_size wrong. Shards: {:?}",
            all_shard_stats
        );

        let engine_stats = kvengine::Engine::get_engine_stats(all_shard_stats);
        assert_eq!(
            engine_stats.kv_size, expect_kv_size,
            "engine.kv_size wrong. Engine: {:?}",
            engine_stats
        );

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
        assert_eq!(estimated_kv_size, total_kv_size, "estimated_kv_size wrong");
    }

    cluster.stop();
}
