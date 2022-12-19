// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use rand::Rng;
use slog_global::info;
use test_cloud_server::ServerCluster;
use tikv_util::config::ReadableSize;

#[test]
fn test_trim_over_bound() {
    let fp = "before_engine_trigger_compact";
    test_util::init_log_for_test();
    let node_ids = vec![1, 2, 3];
    let mut cluster = ServerCluster::new(node_ids.clone(), |_, conf| {
        // Set small memtable size to make data reach SSTables.
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    client.put_kv(0..100, i_to_key, random_val);

    // disable compaction to make shards over bound after split.
    fail::cfg(fp, "return").unwrap();
    let split_key = i_to_key(50);
    client.split(&split_key);
    cluster.wait_pd_region_count(2);

    let engine0 = cluster.get_kvengine(node_ids[0]);
    let all_shard_stats = engine0.get_all_shard_stats();
    info!("test_trim_over_bound, engine0: {:?}", all_shard_stats);
    assert_eq!(all_shard_stats[0].smallest.as_ref().unwrap(), &i_to_key(0));
    assert_eq!(all_shard_stats[0].biggest.as_ref().unwrap(), &i_to_key(99));
    assert_eq!(all_shard_stats[1].smallest.as_ref().unwrap(), &i_to_key(0));
    assert_eq!(all_shard_stats[1].biggest.as_ref().unwrap(), &i_to_key(99));

    // enable compaction for trim_over_bound.
    fail::cfg(fp, "off").unwrap();
    client.merge(&i_to_key(0), &i_to_key(100));
    cluster.wait_pd_region_count(1);
    client.verify_data_with_ref_store();

    fail::remove(fp);
    cluster.stop();
}

fn i_to_key(i: usize) -> Vec<u8> {
    format!("key_{:03}", i).into_bytes()
}

const RANDOM_VALUE_SIZE: usize = 1024;

fn random_val(_: usize) -> Vec<u8> {
    let mut bytes = [0u8; RANDOM_VALUE_SIZE];
    rand::thread_rng().fill(&mut bytes);
    bytes.to_vec()
}
