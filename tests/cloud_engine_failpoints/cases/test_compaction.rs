// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{thread, time::Duration};

use kvengine::metrics::ENGINE_COMPACTION_RESULT_COUNTER;
use test_cloud_server::{ServerCluster, must_wait};
use tikv_util::config::{ReadableDuration, ReadableSize};

use super::{i_to_key, i_to_val};
use crate::cases::alloc_node_id;

#[test]
fn test_retry_failed_flush() {
    test_util::init_log_for_test();

    for flush_fp in [
        "kvengine_flush_normal",
        "rfstore::util::alloc_id_async_timeout",
    ] {
        let node_id = alloc_node_id();
        let mut cluster = ServerCluster::new(vec![node_id], |_, cfg| {
            cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(16);
        });

        let mut client = cluster.new_client();
        let region_id = client.get_region_id(&[]);
        fail::cfg(flush_fp, "return").unwrap();
        client.put_kv(0..100, i_to_key, i_to_val);
        client.put_kv(100..200, i_to_key, i_to_val);
        thread::sleep(Duration::from_secs(1));
        assert_eq!(
            cluster
                .get_kvengine(node_id)
                .get_shard_stat(region_id)
                .l0_table_count,
            0
        );
        fail::remove(flush_fp);
        must_wait(
            || {
                cluster
                    .get_kvengine(node_id)
                    .get_shard_stat(region_id)
                    .l0_table_count
                    > 0
            },
            3,
            || "failed to flush memtables in time".to_string(),
        );
        cluster.stop();
    }
}

#[test]
fn test_resume_failed_compaction() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(4);
        cfg.raft_store.peer_long_check_interval = ReadableDuration::millis(500);
    });
    let compact_fp = "kvengine_compact";
    fail::cfg(compact_fp, "return").unwrap();
    let mut client = cluster.new_client();
    let region_id = client.get_region_id(&[]);
    for i in 0..10 {
        client.put_kv(i * 100..(i + 1) * 100, i_to_key, i_to_val);
    }
    let kv = cluster.get_kvengine(node_id);
    let stats = kv.get_shard_stat(region_id);
    assert!(stats.compaction_score > 1.0);
    fail::remove(compact_fp);
    must_wait(
        || kv.get_shard_stat(region_id).compaction_score == 0.0,
        10,
        || "failed to resume compaction in time".to_string(),
    );
    cluster.stop();
}

#[test]
fn test_compaction_checksum_error_and_worker_continue() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(4);
        cfg.raft_store.peer_long_check_interval = ReadableDuration::millis(500);
    });
    let mut client = cluster.new_client();
    let region_id = client.get_region_id(&[]);
    let kv = cluster.get_kvengine(node_id);

    let checksum_error_fp = "kvengine_sstable_iterator_inject_checksum_error";
    let not_retryable_before = ENGINE_COMPACTION_RESULT_COUNTER
        .with_label_values(&["not_retryable"])
        .get();

    fail::cfg(checksum_error_fp, "1*return").unwrap();

    // Trigger the first compaction request; it should fail with a checksum error.
    for i in 0..10 {
        client.put_kv(i * 100..(i + 1) * 100, i_to_key, i_to_val);
    }
    must_wait(
        || {
            ENGINE_COMPACTION_RESULT_COUNTER
                .with_label_values(&["not_retryable"])
                .get()
                > not_retryable_before
        },
        10,
        || "failed to observe not_retryable compaction result in time".to_string(),
    );

    // Keep generating work and verify compaction still makes progress afterwards.
    for i in 10..20 {
        client.put_kv(i * 100..(i + 1) * 100, i_to_key, i_to_val);
    }
    must_wait(
        || kv.get_shard_stat(region_id).compaction_score == 0.0,
        15,
        || "compaction worker did not continue processing later requests".to_string(),
    );

    fail::remove(checksum_error_fp);
    cluster.stop();
}
