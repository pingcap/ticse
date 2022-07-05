// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fs, time::Duration};

use collections::HashSet;
use kvengine::{new_tmp_filename, table::sstable::new_filename};
use kvproto::raft_cmdpb::{RaftCmdRequest, RaftRequestHeader};
use rfstore::store::rlog::*;
use test_cloud_server::ServerCluster;
use tikv_util::config::{ReadableDuration, ReadableSize};

use crate::alloc_node_id;

#[test]
fn test_local_file_gc() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(100);
        cfg.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(50);
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::secs(1);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(300);
    });
    let kv = cluster.get_kvengine(node_id);
    let new_file_id = cluster.get_ts().into_inner();
    let new_file_path = new_filename(new_file_id, kv.opts.local_dir.as_path());
    fs::write(&new_file_path, "abc").unwrap();
    let new_tmp_file_path = kv.opts.local_dir.join(new_tmp_filename(new_file_id, 1));
    fs::write(&new_tmp_file_path, "def").unwrap();
    cluster.put_kv(0..1000, gen_key, gen_val);
    cluster.split(&gen_key(500));
    let shard_ids = kv.get_all_shard_id_vers();
    assert_eq!(shard_ids.len(), 2);
    let mut all_files = HashSet::default();
    for _ in 0..10 {
        for shard_id in &shard_ids {
            let snap = kv.get_snap_access(shard_id.id).unwrap();
            all_files.extend(snap.get_all_files());
        }
        if !all_files.is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    assert!(!all_files.is_empty());
    for &file_id in &all_files {
        let file_path = new_filename(file_id, kv.opts.local_dir.as_path());
        assert!(file_path.exists());
    }
    for _ in 0..10 {
        if !new_file_path.exists() {
            break;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    assert!(!new_file_path.exists());
    assert!(!new_tmp_file_path.exists());
    cluster.stop();
}

fn gen_key(i: usize) -> Vec<u8> {
    format!("key_{:08}", i).into_bytes()
}

fn gen_val(i: usize) -> Vec<u8> {
    format!("val_{:08}", i).into_bytes()
}

#[test]
fn test_raft_log_gc() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(100);
        cfg.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(50);
        cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(300);
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(16);
    });

    let region_id = cluster.get_region_id(&[]);
    let before_stat = cluster
        .get_rfengine(node_id)
        .get_truncated_state(region_id)
        .unwrap();

    for i in 0..100 {
        cluster.put_kv(i * 10..(i + 1) * 10, gen_key, gen_val);
    }
    let engine = cluster.get_kvengine(node_id);
    let shard_stat = engine.get_shard_stat(region_id);
    assert!(shard_stat.mem_table_count + shard_stat.l0_table_count > 1);
    assert!(shard_stat.mem_table_size > 0);

    // wait for raftlog truncate
    let wait_truncated = || {
        for _ in 0..10 {
            let curr_stat = cluster
                .get_rfengine(node_id)
                .get_truncated_state(region_id)
                .unwrap();
            if curr_stat.0 > before_stat.0 {
                break;
            }
            std::thread::sleep(Duration::from_secs(1));
        }
    };
    wait_truncated();
    let curr_stat = cluster
        .get_rfengine(node_id)
        .get_truncated_state(region_id)
        .unwrap();
    assert!(curr_stat.0 > before_stat.0);

    // trigger flushing memtable
    let ctx = cluster.new_rpc_context(&[]);
    let mut req = RaftCmdRequest::default();
    let mut header = RaftRequestHeader::default();
    header.set_region_id(ctx.get_region_id());
    header.set_peer(ctx.get_peer().clone());
    header.set_region_epoch(ctx.get_region_epoch().clone());
    let rfengine = cluster.get_rfengine(node_id);
    header.set_term(rfengine.get_truncated_state(region_id).unwrap().1);
    req.set_header(header);
    let mut custom_builder = CustomBuilder::new();
    custom_builder.set_switch_mem_table(shard_stat.mem_table_size);
    req.set_custom_request(custom_builder.build());
    cluster.send_raft_command(node_id, req);
    // wait for memtable flush
    for _ in 0..10 {
        let stat = engine.get_shard_stat(region_id);
        if stat.mem_table_size == 0 && stat.mem_table_count == 1 {
            break;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    let curr_shard_stat = engine.get_shard_stat(region_id);
    assert!(
        curr_shard_stat.mem_table_size == 0
            && curr_shard_stat.mem_table_count == 1
            && curr_shard_stat.write_sequence > shard_stat.write_sequence,
        "old: {:?}, new: {:?}",
        shard_stat,
        curr_shard_stat
    );

    // wait for raftlog truncate
    for _ in 0..10 {
        // Flushing memtable will propose a ChangeSet request which won't write data to memtable,
        // so it can't trigger memtable flush. We shoud be able to truncate these logs.
        if cluster
            .get_rfengine(node_id)
            .get_region_stats(region_id)
            .truncated_idx
            >= curr_shard_stat.write_sequence
        {
            break;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    let truncated_stat = cluster
        .get_rfengine(node_id)
        .get_truncated_state(region_id)
        .unwrap();
    assert!(truncated_stat.0 >= curr_shard_stat.write_sequence);

    cluster.stop();
}
