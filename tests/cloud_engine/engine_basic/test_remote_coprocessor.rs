// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::{coprocessor as coppb};
use test_cloud_server::ServerCluster;

use super::*;
use crate::alloc_node_id;

#[test]
fn test_delegate_request_basic() {
    let key_size: usize = i_to_key(0).len();

    test_util::init_log_for_test();

    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.rocksdb.writecf.write_buffer_size = tikv_util::config::ReadableSize::kb(256);
    });
    let mut client = cluster.new_client();

    client.put_kv(0..100, i_to_key, i_to_val);

    let mut range = coppb::KeyRange::default();
    range.set_start(b"a".to_vec());
    range.set_end(b"z".to_vec());

    let ranges = vec![range];
    match client.get_memtable_snapshot(100, ranges) {
        Ok((memtable, snapshot, ctx)) => println!("{:?}, {:?}, {:?}", memtable, snapshot, ctx),
        Err(e)=> panic!("get_memtable_snapshot failed: {}",e ),
    }

    cluster.stop();
}
