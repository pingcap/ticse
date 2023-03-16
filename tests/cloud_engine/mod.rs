// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

#![feature(test)]
#![feature(box_patterns)]
#![feature(custom_test_frameworks)]
#![test_runner(test_util::run_tests)]

use std::sync::atomic::AtomicU16;

use tikv_util::info;

mod backup;
mod delete_range;
mod engine_basic;
mod gc;
mod merge;
mod native_backup;
mod replica_read;
mod truncate_ts;

// Start from 200 to work around https://github.com/tidbcloud/cloud-storage-engine/issues/658.
// TODO: Revert to start from 1.
static NODE_ALLOCATOR: AtomicU16 = AtomicU16::new(200);

pub(crate) fn alloc_node_id() -> u16 {
    let node_id = NODE_ALLOCATOR.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    info!("allocated node_id {}", node_id);
    node_id
}

pub(crate) fn alloc_node_id_vec(count: usize) -> Vec<u16> {
    let mut nodes = vec![];
    nodes.resize_with(count, || alloc_node_id());
    nodes
}
