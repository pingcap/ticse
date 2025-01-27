// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

#![feature(slice_pattern)]
#![feature(extract_if)]

pub mod client;
pub mod cluster;
pub mod copr;
pub mod keyspace;
pub mod load_data;
pub mod oss;
pub mod scheduler;
mod table;
pub mod tidb;
mod tiflash;
pub mod tpc;
pub mod txn;
pub mod util;
pub use cluster::*;
pub mod tikv_bin;

#[cfg(test)]
mod tests;

use std::sync::atomic::{AtomicU16, Ordering};

lazy_static::lazy_static! {
    static ref NODE_ALLOCATOR: AtomicU16 = AtomicU16::new(1);

    // Ref: https://nexte.st/docs/configuration/env-vars/?h=env#environment-variables-nextest-sets
    static ref IN_NEXTEST: bool = std::env::var("NEXTEST").map_or(false, |x| x == "1");
}

pub fn alloc_node_id() -> u16 {
    let node_id = if *IN_NEXTEST {
        use rand::Rng;
        // tikv-server port base: 21000, status port base: 25000, tikv-worker: 19000.
        // See cluster.rs, `node_addr`, `node_status_addr`, `tikv_worker_addr`.
        // TODO: get free port from OS.
        rand::thread_rng().gen_range(0..=4000)
    } else {
        NODE_ALLOCATOR.fetch_add(1, Ordering::Relaxed)
    };

    tikv_util::info!("allocated node_id {}", node_id);
    node_id
}

pub fn alloc_node_id_vec(count: usize) -> Vec<u16> {
    let mut nodes = vec![];
    nodes.resize_with(count, || alloc_node_id());
    nodes
}
