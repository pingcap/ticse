// Copyright 2023 PingCAP, Inc.

// The packed scan streams expand through async-stream 0.2 recursive macros.
#![recursion_limit = "400"]

#[macro_use]
extern crate serde_derive;

pub mod archive;
pub mod backup;
pub mod backup_worker;
pub mod common;
pub mod error;
pub mod limiter;
pub mod lock;
pub mod metrics;
pub mod online_snapshot;
pub mod packed_reader;
pub mod packing;
pub mod pd_meta;
pub mod raft_group_backup;
pub mod range_request;
mod region_scan;
pub mod restore;
pub mod restore_keyspace;
#[cfg(test)]
mod snapshot_test;
mod tiflash;
mod tikv;
pub mod wal;

pub use error::Result;
