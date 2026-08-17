// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

#![feature(core_intrinsics)]
#![feature(assert_matches)]
#![feature(async_fn_track_caller)]
#![feature(debug_closure_helpers)]
#![feature(unboxed_closures)]
#![feature(fn_traits)]
#![allow(clippy::diverging_sub_expression)]
#![allow(internal_features)]
#![cfg_attr(test, feature(test))]
#[cfg(test)]
extern crate test;

pub mod apply;
pub mod codecutil;
pub mod compaction;
mod concat_iterator;
pub mod config;
pub mod config_manager;
pub use config::{
    Config as KvEngineConfig, MEM_TABLE_MAX_SIZE as KV_ENGINE_MEM_TABLE_MAX_SIZE,
    PerKeyspaceConfig as KvEnginePerKeyspaceConfig,
};
pub mod context;
pub mod dfs;
pub mod engine;
mod error;
pub mod flush;
pub mod ia;
pub mod limiter;
pub mod meta;
pub mod metrics;
pub mod mvcc;
pub mod options;
pub mod prepare;
pub mod read;
pub mod shard;
pub mod split;
pub mod stats;
pub mod table;
pub mod table_id;
pub mod table_stats;
pub mod txn_chunk_manager;
pub mod util;
pub mod write;

#[macro_use]
extern crate serde_derive;
#[macro_use]
extern crate slog_global;

#[allow(unused_extern_crates)]
extern crate tikv_alloc;

#[cfg(any(test, feature = "testexport"))]
pub mod test_engine;

#[cfg(test)]
pub mod tests;

#[cfg(feature = "debug-trace-mem-table")]
pub mod debug;
mod value_cache;

pub use apply::*;
pub use cloud_encryption::{EncryptionState, ToEncryptionState};
pub use compaction::*;
use concat_iterator::ConcatIterator;
#[cfg(test)]
pub use dfs::Tagging;
pub use engine::*;
pub use error::*;
use flush::*;
pub use meta::*;
pub use mvcc::*;
pub use options::*;
pub use prepare::*;
pub use read::*;
pub use shard::*;
pub use split::*;
pub use stats::*;
pub use table::table::Iterator;
pub use table_stats::*;
pub use value_cache::*;
pub use write::*;

/// Column families this binary can read and represent in memory.
pub const NUM_CFS: usize = 4;
/// Default column families enabled for shards without format activation.
///
/// Activated shards may write all `NUM_CFS` through the transaction-status
/// materialization path; generic callers remain limited to this count.
pub const ACTIVE_NUM_CFS: usize = 3;
// WRITE_CF, LOCK_CF, EXTRA_CF, TXN_STATUS_CF
pub const CF_LEVELS: [usize; NUM_CFS] = [3, 2, 1, 1];
pub const CF_NAMES: [&str; NUM_CFS] = ["write", "lock", "extra", "txn_status"];
const CF_MANAGED: [bool; NUM_CFS] = [true, false, true, false];

pub const COLUMNAR_LEVELS: usize = 3;

pub const WRITE_CF_BOTTOM_LEVEL: u32 = 3;

pub const LARGE_NUM_COLUMNAR_TABLES_IN_SHARD: usize = 256;
pub const TEMP_FILE_SUFFIX: &str = ".tmp";
pub const SST_FILE_SUFFIX: &str = ".sst";
pub const BLOB_FILE_SUFFIX: &str = ".blob";
pub const TXN_FILE_SUFFIX: &str = ".txn";
pub const COLUMNAR_FILE_SUFFIX: &str = ".col";
pub const SCHEMA_FILE_SUFFIX: &str = ".schema";
pub const VECTOR_INDEX_FILE_SUFFIX: &str = ".vec";
pub const LOCK_FILE_SUFFIX: &str = "LOCK";
