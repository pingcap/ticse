// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Arrow-to-Iceberg table writer backed by TiKV's DFS abstraction.
//!
//! This module owns all Iceberg, Parquet, schema-lowering, and Iceberg `FileIO`
//! details. Its sibling `data` module only retains opaque shard outputs until
//! the writer publishes its table-defined result.

mod dfs_io;
mod schema;
mod writer;

pub(crate) use writer::{ExportedShard, IcebergShardWriter, IcebergTableWriter, ObjectLocation};
pub use writer::{IcebergTableStatistics, PublishedIcebergTableFacts, WrittenIcebergObject};
