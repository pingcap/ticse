// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

pub mod blobtable;
pub mod columnar;
mod compression;
pub mod file;
mod format;
pub mod fts;
pub mod local_file_lifecycle;
pub mod memtable;
pub mod merge_iterator;
pub mod schema_file;
pub mod sstable;
pub mod table;
pub mod tiny_meta;
pub mod txn_file;
pub mod vector_index;

#[cfg(test)]
mod tests;

pub use merge_iterator::*;
pub use table::*;
pub use txn_file::*;

pub struct EncryptionProperty {
    pub data_key_id: u64,
    pub encrypted_data_key: Vec<u8>,
    pub method: u8,
}
