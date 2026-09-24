// Copyright 2023 PingCAP, Inc.

#[macro_use]
extern crate serde_derive;

mod load;
pub mod schema;
mod sync;

pub use load::{
    DEFAULT_SCAN_BATCH_SIZE, KvScanner, db_tables_start_key, load_schema, load_table_by_name,
    load_tables_by_name,
};
#[cfg(feature = "testexport")]
pub use sync::test_utils::generate_storage_class_schema_data_for_test;
pub use sync::{
    KvGetter, SchemaSyncResult, get_effective_schema_version, get_schema_version, sync_schema,
};
