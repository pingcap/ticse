// Copyright 2023 PingCAP, Inc.

#[macro_use]
extern crate serde_derive;

mod load;
pub mod schema;
mod sync;

pub use load::{KvScanner, load_schema};
#[cfg(feature = "testexport")]
pub use sync::test_utils::generate_storage_class_schema_data_for_test;
pub use sync::{
    KvGetter, SchemaSyncPlan, SchemaSyncResult, get_schema_version, plan_schema_sync, sync_schema,
};
