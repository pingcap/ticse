// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

#[macro_use]
extern crate serde_derive;

mod load;
mod sync;
pub mod schema;

pub use load::{load_schema, KvScanner};
pub use sync::{sync_schema, KvGetter};