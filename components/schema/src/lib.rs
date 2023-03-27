// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

#[macro_use]
extern crate serde_derive;
extern crate core;

mod load;
pub mod schema;

pub use load::{load_schema, KVScanner};
