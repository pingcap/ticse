// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

// The lib is for test purpose only.

#![cfg(any(test, feature = "testexport"))]
#![allow(dead_code)]

#[macro_use]
extern crate serde_derive;

mod backup;
pub use backup::{backup_cluster, BackupConfig};
mod common;
