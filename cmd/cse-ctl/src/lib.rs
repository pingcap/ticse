// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

#![feature(lazy_cell)]

#[macro_use]
extern crate serde_derive;

// Expose dfsgc module for integration testing
pub mod dfsgc;
