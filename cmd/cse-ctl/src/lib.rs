// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

// Export serde derive macros for dfsgc module used by stress tests.
#[macro_use]
extern crate serde_derive;

pub mod dfsgc;
