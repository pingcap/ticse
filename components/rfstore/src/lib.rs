// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

#![feature(debug_closure_helpers)]
// Combined backup and persistence metrics exceed the default macro recursion depth.
#![recursion_limit = "256"]

#[allow(unused_extern_crates)]
extern crate tikv_alloc;
#[macro_use]
extern crate derivative;

pub mod errors;
pub mod router;
pub mod store;

pub use router::*;

pub use self::errors::*;
