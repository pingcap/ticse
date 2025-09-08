// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

#![feature(let_chains)]

#[allow(unused_extern_crates)]
extern crate tikv_alloc;
#[macro_use]
extern crate derivative;

pub mod errors;
pub mod router;
pub mod store;

pub use router::*;

pub use self::errors::*;

// TODO:
#[derive(Clone)]
pub struct CoprocessorHost {}

impl CoprocessorHost {
    pub fn on_update_safe_ts(&self, region_id: u64, self_safe_ts: u64, leader_safe_ts: u64) {}
}
