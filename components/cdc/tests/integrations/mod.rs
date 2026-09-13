// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2025 PingCAP, Inc.

#![feature(custom_test_frameworks)]
#![feature(assert_matches)]
#![test_runner(test_util::run_tests)]

mod test_cdc;
#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
mod test_cdc_ordering_trace;
mod test_endpoint_fifo;
mod test_flow_control;
mod test_keyspace_group_tso;
mod test_txn_file;

#[path = "../mod.rs"]
mod testsuite;
pub use testsuite::*;
