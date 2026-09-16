// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2025 PingCAP, Inc.

#![feature(box_patterns)]
#![feature(test)]
#![feature(custom_test_frameworks)]
#![feature(assert_matches)]
#![test_runner(test_util::run_failpoint_tests)]
#![recursion_limit = "100"]

mod cases;
mod test_txn_file;

mod classic_restore_retry;
#[path = "../cloud_engine/classic_restore_retry_util.rs"]
mod classic_restore_retry_util;
