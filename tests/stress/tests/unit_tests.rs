// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Unit tests for stress test framework utilities.

use crate::{
    config::{FaultMode, StressConfig},
    should_wait_for_worker_exit,
};

#[test]
fn test_should_wait_for_worker_exit() {
    let mut config = StressConfig::default();
    config.fault_mode = FaultMode::whitebox_only();
    assert!(should_wait_for_worker_exit(&config));

    config.fault_mode = FaultMode::blackbox_only();
    assert!(!should_wait_for_worker_exit(&config));

    config.fault_mode = FaultMode::all();
    assert!(!should_wait_for_worker_exit(&config));

    config.fault_mode = FaultMode::none();
    assert!(!should_wait_for_worker_exit(&config));
}
