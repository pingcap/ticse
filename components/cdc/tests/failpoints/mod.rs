// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2025 PingCAP, Inc.

#![feature(custom_test_frameworks)]
#![test_runner(test_util::run_failpoint_tests)]

mod test_endpoint;
mod test_memory_quota;
mod test_observe;
mod test_old_value;
#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
mod test_ordering_trace;
mod test_register;
mod test_resolve;

#[path = "../mod.rs"]
mod testsuite;
pub use testsuite::*;

/// Enables a failpoint until the guard is dropped, including during unwinding.
pub struct FailpointGuard(&'static str);

impl FailpointGuard {
    /// Configures a failpoint and returns a guard that removes it on drop.
    pub fn new(name: &'static str, actions: &str) -> Self {
        fail::cfg(name, actions).unwrap();
        Self(name)
    }
}

impl Drop for FailpointGuard {
    fn drop(&mut self) {
        fail::remove(self.0);
    }
}
