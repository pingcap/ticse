// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Stateful backup operations; cases own resource setup and scenario values.

pub mod archive;
pub mod metadata;
pub mod range_request;
pub mod restore;
pub mod snapshot;

/// Ignores progress reports when a test observes the restored data directly.
pub struct NoopReporter;

impl crate::restore_keyspace::ReportRestoreStepTrait for NoopReporter {
    fn report_step(&self, _: crate::restore_keyspace::RestoreStep) {}
}
