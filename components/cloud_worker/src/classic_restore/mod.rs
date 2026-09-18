// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

mod classify_error;
mod cse_build;
mod prepare_execution;
mod runtime;
mod service;
mod source_download;
mod target_store;
mod task_spec;

pub(crate) use runtime::ClassicRestoreRuntime;
pub(crate) use service::{ClassicRestoreServiceError, ClassicRestoreShutdownOutcome};
pub(crate) use task_spec::{ValidatedPrepareTask, adapt_prepare_task_request};

#[cfg(test)]
pub(crate) mod fixture;

pub use cse_build::{RewrittenLegacySsts, build_cse_ssts_from_rewritten_legacy};
pub(crate) use prepare_execution::prepare_task;
pub use service::ClassicRestoreConfig;
pub use source_download::{
    LegacySourceContext, LegacySstDownloadInput, LegacySstDownloadPlan,
    build_cse_ssts_from_external_legacy,
};
pub use target_store::{
    DfsWriteHint, KvengineTargetFileIdAllocator, PrepareExecutionError, TargetBuildContract,
    TargetFileIdAllocator, TargetRuntimeAccess,
};
