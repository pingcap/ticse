// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

mod cse_build;
mod prepare_execution;
mod prepared_result;
mod runtime;
mod service;
mod source_download;
mod task_spec;
// Stage 5 lands the production target adapters before the Stage 6 service
// factory wires their deliberately private constructors into the worker.
#[allow(dead_code)]
mod target_store;

pub(crate) use runtime::ClassicRestoreRuntime;
pub(crate) use service::{ClassicRestoreServiceError, ClassicRestoreShutdownOutcome};

#[cfg(test)]
pub(crate) mod fixture;

pub use cse_build::{RewrittenLegacySsts, build_cse_ssts_from_rewritten_legacy};
pub use prepare_execution::{PublishedPrepareExecution, prepare_execution};
pub use prepared_result::{
    CanonicalPreparedResultV1, MAX_PREPARED_ID_BYTES, MAX_PREPARED_RESULT_BYTES,
    MAX_PREPARED_RESULT_OUTPUTS, PREPARED_RESULT_SHA256_LENGTH, PrepareExecutionIdentity,
    PreparedResultError, PreparedResultRelativePath, PreparedResultResult, PreparedResultV1,
    PreparedSstV1, decode_prepared_result, encode_prepared_result, prepared_result_relative_path,
};
pub use service::ClassicRestoreConfig;
pub use source_download::{
    LegacySourceContext, LegacySstDownloadInput, LegacySstDownloadPlan,
    build_cse_ssts_from_external_legacy,
};
pub use target_store::{
    BuilderCompatibility, CompressionProfile, CseTableFormat, CseValueFormat, DfsWriteHint,
    InternalChecksum, KvengineTargetFileIdAllocator, PrepareExecutionError,
    RegularTableBuildProfile, SegmentationAlgorithm, TARGET_NAMESPACE_LAYOUT_REVISION_V1,
    TargetBackend, TargetBuildContract, TargetEncryptionProfile, TargetFileIdAllocator,
    TargetNamespaceDescriptor, TargetRuntimeAccess,
};
pub use task_spec::{
    MAX_PREPARE_REQUEST_BYTES, MAX_RUNTIME_ACCESS_BYTES, MAX_SOURCE_SSTS, MAX_TASK_SPEC_BYTES,
    MAX_TASK_SPEC_WIRE_FIELDS, PrepareRequestError, PrepareRequestErrorKind,
    SourceBackendCapability, ValidatedPrepareTask, decode_prepare_task_request,
};
