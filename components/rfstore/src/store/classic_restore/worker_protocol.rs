// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Strict JSON protocol shared by a Store and a Classic Restore Worker.
//!
//! Public values are valid by construction. Untrusted JSON enters only through
//! the bounded codec functions re-exported by this facade.

mod access;
mod backend;
mod codec;
mod error;
mod error_response;
mod limits;
mod request;
mod result;
mod validation;
mod wire;

pub use access::{Cipher, CipherType, RuntimeAccess, S3Credentials};
pub use backend::{LocalSourceBackend, S3SourceBackend, SourceBackend, SourceBackendRef};
pub use error::{WorkerProtocolError, WorkerProtocolErrorKind};
pub use error_response::ErrorResponse;
pub use limits::{
    MAX_BUILD_OUTPUTS, MAX_BUILD_RESULT_BYTES, MAX_ERROR_RESPONSE_BYTES, MAX_PREPARE_REQUEST_BYTES,
    MAX_RUNTIME_ACCESS_BYTES, MAX_SOURCE_SSTS,
};
pub use request::{
    ApiVersion, KeyRange, PrepareTaskRequest, RegionEpoch, RewriteRule, SourceCf, SourceSst,
    TaskSpec,
};
pub use result::{BuildResult, BuildResultBuilder, BuiltSst};
pub use wire::{
    PrepareRequestDecodePolicy, decode_build_result, decode_error_response,
    decode_prepare_task_request, encode_build_result, encode_error_response,
    encode_prepare_task_request,
};

#[cfg(test)]
mod tests;
