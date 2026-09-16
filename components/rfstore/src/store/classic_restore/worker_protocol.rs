// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Minimal JSON protocol shared by a Store and a Classic Restore Worker.
//!
//! Its wire structures use ordinary Serde derives. Untrusted values are checked
//! once at the request or result boundary before either side consumes them.

mod error;
mod error_response;
mod json;
mod limits;
mod request;
mod result;

pub use error::{WorkerProtocolError, WorkerProtocolErrorKind};
pub use error_response::{ErrorCode, ErrorReason, ErrorResponse};
pub use json::{
    decode_error_response, decode_prepare_task_request, decode_prepare_task_result,
    encode_error_response, encode_prepare_task_request, encode_prepare_task_result,
};
pub use limits::{
    MAX_BUILD_OUTPUTS, MAX_BUILD_RESULT_BYTES, MAX_ERROR_RESPONSE_BYTES, MAX_PREPARE_REQUEST_BYTES,
    MAX_SOURCE_SSTS,
};
pub use request::{
    ApiVersion, Cipher, CipherType, KeyRange, PrepareRequestDecodePolicy, PrepareTaskRequest,
    RegionEpoch, RewriteRule, RuntimeAccess, S3Credentials, SourceBackend, SourceCf, SourceSst,
    TaskSpec,
};
pub use result::{BuiltSst, PrepareTaskResult, PrepareTaskResultBuilder};

#[cfg(test)]
mod tests;
