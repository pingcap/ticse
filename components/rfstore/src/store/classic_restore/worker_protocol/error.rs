// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Stable, redacted protocol error categories.

use thiserror::Error;

const INVALID_REQUEST: &str = "invalid classic restore worker request";
const REQUEST_TOO_LARGE: &str = "classic restore worker request is too large";
const UNSUPPORTED_REQUEST: &str = "unsupported classic restore worker request";
const INVALID_RESULT: &str = "invalid classic restore worker result";
const RESULT_TOO_LARGE: &str = "classic restore worker result is too large";
const INVALID_ERROR_RESPONSE: &str = "invalid classic restore worker error response";
const ERROR_RESPONSE_TOO_LARGE: &str = "classic restore worker error response is too large";
const ENCODING_FAILED: &str = "classic restore worker protocol encoding failed";

/// Stable category used by the HTTP layer without inspecting error text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerProtocolErrorKind {
    /// JSON syntax, schema, or a supported domain value is invalid.
    Malformed,
    /// A fixed protocol resource limit was exceeded.
    TooLarge,
    /// The request is well formed but selects an unsupported capability.
    Unsupported,
    /// A valid domain value could not be serialized.
    Internal,
}

/// Redacted protocol failure safe to return through the Worker API.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("{safe_message}")]
pub struct WorkerProtocolError {
    kind: WorkerProtocolErrorKind,
    safe_message: &'static str,
}

impl WorkerProtocolError {
    /// Returns the transport-independent error category.
    pub fn kind(&self) -> WorkerProtocolErrorKind {
        self.kind
    }

    /// Returns a fixed message containing no request or result values.
    pub fn safe_message(&self) -> &'static str {
        self.safe_message
    }

    fn new(kind: WorkerProtocolErrorKind, safe_message: &'static str) -> Self {
        Self { kind, safe_message }
    }

    pub(super) fn malformed_request() -> Self {
        Self::new(WorkerProtocolErrorKind::Malformed, INVALID_REQUEST)
    }

    pub(super) fn request_too_large() -> Self {
        Self::new(WorkerProtocolErrorKind::TooLarge, REQUEST_TOO_LARGE)
    }

    pub(super) fn unsupported_request() -> Self {
        Self::new(WorkerProtocolErrorKind::Unsupported, UNSUPPORTED_REQUEST)
    }

    pub(super) fn malformed_result() -> Self {
        Self::new(WorkerProtocolErrorKind::Malformed, INVALID_RESULT)
    }

    pub(super) fn result_too_large() -> Self {
        Self::new(WorkerProtocolErrorKind::TooLarge, RESULT_TOO_LARGE)
    }

    pub(super) fn malformed_error_response() -> Self {
        Self::new(WorkerProtocolErrorKind::Malformed, INVALID_ERROR_RESPONSE)
    }

    pub(super) fn error_response_too_large() -> Self {
        Self::new(WorkerProtocolErrorKind::TooLarge, ERROR_RESPONSE_TOO_LARGE)
    }

    pub(super) fn internal() -> Self {
        Self::new(WorkerProtocolErrorKind::Internal, ENCODING_FAILED)
    }
}
