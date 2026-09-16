// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Diagnostic response returned by the Worker.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::error::WorkerProtocolError;

/// Remote Prepare failure classes. Retry policy belongs to the Store.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    Busy,
    Unavailable,
    NotRetryable,
    Incompatible,
}

/// Stable, credential-free reasons; the class and HTTP status derive from this
/// single table, so producers cannot disagree about retryability.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorReason {
    AdmissionFull,
    DependencyUnavailable,
    Cancelled,
    Internal,
    InvalidArgument,
    PermissionDenied,
    SourceNotFound,
    TargetMismatch,
    OutputConflict,
    LimitExceeded,
    Unsupported,
    Corruption,
    ProtocolVersion,
    EndpointUnavailable,
}

impl ErrorReason {
    /// Returns the remote execution class for this reason.
    pub fn code(self) -> ErrorCode {
        match self {
            Self::AdmissionFull => ErrorCode::Busy,
            Self::DependencyUnavailable | Self::Cancelled | Self::Internal => {
                ErrorCode::Unavailable
            }
            Self::ProtocolVersion | Self::EndpointUnavailable => ErrorCode::Incompatible,
            _ => ErrorCode::NotRetryable,
        }
    }

    /// Returns the expected HTTP status, without introducing an HTTP
    /// dependency.
    pub fn http_status(self) -> u16 {
        match self {
            Self::AdmissionFull | Self::DependencyUnavailable | Self::Cancelled => 503,
            Self::Internal | Self::Corruption => 500,
            Self::InvalidArgument => 400,
            Self::PermissionDenied => 403,
            Self::SourceNotFound => 404,
            Self::TargetMismatch | Self::OutputConflict => 409,
            Self::LimitExceeded => 413,
            Self::Unsupported => 422,
            Self::ProtocolVersion | Self::EndpointUnavailable => 501,
        }
    }
}

/// Small diagnostic response. Its text is never a machine-readable category.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct ErrorResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    code: Option<ErrorCode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<ErrorReason>,
    error: String,
}

impl fmt::Debug for ErrorResponse {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ErrorResponse(<redacted>)")
    }
}

impl ErrorResponse {
    /// Creates a diagnostic response from a fixed, reviewed message.
    ///
    /// Dynamic dependency errors must be mapped to a redacted static message
    /// before crossing this boundary.
    pub fn from_safe_message(error: &'static str) -> Result<Self, WorkerProtocolError> {
        let response = Self {
            code: None,
            reason: None,
            error: error.to_owned(),
        };
        response.validate()?;
        Ok(response)
    }

    /// Attaches a stable reason to a fixed, reviewed diagnostic message.
    pub fn with_reason(mut self, reason: ErrorReason) -> Self {
        self.code = Some(reason.code());
        self.reason = Some(reason);
        self
    }

    /// None identifies an old Worker response that cannot guide safe retries.
    pub fn reason(&self) -> Option<ErrorReason> {
        self.reason
    }

    /// Returns the human-readable diagnostic message.
    pub fn error(&self) -> &str {
        &self.error
    }

    pub(super) fn validate(&self) -> Result<(), WorkerProtocolError> {
        if self.error.is_empty() || self.code != self.reason.map(ErrorReason::code) {
            return Err(WorkerProtocolError::malformed_error_response());
        }
        Ok(())
    }
}
