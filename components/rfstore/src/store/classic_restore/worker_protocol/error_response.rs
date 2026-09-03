// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Bounded diagnostic response returned by the Worker.

use std::fmt;

use serde::Serialize;

use super::{
    codec::{ErrorSubject, ensure_encoded_size},
    error::WorkerProtocolError,
    limits::MAX_ERROR_RESPONSE_BYTES,
};

/// Small diagnostic response. Its text is never a machine-readable category.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct ErrorResponse {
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
        Self::from_wire(error.to_owned())
    }

    pub(super) fn from_wire(error: String) -> Result<Self, WorkerProtocolError> {
        if error.is_empty() {
            return Err(WorkerProtocolError::malformed_error_response());
        }
        let value = Self { error };
        ensure_encoded_size(
            &value,
            MAX_ERROR_RESPONSE_BYTES,
            ErrorSubject::ErrorResponse,
        )?;
        Ok(value)
    }

    /// Returns the human-readable diagnostic message.
    pub fn error(&self) -> &str {
        &self.error
    }
}
