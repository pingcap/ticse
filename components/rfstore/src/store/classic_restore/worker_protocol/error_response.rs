// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Diagnostic response returned by the Worker.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::error::WorkerProtocolError;

/// Small diagnostic response. Its text is never a machine-readable category.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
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
        let response = Self {
            error: error.to_owned(),
        };
        response.validate()?;
        Ok(response)
    }

    /// Returns the human-readable diagnostic message.
    pub fn error(&self) -> &str {
        &self.error
    }

    pub(super) fn validate(&self) -> Result<(), WorkerProtocolError> {
        if self.error.is_empty() {
            return Err(WorkerProtocolError::malformed_error_response());
        }
        Ok(())
    }
}
