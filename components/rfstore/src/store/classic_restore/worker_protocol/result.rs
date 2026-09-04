// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Worker Prepare-task result and boundary validation.

use std::{collections::HashSet, fmt};

use serde::{Deserialize, Serialize};

use super::{
    error::WorkerProtocolError,
    json::{base64_bytes, encoded_json_len},
    limits::{MAX_BUILD_OUTPUTS, MAX_BUILD_RESULT_BYTES},
};

/// One uploaded regular CSE SST descriptor.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct BuiltSst {
    pub file_id: u64,
    #[serde(with = "base64_bytes")]
    pub smallest: Vec<u8>,
    #[serde(with = "base64_bytes")]
    pub biggest: Vec<u8>,
    pub meta_offset: u32,
}

impl fmt::Debug for BuiltSst {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BuiltSst")
            .field("file_id", &self.file_id)
            .field("bounds", &"<redacted>")
            .field("meta_offset", &self.meta_offset)
            .finish()
    }
}

/// Result of one physical Worker Prepare execution.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct PrepareTaskResult {
    pub outputs: Vec<BuiltSst>,
    pub max_ts: u64,
}

impl fmt::Debug for PrepareTaskResult {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrepareTaskResult")
            .field("output_count", &self.outputs.len())
            .field("max_ts", &self.max_ts)
            .finish()
    }
}

impl PrepareTaskResult {
    /// Validates the complete result before it crosses either HTTP boundary.
    pub fn validate(&self) -> Result<(), WorkerProtocolError> {
        if self.outputs.len() > MAX_BUILD_OUTPUTS {
            return Err(WorkerProtocolError::result_too_large());
        }
        if self.outputs.is_empty() && self.max_ts != 0 {
            return Err(WorkerProtocolError::malformed_result());
        }

        let mut file_ids = HashSet::with_capacity(self.outputs.len());
        let mut previous = None;
        for output in &self.outputs {
            if invalid_output(output, previous) || !file_ids.insert(output.file_id) {
                return Err(WorkerProtocolError::malformed_result());
            }
            previous = Some(output);
        }
        Ok(())
    }
}

/// Incrementally constructs a valid result that fits the JSON response limit.
///
/// Each output is serialized only once for accounting, so checking a sequence
/// of outputs is linear in the eventual response size. Callers can therefore
/// reject an output before publishing the SST it describes.
pub struct PrepareTaskResultBuilder {
    result: PrepareTaskResult,
    file_ids: HashSet<u64>,
    encoded_outputs_len: usize,
    encoded_limit: usize,
}

impl Default for PrepareTaskResultBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl PrepareTaskResultBuilder {
    /// Creates an empty result bounded by the shared HTTP response limit.
    pub fn new() -> Self {
        Self::with_limit(MAX_BUILD_RESULT_BYTES)
    }

    /// Adds one output if the resulting compact JSON response remains valid
    /// and within the protocol limit.
    pub fn try_push(
        &mut self,
        output: BuiltSst,
        output_max_ts: u64,
    ) -> Result<(), WorkerProtocolError> {
        if self.result.outputs.len() >= MAX_BUILD_OUTPUTS {
            return Err(WorkerProtocolError::result_too_large());
        }
        if invalid_output(&output, self.result.outputs.last())
            || self.file_ids.contains(&output.file_id)
        {
            return Err(WorkerProtocolError::malformed_result());
        }

        let output_len = encoded_json_len(&output)?;
        let separator_len = usize::from(!self.result.outputs.is_empty());
        let next_outputs_len = self
            .encoded_outputs_len
            .checked_add(separator_len)
            .and_then(|len| len.checked_add(output_len))
            .ok_or_else(WorkerProtocolError::result_too_large)?;
        let next_max_ts = self.result.max_ts.max(output_max_ts);
        let empty_result_len = encoded_json_len(&PrepareTaskResult {
            outputs: Vec::new(),
            max_ts: next_max_ts,
        })?;
        let next_result_len = empty_result_len
            .checked_add(next_outputs_len)
            .ok_or_else(WorkerProtocolError::result_too_large)?;
        if next_result_len > self.encoded_limit {
            return Err(WorkerProtocolError::result_too_large());
        }

        self.encoded_outputs_len = next_outputs_len;
        self.file_ids.insert(output.file_id);
        self.result.outputs.push(output);
        self.result.max_ts = next_max_ts;
        Ok(())
    }

    /// Returns the fully checked result without another construction pass.
    pub fn finish(self) -> PrepareTaskResult {
        self.result
    }

    pub(super) fn with_limit(encoded_limit: usize) -> Self {
        Self {
            result: PrepareTaskResult {
                outputs: Vec::new(),
                max_ts: 0,
            },
            file_ids: HashSet::new(),
            encoded_outputs_len: 0,
            encoded_limit,
        }
    }
}

fn invalid_output(output: &BuiltSst, previous: Option<&BuiltSst>) -> bool {
    output.file_id == 0
        || output.smallest.is_empty()
        || output.biggest.is_empty()
        || output.meta_offset == 0
        || output.smallest > output.biggest
        || previous.is_some_and(|previous| previous.biggest >= output.smallest)
}
