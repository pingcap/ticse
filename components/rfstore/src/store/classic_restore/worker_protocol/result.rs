// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Worker Build result and boundary validation.

use std::{collections::HashSet, fmt};

use serde::{Deserialize, Serialize};

use super::{error::WorkerProtocolError, json::base64_bytes, limits::MAX_BUILD_OUTPUTS};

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
pub struct BuildResult {
    pub outputs: Vec<BuiltSst>,
    pub max_ts: u64,
}

impl fmt::Debug for BuildResult {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BuildResult")
            .field("output_count", &self.outputs.len())
            .field("max_ts", &self.max_ts)
            .finish()
    }
}

impl BuildResult {
    /// Validates the complete result before it crosses either HTTP boundary.
    pub fn validate(&self) -> Result<(), WorkerProtocolError> {
        if self.outputs.len() > MAX_BUILD_OUTPUTS {
            return Err(WorkerProtocolError::result_too_large());
        }
        if self.outputs.is_empty() && self.max_ts != 0 {
            return Err(WorkerProtocolError::malformed_result());
        }

        let mut file_ids = HashSet::with_capacity(self.outputs.len());
        for (index, output) in self.outputs.iter().enumerate() {
            if output.file_id == 0
                || output.meta_offset == 0
                || output.smallest > output.biggest
                || !file_ids.insert(output.file_id)
            {
                return Err(WorkerProtocolError::malformed_result());
            }
            if index > 0 && self.outputs[index - 1].biggest >= output.smallest {
                return Err(WorkerProtocolError::malformed_result());
            }
        }
        Ok(())
    }
}
