// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Verified Worker output descriptors and incremental result construction.

use std::{collections::HashSet, fmt};

use serde::Serialize;

use super::{
    codec::{encoded_size, serialize_bytes},
    error::WorkerProtocolError,
    limits::{MAX_BUILD_OUTPUTS, MAX_BUILD_RESULT_BYTES},
    validation::validate_result_key_size,
};

/// One verified and uploaded regular CSE SST descriptor.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct BuiltSst {
    file_id: u64,
    #[serde(serialize_with = "serialize_bytes")]
    smallest: Vec<u8>,
    #[serde(serialize_with = "serialize_bytes")]
    biggest: Vec<u8>,
    meta_offset: u32,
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

impl BuiltSst {
    /// Creates a structurally valid regular CSE SST descriptor.
    pub fn new(
        file_id: u64,
        smallest: Vec<u8>,
        biggest: Vec<u8>,
        meta_offset: u32,
    ) -> Result<Self, WorkerProtocolError> {
        if file_id == 0 || meta_offset == 0 || smallest.as_slice() > biggest.as_slice() {
            return Err(WorkerProtocolError::malformed_result());
        }
        validate_result_key_size(&smallest)?;
        validate_result_key_size(&biggest)?;
        Ok(Self {
            file_id,
            smallest,
            biggest,
            meta_offset,
        })
    }

    /// Returns the target CSE file identity.
    pub fn file_id(&self) -> u64 {
        self.file_id
    }

    /// Returns the inclusive smallest CSE inner key.
    pub fn smallest(&self) -> &[u8] {
        &self.smallest
    }

    /// Returns the inclusive biggest CSE inner key.
    pub fn biggest(&self) -> &[u8] {
        &self.biggest
    }

    /// Returns the regular CSE metadata offset.
    pub fn meta_offset(&self) -> u32 {
        self.meta_offset
    }
}

/// Bounded result of one physical Worker Prepare execution.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct BuildResult {
    outputs: Vec<BuiltSst>,
    max_ts: u64,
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
    /// Creates and validates a complete result received from a Worker.
    pub fn new(outputs: Vec<BuiltSst>, max_ts: u64) -> Result<Self, WorkerProtocolError> {
        validate_build_outputs(&outputs, max_ts)?;
        ensure_build_result_size(&outputs, max_ts)?;
        Ok(Self { outputs, max_ts })
    }

    /// Returns ordered, non-overlapping output descriptors.
    pub fn outputs(&self) -> &[BuiltSst] {
        &self.outputs
    }

    /// Returns the maximum MVCC timestamp across all outputs.
    pub fn max_ts(&self) -> u64 {
        self.max_ts
    }
}

/// Incremental Worker-side result builder enforcing response limits before an
/// output is published.
pub struct BuildResultBuilder {
    outputs: Vec<BuiltSst>,
    file_ids: HashSet<u64>,
    encoded_output_bytes: usize,
    max_ts: u64,
}

impl fmt::Debug for BuildResultBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BuildResultBuilder")
            .field("output_count", &self.outputs.len())
            .field("max_ts", &self.max_ts)
            .finish()
    }
}

impl Default for BuildResultBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl BuildResultBuilder {
    /// Creates an empty result builder.
    pub fn new() -> Self {
        Self {
            outputs: Vec::new(),
            file_ids: HashSet::new(),
            encoded_output_bytes: 0,
            max_ts: 0,
        }
    }

    /// Checks that another output may be built before its file ID is
    /// allocated.
    ///
    /// The descriptor-dependent response budget is checked by [`Self::push`]
    /// after the completed SST has been verified, but before it is uploaded.
    pub fn ensure_output_slot(&self) -> Result<(), WorkerProtocolError> {
        if self.outputs.len() >= MAX_BUILD_OUTPUTS {
            return Err(WorkerProtocolError::result_too_large());
        }
        Ok(())
    }

    /// Adds one verified descriptor and its independently derived file max-ts.
    ///
    /// On error the descriptor is not retained, so the caller can fail before
    /// uploading that file.
    pub fn push(&mut self, output: BuiltSst, file_max_ts: u64) -> Result<(), WorkerProtocolError> {
        self.ensure_output_slot()?;
        if self.file_ids.contains(&output.file_id) {
            return Err(WorkerProtocolError::malformed_result());
        }
        if self
            .outputs
            .last()
            .is_some_and(|previous| previous.biggest.as_slice() >= output.smallest.as_slice())
        {
            return Err(WorkerProtocolError::malformed_result());
        }
        let output_size = encoded_size(&output)?;
        let next_output_bytes = self
            .encoded_output_bytes
            .checked_add(output_size)
            .ok_or_else(WorkerProtocolError::result_too_large)?;
        let next_max_ts = self.max_ts.max(file_max_ts);
        let next_count = self.outputs.len() + 1;
        ensure_result_document_size(next_count, next_output_bytes, next_max_ts)?;
        self.file_ids.insert(output.file_id);
        self.outputs.push(output);
        self.encoded_output_bytes = next_output_bytes;
        self.max_ts = next_max_ts;
        Ok(())
    }

    /// Finishes a result whose invariants were checked incrementally.
    pub fn finish(self) -> BuildResult {
        BuildResult {
            outputs: self.outputs,
            max_ts: self.max_ts,
        }
    }
}

fn validate_build_outputs(outputs: &[BuiltSst], max_ts: u64) -> Result<(), WorkerProtocolError> {
    if outputs.len() > MAX_BUILD_OUTPUTS {
        return Err(WorkerProtocolError::result_too_large());
    }
    if outputs.is_empty() && max_ts != 0 {
        return Err(WorkerProtocolError::malformed_result());
    }
    let mut ids = HashSet::with_capacity(outputs.len());
    for (index, output) in outputs.iter().enumerate() {
        if !ids.insert(output.file_id) {
            return Err(WorkerProtocolError::malformed_result());
        }
        if index > 0 && outputs[index - 1].biggest.as_slice() >= output.smallest.as_slice() {
            return Err(WorkerProtocolError::malformed_result());
        }
    }
    Ok(())
}

fn ensure_build_result_size(outputs: &[BuiltSst], max_ts: u64) -> Result<(), WorkerProtocolError> {
    let mut output_bytes = 0usize;
    for output in outputs {
        output_bytes = output_bytes
            .checked_add(encoded_size(output)?)
            .ok_or_else(WorkerProtocolError::result_too_large)?;
    }
    ensure_result_document_size(outputs.len(), output_bytes, max_ts)
}

fn ensure_result_document_size(
    output_count: usize,
    output_bytes: usize,
    max_ts: u64,
) -> Result<(), WorkerProtocolError> {
    let comma_bytes = output_count.saturating_sub(1);
    let encoded_size = b"{\"outputs\":["
        .len()
        .checked_add(output_bytes)
        .and_then(|size| size.checked_add(comma_bytes))
        .and_then(|size| size.checked_add(b"],\"max_ts\":".len()))
        .and_then(|size| size.checked_add(decimal_digits(max_ts)))
        .and_then(|size| size.checked_add(1))
        .ok_or_else(WorkerProtocolError::result_too_large)?;
    if encoded_size > MAX_BUILD_RESULT_BYTES {
        return Err(WorkerProtocolError::result_too_large());
    }
    Ok(())
}

fn decimal_digits(mut value: u64) -> usize {
    let mut digits = 1;
    while value >= 10 {
        value /= 10;
        digits += 1;
    }
    digits
}
#[cfg(test)]
mod tests;
