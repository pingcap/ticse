// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Thin JSON and standard Base64 encoding helpers.

use std::io::{self, Write};

use serde::Serialize;

use super::{
    error::WorkerProtocolError,
    error_response::ErrorResponse,
    limits::{MAX_BUILD_RESULT_BYTES, MAX_ERROR_RESPONSE_BYTES, MAX_PREPARE_REQUEST_BYTES},
    request::{PrepareRequestDecodePolicy, PrepareTaskRequest},
    result::PrepareTaskResult,
};

/// Decodes and validates a size-bounded JSON Prepare request.
pub fn decode_prepare_task_request(
    bytes: &[u8],
    policy: PrepareRequestDecodePolicy,
) -> Result<PrepareTaskRequest, WorkerProtocolError> {
    ensure_decode_size(
        bytes,
        MAX_PREPARE_REQUEST_BYTES,
        WorkerProtocolError::request_too_large,
    )?;
    let request = serde_json::from_slice::<PrepareTaskRequest>(bytes)
        .map_err(|_| WorkerProtocolError::malformed_request())?;
    request.validate(policy)?;
    Ok(request)
}

/// Validates and serializes a JSON Prepare request.
pub fn encode_prepare_task_request(
    request: &PrepareTaskRequest,
) -> Result<Vec<u8>, WorkerProtocolError> {
    request.validate(PrepareRequestDecodePolicy::with_test_local_source())?;
    encode_with_limit(
        request,
        MAX_PREPARE_REQUEST_BYTES,
        WorkerProtocolError::request_too_large,
    )
}

/// Decodes and validates a size-bounded JSON Prepare-task result.
pub fn decode_prepare_task_result(bytes: &[u8]) -> Result<PrepareTaskResult, WorkerProtocolError> {
    ensure_decode_size(
        bytes,
        MAX_BUILD_RESULT_BYTES,
        WorkerProtocolError::result_too_large,
    )?;
    let result = serde_json::from_slice::<PrepareTaskResult>(bytes)
        .map_err(|_| WorkerProtocolError::malformed_result())?;
    result.validate()?;
    Ok(result)
}

/// Validates and serializes a JSON Prepare-task result.
pub fn encode_prepare_task_result(
    result: &PrepareTaskResult,
) -> Result<Vec<u8>, WorkerProtocolError> {
    result.validate()?;
    encode_with_limit(
        result,
        MAX_BUILD_RESULT_BYTES,
        WorkerProtocolError::result_too_large,
    )
}

/// Decodes a small JSON diagnostic response.
pub fn decode_error_response(bytes: &[u8]) -> Result<ErrorResponse, WorkerProtocolError> {
    ensure_decode_size(
        bytes,
        MAX_ERROR_RESPONSE_BYTES,
        WorkerProtocolError::error_response_too_large,
    )?;
    let response = serde_json::from_slice::<ErrorResponse>(bytes)
        .map_err(|_| WorkerProtocolError::malformed_error_response())?;
    response.validate()?;
    Ok(response)
}

/// Serializes a small JSON diagnostic response.
pub fn encode_error_response(response: &ErrorResponse) -> Result<Vec<u8>, WorkerProtocolError> {
    response.validate()?;
    encode_with_limit(
        response,
        MAX_ERROR_RESPONSE_BYTES,
        WorkerProtocolError::error_response_too_large,
    )
}

fn ensure_decode_size(
    bytes: &[u8],
    limit: usize,
    too_large: fn() -> WorkerProtocolError,
) -> Result<(), WorkerProtocolError> {
    if bytes.len() > limit {
        return Err(too_large());
    }
    Ok(())
}

fn encode_with_limit<T: Serialize>(
    value: &T,
    limit: usize,
    too_large: fn() -> WorkerProtocolError,
) -> Result<Vec<u8>, WorkerProtocolError> {
    let mut writer = LimitedWriter::new(limit);
    if serde_json::to_writer(&mut writer, value).is_err() {
        return if writer.exceeded_limit {
            Err(too_large())
        } else {
            Err(WorkerProtocolError::internal())
        };
    }
    Ok(writer.bytes)
}

pub(super) fn encoded_json_len<T: Serialize>(value: &T) -> Result<usize, WorkerProtocolError> {
    let mut writer = CountingWriter::default();
    serde_json::to_writer(&mut writer, value).map_err(|_| WorkerProtocolError::internal())?;
    Ok(writer.len)
}

#[derive(Default)]
struct CountingWriter {
    len: usize,
}

impl Write for CountingWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.len = self
            .len
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("JSON output length overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Prevents a size limit from becoming a post-allocation check. Serde stops at
/// the first write that would exceed the protocol boundary, so an unexpectedly
/// large generated result cannot build an unbounded temporary JSON buffer.
struct LimitedWriter {
    bytes: Vec<u8>,
    limit: usize,
    exceeded_limit: bool,
}

impl LimitedWriter {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(limit.min(4 * 1024)),
            limit,
            exceeded_limit: false,
        }
    }
}

impl Write for LimitedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(next_len) = self.bytes.len().checked_add(bytes.len()) else {
            self.exceeded_limit = true;
            return Err(io::Error::other("JSON output exceeds protocol limit"));
        };
        if next_len > self.limit {
            self.exceeded_limit = true;
            return Err(io::Error::other("JSON output exceeds protocol limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) mod base64_bytes {
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _};

    pub fn serialize<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&base64::encode_config(bytes, base64::STANDARD))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let encoded = String::deserialize(deserializer)?;
        base64::decode_config(encoded, base64::STANDARD).map_err(D::Error::custom)
    }
}

pub(super) mod optional_base64_bytes {
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _};

    pub fn serialize<S>(bytes: &Option<Vec<u8>>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match bytes {
            Some(bytes) => {
                serializer.serialize_some(&base64::encode_config(bytes, base64::STANDARD))
            }
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Vec<u8>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let Some(encoded) = Option::<String>::deserialize(deserializer)? else {
            return Ok(None);
        };
        let bytes = base64::decode_config(encoded, base64::STANDARD).map_err(D::Error::custom)?;
        Ok((!bytes.is_empty()).then_some(bytes))
    }
}
