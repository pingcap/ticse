// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Bounded JSON and canonical Base64 codec primitives.

use std::io::{self, Write};

use serde::{Deserialize, Serialize, Serializer};

use super::{
    error::WorkerProtocolError,
    limits::MAX_BASE64_KEY_BYTES,
    validation::{validate_key_size, validate_result_key_size},
};

#[derive(Clone, Copy)]
pub(super) enum ErrorSubject {
    Request,
    Result,
    ErrorResponse,
}

impl ErrorSubject {
    fn too_large(self) -> WorkerProtocolError {
        match self {
            Self::Request => WorkerProtocolError::request_too_large(),
            Self::Result => WorkerProtocolError::result_too_large(),
            Self::ErrorResponse => WorkerProtocolError::error_response_too_large(),
        }
    }
}

struct BoundedWriter {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl BoundedWriter {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(limit.min(4096)),
            limit,
            exceeded: false,
        }
    }
}

impl Write for BoundedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(new_len) = self.bytes.len().checked_add(bytes.len()) else {
            self.exceeded = true;
            return Err(io::Error::other("protocol body limit exceeded"));
        };
        if new_len > self.limit {
            self.exceeded = true;
            return Err(io::Error::other("protocol body limit exceeded"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn encode_bounded<T: Serialize>(
    value: &T,
    limit: usize,
    subject: ErrorSubject,
) -> Result<Vec<u8>, WorkerProtocolError> {
    let mut writer = BoundedWriter::new(limit);
    if serde_json::to_writer(&mut writer, value).is_err() {
        return if writer.exceeded {
            Err(subject.too_large())
        } else {
            Err(WorkerProtocolError::internal())
        };
    }
    Ok(writer.bytes)
}

pub(super) fn ensure_decode_size(
    bytes: &[u8],
    limit: usize,
    subject: ErrorSubject,
) -> Result<(), WorkerProtocolError> {
    if bytes.len() > limit {
        return Err(subject.too_large());
    }
    if bytes.is_empty() {
        return Err(match subject {
            ErrorSubject::Request => WorkerProtocolError::malformed_request(),
            ErrorSubject::Result => WorkerProtocolError::malformed_result(),
            ErrorSubject::ErrorResponse => WorkerProtocolError::malformed_error_response(),
        });
    }
    Ok(())
}

pub(super) fn ensure_encoded_size<T: Serialize>(
    value: &T,
    limit: usize,
    subject: ErrorSubject,
) -> Result<(), WorkerProtocolError> {
    encode_bounded(value, limit, subject).map(|_| ())
}

struct CountingWriter {
    len: usize,
    overflowed: bool,
}

impl Write for CountingWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(len) = self.len.checked_add(bytes.len()) else {
            self.overflowed = true;
            return Err(io::Error::other("encoded length overflow"));
        };
        self.len = len;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn encoded_size<T: Serialize>(value: &T) -> Result<usize, WorkerProtocolError> {
    let mut writer = CountingWriter {
        len: 0,
        overflowed: false,
    };
    serde_json::to_writer(&mut writer, value).map_err(|_| WorkerProtocolError::internal())?;
    if writer.overflowed {
        return Err(WorkerProtocolError::result_too_large());
    }
    Ok(writer.len)
}

pub(super) fn serialize_bytes<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_str(&base64::encode_config(bytes, base64::STANDARD))
}

pub(super) fn serialize_optional_bytes<S>(
    bytes: &Option<Vec<u8>>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match bytes {
        Some(bytes) => serializer.serialize_some(&Base64Display(bytes)),
        None => serializer.serialize_none(),
    }
}

pub(super) struct Base64Display<'a>(pub(super) &'a [u8]);

impl Serialize for Base64Display<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serialize_bytes(self.0, serializer)
    }
}

#[derive(Deserialize)]
#[serde(transparent)]
pub(super) struct EncodedBytes(String);

impl EncodedBytes {
    pub(super) fn decode_request(self) -> Result<Vec<u8>, WorkerProtocolError> {
        if self.0.len() > MAX_BASE64_KEY_BYTES {
            return Err(WorkerProtocolError::request_too_large());
        }
        let bytes = base64::decode_config(&self.0, base64::STANDARD)
            .map_err(|_| WorkerProtocolError::malformed_request())?;
        if base64::encode_config(&bytes, base64::STANDARD) != self.0 {
            return Err(WorkerProtocolError::malformed_request());
        }
        validate_key_size(&bytes)?;
        Ok(bytes)
    }

    pub(super) fn decode_result(self) -> Result<Vec<u8>, WorkerProtocolError> {
        if self.0.len() > MAX_BASE64_KEY_BYTES {
            return Err(WorkerProtocolError::result_too_large());
        }
        let bytes = base64::decode_config(&self.0, base64::STANDARD)
            .map_err(|_| WorkerProtocolError::malformed_result())?;
        if base64::encode_config(&bytes, base64::STANDARD) != self.0 {
            return Err(WorkerProtocolError::malformed_result());
        }
        validate_result_key_size(&bytes)?;
        Ok(bytes)
    }
}

pub(super) fn deserialize_present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}
