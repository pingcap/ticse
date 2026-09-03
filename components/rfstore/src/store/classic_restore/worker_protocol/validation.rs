// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Shared scalar and locator validation helpers.

use url::Url;

use super::{
    error::WorkerProtocolError,
    limits::{MAX_KEY_BYTES, MAX_STRING_COMPONENT_BYTES},
};

pub(super) fn validate_required_component(value: &str) -> Result<(), WorkerProtocolError> {
    if value.is_empty() || value.contains('\0') {
        return Err(WorkerProtocolError::malformed_request());
    }
    if value.len() > MAX_STRING_COMPONENT_BYTES {
        return Err(WorkerProtocolError::request_too_large());
    }
    Ok(())
}

pub(super) fn validate_optional_component(value: Option<&str>) -> Result<(), WorkerProtocolError> {
    if let Some(value) = value {
        validate_required_component(value)?;
    }
    Ok(())
}

pub(super) fn validate_s3_endpoint(endpoint: &str) -> Result<(), WorkerProtocolError> {
    let url = Url::parse(endpoint).map_err(|_| WorkerProtocolError::malformed_request())?;
    let authority = endpoint
        .split_once("://")
        .and_then(|(_, remainder)| remainder.split(['/', '?', '#']).next())
        .ok_or_else(WorkerProtocolError::malformed_request)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || authority.is_empty()
        || authority.contains('@')
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(WorkerProtocolError::malformed_request());
    }
    Ok(())
}

pub(super) fn validate_object_name(name: &str) -> Result<(), WorkerProtocolError> {
    if name.is_empty()
        || name.starts_with('/')
        || name.ends_with('/')
        || name.contains('\0')
        || name.contains('\\')
        || name
            .split('/')
            .any(|component| component.is_empty() || component == "." || component == "..")
    {
        return Err(WorkerProtocolError::malformed_request());
    }
    if name.len() > MAX_STRING_COMPONENT_BYTES {
        return Err(WorkerProtocolError::request_too_large());
    }
    Ok(())
}

pub(super) fn validate_key_size(key: &[u8]) -> Result<(), WorkerProtocolError> {
    if key.len() > MAX_KEY_BYTES {
        return Err(WorkerProtocolError::request_too_large());
    }
    Ok(())
}

pub(super) fn validate_optional_nonempty_key(
    key: Option<&[u8]>,
) -> Result<(), WorkerProtocolError> {
    if let Some(key) = key {
        if key.is_empty() {
            return Err(WorkerProtocolError::malformed_request());
        }
        validate_key_size(key)?;
    }
    Ok(())
}

pub(super) fn validate_result_key_size(key: &[u8]) -> Result<(), WorkerProtocolError> {
    if key.len() > MAX_KEY_BYTES {
        return Err(WorkerProtocolError::result_too_large());
    }
    Ok(())
}

pub(super) fn validate_nonempty_runtime_string(value: &str) -> Result<(), WorkerProtocolError> {
    if value.is_empty() || value.contains('\0') {
        return Err(WorkerProtocolError::malformed_request());
    }
    Ok(())
}

pub(super) fn checked_request_size_add(
    size: usize,
    value: usize,
) -> Result<usize, WorkerProtocolError> {
    size.checked_add(value)
        .ok_or_else(WorkerProtocolError::request_too_large)
}
