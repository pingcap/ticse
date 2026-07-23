// Copyright 2025 PingCAP, Inc.

use std::fmt;

use http::{HeaderMap, HeaderValue, header};

pub const CONTENT_TYPE_PROTOBUF: &str = "application/protobuf";
/// Carries the PD cluster ID across internal TiKV HTTP boundaries.
pub const TIKV_CLUSTER_ID_HEADER: &str = "x-tikv-cluster-id";

/// Describes why an internal HTTP peer did not prove the expected cluster ID.
#[derive(Debug, PartialEq, Eq)]
pub enum ClusterIdHeaderError {
    Missing,
    Invalid,
    Mismatch { expected: u64, actual: u64 },
}

impl fmt::Display for ClusterIdHeaderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => write!(f, "missing {TIKV_CLUSTER_ID_HEADER} header"),
            Self::Invalid => write!(
                f,
                "invalid {TIKV_CLUSTER_ID_HEADER} header: expected a decimal u64"
            ),
            Self::Mismatch { expected, actual } => {
                write!(f, "cluster ID mismatch: expected {expected}, got {actual}")
            }
        }
    }
}

impl std::error::Error for ClusterIdHeaderError {}

/// Validates that an internal HTTP peer sent the expected PD cluster ID.
pub fn validate_cluster_id_header(
    headers: &HeaderMap,
    expected: u64,
) -> Result<(), ClusterIdHeaderError> {
    let value = headers
        .get(TIKV_CLUSTER_ID_HEADER)
        .ok_or(ClusterIdHeaderError::Missing)?;
    let actual = value
        .to_str()
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or(ClusterIdHeaderError::Invalid)?;
    if actual != expected {
        return Err(ClusterIdHeaderError::Mismatch { expected, actual });
    }
    Ok(())
}

/// Validates the PD cluster ID when an internal HTTP peer provides it.
///
/// A missing header returns `Ok(false)` so new processes remain compatible
/// with old peers during a rolling upgrade. A present header is always
/// validated; malformed and mismatched values are rejected.
pub fn validate_cluster_id_header_if_present(
    headers: &HeaderMap,
    expected: u64,
) -> Result<bool, ClusterIdHeaderError> {
    if !headers.contains_key(TIKV_CLUSTER_ID_HEADER) {
        return Ok(false);
    }
    validate_cluster_id_header(headers, expected)?;
    Ok(true)
}

/// Adds the local PD cluster ID to an internal HTTP message.
pub fn set_cluster_id_header(headers: &mut HeaderMap, cluster_id: u64) {
    let value = HeaderValue::from_str(&cluster_id.to_string())
        .expect("a decimal u64 is always a valid HTTP header value");
    headers.insert(TIKV_CLUSTER_ID_HEADER, value);
}

pub trait HeaderExt {
    fn is_accept_protobuf(&self) -> bool;
    fn is_content_type_protobuf(&self) -> bool;
}

impl HeaderExt for http::HeaderMap {
    fn is_accept_protobuf(&self) -> bool {
        self.get_all(header::ACCEPT)
            .iter()
            .any(|v| v == CONTENT_TYPE_PROTOBUF)
    }

    fn is_content_type_protobuf(&self) -> bool {
        self.get(header::CONTENT_TYPE)
            .is_some_and(|x| x == CONTENT_TYPE_PROTOBUF)
    }
}

#[macro_export]
macro_rules! http_response {
    ($code:expr, $body:expr) => {
        Ok(hyper::Response::builder()
            .status($code)
            .body(hyper::Body::from($body))
            .unwrap())
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_cluster_id_header() {
        let mut headers = HeaderMap::new();
        assert_eq!(
            validate_cluster_id_header(&headers, 42),
            Err(ClusterIdHeaderError::Missing)
        );

        headers.insert(TIKV_CLUSTER_ID_HEADER, HeaderValue::from_static("invalid"));
        assert_eq!(
            validate_cluster_id_header(&headers, 42),
            Err(ClusterIdHeaderError::Invalid)
        );

        set_cluster_id_header(&mut headers, 7);
        assert_eq!(
            validate_cluster_id_header(&headers, 42),
            Err(ClusterIdHeaderError::Mismatch {
                expected: 42,
                actual: 7,
            })
        );

        set_cluster_id_header(&mut headers, 42);
        assert_eq!(validate_cluster_id_header(&headers, 42), Ok(()));
    }

    #[test]
    fn test_validate_cluster_id_header_if_present() {
        let mut headers = HeaderMap::new();
        assert_eq!(
            validate_cluster_id_header_if_present(&headers, 42),
            Ok(false)
        );

        headers.insert(TIKV_CLUSTER_ID_HEADER, HeaderValue::from_static("invalid"));
        assert_eq!(
            validate_cluster_id_header_if_present(&headers, 42),
            Err(ClusterIdHeaderError::Invalid)
        );

        set_cluster_id_header(&mut headers, 7);
        assert_eq!(
            validate_cluster_id_header_if_present(&headers, 42),
            Err(ClusterIdHeaderError::Mismatch {
                expected: 42,
                actual: 7,
            })
        );

        set_cluster_id_header(&mut headers, 42);
        assert_eq!(
            validate_cluster_id_header_if_present(&headers, 42),
            Ok(true)
        );
    }
}
