// Copyright 2025 PingCAP, Inc.

use std::fmt;

use http::{HeaderMap, HeaderValue, header};
use lazy_static::lazy_static;
use prometheus::{IntCounterVec, register_int_counter_vec};

pub const CONTENT_TYPE_PROTOBUF: &str = "application/protobuf";
/// Carries the PD cluster ID across internal TiKV HTTP boundaries.
pub const TIKV_CLUSTER_ID_HEADER: &str = "x-tikv-cluster-id";

/// Describes why an internal HTTP peer did not prove the expected cluster ID.
#[derive(Debug, PartialEq, Eq)]
pub enum ClusterIdHeaderError {
    Invalid,
    Mismatch { expected: u64, actual: u64 },
}

impl fmt::Display for ClusterIdHeaderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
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

lazy_static! {
    /// Counts rejected remote-worker cluster identities at each protocol boundary.
    pub static ref REMOTE_WORKER_CLUSTER_ID_VALIDATION_FAILURES: IntCounterVec =
        register_int_counter_vec!(
            "tikv_remote_worker_cluster_id_validation_failures_total",
            "Total remote-worker cluster ID validation failures",
            &["context", "reason"]
        )
        .unwrap();
}

/// Adds the local PD cluster ID to an internal HTTP message.
pub fn set_cluster_id_header(headers: &mut HeaderMap, cluster_id: u64) {
    let value = HeaderValue::from_str(&cluster_id.to_string())
        .expect("a decimal u64 is always a valid HTTP header value");
    headers.insert(TIKV_CLUSTER_ID_HEADER, value);
}

/// Validates and records a remote worker's cluster identity when it is
/// present.
///
/// Missing headers remain compatible with old peers and are not failures.
/// Every malformed or mismatched identity increments the bounded metric
/// series selected by `context` before the error is returned.
pub fn validate_cluster_id_header(
    headers: &HeaderMap,
    expected: u64,
    context: &'static str,
) -> Result<(), ClusterIdHeaderError> {
    fn validate(headers: &HeaderMap, expected: u64) -> Result<(), ClusterIdHeaderError> {
        let Some(value) = headers.get(TIKV_CLUSTER_ID_HEADER) else {
            // The compatibility-aware validator returns success for a missing
            // header.
            return Ok(());
        };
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

    let result = validate(headers, expected);
    if let Err(err) = &result {
        let reason = match err {
            ClusterIdHeaderError::Invalid => "invalid",
            ClusterIdHeaderError::Mismatch { .. } => "mismatch",
        };
        REMOTE_WORKER_CLUSTER_ID_VALIDATION_FAILURES
            .with_label_values(&[context, reason])
            .inc();
    }
    result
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
        validate_cluster_id_header(&headers, 42, "test").unwrap();

        headers.insert(TIKV_CLUSTER_ID_HEADER, HeaderValue::from_static("invalid"));
        assert_eq!(
            validate_cluster_id_header(&headers, 42, "test"),
            Err(ClusterIdHeaderError::Invalid)
        );

        set_cluster_id_header(&mut headers, 7);
        assert_eq!(
            validate_cluster_id_header(&headers, 42, "test"),
            Err(ClusterIdHeaderError::Mismatch {
                expected: 42,
                actual: 7,
            })
        );

        set_cluster_id_header(&mut headers, 42);
        assert_eq!(validate_cluster_id_header(&headers, 42, "test"), Ok(()));
    }

    #[test]
    fn test_remote_worker_cluster_id_validation_and_metrics() {
        let mut headers = HeaderMap::new();
        let copr_request = "copr_request";
        let invalid_failures = REMOTE_WORKER_CLUSTER_ID_VALIDATION_FAILURES
            .with_label_values(&[copr_request, "invalid"]);
        let mismatch_failures = REMOTE_WORKER_CLUSTER_ID_VALIDATION_FAILURES
            .with_label_values(&[copr_request, "mismatch"]);
        let invalid_failures_before = invalid_failures.get();
        let mismatch_failures_before = mismatch_failures.get();
        assert_eq!(
            validate_cluster_id_header(&headers, 42, copr_request,),
            Ok(())
        );
        assert_eq!(invalid_failures.get(), invalid_failures_before);
        assert_eq!(mismatch_failures.get(), mismatch_failures_before);

        headers.insert(TIKV_CLUSTER_ID_HEADER, HeaderValue::from_static("invalid"));
        assert_eq!(
            validate_cluster_id_header(&headers, 42, copr_request,),
            Err(ClusterIdHeaderError::Invalid)
        );
        assert_eq!(invalid_failures.get(), invalid_failures_before + 1);

        set_cluster_id_header(&mut headers, 7);
        let compaction_request = "compaction_request";
        let mismatch_failures = REMOTE_WORKER_CLUSTER_ID_VALIDATION_FAILURES
            .with_label_values(&[compaction_request, "mismatch"]);
        let mismatch_failures_before = mismatch_failures.get();
        assert_eq!(
            validate_cluster_id_header(&headers, 42, compaction_request,),
            Err(ClusterIdHeaderError::Mismatch {
                expected: 42,
                actual: 7,
            })
        );
        assert_eq!(mismatch_failures.get(), mismatch_failures_before + 1);

        set_cluster_id_header(&mut headers, 42);
        assert_eq!(
            validate_cluster_id_header(&headers, 42, compaction_request,),
            Ok(())
        );
    }
}
