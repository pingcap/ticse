// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{error, fmt, result};

use error_code::{self, ErrorCode, ErrorCodeExt};
use futures::channel::mpsc::SendError;
use kvproto::table_grouppb::{TableGroupError, TableGroupErrorCode};
use thiserror::Error;

/// A complete Table Group domain error with token-safe diagnostic formatting.
///
/// The protobuf remains available for typed handling, while `Debug` and
/// `Display` through [`Error`] never expose its operation token or free-form
/// diagnostic message.
pub struct TableGroupErrorDetail(TableGroupError);

impl TableGroupErrorDetail {
    /// Wraps one complete machine-readable Table Group domain error.
    pub fn new(detail: TableGroupError) -> Self {
        Self(detail)
    }

    /// Returns the complete structured PD error for machine-readable handling.
    pub fn detail(&self) -> &TableGroupError {
        &self.0
    }
}

impl fmt::Debug for TableGroupErrorDetail {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let identity = self.0.has_identity().then(|| self.0.get_identity());
        let operation_token = (!self.0.get_operation_token().is_empty()).then_some("<redacted>");
        formatter
            .debug_struct("TableGroupError")
            .field("code", &self.0.get_code())
            .field("identity", &identity)
            .field(
                "expected_metadata_version",
                &self.0.get_expected_metadata_version(),
            )
            .field(
                "actual_metadata_version",
                &self.0.get_actual_metadata_version(),
            )
            .field("operation_token", &operation_token)
            .field("split_source", &self.0.get_split_source())
            .field(
                "split_rejection_reason",
                &self.0.get_split_rejection_reason(),
            )
            .field("capacity_dimensions", &self.0.get_capacity_dimensions())
            .finish()
    }
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("cluster {0} is already bootstrapped")]
    ClusterBootstrapped(u64),
    #[error("cluster {0} is not bootstrapped")]
    ClusterNotBootstrapped(u64),
    #[error("feature is not supported in other cluster components")]
    Incompatible,
    #[error("keyspace not found: {0}")]
    KeyspaceNotFound(u32),
    #[error("keyspace not found: requested {requested}, got {returned}")]
    KeyspaceIdMismatch { requested: u32, returned: u32 },
    #[error("{0}")]
    Grpc(#[from] grpcio::Error),
    #[error("{0}")]
    StreamDisconnect(#[from] SendError),
    #[error("unknown error {0:?}")]
    Other(#[from] Box<dyn error::Error + Sync + Send>),
    #[error("region is not found for key {}", log_wrappers::Value::key(.0))]
    RegionNotFound(Vec<u8>),
    #[error("store is tombstone {0:?}")]
    StoreTombstone(String),
    #[error("global config item {0} not found")]
    GlobalConfigNotFound(String),
    #[error("table group request failed: {0:?}")]
    TableGroup(TableGroupErrorDetail),
    #[error("required watch revision is smaller than current compact/min revision. {0:?}")]
    DataCompacted(String),
    #[error(
        "the requested service gc safe point({requested}) isn't safe(safe point now is {current_minimal})"
    )]
    UnsafeServiceGcSafePoint {
        requested: txn_types::TimeStamp,
        current_minimal: txn_types::TimeStamp,
    },
    #[error("channel is dropped")]
    ChannelDrop,
    #[error("tso server not found")]
    TsoServerNotFound,
    #[error("split regions not finished ({finished_percent}%)")]
    SplitRegionsNotFinished {
        regions_id: Vec<u64>,
        finished_percent: u64,
    },
}

pub type Result<T> = result::Result<T, Error>;

impl Error {
    /// Returns complete Table Group domain context when this is a Table Group
    /// response error.
    pub fn table_group_detail(&self) -> Option<&TableGroupError> {
        match self {
            Error::TableGroup(detail) => Some(detail.detail()),
            _ => None,
        }
    }

    pub fn retryable(&self) -> bool {
        match self {
            Error::Grpc(_)
            | Error::ClusterNotBootstrapped(_)
            | Error::StreamDisconnect(_)
            | Error::ChannelDrop
            | Error::TsoServerNotFound
            | Error::DataCompacted(_) => true,
            Error::TableGroup(detail) => {
                detail.detail().get_code() == TableGroupErrorCode::TableGroupErrorCodeInternal
            }
            Error::Other(_)
            | Error::KeyspaceNotFound(_)
            | Error::KeyspaceIdMismatch { .. }
            | Error::RegionNotFound(_)
            | Error::StoreTombstone(_)
            | Error::GlobalConfigNotFound(_)
            | Error::ClusterBootstrapped(_)
            | Error::Incompatible
            | Error::UnsafeServiceGcSafePoint { .. } => false,
            e @ Error::SplitRegionsNotFinished { .. } => {
                debug_assert!(false, "unreachable: {:?}", e);
                false
            }
        }
    }

    pub fn is_keyspace_not_found(&self) -> bool {
        matches!(
            self,
            Error::KeyspaceNotFound(_) | Error::KeyspaceIdMismatch { .. }
        )
    }
}

impl ErrorCodeExt for Error {
    fn error_code(&self) -> ErrorCode {
        match self {
            Error::ClusterBootstrapped(_) => error_code::pd::CLUSTER_BOOTSTRAPPED,
            Error::ClusterNotBootstrapped(_) => error_code::pd::CLUSTER_NOT_BOOTSTRAPPED,
            Error::Incompatible => error_code::pd::INCOMPATIBLE,
            Error::KeyspaceNotFound(_) | Error::KeyspaceIdMismatch { .. } => {
                error_code::pd::UNKNOWN
            }
            Error::Grpc(_) => error_code::pd::GRPC,
            Error::StreamDisconnect(_) => error_code::pd::STREAM_DISCONNECT,
            Error::RegionNotFound(_) => error_code::pd::REGION_NOT_FOUND,
            Error::StoreTombstone(_) => error_code::pd::STORE_TOMBSTONE,
            Error::GlobalConfigNotFound(_) => error_code::pd::GLOBAL_CONFIG_NOT_FOUND,
            Error::TableGroup(_) => error_code::pd::UNKNOWN,
            Error::DataCompacted(_) => error_code::pd::DATA_COMPACTED,
            Error::UnsafeServiceGcSafePoint { .. } => error_code::pd::STALE_SERVICE_GC_SAFE_POINT,
            Error::ChannelDrop => error_code::pd::CHANNEL_DROP,
            Error::TsoServerNotFound => error_code::pd::TSO_SERVER_NOT_FOUND,
            Error::SplitRegionsNotFinished { .. } => error_code::pd::SPLIT_REGIONS_NOT_FINISHED,
            Error::Other(_) => error_code::pd::UNKNOWN,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table_group_error(code: TableGroupErrorCode) -> Error {
        let mut detail = TableGroupError::default();
        detail.set_code(code);
        Error::TableGroup(TableGroupErrorDetail::new(detail))
    }

    #[test]
    fn table_group_error_retry_classification_is_typed() {
        let not_found = table_group_error(TableGroupErrorCode::TableGroupErrorCodeNotFound);
        assert!(!not_found.retryable());

        let internal = table_group_error(TableGroupErrorCode::TableGroupErrorCodeInternal);
        assert!(internal.retryable());

        let mismatch = table_group_error(TableGroupErrorCode::TableGroupErrorCodeRegionMismatch);
        assert!(!mismatch.retryable());
    }

    #[test]
    fn table_group_error_diagnostics_redact_sensitive_fields() {
        let mut detail = TableGroupError::default();
        detail.set_code(TableGroupErrorCode::TableGroupErrorCodeOperationConflict);
        detail.set_message("sql-or-key-secret".to_owned());
        detail.set_operation_token(b"operation-token-secret".to_vec());
        let error = Error::TableGroup(TableGroupErrorDetail::new(detail));

        for diagnostic in [format!("{error:?}"), error.to_string()] {
            assert!(diagnostic.contains("OperationConflict"));
            assert!(diagnostic.contains("<redacted>"));
            assert!(!diagnostic.contains("sql-or-key-secret"));
            assert!(!diagnostic.contains("operation-token-secret"));
        }
        assert_eq!(
            error.table_group_detail().unwrap().get_operation_token(),
            b"operation-token-secret"
        );
    }
}
