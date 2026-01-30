// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

/// Predefined condition failure reasons for better error categorization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConditionFailedReason {
    /// Partition state does not allow the requested operation.
    PartitionStateDisallows {
        operation: &'static str,
        state: crate::partition_meta::PartitionState,
    },
    /// Partition already exists.
    PartitionAlreadyExists,
    /// Partition metadata is missing or invalid.
    PartitionMetadataMissing,
    /// Partition state transition is invalid.
    InvalidStateTransition {
        operation: &'static str,
        partition_key: crate::partition_meta::PartitionKey,
        expected_level: crate::partition_meta::Level,
        expected_state_details: crate::partition_meta::PartitionStateDetails,
        current_level: crate::partition_meta::Level,
        current_state_details: crate::partition_meta::PartitionStateDetails,
    },
    /// Other condition failure with a custom reason.
    Other(&'static str),
}

impl std::fmt::Display for ConditionFailedReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConditionFailedReason::PartitionStateDisallows { operation, state } => {
                write!(f, "partition state {} does not allow {}", state, operation)
            }
            ConditionFailedReason::PartitionAlreadyExists => {
                write!(f, "partition already exists")
            }
            ConditionFailedReason::PartitionMetadataMissing => {
                write!(f, "partition metadata missing")
            }
            ConditionFailedReason::InvalidStateTransition {
                operation,
                partition_key,
                expected_level,
                expected_state_details,
                current_level,
                current_state_details,
            } => {
                write!(
                    f,
                    "invalid partition state transition (operation={}, partition={}, expected_level={}, expected_state={}, current_level={}, current_state={})",
                    operation,
                    partition_key,
                    expected_level,
                    expected_state_details,
                    current_level,
                    current_state_details,
                )
            }
            ConditionFailedReason::Other(reason) => write!(f, "{}", reason),
        }
    }
}

/// Indicates insert routing failed to find any partition that allows inserts.
///
/// This can happen transiently when the tree is undergoing heavy concurrent
/// split/merge maintenance (e.g. bulk ingestion while fixups are catching up).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InsertRoutingError {
    pub level: crate::partition_meta::Level,
}

impl std::fmt::Display for InsertRoutingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "search failed to find a partition (level={}) that allows inserts",
            self.level
        )
    }
}

impl std::error::Error for InsertRoutingError {}

/// Custom error type for store operations.
#[derive(Debug)]
#[allow(clippy::enum_variant_names)]
pub enum Error {
    /// Operation failed because a precondition was not met.
    ///
    /// The reason provides structured information about what failed,
    /// including partition state details when relevant.
    ConditionFailed(ConditionFailedReason),
    /// The specified partition was not found.
    PartitionNotFound(crate::partition_meta::PartitionKey),
    /// Error originating from TiKV client.
    ///
    /// `source` retains the underlying `tikv_client::Error`, while `context`
    /// carries extra operation information (e.g. op + sizes) to diagnose
    /// failures like gRPC message limits.
    TikvError {
        source: tikv_client::Error,
        context: Option<String>,
    },
    /// A catch-all for other errors.
    Other(Box<dyn std::error::Error + Send + Sync>),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::ConditionFailed(reason) => write!(f, "condition failed: {reason}"),
            Error::PartitionNotFound(partition_key) => {
                write!(f, "partition not found: {partition_key}")
            }
            Error::TikvError { source, context } => match context.as_deref() {
                Some(ctx) if !ctx.is_empty() => write!(f, "tikv error: {ctx}: {source}"),
                _ => write!(f, "tikv error: {source}"),
            },
            Error::Other(e) => write!(f, "other error: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::TikvError { source, .. } => Some(source),
            Error::Other(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

/// Returns true if `err` indicates insert routing failed to find a writable
/// partition.
pub fn is_insert_routing_error(err: &Error) -> bool {
    match err {
        Error::Other(e) => e.downcast_ref::<InsertRoutingError>().is_some(),
        _ => false,
    }
}

/// Converts tikv_client errors to store::Error.
pub fn map_tikv_error(err: tikv_client::Error) -> Error {
    map_tikv_error_inner(err, None::<String>)
}

/// Converts tikv_client errors to store::Error, attaching the failing operation
/// for easier debugging.
pub fn map_tikv_error_with_context(err: tikv_client::Error, context: impl Into<String>) -> Error {
    map_tikv_error_inner(err, Some(context.into()))
}

fn map_tikv_error_inner(err: tikv_client::Error, context: Option<String>) -> Error {
    Error::TikvError {
        source: err,
        context,
    }
}

/// Returns true if `err` indicates the target key already exists in TiKV.
pub fn is_key_already_exists_error(err: &Error) -> bool {
    match err {
        Error::TikvError { source: e, .. } => match e {
            tikv_client::Error::DuplicateKeyInsertion => true,
            tikv_client::Error::KeyError(key_err) => {
                key_err.already_exist.is_some() || key_err.assertion_failed.is_some()
            }
            _ => false,
        },
        _ => false,
    }
}

/// Helper function to create a partition state disallows error.
pub fn partition_state_disallows(
    operation: &'static str,
    state: crate::partition_meta::PartitionState,
) -> Error {
    Error::ConditionFailed(ConditionFailedReason::PartitionStateDisallows { operation, state })
}

fn tikv_error_has_pessimistic_retry_conflict(err: &tikv_client::Error) -> bool {
    // TiKV protobuf enum `WriteConflict::Reason`: Unknown=0, Optimistic=1,
    // PessimisticRetry=2, ...
    const REASON_PESSIMISTIC_RETRY: i32 = 2;

    match err {
        tikv_client::Error::KeyError(key_err) => matches!(
            key_err.conflict.as_ref(),
            Some(conflict) if conflict.reason == REASON_PESSIMISTIC_RETRY
        ),
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => {
            errors.iter().any(tikv_error_has_pessimistic_retry_conflict)
        }
        tikv_client::Error::PessimisticLockError { inner, .. }
        | tikv_client::Error::UndeterminedError(inner) => {
            tikv_error_has_pessimistic_retry_conflict(inner)
        }
        _ => false,
    }
}

fn tikv_error_has_txn_not_found(err: &tikv_client::Error) -> bool {
    match err {
        tikv_client::Error::KeyError(key_err) => key_err.txn_not_found.is_some(),
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => {
            errors.iter().any(tikv_error_has_txn_not_found)
        }
        tikv_client::Error::PessimisticLockError { inner, .. }
        | tikv_client::Error::UndeterminedError(inner) => tikv_error_has_txn_not_found(inner),
        _ => false,
    }
}

fn tikv_error_has_resolve_lock(err: &tikv_client::Error) -> bool {
    match err {
        tikv_client::Error::ResolveLockError(_) => true,
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => {
            errors.iter().any(tikv_error_has_resolve_lock)
        }
        tikv_client::Error::PessimisticLockError { inner, .. }
        | tikv_client::Error::UndeterminedError(inner) => tikv_error_has_resolve_lock(inner),
        _ => false,
    }
}

fn tikv_error_has_deadlock(err: &tikv_client::Error) -> bool {
    match err {
        tikv_client::Error::KeyError(key_err) => key_err.deadlock.is_some(),
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => errors.iter().any(tikv_error_has_deadlock),
        tikv_client::Error::PessimisticLockError { inner, .. }
        | tikv_client::Error::UndeterminedError(inner) => tikv_error_has_deadlock(inner),
        _ => false,
    }
}

/// Returns true if `err` indicates TiKV returned a retryable pessimistic-lock
/// error.
///
/// TiKV pessimistic locking uses a per-request `for_update_ts`. If another
/// transaction commits a newer version while we are waiting on a lock, TiKV
/// returns a write conflict with reason `PessimisticRetry`, requiring the
/// client to retry the lock request with a newer `for_update_ts`.
///
/// TiKV can also surface `txn_not_found` while resolving a conflicting lock
/// (e.g. the lock owner rolled back its pessimistic lock and left no
/// commit/rollback record). This is also retryable.
///
/// When TiKV's deadlock detector aborts us with a `deadlock` key error,
/// retrying the full operation is also safe and required for forward progress.
pub fn is_pessimistic_retry_error(err: &Error) -> bool {
    match err {
        Error::TikvError { source, .. } => {
            tikv_error_has_pessimistic_retry_conflict(source)
                || tikv_error_has_txn_not_found(source)
                || tikv_error_has_deadlock(source)
        }
        _ => false,
    }
}

/// Returns true if `err` indicates TiKV failed to resolve a conflicting lock.
///
/// This can happen when `get_for_update` (or other pessimistic-lock operations)
/// encounter a lock and the client-side resolve-lock backoff is exhausted.
/// Retrying after a delay can succeed once the lock owner commits/rolls back.
pub fn is_resolve_lock_error(err: &Error) -> bool {
    match err {
        Error::TikvError { source, .. } => tikv_error_has_resolve_lock(source),
        _ => false,
    }
}

/// Converts other errors to store::Error::Other.
pub fn map_other_error<E: std::error::Error + Send + Sync + 'static>(err: E) -> Error {
    Error::Other(Box::new(err))
}

/// Convenience result type for store operations.
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_key_error() -> tikv_client::ProtoKeyError {
        tikv_client::ProtoKeyError::default()
    }

    #[test]
    fn map_tikv_error_does_not_map_abort_key_error_to_restart_operation() {
        let mut key_err = empty_key_error();
        key_err.retryable = "retry".to_string();
        key_err.abort = "abort".to_string();
        let err = tikv_client::Error::KeyError(Box::new(key_err));

        assert!(matches!(map_tikv_error(err), Error::TikvError { .. }));
    }

    #[test]
    fn is_pessimistic_retry_error_retries_txn_not_found() {
        let mut key_err = empty_key_error();
        let txn_not_found = key_err.txn_not_found.get_or_insert(Default::default());
        txn_not_found.start_ts = 42;
        txn_not_found.primary_key = b"p".to_vec();
        let inner = tikv_client::Error::MultipleKeyErrors(vec![tikv_client::Error::KeyError(
            Box::new(key_err),
        )]);
        let err = Error::TikvError {
            source: tikv_client::Error::PessimisticLockError {
                inner: Box::new(inner),
                success_keys: vec![],
            },
            context: None,
        };

        assert!(is_pessimistic_retry_error(&err));
    }

    #[test]
    fn is_pessimistic_retry_error_retries_pessimistic_retry_conflict() {
        let mut key_err = empty_key_error();
        let conflict = key_err.conflict.get_or_insert(Default::default());
        conflict.reason = 2;
        let err = Error::TikvError {
            source: tikv_client::Error::KeyError(Box::new(key_err)),
            context: None,
        };

        assert!(is_pessimistic_retry_error(&err));
    }

    #[test]
    fn is_pessimistic_retry_error_does_not_retry_non_pessimistic_retry_conflict() {
        let mut key_err = empty_key_error();
        let conflict = key_err.conflict.get_or_insert(Default::default());
        conflict.reason = 1;
        let err = Error::TikvError {
            source: tikv_client::Error::KeyError(Box::new(key_err)),
            context: None,
        };

        assert!(!is_pessimistic_retry_error(&err));
    }

    #[test]
    fn is_pessimistic_retry_error_retries_deadlock() {
        let mut key_err = empty_key_error();
        let _ = key_err.deadlock.get_or_insert(Default::default());
        let err = Error::TikvError {
            source: tikv_client::Error::MultipleKeyErrors(vec![tikv_client::Error::KeyError(
                Box::new(key_err),
            )]),
            context: None,
        };

        assert!(is_pessimistic_retry_error(&err));
        assert!(!is_resolve_lock_error(&err));
    }

    #[test]
    fn is_resolve_lock_error_detects_pessimistic_lock_resolve_failure() {
        let err = Error::TikvError {
            source: tikv_client::Error::PessimisticLockError {
                inner: Box::new(tikv_client::Error::ResolveLockError(Vec::new())),
                success_keys: vec![],
            },
            context: None,
        };

        assert!(is_resolve_lock_error(&err));
        assert!(!is_pessimistic_retry_error(&err));
    }

    #[test]
    fn is_insert_routing_error_detects_typed_other_error() {
        let err = Error::Other(Box::new(InsertRoutingError { level: 2 }));
        assert!(is_insert_routing_error(&err));
        assert!(!is_pessimistic_retry_error(&err));
        assert!(!is_resolve_lock_error(&err));
    }
}
