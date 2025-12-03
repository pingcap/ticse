// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

/// Custom error type for store operations.
#[derive(Debug)]
#[allow(clippy::enum_variant_names)]
pub enum Error {
    /// Operation failed because a precondition was not met.
    ConditionFailed,
    /// The specified partition was not found.
    PartitionNotFound,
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
            Error::ConditionFailed => write!(f, "condition failed"),
            Error::PartitionNotFound => write!(f, "partition not found"),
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

fn tikv_error_has_write_conflict(err: &tikv_client::Error) -> bool {
    match err {
        tikv_client::Error::KeyError(key_err) => key_err.conflict.is_some(),
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => {
            errors.iter().any(tikv_error_has_write_conflict)
        }
        tikv_client::Error::PessimisticLockError { inner, .. }
        | tikv_client::Error::UndeterminedError(inner) => tikv_error_has_write_conflict(inner),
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
pub fn is_pessimistic_retry_error(err: &Error) -> bool {
    match err {
        Error::TikvError { source, .. } => {
            tikv_error_has_write_conflict(source) || tikv_error_has_txn_not_found(source)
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
}
