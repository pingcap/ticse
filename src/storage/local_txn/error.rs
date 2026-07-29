// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    error::Error as StdError,
    fmt::{self, Debug, Display, Formatter},
};

use error_code::ErrorCodeExt;
use kvproto::kvrpcpb::{LockInfo, Op};
use rfstore::store::table_group::RegistryError;
use txn_types::TimeStamp;

use super::types::{
    CapacityFailure, ConfigurationError, LeaseKind, LeaseValidation, LimitKind,
    PessimisticLockValidation, PinMismatch, RuntimeState, TransactionMode, TransactionOperation,
    TransactionState,
};
use crate::storage::errors::SharedError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StorageErrorClass {
    AlreadyExists,
    Busy,
    Corruption,
    Deadlock,
    Engine,
    InvalidRequest,
    Io,
    KeyIsLocked,
    Kv,
    RaftRequest,
    Timeout,
    Transaction,
    Undetermined,
    Unavailable,
    WriteConflict,
    Other,
}

impl StorageErrorClass {
    pub(super) const fn metric_label(self) -> &'static str {
        match self {
            Self::AlreadyExists => "already_exists",
            Self::Busy => "busy",
            Self::Corruption => "corruption",
            Self::Deadlock => "deadlock",
            Self::Engine => "engine",
            Self::InvalidRequest => "invalid_request",
            Self::Io => "io",
            Self::KeyIsLocked => "key_is_locked",
            Self::Kv => "kv",
            Self::RaftRequest => "raft_request",
            Self::Timeout => "timeout",
            Self::Transaction => "transaction",
            Self::Undetermined => "undetermined",
            Self::Unavailable => "unavailable",
            Self::WriteConflict => "write_conflict",
            Self::Other => "other",
        }
    }
}

/// A typed local-transaction failure with token-safe diagnostic formatting.
///
/// Source errors remain available through [`StdError::source`], while `Debug`
/// and `Display` intentionally omit their potentially sensitive text.
pub enum Error {
    /// The restart-only feature is disabled.
    Disabled,
    /// The runtime has not completed its dependency and lease preflight.
    NotReady { state: RuntimeState },
    /// Runtime construction received an invalid process-local dependency.
    InvalidConfiguration { reason: ConfigurationError },
    /// The requested operation is illegal for the transaction state.
    InvalidState {
        state: TransactionState,
        operation: TransactionOperation,
    },
    /// The requested operation is illegal for the transaction mode.
    InvalidMode {
        mode: TransactionMode,
        operation: TransactionOperation,
    },
    /// A pessimistic-lock request or callback violated a fixed invariant.
    InvalidPessimisticLock { reason: PessimisticLockValidation },
    /// The Ready Table Group Registry rejected the lookup or revalidation.
    Registry { source: RegistryError },
    /// PD lease prefetch failed. The original error remains inspectable.
    Pd { source: Box<pd_client::Error> },
    /// Existing Storage failed. The original error remains inspectable.
    Storage { source: Box<crate::storage::Error> },
    /// Existing Storage returned one shared per-key error.
    StorageShared { source: SharedError },
    /// Current Region information is absent.
    RegionUnavailable,
    /// The current Region facts do not prove a local Leader.
    NotLocalLeader,
    /// Immutable pin revalidation found a bounded mismatch.
    StalePin { mismatch: PinMismatch },
    /// An encoded key is outside the pinned ApiV2 Region.
    KeyOutsideRegion,
    /// A validated encoded key could not be decoded for an existing command.
    InvalidKeyEncoding,
    /// The catalog-transition capability received a row or index key.
    CatalogKeyRequired,
    /// A scan range is unordered or outside the pinned ApiV2 Region.
    InvalidRange,
    /// Capacity does not permit the local write.
    Capacity { failure: CapacityFailure },
    /// No complete lease of the requested kind is installed.
    LeaseUnavailable { kind: LeaseKind },
    /// A returned lease range violates a fixed validation rule.
    InvalidLease {
        kind: LeaseKind,
        reason: LeaseValidation,
    },
    /// The installed local lease is exhausted.
    LeaseExhausted { kind: LeaseKind },
    /// Another complete lease prefetch is already in progress.
    PrefetchInProgress,
    /// A measurement epoch is already active or cannot start during prefetch.
    MeasurementActive,
    /// Gate measurement is disabled by restart-only configuration.
    MeasurementDisabled,
    /// The caller supplied a stale or unknown measurement generation.
    MeasurementEpochMismatch,
    /// A PD refill occurred after measurement began.
    MeasurementRefill,
    /// The caller supplied a stale or unknown transaction savepoint.
    InvalidSavepoint,
    /// A configured retained-resource boundary was exceeded.
    LimitExceeded {
        limit: LimitKind,
        actual: u64,
        maximum: u64,
    },
    /// Process-local pessimistic ownership could not be acquired in time.
    LocalLockWaitTimeout,
    /// Process-local pessimistic insert validation found an existing key.
    LocalKeyAlreadyExists,
    /// The existing transaction path did not produce a non-zero 1PC timestamp.
    StrictOnePcFallback,
    /// The existing 1PC path returned a timestamp outside the leased window.
    InvalidOnePcCommitTimestamp,
    /// The final apply outcome cannot be determined safely.
    Undetermined,
    /// New work was rejected because shutdown has started.
    ShuttingDown,
}

impl Error {
    pub(super) fn storage_error_class(&self) -> Option<StorageErrorClass> {
        let Self::Storage { source } = self else {
            return None;
        };
        Some(classify_storage_error(source))
    }

    pub(super) fn is_retryable_snapshot_lock(&self) -> bool {
        match self {
            Self::Storage { source } => storage_error_snapshot_lock(source),
            Self::StorageShared { source } => storage_error_inner_snapshot_lock(source.inner()),
            _ => false,
        }
    }

    /// Returns whether retry or cleanup is unsafe because persistence may have
    /// happened despite the reported failure.
    pub fn is_undetermined(&self) -> bool {
        match self {
            Self::Undetermined => true,
            Self::InvalidPessimisticLock {
                reason:
                    PessimisticLockValidation::ResultCount
                    | PessimisticLockValidation::ResultKind
                    | PessimisticLockValidation::ResultBytes,
            } => true,
            Self::Storage { source } => storage_error_is_undetermined(source),
            Self::StorageShared { source } => storage_error_inner_is_undetermined(source.inner()),
            _ => false,
        }
    }

    /// Returns whether an Insert mutation failed because its key already
    /// existed. Callers use this typed classification instead of inspecting
    /// potentially sensitive source diagnostics.
    pub fn is_duplicate_key(&self) -> bool {
        match self {
            Self::LocalKeyAlreadyExists => true,
            Self::Storage { source } => storage_error_is_duplicate_key(source),
            Self::StorageShared { source } => storage_error_inner_is_duplicate_key(source.inner()),
            _ => false,
        }
    }

    /// Returns whether a bounded pessimistic lock wait ended with the
    /// conflicting lock still present.
    pub fn is_lock_wait_timeout(&self) -> bool {
        match self {
            Self::LocalLockWaitTimeout => true,
            Self::Storage { source } => storage_error_is_lock_wait_timeout(source),
            Self::StorageShared { source } => {
                storage_error_inner_is_lock_wait_timeout(source.inner())
            }
            _ => false,
        }
    }

    /// Returns whether the lock manager selected this transaction as a
    /// deadlock victim.
    pub fn is_deadlock(&self) -> bool {
        match self {
            Self::Storage { source } => storage_error_is_deadlock(source),
            Self::StorageShared { source } => storage_error_inner_is_deadlock(source.inner()),
            _ => false,
        }
    }

    pub(super) fn pessimistic_retry_commit_ts(&self) -> Option<TimeStamp> {
        match self {
            Self::Storage { source } => storage_error_pessimistic_retry_commit_ts(source),
            Self::StorageShared { source } => {
                storage_error_inner_pessimistic_retry_commit_ts(source.inner())
            }
            _ => None,
        }
    }
}

fn classify_storage_error(error: &crate::storage::Error) -> StorageErrorClass {
    let code = error.error_code();
    if code == error_code::storage::KEY_IS_LOCKED {
        StorageErrorClass::KeyIsLocked
    } else if code == error_code::storage::WRITE_CONFLICT {
        StorageErrorClass::WriteConflict
    } else if code == error_code::storage::DEADLOCK {
        StorageErrorClass::Deadlock
    } else if code == error_code::storage::ALREADY_EXIST {
        StorageErrorClass::AlreadyExists
    } else if code == error_code::storage::UNDETERMINED {
        StorageErrorClass::Undetermined
    } else if [
        error_code::storage::SCHED_TOO_BUSY,
        error_code::storage::GC_WORKER_TOO_BUSY,
    ]
    .contains(&code)
    {
        StorageErrorClass::Busy
    } else if [
        error_code::storage::TIMEOUT,
        error_code::storage::DEADLINE_EXCEEDED,
    ]
    .contains(&code)
    {
        StorageErrorClass::Timeout
    } else if code == error_code::storage::CLOSED {
        StorageErrorClass::Unavailable
    } else if [
        error_code::storage::EMPTY_REQUEST,
        error_code::storage::KEY_TOO_LARGE,
        error_code::storage::INVALID_CF,
        error_code::storage::CF_DEPRECATED,
        error_code::storage::TTL_NOT_ENABLED,
        error_code::storage::TTL_LEN_NOT_EQUALS_TO_PAIRS,
        error_code::storage::PROTOBUF,
        error_code::storage::INVALID_TXN_TSO,
        error_code::storage::INVALID_REQ_RANGE,
        error_code::storage::MAX_TIMESTAMP_NOT_SYNCED,
        error_code::storage::API_VERSION_NOT_MATCHED,
        error_code::storage::INVALID_KEY_MODE,
        error_code::storage::INVALID_MAX_TS_UPDATE,
    ]
    .contains(&code)
    {
        StorageErrorClass::InvalidRequest
    } else if [
        error_code::storage::BAD_FORMAT_LOCK,
        error_code::storage::BAD_FORMAT_WRITE,
        error_code::storage::DEFAULT_NOT_FOUND,
        error_code::storage::KEY_VERSION,
    ]
    .contains(&code)
    {
        StorageErrorClass::Corruption
    } else if code == error_code::storage::IO {
        StorageErrorClass::Io
    } else if code.code.starts_with("KV:Raftstore:") {
        StorageErrorClass::RaftRequest
    } else if code.code.starts_with("KV:Engine:") || code.code.starts_with("KV:Cloud:") {
        StorageErrorClass::Engine
    } else {
        match error.0.as_ref() {
            crate::storage::ErrorInner::Kv(_) => StorageErrorClass::Kv,
            crate::storage::ErrorInner::Txn(_) => StorageErrorClass::Transaction,
            crate::storage::ErrorInner::Engine(_)
            | crate::storage::ErrorInner::CloudKvEngine(_) => StorageErrorClass::Engine,
            crate::storage::ErrorInner::Io(_) => StorageErrorClass::Io,
            crate::storage::ErrorInner::Closed => StorageErrorClass::Unavailable,
            _ => StorageErrorClass::Other,
        }
    }
}

fn storage_error_is_undetermined(error: &crate::storage::Error) -> bool {
    storage_error_inner_is_undetermined(error.0.as_ref())
}

fn storage_error_inner_is_undetermined(error: &crate::storage::ErrorInner) -> bool {
    matches!(
        error,
        crate::storage::ErrorInner::Kv(error)
            if matches!(&*error.0, tikv_kv::ErrorInner::Undetermined(_))
    )
}

fn storage_error_is_duplicate_key(error: &crate::storage::Error) -> bool {
    storage_error_inner_is_duplicate_key(error.0.as_ref())
}

fn storage_error_inner_is_duplicate_key(error: &crate::storage::ErrorInner) -> bool {
    let crate::storage::ErrorInner::Txn(error) = error else {
        return false;
    };
    let crate::storage::txn::ErrorInner::Mvcc(error) = error.0.as_ref() else {
        return false;
    };
    matches!(
        error.0.as_ref(),
        crate::storage::mvcc::ErrorInner::AlreadyExist { .. }
    )
}

fn storage_error_is_lock_wait_timeout(error: &crate::storage::Error) -> bool {
    storage_error_inner_is_lock_wait_timeout(error.0.as_ref())
}

fn storage_error_snapshot_lock(error: &crate::storage::Error) -> bool {
    storage_error_inner_snapshot_lock(error.0.as_ref())
}

fn storage_error_inner_snapshot_lock(error: &crate::storage::ErrorInner) -> bool {
    let lock = match error {
        crate::storage::ErrorInner::Txn(error) => match error.0.as_ref() {
            crate::storage::txn::ErrorInner::Mvcc(error) => match error.0.as_ref() {
                crate::storage::mvcc::ErrorInner::KeyIsLocked(lock) => Some(lock),
                _ => None,
            },
            crate::storage::txn::ErrorInner::Engine(error) => match error.0.as_ref() {
                tikv_kv::ErrorInner::KeyIsLocked(lock) => Some(lock),
                _ => None,
            },
            _ => None,
        },
        crate::storage::ErrorInner::Kv(error) => match error.0.as_ref() {
            tikv_kv::ErrorInner::KeyIsLocked(lock) => Some(lock),
            _ => None,
        },
        _ => None,
    };
    lock.is_some_and(is_retryable_snapshot_lock_info)
}

fn is_retryable_snapshot_lock_info(lock: &LockInfo) -> bool {
    !matches!(
        lock.get_lock_type(),
        Op::PessimisticLock | Op::SharedPessimisticLock
    )
}

fn storage_error_inner_is_lock_wait_timeout(error: &crate::storage::ErrorInner) -> bool {
    let crate::storage::ErrorInner::Txn(error) = error else {
        return false;
    };
    let crate::storage::txn::ErrorInner::Mvcc(error) = error.0.as_ref() else {
        return false;
    };
    matches!(
        error.0.as_ref(),
        crate::storage::mvcc::ErrorInner::KeyIsLocked(_)
    )
}

fn storage_error_is_deadlock(error: &crate::storage::Error) -> bool {
    storage_error_inner_is_deadlock(error.0.as_ref())
}

fn storage_error_inner_is_deadlock(error: &crate::storage::ErrorInner) -> bool {
    let crate::storage::ErrorInner::Txn(error) = error else {
        return false;
    };
    let crate::storage::txn::ErrorInner::Mvcc(error) = error.0.as_ref() else {
        return false;
    };
    matches!(
        error.0.as_ref(),
        crate::storage::mvcc::ErrorInner::Deadlock { .. }
    )
}

fn storage_error_pessimistic_retry_commit_ts(error: &crate::storage::Error) -> Option<TimeStamp> {
    storage_error_inner_pessimistic_retry_commit_ts(error.0.as_ref())
}

fn storage_error_inner_pessimistic_retry_commit_ts(
    error: &crate::storage::ErrorInner,
) -> Option<TimeStamp> {
    let crate::storage::ErrorInner::Txn(error) = error else {
        return None;
    };
    let crate::storage::txn::ErrorInner::Mvcc(error) = error.0.as_ref() else {
        return None;
    };
    let crate::storage::mvcc::ErrorInner::WriteConflict {
        conflict_commit_ts,
        reason,
        ..
    } = error.0.as_ref()
    else {
        return None;
    };
    (*reason == kvproto::kvrpcpb::WriteConflictReason::PessimisticRetry)
        .then_some(*conflict_commit_ts)
}

impl Display for Error {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => formatter.write_str("local transactions are disabled"),
            Self::NotReady { state } => write!(formatter, "local transaction runtime is {state:?}"),
            Self::InvalidConfiguration { reason } => {
                write!(
                    formatter,
                    "invalid local transaction configuration: {reason:?}"
                )
            }
            Self::InvalidState { state, operation } => {
                write!(
                    formatter,
                    "operation {operation:?} is invalid in state {state:?}"
                )
            }
            Self::InvalidMode { mode, operation } => {
                write!(
                    formatter,
                    "operation {operation:?} is invalid in mode {mode:?}"
                )
            }
            Self::InvalidPessimisticLock { reason } => {
                write!(formatter, "invalid pessimistic lock request: {reason:?}")
            }
            Self::Registry { .. } => formatter.write_str("table group registry rejected request"),
            Self::Pd { .. } => formatter.write_str("PD lease request failed"),
            Self::Storage { .. } => formatter.write_str("local storage operation failed"),
            Self::StorageShared { .. } => formatter.write_str("local storage operation failed"),
            Self::RegionUnavailable => {
                formatter.write_str("local Region information is unavailable")
            }
            Self::NotLocalLeader => formatter.write_str("Region is not led by this store"),
            Self::StalePin { mismatch } => write!(formatter, "Region pin is stale: {mismatch:?}"),
            Self::KeyOutsideRegion => formatter.write_str("key is outside the pinned Region"),
            Self::InvalidKeyEncoding => formatter.write_str("encoded key is invalid"),
            Self::CatalogKeyRequired => {
                formatter.write_str("catalog transition requires a catalog-family key")
            }
            Self::InvalidRange => formatter.write_str("range is invalid for the pinned Region"),
            Self::Capacity { failure } => {
                write!(formatter, "capacity admission failed: {failure:?}")
            }
            Self::LeaseUnavailable { kind } => write!(formatter, "{kind:?} lease is unavailable"),
            Self::InvalidLease { kind, reason } => {
                write!(formatter, "{kind:?} lease is invalid: {reason:?}")
            }
            Self::LeaseExhausted { kind } => write!(formatter, "{kind:?} lease is exhausted"),
            Self::PrefetchInProgress => {
                formatter.write_str("local transaction lease prefetch is already in progress")
            }
            Self::MeasurementActive => {
                formatter.write_str("local transaction measurement state is busy")
            }
            Self::MeasurementDisabled => {
                formatter.write_str("local transaction measurement is disabled")
            }
            Self::MeasurementEpochMismatch => {
                formatter.write_str("local transaction measurement epoch does not match")
            }
            Self::MeasurementRefill => {
                formatter.write_str("PD lease refill invalidated measurement")
            }
            Self::InvalidSavepoint => formatter.write_str("transaction savepoint is invalid"),
            Self::LimitExceeded {
                limit,
                actual,
                maximum,
            } => write!(
                formatter,
                "{limit:?} limit exceeded: actual {actual}, maximum {maximum}"
            ),
            Self::LocalLockWaitTimeout => formatter.write_str("process-local lock wait timed out"),
            Self::LocalKeyAlreadyExists => {
                formatter.write_str("process-local insert key already exists")
            }
            Self::StrictOnePcFallback => formatter.write_str("strict 1PC fell back"),
            Self::InvalidOnePcCommitTimestamp => {
                formatter.write_str("strict 1PC returned an invalid commit timestamp")
            }
            Self::Undetermined => formatter.write_str("transaction outcome is undetermined"),
            Self::ShuttingDown => formatter.write_str("local transaction runtime is shutting down"),
        }
    }
}

impl Debug for Error {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, formatter)
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Registry { source } => Some(source),
            Self::Pd { source } => Some(source.as_ref()),
            Self::Storage { source } => Some(source.as_ref()),
            Self::StorageShared { source } => Some(source),
            _ => None,
        }
    }
}

impl From<RegistryError> for Error {
    fn from(source: RegistryError) -> Self {
        Self::Registry { source }
    }
}

impl From<pd_client::Error> for Error {
    fn from(source: pd_client::Error) -> Self {
        Self::Pd {
            source: Box::new(source),
        }
    }
}

impl From<crate::storage::Error> for Error {
    fn from(source: crate::storage::Error) -> Self {
        Self::Storage {
            source: Box::new(source),
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_errors_use_fixed_redacted_classes() {
        let mut lock = LockInfo::default();
        lock.set_lock_type(Op::Put);
        let key_is_locked = crate::storage::Error::from(crate::storage::txn::Error::from(
            crate::storage::mvcc::Error::from(crate::storage::mvcc::ErrorInner::KeyIsLocked(lock)),
        ));
        let key_is_locked = Error::from(key_is_locked);
        assert_eq!(
            key_is_locked.storage_error_class(),
            Some(StorageErrorClass::KeyIsLocked)
        );
        assert!(key_is_locked.is_retryable_snapshot_lock());

        let mut pessimistic_lock = LockInfo::default();
        pessimistic_lock.set_lock_type(Op::PessimisticLock);
        let pessimistic_lock = crate::storage::Error::from(crate::storage::txn::Error::from(
            crate::storage::mvcc::Error::from(crate::storage::mvcc::ErrorInner::KeyIsLocked(
                pessimistic_lock,
            )),
        ));
        assert!(!Error::from(pessimistic_lock).is_retryable_snapshot_lock());

        let busy = crate::storage::Error::from(crate::storage::ErrorInner::SchedTooBusy);
        assert_eq!(
            Error::from(busy).storage_error_class(),
            Some(StorageErrorClass::Busy)
        );

        let other = crate::storage::Error::from(crate::storage::ErrorInner::Other(box_err!(
            "sensitive-storage-detail"
        )));
        let other = Error::from(other);
        assert_eq!(other.storage_error_class(), Some(StorageErrorClass::Other));
        assert!(!format!("{other:?}").contains("sensitive-storage-detail"));
    }
}
