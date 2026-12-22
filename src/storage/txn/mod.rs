// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
//! Storage Transactions

pub mod commands;
pub mod flow_controller;
pub mod sched_pool;
pub mod scheduler;
pub mod txn_status_cache;

mod actions;
mod cloud_store;
mod latch;
mod region_latch;
mod store;

mod async_batch_resolve_lock;
#[cfg(feature = "debug-trace-txn-tasks")]
pub mod debug;

use std::{
    error::Error as StdError,
    io::Error as IoError,
    sync::atomic::{AtomicU8, Ordering},
};

use error_code::{self, ErrorCode, ErrorCodeExt};
use kvproto::kvrpcpb::LockInfo;
use thiserror::Error;
use txn_types::{Key, TimeStamp, Value};

use self::async_batch_resolve_lock::AsyncResolveLockTask;
#[cfg(test)]
pub(crate) use self::store::batch_get_with_reschedule;
pub(crate) use self::store::{nextgen_scanned_bytes, scan_with_reschedule};
pub use self::{
    actions::{
        acquire_pessimistic_lock::{acquire_pessimistic_lock, acquire_pessimistic_lock_async},
        cleanup::{cleanup, cleanup_async},
        commit::{commit, commit_async},
        prewrite::{CommitKind, TransactionKind, TransactionProperties, prewrite, prewrite_async},
    },
    cloud_store::{CloudDeltaScanner, CloudStore, CloudStoreScanner, check_locks},
    commands::{Command, RESOLVE_LOCK_BATCH_SIZE},
    latch::{Latches, Lock},
    region_latch::GlobalLatches,
    scheduler::{Scheduler, SchedulerPool},
    store::{
        EntryBatch, FixtureStore, FixtureStoreScanner, Scanner, Store, TxnEntry, TxnEntryScanner,
        TxnEntryStore,
    },
};
use crate::storage::{
    Error as StorageError, Result as StorageResult,
    mvcc::Error as MvccError,
    types::{MvccInfo, PessimisticLockResults, PrewriteResult, SecondaryLocksStatus, TxnStatus},
};

/// The configured intent for in-memory pessimistic locking, before version
/// gating.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum InMemoryPessimisticLockSetting {
    /// Enable automatically once the cluster reaches the default-enable
    /// version.
    Auto = 0,
    /// Keep in-memory pessimistic locking disabled.
    Disabled = 1,
    /// Use the historical explicit-enable version requirement.
    Enabled = 2,
}

impl From<Option<bool>> for InMemoryPessimisticLockSetting {
    fn from(value: Option<bool>) -> Self {
        match value {
            None => Self::Auto,
            Some(false) => Self::Disabled,
            Some(true) => Self::Enabled,
        }
    }
}

/// Shares configuration intent without caching the effective locking mode.
pub struct AtomicInMemoryPessimisticLockSetting(AtomicU8);

impl AtomicInMemoryPessimisticLockSetting {
    /// Creates a shared setting from configuration intent.
    pub fn new(setting: InMemoryPessimisticLockSetting) -> Self {
        Self(AtomicU8::new(setting as u8))
    }

    /// Reads configuration intent; the scheduler applies version gating
    /// separately.
    pub fn load(&self) -> InMemoryPessimisticLockSetting {
        match self.0.load(Ordering::Relaxed) {
            0 => InMemoryPessimisticLockSetting::Auto,
            1 => InMemoryPessimisticLockSetting::Disabled,
            2 => InMemoryPessimisticLockSetting::Enabled,
            _ => unreachable!("invalid in-memory pessimistic lock setting"),
        }
    }

    /// Updates configuration intent for subsequent mode selections.
    pub fn store(&self, setting: InMemoryPessimisticLockSetting) {
        self.0.store(setting as u8, Ordering::Relaxed);
    }
}

/// Process result of a command.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub enum ProcessResult {
    Res,
    AsyncResolveLockTask {
        task: AsyncResolveLockTask,
    },
    MultiRes {
        results: Vec<StorageResult<()>>,
    },
    PrewriteResult {
        result: PrewriteResult,
    },
    MvccKey {
        mvcc: MvccInfo,
    },
    MvccStartTs {
        mvcc: Option<(Key, MvccInfo)>,
    },
    Locks {
        locks: Vec<LockInfo>,
    },
    TxnStatus {
        txn_status: TxnStatus,
    },
    NextCommand {
        cmd: Command,
    },
    Failed {
        err: StorageError,
    },
    PessimisticLockRes {
        res: StorageResult<PessimisticLockResults>,
    },
    SecondaryLocksStatus {
        status: SecondaryLocksStatus,
    },
    RawCompareAndSwapRes {
        previous_value: Option<Value>,
        succeed: bool,
    },
    TxnFileResult,
}

impl ProcessResult {
    pub fn maybe_clone(&self) -> Option<ProcessResult> {
        match self {
            ProcessResult::PessimisticLockRes { res: Ok(r) } => {
                Some(ProcessResult::PessimisticLockRes { res: Ok(r.clone()) })
            }
            _ => None,
        }
    }
}

#[derive(Debug, Error)]
pub enum ErrorInner {
    #[error("{0}")]
    Engine(#[from] crate::storage::kv::Error),

    #[error("{0}")]
    Codec(#[from] tikv_util::codec::Error),

    #[error("{0}")]
    ProtoBuf(#[from] protobuf::error::ProtobufError),

    #[error("{0}")]
    Mvcc(#[from] crate::storage::mvcc::Error),

    #[error("{0:?}")]
    Other(#[from] Box<dyn StdError + Sync + Send>),

    #[error("{0}")]
    Io(#[from] IoError),

    #[error("Invalid transaction tso with start_ts:{start_ts}, commit_ts:{commit_ts}")]
    InvalidTxnTso {
        start_ts: TimeStamp,
        commit_ts: TimeStamp,
    },

    #[error(
        "Request range exceeds bound, request range:[{}, {}), physical bound:[{}, {})",
        .start.as_ref().map(|x| &x[..]).map(log_wrappers::Value::key).map(|x| format!("{:?}", x)).unwrap_or_else(|| "(none)".to_owned()),
        .end.as_ref().map(|x| &x[..]).map(log_wrappers::Value::key).map(|x| format!("{:?}", x)).unwrap_or_else(|| "(none)".to_owned()),
        .lower_bound.as_ref().map(|x| &x[..]).map(log_wrappers::Value::key).map(|x| format!("{:?}", x)).unwrap_or_else(|| "(none)".to_owned()),
        .upper_bound.as_ref().map(|x| &x[..]).map(log_wrappers::Value::key).map(|x| format!("{:?}", x)).unwrap_or_else(|| "(none)".to_owned())
    )]
    InvalidReqRange {
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        lower_bound: Option<Vec<u8>>,
        upper_bound: Option<Vec<u8>>,
    },

    #[error(
        "Prewrite for async commit fails due to potentially stale max timestamp, \
        start_ts: {start_ts}, region_id: {region_id}"
    )]
    MaxTimestampNotSynced { region_id: u64, start_ts: TimeStamp },
    #[error("{0}")]
    InvalidMaxTsUpdate(#[from] concurrency_manager::InvalidMaxTsUpdate),
}

impl ErrorInner {
    pub fn maybe_clone(&self) -> Option<ErrorInner> {
        match *self {
            ErrorInner::Engine(ref e) => e.maybe_clone().map(ErrorInner::Engine),
            ErrorInner::Codec(ref e) => e.maybe_clone().map(ErrorInner::Codec),
            ErrorInner::Mvcc(ref e) => e.maybe_clone().map(ErrorInner::Mvcc),
            ErrorInner::InvalidTxnTso {
                start_ts,
                commit_ts,
            } => Some(ErrorInner::InvalidTxnTso {
                start_ts,
                commit_ts,
            }),
            ErrorInner::InvalidReqRange {
                ref start,
                ref end,
                ref lower_bound,
                ref upper_bound,
            } => Some(ErrorInner::InvalidReqRange {
                start: start.clone(),
                end: end.clone(),
                lower_bound: lower_bound.clone(),
                upper_bound: upper_bound.clone(),
            }),
            ErrorInner::MaxTimestampNotSynced {
                region_id,
                start_ts,
            } => Some(ErrorInner::MaxTimestampNotSynced {
                region_id,
                start_ts,
            }),
            ErrorInner::InvalidMaxTsUpdate(ref e) => {
                Some(ErrorInner::InvalidMaxTsUpdate(e.clone()))
            }
            ErrorInner::Other(_) | ErrorInner::ProtoBuf(_) | ErrorInner::Io(_) => None,
        }
    }
}

#[derive(Debug, Error)]
#[error(transparent)]
pub struct Error(#[from] pub Box<ErrorInner>);

impl Error {
    pub fn maybe_clone(&self) -> Option<Error> {
        self.0.maybe_clone().map(Error::from)
    }
    pub fn from_mvcc<T: Into<MvccError>>(err: T) -> Self {
        let err = err.into();
        Error::from(ErrorInner::Mvcc(err))
    }
}

impl From<kvengine::table::Error> for ErrorInner {
    fn from(err: kvengine::table::Error) -> Self {
        Self::Mvcc(err.into())
    }
}

impl From<ErrorInner> for Error {
    #[inline]
    fn from(e: ErrorInner) -> Self {
        Error(Box::new(e))
    }
}

impl<T: Into<ErrorInner>> From<T> for Error {
    #[inline]
    default fn from(err: T) -> Self {
        let err = err.into();
        err.into()
    }
}

pub type Result<T> = std::result::Result<T, Error>;

impl ErrorCodeExt for Error {
    fn error_code(&self) -> ErrorCode {
        match self.0.as_ref() {
            ErrorInner::Engine(e) => e.error_code(),
            ErrorInner::Codec(e) => e.error_code(),
            ErrorInner::ProtoBuf(_) => error_code::storage::PROTOBUF,
            ErrorInner::Mvcc(e) => e.error_code(),
            ErrorInner::Other(_) => error_code::storage::UNKNOWN,
            ErrorInner::Io(_) => error_code::storage::IO,
            ErrorInner::InvalidTxnTso { .. } => error_code::storage::INVALID_TXN_TSO,
            ErrorInner::InvalidReqRange { .. } => error_code::storage::INVALID_REQ_RANGE,
            ErrorInner::MaxTimestampNotSynced { .. } => {
                error_code::storage::MAX_TIMESTAMP_NOT_SYNCED
            }
            ErrorInner::InvalidMaxTsUpdate { .. } => error_code::storage::INVALID_MAX_TS_UPDATE,
        }
    }
}

pub mod tests {
    pub use actions::{
        acquire_pessimistic_lock::tests::{
            must_err as must_acquire_pessimistic_lock_err,
            must_err_return_value as must_acquire_pessimistic_lock_return_value_err,
            must_pessimistic_locked, must_succeed as must_acquire_pessimistic_lock,
            must_succeed_for_large_txn as must_acquire_pessimistic_lock_for_large_txn,
            must_succeed_impl as must_acquire_pessimistic_lock_impl,
            must_succeed_return_value as must_acquire_pessimistic_lock_return_value,
            must_succeed_with_ttl as must_acquire_pessimistic_lock_with_ttl,
        },
        cleanup::tests::{must_err as must_cleanup_err, must_succeed as must_cleanup},
        commit::tests::{
            must_err as must_commit_err, must_succeed as must_commit,
            must_succeed_on_region as must_commit_on_region,
        },
        prewrite::tests::{
            try_pessimistic_prewrite_check_not_exists, try_prewrite_check_not_exists,
            try_prewrite_insert,
        },
        tests::*,
    };

    use super::*;
}
