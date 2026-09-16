// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
//! Types for storage related errors and associated helper methods.
use std::{
    convert::TryFrom,
    error::Error as StdError,
    fmt::{self, Debug, Display, Formatter},
    io::Error as IoError,
    sync::Arc,
};

#[cfg(feature = "api-v3-only")]
use api_version::ActiveLayout;
use error_code::{self, ErrorCode, ErrorCodeExt};
use kvproto::{deadlock, errorpb, kvrpcpb, kvrpcpb::ApiVersion};
use thiserror::Error;
use tikv_util::{
    deadline::{DeadlineError, set_deadline_exceeded_busy_error},
    metrics::{ServerIsBusyType, new_server_is_busy},
};
use txn_types::{KvPair, TimeStamp};

use crate::storage::{
    CommandKind, Result,
    kv::{self, Error as KvError, ErrorInner as KvErrorInner},
    mvcc::{Error as MvccError, ErrorInner as MvccErrorInner},
    txn::{self, Error as TxnError, ErrorInner as TxnErrorInner},
};

#[derive(Debug, Error)]
/// Detailed errors for storage operations. This enum also unifies code for
/// basic error handling functionality in a single place instead of being spread
/// out.
pub enum ErrorInner {
    #[error("{0}")]
    Kv(#[from] kv::Error),

    #[error("{0}")]
    Txn(#[from] txn::Error),

    #[error("{0}")]
    Engine(#[from] engine_traits::Error),

    #[error{"{0}"}]
    CloudKvEngine(#[from] kvengine::Error),

    #[error("storage is closed.")]
    Closed,

    #[error("{0}")]
    Other(#[from] Box<dyn StdError + Send + Sync>),

    #[error("{0}")]
    Io(#[from] IoError),

    #[error("scheduler is too busy")]
    SchedTooBusy,

    #[error("gc worker is too busy")]
    GcWorkerTooBusy,

    #[error("max key size exceeded, size: {}, limit: {}", .size, .limit)]
    KeyTooLarge { size: usize, limit: usize },

    #[error("invalid cf name: {0}")]
    InvalidCf(String),

    #[error("cf is deprecated in API V2, cf name: {0}")]
    CfDeprecated(String),

    #[error("ttl is not enabled, but get put request with ttl")]
    TtlNotEnabled,

    #[error("Deadline is exceeded")]
    DeadlineExceeded,

    #[error("The length of ttls does not equal to the length of pairs")]
    TtlLenNotEqualsToPairs,

    #[error("Api version in request does not match with TiKV storage, cmd: {:?}, storage: {:?}, request: {:?}", .cmd, .storage_api_version, .req_api_version)]
    ApiVersionNotMatched {
        cmd: CommandKind,
        storage_api_version: ApiVersion,
        req_api_version: ApiVersion,
    },

    #[error("Key mode mismatched with the request mode, cmd: {:?}, storage: {:?}, key: {}", .cmd, .storage_api_version, .key)]
    InvalidKeyMode {
        cmd: CommandKind,
        storage_api_version: ApiVersion,
        key: String,
    },

    #[error("Key mode mismatched with the request mode, cmd: {:?}, storage: {:?}, range: {:?}", .cmd, .storage_api_version, .range)]
    InvalidKeyRangeMode {
        cmd: CommandKind,
        storage_api_version: ApiVersion,
        range: (Option<String>, Option<String>),
    },
}

impl ErrorInner {
    pub fn invalid_key_mode(cmd: CommandKind, storage_api_version: ApiVersion, key: &[u8]) -> Self {
        ErrorInner::InvalidKeyMode {
            cmd,
            storage_api_version,
            key: log_wrappers::hex_encode_upper(key),
        }
    }

    pub fn invalid_key_range_mode(
        cmd: CommandKind,
        storage_api_version: ApiVersion,
        range: (Option<&[u8]>, Option<&[u8]>),
    ) -> Self {
        ErrorInner::InvalidKeyRangeMode {
            cmd,
            storage_api_version,
            range: (
                range.0.map(log_wrappers::hex_encode_upper),
                range.1.map(log_wrappers::hex_encode_upper),
            ),
        }
    }
}

impl From<DeadlineError> for ErrorInner {
    fn from(_: DeadlineError) -> Self {
        ErrorInner::DeadlineExceeded
    }
}

/// Errors for storage module. Wrapper type of `ErrorInner`.
#[derive(Debug, Error)]
#[error(transparent)]
pub struct Error(#[from] pub Box<ErrorInner>);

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

impl ErrorCodeExt for Error {
    fn error_code(&self) -> ErrorCode {
        match self.0.as_ref() {
            ErrorInner::Kv(e) => e.error_code(),
            ErrorInner::Txn(e) => e.error_code(),
            ErrorInner::Engine(e) => e.error_code(),
            ErrorInner::CloudKvEngine(_) => error_code::engine::ENGINE,
            ErrorInner::Closed => error_code::storage::CLOSED,
            ErrorInner::Other(_) => error_code::storage::UNKNOWN,
            ErrorInner::Io(_) => error_code::storage::IO,
            ErrorInner::SchedTooBusy => error_code::storage::SCHED_TOO_BUSY,
            ErrorInner::GcWorkerTooBusy => error_code::storage::GC_WORKER_TOO_BUSY,
            ErrorInner::KeyTooLarge { .. } => error_code::storage::KEY_TOO_LARGE,
            ErrorInner::InvalidCf(_) => error_code::storage::INVALID_CF,
            ErrorInner::CfDeprecated(_) => error_code::storage::CF_DEPRECATED,
            ErrorInner::TtlNotEnabled => error_code::storage::TTL_NOT_ENABLED,
            ErrorInner::DeadlineExceeded => error_code::storage::DEADLINE_EXCEEDED,
            ErrorInner::TtlLenNotEqualsToPairs => error_code::storage::TTL_LEN_NOT_EQUALS_TO_PAIRS,
            ErrorInner::ApiVersionNotMatched { .. } => error_code::storage::API_VERSION_NOT_MATCHED,
            ErrorInner::InvalidKeyMode { .. } => error_code::storage::INVALID_KEY_MODE,
            ErrorInner::InvalidKeyRangeMode { .. } => error_code::storage::INVALID_KEY_MODE,
        }
    }
}

/// Tags of errors for storage module.
pub enum ErrorHeaderKind {
    NotLeader,
    RegionNotFound,
    KeyNotInRegion,
    EpochNotMatch,
    ServerIsBusy,
    StaleCommand,
    StoreNotMatch,
    RaftEntryTooLarge,
    BucketsVersionNotMatch,
    Other,
}

impl ErrorHeaderKind {
    /// TODO: This function is only used for bridging existing & legacy metric
    /// tags. It should be removed once Coprocessor starts using new static
    /// metrics.
    pub fn get_str(&self) -> &'static str {
        match *self {
            ErrorHeaderKind::NotLeader => "not_leader",
            ErrorHeaderKind::RegionNotFound => "region_not_found",
            ErrorHeaderKind::KeyNotInRegion => "key_not_in_region",
            ErrorHeaderKind::EpochNotMatch => "epoch_not_match",
            ErrorHeaderKind::ServerIsBusy => "server_is_busy",
            ErrorHeaderKind::StaleCommand => "stale_command",
            ErrorHeaderKind::StoreNotMatch => "store_not_match",
            ErrorHeaderKind::RaftEntryTooLarge => "raft_entry_too_large",
            ErrorHeaderKind::BucketsVersionNotMatch => "buckets_version_not_match",
            ErrorHeaderKind::Other => "other",
        }
    }
}

impl Display for ErrorHeaderKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.get_str())
    }
}

const SCHEDULER_IS_BUSY: &str = "scheduler is busy";
const GC_WORKER_IS_BUSY: &str = "gc worker is busy";

/// Get the `ErrorHeaderKind` enum that corresponds to the error in the protobuf
/// message. Returns `ErrorHeaderKind::Other` if no match found.
pub fn get_error_kind_from_header(header: &errorpb::Error) -> ErrorHeaderKind {
    if header.has_not_leader() {
        ErrorHeaderKind::NotLeader
    } else if header.has_region_not_found() {
        ErrorHeaderKind::RegionNotFound
    } else if header.has_key_not_in_region() {
        ErrorHeaderKind::KeyNotInRegion
    } else if header.has_epoch_not_match() {
        ErrorHeaderKind::EpochNotMatch
    } else if header.has_server_is_busy() {
        ErrorHeaderKind::ServerIsBusy
    } else if header.has_stale_command() {
        ErrorHeaderKind::StaleCommand
    } else if header.has_store_not_match() {
        ErrorHeaderKind::StoreNotMatch
    } else if header.has_raft_entry_too_large() {
        ErrorHeaderKind::RaftEntryTooLarge
    } else if header.has_bucket_version_not_match() {
        ErrorHeaderKind::BucketsVersionNotMatch
    } else {
        ErrorHeaderKind::Other
    }
}

/// Get the metric tag of the error in the protobuf message.
/// Returns "other" if no match found.
pub fn get_tag_from_header(header: &errorpb::Error) -> &'static str {
    get_error_kind_from_header(header).get_str()
}

pub fn extract_region_error_from_error(e: &Error) -> Option<errorpb::Error> {
    match e {
        // TODO: use `Error::cause` instead.
        Error(box ErrorInner::Kv(KvError(box KvErrorInner::Request(ref e))))
        | Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Engine(KvError(
            box KvErrorInner::Request(ref e),
        )))))
        | Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::Kv(KvError(box KvErrorInner::Request(ref e))),
        ))))) => Some(e.to_owned()),
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::MaxTimestampNotSynced {
            ..
        }))) => {
            let mut err = errorpb::Error::default();
            err.set_max_timestamp_not_synced(Default::default());
            Some(err)
        }
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::InvalidMaxTsUpdate(
            invalid_max_ts_update,
        )))) => {
            let mut err = errorpb::Error::default();
            err.set_message(invalid_max_ts_update.to_string());
            Some(err)
        }
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::InvalidMaxTsUpdate(invalid_max_ts_update),
        ))))) => {
            let mut err = errorpb::Error::default();
            err.set_message(invalid_max_ts_update.to_string());
            Some(err)
        }
        Error(box ErrorInner::Kv(KvError(box KvErrorInner::Undetermined(message)))) => {
            let mut err = errorpb::Error::default();
            err.undetermined_result
                .set_default()
                .set_message(message.clone());
            Some(err)
        }
        Error(box ErrorInner::SchedTooBusy) => {
            let mut err = errorpb::Error::default();
            err.set_server_is_busy(new_server_is_busy(
                ServerIsBusyType::Scheduler,
                SCHEDULER_IS_BUSY,
            ));
            Some(err)
        }
        Error(box ErrorInner::GcWorkerTooBusy) => {
            let mut err = errorpb::Error::default();
            err.set_server_is_busy(new_server_is_busy(
                ServerIsBusyType::GcWorker,
                GC_WORKER_IS_BUSY,
            ));
            Some(err)
        }
        Error(box ErrorInner::Closed) => {
            // TiKV is closing, return an RegionError to tell the client that this region is
            // unavailable temporarily, the client should retry the request in other TiKVs.
            let mut err = errorpb::Error::default();
            err.set_message("TiKV is Closing".to_string());
            Some(err)
        }
        Error(box ErrorInner::DeadlineExceeded) => {
            let mut err = errorpb::Error::default();
            err.set_message(e.to_string());
            set_deadline_exceeded_busy_error(&mut err);
            Some(err)
        }
        _ => None,
    }
}

pub fn extract_region_error<T>(res: &Result<T>) -> Option<errorpb::Error> {
    match res {
        Ok(_) => None,
        Err(e) => extract_region_error_from_error(e),
    }
}

pub fn extract_committed(err: &Error) -> Option<TimeStamp> {
    match *err {
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::Committed { commit_ts, .. },
        ))))) => Some(commit_ts),
        _ => None,
    }
}

#[cfg(feature = "api-v3-only")]
fn strip_v3_txn_prefix_with_expected_prefix(key: &mut Vec<u8>, expected_prefix: Option<&[u8]>) {
    const LEGACY_DEFAULT_TXN_PREFIX: [u8; api_version::api_v2::KEYSPACE_PREFIX_LEN] =
        [api_version::api_v2::TXN_KEY_PREFIX, 0, 0, 0];

    if let Some(prefix) = expected_prefix {
        if key.starts_with(prefix) {
            key.drain(..ActiveLayout::PREFIX_LEN);
        }
        // CloudStore may consume the APIV3 physical prefix before returning a
        // scan key while retaining its internal legacy default TxnKV prefix.
        // The request-scoped prefix proves this is an APIV3 response path, so
        // remove that storage prefix whether it was nested or returned alone.
        if key.starts_with(&LEGACY_DEFAULT_TXN_PREFIX) {
            key.drain(..api_version::api_v2::KEYSPACE_PREFIX_LEN);
        }
    } else if ActiveLayout::parse_keyspace_identity(key)
        .map(|identity| identity.namespace_id().get() != 0 && !identity.keyspace_id().is_default())
        .unwrap_or(false)
    {
        key.drain(..ActiveLayout::PREFIX_LEN);
    }
}

#[cfg(not(feature = "api-v3-only"))]
#[allow(clippy::ptr_arg)]
fn strip_v3_txn_prefix_with_expected_prefix(_key: &mut Vec<u8>, _expected_prefix: Option<&[u8]>) {}

fn normalize_lock_info_keys(lock_info: &mut kvrpcpb::LockInfo, expected_prefix: Option<&[u8]>) {
    strip_v3_txn_prefix_with_expected_prefix(lock_info.mut_key(), expected_prefix);
    strip_v3_txn_prefix_with_expected_prefix(lock_info.mut_primary_lock(), expected_prefix);
    for secondary in lock_info.mut_secondaries().iter_mut() {
        strip_v3_txn_prefix_with_expected_prefix(secondary, expected_prefix);
    }
}

pub fn normalize_lock_infos_for_api_v3(lock_infos: &mut [kvrpcpb::LockInfo]) {
    normalize_lock_infos_for_api_v3_with_prefix(lock_infos, None)
}

pub fn normalize_lock_infos_for_api_v3_with_prefix(
    lock_infos: &mut [kvrpcpb::LockInfo],
    expected_prefix: Option<&[u8]>,
) {
    for lock_info in lock_infos {
        normalize_lock_info_keys(lock_info, expected_prefix);
    }
}

pub fn normalize_txn_key_for_api_v3(key: &mut Vec<u8>) {
    normalize_txn_key_for_api_v3_with_prefix(key, None)
}

pub fn normalize_txn_key_for_api_v3_with_prefix(key: &mut Vec<u8>, expected_prefix: Option<&[u8]>) {
    strip_v3_txn_prefix_with_expected_prefix(key, expected_prefix);
}

pub fn normalize_mvcc_info_for_api_v3(info: &mut kvrpcpb::MvccInfo) {
    normalize_mvcc_info_for_api_v3_with_prefix(info, None)
}

pub fn normalize_mvcc_info_for_api_v3_with_prefix(
    info: &mut kvrpcpb::MvccInfo,
    expected_prefix: Option<&[u8]>,
) {
    if info.has_lock() {
        let lock = info.mut_lock();
        strip_v3_txn_prefix_with_expected_prefix(lock.mut_primary(), expected_prefix);
        for secondary in lock.mut_secondaries().iter_mut() {
            strip_v3_txn_prefix_with_expected_prefix(secondary, expected_prefix);
        }
    }
}

fn normalize_wait_for_entry_keys(
    entry: &mut deadlock::WaitForEntry,
    expected_prefix: Option<&[u8]>,
) {
    strip_v3_txn_prefix_with_expected_prefix(entry.mut_key(), expected_prefix);
}

fn normalize_key_error_keys(key_error: &mut kvrpcpb::KeyError, expected_prefix: Option<&[u8]>) {
    if key_error.has_locked() {
        normalize_lock_info_keys(key_error.mut_locked(), expected_prefix);
    }
    if key_error.has_conflict() {
        let conflict = key_error.mut_conflict();
        strip_v3_txn_prefix_with_expected_prefix(conflict.mut_key(), expected_prefix);
        strip_v3_txn_prefix_with_expected_prefix(conflict.mut_primary(), expected_prefix);
    }
    if key_error.has_already_exist() {
        strip_v3_txn_prefix_with_expected_prefix(
            key_error.mut_already_exist().mut_key(),
            expected_prefix,
        );
    }
    if key_error.has_deadlock() {
        let deadlock = key_error.mut_deadlock();
        strip_v3_txn_prefix_with_expected_prefix(deadlock.mut_lock_key(), expected_prefix);
        strip_v3_txn_prefix_with_expected_prefix(deadlock.mut_deadlock_key(), expected_prefix);
        for entry in deadlock.mut_wait_chain().iter_mut() {
            normalize_wait_for_entry_keys(entry, expected_prefix);
        }
    }
    if key_error.has_commit_ts_expired() {
        strip_v3_txn_prefix_with_expected_prefix(
            key_error.mut_commit_ts_expired().mut_key(),
            expected_prefix,
        );
    }
    if key_error.has_txn_not_found() {
        strip_v3_txn_prefix_with_expected_prefix(
            key_error.mut_txn_not_found().mut_primary_key(),
            expected_prefix,
        );
    }
    if key_error.has_assertion_failed() {
        strip_v3_txn_prefix_with_expected_prefix(
            key_error.mut_assertion_failed().mut_key(),
            expected_prefix,
        );
    }
    if key_error.has_primary_mismatch() {
        normalize_lock_info_keys(
            key_error.mut_primary_mismatch().mut_lock_info(),
            expected_prefix,
        );
    }
}

pub fn extract_key_error(err: &Error) -> kvrpcpb::KeyError {
    extract_key_error_with_prefix(err, None)
}

pub fn extract_key_error_with_prefix(
    err: &Error,
    expected_prefix: Option<&[u8]>,
) -> kvrpcpb::KeyError {
    let mut key_error = kvrpcpb::KeyError::default();
    match err {
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::KeyIsLocked(info),
        )))))
        | Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Engine(KvError(
            box KvErrorInner::KeyIsLocked(info),
        )))))
        | Error(box ErrorInner::Kv(KvError(box KvErrorInner::KeyIsLocked(info)))) => {
            key_error.set_locked(info.clone());
        }
        // failed in prewrite or pessimistic lock
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::WriteConflict {
                start_ts,
                conflict_start_ts,
                conflict_commit_ts,
                key,
                primary,
                reason,
            },
        ))))) => {
            let mut write_conflict = kvrpcpb::WriteConflict::default();
            write_conflict.set_start_ts(start_ts.into_inner());
            write_conflict.set_conflict_ts(conflict_start_ts.into_inner());
            write_conflict.set_conflict_commit_ts(conflict_commit_ts.into_inner());
            write_conflict.set_key(key.to_owned());
            write_conflict.set_primary(primary.to_owned());
            write_conflict.set_reason(reason.to_owned());
            key_error.set_conflict(write_conflict);
            // for compatibility with older versions.
            key_error.set_retryable(format!("{:?}", err));
        }
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::AlreadyExist { key },
        ))))) => {
            let mut exist = kvrpcpb::AlreadyExist::default();
            exist.set_key(key.clone());
            key_error.set_already_exist(exist);
        }
        // failed in commit
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::TxnLockNotFound { .. },
        ))))) => {
            warn!("txn conflicts"; "err" => ?err);
            key_error.set_retryable(format!("{:?}", err));
        }
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::TxnNotFound { start_ts, key },
        ))))) => {
            let mut txn_not_found = kvrpcpb::TxnNotFound::default();
            txn_not_found.set_start_ts(start_ts.into_inner());
            txn_not_found.set_primary_key(key.to_owned());
            key_error.set_txn_not_found(txn_not_found);
        }
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::Deadlock {
                lock_ts,
                lock_key,
                deadlock_key_hash,
                wait_chain,
                ..
            },
        ))))) => {
            warn!("txn deadlocks"; "err" => ?err);
            let mut deadlock = kvrpcpb::Deadlock::default();
            deadlock.set_lock_ts(lock_ts.into_inner());
            deadlock.set_lock_key(lock_key.to_owned());
            deadlock.set_deadlock_key_hash(*deadlock_key_hash);
            deadlock.set_wait_chain(wait_chain.clone().into());
            key_error.set_deadlock(deadlock);
        }
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::LockUpgradeConflict {
                start_ts,
                owner_start_ts,
                key,
                reason,
            },
        ))))) => {
            let mut conflict = kvrpcpb::LockUpgradeConflict::default();
            conflict.set_key(key.to_owned());
            conflict.set_start_ts(start_ts.into_inner());
            conflict.set_owner_start_ts(owner_start_ts.into_inner());
            conflict.set_reason(reason.to_owned());
            key_error.set_lock_upgrade_conflict(conflict);
        }
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::SharedLockLost { start_ts, key },
        ))))) => {
            let mut shared_lock_lost = kvrpcpb::SharedLockLost::default();
            shared_lock_lost.set_key(key.to_owned());
            shared_lock_lost.set_start_ts(start_ts.into_inner());
            key_error.set_shared_lock_lost(shared_lock_lost);
        }
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::CommitTsExpired {
                start_ts,
                commit_ts,
                key,
                min_commit_ts,
            },
        ))))) => {
            let mut commit_ts_expired = kvrpcpb::CommitTsExpired::default();
            commit_ts_expired.set_start_ts(start_ts.into_inner());
            commit_ts_expired.set_attempted_commit_ts(commit_ts.into_inner());
            commit_ts_expired.set_key(key.to_owned());
            commit_ts_expired.set_min_commit_ts(min_commit_ts.into_inner());
            key_error.set_commit_ts_expired(commit_ts_expired);
        }
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::CommitTsTooLarge { min_commit_ts, .. },
        ))))) => {
            let mut commit_ts_too_large = kvrpcpb::CommitTsTooLarge::default();
            commit_ts_too_large.set_commit_ts(min_commit_ts.into_inner());
            key_error.set_commit_ts_too_large(commit_ts_too_large);
        }
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::AssertionFailed {
                start_ts,
                key,
                assertion,
                existing_start_ts,
                existing_commit_ts,
            },
        ))))) => {
            let mut assertion_failed = kvrpcpb::AssertionFailed::default();
            assertion_failed.set_start_ts(start_ts.into_inner());
            assertion_failed.set_key(key.to_owned());
            assertion_failed.set_assertion(*assertion);
            assertion_failed.set_existing_start_ts(existing_start_ts.into_inner());
            assertion_failed.set_existing_commit_ts(existing_commit_ts.into_inner());
            key_error.set_assertion_failed(assertion_failed);
        }
        Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::PrimaryMismatch(lock_info),
        ))))) => {
            let mut primary_mismatch = kvrpcpb::PrimaryMismatch::default();
            primary_mismatch.set_lock_info(lock_info.clone());
            key_error.set_primary_mismatch(primary_mismatch);
        }
        _ => {
            error!(?*err; "txn aborts");
            key_error.set_abort(format!("{:?}", err));
        }
    }
    normalize_key_error_keys(&mut key_error, expected_prefix);
    key_error
}

pub fn extract_kv_pairs(res: Result<Vec<Result<KvPair>>>) -> Vec<kvrpcpb::KvPair> {
    extract_kv_pairs_with_prefix(res, None)
}

pub fn extract_kv_pairs_with_prefix(
    res: Result<Vec<Result<KvPair>>>,
    expected_prefix: Option<&[u8]>,
) -> Vec<kvrpcpb::KvPair> {
    match res {
        Ok(res) => map_kv_pairs_with_prefix(res, expected_prefix),
        Err(e) => {
            let mut pair = kvrpcpb::KvPair::default();
            pair.set_error(extract_key_error_with_prefix(&e, expected_prefix));
            vec![pair]
        }
    }
}

pub fn map_kv_pairs(r: Vec<Result<KvPair>>) -> Vec<kvrpcpb::KvPair> {
    map_kv_pairs_with_prefix(r, None)
}

pub fn map_kv_pairs_with_prefix(
    r: Vec<Result<KvPair>>,
    expected_prefix: Option<&[u8]>,
) -> Vec<kvrpcpb::KvPair> {
    r.into_iter()
        .map(|r| match r {
            Ok((mut key, value)) => {
                normalize_txn_key_for_api_v3_with_prefix(&mut key, expected_prefix);
                let mut pair = kvrpcpb::KvPair::default();
                pair.set_key(key);
                pair.set_value(value);
                pair
            }
            Err(e) => {
                let mut pair = kvrpcpb::KvPair::default();
                pair.set_error(extract_key_error_with_prefix(&e, expected_prefix));
                pair
            }
        })
        .collect()
}

pub fn extract_key_errors(res: Result<Vec<Result<()>>>) -> Vec<kvrpcpb::KeyError> {
    extract_key_errors_with_prefix(res, None)
}

pub fn extract_key_errors_with_prefix(
    res: Result<Vec<Result<()>>>,
    expected_prefix: Option<&[u8]>,
) -> Vec<kvrpcpb::KeyError> {
    match res {
        Ok(res) => res
            .into_iter()
            .filter_map(|x| match x {
                Err(e) => Some(extract_key_error_with_prefix(&e, expected_prefix)),
                Ok(_) => None,
            })
            .collect(),
        Err(e) => vec![extract_key_error_with_prefix(&e, expected_prefix)],
    }
}

/// The shared version of [`Error`]. In some cases, it's necessary to pass a
/// single error to more than one requests, since the inner error doesn't
/// support cloning.
#[derive(Debug, Clone, Error)]
#[error(transparent)]
pub struct SharedError(pub Arc<Error>);

impl SharedError {
    pub fn inner(&self) -> &ErrorInner {
        &self.0.0
    }
}

impl From<ErrorInner> for SharedError {
    fn from(e: ErrorInner) -> Self {
        Self(Arc::new(Error::from(e)))
    }
}

impl From<Error> for SharedError {
    fn from(e: Error) -> Self {
        Self(Arc::new(e))
    }
}

/// Tries to convert the shared error to owned one. It can success only when
/// it's the only reference to the error.
impl TryFrom<SharedError> for Error {
    type Error = ();

    fn try_from(e: SharedError) -> std::result::Result<Self, Self::Error> {
        Arc::try_unwrap(e.0).map_err(|_| ())
    }
}

#[cfg(test)]
mod test {
    use kvproto::kvrpcpb::{LockUpgradeConflictReason, WriteConflictReason};

    use super::*;

    #[cfg(feature = "api-v3-only")]
    fn prefixed_v3_key(user_key: &[u8]) -> Vec<u8> {
        use api_version::{KeyspaceId, KeyspaceIdentity, NamespaceId};

        let identity = KeyspaceIdentity::new(NamespaceId::new(1), KeyspaceId::new(7).unwrap());
        let mut key = ActiveLayout::txn_keyspace_prefix(identity);
        key.extend_from_slice(user_key);
        key
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_normalize_key_error_keys_strips_v3_txn_prefix() {
        let mut key_error = kvrpcpb::KeyError::default();

        let mut locked = kvrpcpb::LockInfo::default();
        locked.set_key(prefixed_v3_key(b"lock"));
        locked.set_primary_lock(prefixed_v3_key(b"primary"));
        locked.mut_secondaries().push(prefixed_v3_key(b"secondary"));
        key_error.set_locked(locked);

        let mut conflict = kvrpcpb::WriteConflict::default();
        conflict.set_key(prefixed_v3_key(b"conflict"));
        conflict.set_primary(prefixed_v3_key(b"conflict-primary"));
        key_error.set_conflict(conflict);

        let mut deadlock = kvrpcpb::Deadlock::default();
        deadlock.set_lock_key(prefixed_v3_key(b"deadlock-lock"));
        deadlock.set_deadlock_key(prefixed_v3_key(b"deadlock-key"));
        let mut wait_for = deadlock::WaitForEntry::default();
        wait_for.set_key(prefixed_v3_key(b"wait-for"));
        deadlock.mut_wait_chain().push(wait_for);
        key_error.set_deadlock(deadlock);

        let mut txn_not_found = kvrpcpb::TxnNotFound::default();
        txn_not_found.set_primary_key(prefixed_v3_key(b"txn-primary"));
        key_error.set_txn_not_found(txn_not_found);

        normalize_key_error_keys(&mut key_error, None);

        let locked = key_error.get_locked();
        assert_eq!(locked.get_key(), b"lock");
        assert_eq!(locked.get_primary_lock(), b"primary");
        assert_eq!(locked.get_secondaries(), &[b"secondary".to_vec()]);
        assert_eq!(key_error.get_conflict().get_key(), b"conflict");
        assert_eq!(key_error.get_conflict().get_primary(), b"conflict-primary");
        assert_eq!(key_error.get_deadlock().get_lock_key(), b"deadlock-lock");
        assert_eq!(key_error.get_deadlock().get_deadlock_key(), b"deadlock-key");
        assert_eq!(
            key_error.get_deadlock().get_wait_chain()[0].get_key(),
            b"wait-for"
        );
        assert_eq!(
            key_error.get_txn_not_found().get_primary_key(),
            b"txn-primary"
        );
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_normalize_lock_infos_for_api_v3_strips_v3_txn_prefix() {
        let mut lock = kvrpcpb::LockInfo::default();
        lock.set_key(prefixed_v3_key(b"key"));
        lock.set_primary_lock(prefixed_v3_key(b"primary"));
        lock.mut_secondaries().push(prefixed_v3_key(b"secondary"));

        let mut locks = vec![lock];
        normalize_lock_infos_for_api_v3(&mut locks);

        assert_eq!(locks[0].get_key(), b"key");
        assert_eq!(locks[0].get_primary_lock(), b"primary");
        assert_eq!(locks[0].get_secondaries(), &[b"secondary".to_vec()]);
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_normalize_mvcc_info_for_api_v3_strips_v3_txn_prefix() {
        let mut info = kvrpcpb::MvccInfo::default();
        let lock = info.mut_lock();
        lock.set_primary(prefixed_v3_key(b"primary"));
        lock.mut_secondaries().push(prefixed_v3_key(b"secondary"));

        normalize_mvcc_info_for_api_v3(&mut info);

        assert_eq!(info.get_lock().get_primary(), b"primary");
        assert_eq!(info.get_lock().get_secondaries(), &[b"secondary".to_vec()]);
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_normalize_txn_key_for_api_v3_strips_v3_txn_prefix() {
        let mut key = prefixed_v3_key(b"mvcc-key");

        normalize_txn_key_for_api_v3(&mut key);

        assert_eq!(key, b"mvcc-key");
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_normalize_txn_key_for_api_v3_with_prefix_does_not_strip_other_prefix() {
        let expected_prefix =
            ActiveLayout::txn_keyspace_prefix(api_version::KeyspaceIdentity::new(
                api_version::NamespaceId::new(1),
                api_version::KeyspaceId::new(7).unwrap(),
            ));
        let mut key = ActiveLayout::txn_keyspace_prefix(api_version::KeyspaceIdentity::new(
            api_version::NamespaceId::new(1),
            api_version::KeyspaceId::new(8).unwrap(),
        ));
        key.extend_from_slice(b"user-key");
        let original = key.clone();

        normalize_txn_key_for_api_v3_with_prefix(&mut key, Some(&expected_prefix));

        assert_eq!(key, original);
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_map_kv_pairs_with_prefix_strips_v3_txn_prefix_from_success_keys() {
        let expected_prefix =
            ActiveLayout::txn_keyspace_prefix(api_version::KeyspaceIdentity::new(
                api_version::NamespaceId::new(1),
                api_version::KeyspaceId::new(7).unwrap(),
            ));
        let mut key = expected_prefix.clone();
        key.extend_from_slice(b"pair-key");

        let pairs =
            map_kv_pairs_with_prefix(vec![Ok((key, b"value".to_vec()))], Some(&expected_prefix));

        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].get_key(), b"pair-key");
        assert_eq!(pairs[0].get_value(), b"value");
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_map_kv_pairs_with_prefix_strips_nested_default_txn_prefix() {
        let expected_prefix =
            ActiveLayout::txn_keyspace_prefix(api_version::KeyspaceIdentity::new(
                api_version::NamespaceId::new(1),
                api_version::KeyspaceId::new(7).unwrap(),
            ));
        let mut key = expected_prefix.clone();
        key.extend_from_slice(&[api_version::api_v2::TXN_KEY_PREFIX, 0, 0, 0]);
        key.extend_from_slice(b"pair-key");

        let pairs =
            map_kv_pairs_with_prefix(vec![Ok((key, b"value".to_vec()))], Some(&expected_prefix));

        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].get_key(), b"pair-key");
        assert_eq!(pairs[0].get_value(), b"value");
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_map_kv_pairs_with_prefix_strips_returned_default_txn_prefix() {
        let expected_prefix =
            ActiveLayout::txn_keyspace_prefix(api_version::KeyspaceIdentity::new(
                api_version::NamespaceId::new(1),
                api_version::KeyspaceId::new(7).unwrap(),
            ));
        let mut key = vec![api_version::api_v2::TXN_KEY_PREFIX, 0, 0, 0];
        key.extend_from_slice(b"pair-key");

        let pairs =
            map_kv_pairs_with_prefix(vec![Ok((key, b"value".to_vec()))], Some(&expected_prefix));

        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].get_key(), b"pair-key");
        assert_eq!(pairs[0].get_value(), b"value");
    }

    #[test]
    fn test_extract_region_error_server_is_busy() {
        for (error, reason) in [
            (ErrorInner::SchedTooBusy, SCHEDULER_IS_BUSY),
            (ErrorInner::GcWorkerTooBusy, GC_WORKER_IS_BUSY),
        ] {
            let region_error = extract_region_error_from_error(&error.into()).unwrap();

            assert_eq!(region_error.get_server_is_busy().reason, reason);
        }
    }

    #[test]
    fn test_extract_key_error_write_conflict() {
        let start_ts = 110.into();
        let conflict_start_ts = 108.into();
        let conflict_commit_ts = 109.into();
        let key = b"key".to_vec();
        let primary = b"primary".to_vec();
        let case = Error::from(TxnError::from(MvccError::from(
            MvccErrorInner::WriteConflict {
                start_ts,
                conflict_start_ts,
                conflict_commit_ts,
                key: key.clone(),
                primary: primary.clone(),
                reason: WriteConflictReason::NotLockedKeyConflict,
            },
        )));
        let mut expect = kvrpcpb::KeyError::default();
        let mut write_conflict = kvrpcpb::WriteConflict::default();
        write_conflict.set_start_ts(start_ts.into_inner());
        write_conflict.set_conflict_ts(conflict_start_ts.into_inner());
        write_conflict.set_conflict_commit_ts(conflict_commit_ts.into_inner());
        write_conflict.set_key(key);
        write_conflict.set_primary(primary);
        write_conflict.set_reason(WriteConflictReason::NotLockedKeyConflict);
        expect.set_conflict(write_conflict);
        expect.set_retryable(format!("{:?}", case));

        let got = extract_key_error(&case);
        assert_eq!(got, expect);
    }

    #[test]
    fn test_extract_key_error_lock_upgrade_conflict() {
        let start_ts = 110.into();
        let owner_start_ts = 120.into();
        let key = b"key".to_vec();
        let case = Error::from(TxnError::from(MvccError::from(
            MvccErrorInner::LockUpgradeConflict {
                start_ts,
                owner_start_ts,
                key: key.clone(),
                reason: LockUpgradeConflictReason::SecondUpgrader,
            },
        )));
        let mut expect = kvrpcpb::KeyError::default();
        let mut conflict = kvrpcpb::LockUpgradeConflict::default();
        conflict.set_key(key);
        conflict.set_start_ts(start_ts.into_inner());
        conflict.set_owner_start_ts(owner_start_ts.into_inner());
        conflict.set_reason(LockUpgradeConflictReason::SecondUpgrader);
        expect.set_lock_upgrade_conflict(conflict);

        assert_eq!(case.error_code().code, "KV:Storage:LockUpgradeConflict");
        let got = extract_key_error(&case);
        assert_eq!(got, expect);
    }

    #[test]
    fn test_extract_key_error_shared_lock_lost() {
        let start_ts = 110.into();
        let key = b"key".to_vec();
        let case = Error::from(TxnError::from(MvccError::from(
            MvccErrorInner::SharedLockLost {
                start_ts,
                key: key.clone(),
            },
        )));

        let mut expect = kvrpcpb::KeyError::default();
        let mut shared_lock_lost = kvrpcpb::SharedLockLost::default();
        shared_lock_lost.set_key(key);
        shared_lock_lost.set_start_ts(start_ts.into_inner());
        expect.set_shared_lock_lost(shared_lock_lost);

        assert_eq!(case.error_code(), error_code::storage::SHARED_LOCK_LOST);
        assert_eq!(extract_key_error(&case), expect);
    }
}
