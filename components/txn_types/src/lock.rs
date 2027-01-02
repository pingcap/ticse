// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{borrow::Cow, convert::TryFrom, mem::size_of};

use bitflags::bitflags;
use byteorder::ReadBytesExt;
use collections::HashMap;
use kvproto::kvrpcpb::{IsolationLevel, LockInfo, Op, WriteConflictReason};
use tikv_util::{
    Either,
    codec::{
        bytes::{self, BytesEncoder},
        number::{self, MAX_VAR_I64_LEN, MAX_VAR_U64_LEN, NumberEncoder},
    },
    error, warn,
};

use crate::{
    Error, ErrorInner, Result,
    timestamp::{TimeStamp, TsSet},
    types::{Key, Mutation, SHORT_VALUE_PREFIX, Value, ValueEntry},
};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LockType {
    Put,
    Delete,
    Lock,
    Pessimistic,
    Shared,
}

const FLAG_PUT: u8 = b'P';
const FLAG_DELETE: u8 = b'D';
const FLAG_LOCK: u8 = b'L';
const FLAG_PESSIMISTIC: u8 = b'S';
const FLAG_SHARED: u8 = b'H';

const FOR_UPDATE_TS_PREFIX: u8 = b'f';
const TXN_SIZE_PREFIX: u8 = b't';
const MIN_COMMIT_TS_PREFIX: u8 = b'c';
const ASYNC_COMMIT_PREFIX: u8 = b'a';
const ROLLBACK_TS_PREFIX: u8 = b'r';
const LAST_CHANGE_PREFIX: u8 = b'l';
const TXN_SOURCE_PREFIX: u8 = b's';
const IS_TXN_FILE_PREFIX: u8 = b'T';
const SHARED_LOCK_TXNS_INFO_PREFIX: u8 = b'h';
const SHARED_LOCK_FLAGS_PREFIX: u8 = b'i';

impl LockType {
    pub fn from_mutation(mutation: &Mutation) -> Option<LockType> {
        match *mutation {
            Mutation::Put(..) | Mutation::Insert(..) => Some(LockType::Put),
            Mutation::Delete(..) => Some(LockType::Delete),
            Mutation::Lock(..) | Mutation::SharedLock(..) => Some(LockType::Lock),
            Mutation::CheckNotExists(..) => None,
        }
    }

    fn from_u8(b: u8) -> Option<LockType> {
        match b {
            FLAG_PUT => Some(LockType::Put),
            FLAG_DELETE => Some(LockType::Delete),
            FLAG_LOCK => Some(LockType::Lock),
            FLAG_PESSIMISTIC => Some(LockType::Pessimistic),
            FLAG_SHARED => Some(LockType::Shared),
            _ => None,
        }
    }

    pub fn to_u8(self) -> u8 {
        match self {
            LockType::Put => FLAG_PUT,
            LockType::Delete => FLAG_DELETE,
            LockType::Lock => FLAG_LOCK,
            LockType::Pessimistic => FLAG_PESSIMISTIC,
            LockType::Shared => FLAG_SHARED,
        }
    }
}

pub type LockOrSharedLocks = Either<Lock, SharedLocks>;

#[derive(PartialEq, Clone)]
pub struct Lock {
    pub lock_type: LockType,
    pub primary: Vec<u8>,
    pub ts: TimeStamp,
    pub ttl: u64,
    pub short_value: Option<Value>,
    // If for_update_ts != 0, this lock belongs to a pessimistic transaction
    pub for_update_ts: TimeStamp,
    pub txn_size: u64,
    pub min_commit_ts: TimeStamp,
    pub is_txn_file: bool,
    pub use_async_commit: bool,
    // This field is only valid for in-memory locks and does not need to be persisted because:
    //   1. the lock should be converted to a write directly when 1pc succeeds.
    //   2. the field should be reverted to false (default value) when 1pc fails.
    pub use_one_pc: bool,
    // Only valid when `use_async_commit` is true, and the lock is primary. Do not set
    // `secondaries` for secondaries.
    pub secondaries: Vec<Vec<u8>>,
    // In some rare cases, a protected rollback may happen when there's already another
    // transaction's lock on the key. In this case, if the other transaction uses calculated
    // timestamp as commit_ts, the protected rollback record may be overwritten. Checking Write CF
    // while committing is relatively expensive. So the solution is putting the ts of the rollback
    // to the lock.
    pub rollback_ts: Vec<TimeStamp>,

    /// The commit TS of the latest PUT/DELETE record
    pub last_change_ts: TimeStamp,
    /// The number of versions that need skipping from the latest version to
    /// find the latest PUT/DELETE record.
    /// If versions_to_last_change > 0 but last_change_ts == 0, the key does not
    /// have a PUT/DELETE record.
    pub versions_to_last_change: u64,
    /// The source of this txn. It is used by ticdc, if the value is 0 ticdc
    /// will sync the kv change event to downstream, if it is not 0, ticdc
    /// may ignore this change event.
    ///
    /// We use `u64` to reserve more space for future use. For now, the upper
    /// application is limited to setting this value under `0x80`,
    /// so there will no more cost to change it to `u64`.
    pub txn_source: u64,
}

impl std::fmt::Debug for Lock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut secondary_keys = std::vec::Vec::with_capacity(self.secondaries.len());
        for key in self.secondaries.iter() {
            secondary_keys.push(log_wrappers::Value::key(key))
        }
        f.debug_struct("Lock")
            .field("lock_type", &self.lock_type)
            .field("primary_key", &log_wrappers::Value::key(&self.primary))
            .field("start_ts", &self.ts)
            .field("ttl", &self.ttl)
            .field(
                "short_value",
                &log_wrappers::Value::value(self.short_value.as_ref().unwrap_or(&b"".to_vec())),
            )
            .field("for_update_ts", &self.for_update_ts)
            .field("txn_size", &self.txn_size)
            .field("min_commit_ts", &self.min_commit_ts)
            .field("is_txn_file", &self.is_txn_file)
            .field("use_async_commit", &self.use_async_commit)
            .field("secondaries", &secondary_keys)
            .field("rollback_ts", &self.rollback_ts)
            .field("last_change_ts", &self.last_change_ts)
            .field("versions_to_last_change", &self.versions_to_last_change)
            .field("txn_source", &self.txn_source)
            .finish()
    }
}

impl Lock {
    pub fn new(
        lock_type: LockType,
        primary: Vec<u8>,
        ts: TimeStamp,
        ttl: u64,
        short_value: Option<Value>,
        for_update_ts: TimeStamp,
        txn_size: u64,
        min_commit_ts: TimeStamp,
    ) -> Self {
        Self {
            lock_type,
            primary,
            ts,
            ttl,
            short_value,
            for_update_ts,
            txn_size,
            min_commit_ts,
            use_async_commit: false,
            is_txn_file: false,
            use_one_pc: false,
            secondaries: Vec::default(),
            rollback_ts: Vec::default(),
            last_change_ts: TimeStamp::zero(),
            versions_to_last_change: 0,
            txn_source: 0,
        }
    }

    #[must_use]
    pub fn use_async_commit(mut self, secondaries: Vec<Vec<u8>>) -> Self {
        self.use_async_commit = true;
        self.secondaries = secondaries;
        self
    }

    #[must_use]
    pub fn with_rollback_ts(mut self, rollback_ts: Vec<TimeStamp>) -> Self {
        self.rollback_ts = rollback_ts;
        self
    }

    #[must_use]
    pub fn set_last_change(
        mut self,
        last_change_ts: TimeStamp,
        versions_to_last_change: u64,
    ) -> Self {
        self.last_change_ts = last_change_ts;
        self.versions_to_last_change = versions_to_last_change;
        self
    }

    #[inline]
    #[must_use]
    pub fn set_txn_source(mut self, source: u64) -> Self {
        self.txn_source = source;
        self
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        assert!(
            self.lock_type != LockType::Shared,
            "use SharedLocks to encode shared locks"
        );
        let mut b = Vec::with_capacity(self.encoded_size());
        b.push(self.lock_type.to_u8());
        b.encode_compact_bytes(&self.primary).unwrap();
        b.encode_var_u64(self.ts.into_inner()).unwrap();
        b.encode_var_u64(self.ttl).unwrap();
        if let Some(ref v) = self.short_value {
            b.push(SHORT_VALUE_PREFIX);
            b.encode_var_u64(v.len() as u64).unwrap();
            b.extend_from_slice(v);
        }
        if !self.for_update_ts.is_zero() {
            b.push(FOR_UPDATE_TS_PREFIX);
            b.encode_u64(self.for_update_ts.into_inner()).unwrap();
        }
        if self.txn_size > 0 {
            b.push(TXN_SIZE_PREFIX);
            b.encode_u64(self.txn_size).unwrap();
        }
        if !self.min_commit_ts.is_zero() {
            b.push(MIN_COMMIT_TS_PREFIX);
            b.encode_u64(self.min_commit_ts.into_inner()).unwrap();
        }
        if self.use_async_commit {
            b.push(ASYNC_COMMIT_PREFIX);
            b.encode_var_u64(self.secondaries.len() as _).unwrap();
            for k in &self.secondaries {
                b.encode_compact_bytes(k).unwrap();
            }
        }
        if !self.rollback_ts.is_empty() {
            b.push(ROLLBACK_TS_PREFIX);
            b.encode_var_u64(self.rollback_ts.len() as _).unwrap();
            for ts in &self.rollback_ts {
                b.encode_u64(ts.into_inner()).unwrap();
            }
        }
        if !self.last_change_ts.is_zero() || self.versions_to_last_change != 0 {
            b.push(LAST_CHANGE_PREFIX);
            b.encode_u64(self.last_change_ts.into_inner()).unwrap();
            b.encode_var_u64(self.versions_to_last_change).unwrap();
        }
        if self.txn_source != 0 {
            b.push(TXN_SOURCE_PREFIX);
            b.encode_var_u64(self.txn_source).unwrap();
        }
        if self.is_txn_file {
            b.push(IS_TXN_FILE_PREFIX);
        }
        b
    }

    /// Returns the exact encoded size of a non-shared lock without allocating.
    pub fn encoded_size(&self) -> usize {
        assert!(
            self.lock_type != LockType::Shared,
            "use SharedLocks for shared locks"
        );
        let varint_len = |n: u64| ((u64::BITS - (n | 1).leading_zeros()) as usize).div_ceil(7);
        let compact_len = |len: usize| varint_len(len as u64 * 2) + len;
        let mut size = 1
            + compact_len(self.primary.len())
            + varint_len(self.ts.into_inner())
            + varint_len(self.ttl);
        if let Some(v) = &self.short_value {
            size += 1 + varint_len(v.len() as u64) + v.len();
        }
        if !self.for_update_ts.is_zero() {
            size += 1 + size_of::<u64>();
        }
        if self.txn_size > 0 {
            size += 1 + size_of::<u64>();
        }
        if !self.min_commit_ts.is_zero() {
            size += 1 + size_of::<u64>();
        }
        if self.use_async_commit {
            size += 1
                + varint_len(self.secondaries.len() as u64)
                + self
                    .secondaries
                    .iter()
                    .map(|k| compact_len(k.len()))
                    .sum::<usize>();
        }
        if !self.rollback_ts.is_empty() {
            size += 1
                + varint_len(self.rollback_ts.len() as u64)
                + size_of::<u64>() * self.rollback_ts.len();
        }
        if !self.last_change_ts.is_zero() || self.versions_to_last_change != 0 {
            size += 1 + size_of::<u64>() + varint_len(self.versions_to_last_change);
        }
        if self.txn_source != 0 {
            size += 1 + varint_len(self.txn_source);
        }
        if self.is_txn_file {
            size += 1;
        }
        size
    }

    fn parse(b: &[u8]) -> Result<Lock> {
        let (mut lock, value) = Self::parse_with_value_ref(b)?;
        lock.short_value = value.map(<[u8]>::to_vec);
        Ok(lock)
    }

    /// Parses all metadata while borrowing the embedded value. The returned
    /// lock's `short_value` is always `None`; the separate slice preserves the
    /// distinction between a missing value and an explicitly empty value.
    fn parse_with_value_ref(mut b: &[u8]) -> Result<(Lock, Option<&[u8]>)> {
        let (lock_type, primary, ts) = Lock::parse_header(&mut b)?;
        assert!(
            lock_type != LockType::Shared,
            "use parse_lock() for shared locks"
        );
        let ttl = if b.is_empty() {
            0
        } else {
            number::decode_var_u64(&mut b)?
        };

        if b.is_empty() {
            return Ok((
                Lock::new(
                    lock_type,
                    primary,
                    ts,
                    ttl,
                    None,
                    TimeStamp::zero(),
                    0,
                    TimeStamp::zero(),
                ),
                None,
            ));
        }

        let mut short_value = None;
        let mut for_update_ts = TimeStamp::zero();
        let mut txn_size: u64 = 0;
        let mut is_txn_file = false;
        let mut min_commit_ts = TimeStamp::zero();
        let mut use_async_commit = false;
        let mut secondaries = Vec::new();
        let mut rollback_ts = Vec::new();
        let mut last_change_ts = TimeStamp::zero();
        let mut versions_to_last_change = 0;
        let mut txn_source = 0;
        while !b.is_empty() {
            match b.read_u8()? {
                SHORT_VALUE_PREFIX => {
                    let len = number::decode_var_u64(&mut b)?;
                    if b.len() < len as usize {
                        panic!(
                            "content len [{}] shorter than short value len [{}]",
                            b.len(),
                            len,
                        );
                    }
                    short_value = Some(&b[..len as usize]);
                    b = &b[len as usize..];
                }
                FOR_UPDATE_TS_PREFIX => for_update_ts = number::decode_u64(&mut b)?.into(),
                TXN_SIZE_PREFIX => txn_size = number::decode_u64(&mut b)?,
                MIN_COMMIT_TS_PREFIX => min_commit_ts = number::decode_u64(&mut b)?.into(),
                ASYNC_COMMIT_PREFIX => {
                    use_async_commit = true;
                    let len = number::decode_var_u64(&mut b)? as _;
                    secondaries = (0..len)
                        .map(|_| bytes::decode_compact_bytes(&mut b).map_err(Into::into))
                        .collect::<Result<_>>()?;
                }
                IS_TXN_FILE_PREFIX => {
                    is_txn_file = true;
                }
                ROLLBACK_TS_PREFIX => {
                    let len = number::decode_var_u64(&mut b)? as usize;
                    // Allocate one more place to avoid reallocation when pushing a new timestamp
                    // to it.
                    rollback_ts = Vec::with_capacity(len + 1);
                    for _ in 0..len {
                        rollback_ts.push(number::decode_u64(&mut b)?.into());
                    }
                }
                LAST_CHANGE_PREFIX => {
                    last_change_ts = number::decode_u64(&mut b)?.into();
                    versions_to_last_change = number::decode_var_u64(&mut b)?;
                }
                TXN_SOURCE_PREFIX => {
                    txn_source = number::decode_var_u64(&mut b)?;
                }
                _ => {
                    // To support forward compatibility, all fields should be serialized in order
                    // and stop parsing if meets an unknown byte.
                    break;
                }
            }
        }
        let mut lock = Lock::new(
            lock_type,
            primary,
            ts,
            ttl,
            None,
            for_update_ts,
            txn_size,
            min_commit_ts,
        )
        .set_last_change(last_change_ts, versions_to_last_change)
        .set_txn_source(txn_source);
        if use_async_commit {
            lock = lock.use_async_commit(secondaries);
        }
        lock.rollback_ts = rollback_ts;
        lock.is_txn_file = is_txn_file;
        Ok((lock, short_value))
    }

    fn parse_header(b: &mut &[u8]) -> Result<(LockType, Vec<u8>, TimeStamp)> {
        if b.is_empty() {
            return Err(Error::from(ErrorInner::BadFormatLock));
        }
        let lock_type = LockType::from_u8(b.read_u8()?).ok_or(ErrorInner::BadFormatLock)?;
        let primary = bytes::decode_compact_bytes(b)?;
        let ts = number::decode_var_u64(b)?.into();
        Ok((lock_type, primary, ts))
    }

    pub fn into_lock_info(self, raw_key: Vec<u8>) -> LockInfo {
        let mut info = LockInfo::default();
        info.set_primary_lock(self.primary);
        info.set_lock_version(self.ts.into_inner());
        info.set_key(raw_key);
        info.set_lock_ttl(self.ttl);
        info.set_txn_size(self.txn_size);
        let lock_type = match self.lock_type {
            LockType::Put => Op::Put,
            LockType::Delete => Op::Del,
            LockType::Lock => Op::Lock,
            LockType::Pessimistic => Op::PessimisticLock,
            LockType::Shared => unreachable!("use SharedLocks::into_lock_info for shared locks"),
        };
        info.set_lock_type(lock_type);
        info.set_lock_for_update_ts(self.for_update_ts.into_inner());
        info.set_use_async_commit(self.use_async_commit);
        info.set_min_commit_ts(self.min_commit_ts.into_inner());
        info.set_secondaries(self.secondaries.into());
        info.set_is_txn_file(self.is_txn_file);
        // The client does not care about last_change_ts, versions_to_last_version and
        // txn_source.
        info
    }

    /// Checks whether the lock conflicts with the given `ts`. If `ts ==
    /// TimeStamp::max()`, the primary lock will be ignored.
    fn check_ts_conflict_si(
        lock: Cow<'_, Self>,
        key: &Key,
        ts: TimeStamp,
        bypass_locks: &TsSet,
        committed_locks: &TsSet,
    ) -> Result<CheckTsConflictStatus> {
        if lock.ts > ts
            || lock.lock_type == LockType::Lock
            || lock.lock_type == LockType::Pessimistic
        {
            // Ignore lock when lock.ts > ts or lock's type is Lock or Pessimistic
            return Ok(CheckTsConflictStatus::BypassLock(BypassLock {
                by_resolved: false,
            }));
        }

        if lock.min_commit_ts > ts {
            // Ignore lock when min_commit_ts > ts
            return Ok(CheckTsConflictStatus::BypassLock(BypassLock {
                by_resolved: false,
            }));
        }

        if bypass_locks.contains(lock.ts) {
            return Ok(CheckTsConflictStatus::BypassLock(BypassLock {
                by_resolved: true,
            }));
        }

        let raw_key = key.to_raw()?;

        if ts == TimeStamp::max()
            && raw_key == lock.primary
            && !lock.use_async_commit
            && !lock.use_one_pc
        {
            // When `ts == TimeStamp::max()` (which means to get latest committed version
            // for primary key), and current key is the primary key, we ignore
            // this lock.
            return Ok(CheckTsConflictStatus::BypassLock(BypassLock {
                by_resolved: false,
            }));
        }

        if committed_locks.contains(lock.ts) {
            return Ok(CheckTsConflictStatus::CommittedLock);
        }

        // There is a pending lock. Client should wait or clean it.
        Err(Error::from(ErrorInner::KeyIsLocked(
            lock.into_owned().into_lock_info(raw_key),
        )))
    }

    // Check if lock could be bypassed for isolation level `RcCheckTs`.
    fn check_ts_conflict_rc_check_ts(
        lock: Cow<'_, Self>,
        key: &Key,
        ts: TimeStamp,
        bypass_locks: &TsSet,
    ) -> Result<BypassLock> {
        if lock.lock_type == LockType::Lock || lock.lock_type == LockType::Pessimistic {
            // Ignore lock when the lock's type is Lock or Pessimistic.
            return Ok(BypassLock { by_resolved: false });
        }

        // The lock is resolved already.
        if bypass_locks.contains(lock.ts) {
            return Ok(BypassLock { by_resolved: true });
        }

        // Return conflict error.
        Err(Error::from(ErrorInner::WriteConflict {
            start_ts: ts,
            conflict_start_ts: lock.ts,
            conflict_commit_ts: Default::default(),
            key: key.to_raw()?,
            primary: lock.primary.to_vec(),
            reason: WriteConflictReason::RcCheckTs,
        }))
    }

    /// Checks for a read conflict, distinguishing bypassed and committed locks.
    ///
    /// Only SI conflicts can become `CommittedLock`; ordinary bypass checks
    /// take precedence. Pass an empty `committed_locks` set when checking
    /// in-memory locks or when the caller cannot read through committed locks.
    pub fn check_ts_conflict(
        lock: Cow<'_, Self>,
        key: &Key,
        ts: TimeStamp,
        bypass_locks: &TsSet,
        committed_locks: &TsSet,
        iso_level: IsolationLevel,
    ) -> Result<CheckTsConflictStatus> {
        match iso_level {
            IsolationLevel::Si => {
                Lock::check_ts_conflict_si(lock, key, ts, bypass_locks, committed_locks)
            }
            IsolationLevel::RcCheckTs => {
                Lock::check_ts_conflict_rc_check_ts(lock, key, ts, bypass_locks)
                    .map(CheckTsConflictStatus::BypassLock)
            }
            _ => Ok(CheckTsConflictStatus::BypassLock(BypassLock {
                by_resolved: false,
            })),
        }
    }

    pub fn is_pessimistic_txn(&self) -> bool {
        !self.for_update_ts.is_zero()
    }

    pub fn is_pessimistic_lock(&self) -> bool {
        self.lock_type == LockType::Pessimistic
    }
}

pub fn decode_lock_type(b: &[u8]) -> Result<LockType> {
    if b.is_empty() {
        return Err(Error::from(ErrorInner::BadFormatLock));
    }
    LockType::from_u8(b[0]).ok_or_else(|| Error::from(ErrorInner::BadFormatLock))
}

fn decode_compact_bytes_slice<'a>(b: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = number::decode_var_i64(b)?;
    if len < 0 {
        return Err(Error::from(ErrorInner::BadFormatLock));
    }
    let len = len as usize;
    if b.len() < len {
        return Err(Error::from(ErrorInner::BadFormatLock));
    }
    let (decoded, rest) = b.split_at(len);
    *b = rest;
    Ok(decoded)
}

fn decode_shared_lock_holder_count(remaining: &[u8], len: u64) -> Result<usize> {
    let len = usize::try_from(len).map_err(|_| Error::from(ErrorInner::BadFormatLock))?;
    if len > remaining.len() {
        return Err(Error::from(ErrorInner::BadFormatLock));
    }
    Ok(len)
}

pub fn decode_lock_start_ts(b: &[u8]) -> Result<TimeStamp> {
    match decode_lock_type(b)? {
        LockType::Shared => Err(Error::from(ErrorInner::BadFormatLock)),
        _ => {
            let mut b = &b[1..];
            let _ = decode_compact_bytes_slice(&mut b)?;
            Ok(number::decode_var_u64(&mut b)?.into())
        }
    }
}

fn decode_shared_lock_max_ts(mut b: &[u8]) -> Result<Option<TimeStamp>> {
    let lock_type = LockType::from_u8(b.read_u8()?).ok_or(ErrorInner::BadFormatLock)?;
    if lock_type != LockType::Shared {
        return Err(Error::from(ErrorInner::BadFormatLock));
    }

    let mut max_ts = None;
    while !b.is_empty() {
        match b.read_u8()? {
            SHARED_LOCK_FLAGS_PREFIX => {
                let flags_byte = b.read_u8()?;
                let _ = SharedLocksFlags::from_bits(flags_byte).ok_or(ErrorInner::BadFormatLock)?;
            }
            SHARED_LOCK_TXNS_INFO_PREFIX => {
                let len = decode_shared_lock_holder_count(b, number::decode_var_u64(&mut b)?)?;
                for _ in 0..len {
                    let lock_bytes = decode_compact_bytes_slice(&mut b)?;
                    let lock_ts = decode_lock_start_ts(lock_bytes)?;
                    if max_ts.is_none_or(|max_ts| max_ts < lock_ts) {
                        max_ts = Some(lock_ts);
                    }
                }
            }
            _ => break,
        }
    }

    Ok(max_ts)
}

/// Decodes the maximum lock holder start timestamp from lock-CF bytes.
///
/// For a `SharedLocks` wrapper, this returns the maximum start timestamp among
/// all holders. An empty shared-lock wrapper returns `None`.
pub fn decode_lock_max_ts(b: &[u8]) -> Result<Option<TimeStamp>> {
    match decode_lock_type(b)? {
        LockType::Shared => decode_shared_lock_max_ts(b),
        _ => decode_lock_start_ts(b).map(Some),
    }
}

pub fn parse_lock(b: &[u8]) -> Result<LockOrSharedLocks> {
    match decode_lock_type(b)? {
        LockType::Shared => Ok(Either::Right(SharedLocks::parse(b)?)),
        _ => Ok(Either::Left(Lock::parse(b)?)),
    }
}

/// Parses lock-CF bytes that are expected to contain one ordinary non-shared
/// lock.
///
/// Use this only at call sites with a documented invariant that shared-lock
/// wrappers cannot appear, such as txn-file lock prefixes, transaction
/// primaries, or legacy non-shared raft-log payloads.
pub fn parse_non_shared_lock(b: &[u8]) -> Result<Lock> {
    match decode_lock_type(b)? {
        LockType::Shared => Err(ErrorInner::InvalidOperation(
            "expected non-shared lock bytes, got shared-lock wrapper".to_owned(),
        )
        .into()),
        _ => Lock::parse(b),
    }
}

/// A successful lock conflict check that allows reading past the lock.
#[derive(Debug)]
pub struct BypassLock {
    /// Whether a resolved-lock hint was used to bypass the lock, rather
    /// than the lock passing the ordinary non-conflict checks.
    pub by_resolved: bool,
}

/// The outcome of a lock check that does not block the read.
#[derive(Debug)]
pub enum CheckTsConflictStatus {
    /// The lock can be skipped; its value must not be read through.
    BypassLock(BypassLock),
    /// A committed hint matched an SI conflict after all bypass checks.
    /// The caller must read through the lock rather than skip to an older
    /// value.
    CommittedLock,
}

/// Describes how a read should handle a lock that does not block the request.
#[derive(Debug)]
pub enum ReadLockAction {
    /// The lock does not block this read and its value should not be observed.
    Bypass(BypassLock),
    /// The lock is known to be committed and its value should be read through.
    /// An empty value represents a committed Delete.
    ReadThrough(ValueEntry),
}

/// Lock metadata with its embedded value stored separately as a borrowed or
/// owned buffer.
pub struct LockWithValueRef<'a> {
    /// Parsed lock metadata. An ordinary lock's `short_value` is always `None`;
    /// its embedded value is stored in `value` instead.
    lock: LockOrSharedLocks,
    /// `None` means the value field is absent; `Some` may contain an empty
    /// value.
    value: Option<Cow<'a, [u8]>>,
}

impl std::fmt::Debug for LockWithValueRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LockWithValueRef")
            .field("lock", self.get_lock_ref())
            .field(
                "value",
                &self.get_value_ref().map(log_wrappers::Value::value),
            )
            .finish()
    }
}

impl<'a> LockWithValueRef<'a> {
    /// Parses lock-CF bytes without copying an ordinary lock's embedded value.
    /// Shared-lock wrappers retain their existing parsing behavior.
    pub fn parse(b: &'a [u8]) -> Result<Self> {
        let (lock, value) = match decode_lock_type(b)? {
            LockType::Shared => (Either::Right(SharedLocks::parse(b)?), None),
            _ => {
                let (lock, value) = Lock::parse_with_value_ref(b)?;
                (Either::Left(lock), value.map(Cow::Borrowed))
            }
        };
        Ok(Self { lock, value })
    }

    /// Returns the lock metadata. An ordinary lock's `short_value` is `None`;
    /// use `get_value_ref` or `into_owned_value` to retrieve its embedded
    /// value.
    pub fn get_lock_ref(&self) -> &LockOrSharedLocks {
        &self.lock
    }

    /// Borrows the embedded value without copying it. Returns `None` if the
    /// value field is absent; an explicitly empty value is `Some(&[])`.
    pub fn get_value_ref(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }

    /// Consumes the lock and returns its embedded value, copying borrowed bytes
    /// or moving an owned buffer. Returns `None` if the value field is absent;
    /// an explicitly empty value is returned as `Some(Vec::new())`.
    pub fn into_owned_value(self) -> Option<Vec<u8>> {
        self.value.map(Cow::into_owned)
    }

    /// Consumes an ordinary or shared lock and builds its lock information for
    /// `raw_key`. An ordinary lock's embedded value is discarded without
    /// copying.
    pub fn into_lock_info(self, raw_key: Vec<u8>) -> LockInfo {
        match self.lock {
            Either::Left(lock) => lock.into_lock_info(raw_key),
            Either::Right(locks) => locks.into_lock_info(raw_key),
        }
    }
}

impl From<LockOrSharedLocks> for LockWithValueRef<'_> {
    fn from(mut lock: LockOrSharedLocks) -> Self {
        let value = match &mut lock {
            Either::Left(lock) => lock.short_value.take().map(Cow::Owned),
            Either::Right(_) => None,
        };
        Self { lock, value }
    }
}

/// Checks how a read should handle an ordinary or shared lock.
///
/// The value may be owned or borrowed. Keeping it separate avoids cloning it
/// when constructing conflict errors; a borrowed value is copied only when
/// returned as a read-through Put.
///
/// Existing conflict rules and `bypass_locks` take precedence over
/// `access_locks`. Only an SI lock conflict can become `ReadThrough`.
/// When `read_through_require_commit_ts` is true, a matching Put or Delete lock
/// still returns its original conflict because the hint cannot provide
/// commit_ts.
pub fn check_lock_for_read(
    lock: LockWithValueRef<'_>,
    key: &Key,
    ts: TimeStamp,
    bypass_locks: &TsSet,
    access_locks: &TsSet,
    read_through_require_commit_ts: bool,
    iso_level: IsolationLevel,
) -> Result<ReadLockAction> {
    let Either::Left(lock_ref) = lock.get_lock_ref() else {
        return Ok(ReadLockAction::Bypass(BypassLock { by_resolved: false }));
    };

    let committed_locks = if read_through_require_commit_ts {
        &TsSet::Empty
    } else {
        access_locks
    };
    match Lock::check_ts_conflict(
        Cow::Borrowed(lock_ref),
        key,
        ts,
        bypass_locks,
        committed_locks,
        iso_level,
    )? {
        CheckTsConflictStatus::BypassLock(bypass) => Ok(ReadLockAction::Bypass(bypass)),
        CheckTsConflictStatus::CommittedLock => {
            // CSE stores the full prewrite value in the lock, including values
            // larger than the classic TiKV short-value limit.
            let entry = match lock_ref.lock_type {
                LockType::Put => {
                    if lock.get_value_ref().is_none() {
                        // A normal CSE Put lock always embeds its full value. Missing
                        // it is an invariant violation, so preserve the original
                        // conflict as if `access_locks` had not been supplied.
                        warn!(
                            "cannot read through a committed Put lock without its value";
                            "key" => log_wrappers::Value::key(key.as_encoded()),
                            "read_ts" => ts,
                            "lock_ts" => lock_ref.ts,
                            "lock_type" => ?lock_ref.lock_type,
                            "is_txn_file" => lock_ref.is_txn_file,
                        );
                        return Err(
                            ErrorInner::KeyIsLocked(lock.into_lock_info(key.to_raw()?)).into()
                        );
                    }
                    ValueEntry::from_value(lock.into_owned_value().unwrap())
                }
                LockType::Delete => ValueEntry::from_value(Vec::new()),
                lock_type => {
                    // Only Put and Delete locks normally conflict with an SI read.
                    // Preserve the original conflict for this abnormal type so
                    // `access_locks` does not change the client-visible behavior.
                    error!(
                        "cannot read through a committed lock with an unexpected type";
                        "key" => log_wrappers::Value::key(key.as_encoded()),
                        "read_ts" => ts,
                        "lock_ts" => lock_ref.ts,
                        "lock_type" => ?lock_type,
                        "is_txn_file" => lock_ref.is_txn_file,
                    );
                    return Err(ErrorInner::KeyIsLocked(lock.into_lock_info(key.to_raw()?)).into());
                }
            };
            Ok(ReadLockAction::ReadThrough(entry))
        }
    }
}

bitflags! {
    #[derive(Default)]
    struct SharedLocksFlags: u8 {
        const SHRINK_ONLY = 0b0000_0001;
    }
}

#[derive(PartialEq, Clone, Debug, Default)]
pub struct SharedLocks {
    flags: SharedLocksFlags,
    txn_info_segments: HashMap<TimeStamp, Either<Vec<u8>, Lock>>,
}

impl SharedLocks {
    pub fn new() -> Self {
        Default::default()
    }

    fn with_txn_infos(
        mut self,
        txn_info_segments: HashMap<TimeStamp, Either<Vec<u8>, Lock>>,
    ) -> Self {
        self.txn_info_segments = txn_info_segments;
        self
    }

    fn with_flags(mut self, flags: SharedLocksFlags) -> Self {
        self.flags = flags;
        self
    }

    fn parse(mut b: &[u8]) -> Result<Self> {
        if b.is_empty() {
            return Err(Error::from(ErrorInner::BadFormatLock));
        }
        let lock_type = LockType::from_u8(b.read_u8()?).ok_or(ErrorInner::BadFormatLock)?;
        assert!(lock_type == LockType::Shared);
        if b.is_empty() {
            return Ok(Self::new());
        }

        let mut flags = SharedLocksFlags::empty();
        let mut segments = HashMap::default();
        while !b.is_empty() {
            match b.read_u8()? {
                SHARED_LOCK_FLAGS_PREFIX => {
                    let flags_byte = b.read_u8()?;
                    flags =
                        SharedLocksFlags::from_bits(flags_byte).ok_or(ErrorInner::BadFormatLock)?;
                }
                SHARED_LOCK_TXNS_INFO_PREFIX => {
                    let len = decode_shared_lock_holder_count(b, number::decode_var_u64(&mut b)?)?;
                    segments.reserve(len);
                    for _ in 0..len {
                        let lock_bytes = bytes::decode_compact_bytes(&mut b)?;
                        let lock_ts = decode_lock_start_ts(&lock_bytes)?;
                        segments.insert(lock_ts, Either::Left(lock_bytes));
                    }
                }
                _ => break,
            }
        }

        Ok(Self::new().with_flags(flags).with_txn_infos(segments))
    }

    pub fn len(&self) -> usize {
        self.txn_info_segments.len()
    }

    pub fn is_empty(&self) -> bool {
        self.txn_info_segments.is_empty()
    }

    #[cfg(test)]
    pub fn parse_all(&mut self) {
        for either in self.txn_info_segments.values_mut() {
            if let Either::Left(encoded) = either {
                let lock = Lock::parse(encoded).expect("failed to parse shared lock txn info");
                *either = Either::Right(lock);
            }
        }
    }

    pub fn is_shrink_only(&self) -> bool {
        self.flags.contains(SharedLocksFlags::SHRINK_ONLY)
    }

    pub fn set_shrink_only(&mut self) {
        self.flags.insert(SharedLocksFlags::SHRINK_ONLY);
    }

    pub fn contains_start_ts(&self, start_ts: TimeStamp) -> bool {
        self.txn_info_segments.contains_key(&start_ts)
    }

    pub fn iter_ts(&self) -> impl Iterator<Item = &TimeStamp> {
        self.txn_info_segments.keys()
    }

    pub fn get_lock(&mut self, ts: &TimeStamp) -> Result<Option<&Lock>> {
        if let Some(either) = self.txn_info_segments.get_mut(ts) {
            if let Either::Left(encoded) = either {
                let lock = Lock::parse(encoded)?;
                *either = Either::Right(lock);
            }
            match either {
                Either::Right(lock) => Ok(Some(lock)),
                Either::Left(_) => unreachable!(),
            }
        } else {
            Ok(None)
        }
    }

    pub fn remove_lock(&mut self, ts: &TimeStamp) -> Result<Option<Lock>> {
        match self.txn_info_segments.remove(ts) {
            Some(Either::Left(encoded)) => Ok(Some(Lock::parse(&encoded)?)),
            Some(Either::Right(lock)) => Ok(Some(lock)),
            None => Ok(None),
        }
    }

    pub fn insert_lock(&mut self, lock: Lock) -> Result<()> {
        assert!(matches!(
            lock.lock_type,
            LockType::Lock | LockType::Pessimistic
        ));
        if self.is_shrink_only() {
            return Err(ErrorInner::InvalidOperation(format!(
                "cannot insert new lock #{} into shrink-only SharedLocks",
                lock.ts.into_inner()
            ))
            .into());
        }
        if self.contains_start_ts(lock.ts) {
            return Err(ErrorInner::InvalidOperation(format!(
                "lock #{} already exists in SharedLocks",
                lock.ts.into_inner()
            ))
            .into());
        }
        self.txn_info_segments.insert(lock.ts, Either::Right(lock));
        Ok(())
    }

    pub fn update_lock(&mut self, lock: Lock) -> Result<()> {
        assert!(matches!(
            lock.lock_type,
            LockType::Lock | LockType::Pessimistic
        ));
        if !self.contains_start_ts(lock.ts) {
            return Err(ErrorInner::InvalidOperation(format!(
                "lock #{} does not exist in SharedLocks",
                lock.ts.into_inner()
            ))
            .into());
        }
        self.txn_info_segments.insert(lock.ts, Either::Right(lock));
        Ok(())
    }

    pub fn filter_shared_locks<F>(&mut self, mut f: F) -> Result<()>
    where
        F: FnMut(&Lock) -> bool,
    {
        let mut to_remove = Vec::new();
        for (ts, either) in self.txn_info_segments.iter_mut() {
            let keep = match either {
                Either::Right(lock) => f(lock),
                Either::Left(encoded) => {
                    let lock = Lock::parse(encoded)?;
                    let keep = f(&lock);
                    *either = Either::Right(lock);
                    keep
                }
            };
            if !keep {
                to_remove.push(*ts);
            }
        }
        for ts in to_remove {
            self.txn_info_segments.remove(&ts);
        }
        Ok(())
    }

    pub fn truncate_to(&mut self, n: usize) {
        if self.len() <= n {
            return;
        }
        let mut all_ts: Vec<_> = self.txn_info_segments.keys().copied().collect();
        all_ts.sort();
        for ts in all_ts.into_iter().skip(n) {
            self.txn_info_segments.remove(&ts);
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(self.pre_allocate_size());
        b.push(LockType::Shared.to_u8());
        if !self.flags.is_empty() {
            b.push(SHARED_LOCK_FLAGS_PREFIX);
            b.push(self.flags.bits());
        }
        b.push(SHARED_LOCK_TXNS_INFO_PREFIX);
        b.encode_var_u64(self.len() as u64).unwrap();
        for seg in self.txn_info_segments.values() {
            match seg {
                Either::Left(v) => b.encode_compact_bytes(v).unwrap(),
                Either::Right(lock) => b.encode_compact_bytes(&lock.to_bytes()).unwrap(),
            }
        }
        b
    }

    fn pre_allocate_size(&self) -> usize {
        1 + if !self.flags.is_empty() { 2 } else { 0 }
            + 1
            + MAX_VAR_U64_LEN
            + self
                .txn_info_segments
                .values()
                .map(|lock| {
                    MAX_VAR_I64_LEN
                        + match lock {
                            Either::Left(v) => v.len(),
                            Either::Right(lock) => lock.encoded_size(),
                        }
                })
                .sum::<usize>()
    }

    pub fn into_lock_info(self, raw_key: Vec<u8>) -> LockInfo {
        let mut info = LockInfo::default();
        info.set_lock_type(Op::SharedLock);
        let shared_locks = self
            .txn_info_segments
            .values()
            .map(|lock| match lock {
                Either::Left(encoded) => Lock::parse(encoded).unwrap(),
                Either::Right(lock) => lock.clone(),
            })
            .map(|lock| lock.into_lock_info(raw_key.clone()))
            .collect::<Vec<_>>();
        info.set_shared_lock_infos(shared_locks.into());
        info.set_key(raw_key);
        info
    }
}

/// A specialized lock only for pessimistic lock. This saves memory for cases
/// that only pessimistic locks exist.
#[derive(Clone, PartialEq)]
pub struct PessimisticLock {
    /// The primary key in raw format.
    pub primary: Box<[u8]>,
    pub start_ts: TimeStamp,
    pub ttl: u64,
    pub for_update_ts: TimeStamp,
    pub min_commit_ts: TimeStamp,

    pub last_change_ts: TimeStamp,
    pub versions_to_last_change: u64,
}

impl PessimisticLock {
    pub fn to_lock(&self) -> Lock {
        Lock::new(
            LockType::Pessimistic,
            self.primary.to_vec(),
            self.start_ts,
            self.ttl,
            None,
            self.for_update_ts,
            0,
            self.min_commit_ts,
        )
        .set_last_change(self.last_change_ts, self.versions_to_last_change)
    }

    // Same with `to_lock` but does not copy the primary key.
    pub fn into_lock(self) -> Lock {
        Lock::new(
            LockType::Pessimistic,
            Vec::from(self.primary),
            self.start_ts,
            self.ttl,
            None,
            self.for_update_ts,
            0,
            self.min_commit_ts,
        )
        .set_last_change(self.last_change_ts, self.versions_to_last_change)
    }

    pub fn memory_size(&self) -> usize {
        self.primary.len() + size_of::<Self>()
    }
}

impl std::fmt::Debug for PessimisticLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PessimisticLock")
            .field("primary_key", &log_wrappers::Value::key(&self.primary))
            .field("start_ts", &self.start_ts)
            .field("ttl", &self.ttl)
            .field("for_update_ts", &self.for_update_ts)
            .field("min_commit_ts", &self.min_commit_ts)
            .field("last_change_ts", &self.last_change_ts)
            .field("versions_to_last_change", &self.versions_to_last_change)
            .finish()
    }
}

pub trait LockInfoExt {
    fn is_shared_lock(&self) -> bool;
    fn iter_locks(&self) -> Box<dyn Iterator<Item = &LockInfo> + '_>;
}

impl LockInfoExt for LockInfo {
    fn is_shared_lock(&self) -> bool {
        self.lock_type == Op::SharedLock
    }

    fn iter_locks(&self) -> Box<dyn Iterator<Item = &LockInfo> + '_> {
        if self.is_shared_lock() {
            Box::new(self.get_shared_lock_infos().iter())
        } else {
            Box::new(std::iter::once(self))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lock_type() {
        let (key, value) = (b"key", b"value");
        let mut tests = vec![
            (
                Mutation::make_put(Key::from_raw(key), value.to_vec()),
                LockType::Put,
                FLAG_PUT,
            ),
            (
                Mutation::make_delete(Key::from_raw(key)),
                LockType::Delete,
                FLAG_DELETE,
            ),
            (
                Mutation::make_lock(Key::from_raw(key)),
                LockType::Lock,
                FLAG_LOCK,
            ),
            (
                Mutation::make_shared_lock(Key::from_raw(key)),
                LockType::Lock,
                FLAG_LOCK,
            ),
        ];
        for (i, (mutation, lock_type, flag)) in tests.drain(..).enumerate() {
            let lt = LockType::from_mutation(&mutation).unwrap();
            assert_eq!(
                lt, lock_type,
                "#{}, expect from_mutation({:?}) returns {:?}, but got {:?}",
                i, mutation, lock_type, lt
            );
            let f = lock_type.to_u8();
            assert_eq!(
                f, flag,
                "#{}, expect {:?}.to_u8() returns {:?}, but got {:?}",
                i, lock_type, flag, f
            );
            let lt = LockType::from_u8(flag).unwrap();
            assert_eq!(
                lt, lock_type,
                "#{}, expect from_u8({:?}) returns {:?}, but got {:?})",
                i, flag, lock_type, lt
            );
        }

        assert_eq!(LockType::from_u8(FLAG_SHARED), Some(LockType::Shared));
        assert_eq!(LockType::Shared.to_u8(), FLAG_SHARED);
    }

    #[test]
    fn test_lock() {
        // Test `Lock::to_bytes()` and `Lock::parse()` works as a pair.
        let mut locks = vec![
            Lock::new(
                LockType::Put,
                b"pk".to_vec(),
                1.into(),
                10,
                None,
                TimeStamp::zero(),
                0,
                TimeStamp::zero(),
            ),
            Lock::new(
                LockType::Delete,
                b"pk".to_vec(),
                1.into(),
                10,
                Some(b"short_value".to_vec()),
                TimeStamp::zero(),
                0,
                TimeStamp::zero(),
            ),
            Lock::new(
                LockType::Put,
                b"pk".to_vec(),
                1.into(),
                10,
                None,
                10.into(),
                0,
                TimeStamp::zero(),
            ),
            Lock::new(
                LockType::Delete,
                b"pk".to_vec(),
                1.into(),
                10,
                Some(b"short_value".to_vec()),
                10.into(),
                0,
                TimeStamp::zero(),
            ),
            Lock::new(
                LockType::Put,
                b"pk".to_vec(),
                1.into(),
                10,
                None,
                TimeStamp::zero(),
                16,
                TimeStamp::zero(),
            ),
            Lock::new(
                LockType::Delete,
                b"pk".to_vec(),
                1.into(),
                10,
                Some(b"short_value".to_vec()),
                TimeStamp::zero(),
                16,
                TimeStamp::zero(),
            ),
            Lock::new(
                LockType::Put,
                b"pk".to_vec(),
                1.into(),
                10,
                None,
                10.into(),
                16,
                TimeStamp::zero(),
            ),
            Lock::new(
                LockType::Delete,
                b"pk".to_vec(),
                1.into(),
                10,
                Some(b"short_value".to_vec()),
                10.into(),
                0,
                TimeStamp::zero(),
            ),
            Lock::new(
                LockType::Put,
                b"pkpkpk".to_vec(),
                111.into(),
                222,
                None,
                333.into(),
                444,
                555.into(),
            ),
            Lock::new(
                LockType::Put,
                b"pk".to_vec(),
                111.into(),
                222,
                Some(b"short_value".to_vec()),
                333.into(),
                444,
                555.into(),
            )
            .use_async_commit(vec![]),
            Lock::new(
                LockType::Put,
                b"pk".to_vec(),
                111.into(),
                222,
                Some(b"short_value".to_vec()),
                333.into(),
                444,
                555.into(),
            )
            .use_async_commit(vec![b"k".to_vec()]),
            Lock::new(
                LockType::Put,
                b"pk".to_vec(),
                111.into(),
                222,
                Some(b"short_value".to_vec()),
                333.into(),
                444,
                555.into(),
            )
            .use_async_commit(vec![
                b"k1".to_vec(),
                b"kkkkk2".to_vec(),
                b"k3k3k3k3k3k3".to_vec(),
                b"k".to_vec(),
            ]),
            Lock::new(
                LockType::Put,
                b"pk".to_vec(),
                111.into(),
                222,
                Some(b"short_value".to_vec()),
                333.into(),
                444,
                555.into(),
            )
            .use_async_commit(vec![
                b"k1".to_vec(),
                b"kkkkk2".to_vec(),
                b"k3k3k3k3k3k3".to_vec(),
                b"k".to_vec(),
            ])
            .with_rollback_ts(vec![12.into(), 24.into(), 13.into()]),
            Lock::new(
                LockType::Put,
                b"pk".to_vec(),
                111.into(),
                222,
                Some(b"short_value".to_vec()),
                333.into(),
                444,
                555.into(),
            )
            .with_rollback_ts(vec![12.into(), 24.into(), 13.into()]),
            Lock::new(
                LockType::Lock,
                b"pk".to_vec(),
                1.into(),
                10,
                None,
                6.into(),
                16,
                8.into(),
            )
            .set_last_change(0.into(), 2),
            Lock::new(
                LockType::Lock,
                b"pk".to_vec(),
                1.into(),
                10,
                None,
                6.into(),
                16,
                8.into(),
            )
            .set_last_change(4.into(), 2)
            .set_txn_source(1),
        ];
        for (i, lock) in locks.drain(..).enumerate() {
            let v = lock.to_bytes();
            let l = Lock::parse(&v[..]).unwrap_or_else(|e| panic!("#{} parse() err: {:?}", i, e));
            assert_eq!(l, lock, "#{} expect {:?}, but got {:?}", i, lock, l);
            assert_eq!(lock.encoded_size(), v.len());

            // Borrowing the value must still decode all trailing metadata.
            let parsed = LockWithValueRef::parse(&v).unwrap();
            assert_eq!(parsed.get_value_ref(), lock.short_value.as_deref());
            let Either::Left(metadata) = parsed.get_lock_ref() else {
                panic!("expected ordinary lock");
            };
            assert!(metadata.short_value.is_none());
            let mut metadata = metadata.clone();
            metadata.short_value = parsed.into_owned_value();
            assert_eq!(metadata, lock);

            let expected_info = lock.clone().into_lock_info(b"key".to_vec());
            let borrowed = LockWithValueRef::parse(&v).unwrap();
            let owned = LockWithValueRef::from(Either::Left(lock));
            for parsed in [borrowed, owned] {
                assert_eq!(parsed.into_lock_info(b"key".to_vec()), expected_info);
            }
        }

        // Test `Lock::parse()` handles incorrect input.
        Lock::parse(b"").unwrap_err();
        LockWithValueRef::parse(b"").unwrap_err();

        let lock = Lock::new(
            LockType::Lock,
            b"pk".to_vec(),
            1.into(),
            10,
            Some(b"short_value".to_vec()),
            TimeStamp::zero(),
            0,
            TimeStamp::zero(),
        );
        let mut v = lock.to_bytes();
        Lock::parse(&v[..4]).unwrap_err();
        LockWithValueRef::parse(&v[..4]).unwrap_err();
        // Test `Lock::parse()` ignores unknown bytes.
        v.extend(b"unknown");
        let l = Lock::parse(&v).unwrap();
        assert_eq!(l, lock);
        let (mut metadata, value) = Lock::parse_with_value_ref(&v).unwrap();
        metadata.short_value = value.map(<[u8]>::to_vec);
        assert_eq!(metadata, lock);
    }

    #[test]
    fn test_encoded_size_matches_bytes_at_varint_boundaries() {
        for len in [0, 63, 64, 65, 127, 128, 16383, 16384] {
            for n in [0, 127, 128, 16383, 16384, u64::MAX] {
                let mut lock = Lock::new(
                    LockType::Put,
                    vec![b'p'; len],
                    n.into(),
                    n,
                    Some(vec![b'v'; len]),
                    n.into(),
                    n,
                    n.into(),
                );
                assert_eq!(lock.encoded_size(), lock.to_bytes().len());
                lock.use_async_commit = true;
                lock.secondaries = vec![vec![], vec![b's'; len]];
                lock.rollback_ts = vec![TimeStamp::zero(), n.into()];
                lock.last_change_ts = n.into();
                lock.versions_to_last_change = n;
                lock.txn_source = n;
                lock.is_txn_file = true;
                assert_eq!(lock.encoded_size(), lock.to_bytes().len());
            }
        }
    }

    #[test]
    fn test_parse_lock_shared_locks() {
        let mut shared_locks = SharedLocks::new();
        let lock_10 = Lock::new(
            LockType::Lock,
            b"pk1".to_vec(),
            10.into(),
            100,
            None,
            TimeStamp::zero(),
            0,
            TimeStamp::zero(),
        )
        .set_last_change(30.into(), 2)
        .set_txn_source(8);
        let lock_20 = Lock::new(
            LockType::Pessimistic,
            b"pk2".to_vec(),
            20.into(),
            120,
            None,
            25.into(),
            0,
            40.into(),
        )
        .set_last_change(35.into(), 1)
        .set_txn_source(9);

        shared_locks.insert_lock(lock_10.clone()).unwrap();
        shared_locks.insert_lock(lock_20.clone()).unwrap();

        let parsed = parse_lock(&shared_locks.to_bytes()).unwrap();
        let mut parsed = match parsed {
            Either::Right(shared_locks) => shared_locks,
            Either::Left(_) => panic!("expected SharedLocks"),
        };
        parsed.parse_all();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed.get_lock(&10.into()).unwrap(), Some(&lock_10));
        assert_eq!(parsed.get_lock(&20.into()).unwrap(), Some(&lock_20));

        let encoded = shared_locks.to_bytes();
        let parsed_with_value_ref = LockWithValueRef::parse(&encoded).unwrap();
        let owned_with_value_ref = LockWithValueRef::from(Either::Right(shared_locks));
        for lock_info in [
            parsed.into_lock_info(b"k".to_vec()),
            parsed_with_value_ref.into_lock_info(b"k".to_vec()),
            owned_with_value_ref.into_lock_info(b"k".to_vec()),
        ] {
            assert_eq!(lock_info.get_lock_type(), Op::SharedLock);
            assert_eq!(lock_info.get_key(), b"k");
            assert_eq!(lock_info.get_shared_lock_infos().len(), 2);
            for lock in [&lock_10, &lock_20] {
                let expected = lock.clone().into_lock_info(b"k".to_vec());
                assert!(lock_info.get_shared_lock_infos().contains(&expected));
            }
        }
    }

    #[test]
    fn test_parse_shared_locks_rejects_holder_count_larger_than_remaining_bytes() {
        let mut encoded = vec![LockType::Shared.to_u8(), SHARED_LOCK_TXNS_INFO_PREFIX];
        encoded.encode_var_u64(u64::MAX).unwrap();
        parse_lock(&encoded).unwrap_err();
        LockWithValueRef::parse(&encoded).unwrap_err();
        decode_lock_max_ts(&encoded).unwrap_err();
    }

    #[test]
    fn test_parse_non_shared_lock_rejects_shared_locks() {
        let lock = Lock::new(
            LockType::Lock,
            b"pk".to_vec(),
            10.into(),
            100,
            None,
            TimeStamp::zero(),
            0,
            TimeStamp::zero(),
        );
        assert_eq!(parse_non_shared_lock(&lock.to_bytes()).unwrap(), lock);

        let mut shared_locks = SharedLocks::new();
        shared_locks.insert_lock(lock).unwrap();
        let err = parse_non_shared_lock(&shared_locks.to_bytes()).unwrap_err();
        assert!(err.to_string().contains("expected non-shared lock bytes"));
    }

    #[test]
    fn test_decode_lock_max_ts() {
        let lock = Lock::new(
            LockType::Put,
            b"pk".to_vec(),
            10.into(),
            100,
            None,
            TimeStamp::zero(),
            0,
            TimeStamp::zero(),
        );
        assert_eq!(
            decode_lock_max_ts(&lock.to_bytes()).unwrap(),
            Some(10.into())
        );

        let mut shared_locks = SharedLocks::new();
        for ts in [20_u64, 40, 30] {
            shared_locks
                .insert_lock(Lock::new(
                    LockType::Lock,
                    format!("pk-{ts}").into_bytes(),
                    ts.into(),
                    100,
                    None,
                    TimeStamp::zero(),
                    0,
                    TimeStamp::zero(),
                ))
                .unwrap();
        }
        assert_eq!(
            decode_lock_max_ts(&shared_locks.to_bytes()).unwrap(),
            Some(40.into())
        );

        assert_eq!(
            decode_lock_max_ts(&SharedLocks::new().to_bytes()).unwrap(),
            None
        );
    }

    #[test]
    fn test_shared_locks_shrink_only_flag_basic() {
        let mut shared_locks = SharedLocks::new();
        assert!(!shared_locks.is_shrink_only());
        shared_locks.set_shrink_only();
        assert!(shared_locks.is_shrink_only());

        let parsed = parse_lock(&shared_locks.to_bytes()).unwrap();
        match parsed {
            Either::Right(shared_locks) => assert!(shared_locks.is_shrink_only()),
            Either::Left(_) => panic!("expected SharedLocks"),
        }
    }

    #[test]
    fn test_shared_locks_insert_update_remove() {
        let mut shared_locks = SharedLocks::new();
        let lock = Lock::new(
            LockType::Lock,
            b"pk".to_vec(),
            10.into(),
            100,
            None,
            TimeStamp::zero(),
            0,
            TimeStamp::zero(),
        );
        shared_locks.insert_lock(lock.clone()).unwrap();
        assert!(shared_locks.contains_start_ts(10.into()));

        let updated = lock
            .clone()
            .set_last_change(50.into(), 3)
            .set_txn_source(11);
        shared_locks.update_lock(updated.clone()).unwrap();
        assert_eq!(shared_locks.get_lock(&10.into()).unwrap(), Some(&updated));

        let removed = shared_locks.remove_lock(&10.into()).unwrap();
        assert_eq!(removed, Some(updated));
        assert!(shared_locks.is_empty());
    }

    #[test]
    fn test_shared_locks_truncate_and_filter() {
        let mut shared_locks = SharedLocks::new();
        for ts in [30_u64, 10, 20] {
            shared_locks
                .insert_lock(Lock::new(
                    LockType::Lock,
                    format!("pk-{ts}").into_bytes(),
                    ts.into(),
                    ts,
                    None,
                    TimeStamp::zero(),
                    0,
                    TimeStamp::zero(),
                ))
                .unwrap();
        }

        shared_locks
            .filter_shared_locks(|lock| lock.ts != 20.into())
            .unwrap();
        assert_eq!(shared_locks.len(), 2);
        assert!(!shared_locks.contains_start_ts(20.into()));

        shared_locks.truncate_to(1);
        assert_eq!(shared_locks.len(), 1);
        assert!(shared_locks.contains_start_ts(10.into()));
    }

    #[test]
    fn test_check_ts_conflict() {
        let key = Key::from_raw(b"foo");
        let mut lock = Lock::new(
            LockType::Put,
            vec![],
            100.into(),
            3,
            None,
            TimeStamp::zero(),
            1,
            TimeStamp::zero(),
        );

        let empty = Default::default();

        // Ignore the lock if read ts is less than the lock version
        let status = Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            50.into(),
            &empty,
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap();
        assert!(matches!(
            status,
            CheckTsConflictStatus::BypassLock(BypassLock { by_resolved: false })
        ));

        // Returns the lock if read ts >= lock version
        Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            110.into(),
            &empty,
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap_err();

        // Ignore locks that occurs in the `bypass_locks` set.
        Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            110.into(),
            &TsSet::from_u64s(vec![109]),
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap_err();
        Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            110.into(),
            &TsSet::from_u64s(vec![110]),
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap_err();
        let status = Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            110.into(),
            &TsSet::from_u64s(vec![100]),
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap();
        assert!(matches!(
            status,
            CheckTsConflictStatus::BypassLock(BypassLock { by_resolved: true })
        ));
        let status = Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            110.into(),
            &TsSet::from_u64s(vec![99, 101, 102, 100, 80]),
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap();
        assert!(matches!(
            status,
            CheckTsConflictStatus::BypassLock(BypassLock { by_resolved: true })
        ));

        // Ignore the lock if it is Lock or Pessimistic.
        lock.lock_type = LockType::Lock;
        let status = Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            110.into(),
            &empty,
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap();
        assert!(matches!(
            status,
            CheckTsConflictStatus::BypassLock(BypassLock { by_resolved: false })
        ));
        lock.lock_type = LockType::Pessimistic;
        let status = Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            110.into(),
            &empty,
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap();
        assert!(matches!(
            status,
            CheckTsConflictStatus::BypassLock(BypassLock { by_resolved: false })
        ));

        // Ignore the primary lock when reading the latest committed version by setting
        // u64::MAX as ts
        lock.lock_type = LockType::Put;
        lock.primary = b"foo".to_vec();
        let status = Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            TimeStamp::max(),
            &empty,
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap();
        assert!(matches!(
            status,
            CheckTsConflictStatus::BypassLock(BypassLock { by_resolved: false })
        ));

        // Should not ignore the primary lock of an async commit transaction even if
        // setting u64::MAX as ts
        let async_commit_lock = lock.clone().use_async_commit(vec![]);
        Lock::check_ts_conflict(
            Cow::Borrowed(&async_commit_lock),
            &key,
            TimeStamp::max(),
            &empty,
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap_err();

        // Should not ignore the secondary lock even though reading the latest version
        lock.primary = b"bar".to_vec();
        Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            TimeStamp::max(),
            &empty,
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap_err();

        // Ignore the lock if read ts is less than min_commit_ts
        lock.min_commit_ts = 150.into();
        let status = Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            140.into(),
            &empty,
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap();
        assert!(matches!(
            status,
            CheckTsConflictStatus::BypassLock(BypassLock { by_resolved: false })
        ));
        Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            150.into(),
            &empty,
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap_err();
        Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            160.into(),
            &empty,
            &TsSet::Empty,
            IsolationLevel::Si,
        )
        .unwrap_err();
    }

    fn lock_for_read_test(lock_type: LockType, value: Option<Vec<u8>>) -> Lock {
        Lock::new(
            lock_type,
            b"primary".to_vec(),
            10.into(),
            3,
            value,
            TimeStamp::zero(),
            1,
            TimeStamp::zero(),
        )
    }

    fn assert_read_lock_conflict(result: Result<ReadLockAction>) {
        let err = result.unwrap_err();
        match err.0.as_ref() {
            ErrorInner::KeyIsLocked(info) => {
                assert_eq!(info.get_key(), b"key");
                assert_eq!(info.get_lock_version(), 10);
            }
            other => panic!("expected KeyIsLocked, got {:?}", other),
        }
    }

    fn check_owned_lock_for_read(
        lock: LockOrSharedLocks,
        key: &Key,
        ts: TimeStamp,
        bypass_locks: &TsSet,
        access_locks: &TsSet,
        require_commit_ts: bool,
        iso_level: IsolationLevel,
    ) -> Result<ReadLockAction> {
        check_lock_for_read(
            lock.into(),
            key,
            ts,
            bypass_locks,
            access_locks,
            require_commit_ts,
            iso_level,
        )
    }

    fn check_encoded_lock_for_read(
        lock: LockOrSharedLocks,
        key: &Key,
        ts: TimeStamp,
        bypass_locks: &TsSet,
        access_locks: &TsSet,
        require_commit_ts: bool,
        iso_level: IsolationLevel,
    ) -> Result<ReadLockAction> {
        let encoded = match lock {
            Either::Left(lock) => lock.to_bytes(),
            Either::Right(locks) => locks.to_bytes(),
        };
        check_lock_for_read(
            LockWithValueRef::parse(&encoded)?,
            key,
            ts,
            bypass_locks,
            access_locks,
            require_commit_ts,
            iso_level,
        )
    }

    #[test]
    fn test_lock_with_value_ref_borrows_large_value_before_bypass() {
        let value = vec![b'v'; 1024 * 1024];
        let mut lock = lock_for_read_test(LockType::Put, Some(value.clone()))
            .use_async_commit(vec![b"secondary".to_vec()])
            .with_rollback_ts(vec![11.into()])
            .set_last_change(5.into(), 2)
            .set_txn_source(3);
        lock.min_commit_ts = 30.into();
        lock.is_txn_file = true;
        let encoded = lock.to_bytes();
        let parsed = LockWithValueRef::parse(&encoded).unwrap();
        let borrowed_value = parsed.get_value_ref().unwrap();
        assert_eq!(borrowed_value, value.as_slice());
        // The value is a view into the encoded record, not a separate buffer.
        let encoded_start = encoded.as_ptr() as usize;
        let value_start = borrowed_value.as_ptr() as usize;
        assert!(value_start >= encoded_start);
        assert!(value_start + borrowed_value.len() <= encoded_start + encoded.len());
        lock.short_value = None;
        let Either::Left(metadata) = parsed.get_lock_ref() else {
            panic!("expected ordinary lock");
        };
        assert_eq!(metadata, &lock);

        // min_commit_ts follows the value in the encoding and takes precedence
        // over the committed hint, so the borrowed value is never materialized.
        let action = check_lock_for_read(
            parsed,
            &Key::from_raw(b"key"),
            20.into(),
            &TsSet::Empty,
            &TsSet::from_u64s(vec![10]),
            false,
            IsolationLevel::Si,
        )
        .unwrap();
        assert!(matches!(
            action,
            ReadLockAction::Bypass(BypassLock { by_resolved: false })
        ));
    }

    #[test]
    fn test_lock_with_value_ref_rejects_truncated_metadata_after_value() {
        let mut lock = lock_for_read_test(LockType::Put, Some(b"value".to_vec()));
        lock.min_commit_ts = 30.into();
        let mut encoded = lock.to_bytes();
        // Truncate the final min_commit_ts field without touching the value.
        encoded.pop();
        LockWithValueRef::parse(&encoded).unwrap_err();
        Lock::parse(&encoded).unwrap_err();
    }

    #[test]
    fn test_lock_with_value_ref_moves_owned_value_without_copying() {
        let value = vec![b'v'; 1024];
        let value_ptr = value.as_ptr();
        let lock = lock_for_read_test(LockType::Put, Some(value));
        let parsed = LockWithValueRef::from(Either::Left(lock));
        let Either::Left(metadata) = parsed.get_lock_ref() else {
            panic!("expected ordinary lock");
        };
        assert!(metadata.short_value.is_none());
        let value = parsed.into_owned_value().unwrap();
        assert_eq!(value.as_ptr(), value_ptr);
        assert_eq!(value, vec![b'v'; 1024]);
    }

    #[test]
    fn test_check_ts_conflict_reports_committed_put_and_delete() {
        let key = Key::from_raw(b"key");
        let committed_locks = TsSet::from_u64s(vec![10]);
        for lock_type in [LockType::Put, LockType::Delete] {
            let lock = lock_for_read_test(lock_type, None);
            let status = Lock::check_ts_conflict(
                Cow::Borrowed(&lock),
                &key,
                20.into(),
                &TsSet::Empty,
                &committed_locks,
                IsolationLevel::Si,
            )
            .unwrap();
            assert!(matches!(status, CheckTsConflictStatus::CommittedLock));
        }
    }

    #[test]
    fn test_check_ts_conflict_committed_hint_preserves_latest_primary_bypass() {
        let key = Key::from_raw(b"primary");
        let committed_locks = TsSet::from_u64s(vec![10]);
        let lock = lock_for_read_test(LockType::Put, Some(b"value".to_vec()));
        let status = Lock::check_ts_conflict(
            Cow::Borrowed(&lock),
            &key,
            TimeStamp::max(),
            &TsSet::Empty,
            &committed_locks,
            IsolationLevel::Si,
        )
        .unwrap();
        assert!(matches!(
            status,
            CheckTsConflictStatus::BypassLock(BypassLock { by_resolved: false })
        ));

        // Async commit and 1PC primaries still need the committed hint.
        let async_commit_lock = lock.clone().use_async_commit(vec![]);
        let mut one_pc_lock = lock;
        one_pc_lock.use_one_pc = true;
        for lock in [async_commit_lock, one_pc_lock] {
            let status = Lock::check_ts_conflict(
                Cow::Borrowed(&lock),
                &key,
                TimeStamp::max(),
                &TsSet::Empty,
                &committed_locks,
                IsolationLevel::Si,
            )
            .unwrap();
            assert!(matches!(status, CheckTsConflictStatus::CommittedLock));
            let err = Lock::check_ts_conflict(
                Cow::Borrowed(&lock),
                &key,
                TimeStamp::max(),
                &TsSet::Empty,
                &TsSet::Empty,
                IsolationLevel::Si,
            )
            .unwrap_err();
            match err.0.as_ref() {
                ErrorInner::KeyIsLocked(info) => {
                    assert_eq!(info.get_key(), b"primary");
                    assert_eq!(info.get_lock_version(), 10);
                }
                other => panic!("expected KeyIsLocked, got {:?}", other),
            }
        }
    }

    #[test]
    fn test_check_lock_for_read_reads_through_put_and_delete() {
        for check in [check_owned_lock_for_read, check_encoded_lock_for_read] {
            let key = Key::from_raw(b"key");
            let access_locks = TsSet::from_u64s(vec![10]);
            let large_value = vec![b'v'; crate::SHORT_VALUE_MAX_LEN + 1];
            let cases = [
                (LockType::Put, Some(large_value.clone()), large_value),
                (LockType::Put, Some(Vec::new()), Vec::new()),
                (LockType::Delete, None, Vec::new()),
            ];

            for (lock_type, lock_value, expected_value) in cases {
                let action = check(
                    Either::Left(lock_for_read_test(lock_type, lock_value)),
                    &key,
                    20.into(),
                    &TsSet::Empty,
                    &access_locks,
                    false,
                    IsolationLevel::Si,
                )
                .unwrap();
                match action {
                    ReadLockAction::ReadThrough(entry) => {
                        assert_eq!(entry.value, expected_value);
                        assert_eq!(entry.commit_ts, None);
                    }
                    ReadLockAction::Bypass(_) => {
                        panic!("expected read-through for {:?}", lock_type)
                    }
                }

                // Resolved hints take precedence over committed hints. Locks
                // already excluded by timestamp/type checks must not count as
                // resolved-hint bypasses even when the hint matches.
                for (read_ts, min_commit_ts, expected_resolved) in
                    [(20, 0, true), (5, 0, false), (20, 30, false)]
                {
                    for require_commit_ts in [false, true] {
                        let mut lock = lock_for_read_test(lock_type, Some(b"value".to_vec()));
                        lock.min_commit_ts = min_commit_ts.into();
                        let action = check(
                            Either::Left(lock),
                            &key,
                            read_ts.into(),
                            &access_locks,
                            &access_locks,
                            require_commit_ts,
                            IsolationLevel::Si,
                        )
                        .unwrap();
                        assert!(matches!(
                            action,
                            ReadLockAction::Bypass(bypass) if bypass.by_resolved == expected_resolved
                        ));
                    }
                }
            }
            for lock_type in [LockType::Lock, LockType::Pessimistic] {
                let action = check(
                    Either::Left(lock_for_read_test(lock_type, None)),
                    &key,
                    20.into(),
                    &access_locks,
                    &access_locks,
                    false,
                    IsolationLevel::Si,
                )
                .unwrap();
                assert!(matches!(
                    action,
                    ReadLockAction::Bypass(BypassLock { by_resolved: false })
                ));
            }
        }
    }

    #[test]
    fn test_check_lock_for_read_keeps_conflict_without_usable_value_or_commit_ts() {
        for check in [check_owned_lock_for_read, check_encoded_lock_for_read] {
            let key = Key::from_raw(b"key");
            let access_locks = TsSet::from_u64s(vec![10]);
            for lock_type in [LockType::Put, LockType::Delete] {
                let value = (lock_type == LockType::Put).then(|| b"value".to_vec());
                assert_read_lock_conflict(check(
                    Either::Left(lock_for_read_test(lock_type, value)),
                    &key,
                    20.into(),
                    &TsSet::Empty,
                    &access_locks,
                    true,
                    IsolationLevel::Si,
                ));
            }

            assert_read_lock_conflict(check(
                Either::Left(lock_for_read_test(LockType::Put, None)),
                &key,
                20.into(),
                &TsSet::Empty,
                &access_locks,
                false,
                IsolationLevel::Si,
            ));
            assert_read_lock_conflict(check(
                Either::Left(lock_for_read_test(LockType::Put, Some(b"value".to_vec()))),
                &key,
                20.into(),
                &TsSet::Empty,
                &TsSet::from_u64s(vec![11]),
                false,
                IsolationLevel::Si,
            ));
        }
    }

    #[test]
    fn test_check_lock_for_read_does_not_read_through_rc_conflicts() {
        for check in [check_owned_lock_for_read, check_encoded_lock_for_read] {
            let key = Key::from_raw(b"key");
            let access_locks = TsSet::from_u64s(vec![10]);
            let lock = lock_for_read_test(LockType::Put, Some(b"value".to_vec()));
            let err = check(
                Either::Left(lock),
                &key,
                20.into(),
                &TsSet::Empty,
                &access_locks,
                false,
                IsolationLevel::RcCheckTs,
            )
            .unwrap_err();
            assert!(matches!(err.0.as_ref(), ErrorInner::WriteConflict { .. }));
        }
    }

    #[test]
    fn test_check_lock_for_read_bypasses_shared_locks() {
        for check in [check_owned_lock_for_read, check_encoded_lock_for_read] {
            let key = Key::from_raw(b"key");
            let mut shared_locks = SharedLocks::new();
            shared_locks
                .insert_lock(lock_for_read_test(LockType::Lock, None))
                .unwrap();
            assert!(matches!(
                check(
                    Either::Right(shared_locks),
                    &key,
                    20.into(),
                    &TsSet::from_u64s(vec![10]),
                    &TsSet::from_u64s(vec![10]),
                    false,
                    IsolationLevel::Si,
                ),
                Ok(ReadLockAction::Bypass(BypassLock { by_resolved: false }))
            ));
        }
    }

    #[test]
    fn test_check_ts_conflict_rc_check_ts() {
        let k1 = Key::from_raw(b"k1");
        let mut lock = Lock::new(
            LockType::Put,
            vec![],
            100.into(),
            3,
            None,
            100.into(),
            1,
            TimeStamp::zero(),
        );

        let empty = Default::default();

        // Ignore locks that occurs in the `bypass_locks` set.
        let bypass = Lock::check_ts_conflict_rc_check_ts(
            Cow::Borrowed(&lock),
            &k1,
            50.into(),
            &TsSet::from_u64s(vec![100]),
        )
        .unwrap();

        assert!(bypass.by_resolved);

        // Ignore locks if the lock type are Pessimistic or Lock.
        lock.lock_type = LockType::Pessimistic;
        let bypass =
            Lock::check_ts_conflict_rc_check_ts(Cow::Borrowed(&lock), &k1, 50.into(), &empty)
                .unwrap();
        assert!(!bypass.by_resolved);
        lock.lock_type = LockType::Lock;
        let bypass =
            Lock::check_ts_conflict_rc_check_ts(Cow::Borrowed(&lock), &k1, 50.into(), &empty)
                .unwrap();
        assert!(!bypass.by_resolved);

        // Report error even if read ts is less than the lock version.
        lock.lock_type = LockType::Put;
        Lock::check_ts_conflict_rc_check_ts(Cow::Borrowed(&lock), &k1, 50.into(), &empty)
            .unwrap_err();
        Lock::check_ts_conflict_rc_check_ts(Cow::Borrowed(&lock), &k1, 110.into(), &empty)
            .unwrap_err();

        // Report error if for other lock types.
        lock.lock_type = LockType::Delete;
        Lock::check_ts_conflict_rc_check_ts(Cow::Borrowed(&lock), &k1, 50.into(), &empty)
            .unwrap_err();
    }

    #[test]
    fn test_customize_debug() {
        let mut lock = Lock::new(
            LockType::Put,
            b"pk".to_vec(),
            100.into(),
            3,
            Option::from(b"short_value".to_vec()),
            101.into(),
            10,
            127.into(),
        )
        .use_async_commit(vec![
            b"secondary_k1".to_vec(),
            b"secondary_kkkkk2".to_vec(),
            b"secondary_k3k3k3k3k3k3".to_vec(),
            b"secondary_k4".to_vec(),
        ])
        .set_last_change(80.into(), 4);

        log_wrappers::set_redact_info_log(false);
        assert_eq!(
            format!("{:?}", lock),
            "Lock { lock_type: Put, primary_key: 706B, start_ts: TimeStamp(100), ttl: 3, \
            short_value: 73686F72745F76616C7565, for_update_ts: TimeStamp(101), txn_size: 10, \
            min_commit_ts: TimeStamp(127), is_txn_file: false, use_async_commit: true, \
            secondaries: [7365636F6E646172795F6B31, 7365636F6E646172795F6B6B6B6B6B32, \
            7365636F6E646172795F6B336B336B336B336B336B33, 7365636F6E646172795F6B34], rollback_ts: [], \
            last_change_ts: TimeStamp(80), versions_to_last_change: 4, txn_source: 0 }"
        );
        log_wrappers::set_redact_info_log(true);
        let redact_result = format!("{:?}", lock);
        log_wrappers::set_redact_info_log(false);
        assert_eq!(
            redact_result,
            "Lock { lock_type: Put, primary_key: ?, start_ts: TimeStamp(100), ttl: 3, \
            short_value: ?, for_update_ts: TimeStamp(101), txn_size: 10, min_commit_ts: TimeStamp(127), \
            is_txn_file: false, \
            use_async_commit: true, secondaries: [?, ?, ?, ?], rollback_ts: [], \
            last_change_ts: TimeStamp(80), versions_to_last_change: 4, txn_source: 0 }"
        );

        // Detached values must honor redaction for both borrowed and owned inputs.
        for (value, expected_value, expected_redacted_value) in [
            (
                Some(b"short_value".to_vec()),
                "Some(73686F72745F76616C7565)",
                "Some(?)",
            ),
            (Some(Vec::new()), "Some()", "Some(?)"),
            (None, "None", "None"),
        ] {
            lock.short_value = value;
            let encoded = lock.to_bytes();
            let borrowed = LockWithValueRef::parse(&encoded).unwrap();
            let owned = LockWithValueRef::from(Either::Left(lock.clone()));
            for parsed in [borrowed, owned] {
                let debug_result = format!("{:?}", parsed);
                assert!(debug_result.ends_with(&format!(", value: {} }}", expected_value)));

                log_wrappers::set_redact_info_log(true);
                let redact_result = format!("{:?}", parsed);
                log_wrappers::set_redact_info_log(false);
                assert!(
                    redact_result.ends_with(&format!(", value: {} }}", expected_redacted_value))
                );
                assert!(redact_result.contains("primary_key: ?"));
                assert!(redact_result.contains("secondaries: [?, ?, ?, ?]"));
            }
        }

        lock.short_value = None;
        lock.secondaries = Vec::default();
        log_wrappers::set_redact_info_log(false);
        assert_eq!(
            format!("{:?}", lock),
            "Lock { lock_type: Put, primary_key: 706B, start_ts: TimeStamp(100), ttl: 3, short_value: , \
            for_update_ts: TimeStamp(101), txn_size: 10, min_commit_ts: TimeStamp(127), \
            is_txn_file: false, use_async_commit: true, secondaries: [], rollback_ts: [], \
            last_change_ts: TimeStamp(80), \
            versions_to_last_change: 4, txn_source: 0 }"
        );
        log_wrappers::set_redact_info_log(true);
        let redact_result = format!("{:?}", lock);
        log_wrappers::set_redact_info_log(false);
        assert_eq!(
            redact_result,
            "Lock { lock_type: Put, primary_key: ?, start_ts: TimeStamp(100), ttl: 3, short_value: ?, \
            for_update_ts: TimeStamp(101), txn_size: 10, min_commit_ts: TimeStamp(127), \
            is_txn_file: false, use_async_commit: true, secondaries: [], rollback_ts: [], \
            last_change_ts: TimeStamp(80), \
            versions_to_last_change: 4, txn_source: 0 }"
        );
    }

    #[test]
    fn test_pessimistic_lock_to_lock() {
        let pessimistic_lock = PessimisticLock {
            primary: b"primary".to_vec().into_boxed_slice(),
            start_ts: 5.into(),
            ttl: 1000,
            for_update_ts: 10.into(),
            min_commit_ts: 20.into(),
            last_change_ts: 8.into(),
            versions_to_last_change: 2,
        };
        let expected_lock = Lock {
            lock_type: LockType::Pessimistic,
            primary: b"primary".to_vec(),
            ts: 5.into(),
            ttl: 1000,
            short_value: None,
            for_update_ts: 10.into(),
            txn_size: 0,
            min_commit_ts: 20.into(),
            use_async_commit: false,
            is_txn_file: false,
            use_one_pc: false,
            secondaries: vec![],
            rollback_ts: vec![],
            last_change_ts: 8.into(),
            versions_to_last_change: 2,
            txn_source: 0,
        };
        assert_eq!(pessimistic_lock.to_lock(), expected_lock);
        assert_eq!(pessimistic_lock.into_lock(), expected_lock);
    }

    #[test]
    fn test_pessimistic_lock_customize_debug() {
        let pessimistic_lock = PessimisticLock {
            primary: b"primary".to_vec().into_boxed_slice(),
            start_ts: 5.into(),
            ttl: 1000,
            for_update_ts: 10.into(),
            min_commit_ts: 20.into(),
            last_change_ts: 8.into(),
            versions_to_last_change: 2,
        };
        assert_eq!(
            format!("{:?}", pessimistic_lock),
            "PessimisticLock { primary_key: 7072696D617279, start_ts: TimeStamp(5), ttl: 1000, \
            for_update_ts: TimeStamp(10), min_commit_ts: TimeStamp(20), last_change_ts: TimeStamp(8), \
            versions_to_last_change: 2 }"
        );
        log_wrappers::set_redact_info_log(true);
        let redact_result = format!("{:?}", pessimistic_lock);
        log_wrappers::set_redact_info_log(false);
        assert_eq!(
            redact_result,
            "PessimisticLock { primary_key: ?, start_ts: TimeStamp(5), ttl: 1000, \
            for_update_ts: TimeStamp(10), min_commit_ts: TimeStamp(20), last_change_ts: TimeStamp(8), \
            versions_to_last_change: 2 }"
        );
    }

    #[test]
    fn test_pessimistic_lock_memory_size() {
        let lock = PessimisticLock {
            primary: b"primary".to_vec().into_boxed_slice(),
            start_ts: 5.into(),
            ttl: 1000,
            for_update_ts: 10.into(),
            min_commit_ts: 20.into(),
            last_change_ts: 8.into(),
            versions_to_last_change: 2,
        };
        // 7 bytes for primary key, 16 bytes for Box<[u8]>, and 6 8-byte integers.
        assert_eq!(lock.memory_size(), 7 + 16 + 6 * 8);
    }
}
