// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Checked decoding of ResolveLock, including the old builder's missing tags.

use std::convert::TryInto;

use api_version::api_v2::{
    KEYSPACE_PREFIX_LEN, TIDB_META_KEY_PREFIX, TIDB_TABLE_KEY_PREFIX, TXN_KEY_PREFIX,
};
use byteorder::{ByteOrder, LittleEndian};
use kvproto::metapb::Region;

use super::{CustomRaftLogType, HEADER_SIZE, ResolveLockLogEntry, SharedLockModifyRef};
use crate::store::{raw_end_key, raw_start_key};

/// A keyspace established by region bounds or the trusted single-keyspace batch
/// contract. The generic byte iterator must not assume that contract.
#[derive(Clone, Copy)]
pub(super) struct RecoveryScope([u8; KEYSPACE_PREFIX_LEN]);

impl RecoveryScope {
    pub(super) fn from_region(region: &Region) -> Option<Self> {
        let start = raw_start_key(region);
        let end = raw_end_key(region);
        let prefix: [u8; KEYSPACE_PREFIX_LEN] =
            start.get(..KEYSPACE_PREFIX_LEN)?.try_into().ok()?;
        if prefix[0] != TXN_KEY_PREFIX || start >= end {
            return None;
        }
        // Using the entire prefix also handles keyspace 0xffffff: its exclusive
        // upper bound is y\0\0\0, not the wrapped x\0\0\0.
        let upper = (u32::from_be_bytes(prefix) + 1).to_be_bytes();
        (end.as_slice() <= upper.as_slice()).then_some(Self(prefix))
    }

    /// Only for callers that already guarantee an API v2 TiDB batch never spans
    /// keyspaces. The legacy bug drops tags ONLY after the first item of a
    /// group, so the first tagged key is an intact anchor, before any
    /// repair occurs. Checking repaired keys alone would not establish this
    /// caller contract.
    pub(super) fn from_single_keyspace_batch(bytes: &[u8]) -> Option<Self> {
        let mut cursor = Cursor {
            remaining: bytes,
            offset: 0,
        };
        if cursor.take(HEADER_SIZE).ok()?[0] != CustomRaftLogType::ResolveLock as u8
            || !matches!(cursor.byte().ok()?, 2 | 3 | 13 | 14 | 15)
        {
            return None;
        }
        let key = cursor.key().ok()?;
        let prefix: [u8; KEYSPACE_PREFIX_LEN] = key.get(..KEYSPACE_PREFIX_LEN)?.try_into().ok()?;
        let scope = Self(prefix);
        (prefix[0] == TXN_KEY_PREFIX && scope.permits_duplicate(key)).then_some(scope)
    }

    fn contains(self, key: &[u8]) -> bool {
        key.starts_with(&self.0)
    }

    fn permits_duplicate(self, key: &[u8]) -> bool {
        self.contains(key)
            && matches!(
                key.get(KEYSPACE_PREFIX_LEN),
                Some(&TIDB_TABLE_KEY_PREFIX | &TIDB_META_KEY_PREFIX)
            )
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid ResolveLock at byte {offset}: {reason}")]
pub(crate) struct DecodeError {
    offset: usize,
    reason: &'static str,
}

struct Cursor<'a> {
    remaining: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn error(&self, reason: &'static str) -> DecodeError {
        DecodeError {
            offset: self.offset,
            reason,
        }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
        let bytes = self
            .remaining
            .get(..len)
            .ok_or_else(|| self.error("truncated record"))?;
        self.remaining = &self.remaining[len..];
        self.offset += len;
        Ok(bytes)
    }

    fn byte(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take(1)?[0])
    }

    fn key(&mut self) -> Result<&'a [u8], DecodeError> {
        let len = LittleEndian::read_u16(self.take(2)?) as usize;
        self.take(len)
    }

    fn timestamp(&mut self) -> Result<u64, DecodeError> {
        Ok(LittleEndian::read_u64(self.take(8)?))
    }

    fn value(&mut self) -> Result<&'a [u8], DecodeError> {
        let len = LittleEndian::read_u32(self.take(4)?) as usize;
        self.take(len)
    }
}

fn walk<'a>(
    bytes: &'a [u8],
    scope: Option<RecoveryScope>,
    mut visit: impl FnMut(ResolveLockLogEntry<'a>),
) -> Result<usize, DecodeError> {
    let mut cursor = Cursor {
        remaining: bytes,
        offset: 0,
    };
    if cursor.take(HEADER_SIZE)?[0] != CustomRaftLogType::ResolveLock as u8 {
        return Err(cursor.error("expected ResolveLock header"));
    }
    let mut duplicates = 0;
    while !cursor.remaining.is_empty() {
        let tag = cursor.byte()?;
        if !matches!(tag, 2 | 3 | 13 | 14 | 15) {
            return Err(cursor.error("unsupported record type"));
        }
        let payload = cursor.remaining;
        let key = cursor.key()?;
        if scope.is_some_and(|scope| !scope.contains(key)) {
            return Err(cursor.error("record outside trusted keyspace"));
        }
        let entry = match tag {
            2 => ResolveLockLogEntry::Commit {
                key,
                commit_ts: cursor.timestamp()?,
            },
            3 => {
                let start_ts = cursor.timestamp()?;
                let delete = cursor.byte()?;
                if delete > 1 || (start_ts == 0 && delete == 0) {
                    return Err(cursor.error("invalid rollback deletion flag"));
                }
                // Exactly u16 length + L key bytes + u64 ts + u8 delete: L+11.
                let payload = &payload[..payload.len() - cursor.remaining.len()];
                let len = payload.len();
                while start_ts != 0
                    && cursor.remaining.len() >= len
                    && cursor.remaining.starts_with(&payload[..len - 1])
                    && cursor.remaining[len - 1] == 0
                {
                    if matches!(payload[0], 2 | 3 | 13 | 14 | 15)
                        && !scope.is_some_and(|scope| scope.permits_duplicate(key))
                    {
                        return Err(cursor
                            .error("ambiguous duplicate needs a trusted API v2 TiDB keyspace"));
                    }
                    // In the trusted domain a tagged interpretation shifts the
                    // key from [x,a,b,c,t/m] to [a,b,c,t/m,...]. Its prefix cannot
                    // be [x,a,b,c] for ANY keyspace id. Thus this cannot consume
                    // a valid tagged record, even if L's low byte is a type.
                    cursor.take(len)?;
                    duplicates += 1;
                }
                ResolveLockLogEntry::Rollback {
                    key,
                    start_ts,
                    delete_lock: delete != 0,
                }
            }
            13 => ResolveLockLogEntry::SharedLockModify(SharedLockModifyRef::WritePut {
                key,
                commit_ts: cursor.timestamp()?,
                value: cursor.value()?,
            }),
            14 => ResolveLockLogEntry::SharedLockModify(SharedLockModifyRef::LockPut {
                key,
                value: cursor.value()?,
            }),
            15 => ResolveLockLogEntry::SharedLockModify(SharedLockModifyRef::LockDelete { key }),
            _ => unreachable!(),
        };
        visit(entry);
    }
    Ok(duplicates)
}

/// Two passes over immutable bytes: no callback (hence no lock-cache or engine
/// mutation) occurs unless the ENTIRE entry validates. Both passes use the same
/// parser; memory usage is constant, including for very long duplicate runs.
pub(super) fn visit<'a>(
    bytes: &'a [u8],
    scope: Option<RecoveryScope>,
    visit: impl FnMut(ResolveLockLogEntry<'a>),
) -> Result<usize, DecodeError> {
    let duplicates = walk(bytes, scope, |_| {})?;
    walk(bytes, scope, visit)?;
    Ok(duplicates)
}

#[cfg(test)]
#[path = "resolve_lock_tests.rs"]
pub(crate) mod tests;
