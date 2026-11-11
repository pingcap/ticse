// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
// #[PerformanceCriticalPath]
use api_version::ApiV2;
use tikv_util::box_err;
use txn_types::{Key, Lock, SharedLocks, TimeStamp, Write, WriteType};

use crate::storage::{
    Snapshot, TxnStatus,
    mvcc::{
        ErrorInner, LockType, MvccTxn, ReleasedLock, Result, SnapshotReader, TxnCommitRecord,
        metrics::MVCC_CHECK_TXN_STATUS_COUNTER_VEC, reader::OverlappedWrite,
    },
    txn::{
        actions::reject_txn_file_lock,
        commands::{find_mvcc_infos_by_key, find_mvcc_infos_by_key_async},
    },
};

/// Rejects suspicious rollback keys only after the target lock is confirmed
/// missing.
#[inline]
pub(crate) fn reject_duplicated_keyspace_prefix_for_missing_lock_rollback(key: &Key) -> Result<()> {
    let raw_key = key.to_raw()?;
    if ApiV2::has_duplicated_keyspace_prefix(&raw_key) {
        return Err(ErrorInner::Other(box_err!(
            "missing-lock rollback key contains duplicated API V2 keyspace prefix: {}",
            log_wrappers::Value::key(&raw_key)
        ))
        .into());
    }
    Ok(())
}

// Check whether there's an overlapped write record, and then perform rollback.
// The actual behavior to do the rollback differs according to whether there's
// an overlapped write record.
#[maybe_async::both]
pub async fn check_txn_status_lock_exists(
    txn: &mut MvccTxn,
    reader: &mut SnapshotReader<impl Snapshot>,
    primary_key: Key,
    mut lock: Lock,
    current_ts: TimeStamp,
    caller_start_ts: TimeStamp,
    force_sync_commit: bool,
    resolving_pessimistic_lock: bool,
    verify_is_primary: bool,
) -> Result<(TxnStatus, Option<ReleasedLock>)> {
    reject_txn_file_lock(&lock, &primary_key)?;
    if verify_is_primary && !primary_key.is_encoded_from(&lock.primary) {
        // Return the current lock info to tell the client what the actual primary is.
        return Err(
            ErrorInner::PrimaryMismatch(lock.into_lock_info(primary_key.into_raw()?)).into(),
        );
    }

    // Never rollback or push forward min_commit_ts in check_txn_status if it's
    // using async commit. Rollback of async-commit locks are done during
    // ResolveLock.
    if lock.use_async_commit && !force_sync_commit {
        return Ok((TxnStatus::uncommitted(lock, false), None));
    }

    let is_pessimistic_txn = !lock.for_update_ts.is_zero();
    if lock.ts.physical() + lock.ttl < current_ts.physical() {
        // If the lock is expired, clean it up.
        // If the resolving and primary key lock are both pessimistic locks, just unlock
        // the primary pessimistic lock and do not write rollback records.
        return if resolving_pessimistic_lock && lock.lock_type == LockType::Pessimistic {
            let released = txn.unlock_key(primary_key, is_pessimistic_txn, TimeStamp::zero());
            MVCC_CHECK_TXN_STATUS_COUNTER_VEC.pessimistic_rollback.inc();
            Ok((TxnStatus::PessimisticRollBack, released))
        } else {
            let released =
                rollback_lock(txn, reader, primary_key, &lock, is_pessimistic_txn, true).await?;
            MVCC_CHECK_TXN_STATUS_COUNTER_VEC.rollback.inc();
            Ok((TxnStatus::TtlExpire, released))
        };
    }

    // If lock.min_commit_ts is 0, it's not a large transaction and we can't push
    // forward its min_commit_ts otherwise the transaction can't be committed by
    // old version TiDB during rolling update.
    if !lock.min_commit_ts.is_zero()
        && !caller_start_ts.is_max()
        // Push forward the min_commit_ts so that reading won't be blocked by locks.
        && caller_start_ts >= lock.min_commit_ts
    {
        lock.min_commit_ts = caller_start_ts.next();

        if lock.min_commit_ts < current_ts {
            lock.min_commit_ts = current_ts;
        }

        txn.put_lock(primary_key, &lock);
        MVCC_CHECK_TXN_STATUS_COUNTER_VEC.update_ts.inc();
    }

    // As long as the primary lock's min_commit_ts > caller_start_ts, locks belong
    // to the same transaction can't block reading. Return MinCommitTsPushed
    // result to the client to let it bypass locks.
    let min_commit_ts_pushed = (!caller_start_ts.is_zero() && lock.min_commit_ts > caller_start_ts)
        // If the caller_start_ts is max, it's a point get in the autocommit transaction.
        // We don't push forward lock's min_commit_ts and the point get can ignore the lock
        // next time because it's not committed yet.
        || caller_start_ts.is_max();

    Ok((TxnStatus::uncommitted(lock, min_commit_ts_pushed), None))
}

#[maybe_async::both]
pub async fn check_txn_status_missing_lock(
    txn: &mut MvccTxn,
    reader: &mut SnapshotReader<impl Snapshot>,
    primary_key: Key,
    mismatch_lock: Option<Lock>,
    action: MissingLockAction,
    resolving_pessimistic_lock: bool,
) -> Result<TxnStatus> {
    MVCC_CHECK_TXN_STATUS_COUNTER_VEC.get_commit_info.inc();

    match reader.get_txn_commit_record(&primary_key).await? {
        TxnCommitRecord::SingleRecord { commit_ts, write } => {
            if write.write_type == WriteType::Rollback {
                Ok(TxnStatus::RolledBack)
            } else {
                Ok(TxnStatus::committed(commit_ts))
            }
        }
        TxnCommitRecord::OverlappedRollback { .. } => Ok(TxnStatus::RolledBack),
        TxnCommitRecord::None { overlapped_write } => {
            if MissingLockAction::ReturnError == action {
                return Err(ErrorInner::TxnNotFound {
                    start_ts: reader.start_ts,
                    key: primary_key.into_raw()?,
                }
                .into());
            }
            if resolving_pessimistic_lock {
                return Ok(TxnStatus::LockNotExistDoNothing);
            }

            reject_duplicated_keyspace_prefix_for_missing_lock_rollback(&primary_key)?;

            let ts = reader.start_ts;

            // collapse previous rollback if exist.
            if action.collapse_rollback() {
                collapse_prev_rollback(txn, reader, &primary_key)?;
            }

            if let (Some(l), None) = (mismatch_lock, overlapped_write.as_ref()) {
                txn.mark_rollback_on_mismatching_lock(
                    &primary_key,
                    l,
                    action == MissingLockAction::ProtectedRollback,
                );
            }

            // Insert a Rollback to Write CF in case that a stale prewrite
            // command is received after a cleanup command.
            if let Some(write) = action.construct_write(ts, overlapped_write) {
                txn.put_write(primary_key, ts, write.as_ref().to_bytes());
            }
            MVCC_CHECK_TXN_STATUS_COUNTER_VEC.rollback.inc();

            Ok(TxnStatus::LockNotExist)
        }
    }
}

#[maybe_async::both]
pub async fn rollback_lock(
    txn: &mut MvccTxn,
    reader: &mut SnapshotReader<impl Snapshot>,
    key: Key,
    lock: &Lock,
    is_pessimistic_txn: bool,
    collapse_rollback: bool,
) -> Result<Option<ReleasedLock>> {
    let overlapped_write = match reader.get_txn_commit_record(&key).await? {
        TxnCommitRecord::None { overlapped_write } => overlapped_write,
        TxnCommitRecord::SingleRecord { write, .. } if write.write_type != WriteType::Rollback => {
            let (_, writes, _) = find_mvcc_infos_by_key(reader, &key, TimeStamp::max())
                .await
                .unwrap();
            panic!(
                "txn record found but not expected: {:?}, key: {:?}, record: {:?}, lock: {:?}, writes: {:?}",
                txn, key, write, lock, writes
            );
        }
        _ => return Ok(txn.unlock_key(key, is_pessimistic_txn, TimeStamp::zero())),
    };

    // If prewrite type is DEL or LOCK or PESSIMISTIC, it is no need to delete
    // value.
    if lock.short_value.is_none() && lock.lock_type == LockType::Put {
        txn.delete_value(key.clone(), lock.ts);
    }

    // (1) The primary key of any transaction needs to be protected.
    // (2) If the lock belongs to a pipelined-DML transaction, it must be protected.
    //     TODO: change this when Pipelined DML is picked to cloud-storage-engine.
    let protected: bool = key.is_encoded_from(&lock.primary);
    if let Some(write) = make_rollback(reader.start_ts, protected, overlapped_write) {
        txn.put_write(key.clone(), reader.start_ts, write.as_ref().to_bytes());
    }

    if collapse_rollback {
        collapse_prev_rollback(txn, reader, &key)?;
    }

    Ok(txn.unlock_key(key, is_pessimistic_txn, TimeStamp::zero()))
}

#[maybe_async::both]
pub async fn rollback_shared_lock(
    txn: &mut MvccTxn,
    reader: &mut SnapshotReader<impl Snapshot>,
    key: Key,
    mut shared_locks: SharedLocks,
    lock_ts: TimeStamp,
    collapse_rollback: bool,
) -> Result<Option<ReleasedLock>> {
    txn.mark_shared_lock_lifecycle();
    let lock = match shared_locks
        .remove_lock(&lock_ts)
        .map_err(crate::storage::mvcc::Error::from)?
    {
        Some(lock) => lock,
        None => return Ok(None),
    };

    let overlapped_write = match reader.get_txn_commit_record(&key).await? {
        TxnCommitRecord::None { overlapped_write } => overlapped_write,
        TxnCommitRecord::SingleRecord { write, .. } if write.write_type != WriteType::Rollback => {
            let (_, writes, _) = find_mvcc_infos_by_key(reader, &key, TimeStamp::max())
                .await
                .unwrap();
            panic!(
                "txn record found but not expected: {:?}, key: {:?}, record: {:?}, lock: {:?}, writes: {:?}",
                txn, key, write, lock, writes
            );
        }
        _ => {
            return if shared_locks.is_empty() {
                Ok(txn.delete_shared_lock_wrapper(key, TimeStamp::zero()))
            } else {
                txn.put_shared_locks(
                    key.clone(),
                    shared_locks,
                    crate::storage::mvcc::SharedLockMutation::HolderRemoved,
                );
                Ok(None)
            };
        }
    };

    // Shared locks are secondary-only, so rolling one back should never target
    // the transaction primary key.
    if key.is_encoded_from(&lock.primary) {
        return Err(ErrorInner::Other(box_err!(
            "shared lock must not be used as transaction primary"
        ))
        .into());
    }
    if lock.use_async_commit {
        return Err(ErrorInner::Other(box_err!("shared lock must not use async-commit")).into());
    }
    if let Some(write) = make_rollback(reader.start_ts, false, overlapped_write) {
        txn.put_write(key.clone(), reader.start_ts, write.as_ref().to_bytes());
    }

    if collapse_rollback {
        collapse_prev_rollback(txn, reader, &key)?;
    }

    if shared_locks.is_empty() {
        Ok(txn.delete_shared_lock_wrapper(key, TimeStamp::zero()))
    } else {
        txn.put_shared_locks(
            key.clone(),
            shared_locks,
            crate::storage::mvcc::SharedLockMutation::HolderRemoved,
        );
        Ok(None)
    }
}

pub fn collapse_prev_rollback(
    _txn: &mut MvccTxn,
    _reader: &mut SnapshotReader<impl Snapshot>,
    _key: &Key,
) -> Result<()> {
    // No need to collapse rollback because of the extra-cf.
    Ok(())

    // if let Some((commit_ts, write)) = reader.seek_write(key,
    // reader.start_ts)? { if write.write_type == WriteType::Rollback &&
    // !write.as_ref().is_protected() { txn.delete_write(key.clone(),
    // commit_ts); }
    // }
    // Ok(())
}

/// Generate the Write record that should be written that means to perform a
/// specified rollback operation.
pub fn make_rollback(
    start_ts: TimeStamp,
    protected: bool,
    overlapped_write: Option<OverlappedWrite>,
) -> Option<Write> {
    match overlapped_write {
        Some(OverlappedWrite { write, gc_fence }) => {
            assert!(start_ts > write.start_ts);
            if protected {
                Some(write.set_overlapped_rollback(true, Some(gc_fence)))
            } else {
                // No need to update the original write.
                None
            }
        }
        None => Some(Write::new_rollback(start_ts, protected)),
    }
}

#[derive(Debug, Copy, Clone, PartialEq)]
pub enum MissingLockAction {
    Rollback,
    ProtectedRollback,
    ReturnError,
}

impl MissingLockAction {
    pub fn rollback_protect(protect_rollback: bool) -> MissingLockAction {
        if protect_rollback {
            MissingLockAction::ProtectedRollback
        } else {
            MissingLockAction::Rollback
        }
    }

    pub fn rollback(rollback_if_not_exist: bool) -> MissingLockAction {
        if rollback_if_not_exist {
            MissingLockAction::ProtectedRollback
        } else {
            MissingLockAction::ReturnError
        }
    }

    fn collapse_rollback(&self) -> bool {
        match self {
            MissingLockAction::Rollback => true,
            MissingLockAction::ProtectedRollback => false,
            _ => unreachable!(),
        }
    }

    pub fn construct_write(
        &self,
        ts: TimeStamp,
        overlapped_write: Option<OverlappedWrite>,
    ) -> Option<Write> {
        make_rollback(ts, !self.collapse_rollback(), overlapped_write)
    }
}

#[cfg(test)]
mod tests {
    use cloud_server::mock_kv_engine::TestKvEngine;
    use concurrency_manager::ConcurrencyManager;

    use super::*;
    use crate::storage::Engine;

    #[test]
    fn test_reject_duplicated_keyspace_prefix_for_missing_lock_rollback() {
        let prefix = ApiV2::get_txn_keyspace_prefix(0xaa);

        let mut duplicated = prefix.clone();
        duplicated.extend_from_slice(&prefix);
        duplicated.extend_from_slice(b"table-key");
        reject_duplicated_keyspace_prefix_for_missing_lock_rollback(&Key::from_raw(&duplicated))
            .unwrap_err();

        let mut single = prefix;
        single.extend_from_slice(b"table-key");
        reject_duplicated_keyspace_prefix_for_missing_lock_rollback(&Key::from_raw(&single))
            .unwrap();
        reject_duplicated_keyspace_prefix_for_missing_lock_rollback(&Key::from_raw(b"table-key"))
            .unwrap();
    }

    #[test]
    fn test_check_txn_status_shared_lock_rollback_emits_upgrade_hint_for_remaining_holder() {
        let mut engine = TestKvEngine::new().unwrap();
        let key = Key::from_raw(b"check-txn-status-upgrade-hint");
        let mut shared_locks = SharedLocks::new();
        for start_ts in [10, 20] {
            shared_locks
                .insert_lock(Lock::new(
                    LockType::Pessimistic,
                    b"primary".to_vec(),
                    start_ts.into(),
                    1000,
                    None,
                    start_ts.into(),
                    1,
                    TimeStamp::zero(),
                ))
                .unwrap();
        }
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = SnapshotReader::new(20.into(), snapshot, true);
        let mut txn = MvccTxn::new(20.into(), ConcurrencyManager::new(TimeStamp::zero()));

        rollback_shared_lock(
            &mut txn,
            &mut reader,
            key.clone(),
            shared_locks,
            20.into(),
            false,
        )
        .unwrap();

        let hints = txn.take_shared_lock_upgrade_hints();
        assert_eq!(hints.len(), 1);
        assert_eq!(hints[0].key, key);
        assert_eq!(hints[0].sole_holder_start_ts, 10.into());
    }
}
