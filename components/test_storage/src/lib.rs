// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

#![feature(box_patterns)]

#[macro_use]
extern crate tikv_util;

mod assert_storage;
mod sync_storage;
mod util;

pub use crate::{assert_storage::*, sync_storage::*, util::*};

#[cfg(test)]
mod tests {
    use concurrency_manager::ConcurrencyManager;
    use tikv::storage::{
        kv::Modify,
        mvcc::{LockStateUpdate, MvccTxn},
    };
    use tikv_util::Either;
    use txn_types::{
        Key, Lock, LockInfoExt, LockType, PessimisticLock, SharedLocks, TimeStamp, parse_lock,
    };

    #[test]
    fn test_storage_shared_lock_upgrade_helper_keeps_shared_lifecycle() {
        let mut txn = MvccTxn::new(50.into(), ConcurrencyManager::new(TimeStamp::zero()));
        let lock = PessimisticLock {
            primary: b"pk-shared-upgrade-fast-path".to_vec().into(),
            start_ts: 50.into(),
            ttl: 3000,
            for_update_ts: 60.into(),
            min_commit_ts: TimeStamp::zero(),
            last_change_ts: TimeStamp::zero(),
            versions_to_last_change: 0,
        };

        txn.put_pessimistic_lock_with_shared_lifecycle_for_test(
            Key::from_raw(b"k-shared-upgrade-fast-path"),
            lock,
        );

        assert!(txn.has_shared_lock_lifecycle());
        let updates = txn.take_lock_state_updates();
        assert_eq!(updates.len(), 1);
        match &updates[0] {
            LockStateUpdate::Present(lock_info) => {
                assert!(!lock_info.is_shared_lock());
                assert_eq!(lock_info.get_lock_version(), 50);
            }
            update => panic!("expected Present update, got {:?}", update),
        }
        let modifies = txn.into_modifies();
        assert_eq!(modifies.len(), 1);
        match &modifies[0] {
            Modify::Put(_, _, value) => match parse_lock(value).unwrap() {
                Either::Left(lock) => {
                    assert_eq!(lock.lock_type, LockType::Pessimistic);
                    assert_eq!(lock.ts, 50.into());
                    assert_eq!(lock.for_update_ts, 60.into());
                }
                Either::Right(shared_locks) => {
                    panic!("expected ordinary lock bytes, got {:?}", shared_locks)
                }
            },
            modify => panic!("expected lock put, got {:?}", modify),
        }
    }
    #[test]
    fn test_storage_shared_lock_upgrade_helper_collects_shared_wrapper_updates() {
        let mut txn = MvccTxn::new(60.into(), ConcurrencyManager::new(TimeStamp::zero()));
        let mut shared_locks = SharedLocks::new();
        shared_locks
            .insert_lock(Lock::new(
                LockType::Pessimistic,
                b"pk-shared-upgrade-wait".to_vec(),
                60.into(),
                3000,
                None,
                60.into(),
                1,
                TimeStamp::zero(),
            ))
            .unwrap();
        shared_locks
            .insert_lock(Lock::new(
                LockType::Pessimistic,
                b"pk-shared-upgrade-peer".to_vec(),
                70.into(),
                3000,
                None,
                70.into(),
                1,
                TimeStamp::zero(),
            ))
            .unwrap();

        let key = Key::from_raw(b"k-shared-upgrade-wait");
        txn.put_shared_locks_for_test(key.clone(), &shared_locks, false);
        let updates = txn.take_lock_state_updates();
        assert_eq!(updates.len(), 1);
        match &updates[0] {
            LockStateUpdate::Present(lock_info) => {
                assert!(lock_info.is_shared_lock());
                assert_eq!(lock_info.get_shared_lock_infos().len(), 2);
            }
            update => panic!("expected Present update, got {:?}", update),
        }

        let released = txn.unlock_shared_lock_wrapper_for_test(key.clone(), TimeStamp::zero());
        assert!(released.is_some());
        let updates = txn.take_lock_state_updates();
        assert_eq!(
            updates,
            vec![LockStateUpdate::Deleted {
                key,
                was_shared_wrapper: true,
            }]
        );
    }
}
